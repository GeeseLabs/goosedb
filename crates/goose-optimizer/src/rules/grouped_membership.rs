// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reuse measures from a grouped relation that already supplies membership by its full key.
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::sum;

use crate::support::bindings::peel_column_projects;
use crate::support::bindings::slot;

fn scan_columns(plan: &LogicalPlan) -> Option<(&TableScanSpec, Vec<usize>)> {
    let (base, mut cols) = peel_column_projects(plan)?;
    let LogicalPlan::TableScan(scan) = base else {
        return None;
    };
    if scan.limit.is_some() || !scan.key_sets.is_empty() || !scan.filters.is_empty() {
        return None;
    }
    if let Some(projection) = &scan.projection {
        for col in &mut cols {
            *col = *projection.get(*col)?;
        }
    }
    Some((scan, cols))
}

struct Equijoin<'a> {
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    on: Vec<(Expr, Expr)>,
}

fn equijoin(plan: &LogicalPlan, kind: JoinType) -> Option<Equijoin<'_>> {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } if *join_type == kind => {
            let (on, None) = crate::support::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left.schema_ref(),
                &right.schema_ref(),
            ) else {
                return None;
            };
            (!on.is_empty()).then_some(Equijoin { left, right, on })
        }
        _ => None,
    }
}

fn plain_aggregate(e: &Expr) -> Option<(AggFunc, &[Expr])> {
    match e {
        Expr::Aggregate {
            func,
            args,
            distinct: false,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() => Some((*func, args)),
        _ => None,
    }
}

pub(crate) struct GroupedMembership;
impl crate::OptimizerRule for GroupedMembership {
    fn name(&self) -> &'static str {
        "GroupedMembership"
    }

    fn builtin_id(&self) -> Option<crate::BuiltinRuleId> {
        Some(crate::BuiltinRuleId::GroupedMembership)
    }

    fn optimize_with_memo_id(
        &self,
        p: LogicalPlan,
        root_id: goose_ir::memo::PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut goose_ir::memo::PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<goose_ir::memo::PlanId>), goose_ir::IrError> {
        let result = goose_ir::transform_plan_up(p, &mut |node| {
            Ok(match reuse(&node) {
                Some(new) => goose_ir::Transformed::yes(new),
                None => goose_ir::Transformed::no(node),
            })
        })?;
        let out_id = (!result.transformed).then_some(root_id);
        Ok((result.data, result.transformed, out_id))
    }
}

fn reuse(p: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        schema,
    } = p
    else {
        return None;
    };
    if !default_groups.is_empty()
        || !grouping_sets.is_empty()
        || group_exprs.is_empty()
        || aggr_exprs.is_empty()
        || schema.len() != group_exprs.len() + aggr_exprs.len()
    {
        return None;
    }
    let (root, output) = peel_column_projects(input)?;
    let Equijoin { left, right, on } = equijoin(root, JoinType::Inner)?;
    for (fact, members, reverse) in [(left, right, false), (right, left, true)] {
        let Some(Equijoin {
            left: dimension,
            right: membership,
            on: semi,
        }) = equijoin(members, JoinType::LeftSemi)
        else {
            continue;
        };
        let (grouped, member_cols) = peel_column_projects(membership)?;
        let LogicalPlan::Filter {
            input: reduced,
            predicate,
        } = grouped
        else {
            continue;
        };
        let LogicalPlan::Aggregate {
            input: source,
            group_exprs: keys,
            grouping_sets: inner_sets,
            aggr_exprs: states,
            default_groups,
            ..
        } = reduced.as_ref()
        else {
            continue;
        };
        if !default_groups.is_empty()
            || !inner_sets.is_empty()
            || keys.is_empty()
            || on.len() != keys.len()
            || semi.len() != keys.len()
        {
            continue;
        }

        // The same unfiltered scan supplies both sets of rows, possibly with
        // different aliases, column ids and projection order.
        let (f, fact_cols) = scan_columns(fact)?;
        let (s, source_cols) = scan_columns(source)?;
        if f.table_name != s.table_name
            || f.schema.len() != s.schema.len()
            || !f.schema.fields.iter().zip(&s.schema.fields).all(|(a, b)| {
                a.name == b.name && a.data_type == b.data_type && a.nullable == b.nullable
            })
        {
            continue;
        }
        let fact_schema = fact.schema();
        let source_schema = source.schema();
        let dim = dimension.schema();
        let grouped_schema = grouped.schema();
        if root.schema().len() != fact_schema.len() + dim.len()
            || grouped_schema.len() != keys.len() + states.len()
        {
            continue;
        }
        let group_cols = keys
            .iter()
            .map(|k| Some(source_cols[slot(k, &source_schema)?]))
            .collect::<Option<Vec<_>>>()?;
        let mut raw = Vec::new();
        for (a, b) in &on {
            let (dk, fk) = if reverse { (a, b) } else { (b, a) };
            raw.push((slot(dk, &dim)?, fact_cols[slot(fk, &fact_schema)?]));
        }
        let mut via = Vec::new();
        let mut seen = vec![false; keys.len()];
        let mut join_keys = Vec::new();
        for (dk, mk) in &semi {
            let i = member_cols[slot(mk, &membership.schema())?];
            let d = slot(dk, &dim)?;
            let field = grouped_schema.fields.get(i)?;
            if slot(&col_ref(field), &grouped_schema) != Some(i)
                || field.data_type != dim.field(d).data_type
                || matches!(
                    field.data_type,
                    DataType::Float32 | DataType::Float64 | DataType::Variant
                )
            {
                return None;
            }
            via.push((d, *group_cols.get(i)?));
            seen[i] = true;
            join_keys.push((dk.clone(), col_ref(field)));
        }
        raw.sort_unstable();
        via.sort_unstable();
        if raw != via || seen.contains(&false) {
            continue;
        }

        // Each surviving dimension row originally joined all fact rows for its key.
        // Joining its one group state therefore retains the same multiplicity, even
        // when the dimension is non-unique or the final grouping is coarser.
        let joined = dim.merge(&grouped_schema);
        let fact_start = if reverse { dim.len() } else { 0 };
        let dim_start = if reverse { 0 } else { fact_schema.len() };
        let inputs = input.schema();
        let mapped = |c: &Expr| output.get(slot(c, &inputs)?).copied();
        let groups = group_exprs
            .iter()
            .map(|e| {
                let i = mapped(e)?.checked_sub(dim_start)?;
                let read = col_ref(dim.fields.get(i)?);
                (slot(&read, &joined) == Some(i)).then_some(read)
            })
            .collect::<Option<Vec<_>>>()?;
        let agg_args = |args: &[Expr], s: &Schema, cols: &[usize]| -> Option<Option<usize>> {
            match args {
                [] => Some(None),
                [a] => Some(Some(cols[slot(a, s)?])),
                _ => None,
            }
        };
        let mut merges = Vec::new();
        for agg in aggr_exprs {
            let (func, args) = plain_aggregate(agg)?;
            let target = match (func, args) {
                (AggFunc::Count, []) => None,
                (AggFunc::Count | AggFunc::Sum, [a]) => {
                    // Decimal magnitudes up to 10^18 and signed integers fit
                    // the i128 accumulator over any representable row count.
                    if func == AggFunc::Sum
                        && !matches!(
                            a.get_type(),
                            DataType::Int8
                                | DataType::Int16
                                | DataType::Int32
                                | DataType::Int64
                                | DataType::Decimal(1..=18, _)
                        )
                    {
                        return None;
                    }
                    Some(*fact_cols.get(mapped(a)?.checked_sub(fact_start)?)?)
                }
                _ => return None,
            };
            let id = states.iter().position(|s| {
                plain_aggregate(s).is_some_and(|(f, a)| {
                    f == func && agg_args(a, &source_schema, &source_cols) == Some(target)
                })
            })? + keys.len();
            // The original HAVING must already demand the state. Reusing a
            // previously dead SUM could introduce overflow on unmatched keys.
            if !predicate.any_expr(&mut |c| slot(c, &grouped_schema) == Some(id)) {
                return None;
            }
            let read = col_ref(grouped_schema.field(id));
            if slot(&read, &joined) != Some(dim.len() + id) {
                return None;
            }
            let merge = sum(read);
            if merge.get_type() != agg.get_type() {
                return None;
            }
            merges.push(merge);
        }
        return Some(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(dimension.clone()),
                right: Box::new(grouped.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: goose_ir::join_condition(join_keys, None),
                schema: joined,
            }),
            group_exprs: groups,
            grouping_sets: vec![],
            aggr_exprs: merges,
            default_groups: vec![],
            schema: schema.clone(),
        });
    }
    None
}
