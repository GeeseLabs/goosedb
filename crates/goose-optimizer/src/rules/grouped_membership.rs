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
//!
//! The fact scan and the membership can sit anywhere in one inner-join component. Replacing the
//! scan with the grouped relation keeps every other relation and join predicate in place.
use std::collections::HashMap;

use goose_ir::AggFunc;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::sum;

use crate::support::bindings::column_id;
use crate::support::bindings::has_unique_bound_ids;
use crate::support::bindings::map_columns;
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

/// A `LeftSemi` join above part of the component. Its keys only read component columns, so it
/// restricts the component's output wherever it was placed.
struct Membership<'a> {
    node: &'a LogicalPlan,
    grouped: &'a LogicalPlan,
    /// Component column and the grouped output slot it must match.
    keys: Vec<(ColumnId, usize)>,
}

/// Relations and predicates of adjacent inner and semi joins. Column projections between them
/// only narrow or rename, so `renamed` resolves their outputs to relation columns.
#[derive(Default)]
struct Component<'a> {
    relations: Vec<&'a LogicalPlan>,
    memberships: Vec<Membership<'a>>,
    predicates: Vec<&'a Expr>,
    renamed: HashMap<ColumnId, ColumnId>,
}

impl<'a> Component<'a> {
    #[stacksafe::stacksafe]
    fn collect(&mut self, plan: &'a LogicalPlan) -> Option<()> {
        match plan {
            LogicalPlan::Join {
                left,
                right,
                kind:
                    JoinKind::Regular(kind @ (JoinType::Inner | JoinType::Cross | JoinType::LeftSemi)),
                condition,
                ..
            } => {
                // Moving the membership changes which rows reach the other predicates.
                if condition
                    .as_ref()
                    .is_some_and(|c| !c.is_deterministic_scalar() || !c.is_infallible())
                {
                    return None;
                }
                self.collect(left)?;
                if *kind == JoinType::LeftSemi {
                    self.memberships.extend(self.membership(plan));
                } else {
                    self.collect(right)?;
                    self.predicates.extend(condition);
                }
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } if matches!(
                peel_column_projects(input),
                Some((LogicalPlan::Join { .. }, _))
            ) && exprs.iter().all(|e| column_id(e).is_some()) =>
            {
                self.collect(input)?;
                for (expr, field) in exprs.iter().zip(&schema.fields) {
                    let source = self.resolve(column_id(expr)?);
                    if field.column_id() != source
                        && self.renamed.insert(field.column_id(), source).is_some()
                    {
                        return None;
                    }
                }
            }
            _ => self.relations.push(plan),
        }
        Some(())
    }

    fn membership(&self, node: &'a LogicalPlan) -> Option<Membership<'a>> {
        let LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } = node
        else {
            return None;
        };
        let member_schema = right.schema_ref();
        let (on, None) = crate::support::bindings::split_join_condition_infallible(
            condition.as_ref(),
            &left.schema_ref(),
            &member_schema,
        ) else {
            return None;
        };
        let (grouped, slots) = peel_column_projects(right)?;
        let keys = on
            .iter()
            .map(|(outer, member)| {
                Some((
                    self.resolve(column_id(outer)?),
                    slots[slot(member, &member_schema)?],
                ))
            })
            .collect::<Option<_>>()?;
        Some(Membership {
            node,
            grouped,
            keys,
        })
    }

    fn resolve(&self, id: ColumnId) -> ColumnId {
        self.renamed.get(&id).copied().unwrap_or(id)
    }

    /// Rewrite `expr` over relation columns, reading fact keys from the grouped relation.
    /// Fails on any other fact column.
    fn rebind(&self, expr: &Expr, columns: &HashMap<ColumnId, Expr>) -> Option<Expr> {
        map_columns(expr, |c| columns.get(&self.resolve(column_id(c)?)).cloned())
    }

    /// Whether equality predicates force `from` and `to` to hold the same value. The type check
    /// keeps equality transitive.
    fn equal(&self, from: ColumnId, to: ColumnId) -> bool {
        let mut known = vec![from];
        let mut next = 0;
        while let Some(&id) = known.get(next) {
            next += 1;
            for predicate in &self.predicates {
                crate::support::bindings::for_each_conjunct_ref(predicate, &mut |term| {
                    let Expr::BinaryExpr {
                        left,
                        op: goose_ir::BinaryOp::Eq,
                        right,
                        ..
                    } = term
                    else {
                        return;
                    };
                    let (Some(a), Some(b)) = (column_id(left), column_id(right)) else {
                        return;
                    };
                    let (a, b) = (self.resolve(a), self.resolve(b));
                    let other = match id {
                        _ if left.get_type() != right.get_type() => return,
                        _ if id == a => b,
                        _ if id == b => a,
                        _ => return,
                    };
                    if !known.contains(&other) {
                        known.push(other);
                    }
                });
            }
        }
        // A column equal to nothing else can still be NULL.
        known.len() > 1 && known.contains(&to)
    }

    /// Rebuild the joins without `membership`, reading `grouped` in place of `fact`.
    #[stacksafe::stacksafe]
    fn rebuild(
        &self,
        plan: &LogicalPlan,
        fact: &LogicalPlan,
        membership: &Membership<'_>,
        columns: &HashMap<ColumnId, Expr>,
    ) -> Option<LogicalPlan> {
        if std::ptr::eq(plan, fact) {
            return Some(membership.grouped.clone());
        }
        if self.relations.iter().any(|r| std::ptr::eq(*r, plan)) {
            return Some(plan.clone());
        }
        match plan {
            LogicalPlan::Join { left, .. } if std::ptr::eq(plan, membership.node) => {
                self.rebuild(left, fact, membership, columns)
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                let left = self.rebuild(left, fact, membership, columns)?;
                let semi = *kind == JoinKind::Regular(JoinType::LeftSemi);
                let (right, condition, schema) = if semi {
                    let mut columns = columns.clone();
                    for field in &right.schema_ref().fields {
                        columns.insert(field.column_id(), col_ref(field));
                    }
                    let condition = condition.as_ref().map(|c| self.rebind(c, &columns));
                    ((**right).clone(), condition, left.schema())
                } else {
                    let right = self.rebuild(right, fact, membership, columns)?;
                    let condition = condition.as_ref().map(|c| self.rebind(c, columns));
                    let schema = left.schema().merge(&right.schema_ref());
                    (right, condition, schema)
                };
                Some(LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    kind: kind.clone(),
                    condition: match condition {
                        Some(condition) => Some(condition?),
                        None => None,
                    },
                    schema,
                })
            }
            // Column pruning narrows the wider output again.
            LogicalPlan::Project { input, .. } => self.rebuild(input, fact, membership, columns),
            _ => None,
        }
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
    let mut component = Component::default();
    component.collect(input)?;
    // Each outer key would be evaluated once per joined group instead of once per fact row.
    if component.relations.len() < 2
        || component.memberships.is_empty()
        || !group_exprs.iter().all(Expr::is_deterministic_scalar)
    {
        return None;
    }
    component
        .memberships
        .iter()
        .flat_map(|m| component.relations.iter().map(move |fact| (m, *fact)))
        .find_map(|(membership, fact)| {
            let (columns, state) = replace_fact(&component, membership, fact)?;
            let merges = aggr_exprs
                .iter()
                .map(|agg| {
                    let merge = sum(state(agg)?);
                    (merge.get_type() == agg.get_type()).then_some(merge)
                })
                .collect::<Option<Vec<_>>>()?;
            Some(LogicalPlan::Aggregate {
                group_exprs: group_exprs
                    .iter()
                    .map(|e| component.rebind(e, &columns))
                    .collect::<Option<_>>()?,
                input: Box::new(component.rebuild(input, fact, membership, &columns)?),
                grouping_sets: vec![],
                aggr_exprs: merges,
                default_groups: vec![],
                schema: schema.clone(),
            })
        })
}

type StateReader<'a> = Box<dyn Fn(&Expr) -> Option<Expr> + 'a>;

/// Check that `membership` groups the rows of `fact` by exactly the keys joining it to the other
/// relations. Returns the readable columns after the replacement and the lookup of the grouped
/// state that answers an aggregate over `fact`.
///
/// Each combination of the other relations originally joined all fact rows for its key. Joining
/// the one group state for that key therefore retains the same multiplicity, even when another
/// relation is non-unique or the final grouping is coarser.
fn replace_fact<'a>(
    component: &'a Component<'_>,
    membership: &'a Membership<'_>,
    fact: &'a LogicalPlan,
) -> Option<(HashMap<ColumnId, Expr>, StateReader<'a>)> {
    let LogicalPlan::Filter {
        input: reduced,
        predicate,
    } = membership.grouped
    else {
        return None;
    };
    let LogicalPlan::Aggregate {
        input: source,
        group_exprs: keys,
        grouping_sets,
        aggr_exprs: states,
        default_groups,
        schema: grouped,
    } = reduced.as_ref()
    else {
        return None;
    };
    if !default_groups.is_empty()
        || !grouping_sets.is_empty()
        || keys.is_empty()
        || membership.keys.len() != keys.len()
        || grouped.len() != keys.len() + states.len()
        || !predicate.is_deterministic_scalar()
    {
        return None;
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
        return None;
    }
    let fact_schema = fact.schema();
    let source_schema = source.schema();
    let mut readable = grouped.clone();
    for relation in component
        .relations
        .iter()
        .filter(|r| !std::ptr::eq(**r, fact))
    {
        readable = readable.merge(&relation.schema_ref());
    }
    if !has_unique_bound_ids(&readable) || !has_unique_bound_ids(&fact_schema) {
        return None;
    }
    let mut columns: HashMap<_, _> = readable
        .fields
        .iter()
        .map(|f| (f.column_id(), col_ref(f)))
        .collect();
    let mut matched = vec![false; keys.len()];
    for &(outer, i) in &membership.keys {
        let source_col = source_cols[slot(keys.get(i)?, &source_schema)?];
        let key = fact_schema.field(fact_cols.iter().position(|&c| c == source_col)?);
        if matches!(
            key.data_type,
            DataType::Float32 | DataType::Float64 | DataType::Variant
        ) || columns.contains_key(&key.column_id())
            || !component.equal(key.column_id(), outer)
        {
            return None;
        }
        matched[i] = true;
        columns.insert(key.column_id(), col_ref(grouped.field(i)));
    }
    if matched.contains(&false) {
        return None;
    }

    let argument = |args: &[Expr], schema: &Schema, cols: &[usize]| match args {
        [] => Some(None),
        [arg] => Some(Some(cols[slot(arg, schema)?])),
        _ => None,
    };
    let state = move |agg: &Expr| {
        let (func, args) = plain_aggregate(agg)?;
        let target = match (func, args) {
            (AggFunc::Count, []) => None,
            // Decimal magnitudes up to 10^18 and signed integers fit
            // the i128 accumulator over any representable row count.
            (AggFunc::Sum, [arg])
                if !matches!(
                    arg.get_type(),
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Decimal(1..=18, _)
                ) =>
            {
                return None;
            }
            (AggFunc::Count | AggFunc::Sum, [arg]) => {
                let id = component.resolve(column_id(arg)?);
                Some(fact_cols[fact_schema.index_of_id(id)?])
            }
            _ => return None,
        };
        let i = keys.len()
            + states.iter().position(|s| {
                plain_aggregate(s).is_some_and(|(f, args)| {
                    f == func && argument(args, &source_schema, &source_cols) == Some(target)
                })
            })?;
        // The original HAVING must already demand the state. Reusing a
        // previously dead SUM could introduce overflow on unmatched keys.
        predicate
            .any_expr(&mut |c| slot(c, grouped) == Some(i))
            .then(|| col_ref(grouped.field(i)))
    };
    Some((columns, Box::new(state)))
}
