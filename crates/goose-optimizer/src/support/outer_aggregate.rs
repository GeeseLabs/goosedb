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

//! Move eligible aggregate states below dimension joins.
use std::collections::HashMap;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::count;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::next_column_id;
use goose_ir::scalar_fn;
use goose_ir::sum;

use crate::support::bindings::map_columns;
use crate::support::bindings::slot;
use crate::support::bindings::split_join_condition_infallible;
use crate::support::bindings::total;

/// Group the fact input by its join keys. Outer joins still merge states after
/// null extension. Inner joins can project them when each dimension group and
/// each matching dimension key identifies at most one row.
pub(crate) fn place(
    plan: &LogicalPlan,
    child_ids: &[PlanId],
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
    scope: ScopeId,
    env: &CteEnv<'_>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema,
        default_groups,
    } = plan
    else {
        return None;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        schema: joined,
    } = input.as_ref()
    else {
        return None;
    };
    if !matches!(
        join_type,
        JoinType::Left | JoinType::Right | JoinType::Inner
    ) || !grouping_sets.is_empty()
        || schema.len() != group_exprs.len() + aggr_exprs.len()
        || group_exprs.is_empty()
        || aggr_exprs.is_empty()
        || !default_groups.is_empty()
        || condition.is_none()
    {
        return None;
    }
    let ls = left.schema_ref();
    let rs = right.schema_ref();
    if joined.len() != ls.len() + rs.len() {
        return None;
    }
    let (on, None) = split_join_condition_infallible(condition.as_ref(), &ls, &rs) else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let inner = *join_type == JoinType::Inner;
    let fact_right = match join_type {
        JoinType::Left => true,
        JoinType::Right => false,
        JoinType::Inner => slot(&group_exprs[0], joined)? < ls.len(),
        _ => return None,
    };
    let (fact, dimension, offset, fs, ds) = if fact_right {
        (right, left, ls.len(), &rs, &ls)
    } else {
        (left, right, 0, &ls, &rs)
    };
    let range = offset..offset + fs.len();
    for group in group_exprs {
        if !total(group, joined) {
            return None;
        }
        map_columns(group, |e| {
            (!range.contains(&slot(e, joined)?)).then(|| e.clone())
        })?;
    }
    let mut keys = Vec::new();
    let mut dimension_keys = Vec::new();
    for (a, b) in &on {
        let (fk, dk) = if fact_right { (b, a) } else { (a, b) };
        let k = slot(fk, fs)?;
        let ty = &fs.field(k).data_type;
        let dim_slot = slot(dk, ds)?;
        dimension_keys.push(dim_slot);
        if ty != &ds.field(dim_slot).data_type
            || matches!(
                ty,
                DataType::Variant | DataType::Float32 | DataType::Float64
            )
        {
            return None;
        }
        if !keys.contains(&k) {
            keys.push(k)
        }
    }
    let join_children = memo.child_ids_of(child_ids[0]);
    let (fact_id, dim_id) = if fact_right {
        (join_children[1], join_children[0])
    } else {
        (join_children[0], join_children[1])
    };
    if inner {
        let dim_offset = if fact_right { 0 } else { fs.len() };
        let group_slots: Vec<_> = group_exprs
            .iter()
            .filter_map(|e| slot(e, joined)?.checked_sub(dim_offset))
            .collect();
        let dim = memo.properties_with_env(dimension, dim_id, scope, env);
        if !dim.unique_on(&dimension_keys) || !dim.unique_on(&group_slots) {
            return None;
        }
        // Grouping canonicalizes floating-point and Variant keys. A projection
        // could expose a different representation, even for a singleton group.
        if !group_exprs.iter().all(|e| {
            e.data_type(joined)
                .is_ok_and(|ty| goose_ir::properties::is_substitutable_eq_type(&ty))
        }) {
            return None;
        }
    }
    let props = memo.properties_with_env(fact, fact_id, scope, env);
    if !props.infallible || props.unique_on(&keys) {
        return None;
    }
    if let Some(provider) = stats {
        let cte_plans = if scope == ScopeId::EMPTY {
            HashMap::new()
        } else {
            memo.cte_plan_map(scope, env)
        };
        let rows = memo
            .row_estimate_with_ctes(fact, scope, stats, &cte_plans)
            .cardinality()
            .est_rows;
        let ndvs = keys
            .iter()
            .map(|k| {
                goose_ir::stats::cardinality::key_ndv_expr_with_ctes(
                    fact,
                    &col_ref(fs.field(*k)),
                    provider,
                    &cte_plans,
                )
            })
            .collect::<Vec<_>>();
        let groups = goose_ir::stats::estimate_group_count(rows, &ndvs);
        let preserved = memo
            .row_estimate_with_ctes(dimension, scope, stats, &cte_plans)
            .cardinality();
        // For a filtered dimension, bound the fraction of witness keys it can
        // match. Leave the scan available to the join filter if it can pass
        // fewer rows than a full preaggregation would emit groups.
        if groups >= rows
            || (preserved.est_rows < preserved.base_rows
                && preserved.est_rows * rows < groups * groups)
        {
            return None;
        }
    }

    let mut fields: Vec<Field> = keys.iter().map(|&s| fs.field(s).clone()).collect();
    let key_exprs = fields.iter().map(col_ref).collect();
    let mut partials = Vec::new();
    let mut merges = Vec::new();
    let mut outputs = schema.fields[..group_exprs.len()].to_vec();
    let mut projection: Vec<_> = if inner {
        group_exprs.clone()
    } else {
        outputs.iter().map(col_ref).collect()
    };
    let mut suffix = 0;
    let mut needs_cast = false;
    for (i, agg) in aggr_exprs.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            filter: None,
            distinct: false,
            order_by,
            ..
        } = agg
        else {
            return None;
        };
        if !order_by.is_empty() {
            return None;
        }
        let state = match (func, args.as_slice()) {
            (AggFunc::Count, []) => count_star(),
            (AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max, [arg]) => {
                let col = slot(arg, joined)?
                    .checked_sub(offset)
                    .filter(|s| *s < fs.len())?;
                let field = fs.field(col);
                let value = col_ref(field);
                match func {
                    AggFunc::Count => count(value),
                    AggFunc::Sum => wide_sum(value, &field.data_type, props.max_rows)?,
                    AggFunc::Min if inner => goose_ir::min(value),
                    AggFunc::Max if inner => goose_ir::max(value),
                    _ => return None,
                }
            }
            _ => return None,
        };
        let state_name = loop {
            let name = format!("__outer_state_{suffix}");
            suffix += 1;
            if joined.index_of(&name).is_none() && fs.index_of(&name).is_none() {
                break name;
            }
        };
        let field = Field::new(state_name, state.get_type(), *func != AggFunc::Count)
            .with_id(next_column_id());
        let read = col_ref(&field);
        let original = schema.field(group_exprs.len() + i);
        if inner {
            projection.push(if field.data_type == original.data_type {
                read
            } else {
                cast(read, original.data_type.clone())
            });
            fields.push(field);
            partials.push(state);
            continue;
        }
        let merge = if *func == AggFunc::Count {
            sum(scalar_fn(
                ScalarFunc::Coalesce,
                vec![read, lit(i64::from(args.is_empty()))],
            ))
        } else {
            sum(read)
        };
        let mut output = original.clone();
        output.data_type = merge.get_type();
        if output.data_type != original.data_type {
            needs_cast = true;
            output = output.with_id(next_column_id());
            projection.push(cast(col_ref(&output), original.data_type.clone()));
        } else {
            projection.push(col_ref(&output))
        }
        fields.push(field);
        partials.push(state);
        merges.push(merge);
        outputs.push(output);
    }
    let partial = LogicalPlan::Aggregate {
        input: fact.clone(),
        group_exprs: key_exprs,
        grouping_sets: vec![],
        aggr_exprs: partials,
        default_groups: vec![],
        schema: Schema::new(fields.clone()),
    };
    if !inner {
        for f in &mut fields {
            f.nullable = true
        }
    }
    let mut kept = joined
        .fields
        .iter()
        .enumerate()
        .filter(|(i, _)| !range.contains(i))
        .map(|(_, f)| f.clone())
        .collect::<Vec<_>>();
    let (left, right, joined_fields) = if fact_right {
        kept.extend(fields);
        (dimension.clone(), Box::new(partial), kept)
    } else {
        fields.extend(kept);
        (Box::new(partial), dimension.clone(), fields)
    };
    let join = LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(*join_type),
        condition: goose_ir::join_condition(on, None),
        schema: Schema::new(joined_fields),
    };
    if inner {
        return Some(LogicalPlan::Project {
            input: Box::new(join),
            exprs: projection,
            schema: schema.clone(),
        });
    }
    let result = LogicalPlan::Aggregate {
        input: Box::new(join),
        group_exprs: group_exprs.clone(),
        grouping_sets: vec![],
        aggr_exprs: merges,
        schema: Schema::new(outputs),
        default_groups: vec![],
    };
    Some(if needs_cast {
        LogicalPlan::Project {
            input: Box::new(result),
            exprs: projection,
            schema: schema.clone(),
        }
    } else {
        result
    })
}

// The inner SUM may include unmatched keys or exceed its final SQL type before
// cancellation across keys. Bound the exact decimal partial by the maximum
// possible number of input rows. The final cast checks only the merged value.
fn wide_sum(value: Expr, ty: &DataType, max_rows: Option<usize>) -> Option<Expr> {
    let scale = match ty {
        DataType::Decimal(_, s) => *s,
        _ => 0,
    };
    goose_ir::properties::sum_bound(
        ty,
        &DataType::Decimal(38, scale),
        max_rows.unwrap_or(usize::MAX) as u64,
    )?;
    Some(sum(if matches!(ty, DataType::Decimal(..)) {
        value
    } else {
        cast(value, DataType::Decimal(38, 0))
    }))
}
