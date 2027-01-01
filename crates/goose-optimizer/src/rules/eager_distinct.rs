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

//! Cost-based eager deduplication pushdown below inner dimension joins.
//!
//! Rewrites a duplicate-eliminating `Aggregate(groups, aggr_exprs: [])` over an
//! inner equi-join `(Fact ⋈ Dim)` into:
//! `Aggregate(groups, []) -> Project -> (Aggregate(fact_keys, [])(Fact) ⋈ Dim)`
//! whenever deduplicating the fact side on its join + grouping keys is estimated
//! to cost less than joining raw fact rows against the wider dimension stream.
//!
//! Semantic invariants:
//! - Strictly limited to `aggr_exprs.is_empty()`, `grouping_sets.is_empty()`, and
//!   `default_groups.is_empty()`.
//! - Strictly limited to `JoinKind::Regular(JoinType::Inner)` with pure same-type equi-join
//!   predicates (outer joins, semi/anti/mark joins, ASOF joins, and non-equi filters are never
//!   rewritten).
//! - All pushed fact-side expressions and inlined projection expressions must be infallible on the
//!   fact schema so pushdown cannot introduce or drop errors.
//! - When the `DISTINCT` feeds a duplicate-insensitive join build side (`LeftSemi`, `LeftAnti`,
//!   `LeftMark`, `LeftMarkIn`, `MarkIn`) and every unwrapped dimension join is non-expanding on its
//!   join key, the redundant outer `Aggregate` above the dimension join is omitted.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::next_column_id;
use goose_ir::properties::column_slot;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction_ref;
use goose_ir::split_join_condition;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::reduction::ReductionInput;
use goose_ir::stats::reduction::base_rows;
use goose_ir::stats::reduction::composite_key_ndv;
use goose_ir::stats::reduction::distinct_is_cheaper;
use goose_ir::stats::reduction::key_ndv;
use goose_ir::stats::reduction::selectivity;
use goose_ir::stats::reduction::surviving_groups;
use goose_ir::stats::reduction::unfiltered_dimension;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::has_unique_bound_ids;
use crate::support::bindings::is_duplicate_insensitive_join_right;
use crate::support::bindings::is_grouping_only_aggregate;
use crate::support::bindings::is_positional_distinct_aggregate;
use crate::support::bindings::schemas_disjoint_bound_ids;
use crate::support::bindings::total;

pub struct EagerDistinctPushdown;

fn is_null_safe_intersect_join(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join {
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(condition),
        ..
    } = plan
    else {
        return false;
    };
    split_conjunction_ref(condition).into_iter().all(|term| {
        matches!(
            term,
            Expr::BinaryExpr {
                op: BinaryOp::IsNotDistinctFrom,
                ..
            }
        )
    })
}

fn try_shrink_intersect_input(
    input: &mut LogicalPlan,
    stats: &dyn StatisticsProvider,
    memo: &mut PlanMemo,
    scope: ScopeId,
    cte_plans: &HashMap<u64, &LogicalPlan>,
) -> bool {
    if matches!(
        input,
        LogicalPlan::Aggregate {
            default_groups,
            grouping_sets,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty()
    ) || matches!(input, LogicalPlan::Window { .. })
        || !input
            .schema_ref()
            .fields
            .iter()
            .all(|f| is_substitutable_eq_type(&f.data_type))
    {
        return false;
    }
    let Some(groups) = distinct_tuple_bound(input, stats) else {
        return false;
    };
    // A separate hash pass must at least halve the rows retained and rehashed by the semi join.
    // Unknown domains keep the old plan.
    if memo
        .row_estimate_with_ctes(input, scope, Some(stats), cte_plans)
        .cardinality()
        .est_rows
        > 2.0 * groups as f64
    {
        *input = LogicalPlan::distinct(input.take());
        true
    } else {
        false
    }
}

#[stacksafe::stacksafe]
fn rewrite_eager_distinct(
    mut node: LogicalPlan,
    dup_insensitive: bool,
    stats: &dyn StatisticsProvider,
    memo: &mut PlanMemo,
    scope: ScopeId,
    env: &CteEnv<'_>,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let mut changed = false;
    match &mut node {
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let right_insensitive = is_duplicate_insensitive_join_right(kind, condition.as_ref());
            let left_insensitive = right_insensitive && dup_insensitive;
            let l = rewrite_eager_distinct(left.take(), left_insensitive, stats, memo, scope, env)?;
            let r =
                rewrite_eager_distinct(right.take(), right_insensitive, stats, memo, scope, env)?;
            changed |= l.transformed || r.transformed;
            **left = l.data;
            **right = r.data;
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let child_insensitive =
                dup_insensitive && exprs.iter().all(Expr::is_deterministic_scalar);
            let child =
                rewrite_eager_distinct(input.take(), child_insensitive, stats, memo, scope, env)?;
            changed |= child.transformed;
            **input = child.data;
        }
        LogicalPlan::Filter { input, predicate } => {
            let child_insensitive = dup_insensitive && predicate.is_deterministic_scalar();
            let child =
                rewrite_eager_distinct(input.take(), child_insensitive, stats, memo, scope, env)?;
            changed |= child.transformed;
            **input = child.data;
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut cur_scope = scope;
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for i in 0..ctes.len() {
                let (prev, rest) = ctes.split_at_mut(i);
                let cte = &mut rest[0];
                let def_scope = memo.mask_scope(cur_scope, cte.id);
                let prev_defs: Vec<_> = prev
                    .iter()
                    .zip(&def_meta)
                    .map(|(p, &(cid, pid, pscope))| (cid, pid, pscope, &p.plan))
                    .collect();
                let cte_env = CteEnv::push_defs(env, prev_defs);
                let d = rewrite_eager_distinct(
                    cte.plan.take(),
                    false,
                    stats,
                    memo,
                    def_scope,
                    &cte_env,
                )?;
                changed |= d.transformed;
                let def_id = memo.intern(&d.data);
                def_meta.push((cte.id, def_id, def_scope));
                cur_scope = memo.extend_scope(cur_scope, cte.id, def_id, def_scope);
                cte.plan = d.data;
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(c, &(cid, pid, pscope))| (cid, pid, pscope, &c.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let b = rewrite_eager_distinct(
                body.take(),
                dup_insensitive,
                stats,
                memo,
                cur_scope,
                &body_env,
            )?;
            changed |= b.transformed;
            **body = b.data;
        }
        _ => {
            let t = goose_ir::tree::try_map_plan_children(node.take(), |child| {
                rewrite_eager_distinct(child, false, stats, memo, scope, env)
            })?;
            changed |= t.transformed;
            node = t.data;
        }
    }

    // Folded `IntersectInputs` Case 1: outer `Aggregate(distinct)` wrapping a desugared
    // null-safe `INTERSECT` `LeftSemi` join. Shrink highly repetitive inputs before the semi
    // join, immediately pushing any newly introduced `DISTINCT` below inner dimension joins.
    if is_positional_distinct_aggregate(&node)
        && let LogicalPlan::Aggregate {
            input,
            group_exprs,
            schema,
            ..
        } = &mut node
        && is_null_safe_intersect_join(input)
    {
        let cte_plans = if scope == ScopeId::EMPTY {
            HashMap::new()
        } else {
            memo.cte_plan_map(scope, env)
        };
        let LogicalPlan::Join { left, right, .. } = input.as_mut() else {
            unreachable!()
        };
        let right_changed = try_shrink_intersect_input(right, stats, memo, scope, &cte_plans);
        let left_changed = try_shrink_intersect_input(left, stats, memo, scope, &cte_plans);
        drop(cte_plans);
        if right_changed {
            let r = rewrite_eager_distinct(right.take(), true, stats, memo, scope, env)?;
            **right = r.data;
        }
        if left_changed {
            let l = rewrite_eager_distinct(left.take(), dup_insensitive, stats, memo, scope, env)?;
            **left = l.data;
            let exprs = std::mem::take(group_exprs);
            let out_schema = std::mem::replace(schema, Schema::empty());
            return Ok(Transformed::yes(LogicalPlan::Project {
                input: Box::new(input.take()),
                exprs,
                schema: out_schema,
            }));
        }
        changed |= right_changed;
    }

    // Folded `IntersectInputs` Case 2: bare desugared `INTERSECT` `LeftSemi` join whose
    // outer `Aggregate(distinct)` was already elided. The right build side is existential-only.
    if is_null_safe_intersect_join(&node)
        && let LogicalPlan::Join { right, .. } = &mut node
    {
        let cte_plans = if scope == ScopeId::EMPTY {
            HashMap::new()
        } else {
            memo.cte_plan_map(scope, env)
        };
        let right_changed = try_shrink_intersect_input(right, stats, memo, scope, &cte_plans);
        drop(cte_plans);
        if right_changed {
            let r = rewrite_eager_distinct(right.take(), true, stats, memo, scope, env)?;
            **right = r.data;
            return Ok(Transformed::yes(node));
        }
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    }

    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        schema,
        ..
    } = &node
    else {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    };
    if !is_grouping_only_aggregate(&node)
        || schema.fields.len() != group_exprs.len()
        || !has_unique_bound_ids(schema)
    {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    }
    let Some((mut pushed, dim_non_expanding)) = push_distinct_below_join(
        input.as_ref(),
        group_exprs.as_slice(),
        stats,
        memo,
        scope,
        env,
    )?
    else {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    };
    let pushed_schema = pushed.schema();
    if pushed_schema.fields.len() != schema.fields.len()
        || pushed_schema
            .fields
            .iter()
            .zip(&schema.fields)
            .any(|(a, b)| a.data_type != b.data_type || a.nullable != b.nullable)
    {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    }
    let schema = schema.clone();
    if dup_insensitive
        && dim_non_expanding
        && let LogicalPlan::Project {
            input: join_input,
            exprs,
            schema: proj_schema,
        } = &mut pushed
        && exprs
            .iter()
            .all(|e| total_on_schema(e, &join_input.schema_ref()))
    {
        *proj_schema = schema;
        return Ok(Transformed::yes(pushed));
    }
    let outer_groups = pushed_schema.fields.iter().map(col_ref).collect();
    Ok(Transformed::yes(LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(pushed),
        group_exprs: outer_groups,
        grouping_sets: Vec::new(),
        aggr_exprs: Vec::new(),
        schema,
    }))
}

impl OptimizerRule for EagerDistinctPushdown {
    fn name(&self) -> &'static str {
        "EagerDistinctPushdown"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::EagerDistinctPushdown)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false, Some(root_id)));
        };
        let env = CteEnv::empty();
        let result = rewrite_eager_distinct(plan, false, stats, memo, ScopeId::EMPTY, &env)?;
        let out_id = (!result.transformed).then_some(root_id);
        Ok((result.data, result.transformed, out_id))
    }
}

fn total_on_schema(expr: &Expr, schema: &Schema) -> bool {
    expr.is_deterministic_scalar() && only_uses_schema(expr, schema, false) && total(expr, schema)
}

fn only_uses_schema(expr: &Expr, schema: &Schema, require_column: bool) -> bool {
    let mut has_column = false;
    let invalid = expr.any_expr(&mut |node| match node {
        Expr::Column { id, .. } => {
            has_column = true;
            schema.index_of_id(*id).is_none()
        }
        Expr::OuterColumn { .. }
        | Expr::Aggregate { .. }
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. } => true,
        _ => false,
    });
    (!require_column || has_column) && !invalid
}

fn is_single_table_dimension(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } => return true,
            LogicalPlan::Project { input, .. } => plan = input,
            _ => return false,
        }
    }
}

fn inline_projection(expr: &Expr, schema: &Schema, exprs: &[Expr]) -> Option<Expr> {
    crate::support::bindings::map_columns(expr, |col_expr| {
        let idx = column_slot(col_expr, schema)?;
        Some(exprs.get(idx)?.clone())
    })
}

fn push_distinct_below_join(
    input: &LogicalPlan,
    groups: &[Expr],
    stats: &dyn StatisticsProvider,
    memo: &mut PlanMemo,
    scope: ScopeId,
    env: &CteEnv<'_>,
) -> Result<Option<(LogicalPlan, bool)>, IrError> {
    if !matches!(
        input,
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner),
            ..
        } | LogicalPlan::Project { .. }
    ) {
        return Ok(None);
    }
    let input_schema = input.schema_ref();
    let output_groups: Vec<Field> = groups
        .iter()
        .map(|g| g.to_field(&input_schema))
        .collect::<Result<_, _>>()?;
    let mut groups = groups.to_vec();
    let mut current = input;
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = current
    {
        let child_schema = input.schema_ref();
        if !exprs.iter().all(|e| total_on_schema(e, &child_schema)) {
            return Ok(None);
        }
        for expr in &mut groups {
            let Some(inlined) = inline_projection(expr, schema, exprs) else {
                return Ok(None);
            };
            *expr = inlined;
        }
        current = input;
    }
    let LogicalPlan::Join {
        left,
        right,
        kind: JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = current
    else {
        return Ok(None);
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, residual) = split_join_condition(condition.as_ref(), &ls, &rs);
    if residual.is_some() || on.is_empty() {
        return Ok(None);
    }
    let mut join_keys = Vec::with_capacity(on.len());
    for (l, r) in on {
        if l.data_type(&ls)
            .ok()
            .zip(r.data_type(&rs).ok())
            .is_none_or(|(a, b)| a != b)
        {
            return Ok(None);
        }
        let pair = (l, r);
        if !join_keys.contains(&pair) {
            join_keys.push(pair);
        }
    }
    let (left, right) = (left.as_ref(), right.as_ref());
    let Some((l, r)) = base_rows(left, stats, true).zip(base_rows(right, stats, true)) else {
        return Ok(None);
    };
    let swapped = r > l;
    let (fact, dim) = if swapped {
        (right, left)
    } else {
        (left, right)
    };
    if !unfiltered_dimension(dim) {
        return Ok(None);
    }
    let fs = fact.schema();
    let ds = dim.schema();
    if !schemas_disjoint_bound_ids(&fs, &ds) {
        return Ok(None);
    }

    let mut dimension_key = false;
    for g in &groups {
        if g.is_deterministic_scalar() && only_uses_schema(g, &ds, true) {
            dimension_key = true;
        } else if !total_on_schema(g, &fs) {
            return Ok(None);
        }
    }
    if !dimension_key {
        return Ok(None);
    }

    let mut keys = Vec::new();
    for (l, r) in &join_keys {
        let e = if swapped { r } else { l };
        if fact.bare_column(e).is_none() {
            return Ok(None);
        }
        if !keys.contains(e) {
            keys.push(e.clone());
        }
    }

    enum OutputSlot {
        FactKey(usize),
        Expr(Expr),
    }
    let mut output_slots = Vec::with_capacity(groups.len());
    for g in &groups {
        if total_on_schema(g, &fs) {
            let idx = keys.iter().position(|k| k == g).unwrap_or_else(|| {
                keys.push(g.clone());
                keys.len() - 1
            });
            output_slots.push(OutputSlot::FactKey(idx));
        } else {
            output_slots.push(OutputSlot::Expr(g.clone()));
        }
    }

    let fact_id = memo.intern(fact);
    let fact_props = memo.properties_with_env(fact, fact_id, scope, env);
    if fact_props.unique_keys.unique_on_exprs(&keys, &fs) {
        return Ok(None);
    }

    let mut key_fields = Vec::with_capacity(keys.len());
    let mut seen_ids = HashSet::new();
    for k in &keys {
        let mut field = if let Some(slot) = column_slot(k, &fs) {
            fs.field(slot).clone()
        } else {
            k.to_field(&fs)?
        };
        if !field.column_id().is_bound() {
            field = field.with_id(next_column_id());
        }
        if !seen_ids.insert(field.column_id()) || ds.index_of_id(field.column_id()).is_some() {
            return Ok(None);
        }
        key_fields.push(field);
    }

    let fact_rows = (l.max(r) as f64 * selectivity(fact, stats)).max(1.0);
    let composite_distinct = keys.len() >= 2;
    let estimate = {
        let mut key_ndvs = Vec::with_capacity(keys.len());
        for k in &keys {
            let mut columns = HashSet::new();
            k.referenced_column_ids(&mut columns);
            let ndv = join_keys
                .iter()
                .find(|(l, r)| (if swapped { r } else { l }) == k)
                .and_then(|(l, r)| dim.bare_column(if swapped { l } else { r }))
                .and_then(|id| key_ndv(dim, id, stats).or_else(|| base_rows(dim, stats, true)));
            let expression_domain = columns.into_iter().try_fold(1u64, |n, c| {
                let col_ndv = if composite_distinct {
                    composite_key_ndv(fact, c, stats)?
                } else {
                    key_ndv(fact, c, stats)?
                };
                Some(n.saturating_mul(col_ndv))
            });
            let ndv = expression_domain.or(ndv);
            key_ndvs.push(ndv.map_or(fact_rows, |n| n.max(1) as f64));
        }
        if composite_distinct {
            key_ndvs.sort_by(|a, b| b.total_cmp(a));
            let mut est = 1.0;
            let mut power = 1.0;
            for d in key_ndvs {
                est *= d.powf(power);
                power *= 0.5;
            }
            est
        } else {
            key_ndvs.into_iter().product()
        }
    };
    let full_rows = l.max(r) as f64;
    let estimate = surviving_groups(estimate, fact_rows, full_rows);

    // Include out-of-line storage and comparison work for staged values.
    let width = |dt: &DataType| match dt {
        DataType::Utf8 | DataType::Binary => 48,
        DataType::Variant => 64,
        _ => dt.nominal_byte_width(),
    };
    let key_width = |exprs: &[Expr], schema: &Schema| -> Result<usize, IrError> {
        exprs.iter().map(|e| Ok(width(&e.data_type(schema)?))).sum()
    };
    let final_width = key_width(&groups, &fs.merge(&ds))?;
    let partial_width = key_width(&keys, &fs)?;
    let join_width: usize = ds.fields.iter().map(|f| width(&f.data_type)).sum();
    let cheaper = distinct_is_cheaper(fact_rows, estimate, partial_width, final_width + join_width);

    let dim_join_keys: Vec<Expr> = join_keys
        .iter()
        .map(|(l, r)| if swapped { l.clone() } else { r.clone() })
        .collect();
    let dim_id = memo.intern(dim);
    let cur_dim_non_expanding = memo
        .properties_with_env(dim, dim_id, scope, env)
        .unique_keys
        .unique_on_exprs(&dim_join_keys, &ds)
        || (dim_join_keys.len() == 1
            && is_single_table_dimension(dim)
            && dim.bare_column(&dim_join_keys[0]).is_some_and(|id| {
                base_rows(dim, stats, false)
                    .zip(key_ndv(dim, id, stats))
                    .is_some_and(|(rows, ndv)| {
                        rows > 0 && (rows as f64) <= (ndv.max(1) as f64) * 1.25
                    })
            }));

    let (dedup_fact, inner_non_expanding) =
        match push_distinct_below_join(fact, &keys, stats, memo, scope, env)? {
            Some((pushed, inner_ok)) => (pushed, inner_ok),
            None if cheaper => (
                LogicalPlan::Aggregate {
                    default_groups: Vec::new(),
                    input: Box::new(fact.clone()),
                    group_exprs: keys,
                    grouping_sets: Vec::new(),
                    aggr_exprs: Vec::new(),
                    schema: Schema::new(key_fields),
                },
                true,
            ),
            None => return Ok(None),
        };
    let dim_non_expanding = cur_dim_non_expanding && inner_non_expanding;

    let dedup_schema = dedup_fact.schema();
    let only_dim_outputs = output_slots
        .iter()
        .all(|s| matches!(s, OutputSlot::Expr(_)));
    let fact_is_unique_agg = matches!(dedup_fact, LogicalPlan::Aggregate { .. });
    let (new_join, join_schema) = if only_dim_outputs && fact_is_unique_agg {
        // `dedup_fact` is grouped on its exact join keys (at most one match per `dim` row)
        // and contributes zero output columns, so `LeftSemi(dim, dedup_fact)` is strictly
        // bag-equivalent to `Inner` and exposes direct semi-join / membership-filter execution.
        let semi_keys = if swapped {
            join_keys
        } else {
            join_keys.into_iter().map(|(l, r)| (r, l)).collect()
        };
        let semi = LogicalPlan::Join {
            left: Box::new(dim.clone()),
            right: Box::new(dedup_fact),
            kind: JoinKind::Regular(JoinType::LeftSemi),
            condition: join_condition(semi_keys, None),
            schema: ds.clone(),
        };
        (semi, ds)
    } else {
        let (new_left, new_right) = if swapped {
            (dim.clone(), dedup_fact)
        } else {
            (dedup_fact, dim.clone())
        };
        let join_schema = new_left.schema().merge(&new_right.schema_ref());
        let inner = LogicalPlan::Join {
            left: Box::new(new_left),
            right: Box::new(new_right),
            kind: JoinKind::Regular(JoinType::Inner),
            condition: join_condition(join_keys, None),
            schema: join_schema.clone(),
        };
        (inner, join_schema)
    };

    let exprs: Vec<Expr> = output_slots
        .into_iter()
        .zip(&output_groups)
        .map(|(slot, _field)| match slot {
            OutputSlot::FactKey(idx) => col_ref(&dedup_schema.fields[idx]),
            OutputSlot::Expr(e) => e,
        })
        .collect();
    let mut fields = Vec::with_capacity(exprs.len());
    for (expr, mut original) in exprs.iter().zip(output_groups) {
        if expr.data_type(&join_schema)? != original.data_type {
            return Ok(None);
        }
        original.nullable = expr.nullable(&join_schema);
        if !original.column_id().is_bound() {
            original = original.with_id(next_column_id());
        }
        fields.push(original);
    }

    Ok(Some((
        LogicalPlan::Project {
            input: Box::new(new_join),
            exprs,
            schema: Schema::new(fields),
        },
        dim_non_expanding,
    )))
}
