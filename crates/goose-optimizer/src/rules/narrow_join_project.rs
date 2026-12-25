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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::stats::disjunction_arms;
use goose_ir::transform_plan_up;
use stacksafe::stacksafe;

use crate::OptimizerRule;

/// Pushes pure, infallible single-side expressions from a `Project` directly onto the
/// build side (`right`) of an `Inner` join when computing them before the join strictly
/// narrows the build-side payload width (e.g. collapsing multiple wide `Decimal128`
/// inputs into one derived measure before hash-table materialization).
pub struct NarrowJoinProject;

/// Returns `true` when `plan` is a plain unfiltered `TableScan` (possibly under
/// a pass-through `Project`), meaning the join does not prune
/// probe rows via a pushed scan filter on this side.
#[stacksafe]
fn is_unfiltered_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(spec) => spec.filters.is_empty(),
        LogicalPlan::Project { input, .. } => is_unfiltered_scan(input),
        _ => false,
    }
}

#[stacksafe]
fn contains_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join { .. } => true,
        LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
            contains_join(input)
        }
        _ => false,
    }
}

#[stacksafe]
fn narrow_project_node(node: &mut LogicalPlan) -> bool {
    let LogicalPlan::Project { exprs, input, .. } = node else {
        return false;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema: join_schema,
    } = input.as_mut()
    else {
        return false;
    };
    let mut did_change = false;
    // 1. Always narrow the build side (`right`) when pure single-side expressions strictly reduce
    //    its carried byte width.
    let left_schema = left.schema();
    let right_schema = right.schema();
    if let Some((new_exprs, new_right_exprs, new_right_schema, new_join_schema)) = try_narrow_side(
        exprs,
        &left_schema,
        &right_schema,
        condition.as_ref(),
        false,
    ) {
        let orig_right = right.take();
        **right = LogicalPlan::Project {
            exprs: new_right_exprs,
            input: Box::new(orig_right),
            schema: new_right_schema,
        };
        *join_schema = new_join_schema;
        *exprs = new_exprs;
        did_change = true;
    }
    // 2. Also narrow a joined `left` subtree when `right` is an unfiltered scan (non-selective
    //    partner): narrows streaming probe batches and enables physical build-side flipping into a
    //    compact hash table.
    if contains_join(left) && is_unfiltered_scan(right) {
        let left_schema = left.schema();
        let right_schema = right.schema();
        let (_, residual) = super::bindings::split_join_condition_infallible(
            condition.as_ref(),
            &left_schema,
            &right_schema,
        );
        if residual.is_none()
            && let Some((new_exprs, new_left_exprs, new_left_schema, new_join_schema)) =
                try_narrow_side(exprs, &right_schema, &left_schema, condition.as_ref(), true)
        {
            let orig_left = left.take();
            **left = LogicalPlan::Project {
                exprs: new_left_exprs,
                input: Box::new(orig_left),
                schema: new_left_schema,
            };
            *join_schema = new_join_schema;
            *exprs = new_exprs;
            did_change = true;
        }
    }
    did_change
}

fn is_expensive_disjunct(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::InList { .. }
                | Expr::ScalarFunction { .. }
                | Expr::Case { .. }
                | Expr::Between { .. }
        )
    })
}

type PassthroughProjectMut<'a> = (&'a mut Vec<Expr>, &'a mut Schema);

fn unwrap_passthrough_project(
    plan: &mut LogicalPlan,
) -> Option<(&mut LogicalPlan, Option<PassthroughProjectMut<'_>>)> {
    if matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            ..
        }
    ) {
        return Some((plan, None));
    }
    if let LogicalPlan::Project {
        exprs,
        input,
        schema,
    } = plan
        && matches!(
            input.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                ..
            }
        )
    {
        let in_schema = input.schema();
        let all_passthrough = exprs.iter().zip(&schema.fields).all(|(e, out_f)| {
            let inner = e;
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = inner
            else {
                return false;
            };
            let Some(src_idx) = in_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return false;
            };
            let src_f = in_schema.field(src_idx);
            src_f.name == out_f.name && src_f.qualifier == out_f.qualifier && src_f.id == out_f.id
        });
        if all_passthrough {
            return Some((input.as_mut(), Some((exprs, schema))));
        }
    }
    None
}

fn has_unique_column_resolution(schema: &Schema) -> bool {
    schema.fields.iter().enumerate().all(|(idx, f)| {
        schema.resolve_column(
            f.id.unwrap_or(goose_ir::ColumnId::UNBOUND),
            f.qualifier.as_deref(),
            &f.name,
        ) == Some(idx)
    })
}

/// Pre-evaluates pure, infallible single-side disjuncts of a `Filter` over an `Inner` join
/// (optionally separated by a pure non-renaming pass-through `Project`) as a single `Boolean`
/// flag on that join input, avoiding re-evaluating multi-arm or expensive predicates on every
/// joined row and letting subsequent projection pruning drop columns only used by those arms.
#[stacksafe]
fn narrow_filter_disjunction(node: &mut LogicalPlan) -> bool {
    let LogicalPlan::Filter { predicate, input } = node else {
        return false;
    };
    let orig_filter_schema = input.schema();
    if !has_unique_column_resolution(&orig_filter_schema) {
        return false;
    }
    let Some((join_node, mut mid_proj)) = unwrap_passthrough_project(input.as_mut()) else {
        return false;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        schema: join_schema,
        ..
    } = join_node
    else {
        return false;
    };

    let left_schema = left.schema();
    let right_schema = right.schema();
    let can_push_right = has_unique_column_resolution(&right_schema);
    // Avoid pushing expensive disjuncts onto the probe side (`left`) when `right` is a filtered
    // input or sub-join, since unmatched probe rows would otherwise pay the pre-evaluation cost.
    let can_push_left = is_unfiltered_scan(right) && has_unique_column_resolution(&left_schema);
    if !can_push_right && !can_push_left {
        return false;
    }
    let conjuncts = split_conjunction(predicate.clone());

    let mut new_conjuncts = Vec::with_capacity(conjuncts.len());
    let mut pushed_left: Vec<(Field, Expr)> = Vec::new();
    let mut pushed_right: Vec<(Field, Expr)> = Vec::new();
    let mut changed = false;

    for conj in conjuncts {
        let arms = disjunction_arms(&conj);
        if arms.len() < 2 {
            new_conjuncts.push(conj);
            continue;
        }
        let mut right_arms: Vec<Expr> = Vec::new();
        let mut left_arms: Vec<Expr> = Vec::new();
        let mut mixed_arms: Vec<Expr> = Vec::new();
        for arm in arms {
            if !arm.is_deterministic_scalar() {
                mixed_arms.push(arm.clone());
                continue;
            }
            let mut r_slots = HashSet::new();
            let mut l_slots = HashSet::new();
            if collect_right_only_slots(arm, &left_schema, &right_schema, &mut r_slots)
                && !r_slots.is_empty()
                && goose_function::expr_is_infallible(arm, Some(&right_schema))
            {
                right_arms.push(arm.clone());
            } else if collect_right_only_slots(arm, &right_schema, &left_schema, &mut l_slots)
                && !l_slots.is_empty()
                && goose_function::expr_is_infallible(arm, Some(&left_schema))
            {
                left_arms.push(arm.clone());
            } else {
                mixed_arms.push(arm.clone());
            }
        }
        let push_side = |arms: Vec<Expr>,
                         target_schema: &Schema,
                         pushed: &mut Vec<(Field, Expr)>,
                         has_other: bool|
         -> (Option<Expr>, Vec<Expr>) {
            let worth = has_other
                && !arms.is_empty()
                && (arms.len() >= 2 || arms.iter().any(is_expensive_disjunct));
            if !worth {
                return (None, arms);
            }
            let pred = arms
                .clone()
                .into_iter()
                .reduce(Expr::or)
                .expect("non-empty arms");
            let Ok(out_field) = pred.to_field(target_schema) else {
                return (None, arms);
            };
            if out_field.data_type != DataType::Boolean {
                return (None, arms);
            }
            let id = next_column_id();
            let name = format!("__narrow_or_{}", id.0);
            let field = Field::new(name.clone(), DataType::Boolean, out_field.nullable).with_id(id);
            let flag_col = col_ref(&field);
            pushed.push((field, pred));
            (Some(flag_col), Vec::new())
        };

        let has_non_right = !left_arms.is_empty() || !mixed_arms.is_empty();
        let has_non_left = !right_arms.is_empty() || !mixed_arms.is_empty();
        let (r_flag, r_rest) = if can_push_right {
            push_side(right_arms, &right_schema, &mut pushed_right, has_non_right)
        } else {
            (None, right_arms)
        };
        let (l_flag, l_rest) = if can_push_left {
            push_side(left_arms, &left_schema, &mut pushed_left, has_non_left)
        } else {
            (None, left_arms)
        };
        if r_flag.is_none() && l_flag.is_none() {
            new_conjuncts.push(conj);
            continue;
        }
        let rebuilt = r_flag
            .into_iter()
            .chain(l_flag)
            .chain(r_rest)
            .chain(l_rest)
            .chain(mixed_arms)
            .reduce(Expr::or)
            .expect("non-empty rebuilt disjunction");
        new_conjuncts.push(rebuilt);
        changed = true;
    }

    if !changed {
        return false;
    }

    let mut new_left_fields = left_schema.fields.clone();
    if !pushed_left.is_empty() {
        let mut new_left_exprs: Vec<Expr> = left_schema.fields.iter().map(col_ref).collect();
        for (field, aliased_expr) in pushed_left {
            new_left_exprs.push(aliased_expr);
            new_left_fields.push(field.clone());
            if let Some((ref mut proj_exprs, ref mut proj_schema)) = mid_proj {
                proj_exprs.push(col_ref(&field));
                proj_schema.fields.push(field);
            }
        }
        let orig_left = left.take();
        **left = LogicalPlan::Project {
            exprs: new_left_exprs,
            input: Box::new(orig_left),
            schema: Schema::new(new_left_fields.clone()),
        };
    }

    let mut new_right_fields = right_schema.fields.clone();
    if !pushed_right.is_empty() {
        let mut new_right_exprs: Vec<Expr> = right_schema.fields.iter().map(col_ref).collect();
        for (field, aliased_expr) in pushed_right {
            new_right_exprs.push(aliased_expr);
            new_right_fields.push(field.clone());
            if let Some((ref mut proj_exprs, ref mut proj_schema)) = mid_proj {
                proj_exprs.push(col_ref(&field));
                proj_schema.fields.push(field);
            }
        }
        let orig_right = right.take();
        **right = LogicalPlan::Project {
            exprs: new_right_exprs,
            input: Box::new(orig_right),
            schema: Schema::new(new_right_fields.clone()),
        };
    }

    let mut new_join_fields = Vec::with_capacity(new_left_fields.len() + new_right_fields.len());
    new_join_fields.extend(new_left_fields);
    new_join_fields.extend(new_right_fields);
    *join_schema = Schema::new(new_join_fields);
    *predicate = combine_conjunction(new_conjuncts).expect("non-empty conjuncts");

    let wrapped_filter = node.take();
    let preserve_exprs: Vec<Expr> = orig_filter_schema.fields.iter().map(col_ref).collect();
    *node = LogicalPlan::Project {
        exprs: preserve_exprs,
        input: Box::new(wrapped_filter),
        schema: orig_filter_schema,
    };
    true
}

impl OptimizerRule for NarrowJoinProject {
    fn name(&self) -> &'static str {
        "NarrowJoinProject"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let res = transform_plan_up(plan, &mut |mut node| {
            let changed = narrow_project_node(&mut node) || narrow_filter_disjunction(&mut node);
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })?;
        Ok((res.data, res.transformed))
    }
}

#[stacksafe]
fn collect_right_only_slots(
    expr: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    out: &mut HashSet<usize>,
) -> bool {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            if left_schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some()
            {
                return false;
            }
            let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return false;
            };
            out.insert(slot);
            true
        }
        Expr::OuterColumn { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. } => false,
        Expr::Literal(_) => true,
        Expr::UnaryExpr { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Cast { expr, .. }
        | Expr::TryCast { expr, .. }
        | Expr::Try(expr) => collect_right_only_slots(expr, left_schema, right_schema, out),
        Expr::BinaryExpr { left, right, .. } => {
            collect_right_only_slots(left, left_schema, right_schema, out)
                && collect_right_only_slots(right, left_schema, right_schema, out)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && collect_right_only_slots(low, left_schema, right_schema, out)
                && collect_right_only_slots(high, left_schema, right_schema, out)
        }
        Expr::InList { expr, list, .. } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && list
                    .iter()
                    .all(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .as_deref()
                .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
                && when_then.iter().all(|(w, t)| {
                    collect_right_only_slots(w, left_schema, right_schema, out)
                        && collect_right_only_slots(t, left_schema, right_schema, out)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::ScalarFunction { args, .. } => args
            .iter()
            .all(|e| collect_right_only_slots(e, left_schema, right_schema, out)),
        _ => false,
    }
}

fn collect_referenced_right_slots(expr: &Expr, right_schema: &Schema, out: &mut HashSet<usize>) {
    let _ = expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            if let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) {
                out.insert(slot);
            } else if !id.is_bound() {
                for (slot, field) in right_schema.fields.iter().enumerate() {
                    if field.name == *name {
                        out.insert(slot);
                    }
                }
            }
        }
        false
    });
}

struct Candidate {
    inner: Expr,
    out_field: Field,
    right_slots: HashSet<usize>,
    proj_indices: Vec<usize>,
}

#[stacksafe]
fn try_narrow_side(
    exprs: &[Expr],
    other_schema: &Schema,
    target_schema: &Schema,
    condition: Option<&Expr>,
    target_is_left: bool,
) -> Option<(Vec<Expr>, Vec<Expr>, Schema, Schema)> {
    let mut pinned_slots = HashSet::new();
    if let Some(cond) = condition {
        collect_referenced_right_slots(cond, target_schema, &mut pinned_slots);
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut by_expr = HashMap::<_, usize>::new();
    for (proj_idx, expr) in exprs.iter().enumerate() {
        let inner = expr;
        let is_non_trivial = !matches!(inner, Expr::Column { .. } | Expr::Literal(_));
        let mut right_slots = HashSet::new();
        let target_only = is_non_trivial
            && collect_right_only_slots(inner, other_schema, target_schema, &mut right_slots)
            && !right_slots.is_empty();
        let infallible = target_only
            && inner.is_deterministic_scalar()
            && inner.is_infallible_with(
                Some(target_schema),
                false,
                &goose_function::scalar_is_total,
                Some((true, None)),
            );
        let out_field = if infallible {
            inner
                .to_field(target_schema)
                .ok()
                .filter(|f| f.data_type != DataType::Null)
        } else {
            None
        };
        if let Some(out_field) = out_field {
            let key = super::bindings::ExprKey::new(inner, target_schema)?;
            if let Some(&i) = by_expr.get(&key) {
                candidates[i].proj_indices.push(proj_idx);
            } else {
                by_expr.insert(key, candidates.len());
                candidates.push(Candidate {
                    inner: inner.clone(),
                    out_field,
                    right_slots,
                    proj_indices: vec![proj_idx],
                });
            }
        } else {
            collect_referenced_right_slots(expr, target_schema, &mut pinned_slots);
        }
    }

    if candidates.is_empty() {
        return None;
    }

    // Partition candidates into connected components over shared unpinned target slots.
    let mut slot_to_cands: HashMap<usize, Vec<usize>> = HashMap::new();
    for (ci, cand) in candidates.iter().enumerate() {
        for &slot in &cand.right_slots {
            if !pinned_slots.contains(&slot) {
                slot_to_cands.entry(slot).or_default().push(ci);
            }
        }
    }

    let mut visited = vec![false; candidates.len()];
    let mut pushed_cands = Vec::new();
    let mut freed_slots = HashSet::new();
    for start in 0..candidates.len() {
        if visited[start] {
            continue;
        }
        let mut stack = vec![start];
        visited[start] = true;
        let mut comp_cands = Vec::new();
        let mut comp_freed = HashSet::new();
        while let Some(ci) = stack.pop() {
            comp_cands.push(ci);
            for &slot in &candidates[ci].right_slots {
                if !pinned_slots.contains(&slot)
                    && comp_freed.insert(slot)
                    && let Some(neighbors) = slot_to_cands.get(&slot)
                {
                    for &ni in neighbors {
                        if !visited[ni] {
                            visited[ni] = true;
                            stack.push(ni);
                        }
                    }
                }
            }
        }
        if comp_freed.is_empty() {
            continue;
        }
        let saved_bytes: usize = comp_freed
            .iter()
            .map(|&s| target_schema.field(s).data_type.nominal_byte_width())
            .sum();
        let added_bytes: usize = comp_cands
            .iter()
            .map(|&ci| candidates[ci].out_field.data_type.nominal_byte_width())
            .sum();
        if saved_bytes > added_bytes {
            pushed_cands.extend(comp_cands);
            freed_slots.extend(comp_freed);
        }
    }

    if pushed_cands.is_empty() {
        return None;
    }
    pushed_cands.sort_unstable();

    let mut new_target_exprs = Vec::with_capacity(
        target_schema
            .len()
            .saturating_sub(freed_slots.len())
            .saturating_add(pushed_cands.len()),
    );
    let mut new_target_fields = Vec::with_capacity(new_target_exprs.capacity());
    for (slot, field) in target_schema.fields.iter().enumerate() {
        if !freed_slots.contains(&slot) {
            new_target_exprs.push(super::bindings::resolved_col_ref(target_schema, slot)?);
            new_target_fields.push(field.clone());
        }
    }

    let mut new_outer_exprs = exprs.to_vec();
    for ci in pushed_cands {
        let cand = &candidates[ci];
        let id = next_column_id();
        let name = format!("__narrow_{}", id.0);
        let field = Field::new(
            name,
            cand.out_field.data_type.clone(),
            cand.out_field.nullable,
        )
        .with_id(id);
        new_target_exprs.push(cand.inner.clone());
        for &proj_idx in &cand.proj_indices {
            new_outer_exprs[proj_idx] = col_ref(&field);
        }
        new_target_fields.push(field);
    }

    let new_target_schema = Schema::new(new_target_fields);
    let mut new_join_fields = Vec::with_capacity(other_schema.len() + new_target_schema.len());
    if target_is_left {
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
        new_join_fields.extend(other_schema.fields.iter().cloned());
    } else {
        new_join_fields.extend(other_schema.fields.iter().cloned());
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
    }
    let new_join_schema = Schema::new(new_join_fields);

    Some((
        new_outer_exprs,
        new_target_exprs,
        new_target_schema,
        new_join_schema,
    ))
}
