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

use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::column_slot;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::column_at;
use crate::support::bindings::map_columns;
use crate::support::bindings::slot;

pub struct LimitPushdown;

impl OptimizerRule for LimitPushdown {
    fn name(&self) -> &'static str {
        "LimitPushdown"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::LimitPushdown)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        if !has_fetch_limit(&plan) {
            return Ok((plan, false, Some(root_id)));
        }
        let res = push_in_scope(plan, memo, ScopeId::EMPTY)?;
        let out_id = (!res.transformed).then_some(root_id);
        Ok((res.data, res.transformed, out_id))
    }
}

#[stacksafe::stacksafe]
fn has_fetch_limit(plan: &LogicalPlan) -> bool {
    if matches!(
        plan,
        LogicalPlan::Limit { fetch: Some(_), .. }
            | LogicalPlan::Join {
                kind: JoinKind::Regular(JoinType::Single),
                condition: None,
                ..
            }
    ) {
        return true;
    }
    let mut found = false;
    let Ok(()) = plan.try_for_each_child(|child| {
        if !found && has_fetch_limit(child) {
            found = true;
        }
        Ok::<_, std::convert::Infallible>(())
    });
    found
}

#[stacksafe::stacksafe]
fn push_in_scope(
    mut plan: LogicalPlan,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let mut cur_scope = scope;
        let mut changed = false;
        for def in ctes {
            let def_scope = memo.mask_scope(cur_scope, def.id);
            let result = push_in_scope(def.plan.take(), memo, def_scope)?;
            changed |= result.transformed;
            def.plan = result.data;
            let def_id = memo.intern(&def.plan);
            let _ = memo.properties_for_id(&def.plan, def_id, def_scope);
            cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
        }
        let result = push_in_scope(body.take(), memo, cur_scope)?;
        **body = result.data;
        return Ok(Transformed {
            data: plan,
            transformed: changed || result.transformed,
        });
    }
    let children = map_plan_children(plan, |child| push_in_scope(child, memo, scope))?;
    let mut result = push_node(children.data, memo, scope);
    result.transformed |= children.transformed;
    Ok(result)
}

#[stacksafe::stacksafe]
fn push_node(
    mut node: LogicalPlan,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> Transformed<LogicalPlan> {
    let changed = match &mut node {
        LogicalPlan::Limit {
            input,
            skip,
            fetch: Some(fetch),
        } => {
            let bound = skip.saturating_add(*fetch);
            let mut crossed_project = false;
            let mut child = input.as_mut();
            while let LogicalPlan::Project { input, exprs, .. } = child {
                let schema = input.schema_ref();
                if !exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&schema)))
                {
                    return Transformed::no(node);
                }
                crossed_project = true;
                child = input;
            }
            match child {
                LogicalPlan::TableScan(spec)
                    if *skip == 0
                        && spec.filters.is_empty()
                        && spec.limit.is_none_or(|old| old > bound) =>
                {
                    spec.limit = Some(bound);
                    true
                }
                LogicalPlan::Sort {
                    input: source,
                    exprs,
                } => {
                    // An empty ordered limit must not skip key evaluation performed by Sort.
                    if bound == 0 {
                        let schema = source.schema_ref();
                        if !exprs
                            .iter()
                            .all(|s| goose_function::expr_is_infallible(&s.expr, Some(&schema)))
                        {
                            return Transformed::no(node);
                        }
                    }
                    let pushed = push_order(source, exprs, bound, memo, scope);
                    if crossed_project {
                        *child = LogicalPlan::Limit {
                            input: Box::new(LogicalPlan::Sort {
                                input: Box::new(source.take()),
                                exprs: std::mem::take(exprs),
                            }),
                            skip: 0,
                            fetch: Some(bound),
                        };
                        if *skip == 0 {
                            return Transformed::yes(input.take());
                        }
                        true
                    } else {
                        pushed
                    }
                }
                LogicalPlan::Union { inputs, .. } => {
                    bound_branches(inputs, bound, None, memo, scope)
                }
                LogicalPlan::Join {
                    left,
                    right,
                    kind: JoinKind::Regular(JoinType::Cross),
                    condition: None,
                    ..
                } if bound > 0 => {
                    let left_changed = bound_branch(left, bound, None, memo, scope);
                    let right_changed = bound_branch(right, bound, None, memo, scope);
                    left_changed || right_changed
                }
                LogicalPlan::Join {
                    left,
                    right,
                    kind: JoinKind::Regular(join_type @ (JoinType::Left | JoinType::Right)),
                    condition,
                    schema,
                } if bound > 0 => {
                    let (preserved, nullable) = match join_type {
                        JoinType::Left => (left, right),
                        JoinType::Right => (right, left),
                        _ => unreachable!(),
                    };
                    let cond_infallible = condition
                        .as_ref()
                        .is_none_or(|c| goose_function::expr_is_infallible(c, Some(schema)));
                    if cond_infallible && memo.properties(nullable, scope).infallible {
                        bound_branch(preserved, bound, None, memo, scope)
                    } else {
                        false
                    }
                }
                _ => false,
            }
        }
        LogicalPlan::Join {
            right,
            kind: JoinKind::Regular(JoinType::Single),
            condition: None,
            ..
        } => {
            // An uncorrelated scalar subquery only distinguishes 0, 1, or >1 rows.
            bound_branch(right, 2, None, memo, scope)
        }
        _ => false,
    };
    Transformed {
        data: node,
        transformed: changed,
    }
}

// Aliases and direct output slots can change both names and column IDs.
// Resolve each reference by position, retaining direction and NULL placement.
fn remap(
    keys: &[SortExpr],
    output: &Schema,
    source: &Schema,
    position: impl Fn(usize) -> Option<usize>,
) -> Option<Vec<SortExpr>> {
    keys.iter()
        .map(|key| {
            let expr = map_columns(&key.expr, |c| {
                let i = slot(c, output)?;
                let j = position(i)?;
                let reference = column_at(source, j)?;
                (source.field(j).data_type == output.field(i).data_type).then_some(reference)
            })?;
            Some(SortExpr::new(expr, key.asc, key.nulls_first))
        })
        .collect()
}

fn push_order(
    mut child: &mut LogicalPlan,
    keys: &[SortExpr],
    fetch: usize,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> bool {
    if keys.iter().any(|key| !key.expr.is_deterministic_scalar()) {
        return false;
    }
    let mut keys = std::borrow::Cow::Borrowed(keys);
    loop {
        let mapped = match child {
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let source = input.schema_ref();
                if !exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&source)))
                {
                    return false;
                }
                let mapped = remap(&keys, schema, &source, |i| {
                    column_slot(exprs.get(i)?, &source)
                });
                child = input;
                mapped
            }
            LogicalPlan::Union { inputs, schema } => {
                let Some(orders) = inputs
                    .iter()
                    .map(|p| remap(&keys, schema, &p.schema_ref(), Some))
                    .collect::<Option<Vec<_>>>()
                else {
                    return false;
                };
                return bound_branches(inputs, fetch, Some(orders), memo, scope);
            }
            LogicalPlan::Join {
                left,
                right,
                kind: JoinKind::Regular(join_type @ (JoinType::Left | JoinType::Right)),
                condition,
                schema,
            } => {
                let preserve_left = *join_type == JoinType::Left;
                let ls = left.schema_ref();
                let rs = right.schema_ref();
                let left_len = ls.len();
                let (preserved_schema, nullable_schema, preserved_offset) = if preserve_left {
                    (&ls, &rs, 0usize)
                } else {
                    (&rs, &ls, left_len)
                };
                let preserved_len = preserved_schema.len();
                let Some(mapped_keys) = remap(&keys, schema, preserved_schema, |i| {
                    (i >= preserved_offset && i < preserved_offset + preserved_len)
                        .then(|| i - preserved_offset)
                }) else {
                    return false;
                };
                if !condition
                    .as_ref()
                    .is_none_or(|c| goose_function::expr_is_infallible(c, Some(schema)))
                {
                    return false;
                }
                let (on, _) = crate::support::bindings::split_join_condition_infallible(
                    condition.as_ref(),
                    &ls,
                    &rs,
                );
                let nullable_keys: Vec<usize> = on
                    .iter()
                    .filter_map(|(l, r)| {
                        let (p_expr, n_expr) = if preserve_left { (l, r) } else { (r, l) };
                        (p_expr.is_deterministic_scalar()
                            && p_expr.data_type(preserved_schema).ok()?
                                == n_expr.data_type(nullable_schema).ok()?)
                        .then(|| slot(n_expr, nullable_schema))?
                    })
                    .collect();
                drop(ls);
                drop(rs);
                let (preserved, nullable) = if preserve_left {
                    (left, right)
                } else {
                    (right, left)
                };
                let nullable_props = memo.properties(nullable, scope);
                if (fetch == 0 && !nullable_props.infallible)
                    || !nullable_props.unique_on(&nullable_keys)
                {
                    return false;
                }
                return bound_branch(preserved, fetch, Some(mapped_keys), memo, scope);
            }
            _ => return false,
        };
        let Some(mapped) = mapped else { return false };
        keys = std::borrow::Cow::Owned(mapped);
    }
}

fn bound_branch(
    branch: &mut LogicalPlan,
    fetch: usize,
    order: Option<Vec<SortExpr>>,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> bool {
    if memo
        .properties(branch, scope)
        .max_rows
        .is_some_and(|n| n <= fetch)
    {
        return false;
    }
    let input = Box::new(branch.take());
    let bounded = match order {
        Some(exprs) => LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Sort { input, exprs }),
            skip: 0,
            fetch: Some(fetch),
        },
        None => LogicalPlan::Limit {
            input,
            skip: 0,
            fetch: Some(fetch),
        },
    };
    // The subtree was already visited. Only the new bound needs pushing.
    *branch = push_node(bounded, memo, scope).data;
    true
}

// A branch can contribute at most K rows to the global prefix. The outer
// operator still merges candidates and applies any offset exactly once.
fn bound_branches(
    inputs: &mut [LogicalPlan],
    fetch: usize,
    orders: Option<Vec<Vec<SortExpr>>>,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> bool {
    let mut changed = false;
    let mut orders = orders.into_iter().flatten();
    for branch in inputs {
        changed |= bound_branch(branch, fetch, orders.next(), memo, scope);
    }
    changed
}
