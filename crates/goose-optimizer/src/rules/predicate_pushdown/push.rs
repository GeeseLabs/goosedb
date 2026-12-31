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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::plan::validate_default_groups_with_sets;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction;
use goose_ir::split_conjunction_ref;

use crate::algebra::CteBlockAnalysis;
use crate::algebra::join_exprs_safe;
use crate::algebra::join_exprs_safe_with_output;
use crate::rules::predicate_pushdown::FilterPushCtx;
use crate::rules::predicate_pushdown::JoinColumns;
use crate::rules::predicate_pushdown::JoinSide;
use crate::rules::predicate_pushdown::PartitionKeys;
use crate::rules::predicate_pushdown::implied::legacy_join_side;
use crate::rules::predicate_pushdown::implied::push_implied_in;
use crate::rules::predicate_pushdown::push_child_filter_tracked;
use crate::rules::predicate_pushdown::safety::MAX_PROJECTED_PREDICATE_BYTES;
use crate::rules::predicate_pushdown::safety::MappedConjunctOptions;
use crate::rules::predicate_pushdown::safety::aggr_exprs_safe_for_pushdown;
use crate::rules::predicate_pushdown::safety::branch_column;
use crate::rules::predicate_pushdown::safety::build_pushdown_map;
use crate::rules::predicate_pushdown::safety::conjuncts_need_new_key_proof;
use crate::rules::predicate_pushdown::safety::existing_filter_nodes;
use crate::rules::predicate_pushdown::safety::expr_is_total_for_filter;
use crate::rules::predicate_pushdown::safety::legacy_key_sets;
use crate::rules::predicate_pushdown::safety::partition_filter;
use crate::rules::predicate_pushdown::safety::predicate_bytes;
use crate::rules::predicate_pushdown::safety::project_exprs_non_volatile;
use crate::rules::predicate_pushdown::safety::project_siblings_crossable;
use crate::rules::predicate_pushdown::safety::rejected_constants;
use crate::rules::predicate_pushdown::safety::schema_has_unique_legacy_keys;
use crate::rules::predicate_pushdown::safety::schema_legacy_key_collisions;
use crate::rules::predicate_pushdown::safety::split_mapped_conjuncts;
use crate::rules::predicate_pushdown::safety::split_ordered;
use crate::rules::predicate_pushdown::safety::unnest_arg_is_safe_array;
use crate::rules::predicate_pushdown::safety::window_exprs_are_infallible;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_CROSS_INSIDE_STEPS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_PROJECT_PROPERTY_WALKS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_SCAN_FILTER_PROBES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_SINGLE_RIGHT_DERIVATIONS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_UNION_COPY_BYTES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_UNNEST_COLUMNS;
use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;
use crate::support::bindings::map_columns;
use crate::support::bindings::slot;
use crate::support::bindings::wrap_filter;
use crate::support::disjunction::scan_bounds;
use crate::support::disjunction::side_predicate_by;
use crate::support::offset;

fn expr_slot_span(expr: &Expr, schema: &Schema) -> Option<(usize, usize)> {
    let mut span: Option<(usize, usize)> = None;
    let mut failed = false;
    expr.any_expr(&mut |e| {
        if let Expr::Column { .. } = e {
            let Some(i) = slot(e, schema) else {
                failed = true;
                return true;
            };
            span = Some(match span {
                Some((lo, hi)) => (lo.min(i), hi.max(i)),
                None => (i, i),
            });
        }
        false
    });
    (!failed).then_some(span).flatten()
}

pub(crate) fn is_cross_side_in_join(
    pred: &Expr,
    target: &LogicalPlan,
    target_schema: &Schema,
    analysis: &mut CteBlockAnalysis,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = pred
    else {
        return false;
    };
    let (Some((mut a_lo, mut a_hi)), Some((mut b_lo, mut b_hi))) = (
        expr_slot_span(a, target_schema),
        expr_slot_span(b, target_schema),
    ) else {
        return false;
    };
    let mut visited = Vec::new();
    let mut cur = target;
    let result = loop {
        let ptr = std::ptr::from_ref(cur) as usize;
        let spans = [a_lo, a_hi, b_lo, b_hi];
        if let Some(cached) = analysis.get_cross_eq(ptr, &spans) {
            break cached;
        }
        #[cfg(feature = "test-utils")]
        TEST_CROSS_INSIDE_STEPS.with(|c| c.set(c.get() + 1));
        visited.push((ptr, spans));
        match cur {
            LogicalPlan::Join {
                left: il,
                right: ir,
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                condition: icond,
                ..
            } => {
                if icond.is_some()
                    && !join_exprs_safe(&il.schema_ref(), &ir.schema_ref(), icond.as_ref())
                {
                    break false;
                }
                let lw = analysis.cached_schema_len(il);
                let a_left = a_hi < lw;
                let a_right = a_lo >= lw;
                let b_left = b_hi < lw;
                let b_right = b_lo >= lw;
                if (a_left && b_right) || (a_right && b_left) {
                    break true;
                }
                if a_left && b_left {
                    cur = il;
                } else if a_right && b_right {
                    a_lo -= lw;
                    a_hi -= lw;
                    b_lo -= lw;
                    b_hi -= lw;
                    cur = ir;
                } else {
                    break false;
                }
            }
            LogicalPlan::Filter {
                input: fin,
                predicate: fpred,
            } if expr_is_infallible(fpred, Some(&fin.schema_ref())) => {
                cur = fin;
            }
            _ => break false,
        }
    };
    for (ptr, spans) in visited {
        analysis.set_cross_eq(ptr, spans, result);
    }
    result
}

// Each set-operation edge creates a new predicate, including edges between
// binary UNION nodes. Reserve the whole fan-out before copying into the first arm.
#[stacksafe::stacksafe]
pub(crate) fn reserve_set_copies(plan: &LogicalPlan, remaining: &mut usize) -> Result<(), ()> {
    match plan {
        LogicalPlan::Union { inputs, .. } => {
            *remaining = remaining.checked_sub(inputs.len()).ok_or(())?;
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
            condition: Some(_),
            ..
        } => {
            *remaining = remaining.checked_sub(2).ok_or(())?;
        }
        LogicalPlan::WithCtes { body, .. } => return reserve_set_copies(body, remaining),
        LogicalPlan::Limit { .. } => {
            return Ok(());
        }
        _ => {}
    }
    plan.try_for_each_child(|child| reserve_set_copies(child, remaining))
}

fn null_safe_left_to_right_map(
    filter: Option<&Expr>,
    ls: &Schema,
    rs: &Schema,
) -> (bool, HashMap<usize, usize>) {
    let mut has_null_safe = false;
    let mut map = HashMap::new();
    let Some(expr) = filter else {
        return (false, map);
    };
    for term in split_conjunction_ref(expr) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = term
        {
            has_null_safe = true;
            if let Some((l_idx, r_idx)) = goose_ir::properties::equal_slots(left, right, ls, rs)
                .or_else(|| goose_ir::properties::equal_slots(right, left, ls, rs))
                && is_substitutable_eq_type(&ls.field(l_idx).data_type)
            {
                map.insert(l_idx, r_idx);
            }
        }
    }
    (has_null_safe, map)
}

pub(crate) fn push_filter_through(
    mut input: LogicalPlan,
    predicate: Expr,
    ctx: &mut FilterPushCtx<'_>,
    known_child_nodes: Option<usize>,
) -> Result<(Transformed<LogicalPlan>, Option<usize>), IrError> {
    let FilterPushCtx {
        scope,
        definitions,
        analysis,
        allow_inverse,
        stats,
    } = ctx;
    let allow_inverse = *allow_inverse;
    let stats = *stats;
    let definitions = *definitions;
    // A scan can recheck a predicate, and a join can multiply its input rows.
    // Keep volatile calls and their short-circuit guards together at the filter.
    if !predicate.is_deterministic_scalar() {
        return Ok((
            Transformed::no(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }),
            None,
        ));
    }
    if matches!(
        input,
        LogicalPlan::Union { .. }
            | LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
                condition: Some(_),
                ..
            }
    ) {
        let mut remaining = MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(&predicate);
        if reserve_set_copies(&input, &mut remaining).is_err() {
            return Ok((
                Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }),
                None,
            ));
        }
    }
    match &mut input {
        LogicalPlan::Unnest {
            input: child,
            fields,
            outer_on,
            exprs,
            ..
        } => {
            let mut schema = child.schema();
            schema.fields.extend(fields.iter().cloned());
            let source = child.schema_ref();
            let args_safe = exprs.iter().all(|e| unnest_arg_is_safe_array(e, &source));
            let child_safe = args_safe && analysis.is_safe_plan(child, scope);
            let outer_safe = outer_on
                .as_ref()
                .is_none_or(|on| expr_is_infallible(on, Some(&schema)) && child_safe);
            let conjuncts = split_conjunction_ref(&predicate);
            let (push, keep) = split_ordered(&conjuncts, &schema, |pred| {
                let mut referenced = false;
                let mut legacy = true;
                let outside = pred.any_expr(&mut |e| {
                    if !matches!(e, Expr::Column { .. }) {
                        return false;
                    }
                    #[cfg(feature = "test-utils")]
                    TEST_UNNEST_COLUMNS.set(TEST_UNNEST_COLUMNS.get() + 1);
                    referenced = true;
                    let Some(i) = slot(e, &source) else {
                        return true;
                    };
                    legacy &= column_id(e).and_then(|key| source.index_of_id(key)) == Some(i);
                    slot(e, &schema) != Some(i)
                });
                // A new binding must not filter away a non-array input or
                // suppress an error in the enclosing plan.
                let allowed = if legacy {
                    child_safe
                        || (outer_on.is_none()
                            && crate::algebra::expr_is_structurally_infallible(pred))
                } else {
                    allow_inverse && child_safe
                };
                (allowed
                    && outer_safe
                    && expr_is_infallible(pred, Some(&schema))
                    && referenced
                    && !outside)
                    .then(|| pred.clone())
            });
            if !push_child_filter_tracked(child, push, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(known_child_nodes).flatten();
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Window {
            input: child,
            window_exprs,
            schema,
            ..
        } => {
            // A partition limit drops rows, so only an infallible conjunct may see them.
            let child_schema = child.schema_ref();
            let safe = window_exprs_are_infallible(window_exprs, &child_schema);
            let partitions: Vec<_> = window_exprs
                .iter()
                .map(|w| PartitionKeys::new(&w.partition_by, &child_schema))
                .collect();
            let mut cached_child_infallible: Option<bool> = None;
            let conjuncts = split_conjunction_ref(&predicate);
            let (push, keep) = split_ordered(&conjuncts, schema, |c| {
                (safe
                    && partition_filter(c, schema, &child_schema, &partitions, || {
                        allow_inverse
                            && *cached_child_infallible
                                .get_or_insert_with(|| analysis.is_safe_plan(child, scope))
                    }))
                .then(|| c.clone())
            });
            if !push_child_filter_tracked(child, push, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(known_child_nodes).flatten();
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Union { inputs, schema } => {
            let branches: Vec<_> = inputs.iter().map(LogicalPlan::schema).collect();
            let legacy_union_only =
                !allow_inverse || !inputs.iter().all(|b| analysis.is_safe_plan(b, scope));
            if legacy_union_only {
                let legacy_eligible = schema_has_unique_legacy_keys(schema)
                    && branches.iter().all(|b| {
                        b.len() == schema.len()
                            && schema
                                .fields
                                .iter()
                                .zip(&b.fields)
                                .all(|(o, f)| o.data_type == f.data_type)
                            && schema_has_unique_legacy_keys(b)
                    });
                if !legacy_eligible {
                    return Ok((
                        Transformed::no(LogicalPlan::Filter {
                            input: Box::new(input),
                            predicate,
                        }),
                        None,
                    ));
                }
            }
            let conjuncts = split_conjunction_ref(&predicate);
            let (push, keep) = split_ordered(&conjuncts, schema, |c| {
                (expr_is_infallible(c, Some(schema))
                    && map_columns(c, |e| {
                        let f = schema.field(slot(e, schema)?);
                        if legacy_union_only && column_id(e) != Some(f.column_id()) {
                            return None;
                        }
                        branches
                            .iter()
                            .all(|b| branch_column(e, schema, b).is_some())
                            .then(|| col_ref(f))
                    })
                    .is_some())
                .then(|| c.clone())
            });
            let Some(pushed) = combine_conjunction(push) else {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            };
            for (branch_plan, branch) in inputs.iter_mut().zip(branches) {
                let mapped = map_columns(&pushed, |e| branch_column(e, schema, &branch)).unwrap();
                #[cfg(feature = "test-utils")]
                TEST_UNION_COPY_BYTES.set(TEST_UNION_COPY_BYTES.get() + predicate_bytes(&mapped));
                push_child_filter_tracked(branch_plan, vec![mapped], analysis);
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::TableScan(spec) if spec.limit.is_none() => {
            let schema = crate::support::bindings::scan_schema(spec);
            let mut conjuncts = split_conjunction_ref(&predicate);
            if let Some(indices) = &spec.projection {
                let projected = schema.project(indices)?;
                conjuncts.retain(|e| {
                    crate::support::bindings::same_scan_slots(e, &projected, &schema, indices)
                });
            }
            let index = SchemaSlotIndex::new(&schema);
            let key = |e: &Expr| {
                #[cfg(feature = "test-utils")]
                TEST_SCAN_FILTER_PROBES.with(|c| c.set(c.get() + 1));
                ExprKey::with_index(e, &index)
            };
            let mut seen: HashSet<_> = spec.filters.iter().filter_map(key).collect();
            let mut added = false;
            let bounds = conjuncts
                .iter()
                .flat_map(|c| scan_bounds(c, &schema))
                .collect::<Vec<_>>();
            for c in conjuncts {
                // Keep unresolved predicates in the executable filter only.
                if key(c).is_some_and(|k| seen.insert(k)) {
                    spec.filters.push(c.clone());
                    added = true;
                }
            }
            for bound in bounds {
                if key(&bound).is_some_and(|k| seen.insert(k)) {
                    spec.filters.push(bound);
                    added = true;
                }
            }
            let filter_node = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            if added {
                Ok((Transformed::yes(filter_node), None))
            } else {
                Ok((Transformed::no(filter_node), None))
            }
        }
        LogicalPlan::Filter {
            input: inner,
            predicate: inner_pred,
        } => {
            let mut merged = split_conjunction(inner_pred.take());
            {
                let schema = inner.schema_ref();
                let mut seen: HashSet<_> = merged
                    .iter()
                    .filter_map(|p| ExprKey::new(p, &schema))
                    .collect();
                merged.extend(
                    split_conjunction(predicate)
                        .into_iter()
                        .filter(|c| ExprKey::new(c, &schema).is_none_or(|k| seen.insert(k))),
                );
            }
            let combined = combine_conjunction(merged).unwrap();
            analysis.forget_node(inner.as_ref());
            let mut next_ctx = FilterPushCtx {
                scope,
                definitions,
                analysis,
                allow_inverse,
                stats,
            };
            let (res, next_known) =
                push_filter_through(inner.take(), combined, &mut next_ctx, None)?;
            Ok((Transformed::yes(res.data), next_known))
        }
        LogicalPlan::Project {
            input: proj_input,
            exprs,
            schema,
        } => {
            // A projection containing any volatile expression acts as a
            // pushdown barrier: discarding rows before it changes how many
            // times volatile calls run and shifts values seen by surviving rows.
            if !project_exprs_non_volatile(exprs) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let source = proj_input.schema_ref();
            let mut mapping = build_pushdown_map(schema, exprs, &source);
            // A slot can be unambiguous by qualifier even when its output key
            // is duplicated. Substituting it can skip evaluation of a sibling.
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            let conjuncts = split_conjunction_ref(&predicate);
            let needs_proof = conjuncts_need_new_key_proof(&conjuncts, schema, &collisions);
            let child_safe_fast =
                needs_proof && allow_inverse && analysis.is_safe_plan(proj_input, scope);
            let mut proof = None;
            let mut prove_siblings = || {
                #[cfg(feature = "test-utils")]
                TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(c.get() + 1));
                let props = LogicalProperties::in_scope_mut(proj_input, scope);
                let siblings = project_siblings_crossable(exprs, &source, Some(&props));
                let inverse =
                    siblings && (props.infallible || analysis.is_safe_plan(proj_input, scope));
                (props, siblings, inverse)
            };
            if needs_proof {
                // Fast path: check enclosing safety, memoized child safety, and local
                // expression crossability before walking the subtree for LogicalProperties.
                let new_key_safe = child_safe_fast
                    && (project_siblings_crossable(exprs, &source, None)
                        || proof.get_or_insert_with(&mut prove_siblings).2);
                if !new_key_safe {
                    exact_keys_only = true;
                    for (i, entry) in mapping.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            let existing = known_child_nodes.unwrap_or_else(|| existing_filter_nodes(proj_input));
            let (pushable, keep) = split_mapped_conjuncts(
                &conjuncts,
                schema,
                proj_input,
                &mapping,
                MappedConjunctOptions {
                    coarse: None,
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |c| {
                    if !allow_inverse || !offset::may_invert(c, schema, exprs) {
                        return None;
                    }
                    let (props, _, inverse_safe) = proof.get_or_insert_with(&mut prove_siblings);
                    (*inverse_safe)
                        .then(|| offset::inverse(c, schema, exprs, proj_input, props))
                        .flatten()
                },
            );
            if !push_child_filter_tracked(proj_input, pushable, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Aggregate {
            default_groups,
            input: agg_input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let source = agg_input.schema_ref();
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            let count = default_groups.len();
            let sets_count = grouping_sets.len();
            let mut pruned = false;
            let conjuncts = split_conjunction_ref(&predicate);
            if count > 0 || sets_count > 0 {
                let valid = validate_default_groups_with_sets(
                    default_groups,
                    group_exprs,
                    grouping_sets,
                    &source,
                    schema,
                )
                .is_ok();
                if !valid
                    || !group_exprs
                        .iter()
                        .all(|e| expr_is_infallible(e, Some(&source)))
                    || !aggr_exprs_safe_for_pushdown(
                        aggr_exprs, agg_input, &source, schema, key_count,
                    )
                {
                    return Ok((
                        Transformed::no(LogicalPlan::Filter {
                            input: Box::new(input),
                            predicate,
                        }),
                        None,
                    ));
                }
                let child_safe = analysis.is_safe_plan(agg_input, scope);
                if count > 0 && !child_safe {
                    return Ok((
                        Transformed::no(LogicalPlan::Filter {
                            input: Box::new(input),
                            predicate,
                        }),
                        None,
                    ));
                }
                if expr_is_infallible(&predicate, Some(schema)) {
                    let rejects = rejected_constants(&conjuncts, schema);
                    if count > 0 && allow_inverse {
                        default_groups.retain(|row| {
                            !row.iter()
                                .take(key_count)
                                .enumerate()
                                .any(|(i, v)| rejects(i, v))
                        });
                    }
                    if sets_count > 0 {
                        let dead_set = |set: &goose_ir::GroupingSet| {
                            rejects(group_exprs.len(), &ScalarValue::Int64(set.id))
                                || (0..group_exprs.len()).any(|i| {
                                    !set.keys.contains(&i)
                                        && rejects(
                                            i,
                                            &ScalarValue::Null(schema.field(i).data_type.clone()),
                                        )
                                })
                        };
                        if grouping_sets.iter().all(dead_set) {
                            if child_safe && allow_inverse && default_groups.is_empty() {
                                analysis.forget_subtree(agg_input);
                                return Ok((
                                    Transformed::yes(LogicalPlan::empty(schema.clone())),
                                    None,
                                ));
                            }
                        } else if default_groups.is_empty() || allow_inverse {
                            grouping_sets.retain(|set| !dead_set(set));
                        }
                    }
                }
                pruned = count != default_groups.len() || sets_count != grouping_sets.len();
                if !child_safe && sets_count > 0 {
                    return Ok((
                        Transformed {
                            data: LogicalPlan::Filter {
                                input: Box::new(input),
                                predicate,
                            },
                            transformed: pruned,
                        },
                        None,
                    ));
                }
            }
            if group_exprs.is_empty() || !default_groups.is_empty() {
                return Ok((
                    Transformed {
                        data: LogicalPlan::Filter {
                            input: Box::new(input),
                            predicate,
                        },
                        transformed: pruned,
                    },
                    None,
                ));
            }
            let mut group_map = build_pushdown_map(schema, group_exprs, &source);
            if !grouping_sets.is_empty() {
                for (i, entry) in group_map.iter_mut().take(group_exprs.len()).enumerate() {
                    if !grouping_sets.iter().all(|s| s.keys.contains(&i))
                        || (!allow_inverse && !matches!(entry, Some(Expr::Column { .. })))
                    {
                        *entry = None;
                    }
                }
            }
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            if conjuncts_need_new_key_proof(&conjuncts, schema, &collisions) {
                let agg_safe = allow_inverse
                    && (count > 0
                        || sets_count > 0
                        || (analysis.is_safe_plan(agg_input, scope)
                            && group_exprs
                                .iter()
                                .all(|e| expr_is_infallible(e, Some(&source)))
                            && aggr_exprs_safe_for_pushdown(
                                aggr_exprs, agg_input, &source, schema, key_count,
                            )));
                if !agg_safe {
                    exact_keys_only = true;
                    for (i, entry) in group_map.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            // Grouping merges -0.0 with 0.0, so aggregates see members a filter could split.
            let coarse = schema
                .fields
                .iter()
                .take(key_count)
                .map(|f| !is_substitutable_eq_type(&f.data_type))
                .collect::<Vec<_>>();
            let existing = if pruned {
                existing_filter_nodes(agg_input)
            } else {
                known_child_nodes.unwrap_or_else(|| existing_filter_nodes(agg_input))
            };
            let (pushable, keep) = split_mapped_conjuncts(
                &conjuncts,
                schema,
                agg_input,
                &group_map,
                MappedConjunctOptions {
                    coarse: Some(&coarse),
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |_| None,
            );
            let pushed_child = push_child_filter_tracked(agg_input, pushable, analysis);
            if !pushed_child {
                return Ok((
                    Transformed {
                        data: LogicalPlan::Filter {
                            input: Box::new(input),
                            predicate,
                        },
                        transformed: pruned,
                    },
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            schema,
            ..
        } => {
            // An unmatched left row may not reach this filter, so a pushed conjunct
            // must not fail on it. Newly enabled qualified/duplicate-slot
            // classifications also require both join inputs to be safe so neither
            // the left push nor subsequent equivalence propagation can suppress errors.
            let columns = JoinColumns::new(left, right, Some((schema, asof.join_type.into())));
            let mut legacy_keys = None;
            let both_sides_safe = allow_inverse
                && analysis.is_safe_plan(left, scope)
                && analysis.is_safe_plan(right, scope);
            let conjuncts = split_conjunction_ref(&predicate);
            let (push_left, keep) = split_ordered(&conjuncts, schema, |c| {
                (columns.side(c) == JoinSide::Left
                    && goose_function::expr_is_infallible(c, Some(schema))
                    && (both_sides_safe || {
                        let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                        legacy_join_side(c, lk, rk) == JoinSide::Left
                    }))
                .then(|| c.clone())
            });
            if !push_child_filter_tracked(left, push_left, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            let mut join_type = kind.schema_join_type();
            // A WHERE restriction may remove a pair before its ON residual runs.
            let ls = left.schema();
            let rs = right.schema();
            let out_opt =
                matches!(join_type, JoinType::Inner | JoinType::Cross).then_some(schema as &Schema);
            if !join_exprs_safe_with_output(&ls, &rs, out_opt, condition.as_ref()) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let conjuncts = split_conjunction_ref(&predicate);
            let columns = JoinColumns::from_schemas(
                Cow::Owned(ls),
                Cow::Owned(rs),
                Some((schema, join_type)),
            );
            let mut single_right_at_most_one = None;
            let mut push_left = Vec::new();
            let mut push_right = Vec::new();
            let mut keep_above = Vec::new();
            let mut pushed_any = false;
            let mut saw_fallible_keep = false;
            let key_pair = |a: &Expr, b: &Expr| {
                let left = ExprKey::new(a, &columns.left_schema)?;
                let right = ExprKey::new(b, &columns.right_schema)?;
                Some((left, right))
            };
            type SplitState = (
                Vec<(Expr, Expr)>,
                Vec<Expr>,
                HashSet<(ExprKey, ExprKey)>,
                HashSet<ExprKey>,
            );
            let mut split_state: Option<SplitState> = None;
            let init_split_state = || {
                let (cur_on, cur_res) = crate::support::bindings::split_join_condition_infallible(
                    condition.as_ref(),
                    &columns.left_schema,
                    &columns.right_schema,
                );
                let cur_res_parts = cur_res.map(split_conjunction).unwrap_or_default();
                let on_idx = cur_on.iter().filter_map(|(a, b)| key_pair(a, b)).collect();
                let res_idx = cur_res_parts
                    .iter()
                    .filter_map(|part| ExprKey::new(part, schema))
                    .collect();
                (cur_on, cur_res_parts, on_idx, res_idx)
            };
            let mut condition_dirty = false;
            let mut legacy_keys: Option<(HashSet<ColumnId>, HashSet<ColumnId>)> = None;
            let mut null_safe_mirror: Option<(bool, HashMap<usize, usize>)> = None;

            for c_ref in conjuncts {
                let mut c = c_ref.clone();
                let side = columns.side(&c);
                if side == JoinSide::Both
                    && !saw_fallible_keep
                    && matches!(join_type, JoinType::Inner | JoinType::Cross)
                    && let Some(separated) = offset::separate_additive_equality(
                        &c,
                        left,
                        right,
                        &columns,
                        definitions,
                        stats,
                        &mut analysis.bounds,
                    )
                {
                    c = separated;
                }
                if !expr_is_infallible(&c, Some(schema)) {
                    if saw_fallible_keep || !matches!(join_type, JoinType::Inner | JoinType::Cross)
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                    let side_safe = match side {
                        JoinSide::Both => true,
                        JoinSide::Left | JoinSide::Right => {
                            if analysis.is_safe_plan(left, scope)
                                && analysis.is_safe_plan(right, scope)
                            {
                                true
                            } else {
                                let (target, target_schema): (&LogicalPlan, &Schema) =
                                    if side == JoinSide::Left {
                                        (left, &columns.left_schema)
                                    } else {
                                        (right, &columns.right_schema)
                                    };
                                is_cross_side_in_join(&c, target, target_schema, analysis)
                            }
                        }
                        JoinSide::Neither | JoinSide::Unresolved => false,
                    };
                    if !side_safe
                        || !offset::safe_equality(
                            &c,
                            left,
                            right,
                            &columns,
                            definitions,
                            stats,
                            &mut analysis.bounds,
                        )
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                }
                if side == JoinSide::Both
                    && matches!(
                        c,
                        Expr::BinaryExpr {
                            op: BinaryOp::Or,
                            ..
                        }
                    )
                {
                    if !saw_fallible_keep {
                        let both_safe = allow_inverse
                            && analysis.is_safe_plan(left, scope)
                            && analysis.is_safe_plan(right, scope);
                        if matches!(
                            join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Left
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Left
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Left
                                })
                        }) && push_implied_in(left, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                        if matches!(
                            join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Right
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Right
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Right
                                })
                        }) && push_implied_in(right, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                    }
                    keep_above.push(c);
                    continue;
                }
                // Match SQL join-pushdown semantics on `main`: standard infallible single-side
                // filters and equijoin keys (e.g. TPC-DS Q24 `c_birth_country <> upper(ca_country)
                // AND s_zip = ca_zip AND s_market_id = 8`) still push past an earlier fallible
                // WHERE conjunct, while newly enabled duplicate-name/mixed-identity slot
                // classifications require BOTH join inputs to be infallible (so neither direct
                // pushdown nor cross-iteration equivalence propagation can reach a fallible
                // input) and no prior fallible WHERE.
                if saw_fallible_keep {
                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                    if side != legacy_join_side(&c, lk, rk) {
                        keep_above.push(c);
                        continue;
                    }
                }
                match (side, join_type) {
                    (
                        JoinSide::Left,
                        JoinType::Inner
                        | JoinType::Cross
                        | JoinType::LeftMark
                        | JoinType::LeftMarkIn
                        | JoinType::Single
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti,
                    ) => {
                        if join_type == JoinType::Single
                            && !*single_right_at_most_one.get_or_insert_with(|| {
                                #[cfg(feature = "test-utils")]
                                TEST_SINGLE_RIGHT_DERIVATIONS.with(|c| c.set(c.get() + 1));
                                LogicalProperties::in_scope_mut(right, scope)
                                    .max_rows
                                    .is_some_and(|n| n <= 1)
                            })
                        {
                            keep_above.push(c);
                            continue;
                        }
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Left {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                            && condition.is_some()
                        {
                            let (has_null_safe, ns_map) =
                                null_safe_mirror.get_or_insert_with(|| {
                                    null_safe_left_to_right_map(
                                        condition.as_ref(),
                                        &columns.left_schema,
                                        &columns.right_schema,
                                    )
                                });
                            if *has_null_safe {
                                if !analysis.is_safe_plan(left, scope)
                                    || !analysis.is_safe_plan(right, scope)
                                {
                                    keep_above.push(c);
                                    continue;
                                }
                                if c.is_deterministic_scalar()
                                    && expr_is_infallible(&c, Some(schema))
                                    && !ns_map.is_empty()
                                    && let Some(mirrored) = map_columns(&c, |e| {
                                        let l_idx = slot(e, &columns.left_schema)?;
                                        let &r_idx = ns_map.get(&l_idx)?;
                                        Some(col_ref(columns.right_schema.field(r_idx)))
                                    })
                                {
                                    let mut remaining =
                                        MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(&mirrored);
                                    if remaining >= 1
                                        && reserve_set_copies(right, &mut remaining).is_ok()
                                    {
                                        push_right.push(mirrored);
                                    }
                                }
                            }
                        }
                        push_left.push(c);
                    }
                    (JoinSide::Right, JoinType::Inner | JoinType::Cross | JoinType::Right) => {
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Right {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        push_right.push(c);
                    }
                    (JoinSide::Both, JoinType::Inner | JoinType::Cross) => {
                        if let Some(keys) = columns.equijoin(&c) {
                            if !allow_inverse
                                || saw_fallible_keep
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if !matches!(
                                    (
                                        legacy_join_side(&keys.0, lk, rk),
                                        legacy_join_side(&keys.1, lk, rk),
                                    ),
                                    (JoinSide::Left, JoinSide::Right)
                                        | (JoinSide::Right, JoinSide::Left)
                                ) {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(norm_pair) = key_pair(&keys.0, &keys.1) else {
                                keep_above.push(c);
                                continue;
                            };
                            let (cur_on, _, on_index, _) =
                                split_state.get_or_insert_with(init_split_state);
                            if on_index.insert(norm_pair) {
                                cur_on.push(keys);
                                condition_dirty = true;
                            }
                            if let goose_ir::JoinKind::Regular(jt) = kind {
                                *jt = JoinType::Inner;
                            }
                            join_type = JoinType::Inner;
                        } else {
                            if saw_fallible_keep {
                                keep_above.push(c);
                                continue;
                            }
                            if !allow_inverse
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if legacy_join_side(&c, lk, rk) != JoinSide::Both {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(nc) = ExprKey::new(&c, schema) else {
                                keep_above.push(c);
                                continue;
                            };
                            let (_, cur_res, _, filter_index) =
                                split_state.get_or_insert_with(init_split_state);
                            if filter_index.insert(nc) {
                                cur_res.push(c);
                                condition_dirty = true;
                            }
                        }
                    }
                    _ => {
                        keep_above.push(c);
                        continue;
                    }
                }
                pushed_any = true;
            }

            if !pushed_any {
                if allow_inverse
                    && join_type == JoinType::Left
                    && let Some(new_ctes) = crate::rules::predicate_pushdown::outer_semi::try_derive_outer_disjunctive_semi(
                        &mut input,
                        &keep_above,
                        definitions,
                        analysis,
                        scope,
                    )
                {
                    let filtered = wrap_filter(input, keep_above);
                    let data = if new_ctes.is_empty() {
                        filtered
                    } else {
                        LogicalPlan::WithCtes {
                            ctes: new_ctes,
                            body: Box::new(filtered),
                        }
                    };
                    return Ok((Transformed::yes(data), None));
                }
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }

            if condition_dirty && let Some((cur_on, cur_res, _, _)) = split_state {
                *condition = goose_ir::join_condition(cur_on, combine_conjunction(cur_res));
            }
            push_child_filter_tracked(left, push_left, analysis);
            push_child_filter_tracked(right, push_right, analysis);
            if allow_inverse
                && join_type == JoinType::Left
                && !keep_above.is_empty()
                && let Some(new_ctes) =
                    crate::rules::predicate_pushdown::outer_semi::try_derive_outer_disjunctive_semi(
                        &mut input,
                        &keep_above,
                        definitions,
                        analysis,
                        scope,
                    )
            {
                let filtered = wrap_filter(input, keep_above);
                let data = if new_ctes.is_empty() {
                    filtered
                } else {
                    LogicalPlan::WithCtes {
                        ctes: new_ctes,
                        body: Box::new(filtered),
                    }
                };
                return Ok((Transformed::yes(data), None));
            }
            Ok((Transformed::yes(wrap_filter(input, keep_above)), None))
        }
        LogicalPlan::Sort {
            input: sort_input,
            exprs,
        } => {
            let source = sort_input.schema_ref();
            if !exprs
                .iter()
                .all(|s| expr_is_infallible(&s.expr, Some(&source)))
            {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            push_child_filter_tracked(sort_input, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        LogicalPlan::WithCtes { body, .. }
            if expr_is_infallible(&predicate, Some(&body.schema_ref())) =>
        {
            push_child_filter_tracked(body, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        _ => Ok((
            Transformed::no(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }),
            None,
        )),
    }
}
