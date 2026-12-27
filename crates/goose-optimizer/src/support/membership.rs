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

//! Order a membership test and an inner join using the same preference in both directions.
use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::col_ref;
use goose_ir::stats::cardinality::estimate_cardinality;

use super::bindings::column_at;
use super::bindings::column_id;
use super::bindings::map_columns;
use super::bindings::slot;
use super::bindings::total;

fn inner_first(
    probe: &LogicalPlan,
    dim: &LogicalPlan,
    build: &LogicalPlan,
    ty: JoinType,
    stats: Option<&dyn StatisticsProvider>,
) -> bool {
    let d = estimate_cardinality(dim, stats);
    let b = estimate_cardinality(build, stats);
    let a = estimate_cardinality(probe, stats);
    let inner = (d.est_rows / d.base_rows.max(1.))
        .min(d.est_rows / a.est_rows.max(1.))
        .min(1.);
    let membership = (b.est_rows / b.base_rows.max(1.)).min(1.);
    let membership = if ty == JoinType::LeftAnti {
        1. - membership.min(b.est_rows / a.est_rows.max(1.)).min(0.95)
    } else {
        membership
    };
    inner < membership
}
pub fn place(p: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<LogicalPlan> {
    if let Some(ordered) = order_adjacent(p, stats) {
        return Some(ordered);
    }
    if let LogicalPlan::Join {
        left,
        right,
        condition,
        kind: goose_ir::JoinKind::Regular(ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
        ..
    } = p
        && let (on, None) = super::bindings::split_join_condition_infallible(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        )
    {
        push(left, right, &on, *ty, stats)
    } else {
        commute(p, stats)
    }
}

/// Place the more selective of two adjacent filtered `LeftSemi`/`LeftAnti`
/// joins next to their shared probe input. Leave unfiltered membership joins
/// untouched so witness-filter ordering stays strictly behavior-preserving.
fn order_adjacent(p: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<LogicalPlan> {
    stats?;
    let LogicalPlan::Join {
        left,
        right: outer_r,
        condition: outer_cond,
        kind: goose_ir::JoinKind::Regular(outer_ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
        schema,
    } = p
    else {
        return None;
    };
    let LogicalPlan::Join {
        left: probe,
        right: inner_r,
        condition: inner_cond,
        kind: goose_ir::JoinKind::Regular(inner_ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
        schema: inner_schema,
    } = left.as_ref()
    else {
        return None;
    };
    let ps = probe.schema_ref();
    let (outer_on, outer_f) = super::bindings::split_join_condition_infallible(
        outer_cond.as_ref(),
        &ps,
        &outer_r.schema_ref(),
    );
    let (inner_on, inner_f) = super::bindings::split_join_condition_infallible(
        inner_cond.as_ref(),
        &ps,
        &inner_r.schema_ref(),
    );
    if outer_on.is_empty()
        || inner_on.is_empty()
        || outer_f.is_none()
        || inner_f.is_none()
        || *schema != *inner_schema
        || *inner_schema != *ps
    {
        return None;
    }
    let is_total = |r: &LogicalPlan, cond: Option<&Expr>| {
        cond.is_none_or(|e| total(e, &ps.merge(&r.schema_ref())))
    };
    if !is_total(inner_r, inner_cond.as_ref()) || !is_total(outer_r, outer_cond.as_ref()) {
        return None;
    }
    // Compare both survivals against the same base probe for monotone convergence.
    let probe_rows = estimate_cardinality(probe, stats).est_rows.max(1.0);
    let inner_surv = estimate_cardinality(left, stats).est_rows / probe_rows;
    let swapped = LogicalPlan::Join {
        left: probe.clone(),
        right: outer_r.clone(),
        condition: outer_cond.clone(),
        kind: goose_ir::JoinKind::Regular(*outer_ty),
        schema: schema.clone(),
    };
    if estimate_cardinality(&swapped, stats).est_rows / probe_rows >= inner_surv {
        return None;
    }
    Some(LogicalPlan::Join {
        left: Box::new(swapped),
        right: inner_r.clone(),
        condition: inner_cond.clone(),
        kind: goose_ir::JoinKind::Regular(*inner_ty),
        schema: schema.clone(),
    })
}
/// Descend through projections and only the inner-join input owning every probe slot.
fn push(
    probe: &LogicalPlan,
    build: &LogicalPlan,
    on: &[(Expr, Expr)],
    ty: JoinType,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<LogicalPlan> {
    if on.is_empty() {
        return None;
    }
    let translate = |schema: &Schema, lookup: &dyn Fn(usize) -> Option<Expr>| {
        on.iter()
            .map(|(a, b)| {
                if !total(a, schema) {
                    return None;
                }
                Some((map_columns(a, |c| lookup(slot(c, schema)?))?, b.clone()))
            })
            .collect::<Option<Vec<_>>>()
    };
    let join = |input: &LogicalPlan, keys: Vec<(Expr, Expr)>| LogicalPlan::Join {
        left: Box::new(input.clone()),
        right: Box::new(build.clone()),
        condition: goose_ir::join_condition(keys, None),
        kind: goose_ir::JoinKind::Regular(ty),
        schema: input.schema(),
    };
    match probe {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let source = input.schema_ref();
            if !exprs.iter().all(|e| total(e, &source)) {
                return None;
            }
            let keys = translate(schema, &|i| {
                let src = exprs.get(i)?;
                matches!(src, Expr::Column { .. }).then(|| src.clone())
            })?;
            if let Some(pushed) = push(input, build, &keys, ty, stats) {
                return probe.with_new_children(vec![pushed]).ok();
            }
            // Pulling a non-widening column-only projection above a membership join never
            // avoids expression computation and widens the probe payload (fighting
            // `FinalProjectionPruning`).
            let pure_columns = exprs.len() <= source.len()
                && exprs.iter().all(|e| matches!(e, Expr::Column { .. }));
            if pure_columns {
                return None;
            }
            probe.with_new_children(vec![join(input, keys)]).ok()
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            schema,
            ..
        } => {
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            if schema.len() != ls.len() + rs.len() {
                return None;
            }
            for (side, other, source, start, is_left) in [
                (left, right, &ls, 0, true),
                (right, left, &rs, ls.len(), false),
            ] {
                let Some(keys) = translate(schema, &|i| column_at(source, i.checked_sub(start)?))
                else {
                    continue;
                };
                if inner_first(side, other, build, ty, stats) {
                    continue;
                }
                let filtered =
                    push(side, build, &keys, ty, stats).unwrap_or_else(|| join(side, keys));
                let children = if is_left {
                    vec![filtered, (**other).clone()]
                } else {
                    vec![(**other).clone(), filtered]
                };
                return probe.with_new_children(children).ok();
            }
            None
        }
        _ => None,
    }
}

pub fn commute(p: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema,
    } = p
    else {
        return None;
    };
    let (on, None) = super::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    ) else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    for (candidate, dim, swap) in [(left, right, false), (right, left, true)] {
        let mut child = candidate.as_ref();
        while let LogicalPlan::Project {
            input,
            exprs,
            schema,
        } = child
        {
            if !exprs.iter().zip(&schema.fields).all(|(e, f)| {
                let fid = f.column_id();
                fid.is_bound() && column_id(e) == Some(fid)
            }) {
                break;
            }
            child = input;
        }
        let LogicalPlan::Join {
            left: a,
            right: b,
            kind: goose_ir::JoinKind::Regular(ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
            condition: semi_condition,
            ..
        } = child
        else {
            continue;
        };
        if !semi_condition
            .as_ref()
            .is_none_or(Expr::is_deterministic_scalar)
        {
            continue;
        }
        if !inner_first(a, dim, b, *ty, stats) {
            continue;
        }
        let mut keys_seen = HashSet::new();
        if [a, b, dim]
            .iter()
            .flat_map(|p| p.schema().fields)
            .any(|f| !f.column_id().is_bound() || !keys_seen.insert(f.column_id()))
        {
            continue;
        }
        let keys: Vec<_> = on
            .iter()
            .map(|(l, r)| {
                if swap {
                    (r.clone(), l.clone())
                } else {
                    (l.clone(), r.clone())
                }
            })
            .collect();
        if !keys.iter().all(|(l, r)| {
            column_id(l).is_some_and(|k| a.schema().index_of_id(k).is_some())
                && column_id(r).is_some_and(|k| dim.schema().index_of_id(k).is_some())
        }) {
            continue;
        }
        let wide = a.schema().merge(&dim.schema());
        let inner = LogicalPlan::Join {
            left: a.clone(),
            right: dim.clone(),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: goose_ir::join_condition(keys, None),
            schema: wide.clone(),
        };
        let semi = LogicalPlan::Join {
            left: Box::new(inner),
            right: b.clone(),
            kind: goose_ir::JoinKind::Regular(*ty),
            condition: semi_condition.clone(),
            schema: wide,
        };
        return Some(LogicalPlan::Project {
            input: Box::new(semi),
            exprs: schema.fields.iter().map(col_ref).collect(),
            schema: schema.clone(),
        });
    }
    None
}
