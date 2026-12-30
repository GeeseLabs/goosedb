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

use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::TableScanSpec;
use crate::stats::CardinalityEstimate;
use crate::stats::cardinality::origin::expression_origin;

// If a filtered unique dimension spans a much larger domain than the foreign
// key, its row selectivity understates a filter concentrated on active keys.
// Interpolate between uniform and full overlap; bound by surviving fact rows.
pub fn foreign_key_overlap(
    fe: CardinalityEstimate,
    de: CardinalityEstimate,
    child_ndv: u64,
    parent_ndv: u64,
    uniform: f64,
) -> Option<f64> {
    if de.est_rows >= de.base_rows || fe.base_rows <= de.base_rows {
        return None;
    }
    let parent = parent_ndv as f64;
    let child = child_ndv.max(1) as f64;
    if parent < de.base_rows * 0.95 || child >= parent {
        return None;
    }
    let overlap = (fe.est_rows * (de.est_rows / child).min(1.0)).max(uniform);
    Some((uniform * overlap).sqrt().min(fe.est_rows).max(1.0))
}

pub(crate) fn join_rows(
    plan: &LogicalPlan,
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    ndv: impl FnMut(&LogicalPlan, &Expr) -> Option<u64>,
) -> CardinalityEstimate {
    join_rows_with_split(plan, left_rows, right_rows, ndv, |cond, left, right| {
        crate::plan::split_join_condition(cond, &left.schema_ref(), &right.schema_ref())
    })
}

pub fn join_rows_with_split(
    plan: &LogicalPlan,
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    mut ndv: impl FnMut(&LogicalPlan, &Expr) -> Option<u64>,
    split: impl FnOnce(Option<&Expr>, &LogicalPlan, &LogicalPlan) -> (Vec<(Expr, Expr)>, Option<Expr>),
) -> CardinalityEstimate {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => match kind {
            crate::JoinKind::Regular(join_type) => {
                let (on, filter) = split(condition.as_ref(), left, right);
                let keys: Vec<_> = on
                    .iter()
                    .map(|(lk, rk)| (ndv(left, lk), ndv(right, rk)))
                    .collect();
                let (correlated, independent) = if *join_type == JoinType::Inner {
                    split_independent_keys(left, right, &on, &keys)
                } else {
                    (keys, 1.)
                };
                let mut rows = crate::stats::estimate_join_cardinality_with_ndvs(
                    left_rows,
                    right_rows,
                    *join_type,
                    correlated.len(),
                    &correlated,
                    filter.as_ref(),
                );
                if independent < 1. {
                    rows.est_rows = (rows.est_rows * independent).max(1.);
                }
                rows
            }
            crate::JoinKind::MarkIn(_) => left_rows,
            crate::JoinKind::Asof(asof) => CardinalityEstimate {
                est_rows: if asof.join_type == crate::AsofJoinType::Inner
                    && right_rows.est_rows == 0.0
                {
                    0.0
                } else {
                    left_rows.est_rows
                },
                ..left_rows
            },
        },
        _ => unreachable!("join row estimate requires a join"),
    }
}
type KeyNdvs = (Option<u64>, Option<u64>);

/// Columns of one key can be correlated only when a single relation on each
/// side can supply them, as in a composite key reference. Keys reaching distinct
/// relations are separate predicates. Returns the keys of the group with the
/// widest domain and the selectivity of every other group.
fn split_independent_keys(
    left: &LogicalPlan,
    right: &LogicalPlan,
    on: &[(Expr, Expr)],
    ndvs: &[KeyNdvs],
) -> (Vec<KeyNdvs>, f64) {
    let unchanged = || (ndvs.to_vec(), 1.);
    if on.len() < 2 || ndvs.iter().any(|(a, b)| a.is_none() || b.is_none()) {
        return unchanged();
    }
    let (Some(l), Some(r)) = (
        key_relations(left, on.iter().map(|(l, _)| l)),
        key_relations(right, on.iter().map(|(_, r)| r)),
    ) else {
        return unchanged();
    };
    let mut group: Vec<usize> = (0..on.len()).collect();
    for i in 0..on.len() {
        for j in 0..i {
            if !l[i].is_disjoint(&l[j]) && !r[i].is_disjoint(&r[j]) {
                let (from, to) = (group[i], group[j]);
                for g in &mut group {
                    if *g == from {
                        *g = to;
                    }
                }
            }
        }
    }
    let domain = |i: usize| ndvs[i].0.max(ndvs[i].1).unwrap_or(1).max(1);
    let Some(widest) = (0..on.len()).max_by_key(|&i| domain(i)) else {
        return unchanged();
    };
    let mut others = std::collections::BTreeMap::<usize, u64>::new();
    for i in (0..on.len()).filter(|&i| group[i] != group[widest]) {
        let entry = others.entry(group[i]).or_default();
        *entry = (*entry).max(domain(i));
    }
    let kept = (0..on.len())
        .filter(|&i| group[i] == group[widest])
        .map(|i| ndvs[i])
        .collect();
    (kept, others.values().map(|&d| 1. / d as f64).product())
}

/// The scans that can supply each key column, following inner-join equalities
/// below `plan`. `None` when a key is not a traceable column.
fn key_relations<'a, 'e>(
    plan: &'a LogicalPlan,
    keys: impl Iterator<Item = &'e Expr>,
) -> Option<Vec<HashSet<*const TableScanSpec>>> {
    let mut equalities = Vec::new();
    collect_inner_equalities(plan, &mut equalities);
    let ctes = HashMap::new();
    keys.map(|key| {
        let Expr::Column { id, .. } = key else {
            return None;
        };
        let scan = expression_origin(plan, key, &ctes)?.tuple_scan?;
        let mut scans = HashSet::from([std::ptr::from_ref(scan)]);
        let mut columns = HashSet::from([*id]);
        loop {
            let before = columns.len();
            for (input, a, b) in &equalities {
                for (from, to) in [(a, b), (b, a)] {
                    let (Expr::Column { id: f, .. }, Expr::Column { id: t, .. }) = (from, to)
                    else {
                        continue;
                    };
                    if f.is_bound() && columns.contains(f) && columns.insert(*t) {
                        let origin = expression_origin(input, to, &ctes);
                        if let Some(scan) = origin.and_then(|o| o.tuple_scan) {
                            scans.insert(std::ptr::from_ref(scan));
                        }
                    }
                }
            }
            if columns.len() == before {
                return Some(scans);
            }
        }
    })
    .collect()
}

#[stacksafe::stacksafe]
fn collect_inner_equalities<'a>(
    plan: &'a LogicalPlan,
    out: &mut Vec<(&'a LogicalPlan, Expr, Expr)>,
) {
    if let LogicalPlan::Join {
        left,
        right,
        kind: crate::JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = plan
    {
        let (on, _) = crate::plan::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        for (a, b) in on {
            // Each equality is resolved against the join that states it.
            out.push((plan, a, b));
        }
    }
    for child in plan.children() {
        collect_inner_equalities(child, out);
    }
}
