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

//! Align two join inputs on corresponding hash positions, accounting for a parent shuffle.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;

use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan as P;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::delivered_distribution;
use crate::planner::properties::exchange;
use crate::planner::properties::layout::typed_keys;
use crate::planner::size;

impl PhysicalLayout {
    fn positions(&self, required: &[(Expr, DataType)], workers: usize) -> Option<Vec<usize>> {
        let PhysicalLayout::Hash {
            keys: classes,
            workers: n,
        } = self
        else {
            return None;
        };
        if *n != workers || classes.is_empty() {
            return None;
        }
        classes
            .iter()
            .map(|class| required.iter().position(|key| class.contains(key)))
            .collect()
    }
}

pub struct JoinAlignment {
    workers: usize,
    pub left: Option<Vec<Expr>>,
    pub right: Option<Vec<Expr>>,
}

impl JoinAlignment {
    pub fn new(
        left: &P,
        right: &P,
        on: &[(Expr, Expr)],
        n: usize,
        lbytes: u64,
        rbytes: u64,
    ) -> Self {
        Self::from_layouts(
            (left, delivered_distribution(left)),
            (right, delivered_distribution(right)),
            on,
            n,
            lbytes >= rbytes,
            |a, b| a == b,
        )
    }

    pub(crate) fn from_layouts(
        (left, left_layout): (&P, PhysicalLayout),
        (right, right_layout): (&P, PhysicalLayout),
        on: &[(Expr, Expr)],
        n: usize,
        prefer_left: bool,
        compatible_types: impl Fn(&DataType, &DataType) -> bool,
    ) -> Self {
        let (lk, rk): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        if let (Some(ls), Some(rs)) = (
            typed_keys(&lk, &left.schema()),
            typed_keys(&rk, &right.schema()),
        ) {
            // A repeated key can participate in a different equality at each hash position.
            if let (
                PhysicalLayout::Hash {
                    keys: l,
                    workers: lw,
                },
                PhysicalLayout::Hash {
                    keys: r,
                    workers: rw,
                },
            ) = (&left_layout, &right_layout)
                && *lw == n
                && *rw == n
                && !l.is_empty()
                && l.len() == r.len()
                && l.iter().zip(r).all(|(a, b)| {
                    ls.iter().zip(&rs).any(|(x, y)| {
                        a.contains(x) && b.contains(y) && compatible_types(&x.1, &y.1)
                    })
                })
            {
                return Self {
                    workers: n,
                    left: None,
                    right: None,
                };
            }
            let compatible =
                |idx: &Vec<usize>| idx.iter().all(|&i| compatible_types(&ls[i].1, &rs[i].1));
            let l = left_layout.positions(&ls, n).filter(compatible);
            let r = right_layout.positions(&rs, n).filter(compatible);
            // When they use different valid subsets, retain the larger side.
            let chosen = if prefer_left {
                l.as_ref().or(r.as_ref())
            } else {
                r.as_ref().or(l.as_ref())
            };
            if let Some(idx) = chosen {
                return Self {
                    workers: n,
                    left: (l.as_ref() != Some(idx))
                        .then(|| idx.iter().map(|&i| lk[i].clone()).collect()),
                    right: (r.as_ref() != Some(idx))
                        .then(|| idx.iter().map(|&i| rk[i].clone()).collect()),
                };
            }
        }
        Self {
            workers: n,
            left: Some(lk),
            right: Some(rk),
        }
    }

    pub fn with_lookahead(
        left: &P,
        right: &P,
        on: &[(Expr, Expr)],
        n: usize,
        lookahead: LookaheadSpec<'_>,
        sizes: &mut size::PlanSizer,
    ) -> Self {
        let LookaheadSpec {
            lbytes,
            rbytes,
            preferred_indices,
            allow_preferred_repartition,
            parent_exchange_bytes,
        } = lookahead;
        if preferred_indices.is_empty() || on.is_empty() {
            return Self::new(left, right, on, n, lbytes, rbytes);
        }
        let (lk, rk): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        let (Some(ls), Some(rs)) = (
            typed_keys(&lk, &left.schema()),
            typed_keys(&rk, &right.schema()),
        ) else {
            return Self::new(left, right, on, n, lbytes, rbytes);
        };
        let compatible = |idx: &Vec<usize>| idx.iter().all(|&i| ls[i].1 == rs[i].1);
        let l = delivered_distribution(left)
            .positions(&ls, n)
            .filter(compatible);
        let r = delivered_distribution(right)
            .positions(&rs, n)
            .filter(compatible);
        let build = |idx: &[usize]| Self {
            workers: n,
            left: (l.as_deref() != Some(idx)).then(|| idx.iter().map(|&i| lk[i].clone()).collect()),
            right: (r.as_deref() != Some(idx))
                .then(|| idx.iter().map(|&i| rk[i].clone()).collect()),
        };
        let satisfies_parent =
            |idx: &[usize]| !idx.is_empty() && idx.iter().all(|i| preferred_indices.contains(i));

        let greedy_idx: Vec<usize> = if lbytes >= rbytes {
            l.clone().or_else(|| r.clone())
        } else {
            r.clone().or_else(|| l.clone())
        }
        .unwrap_or_else(|| (0..on.len()).collect());
        let greedy_align = build(&greedy_idx);
        if satisfies_parent(&greedy_idx) {
            return greedy_align;
        }

        let mut pref_candidates: Vec<Vec<usize>> = Vec::with_capacity(2);
        let other = if lbytes >= rbytes {
            r.as_ref()
        } else {
            l.as_ref()
        };
        if let Some(idx) = other.filter(|idx| satisfies_parent(idx)) {
            pref_candidates.push(idx.clone());
        }
        if allow_preferred_repartition {
            let pref_vec = preferred_indices.to_vec();
            if compatible(&pref_vec) && !pref_candidates.contains(&pref_vec) {
                pref_candidates.push(pref_vec);
            }
        }
        let Some((best_pref_align, best_pref_step1)) = pref_candidates
            .into_iter()
            .map(|idx| {
                let align = build(&idx);
                let step1 = align.shuffle_bytes(lbytes, rbytes);
                let width = idx.len();
                (align, step1, width)
            })
            .min_by(|a, b| a.1.cmp(&b.1).then_with(|| b.2.cmp(&a.2)))
            .map(|(align, step1, _)| (align, step1))
        else {
            return greedy_align;
        };

        let greedy_step1 = greedy_align.shuffle_bytes(lbytes, rbytes);
        let greedy_total = greedy_step1.saturating_add(parent_exchange_bytes);
        let candidates = if l.is_none() && r.is_none() {
            [
                (
                    size::Strategy::PreferredLookahead,
                    Some(PhysicalCost::movement(best_pref_step1, best_pref_step1)),
                ),
                (
                    size::Strategy::KeepAlignment,
                    Some(PhysicalCost::movement(greedy_total, greedy_step1)),
                ),
            ]
        } else {
            [
                (
                    size::Strategy::KeepAlignment,
                    Some(PhysicalCost::movement(greedy_total, greedy_step1)),
                ),
                (
                    size::Strategy::PreferredLookahead,
                    Some(PhysicalCost::movement(best_pref_step1, best_pref_step1)),
                ),
            ]
        };
        if sizes.choose_cost(
            "join alignment lookahead (two-step exchange bytes)",
            &candidates,
        ) == Some(size::Strategy::PreferredLookahead)
        {
            best_pref_align
        } else {
            greedy_align
        }
    }

    pub(crate) fn shuffle_bytes(&self, lbytes: u64, rbytes: u64) -> u64 {
        self.left
            .as_ref()
            .map_or(0, |_| lbytes)
            .saturating_add(self.right.as_ref().map_or(0, |_| rbytes))
    }

    pub fn apply(self, left: P, right: P) -> (P, P) {
        let partition = |p, keys: Option<Vec<Expr>>| match keys {
            Some(keys) => exchange(p, Partitioning::Hash(keys, self.workers)),
            None => p,
        };
        (partition(left, self.left), partition(right, self.right))
    }
}

/// Cost inputs for [`JoinAlignment::with_lookahead`].
#[derive(Clone, Copy)]
pub struct LookaheadSpec<'a> {
    pub lbytes: u64,
    pub rbytes: u64,
    pub preferred_indices: &'a [usize],
    pub allow_preferred_repartition: bool,
    pub parent_exchange_bytes: u64,
}
