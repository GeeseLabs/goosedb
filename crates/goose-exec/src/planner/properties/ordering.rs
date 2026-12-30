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

//! Ordering proofs for memo requirements and executable streams. A merge
//! join's order is conditional on the execution context choosing that source.

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::OrderKey;

use crate::planner::PhysicalPlan;
use crate::planner::SortedJoinPlan;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::keys_equivalent;

/// Checks whether `delivered` ordering satisfies `req` using proven constants,
/// equivalence classes, functional dependencies, and `max_rows <= 1`.
pub fn order_satisfies(
    delivered: &[OrderKeyProp],
    req: &OrderReq,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    let OrderReq::Prefix(req_keys) = req else {
        return true;
    };
    if req_keys.is_empty() {
        return true;
    }
    if lprops.is_some_and(|p| p.max_rows.is_some_and(|n| n <= 1)) {
        return true;
    }

    let mut d_idx = 0usize;
    let mut matched_prefix_slots: Vec<usize> = Vec::new();
    for r_key in req_keys {
        if let Some(r_slot) = r_key.key.to_slot(schema) {
            // Proven constant columns never affect ordering.
            if lprops.is_some_and(|p| p.constants.contains_key(&r_slot)) {
                continue;
            }
            // If `r_slot` is functionally determined by the already-matched prefix,
            // it cannot introduce any tie-breaking order difference.
            if !matched_prefix_slots.is_empty()
                && lprops.is_some_and(|p| p.fd_closure(&matched_prefix_slots).contains(&r_slot))
            {
                continue;
            }
        }
        // Skip any proven-constant delivered keys so they don't block matching.
        while d_idx < delivered.len() {
            if let Some(d_slot) = delivered[d_idx].key.to_slot(schema)
                && lprops.is_some_and(|p| p.constants.contains_key(&d_slot))
            {
                d_idx += 1;
                continue;
            }
            break;
        }
        let Some(d_key) = delivered.get(d_idx) else {
            return false;
        };
        if d_key.asc != r_key.asc || d_key.nulls_first != r_key.nulls_first {
            return false;
        }
        if !keys_equivalent(&d_key.key, &r_key.key, schema, lprops) {
            return false;
        }
        if let Some(d_slot) = d_key.key.to_slot(schema) {
            matched_prefix_slots.push(d_slot);
        }
        if let Some(r_slot) = r_key.key.to_slot(schema)
            && !matched_prefix_slots.contains(&r_slot)
        {
            matched_prefix_slots.push(r_slot);
        }
        d_idx += 1;
    }
    true
}

/// Each window stage can reorder its input. Only a common, unpartitioned
/// sort survives all stages of a complete single-stream window.
pub(crate) fn window_order(
    exprs: &[WindowExpr],
    partial: bool,
    single: bool,
) -> Option<&[SortExpr]> {
    let first = exprs.first()?;
    (!partial
        && single
        && !first.order_by.is_empty()
        && exprs
            .iter()
            .all(|w| w.partition_by.is_empty() && w.order_by == first.order_by))
    .then_some(&first.order_by)
}

impl PhysicalPlan {
    /// Order delivered by each executing stream. A sorted stream may expose no
    /// direct keys (e.g. ORDER BY a+b or a projection dropping its sort key).
    #[stacksafe::stacksafe]
    pub(crate) fn delivered_ordering(&self) -> Option<Vec<OrderKey>> {
        match self {
            Self::Sort { input, exprs } | Self::TopN { input, exprs, .. } => {
                Some(OrderKey::prefix(exprs, &input.schema()))
            }
            Self::Project {
                input,
                exprs,
                schema,
            } => {
                let ordered = input.delivered_ordering()?;
                Some(OrderKey::remap(
                    &ordered,
                    goose_ir::properties::projected_slots(exprs, &input.schema(), schema),
                ))
            }
            Self::Filter { input, .. } | Self::Limit { input, .. } => input.delivered_ordering(),
            Self::Window {
                input,
                window_exprs,
                partial,
                ..
            } => {
                // `delivered_ordering` describes each executing stream (like `Sort`/`TopN`),
                // so local single-worker pipelines keep `ordered = true` over unpartitioned
                // windows while `derive_delivered` gates global order on `Single` layout.
                let keys = window_order(window_exprs, *partial, true)?;
                Some(OrderKey::prefix(keys, &input.schema_ref()))
            }
            Self::HashJoin { .. } => self.merge_join_delivered_ordering(),
            // Receiving an exchange can interleave sorted producers.
            _ => None,
        }
    }

    /// Output ordering preserved by a `SortMergeJoin`-eligible `HashJoin`.
    /// `Inner`, `Left`, `LeftSemi`, and `LeftAnti` preserve left-stream order; for `Inner` joins,
    /// if a left join-key column is projected away, its equivalent right join-key column carries
    /// the same ordering.
    #[stacksafe::stacksafe]
    fn merge_join_delivered_ordering(&self) -> Option<Vec<OrderKey>> {
        self.merge_join_equivalent_orderings()
            .into_iter()
            .next()
            .filter(|ord| !ord.is_empty())
    }

    fn merge_join_equivalent_orderings(&self) -> Vec<Vec<OrderKey>> {
        if !matches!(
            self,
            Self::HashJoin {
                join_type: JoinType::Inner
                    | JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti,
                ..
            }
        ) {
            return Vec::new();
        }
        match self.sorted_join_plan() {
            Some(SortedJoinPlan::Merge(order)) => self.merge_join_output_orderings(&order),
            _ => Vec::new(),
        }
    }

    /// Returns all equivalent output orderings delivered by `self` (accounting for `Inner`
    /// `SortMergeJoin` left/right equi-key equivalences propagated through `Project`/`Filter`/
    /// `Limit`).
    #[stacksafe::stacksafe]
    fn delivered_orderings_with_equivalences(&self) -> Vec<Vec<OrderKey>> {
        match self {
            Self::HashJoin { .. } => self.merge_join_equivalent_orderings(),
            Self::Project {
                input,
                exprs,
                schema,
            } => {
                let in_schema = input.schema();
                input
                    .delivered_orderings_with_equivalences()
                    .into_iter()
                    .map(|ord| {
                        OrderKey::remap(
                            &ord,
                            goose_ir::properties::projected_slots(exprs, &in_schema, schema),
                        )
                    })
                    .filter(|ord| !ord.is_empty())
                    .collect()
            }
            Self::Filter { input, .. } | Self::Limit { input, .. } => {
                input.delivered_orderings_with_equivalences()
            }
            _ => self.delivered_ordering().into_iter().collect(),
        }
    }

    /// True when `self`'s delivered ordering originates from a `SortMergeJoin`-eligible `HashJoin`
    /// (which only runs `SortMergeJoinExec` under multi-driver wide memory when an outer consumer
    /// explicitly requires its order).
    #[stacksafe::stacksafe]
    pub(crate) fn order_depends_on_merge_join(&self) -> bool {
        match self {
            Self::HashJoin { .. } => self.merge_join_delivered_ordering().is_some(),
            Self::Project { input, .. }
            | Self::Filter { input, .. }
            | Self::Limit { input, .. } => input.order_depends_on_merge_join(),
            _ => false,
        }
    }

    #[stacksafe::stacksafe]
    pub(crate) fn produces_ordered_rows(&self) -> bool {
        self.delivered_ordering().is_some()
    }

    #[stacksafe::stacksafe]
    pub(crate) fn ordered_on(&self, keys: &[SortExpr]) -> bool {
        let schema = self.schema();
        self.delivered_orderings_with_equivalences()
            .iter()
            .any(|order| OrderKey::satisfies(order, keys, &schema))
    }

    /// True when this node already delivers rows ordered on every column in `group_exprs`
    /// (in any permutation forming a prefix of `delivered_ordering`), enabling `O(1)`-memory
    /// streaming `OrderedAgg` without a hash table.
    #[stacksafe::stacksafe]
    pub(crate) fn ordered_for_group_by(&self, group_exprs: &[Expr]) -> bool {
        if group_exprs.is_empty() {
            return false;
        }
        let orderings = self.delivered_orderings_with_equivalences();
        if orderings.is_empty() {
            return false;
        }
        let schema = self.schema();
        let mut group_slots: Vec<usize> = Vec::with_capacity(group_exprs.len());
        for expr in group_exprs {
            let Some(slot) = goose_ir::properties::column_slot(expr, &schema) else {
                return false;
            };
            if !group_slots.contains(&slot) {
                group_slots.push(slot);
            }
        }
        let needed = group_slots.len();
        // Every column in the first `needed` positions of any delivered ordering must belong to
        // `group_slots` (and be distinct), proving every equal-key group is contiguous.
        orderings.iter().any(|order| {
            if order.len() < needed {
                return false;
            }
            let mut covered = vec![false; needed];
            for key in order.iter().take(needed) {
                let Some(pos) = group_slots.iter().position(|&s| s == key.slot) else {
                    return false;
                };
                if covered[pos] {
                    return false;
                }
                covered[pos] = true;
            }
            covered.into_iter().all(|c| c)
        })
    }

    pub(crate) fn preserves_order(&self, keys: &[SortExpr]) -> bool {
        self.ordered_on(keys) && !self.order_depends_on_merge_join()
    }

    pub(crate) fn require_order(self, keys: &[SortExpr]) -> Self {
        if self.preserves_order(keys) {
            self
        } else {
            crate::planner::properties::sort(self, keys.to_vec())
        }
    }
}
