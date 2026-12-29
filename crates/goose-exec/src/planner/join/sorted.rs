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

//! Sorted execution alternatives for a physical join. Eligibility depends on
//! the plan. Driver count and available memory are checked by the pipeline.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::properties::OrderKey;

use crate::operators::ie_join::IeJoinPlan;
use crate::operators::merge_join::MergeKeyOrder;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;

pub(crate) enum SortedJoinPlan {
    Inequality(IeJoinPlan),
    Merge(MergeJoinOrder),
}

pub(crate) struct MergeJoinOrder {
    pub(crate) left_keys: Vec<Expr>,
    pub(crate) right_keys: Vec<Expr>,
    pub(crate) key_orders: Vec<MergeKeyOrder>,
    // Reuse the proof when propagating order through a tree of nested joins.
    left_order: Vec<OrderKey>,
}

impl PhysicalPlan {
    /// The inequality sweep reorders its inputs. Only a merge join can
    /// advertise its left prefix to consumers, so selection order matters.
    #[stacksafe::stacksafe]
    pub(crate) fn sorted_join_plan(&self) -> Option<SortedJoinPlan> {
        if let Some(ie) = self.ie_join_plan() {
            return Some(SortedJoinPlan::Inequality(ie));
        }
        self.compatible_merge_join_order()
            .map(SortedJoinPlan::Merge)
    }

    /// Extracts an `IEJoin` / `PiecewiseMergeJoin` plan when this `HashJoin` represents an
    /// eligible non-equi or equi-partitioned multi-inequality interval/range join.
    #[stacksafe::stacksafe]
    fn ie_join_plan(&self) -> Option<IeJoinPlan> {
        let Self::HashJoin {
            left,
            right,
            join_type,
            on,
            null_equals_null,
            filter,
            ..
        } = self
        else {
            return None;
        };
        let filter = filter.as_ref()?;
        IeJoinPlan::try_extract(
            &left.schema(),
            &right.schema(),
            *join_type,
            on,
            null_equals_null,
            Some(filter),
        )
    }

    /// Checks whether both children of a `PhysicalPlan::HashJoin` already satisfy a compatible
    /// physical ordering (matching `(asc, nulls_first)` across the same permutation of equi-join
    /// keys), enabling streaming `SortMergeJoin` without building a hash table.
    fn compatible_merge_join_order(&self) -> Option<MergeJoinOrder> {
        let Self::HashJoin {
            build_side,
            left,
            right,
            join_type,
            on,
            null_equals_null,
            ..
        } = self
        else {
            return None;
        };
        if !matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::LeftAnti
        ) || on.is_empty()
            || matches!(build_side, BuildSide::Left(_))
        {
            return None;
        }
        let l_order = left.delivered_ordering()?;
        let r_order = right.delivered_ordering()?;
        let l_schema = left.schema();
        let r_schema = right.schema();

        let mut pairs: Vec<(usize, usize, usize)> = Vec::with_capacity(on.len());
        for (idx, (le, re)) in on.iter().enumerate() {
            let l_dt = le.get_type();
            let r_dt = re.get_type();
            if l_dt != r_dt
                || !matches!(
                    l_dt,
                    DataType::Boolean
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Date32
                        | DataType::TimestampMicros
                        | DataType::Decimal(..)
                        | DataType::Utf8
                        | DataType::Binary
                )
            {
                return None;
            }
            let ls = goose_ir::properties::column_slot(le, &l_schema)?;
            let rs = goose_ir::properties::column_slot(re, &r_schema)?;
            pairs.push((ls, rs, idx));
        }

        // Match each key occurrence once, carrying its own null equality flag.
        let k = pairs.len();
        if l_order.len() < k || r_order.len() < k {
            return None;
        }
        let mut used = vec![false; k];
        let mut left_keys = Vec::with_capacity(k);
        let mut right_keys = Vec::with_capacity(k);
        let mut key_orders = Vec::with_capacity(k);
        for pos in 0..k {
            let lk = &l_order[pos];
            let rk = &r_order[pos];
            if lk.ascending != rk.ascending || lk.nulls_first != rk.nulls_first {
                return None;
            }
            let found = pairs
                .iter()
                .enumerate()
                .find(|&(pi, &(ls, rs, _))| !used[pi] && ls == lk.slot && rs == rk.slot);
            let (pi, &(_, _, orig_idx)) = found?;
            used[pi] = true;
            left_keys.push(on[orig_idx].0.clone());
            right_keys.push(on[orig_idx].1.clone());
            key_orders.push(MergeKeyOrder {
                asc: lk.ascending,
                nulls_first: lk.nulls_first,
                null_equals_null: null_equals_null.get(orig_idx).copied().unwrap_or(false),
            });
        }
        Some(MergeJoinOrder {
            left_keys,
            right_keys,
            key_orders,
            left_order: l_order,
        })
    }

    /// Project the preserved prefix and its inner-join equivalents to output slots.
    pub(crate) fn merge_join_output_orderings(&self, order: &MergeJoinOrder) -> Vec<Vec<OrderKey>> {
        let Self::HashJoin {
            left,
            right,
            join_type,
            on,
            output_projection,
            ..
        } = self
        else {
            return Vec::new();
        };
        if !matches!(
            join_type,
            JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
        ) {
            return Vec::new();
        }
        let MergeJoinOrder {
            key_orders,
            left_order: l_order,
            ..
        } = order;
        // For `Inner` and `Left`, multi-batch right-group replay and residual-filter splitting
        // only guarantee ordering on the leading `key_orders.len()` equi-join key columns;
        // trailing sort columns beyond the join keys are only preserved by `LeftSemi`/`LeftAnti`.
        let preserved_len = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => l_order.len(),
            _ => key_orders.len().min(l_order.len()),
        };
        let l_order = &l_order[..preserved_len];
        let l_schema = left.schema();
        let r_schema = right.schema();
        let l_len = l_schema.len();
        let r_len = r_schema.len();
        let emits_right = matches!(join_type, JoinType::Inner | JoinType::Left);

        let mut left_to_out: Vec<Option<usize>> = vec![None; l_len];
        let mut right_to_out: Vec<Option<usize>> = vec![None; r_len];
        if let Some((l_cols, r_cols)) = output_projection {
            for (out_idx, &l_col) in l_cols.iter().enumerate() {
                if l_col < l_len && left_to_out[l_col].is_none() {
                    left_to_out[l_col] = Some(out_idx);
                }
            }
            if emits_right {
                let base = l_cols.len();
                for (r_i, &r_col) in r_cols.iter().enumerate() {
                    if r_col < r_len && right_to_out[r_col].is_none() {
                        right_to_out[r_col] = Some(base + r_i);
                    }
                }
            }
        } else {
            for (i, slot) in left_to_out.iter_mut().enumerate() {
                *slot = Some(i);
            }
            if emits_right {
                for (i, slot) in right_to_out.iter_mut().enumerate() {
                    *slot = Some(l_len + i);
                }
            }
        }

        // For Inner equi-joins, each `(l_slot, r_slot)` pair holds equal values on every emitted
        // row, so ordering by either column satisfies the same key order.
        let mut inner_equiv_right: Vec<Option<usize>> = vec![None; l_len];
        if *join_type == JoinType::Inner {
            for (le, re) in on {
                if le.get_type() == re.get_type()
                    && let Some(ls) = goose_ir::properties::column_slot(le, &l_schema)
                    && let Some(rs) = goose_ir::properties::column_slot(re, &r_schema)
                    && let Some(r_out) = right_to_out[rs]
                {
                    inner_equiv_right[ls] = Some(r_out);
                }
            }
        }

        let mut primary = Vec::with_capacity(l_order.len());
        let mut right_alt = Vec::with_capacity(l_order.len());
        let mut has_alt = false;
        for key in l_order {
            let l_out = left_to_out.get(key.slot).copied().flatten();
            let r_out = inner_equiv_right.get(key.slot).copied().flatten();
            let Some(first) = l_out.or(r_out) else { break };
            let alternative = r_out.unwrap_or(first);
            primary.push(OrderKey {
                slot: first,
                ..*key
            });
            right_alt.push(OrderKey {
                slot: alternative,
                ..*key
            });
            has_alt |= first != alternative;
        }
        if primary.is_empty() {
            return Vec::new();
        }
        let mut out = vec![primary];
        if has_alt {
            out.push(right_alt);
        }
        out
    }
}
