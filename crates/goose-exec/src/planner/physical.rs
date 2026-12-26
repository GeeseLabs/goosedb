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

//! Physical operators and their ordered child traversal.

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::properties::OrderKey;
use goose_vector::TableSource;

use super::BuildSide;
use crate::operators::hash_agg::HashAggMode;

/// Extend an explicit scan projection with any columns referenced by pushed filters.
pub(crate) fn extend_projection_with_filters(spec: &TableScanSpec) -> Option<Vec<usize>> {
    let mut projection = spec.projection.clone()?;
    let mut names = HashSet::new();
    for predicate in &spec.filters {
        predicate.referenced_columns(&mut names);
    }
    projection.extend(names.iter().filter_map(|name| spec.schema.index_of(name)));
    projection.sort_unstable();
    projection.dedup();
    Some(projection)
}

struct MergeJoinOrder {
    ordered_l: Vec<Expr>,
    ordered_r: Vec<Expr>,
    key_orders: Vec<crate::operators::merge_join::MergeKeyOrder>,
    l_order: Vec<OrderKey>,
}

/// A single physical CTE definition stored once in [`PhysicalPlan::WithCtes`].
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator + rkyv::ser::Sharing,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D: rkyv::de::Pooling,
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext + rkyv::validation::SharedContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub struct PhysicalCteDef {
    pub id: u64,
    #[rkyv(omit_bounds)]
    pub plan: PhysicalPlan,
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator + rkyv::ser::Sharing,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D: rkyv::de::Pooling,
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext + rkyv::validation::SharedContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub enum PhysicalPlan {
    Unnest {
        mode: goose_ir::UnnestMode,
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        exprs: Vec<Expr>,
        fields: Vec<goose_ir::Field>,
    },
    Expand {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        projections: Vec<Vec<Expr>>,
        schema: Schema,
    },
    Window {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
        window_exprs: Vec<goose_ir::WindowExpr>,
        #[rkyv(with = rkyv::with::Map<goose_ir::rkyv_ext::UsizeAsU64>)]
        partition_limit: Option<usize>,
        partial: bool,
        schema: Schema,
    },
    WithCtes {
        #[rkyv(omit_bounds)]
        ctes: Vec<PhysicalCteDef>,
        #[rkyv(omit_bounds)]
        body: Box<PhysicalPlan>,
    },
    CteRef {
        id: u64,
        schema: Schema,
        partitioning: Option<Partitioning>,
    },
    Scan {
        spec: TableScanSpec,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
    EmptyRelation {
        produce_one_row: bool,
        schema: Schema,
    },
    Filter {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        predicate: Expr,
    },
    Project {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },
    HashAgg {
        default_key_positions: Vec<usize>,
        default_groups: Vec<Vec<ScalarValue>>,
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<Expr>,
        mode: HashAggMode,
        schema: Schema,
    },
    HashJoin {
        #[rkyv(with = rkyv::with::Skip)]
        build_side: BuildSide,
        #[rkyv(omit_bounds)]
        left: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        /// Empty denotes ordinary equality for every key.
        null_equals_null: Vec<bool>,
        filter: Option<Expr>,
        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },
    AsofJoin {
        #[rkyv(omit_bounds)]
        left: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        right: Box<PhysicalPlan>,
        join_type: AsofJoinType,
        on: Vec<(Expr, Expr)>,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,
        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },
    Sort {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
    },
    TopN {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
        #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
        fetch: usize,
    },
    Limit {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
        skip: usize,
        #[rkyv(with = rkyv::with::Map<goose_ir::rkyv_ext::UsizeAsU64>)]
        fetch: Option<usize>,
    },
    Distinct {
        partial: bool,
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
    },
    Union {
        #[rkyv(omit_bounds)]
        inputs: Vec<PhysicalPlan>,
        schema: Schema,
    },
    Exchange {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        partitioning: Partitioning,
    },
    /// Complete, locally planned input whose original row order is observable.
    /// Its exchange has one producer and one writer, regardless of the target layout.
    OrderedProducer {
        #[rkyv(omit_bounds)]
        input: Box<Self>,
    },
    /// Synthetic source representing pre-shuffled batches delivered to a distributed stage.
    ExchangeSource {
        has_filter_or_reduction: bool,
        estimated_base_rows: Option<u64>,
        exchange_id: u64,
        schema: Schema,
    },
    /// Streaming parallel table/file sink operator (Parquet / Hive-partitioned Parquet / Iceberg
    /// v3/v2).
    Sink {
        #[rkyv(omit_bounds)]
        input: Box<PhysicalPlan>,
        spec: SinkSpec,
    },
    /// Fixpoint of `base UNION [ALL] step`. In `step`, `CteRef { id }` reads the rows added by the
    /// previous iteration. Both branches are planned for one worker and reference no other CTE
    /// defined outside this node.
    RecursiveUnion {
        id: u64,
        #[rkyv(omit_bounds)]
        base: Box<PhysicalPlan>,
        #[rkyv(omit_bounds)]
        step: Box<PhysicalPlan>,
        distinct: bool,
        max_iterations: u64,
        schema: Schema,
    },
}

// Read and write traversal share the exhaustive classification and the same child order.
macro_rules! physical_inputs {
    ($unary:ident, $each:ident $(, $mutable:ident)?) => {
        pub(crate) fn $unary(&$($mutable)? self) -> Option<&$($mutable)? Self> {
            match self {
                Self::Filter { input, .. }
                | Self::Project { input, .. }
                | Self::HashAgg { input, .. }
                | Self::Unnest { input, .. }
                | Self::Expand { input, .. }
                | Self::Window { input, .. }
                | Self::Sort { input, .. }
                | Self::TopN { input, .. }
                | Self::Limit { input, .. }
                | Self::Distinct { input, .. }
                | Self::OrderedProducer { input }
                | Self::Exchange { input, .. }
                | Self::Sink { input, .. } => Some(input),
                Self::WithCtes { .. } | Self::HashJoin { .. } | Self::AsofJoin { .. }
                | Self::Union { .. } | Self::CteRef { .. }
                | Self::Scan { .. } | Self::ExchangeSource { .. } | Self::Values { .. }
                | Self::EmptyRelation { .. } | Self::RecursiveUnion { .. } => None,
            }
        }
        /// Direct inputs in execution order, including CTE definitions before their consumer.
        pub fn $each<'a>(&'a $($mutable)? self, mut visit: impl FnMut(&'a $($mutable)? Self)){
            match self {
                Self::WithCtes{ctes,body}=>{
                    for cte in ctes {visit(&$($mutable)? cte.plan);}
                    visit(body);
                }
                Self::HashJoin{left,right,..} | Self::AsofJoin{left,right,..}=>{visit(left);visit(right);}
                Self::Union{inputs,..}=>{for p in inputs {visit(p);}}
                Self::RecursiveUnion{base,step,..}=>{visit(base);visit(step);}
                p=>{if let Some(c)=p.$unary(){visit(c);}}
            }
        }
    };
}
impl PhysicalPlan {
    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(
            self,
            Self::EmptyRelation {
                schema: Schema::empty(),
                produce_one_row: false,
            },
        )
    }
    physical_inputs!(unary_input, for_each_child);
    physical_inputs!(unary_input_mut, for_each_child_mut, mut);

    /// Preorder traversal used for stable distributed scan IDs and statistics lineage.
    #[stacksafe::stacksafe]
    pub fn visit<'a>(&'a self, visit: &mut impl FnMut(&'a Self)) {
        visit(self);
        self.for_each_child(|child| child.visit(visit));
    }

    pub fn scan_count(&self) -> usize {
        let mut n = 0;
        self.visit(&mut |node| {
            if matches!(node, Self::Scan { .. }) {
                n += 1
            }
        });
        n
    }

    /// Freeze the input size before executing joins that can replay a build or probe.
    /// For a single source the final pruned range inventory is available when it opens.
    pub fn register_scan_progress(
        &self,
        budget: &goose_vector::ScanByteBudget,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        budget.register_scan_inventory(|| {
            let mut scans = Vec::new();
            self.visit(&mut |node| {
                if let Self::Scan { spec } = node {
                    scans.push(spec);
                }
            });
            let bytes = if scans.len() > 1 {
                scans.iter().try_fold(0u64, |sum, spec| {
                    let source = catalog.get(&spec.table_name)?;
                    let projection = extend_projection_with_filters(spec);
                    sum.checked_add(
                        source.estimated_scan_input_bytes(projection.as_deref(), &spec.filters)?,
                    )
                })
            } else {
                None
            };
            Some((scans.len(), bytes))
        });
    }

    pub fn base_tables(&self) -> Vec<String> {
        let mut names = Vec::new();
        self.visit(&mut |node| {
            if let Self::Scan { spec } = node {
                names.push(spec.table_name.clone());
            }
        });
        names
    }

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
                window_exprs,
                partial: false,
                schema,
                ..
            } if !window_exprs.is_empty()
                && window_exprs[0].partition_by.is_empty()
                && !window_exprs[0].order_by.is_empty() =>
            {
                Some(OrderKey::prefix(&window_exprs[0].order_by, schema))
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
    pub(crate) fn merge_join_delivered_ordering(&self) -> Option<Vec<OrderKey>> {
        self.merge_join_equivalent_orderings()
            .into_iter()
            .next()
            .filter(|ord| !ord.is_empty())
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

    #[stacksafe::stacksafe]
    fn merge_join_equivalent_orderings(&self) -> Vec<Vec<OrderKey>> {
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
        let Some(MergeJoinOrder {
            key_orders,
            l_order,
            ..
        }) = self.compatible_merge_join_order_with_left()
        else {
            return Vec::new();
        };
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
            match (l_out, r_out) {
                (Some(lo), Some(ro)) => {
                    primary.push(OrderKey {
                        slot: lo,
                        ascending: key.ascending,
                        nulls_first: key.nulls_first,
                    });
                    right_alt.push(OrderKey {
                        slot: ro,
                        ascending: key.ascending,
                        nulls_first: key.nulls_first,
                    });
                    has_alt = true;
                }
                (Some(lo), None) => {
                    let ok = OrderKey {
                        slot: lo,
                        ascending: key.ascending,
                        nulls_first: key.nulls_first,
                    };
                    primary.push(ok);
                    right_alt.push(ok);
                }
                (None, Some(ro)) => {
                    let ok = OrderKey {
                        slot: ro,
                        ascending: key.ascending,
                        nulls_first: key.nulls_first,
                    };
                    primary.push(ok);
                    right_alt.push(ok);
                }
                (None, None) => break,
            }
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

    /// True when this node is a bare unpartitioned, unordered `ROW_NUMBER()` window
    /// that can execute as a streaming step without buffering input.
    pub(crate) fn streams_row_numbers(&self) -> bool {
        matches!(
            self,
            Self::Window {
                window_exprs,
                partition_limit: None,
                ..
            } if matches!(
                window_exprs.as_slice(),
                [w] if w.func == goose_ir::WindowFunc::RowNumber
                    && w.partition_by.is_empty()
                    && w.order_by.is_empty()
                    && w.filter.is_none()
            )
        )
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

    /// Extracts an `IEJoin` / `PiecewiseMergeJoin` plan when this `HashJoin` represents an
    /// eligible non-equi or equi-partitioned multi-inequality interval/range join.
    #[stacksafe::stacksafe]
    pub(crate) fn ie_join_plan(&self) -> Option<crate::operators::ie_join::IeJoinPlan> {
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
        crate::operators::ie_join::IeJoinPlan::try_extract(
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
    #[stacksafe::stacksafe]
    pub(crate) fn compatible_merge_join_order(
        &self,
    ) -> Option<(
        Vec<Expr>,
        Vec<Expr>,
        Vec<crate::operators::merge_join::MergeKeyOrder>,
    )> {
        let MergeJoinOrder {
            ordered_l,
            ordered_r,
            key_orders,
            ..
        } = self.compatible_merge_join_order_with_left()?;
        Some((ordered_l, ordered_r, key_orders))
    }

    /// Same as [`Self::compatible_merge_join_order`], also returning `left`'s delivered ordering
    /// computed once so callers never re-traverse the left subtree exponentially.
    #[stacksafe::stacksafe]
    fn compatible_merge_join_order_with_left(&self) -> Option<MergeJoinOrder> {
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
            || self.ie_join_plan().is_some()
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

        // Deduplicate identical `(l_slot, r_slot)` pairs while preserving strictest
        // `null_equals_null`.
        let k = pairs.len();
        if l_order.len() < k || r_order.len() < k {
            return None;
        }
        let mut used = vec![false; k];
        let mut ordered_l = Vec::with_capacity(k);
        let mut ordered_r = Vec::with_capacity(k);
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
            ordered_l.push(on[orig_idx].0.clone());
            ordered_r.push(on[orig_idx].1.clone());
            key_orders.push(crate::operators::merge_join::MergeKeyOrder {
                asc: lk.ascending,
                nulls_first: lk.nulls_first,
                null_equals_null: null_equals_null.get(orig_idx).copied().unwrap_or(false),
            });
        }
        Some(MergeJoinOrder {
            ordered_l,
            ordered_r,
            key_orders,
            l_order,
        })
    }

    pub(crate) fn require_order(self, keys: &[SortExpr]) -> Self {
        if self.ordered_on(keys) && !self.order_depends_on_merge_join() {
            self
        } else {
            Self::Sort {
                input: Box::new(self),
                exprs: keys.to_vec(),
            }
        }
    }

    pub fn schema_ref(&self) -> Cow<'_, Schema> {
        let mut cur = self;
        loop {
            match cur {
                PhysicalPlan::WithCtes { body, .. } => cur = body,
                PhysicalPlan::CteRef { schema, .. } => return Cow::Borrowed(schema),
                PhysicalPlan::Unnest { input, fields, .. } => {
                    let mut schema = input.schema();
                    schema.fields.extend(fields.iter().cloned());
                    return Cow::Owned(schema);
                }
                PhysicalPlan::Scan { spec } => return Cow::Owned(spec.projected_schema()),
                PhysicalPlan::Values { schema, .. }
                | PhysicalPlan::EmptyRelation { schema, .. }
                | PhysicalPlan::Project { schema, .. }
                | PhysicalPlan::HashAgg { schema, .. }
                | PhysicalPlan::HashJoin { schema, .. }
                | PhysicalPlan::AsofJoin { schema, .. }
                | PhysicalPlan::Expand { schema, .. }
                | PhysicalPlan::Window { schema, .. }
                | PhysicalPlan::Union { schema, .. }
                | PhysicalPlan::RecursiveUnion { schema, .. }
                | PhysicalPlan::ExchangeSource { schema, .. } => return Cow::Borrowed(schema),
                PhysicalPlan::Filter { input, .. }
                | PhysicalPlan::Sort { input, .. }
                | PhysicalPlan::TopN { input, .. }
                | PhysicalPlan::Limit { input, .. }
                | PhysicalPlan::Distinct { input, .. }
                | PhysicalPlan::OrderedProducer { input }
                | PhysicalPlan::Exchange { input, .. } => cur = input,
                PhysicalPlan::Sink { .. } => return Cow::Owned(SinkSpec::output_schema()),
            }
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }
}
