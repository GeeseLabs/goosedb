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

pub(crate) mod canonicalize;
pub(crate) mod common_subplans;
pub(crate) mod constant_folding;
pub(crate) mod eager_distinct;
pub(crate) mod equivalence;
pub(crate) mod existential;
pub(crate) mod filter_merge;
pub(crate) mod grouped_membership;
pub(crate) mod inline_cte;
pub(crate) mod intersect_inputs;
pub(crate) mod join_reductions;
pub(crate) mod join_reorder;
pub(crate) mod limit_pushdown;
pub(crate) mod merge_aggregates;
pub(crate) mod narrow_join_project;
pub(crate) mod predicate_pushdown;
pub(crate) mod projection_pruning;
pub(crate) mod prune_group_keys;
pub(crate) mod redundant_elim;
pub(crate) mod reorder_windows;
pub(crate) mod shared_cte_filters;
pub(crate) mod subquery;
pub(crate) mod window_topn;

pub use canonicalize::Canonicalize;
pub use common_subplans::CommonSubplans;
pub use constant_folding::ConstantFolding;
pub use eager_distinct::EagerDistinctPushdown;
pub use equivalence::EquivalencePropagation;
pub use existential::ExistentialSelfJoin;
pub use filter_merge::FilterMerge;
pub use inline_cte::InlineCte;
pub use join_reductions::JoinReductions;
pub use join_reorder::JoinCostModel;
pub use join_reorder::JoinReorder;
pub use limit_pushdown::LimitPushdown;
pub use merge_aggregates::MergeSameTableAggregates;
pub use predicate_pushdown::PredicatePushdown;
pub use projection_pruning::ProjectionPruning;
pub use prune_group_keys::PruneGroupByKeys;
pub use redundant_elim::RedundantElimination;
pub use reorder_windows::ReorderWindows;
pub use shared_cte_filters::SharedCteFilters;
pub use subquery::SubqueryDecorrelation;
pub use window_topn::WindowTopNPushdown;
