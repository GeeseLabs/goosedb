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

pub(crate) mod aggregate_membership;
pub(crate) mod bindings;
pub mod canonicalize;
pub mod constant_folding;
pub(crate) mod disjunction;
pub mod filter_merge;
pub mod group_key_pruning;
pub(crate) mod intersect_inputs;
pub mod join_reorder;
pub mod limit_pushdown;
pub(crate) mod membership;
pub(crate) mod narrow_join_project;
pub(crate) mod offset;
pub(crate) mod outer;
pub(crate) mod outer_aggregate;
pub mod predicate_pushdown;
pub mod projection_pruning;
pub mod redundant_elim;

pub use canonicalize::Canonicalize;
pub use constant_folding::ConstantFolding;
pub use filter_merge::FilterMerge;
pub use group_key_pruning::PruneGroupByKeys;
pub use join_reorder::JoinReorder;
pub use limit_pushdown::LimitPushdown;
pub use predicate_pushdown::PredicatePushdown;
pub use projection_pruning::ProjectionPruning;
pub use redundant_elim::RedundantElimination;

pub mod subquery;
pub use subquery::SubqueryDecorrelation;
pub mod equivalence;
pub use equivalence::EquivalencePropagation;
pub mod cte;
pub use cte::InlineCte;

pub mod window_reorder;
pub use window_reorder::ReorderWindows;
pub mod window_topn;
pub use window_topn::WindowTopNPushdown;

pub mod common_subplans;
pub mod eager_distinct;
pub mod existential;
pub mod fuse_aggregates;
pub mod join_reductions;
