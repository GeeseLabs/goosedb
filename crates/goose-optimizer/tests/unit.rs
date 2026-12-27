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

pub(crate) fn assert_converges(plan: &goose_ir::LogicalPlan) {
    let bound = goose_ir::test_support::bind_test_plan(plan.clone());
    goose_optimizer::test_utils::assert_converges_bound(&bound);
}

mod unit {
    mod canonicalize;
    mod cardinality;
    mod common_subplans;
    mod constant_folding;
    mod cte;
    mod disjunction;
    mod equivalence;
    mod existential;
    mod filter_merge;
    mod generalization;
    mod intersect_inputs;
    mod join_and_cardinality;
    mod join_reductions;
    mod join_reorder;
    mod join_reorder_equivalent;
    mod join_reorder_partitioned;
    mod lib_fixed_point;
    mod limit_pushdown;
    mod membership;
    mod narrow_join_project;
    mod offset;
    mod outer;
    mod predicate_pushdown;
    mod projection_pruning;
    mod redundant_elim;
    mod star_join_statistics;
    mod subquery_dependent;
    mod subquery_domain;
    mod subquery_lift;
    mod subquery_window;
    mod topn_and_decorrelation;
    mod wide_schema_and_cutoff_cliffs;
    mod window_and_join_reorder;
    mod window_topn;
}
