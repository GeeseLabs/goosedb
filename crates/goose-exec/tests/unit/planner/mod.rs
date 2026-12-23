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

pub(crate) use std::collections::HashMap;
pub(crate) use std::collections::HashSet;
pub(crate) use std::sync::Arc;

pub(crate) use build_side::BuildSide;
pub(crate) use goose_exec::config::ExecutionConfig;
pub(crate) use goose_exec::test_utils::planner::*;
pub(crate) use goose_ir::DataType;
pub(crate) use goose_ir::Expr;
pub(crate) use goose_ir::Field;
pub(crate) use goose_ir::JoinType;
pub(crate) use goose_ir::LogicalPlan;
pub(crate) use goose_ir::Partitioning;
pub(crate) use goose_ir::ScalarValue;
pub(crate) use goose_ir::Schema;
pub(crate) use goose_ir::SinkFormat;
pub(crate) use goose_ir::SinkSpec;
pub(crate) use goose_ir::SortExpr;
pub(crate) use goose_ir::TableScanSpec;
pub(crate) use goose_ir::col;
pub(crate) use goose_ir::col_ref;
pub(crate) use goose_ir::next_column_id;
pub(crate) use goose_vector::TableSource;
pub(crate) use prune::prune_join_outputs;

pub(crate) use crate::operators::hash_agg::HashAggMode;
#[path = "."]
pub(crate) mod build_side {
    pub(crate) use goose_exec::test_utils::planner::build_side::*;
    pub(crate) use goose_ir::BinaryOp;

    pub(crate) use super::*;
    #[path = "build_side_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod filter_lineage {
    pub(crate) use std::collections::HashMap;
    pub(crate) use std::sync::Arc;

    pub(crate) use goose_exec::test_utils::planner::filter_lineage::*;
    pub(crate) use goose_ir::DataType;
    pub(crate) use goose_ir::Expr;
    pub(crate) use goose_ir::JoinType;
    pub(crate) use goose_ir::Schema;
    pub(crate) use goose_ir::properties::NumericBound;
    pub(crate) use goose_ir::properties::sum_bound;
    pub(crate) use goose_vector::TableSource;

    pub(crate) use super::PhysicalPlan;
    pub(crate) use crate::operators::hash_agg::HashAggMode;
    #[path = "filter_lineage_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod order {
    pub(crate) use super::*;
    #[path = "order_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod properties {
    pub(crate) use PhysicalPlan as P;
    pub(crate) use goose_exec::test_utils::planner::properties::*;

    pub(crate) use super::*;
    #[path = "properties_algebra_tests.rs"]
    mod algebra_tests;
    #[path = "properties_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod prune {
    pub(crate) use goose_exec::test_utils::planner::prune::*;

    pub(crate) use super::*;
    #[path = "prune_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod size {
    pub(crate) use goose_exec::test_utils::planner::size::*;
    pub(crate) use goose_ir::stats::cardinality as rows;

    pub(crate) use super::*;
    #[path = "size_tests.rs"]
    mod tests;
}
#[path = "cost_profile_tests.rs"]
mod cost_profile_tests;
#[path = "prop_model_tests.rs"]
mod prop_model_tests;
#[path = "scan_work_tests.rs"]
mod scan_work_tests;
#[path = "search_tests.rs"]
mod search_tests;
#[path = "tests.rs"]
mod tests;
