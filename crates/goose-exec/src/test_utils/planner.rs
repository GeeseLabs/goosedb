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

pub use crate::planner::properties::CanonicalExpr;
pub use crate::planner::properties::DeliveredDist;
pub use crate::planner::properties::DeliveredProps;
pub use crate::planner::properties::DistributionReq;
pub use crate::planner::properties::OrderKeyProp;
pub use crate::planner::properties::OrderReq;
pub use crate::planner::properties::PropKey;
pub use crate::planner::properties::RequiredProps;
pub use crate::planner::search::CteBinding;
pub use crate::planner::search::CteEnvId;
pub use crate::planner::search::MAX_SEARCH_STATES;
pub use crate::planner::search::PhysSearchKey;
pub use crate::planner::search::PhysWinner;
pub use crate::planner::search::PhysicalSearchEngine;
pub use crate::planner::search::ReqPropsId;
pub use crate::planner::search::SearchStats;
pub use crate::planner::search::demand::ColumnDemand;
pub use crate::planner::*;
pub mod build_side {
    pub use crate::planner::build_side::*;
}
pub mod cardinality {
    pub use crate::planner::cardinality::*;
}
pub mod demand {
    pub use crate::planner::search::demand::*;
}
pub mod eager {
    pub use crate::planner::aggregate::eager::*;
}
pub mod filter_lineage {
    pub use crate::planner::filter_lineage::*;
}
pub mod properties {
    pub use crate::planner::properties::*;
}
pub mod prune {
    pub use crate::planner::prune::*;
}
pub mod search {
    pub use crate::planner::search::*;
}
pub mod trace {
    pub use crate::planner::search::trace::*;
}
pub mod size {
    pub fn fanout(exchanges: Vec<ExchangeVolume>) -> FanoutEstimate {
        let mut estimate = FanoutEstimate::with_config(&crate::ExecutionConfig::default());
        estimate.exchanges = exchanges;
        estimate
    }
    pub use crate::planner::size::*;
}
pub fn all_field_keys(schema: &goose_ir::Schema) -> std::collections::HashSet<goose_ir::ColumnId> {
    crate::planner::all_field_keys(schema)
}
pub struct WitnessFixture {
    pub left_key: usize,
    pub right_key: usize,
    pub left_value: usize,
    pub right_value: usize,
    pub comparison: goose_ir::BinaryOp,
    pub witness_rows: u64,
    pub candidate_rows: Option<usize>,
    pub candidate_width: usize,
    pub can_filter_scan: bool,
}
impl WitnessFixture {
    pub fn build(self) -> WitnessSpec {
        WitnessSpec {
            left_key: self.left_key,
            right_key: self.right_key,
            left_value: self.left_value,
            right_value: self.right_value,
            comparison: self.comparison,
            witness_rows: self.witness_rows,
            candidate_rows: self.candidate_rows,
            candidate_width: self.candidate_width,
            can_filter_scan: self.can_filter_scan,
        }
    }
}
