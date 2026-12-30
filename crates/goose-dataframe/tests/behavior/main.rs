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

mod comparison_semantics;
mod distributed_plan_golden;
mod dynamic_pivot;
mod eager_distinct;
mod fast_path_switches;
mod iceberg;
mod optimizer_plans;
mod pivot_and_temp_view;
mod plan_verification;
mod real_stats_plans;
#[path = "../common/rows.rs"]
mod rows;
mod scan_filter_elision;
mod sql_precision;
pub use goose_dataframe::sql_fixture;
