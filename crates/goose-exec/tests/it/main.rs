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

mod build_dict_and_broadcast_regressions;
mod common;
mod cross_stage_filter_parity;
mod distributed_and_exchange;
mod distributed_c1;
mod distributed_c3;
mod distributed_execution;
mod distributed_fault_recovery;
mod distributed_spill_hardening;
mod eager;
mod exec_perf_regressions;
mod filter_sample;
mod grouping_admission;
mod hash_agg_edge_cases;
mod heterogeneous_workers;
mod memory_pool;
mod operators_and_rf;
mod parallel_sink;
mod pull_shuffle;
#[path = "../common/rows.rs"]
mod rows;
mod scale_components;
mod scan_filter_perf_regressions;
mod scan_length_projection;
mod shuffle_reservoir;
mod tests_wire_codec;
mod window_join_setops_edge_cases;
mod work_lease_and_dag;
