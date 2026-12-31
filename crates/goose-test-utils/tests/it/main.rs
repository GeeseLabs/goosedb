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

mod dst_distributed;
mod dst_smoke;
mod exec_ir_regressions;
mod exec_matrix_hardening;
mod exec_optimizer_regressions;
mod exec_topology_differential;
mod iceberg_partitions;
mod metamorphic_physical_work;
mod optimizer_exec_extensions;
mod set_op_dedup;
#[path = "../common/sql_logic.rs"]
mod sql_logic;
mod sql_soundness_regressions;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_session::SessionContext;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::TestWorkerCluster;
use sql_logic::run_standard_suite;
use sql_logic::run_suite;
use sql_logic::slt_tests;

#[test]
fn iceberg_partition_transforms_round_trip_locally() {
    let dir = TestDir::new("iceberg_transforms");
    iceberg_partitions::check_transforms(dir.path().to_str().unwrap(), Default::default());
}

#[test]
fn mark_and_having_queries_span_two_row_batches_in_four_modes() {
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(2);
    let workers = TestWorkerCluster::start(2, &config);
    for cfg in [
        config.clone().with_num_drivers(1),
        config.clone().with_num_drivers(4),
        config
            .clone()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
        config.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        }),
    ] {
        let dir = TestDir::new("slt_two_rows");
        run_suite(
            &mut SessionContext::with_config(cfg),
            dir.path(),
            "marks_and_completed_groups.slt",
        );
    }
}

#[test]
fn shared_ctes_and_hash_aggregates_work_in_process() {
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    for name in ["nested_cte_bindings.slt", "hash_aggregate_oracle.slt"] {
        let dir = TestDir::new("slt_in_process");
        run_suite(
            &mut SessionContext::with_config(config.clone()),
            dir.path(),
            name,
        );
    }
}

fn run_with_forced_spill(name: &str) {
    let scratch = TestDir::new("slt_spill");
    run_standard_suite(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(8)
            .with_morsel_size(16)
            .with_memory_limit_bytes(Some(512 * 1024)),
        Some(scratch.path()),
        name,
    );
}

fn run_on_tcp_workers(name: &str) {
    let worker_config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(16)
        .with_morsel_size(32);
    let workers =
        TestWorkerCluster::with_storage(2, &worker_config, &goose_lakehouse::io_storage_provider());
    run_standard_suite(
        worker_config.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        }),
        None,
        name,
    );
}

mod sqllogictest_forced_spill {
    super::slt_tests!(super::run_with_forced_spill);
}

mod sqllogictest_tcp_workers {
    super::slt_tests!(super::run_on_tcp_workers);
}
