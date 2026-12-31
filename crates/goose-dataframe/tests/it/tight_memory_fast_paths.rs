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

//! Queries that finish within a small memory limit without a fast path must also finish with
//! it. Inputs are native tables with small stripes, so scans fit beside the operator under test.

use std::path::Path;

use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseWriteOptions;
use goose_session::SessionContext;

use crate::parquet_fixture::collect_rows;
use crate::parquet_fixture::run_sql_with_profile;
use crate::test_dir::TestDir;

const MIB: usize = 1 << 20;
/// Runs per setting. Drivers claim morsels in a different order each time.
const RUNS: usize = 4;

/// Writes the result of `sql` as a native table and returns a scannable reference to it.
fn native_table(dir: &Path, name: &str, stripe_rows: usize, sql: &str) -> String {
    let ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    let (batches, _) = run_sql_with_profile(&ctx, sql).unwrap();
    let path = dir.join(name).with_extension("goose");
    let options = GooseWriteOptions {
        stripe_rows: Some(stripe_rows),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(&path, &batches[0].schema, options).unwrap();
    for batch in &batches {
        writer.write_batch(&batch.compact()).unwrap();
    }
    writer.finish().unwrap();
    format!("'{}'", path.display())
}

/// Runs `sql` repeatedly, checks every result against `expected`, and returns the bytes spilled
/// by the run that spilled least.
fn check(
    config: &ExecutionConfig,
    dir: &Path,
    sql: &str,
    expected: &[Vec<ScalarValue>],
    label: &str,
) -> u64 {
    let ctx = SessionContext::with_config(config.clone()).with_spill_dir(dir.join("spill"));
    (0..RUNS)
        .map(|run| {
            let (batches, profile) = run_sql_with_profile(&ctx, sql)
                .unwrap_or_else(|err| panic!("{label}, run {run}: {err:?}"));
            assert_eq!(collect_rows(&batches), expected, "{label}, run {run}");
            profile.aggregate_spilled_bytes()
        })
        .min()
        .unwrap()
}

fn unlimited(sql: &str) -> Vec<Vec<ScalarValue>> {
    let ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    collect_rows(&run_sql_with_profile(&ctx, sql).unwrap().0)
}

/// The direct layout of these dense keys fits where the salted table does not. Keeping two such
/// builds resident used to leave the probe scan without a decode window.
#[test]
fn stacked_anti_joins_spill_alike_with_and_without_direct_lookup() {
    let dir = TestDir::new("tight_memory_direct_lookup");
    let facts = native_table(
        dir.path(),
        "facts",
        4096,
        "SELECT CAST((value * 7919) % 10000 AS INT) AS cust,
                CAST((value * 31) % 365 AS INT) AS day,
                CAST((value * 17) % 100 AS INT) AS qty
         FROM generate_series(1, 48000) t(value)",
    );
    let returns = native_table(
        dir.path(),
        "returns",
        4096,
        "SELECT CAST((value * 104729) % 10000 AS INT) AS cust,
                CAST((value * 7) % 365 AS INT) AS day
         FROM generate_series(1, 4000) t(value)",
    );
    let sql = format!(
        "SELECT COUNT(*) FROM {returns} r
         WHERE NOT EXISTS (SELECT 1 FROM {facts} f1
                           WHERE f1.cust = r.cust AND f1.day <> r.day AND f1.qty > 57)
           AND NOT EXISTS (SELECT 1 FROM {facts} f2
                           WHERE f2.cust = r.cust AND f2.day > r.day)"
    );
    let expected = unlimited(&sql);
    // MIN/MAX witnesses would replace both row lookups.
    let rows_only = FastPathSet::default().with(FastPath::JoinWitness);
    for disabled in [rows_only, rows_only.with(FastPath::JoinDirectLookup)] {
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(2 * MIB))
            .with_disabled_fast_paths(disabled);
        let label = format!("disabled: {disabled}");
        let spilled = check(&config, dir.path(), &sql, &expected, &label);
        assert!(spilled > 0, "{label}: the build stayed resident");
    }
}

#[test]
fn partitioned_running_sum_fits_with_and_without_prefix_scan() {
    let dir = TestDir::new("tight_memory_prefix_scan");
    let facts = native_table(
        dir.path(),
        "facts",
        2048,
        "SELECT value AS id,
                CAST((value * 31) % 365 AS INT) AS day,
                CONCAT('region-', CAST(value % 5 AS VARCHAR)) AS region,
                CAST((value * 13) % 10007 AS DECIMAL(12, 2)) AS price
         FROM generate_series(1, 20000) t(value)",
    );
    let sql = format!(
        "SELECT COUNT(*), MAX(w), SUM(w)
         FROM (SELECT SUM(f.price) OVER (PARTITION BY f.region ORDER BY f.day, f.id) AS w
               FROM {facts} f) t"
    );
    let expected = unlimited(&sql);
    let generic = FastPathSet::default().with(FastPath::WindowPrefixScan);
    for disabled in [FastPathSet::default(), generic] {
        for limit in [2 * MIB, 3 * MIB, 4 * MIB] {
            let config = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_memory_limit_bytes(Some(limit))
                .with_disabled_fast_paths(disabled);
            let label = format!("limit {limit}, disabled: {disabled}");
            check(&config, dir.path(), &sql, &expected, &label);
            assert_eq!(
                config
                    .fast_paths
                    .selections()
                    .count(FastPath::WindowPrefixScan)
                    > 0,
                disabled.is_empty(),
                "{label}"
            );

            let workers: Vec<_> = (0..2)
                .map(|i| {
                    let spill = dir.path().join(format!("worker{i}"));
                    let storage = goose_lakehouse::io_storage_provider_with_spill_dir(Some(spill));
                    WorkerNode::start_with_storage("127.0.0.1:0", config.clone(), storage).unwrap()
                })
                .collect();
            let distributed = config.with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
            });
            let label = format!("2 workers, {label}");
            check(&distributed, dir.path(), &sql, &expected, &label);
        }
    }
}

/// Two in-process workers sharing a single 4 MiB pool run `WindowExec` and `LocalExchange`
/// readers concurrently. Leaving bounded-pool headroom in `WindowStage` and optional packed
/// scratch prevents one worker from starving the sibling worker's exchange decode window.
#[test]
fn shared_pool_two_worker_running_sum_fits_within_4_mib() {
    let dir = TestDir::new("tight_memory_shared_pool_window");
    let facts = native_table(
        dir.path(),
        "facts",
        2048,
        "SELECT value AS id,
                CAST(value % 4 AS INT) AS region,
                CAST(value / 128 AS INT) AS day,
                CASE WHEN value % 53 = 0 THEN NULL
                     ELSE CAST((value * 13) % 10007 + 100 AS DECIMAL(12, 2))
                END AS price
         FROM generate_series(1, 32768) t(value)",
    );
    let sql = format!(
        "SELECT COUNT(*), MAX(w), SUM(w)
         FROM (SELECT SUM(f.price) OVER (PARTITION BY f.region ORDER BY f.day, f.id) AS w
               FROM {facts} f) t"
    );
    let expected = unlimited(&sql);
    let generic = FastPathSet::default().with(FastPath::WindowPrefixScan);
    for disabled in [FastPathSet::default(), generic] {
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_morsel_size(2048)
            .with_memory_limit_bytes(Some(4 * MIB))
            .with_disabled_fast_paths(disabled)
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
        let label = format!("in-process 2 workers 4 MiB, disabled: {disabled}");
        let ctx = SessionContext::with_config(config).with_spill_dir(dir.path().join("spill"));
        for run in 0..8 {
            let (batches, _) = run_sql_with_profile(&ctx, &sql)
                .unwrap_or_else(|err| panic!("{label}, run {run}: {err:?}"));
            assert_eq!(collect_rows(&batches), expected, "{label}, run {run}");
        }
    }
}
