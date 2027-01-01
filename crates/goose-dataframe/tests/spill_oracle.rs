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

#[path = "../../goose-lakehouse/tests/common/scan_faults.rs"]
mod scan_faults;

use std::io;
use std::path::Path;
use std::sync::Arc;

use goose_exec::ExecError;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::test_utils::fault::FailAfterNBytes;
use goose_exec::test_utils::fault::tight_memory_pool;
use goose_io::Bytes;
use goose_io::DiskSpillRuntime;
use goose_io::IoError;
use goose_io::QuerySpillAccount;
use goose_io::SpillCapacityPolicy;
use goose_io::SpillFaultHook;
use goose_io::SpillGovernor;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::sample_bits;
use goose_session::SessionContext;
use goose_test_kit::fault::TruncatingReader;
use goose_test_kit::fault::budget_thresholds;
use goose_test_kit::fault::truncation_cutoffs;
use goose_vector::ContainerMemory;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use scan_faults::Fault;
use scan_faults::Store;

type Rows = Vec<Vec<V>>;

fn batches(schema: &Schema, seed: u64) -> Vec<RowVector> {
    (0..32)
        .map(|chunk| {
            let ids = chunk * 128..(chunk + 1) * 128;
            let keys = ids
                .clone()
                .map(|i| {
                    let n = sample_bits(seed + i as u64);
                    if n.is_multiple_of(37) {
                        return V::Null(DataType::Utf8);
                    }
                    // A shared hot key, duplicates, and unmatched keys on both sides.
                    let k = if n.is_multiple_of(83) { 0 } else { n % 6000 };
                    V::Utf8(format!("{k:04}{}", "w".repeat(320 + k as usize % 128)))
                })
                .collect::<Vec<_>>();
            let values = ids
                .clone()
                .map(|i| {
                    V::Int64(match i % 97 {
                        0 => i64::MIN,
                        1 => i64::MAX,
                        _ => i - 2048,
                    })
                })
                .collect::<Vec<_>>();
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids.map(V::Int64).collect::<Vec<_>>())
                        .unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &keys).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                ],
            )
            .unwrap()
        })
        .collect()
}

fn session(drivers: usize, host: Arc<GlobalContext>) -> SessionContext {
    let mut ctx = SessionContext::with_config_for_host(
        ExecutionConfig {
            num_drivers: drivers,
            hash_partitions: drivers,
            batch_size: 128,
            morsel_size: 256,
            ..Default::default()
        },
        host,
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]);
    for (table, seed) in [("a", 12345), ("b", 67890)] {
        ctx.register_memory(table, schema.clone(), batches(&schema, seed));
    }
    ctx
}

fn execute(
    host: &GlobalContext,
    ctx: &SessionContext,
    plan: &PhysicalPlan,
    pool: &Arc<MemoryPool>,
    disk: &Arc<DiskSpillRuntime>,
) -> exn::Result<Rows, ExecError> {
    let exec = ExecutionContext::local(ctx.config(), ctx.catalog())
        .with_memory_pool(pool.clone())
        .with_spill_runtime(disk.clone());
    let budget = ContainerMemory::current_for_host(host).unwrap();
    let workspace = budget.spill_workspace();
    workspace.enable_trace();
    let files = disk.files_created();
    let result = (|| {
        let mut rows = Vec::new();
        for batch in execute_physical_plan_stream(plan, &exec)? {
            let batch = batch?;
            rows.extend(batch.active_indices().map(|i| batch.get_row(i)));
        }
        Ok(rows)
    })();
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    assert_eq!(budget.data_active(), 0);
    let trace = workspace.take_trace();
    if disk.files_created() > files {
        let last = trace.last().expect("missing spill workspace trace");
        assert!(last.after.active_permits.is_empty());
    }
    assert_eq!(workspace.writer_bytes(), 0);
    assert_eq!(workspace.active_scratch_bytes(), 0);
    assert_eq!(workspace.waiter_count(), 0);
    assert_eq!(disk.live_bytes(), 0);
    assert_eq!(disk.account().total_accounted_bytes(), 0);
    result
}

enum SpillFault {
    PartialWrite,
    Flush,
    Truncate,
}

impl SpillFaultHook for SpillFault {
    fn before_write(&self, _: &Path, offset: u64, _: usize) -> io::Result<Option<usize>> {
        match self {
            Self::PartialWrite if offset == 0 => Ok(Some(1)),
            Self::PartialWrite => Err(io::ErrorKind::StorageFull.into()),
            Self::Truncate | Self::Flush => Ok(None),
        }
    }

    fn before_flush(&self, path: &Path) -> io::Result<()> {
        if matches!(self, Self::Flush) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        // Writes have completed, but no reader can have opened this run yet.
        if matches!(self, Self::Truncate) {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)?
                .set_len(1)?;
        }
        Ok(())
    }
}

fn check(sql: &str, operator: &str, faults: bool) {
    let host = GlobalContext::isolated()
        .parallelism(4)
        .cgroup_memory_limit_bytes(Some(256 << 20))
        .build();
    let _guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let policy = SpillCapacityPolicy::explicit(None, 0);
    let disk = Arc::new(DiskSpillRuntime::with_governor(
        dir.path(),
        Arc::new(SpillGovernor::with_policy(policy)),
        QuerySpillAccount::anonymous(),
    ));
    // The wide keys exceed one MiB. Individual batches and replay partitions fit.
    let limit = 1 << 20;
    let mut expected: Option<Rows> = None;
    for (drivers, bytes) in [(1, usize::MAX), (1, limit), (4, limit)] {
        let ctx = session(drivers, Arc::clone(&host));
        let plan = ctx
            .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
            .unwrap();
        let tree = plan.display_tree();
        assert!(tree.contains(operator), "{tree}");
        let pool = MemoryPool::new(bytes);
        let mut run = || {
            let before = disk.bytes_spilled();
            let mut rows = execute(&host, &ctx, &plan, &pool, &disk)
                .unwrap_or_else(|e| panic!("{sql} {drivers}: {e:?}"));
            assert_eq!(
                disk.bytes_spilled() > before,
                bytes == limit,
                "{sql} drivers={drivers}, peak={}",
                pool.peak_bytes()
            );
            assert!(!rows.is_empty());
            if !matches!(operator, "SortExec" | "TopNExec") {
                rows.sort_unstable();
            }
            let Some(reference) = &expected else {
                expected = Some(rows);
                return;
            };
            assert_eq!(rows.len(), reference.len(), "{sql}");
            for (i, (actual, wanted)) in rows.iter().zip(reference).enumerate() {
                assert_eq!(actual, wanted, "{sql} drivers={drivers} row={i}");
            }
        };
        if faults && drivers == 1 && bytes == limit {
            for (fault, code) in [
                (SpillFault::PartialWrite, ErrorCode::QuotaExceeded),
                (SpillFault::Flush, ErrorCode::QuotaExceeded),
                (SpillFault::Truncate, ErrorCode::DataCorruption),
            ] {
                disk.governor().set_fault_hook(Some(Arc::new(fault)));
                let before = disk.files_created();
                let Err(err) = execute(&host, &ctx, &plan, &pool, &disk) else {
                    panic!("injected spill fault did not fail {sql}");
                };
                assert!(disk.files_created() > before, "{sql}");
                assert_eq!(err.code, code, "{sql}: {err:?}");
                disk.governor().set_fault_hook(None);
                run();
            }
        } else {
            run();
        }
    }
}

#[test]
fn grouped() {
    check(
        "SELECT k, COUNT(*), SUM(id), MIN(v), MAX(v) FROM a GROUP BY k HAVING COUNT(*) > 1",
        "HashAggExec",
        true,
    );
}

#[test]
fn sort() {
    check(
        "SELECT * FROM a ORDER BY k NULLS LAST, v DESC, id",
        "SortExec",
        true,
    );
}

#[test]
fn top_n() {
    check(
        "SELECT * FROM a ORDER BY k NULLS FIRST, v DESC, id LIMIT 3000 OFFSET 37",
        "TopNExec",
        false,
    );
}

#[test]
fn window() {
    check(
        "SELECT id, ROW_NUMBER() OVER w, LAG(v) OVER w FROM a WINDOW w AS (PARTITION BY k ORDER BY v, id)",
        "WindowExec",
        false,
    );
}

#[test]
fn joins() {
    for kind in ["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"] {
        let projection = if kind.starts_with("LEFT ") {
            "a.id"
        } else {
            "a.id, b.id"
        };
        check(
            &format!("SELECT {projection} FROM a {kind} JOIN b ON a.k = b.k"),
            "HashJoinExec",
            kind == "INNER",
        );
    }
}

async fn respond(_: &str, bytes: Bytes, fault: Option<Fault>) -> exn::Result<Bytes, IoError> {
    match fault {
        Some(Fault::Transient) => Err(IoError::transport("interrupted range").into()),
        Some(Fault::Short) => Ok(bytes.slice(..1)),
        None => Ok(bytes),
    }
}

#[test]
fn scan_recovery() {
    let host = GlobalContext::isolated()
        .parallelism(1)
        .cgroup_memory_limit_bytes(Some(256 << 20))
        .build();
    let _guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(DiskSpillRuntime::new(dir.path()));
    let pool = MemoryPool::new(4 << 20);
    for fault in [Fault::Transient, Fault::Short] {
        let data = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        for source in scan_faults::sources(data.path(), store.clone()) {
            let mut ctx = SessionContext::new_for_host(Arc::clone(&host));
            let sql = format!("SELECT SUM(v % 97) FROM {}", source.name());
            ctx.register_table(source.name().to_owned(), source);
            let plan = ctx
                .physical_query_plan(&ctx.query_logical_plan(&sql).unwrap())
                .unwrap();
            *store.trigger.lock() = Some(fault);
            let err = execute(&host, &ctx, &plan, &pool, &disk).unwrap_err();
            assert!(store.trigger.lock().is_none(), "{sql} {fault:?}: {err:?}");
            assert_eq!(err.code, ErrorCode::Transport, "{sql} {fault:?}: {err:?}");
            let total = scan_faults::values().map(|v| v % 97).sum();
            assert_eq!(
                execute(&host, &ctx, &plan, &pool, &disk).unwrap(),
                vec![vec![V::Int64(total)]]
            );
        }
    }
}

#[test]
fn tight_budgets_and_truncated_files_fail_cleanly() {
    let host = GlobalContext::isolated()
        .parallelism(1)
        .cgroup_memory_limit_bytes(Some(256 << 20))
        .build();
    let _guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(DiskSpillRuntime::new(dir.path()));
    let mut ctx = session(1, Arc::clone(&host));

    let sql = "SELECT k, SUM(v % 97) FROM a GROUP BY k ORDER BY k";
    let plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
        .unwrap();
    let roomy = tight_memory_pool(64 << 20);
    let expected = execute(&host, &ctx, &plan, &roomy, &disk).unwrap();
    for bytes in budget_thresholds(roomy.peak_bytes()) {
        let budget = FailAfterNBytes::new(bytes);
        match execute(&host, &ctx, &plan, &budget.pool(), &disk) {
            Ok(rows) => assert_eq!(rows, expected, "{bytes}"),
            Err(err) => {
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded, "{bytes}: {err:?}");
                assert!(bytes < roomy.peak_bytes());
            }
        }
        budget.assert_clean();
    }

    let whole = dir.path().join("whole.parquet");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT id, v FROM a) TO '{}'",
        whole.display()
    ))
    .unwrap();
    let bytes = std::fs::read(&whole).unwrap();
    for cutoff in truncation_cutoffs(bytes.len()) {
        let path = dir.path().join(format!("cut-{cutoff}.parquet"));
        let mut cut = TruncatingReader::truncate_at(bytes.as_slice(), cutoff);
        io::copy(&mut cut, &mut std::fs::File::create(&path).unwrap()).unwrap();
        let sql = format!("SELECT SUM(v % 97) FROM '{}'", path.display());
        assert!(ctx.execute_etl_sql(&sql).is_err(), "cutoff {cutoff}");
    }
}
