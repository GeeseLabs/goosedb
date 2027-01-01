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

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use goose_exec::ExecGlobalContext;
use goose_exec::ExecutionConfig;
use goose_exec::pool::MorselThreadPool;
use goose_io::BoxFuture;
use goose_io::CoalesceOptions;
use goose_io::IoError;
use goose_io::LocalFileStore;
use goose_io::LocalPathPolicy;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_session::SessionContext;
use goose_vector::ScanByteBudget;
use parking_lot::Mutex;

use crate::parquet_fixture::high_entropy_tag;
use crate::parquet_fixture::make_batch;

struct OpenGateOnDrop(Arc<AsyncGate>);

impl Drop for OpenGateOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

fn execute_sql_direct(
    ctx: &SessionContext,
    sql: &str,
) -> (Vec<goose_vector::RowVector>, goose_exec::ExecutionProfile) {
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let physical = ctx.physical_query_plan(&optimized).unwrap();
    ctx.execute_physical(&physical).unwrap()
}

#[derive(Default)]
struct AsyncGate {
    state: Mutex<(bool, Vec<Waker>)>,
}

impl AsyncGate {
    fn open(&self) {
        let wakers = {
            let mut guard = self.state.lock();
            guard.0 = true;
            std::mem::take(&mut guard.1)
        };
        for w in wakers {
            w.wake();
        }
    }

    fn wait(self: &Arc<Self>) -> GateWaitFuture {
        GateWaitFuture {
            gate: Arc::clone(self),
        }
    }
}

struct GateWaitFuture {
    gate: Arc<AsyncGate>,
}

impl Future for GateWaitFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut guard = self.gate.state.lock();
        if guard.0 {
            Poll::Ready(())
        } else {
            if !guard.1.iter().any(|w| w.will_wake(cx.waker())) {
                guard.1.push(cx.waker().clone());
            }
            Poll::Pending
        }
    }
}

/// Inserts 64 KiB of zero padding ahead of the Parquet footer so data pages lie outside
/// the initial 64 KiB footer tail read and exercise true on-demand / prefetched ObjectStore GETs.
/// Returns `(data_end_offset, padded_path)`.
fn write_padded_parquet(
    dir: &Path,
    name: &str,
    schema: &Schema,
    batches: &[goose_vector::RowVector],
    row_group_size: usize,
) -> (u64, std::path::PathBuf) {
    let raw_path = dir.join(format!("{name}_raw.parquet"));
    write_parquet_file(&raw_path, schema, batches, row_group_size).unwrap();
    let mut bytes = std::fs::read(&raw_path).unwrap();
    let end = bytes.len();
    let metadata_len = u32::from_le_bytes(bytes[end - 8..end - 4].try_into().unwrap()) as usize;
    let footer_start = end - metadata_len - 8;
    let footer = bytes.split_off(footer_start);
    let data_end = bytes.len() as u64;
    bytes.resize(bytes.len() + 64 * 1024, 0);
    bytes.extend(footer);
    let padded_path = dir.join(format!("{name}.parquet"));
    std::fs::write(&padded_path, bytes).unwrap();
    (data_end, padded_path)
}

struct GatedObjectStore {
    inner: LocalFileStore,
    armed: AtomicBool,
    should_gate: Box<dyn Fn(u64, usize) -> bool + Send + Sync>,
    entered_tx: Mutex<Option<mpsc::Sender<()>>>,
    gated_hits: AtomicUsize,
    gate: Arc<AsyncGate>,
}

impl ObjectStore for GatedObjectStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.inner.file_len(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<goose_io::object_store::Bytes, IoError>> {
        let hit = self.armed.load(Ordering::Acquire) && (self.should_gate)(start, len);
        let gate_fut = if hit {
            self.gated_hits.fetch_add(1, Ordering::AcqRel);
            if let Some(tx) = self.entered_tx.lock().take() {
                let _ = tx.send(());
            }
            Some(self.gate.wait())
        } else {
            None
        };
        Box::pin(async move {
            if let Some(wait) = gate_fut {
                wait.await;
            }
            self.inner.get_range(key, start, len).await
        })
    }
}

#[test]
fn ready_first_work_stealing_decodes_later_row_groups_while_straggler_slot_zero_is_in_flight() {
    let tmp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let vals: Vec<ScalarValue> = (0..2048_i64).map(ScalarValue::Int64).collect();
    let batch = make_batch(&schema, [vals]);
    let (data_end, padded_path) =
        write_padded_parquet(tmp.path(), "straggler", &schema, &[batch], 256);

    for (num_drivers, prefetch_morsels) in [(1_usize, 8_usize), (1, 4), (4, 8)] {
        let gate = Arc::new(AsyncGate::default());
        let (rg0_tx, rg0_rx) = mpsc::channel();
        let store = Arc::new(GatedObjectStore {
            inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
            armed: AtomicBool::new(false),
            // RowGroup 0 begins immediately after the 4-byte "PAR1" magic header.
            should_gate: Box::new(move |start, _len| start == 4 && start < data_end),
            entered_tx: Mutex::new(Some(rg0_tx)),
            gated_hits: AtomicUsize::new(0),
            gate: Arc::clone(&gate),
        });
        let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
        let src = ParquetTableSource::open_with_object_store(
            "t",
            vec![padded_path.clone()],
            store_dyn,
            ObjectStoreScanOptions {
                io_concurrency: 8,
                prefetch_morsels,
                coalesce: CoalesceOptions::default(),
                mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
                ..Default::default()
            },
        )
        .unwrap();
        store.armed.store(true, Ordering::Release);

        let host = GlobalContext::isolated().build();
        host.set_extension(Arc::new(ExecGlobalContext::with_worker_threads_for_host(
            &host, 1,
        )));
        let scan_budget =
            ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);

        std::thread::scope(|s| {
            let _open_on_unwind = OpenGateOnDrop(Arc::clone(&gate));
            let budget_for_query = scan_budget.clone();
            let query_handle = s.spawn(move || {
                let _h = host.enter();
                let _b = budget_for_query.enter();
                let cfg = ExecutionConfig {
                    num_drivers,
                    batch_size: 128,
                    scan_byte_budget: budget_for_query,
                    ..ExecutionConfig::default()
                };
                let mut ctx = SessionContext::with_config(cfg);
                ctx.register_table("t", Arc::new(src));
                let (batches, _) = execute_sql_direct(&ctx, "SELECT SUM(v) FROM t");
                assert_eq!(batches.len(), 1);
                assert_eq!(
                    batches[0].get_row(0),
                    vec![ScalarValue::Int64(2047 * 2048 / 2)]
                );
            });

            // Wait until RowGroup 0's S3 GET is parked in flight.
            rg0_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Even while RowGroup 0 is completely stalled in flight, Ready-First stealing must
            // bypass slot 0 and decode all 7 ready RowGroups (7 * 256 = 1792 rows)!
            let mut ready_seven = false;
            for _ in 0..5_000 {
                let [done_splits, rows, _, _] = scan_budget.worker_progress();
                if done_splits >= 7 && rows >= 7 * 256 {
                    ready_seven = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(
                ready_seven,
                "drivers={num_drivers}: timed out waiting for Ready-First stealing to decode RGs 1..7 while RG 0 is stalled (progress={:?})",
                scan_budget.worker_progress()
            );

            // Release RowGroup 0 and verify event-driven ScanIo(Some(ticket)) wakes and completes
            // promptly.
            gate.open();
            query_handle.join().unwrap();
        });

        let [done_splits, rows, _, _] = scan_budget.worker_progress();
        assert_eq!((done_splits, rows), (8, 2048));
        assert_eq!(store.gated_hits.load(Ordering::Acquire), 1);
    }
}

#[test]
fn two_phase_late_materialization_yields_sole_worker_thread_instead_of_blocking_on_io() {
    let tmp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    // Sparse domain (`rg_span = 102,301` across `1,024` rows) keeps static expected surviving
    // rows for `WHERE k = 4200` at `1024 / 102301 ≈ 0.01 < 1.0`, entering true two-phase late
    // materialization (`MorselPrefetchHub` prefetches only `k` in Phase 1 and defers `payload`
    // to Phase 2 after row 42 matches).
    let keys: Vec<ScalarValue> = (0..1024_i64).map(|i| ScalarValue::Int64(i * 100)).collect();
    let payloads: Vec<ScalarValue> = (0..1024_u64)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i + 10_000, 96)))
        .collect();
    let expected_payload = payloads[42].clone();
    let batch = make_batch(&schema, [keys, payloads]);
    let (_data_end, padded_path) =
        write_padded_parquet(tmp.path(), "two_phase", &schema, &[batch], 1024);
    let payload_range = {
        let local: Arc<dyn ObjectStore> =
            Arc::new(LocalFileStore::with_policy(LocalPathPolicy::default()));
        let (_, meta) =
            goose_io::load_parquet_metadata_from_store(&local, padded_path.to_str().unwrap())
                .unwrap();
        let (col_start, col_len) = meta.row_group(0).column(1).byte_range();
        col_start..(col_start + col_len)
    };

    let phase2_gate = Arc::new(AsyncGate::default());
    let (phase2_tx, phase2_rx) = mpsc::channel();
    let store = Arc::new(GatedObjectStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        armed: AtomicBool::new(false),
        // Gate strictly Phase 2's `payload` column range, fetched only after `k = 4200` matches!
        should_gate: Box::new(move |start, _len| payload_range.contains(&start)),
        entered_tx: Mutex::new(Some(phase2_tx)),
        gated_hits: AtomicUsize::new(0),
        gate: Arc::clone(&phase2_gate),
    });
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
    let src = ParquetTableSource::open_with_object_store(
        "t",
        vec![padded_path],
        store_dyn,
        ObjectStoreScanOptions {
            io_concurrency: 4,
            prefetch_morsels: 4,
            // Zero coalesce gap ensures Phase 1 fetches only `k` and Phase 2 fetches `payload`.
            coalesce: CoalesceOptions {
                max_gap_bytes: 0,
                ..CoalesceOptions::default()
            },
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            ..Default::default()
        },
    )
    .unwrap();
    store.armed.store(true, Ordering::Release);

    // Isolated 1-worker pool (`for_worker(1)`): ONLY the single `goose-worker-0` OS thread can
    // execute any driver quantum. If Phase 2 called blocking `run_io` on `goose-worker-0`, the
    // peer task below could never run on `goose-worker-0` to open `phase2_gate`.
    let host = GlobalContext::isolated().build();
    host.set_extension(Arc::new(ExecGlobalContext::with_worker_threads_for_host(
        &host, 1,
    )));

    let peer_ran_on_worker = AtomicBool::new(false);
    std::thread::scope(|s| {
        let _open_on_unwind = OpenGateOnDrop(Arc::clone(&phase2_gate));
        let expected = expected_payload.clone();
        let query_handle = s.spawn(|| {
            let _h = host.enter();
            let cfg = ExecutionConfig {
                num_drivers: 1,
                batch_size: 128,
                ..ExecutionConfig::default()
            };
            let mut ctx = SessionContext::with_config(cfg)
                .with_tenant(TenantTag::new("scan_tenant", 100).unwrap());
            ctx.register_table("t", Arc::new(src));
            let (batches, _) = execute_sql_direct(&ctx, "SELECT payload FROM t WHERE k = 4200");
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].active_rows(), 1);
            assert_eq!(batches[0].compact().get_row(0), vec![expected]);
        });

        // Wait until Phase 1 (`k = 42`) has completed on `goose-worker-0` and Phase 2 (`payload`)
        // is in flight on `goose-io`.
        phase2_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Schedule a peer task onto the SAME 1-worker pool and open `phase2_gate` FROM INSIDE
        // `goose-worker-0`, proving `goose-worker-0` yielded cooperatively during Phase 2 I/O!
        let _h = host.enter();
        MorselThreadPool::for_host(&host)
            .for_tenant(&TenantTag::new("peer_tenant", 300).unwrap())
            .scope(1, &|_| {
                let thread_name = std::thread::current().name().unwrap_or("").to_owned();
                assert!(
                    thread_name.starts_with("goose-worker-"),
                    "expected peer task to run on sole pool worker, got {thread_name:?}"
                );
                peer_ran_on_worker.store(true, Ordering::Release);
                phase2_gate.open();
            });

        query_handle.join().unwrap();
    });

    assert!(peer_ran_on_worker.load(Ordering::Acquire));
    assert_eq!(store.gated_hits.load(Ordering::Acquire), 1);
}
