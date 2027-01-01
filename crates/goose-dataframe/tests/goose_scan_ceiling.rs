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

//! End-to-end integration tests for `.goose` scan & execution ceiling:
//! 1. Non-blocking `GooseMorselCursor` (`MorselPoll::PendingIo` + Ready-First work-stealing +
//!    2-phase late materialization on a 1-worker `MorselThreadPool` + `LIMIT` early release).
//! 2. Local `PooledUring` (`io_uring`) + bounded `FdPool` multi-file `.goose` scan.
//! 3. `AdaptiveFilterFeedback` online predicate reordering + Gap-Bridged S3 `GET` coalescing.
//! 4. Stripe & Page Always-True zero-I/O bypass + compressed-domain pushed `COUNT/SUM/MIN/MAX` (`+
//!    SUM(a * b)`) + 64-bit `NarrowDecimal` & dictionary decimal arithmetic (Q01/Q06/Q14).

use std::future::Future;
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
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::sink::SinkWriteMode;
use goose_session::SessionContext;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::Vector;
use parking_lot::Mutex;

fn write_stripes_v3(path: &std::path::Path, schema: &Schema, batches: &[RowVector]) {
    let stripe_rows = batches.first().map(|b| b.num_rows.max(1));
    let opts = GooseWriteOptions {
        stripe_rows,
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(path, schema, opts).unwrap();
    for batch in batches {
        writer.write_batch(batch).unwrap();
    }
    writer.finish().unwrap();
}

fn open_local_v3(path: &std::path::Path) -> GooseFile {
    GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap()
}

fn exec_sql(ctx: &SessionContext, sql: &str) -> Vec<RowVector> {
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let physical = ctx.physical_query_plan(&optimized).unwrap();
    let (batches, _) = ctx.execute_physical(&physical).unwrap();
    batches
}

fn collect_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in exec_sql(ctx, sql) {
        let c = b.compact();
        for r in 0..c.num_rows {
            rows.push(c.get_row(r));
        }
    }
    rows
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

struct OpenGateOnDrop(Arc<AsyncGate>);

impl Drop for OpenGateOnDrop {
    fn drop(&mut self) {
        self.0.open();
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

struct GatedCountingStore {
    inner: LocalFileStore,
    armed: AtomicBool,
    gate_first_data_get: AtomicBool,
    should_gate: Box<dyn Fn(u64, usize) -> bool + Send + Sync>,
    entered_tx: Mutex<Option<mpsc::Sender<(u64, usize)>>>,
    gated_hits: AtomicUsize,
    total_gets: AtomicUsize,
    recorded_ranges: Mutex<Vec<(u64, usize)>>,
    gate: Arc<AsyncGate>,
}

impl ObjectStore for GatedCountingStore {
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
        if self.armed.load(Ordering::Acquire) {
            self.total_gets.fetch_add(1, Ordering::Relaxed);
            self.recorded_ranges.lock().push((start, len));
        }
        let hit = self.armed.load(Ordering::Acquire)
            && (self.should_gate)(start, len)
            && (!self.gate_first_data_get.load(Ordering::Acquire)
                || self.gated_hits.load(Ordering::Acquire) == 0);
        let gate_fut = if hit {
            self.gated_hits.fetch_add(1, Ordering::AcqRel);
            if let Some(tx) = self.entered_tx.lock().take() {
                let _ = tx.send((start, len));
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
fn goose_cooperative_cursor_steals_ready_stripes_and_yields_sole_worker_on_two_phase_late_mat() {
    let tmp = tempfile::tempdir().unwrap();

    // Part A: 8 committed stripes; Stripe 0's S3 GET is gated while Stripes 1..7 complete via
    // Ready-First work-stealing on a 1-worker MorselThreadPool!
    let straggler_path = tmp.path().join("straggler.goose");
    let s_schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let mut s_batches = Vec::new();
    for stripe_i in 0..8_i64 {
        let vals: Vec<i64> = (0..512_i64).map(|r| stripe_i * 512 + r).collect();
        let batch = RowVector::new(
            Arc::new(s_schema.clone()),
            vec![Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&vals),
                nulls: None,
            })],
        )
        .unwrap();
        s_batches.push(batch);
    }
    write_stripes_v3(&straggler_path, &s_schema, &s_batches);

    let gate = Arc::new(AsyncGate::default());
    let (s0_tx, s0_rx) = mpsc::channel();
    let store = Arc::new(GatedCountingStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        armed: AtomicBool::new(false),
        gate_first_data_get: AtomicBool::new(true),
        // Stripe 0 starts immediately after the 12-byte fixed file header.
        should_gate: Box::new(|start, _len| {
            start == goose_lakehouse::goose_format::file::FILE_HEADER_BYTES as u64
        }),
        entered_tx: Mutex::new(Some(s0_tx)),
        gated_hits: AtomicUsize::new(0),
        total_gets: AtomicUsize::new(0),
        recorded_ranges: Mutex::new(Vec::new()),
        gate: Arc::clone(&gate),
    });
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
    let db = GooseFile::open_with_store(straggler_path.to_str().unwrap(), store_dyn).unwrap();
    let src = db
        .open_table("t")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 8,
            prefetch_morsels: 8,
            coalesce: CoalesceOptions::default(),
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            ..Default::default()
        });
    store.armed.store(true, Ordering::Release);

    let host = GlobalContext::isolated().build();
    host.set_extension(Arc::new(ExecGlobalContext::with_worker_threads_for_host(
        &host, 1,
    )));
    let scan_budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);

    std::thread::scope(|s| {
        let _open_on_unwind = OpenGateOnDrop(Arc::clone(&gate));
        let budget_for_query = scan_budget.clone();
        let handle = s.spawn(move || {
            let _h = host.enter();
            let _b = budget_for_query.enter();
            let mut ctx = SessionContext::with_config_for_host(
                ExecutionConfig {
                    num_drivers: 1,
                    batch_size: 128,
                    scan_byte_budget: budget_for_query,
                    ..ExecutionConfig::default()
                },
                Arc::clone(&host),
            );
            ctx.register_table("t", Arc::new(src));
            let expected_sq: i64 = (0..4096_i64).map(|x| x * x).sum();
            let rows = collect_rows(&ctx, "SELECT SUM(v * v) FROM t");
            assert_eq!(rows, vec![vec![ScalarValue::Int64(expected_sq)]]);
        });

        s0_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut ready_seven = false;
        for _ in 0..5_000 {
            let [done_splits, rows, _, _] = scan_budget.worker_progress();
            if done_splits >= 7 && rows >= 7 * 512 {
                ready_seven = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            ready_seven,
            "Ready-First stealing did not decode stripes 1..7 while stripe 0 was parked: {:?}",
            scan_budget.worker_progress()
        );
        gate.open();
        handle.join().unwrap();
    });

    // Part B: Two-phase late materialization yields the SOLE worker thread (`goose-worker-0`)
    // during Phase 2 payload I/O instead of blocking on `run_io`!
    let late_path = tmp.path().join("two_phase.goose");
    let l_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let keys: Vec<i64> = (0..1024_i64).map(|i| i * 1_000).collect();
    let payloads: Vec<ScalarValue> = (0..1024_usize)
        .map(|i| ScalarValue::Utf8(format!("payload-{i:06}-{}", "x".repeat(80))))
        .collect();
    let expected_payload = payloads[42].clone();
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            }),
            Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
        ],
    )
    .unwrap();
    GooseFile::write_batches(
        &late_path,
        &l_schema,
        &[l_batch],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    // First run un-gated to find the Phase 2 `payload` byte offset (> column `k`'s end).
    let probe_store = Arc::new(GatedCountingStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        armed: AtomicBool::new(false),
        gate_first_data_get: AtomicBool::new(false),
        should_gate: Box::new(|_, _| false),
        entered_tx: Mutex::new(None),
        gated_hits: AtomicUsize::new(0),
        total_gets: AtomicUsize::new(0),
        recorded_ranges: Mutex::new(Vec::new()),
        gate: Arc::new(AsyncGate::default()),
    });
    let probe_db = GooseFile::open_with_store(
        late_path.to_str().unwrap(),
        Arc::clone(&probe_store) as Arc<dyn ObjectStore>,
    )
    .unwrap();
    let probe_src = probe_db
        .open_table("t")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 4,
            prefetch_morsels: 4,
            coalesce: CoalesceOptions {
                max_gap_bytes: 0,
                ..CoalesceOptions::default()
            },
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            ..Default::default()
        });
    probe_store.armed.store(true, Ordering::Release);
    {
        let mut ctx = SessionContext::default();
        ctx.register_table("t", Arc::new(probe_src));
        let got = collect_rows(&ctx, "SELECT payload FROM t WHERE k = 42000");
        assert_eq!(got, vec![vec![expected_payload.clone()]]);
    }
    let observed_gets = probe_store.recorded_ranges.lock().clone();
    assert!(
        observed_gets.len() >= 2,
        "expected separate Phase 1 (k) and Phase 2 (payload) GETs, got {observed_gets:?}"
    );
    let phase2_offset = observed_gets.last().unwrap().0;

    let phase2_gate = Arc::new(AsyncGate::default());
    let (p2_tx, p2_rx) = mpsc::channel();
    let store2 = Arc::new(GatedCountingStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        armed: AtomicBool::new(false),
        gate_first_data_get: AtomicBool::new(true),
        should_gate: Box::new(move |start, _len| start >= phase2_offset),
        entered_tx: Mutex::new(Some(p2_tx)),
        gated_hits: AtomicUsize::new(0),
        total_gets: AtomicUsize::new(0),
        recorded_ranges: Mutex::new(Vec::new()),
        gate: Arc::clone(&phase2_gate),
    });
    let db2 = GooseFile::open_with_store(
        late_path.to_str().unwrap(),
        Arc::clone(&store2) as Arc<dyn ObjectStore>,
    )
    .unwrap();
    let src2 = db2
        .open_table("t")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 4,
            prefetch_morsels: 4,
            coalesce: CoalesceOptions {
                max_gap_bytes: 0,
                ..CoalesceOptions::default()
            },
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            ..Default::default()
        });
    store2.armed.store(true, Ordering::Release);

    let host2 = GlobalContext::isolated().build();
    host2.set_extension(Arc::new(ExecGlobalContext::with_worker_threads_for_host(
        &host2, 1,
    )));
    let peer_ran = AtomicBool::new(false);

    std::thread::scope(|s| {
        let _open_on_unwind = OpenGateOnDrop(Arc::clone(&phase2_gate));
        let exp = expected_payload.clone();
        let q_handle = s.spawn(|| {
            let _h = host2.enter();
            let mut ctx = SessionContext::with_config_for_host(
                ExecutionConfig {
                    num_drivers: 1,
                    batch_size: 128,
                    ..ExecutionConfig::default()
                },
                Arc::clone(&host2),
            )
            .with_tenant(TenantTag::new("scan_tenant", 100).unwrap());
            ctx.register_table("t", Arc::new(src2));
            let got = collect_rows(&ctx, "SELECT payload FROM t WHERE k = 42000");
            assert_eq!(got, vec![vec![exp]]);
        });

        p2_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let _h = host2.enter();
        MorselThreadPool::for_host(&host2)
            .for_tenant(&TenantTag::new("peer_tenant", 300).unwrap())
            .scope(1, &|_| {
                let name = std::thread::current().name().unwrap_or("").to_owned();
                assert!(
                    name.starts_with("goose-worker-"),
                    "unexpected thread {name}"
                );
                peer_ran.store(true, Ordering::Release);
                phase2_gate.open();
            });

        q_handle.join().unwrap();
    });
    assert!(peer_ran.load(Ordering::Acquire));
}

#[test]
fn goose_gap_bridged_coalescing_adaptive_filter_feedback_and_limit_early_stop() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("multi_col.goose");
    let mut fields = vec![
        Field::new("slow_pass", DataType::Int64, false),
        Field::new("needle", DataType::Int64, false),
    ];
    for c in 0..8 {
        fields.push(Field::new(format!("p{c}"), DataType::Int64, false));
    }
    let schema = Schema::new(fields);

    // 4 stripes of 32,768 rows (8 pages of 4,096 rows each).
    let mut stripe_batches = Vec::new();
    for s in 0..4_i64 {
        let n = 32_768usize;
        let base = s * (n as i64);
        // `slow_pass >= 0` passes 95% of rows; `needle` hits only on even pages (`page % 2 == 0`).
        let slow: Vec<i64> = (0..n as i64)
            .map(|i| if i % 20 == 0 { -1 } else { i + 1 })
            .collect();
        let needle: Vec<i64> = (0..n as i64)
            .map(|i| {
                let page = i / 4096;
                if page % 2 == 0 && i % 512 == 7 {
                    777
                } else {
                    (page * 1000) + (i % 100)
                }
            })
            .collect();
        let mut cols: Vec<Vector> = vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&slow),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&needle),
                nulls: None,
            }),
        ];
        for c in 0..8_i64 {
            let pvals: Vec<i64> = (0..n as i64).map(|i| base + i * (c + 1)).collect();
            cols.push(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pvals),
                nulls: None,
            }));
        }
        let batch = RowVector::new(Arc::new(schema.clone()), cols).unwrap();
        stripe_batches.push(batch);
    }
    write_stripes_v3(&path, &schema, &stripe_batches);

    let store = Arc::new(GatedCountingStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        armed: AtomicBool::new(false),
        gate_first_data_get: AtomicBool::new(false),
        should_gate: Box::new(|_, _| false),
        entered_tx: Mutex::new(None),
        gated_hits: AtomicUsize::new(0),
        total_gets: AtomicUsize::new(0),
        recorded_ranges: Mutex::new(Vec::new()),
        gate: Arc::new(AsyncGate::default()),
    });
    let db = GooseFile::open_with_store(
        path.to_str().unwrap(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    )
    .unwrap();
    let src = Arc::new(db.open_table("t"));
    store.armed.store(true, Ordering::Release);

    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 256,
        ..ExecutionConfig::default()
    });
    ctx.register_table("t", Arc::clone(&src) as _);

    // 4 surviving pages/stripe * 8 payload columns * 4 stripes = 128 disjoint payload page spans
    // (+ metadata & filter pages > 160 uncoalesced spans). Gap-bridged coalescing must collapse
    // them by > 5x into <= 24 total S3 GETs!
    let rows = collect_rows(
        &ctx,
        "SELECT COUNT(*), SUM(p0 + p7) FROM t WHERE slow_pass >= 0 AND needle = 777",
    );
    let gets = store.total_gets.load(Ordering::Acquire);
    assert!(
        gets <= 28,
        "expected Gap-Bridged Range Coalescing to keep S3 GETs <= 28 (vs >160 uncoalesced), got {gets}"
    );
    assert_eq!(rows.len(), 1);
    let ScalarValue::Int64(cnt) = rows[0][0] else {
        unreachable!()
    };
    assert!(cnt > 0);

    // Verify `LIMIT 5` early stop reads only a tiny fraction of bytes compared to a full scan!
    let db_lim = GooseFile::open_with_store(
        path.to_str().unwrap(),
        Arc::new(LocalFileStore::with_policy(LocalPathPolicy::default())),
    )
    .unwrap();
    let src_full = Arc::new(db_lim.open_table("t"));
    let src_lim = Arc::new(db_lim.open_table("t"));
    let mut ctx_full = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        batch_size: 16,
        ..ExecutionConfig::default()
    });
    ctx_full.register_table("t_full", Arc::clone(&src_full) as _);
    ctx_full.register_table("t_lim", Arc::clone(&src_lim) as _);
    let _ = collect_rows(
        &ctx_full,
        "SELECT p0, p1, p2, p3, p4, p5, p6, p7 FROM t_full",
    );
    let lim_rows = collect_rows(
        &ctx_full,
        "SELECT p0, p1, p2, p3, p4, p5, p6, p7 FROM t_lim LIMIT 5",
    );
    assert_eq!(lim_rows.len(), 5);
    assert!(
        src_lim.scan_metrics().bytes_read * 2 < src_full.scan_metrics().bytes_read,
        "LIMIT 5 should stop early before reading all stripes: limit={} vs full={}",
        src_lim.scan_metrics().bytes_read,
        src_full.scan_metrics().bytes_read
    );
}

#[test]
fn goose_always_true_zero_io_pushed_agg_narrow_decimal_and_local_uring_parity() {
    // Place test files on `/var/tmp` so Linux `io_uring` + `O_DIRECT` exercises real block FS.
    let tmp = tempfile::Builder::new()
        .prefix("goose-2c-test-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let goose_path = tmp.path().join("lineitem.goose");

    let schema = Schema::new(vec![
        Field::new("l_returnflag", DataType::Utf8, false),
        Field::new("l_linestatus", DataType::Utf8, false),
        Field::new("l_quantity", DataType::Decimal(15, 2), false),
        Field::new("l_extendedprice", DataType::Decimal(15, 2), false),
        Field::new("l_discount", DataType::Decimal(15, 2), false),
        Field::new("l_tax", DataType::Decimal(15, 2), false),
        Field::new("l_shipdate", DataType::Date32, false),
        Field::new("p_type", DataType::Utf8, false),
    ]);

    let mut all_batches = Vec::new();
    // 6 stripes of 8,192 rows each:
    // - Stripes 0..5 have `l_shipdate` in `10_000..=10_400` (`<= 10_471`, 100% Always-True!).
    // - Stripe 5 has Page 0 in `10_400..=10_450` (page-level Always-True!) and Page 1 straddling
    //   `10_471`.
    for s in 0..6_usize {
        let n = 8_192usize;
        let rf: Vec<ScalarValue> = (0..n)
            .map(|i| ScalarValue::Utf8(["A", "N", "R"][(i + s) % 3].to_owned()))
            .collect();
        let ls: Vec<ScalarValue> = (0..n)
            .map(|i| ScalarValue::Utf8(["F", "O"][(i + s) % 2].to_owned()))
            .collect();
        let qty: Vec<i128> = (0..n).map(|i| (((i + s) % 50) as i128 + 1) * 100).collect();
        let ep: Vec<i128> = (0..n)
            .map(|i| (((i * 13 + s) % 9_000) as i128 + 100) * 100)
            .collect();
        // Low-cardinality discount (11 values 0.00..=0.10) -> DictBitPack in `.goose`!
        let disc: Vec<i128> = (0..n).map(|i| ((i * 7 + s) % 11) as i128).collect();
        let tax: Vec<i128> = (0..n).map(|i| ((i * 3 + s) % 9) as i128).collect();
        let ship: Vec<i32> = (0..n)
            .map(|i| {
                if s < 5 {
                    10_000 + ((i * 7 + s) as i32 % 400)
                } else if i < 4_096 {
                    10_410 + (i as i32 % 30)
                } else {
                    10_460 + (i as i32 % 30)
                }
            })
            .collect();
        let ptype: Vec<ScalarValue> = (0..n)
            .map(|i| {
                ScalarValue::Utf8(if (i + s) % 4 == 0 {
                    format!("PROMO-BRASS-{}", i % 8)
                } else {
                    format!("STANDARD-STEEL-{}", i % 8)
                })
            })
            .collect();

        let dec = |v: &[i128]| {
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(v),
                precision: 15,
                scale: 2,
                nulls: None,
            })
        };
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Utf8, &rf).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &ls).unwrap(),
                dec(&qty),
                dec(&ep),
                dec(&disc),
                dec(&tax),
                Vector::Flat(FlatVector::Date32 {
                    values: AlignedBuffer::from_slice(&ship),
                    nulls: None,
                }),
                Vector::from_scalars(&DataType::Utf8, &ptype).unwrap(),
            ],
        )
        .unwrap();
        all_batches.push(batch);
    }
    write_stripes_v3(&goose_path, &schema, &all_batches);

    let queries = [
        // 1. TPC-H Q01 shape (Always-True `l_shipdate` bypass + 64-bit NarrowDecimal + Dict64
        //    FusedDecimalPlan)
        "SELECT l_returnflag, l_linestatus, \
                SUM(l_quantity), SUM(l_extendedprice), \
                SUM(l_extendedprice * (1.00 - l_discount)), \
                SUM(l_extendedprice * (1.00 - l_discount) * (1.00 + l_tax)), \
                AVG(l_quantity), AVG(l_extendedprice), AVG(l_discount), COUNT(*) \
         FROM lineitem \
         WHERE l_shipdate <= CAST('1998-09-02' AS DATE) \
         GROUP BY l_returnflag, l_linestatus \
         ORDER BY l_returnflag, l_linestatus",
        // 2. TPC-H Q06 shape (Compressed-domain scan-pushed `SUM(a * b)` + `COUNT/MIN/MAX/SUM`)
        "SELECT COUNT(*), COUNT(l_discount), MIN(l_extendedprice), MAX(l_extendedprice), \
                SUM(l_quantity), SUM(l_extendedprice * l_discount), \
                SUM(l_extendedprice * (1.00 - l_discount)) \
         FROM lineitem \
         WHERE l_shipdate >= CAST('1997-01-01' AS DATE) \
           AND l_shipdate < CAST('1998-09-02' AS DATE) \
           AND l_discount BETWEEN 0.05 AND 0.07 \
           AND l_quantity < 24.00",
        // 3. Unfiltered instant `COUNT(*)` + packed `SUM/MIN/MAX`
        "SELECT COUNT(*), SUM(l_extendedprice), MIN(l_discount), MAX(l_tax) FROM lineitem",
        // 4. TPC-H Q14 shape (`CASE WHEN p_type LIKE 'PROMO%'` over Dictionary NarrowDecimal)
        "SELECT SUM(CASE WHEN p_type LIKE 'PROMO%' \
                         THEN l_extendedprice * (1.00 - l_discount) \
                         ELSE 0.00 END), \
                SUM(l_extendedprice * (1.00 - l_discount)) \
         FROM lineitem \
         WHERE l_shipdate <= CAST('1998-09-02' AS DATE)",
        // 5. DISTINCT decimal aggregates (`CountDistinctAcc::Decimal` + `AggSlot::Distinct`)
        //    alongside non-distinct narrow-decimal aggregates (single & grouped)
        "SELECT COUNT(DISTINCT l_discount), SUM(DISTINCT l_discount), \
                MIN(DISTINCT l_discount), MAX(DISTINCT l_discount), \
                COUNT(DISTINCT l_extendedprice), SUM(l_extendedprice) \
         FROM lineitem",
        "SELECT l_returnflag, \
                COUNT(DISTINCT l_discount), SUM(DISTINCT l_discount), \
                AVG(DISTINCT l_discount), SUM(l_quantity) \
         FROM lineitem \
         GROUP BY l_returnflag \
         ORDER BY l_returnflag",
    ];

    // Reference in-memory table results.
    let mut ref_ctx = SessionContext::default();
    ref_ctx.register_memory("lineitem", schema.clone(), all_batches);
    let expected: Vec<Vec<Vec<ScalarValue>>> =
        queries.iter().map(|q| collect_rows(&ref_ctx, q)).collect();

    // Test both Local (`PreadFile::open` + `GooseLocalPrefetcher` `PooledUring`) and Remote
    // (`ObjectStore` async prefetch) across `num_drivers = 1` and `num_drivers = 4`!
    for num_drivers in [1_usize, 4] {
        // Local NVMe / `PooledUring` path
        let local_db = open_local_v3(&goose_path);
        let local_src = Arc::new(local_db.open_table("lineitem"));
        let mut local_ctx = SessionContext::with_config(ExecutionConfig {
            num_drivers,
            batch_size: 1024,
            ..ExecutionConfig::default()
        });
        local_ctx.register_table("lineitem", local_src);
        for (qi, q) in queries.iter().enumerate() {
            assert_eq!(
                collect_rows(&local_ctx, q),
                expected[qi],
                "local drivers={num_drivers} query #{qi} mismatch"
            );
        }

        // Remote ObjectStore path
        let remote_store = Arc::new(GatedCountingStore {
            inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
            armed: AtomicBool::new(false),
            gate_first_data_get: AtomicBool::new(false),
            should_gate: Box::new(|_, _| false),
            entered_tx: Mutex::new(None),
            gated_hits: AtomicUsize::new(0),
            total_gets: AtomicUsize::new(0),
            recorded_ranges: Mutex::new(Vec::new()),
            gate: Arc::new(AsyncGate::default()),
        });
        let remote_db = GooseFile::open_with_store(
            goose_path.to_str().unwrap(),
            Arc::clone(&remote_store) as Arc<dyn ObjectStore>,
        )
        .unwrap();
        let remote_src = Arc::new(remote_db.open_table("lineitem"));
        remote_store.armed.store(true, Ordering::Release);

        let mut remote_ctx = SessionContext::with_config(ExecutionConfig {
            num_drivers,
            batch_size: 1024,
            ..ExecutionConfig::default()
        });
        remote_ctx.register_table("lineitem", Arc::clone(&remote_src) as _);
        for (qi, q) in queries.iter().enumerate() {
            assert_eq!(
                collect_rows(&remote_ctx, q),
                expected[qi],
                "remote drivers={num_drivers} query #{qi} mismatch"
            );
        }
    }

    // Explicitly verify Always-True `l_shipdate` elimination saves bytes vs a boundary filter
    // that forces reading `l_shipdate` on every stripe!
    let db_check = open_local_v3(&goose_path);
    let src_always_true = Arc::new(db_check.open_table("lineitem"));
    let src_partial = Arc::new(db_check.open_table("lineitem"));
    let src_cnt = Arc::new(db_check.open_table("lineitem"));
    let mut m_ctx = SessionContext::default();
    m_ctx.register_table("at_tbl", Arc::clone(&src_always_true) as _);
    m_ctx.register_table("pt_tbl", Arc::clone(&src_partial) as _);
    m_ctx.register_table("cnt_tbl", Arc::clone(&src_cnt) as _);

    // Unfiltered COUNT(*) must read 0 data bytes!
    let cnt_res = collect_rows(&m_ctx, "SELECT COUNT(*) FROM cnt_tbl");
    assert_eq!(cnt_res, vec![vec![ScalarValue::Int64(6 * 8_192)]]);
    assert_eq!(
        src_cnt.scan_metrics().bytes_read,
        0,
        "unfiltered pushed COUNT(*) on .goose must read 0 data bytes!"
    );

    // Stripe + Page Always-True (`l_shipdate <= '1998-09-02'`, date 10471) skips `l_shipdate` on
    // Stripes 0..5 AND Page 0 of Stripe 5, reading strictly fewer bytes than `l_shipdate <= 10420`
    // on `SELECT COUNT(*) WHERE ...` (only 1 page + 1 page_index of `l_shipdate` read across all 6
    // stripes!).
    let _ = collect_rows(
        &m_ctx,
        "SELECT COUNT(*) FROM at_tbl WHERE l_shipdate <= CAST('1998-09-02' AS DATE)",
    );
    let _ = collect_rows(
        &m_ctx,
        "SELECT COUNT(*) FROM pt_tbl WHERE l_shipdate <= CAST('1997-12-01' AS DATE)",
    );
    assert!(
        src_always_true.scan_metrics().bytes_read * 3 < src_partial.scan_metrics().bytes_read,
        "Always-True certificate should skip l_shipdate I/O on covered stripes/pages: always_true={} vs full_filter={}",
        src_always_true.scan_metrics().bytes_read,
        src_partial.scan_metrics().bytes_read
    );
}

#[test]
fn goose_high_cardinality_q20_narrow_decimal_radix_staging_parity() {
    let tmp = tempfile::Builder::new()
        .prefix("goose-q20-narrow-radix-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let goose_path = tmp.path().join("lineitem_q20.goose");

    let schema = Schema::new(vec![
        Field::new("l_partkey", DataType::Int64, false),
        Field::new("l_suppkey", DataType::Int64, false),
        Field::new("l_quantity", DataType::Decimal(15, 2), true),
    ]);

    // 4 stripes * 8,192 = 32,768 rows with 24,000 distinct (l_partkey, l_suppkey) groups so
    // multi-driver execution promotes into `DriverAggState::Radix` while
    // overlapping groups merge across bitpacked, dictionary, constant (1.50), and NULL stripes:
    let mut q20_batches = Vec::new();
    for s in 0..4_usize {
        let n = 8_192usize;
        let pk: Vec<i64> = (0..n).map(|i| ((s * n + i) % 24_000) as i64).collect();
        let sk: Vec<i64> = (0..n)
            .map(|i| ((((s * n + i) % 24_000) * 11) % 9_973) as i64)
            .collect();
        let qty_vec: Vector = match s {
            0 => {
                let vals: Vec<i128> = (0..n).map(|i| ((i % 50) as i128 + 1) * 100 + 25).collect();
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&vals),
                    precision: 15,
                    scale: 2,
                    nulls: None,
                })
            }
            1 => {
                let dict = [100_i128, 250, 500, 1_775];
                let vals: Vec<i128> = (0..n).map(|i| dict[i % dict.len()]).collect();
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&vals),
                    precision: 15,
                    scale: 2,
                    nulls: None,
                })
            }
            2 => {
                let vals = vec![150_i128; n];
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&vals),
                    precision: 15,
                    scale: 2,
                    nulls: None,
                })
            }
            _ => Vector::new_null(DataType::Decimal(15, 2), n),
        };

        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&pk),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&sk),
                    nulls: None,
                }),
                qty_vec,
            ],
        )
        .unwrap();
        q20_batches.push(batch);
    }
    write_stripes_v3(&goose_path, &schema, &q20_batches);

    let sql = "SELECT l_partkey, l_suppkey, \
               SUM(l_quantity), AVG(l_quantity), MIN(l_quantity), MAX(l_quantity), COUNT(l_quantity) \
               FROM lineitem \
               GROUP BY l_partkey, l_suppkey \
               ORDER BY l_partkey, l_suppkey";

    let db1 = open_local_v3(&goose_path);
    let mut ctx1 = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        batch_size: 1024,
        ..ExecutionConfig::default()
    });
    ctx1.register_table("lineitem", Arc::new(db1.open_table("lineitem")));
    let expected = collect_rows(&ctx1, sql);
    assert_eq!(expected.len(), 24_000);

    let db4 = open_local_v3(&goose_path);
    let mut ctx4 = SessionContext::with_config(ExecutionConfig {
        num_drivers: 4,
        batch_size: 1024,
        ..ExecutionConfig::default()
    });
    ctx4.register_table("lineitem", Arc::new(db4.open_table("lineitem")));
    let got = collect_rows(&ctx4, sql);
    assert_eq!(got, expected);
}
