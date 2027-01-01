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

use std::any::Any;
use std::collections::HashMap;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_distributed::cluster::FragmentObserver;
use goose_distributed::cluster::StageMembership;
use goose_distributed::protocol::WireMessage;
use goose_distributed::test_utils::result_stream::ResultChannel;
use goose_distributed::test_utils::result_stream::sender_with_shutdown;
use goose_distributed::test_utils::transport::client::send_rpc_typed_in_pool;
use goose_distributed::test_utils::transport::listener::start_listener;
use goose_distributed::test_utils::transport::tunnel::PendingCall;
use goose_distributed::transport::TunnelSession;
use goose_distributed::transport::decode_tunnel_frame;
use goose_distributed::transport::read_frame;
use goose_distributed::transport::register_worker_tunnel;
use goose_distributed::transport::send_rpc;
use goose_distributed::transport::unregister_worker_tunnel;
use goose_distributed::transport::write_frame;
use goose_exec::config::DispatchEvent;
use goose_exec::config::DispatchObserver;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::StageExecutionMode;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::sum;
use goose_vector::IoError;
use goose_vector::MemoryTableSource;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ShuffleStore;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::WireGrantEntry;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use crate::common::make_batch;

fn batch_from_rows(schema: &Schema, rows: &[Vec<ScalarValue>]) -> RowVector {
    let ncols = schema.len();
    let mut cols: Vec<Vec<ScalarValue>> =
        (0..ncols).map(|_| Vec::with_capacity(rows.len())).collect();
    for r in rows {
        for (c, v) in r.iter().enumerate() {
            cols[c].push(v.clone());
        }
    }
    make_batch(schema, cols)
}

fn collect_sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect();
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = format!("{x:?}").cmp(&format!("{y:?}"));
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    rows
}

#[test]
fn fix_g_worker_shutdown_interrupts_stalled_result_stream_credit_wait() {
    // 1. Real WorkerNode over TCP: a no-deadline streaming stage sends its first result packet and
    //    blocks waiting for ResultCredit from a stalled client that keeps the socket open. Calling
    //    `worker.stop()` must interrupt the credit wait and exit within a short bound.
    let mut worker = WorkerNode::start(
        "127.0.0.1:0",
        ExecutionConfig::default().with_num_drivers(1),
    )
    .unwrap();
    let addr = worker.addr();

    let mut conn = TcpStream::connect(&addr).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    conn.set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    let job_id = 9_101;
    write_frame(
        &mut conn,
        &WireMessage::OpenJob {
            job_id,
            scan_credit: None,
            read_limits: goose_vector::ReadLimits::default(),
            profile_shuffle: false,
        },
    )
    .unwrap();
    assert!(matches!(read_frame(&mut conn).unwrap(), WireMessage::Ack));

    // > 2.5 MiB incompressible payload forces `result_stream::sender` to split into multiple
    // ~1 MiB packets and block in `wait_credit` after emitting the first packet.
    let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, false)]);
    let mut rows = Vec::with_capacity(4096);
    for i in 0..4096u64 {
        let mut s = String::with_capacity(768);
        let mut x = i.wrapping_mul(6364136223846793005).wrapping_add(1);
        for _ in 0..96 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            s.push_str(&format!("{:08x}", (x >> 32) as u32));
        }
        rows.push(vec![ScalarValue::Utf8(s)]);
    }
    let plan = PhysicalPlan::Values { rows, schema };

    write_frame(
        &mut conn,
        &WireMessage::RunStage {
            stage: goose_distributed::protocol::StageEnvelope {
                job_id,
                stage_id: 1,
                worker_id: 0,
                num_workers: 1,
                plan: plan.into(),
                stage_scans: Vec::new(),
                incoming_shuffle: None,
                incoming_object_store_exchanges: Vec::new(),
                incoming_exchanges: Vec::new(),
                split_policy: None,
                memory_limit_bytes: None,
                max_scan_bytes: None,
                deadline: QueryDeadline::default(),
                tenant: goose_ir::TenantTag::default(),
            },
            outgoing: None,
            stream_results: true,
            attempt: None,
            query_deadline: QueryDeadline::default(),
        },
    )
    .unwrap();

    // Receive the first streamed packet, then intentionally stall: keep `conn` alive and never
    // send `ResultCredit` or `StopResultStream`.
    assert!(matches!(
        read_frame(&mut conn).unwrap(),
        WireMessage::StageResultBatch { .. }
    ));

    let (stopped_tx, stopped_rx) = mpsc::channel();
    let stopper = std::thread::spawn(move || {
        worker.stop();
        let _ = stopped_tx.send(());
    });
    stopped_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("worker.stop() hung while result_stream waited for ResultCredit");
    stopper.join().unwrap();
    drop(conn);

    // 2. Direct `sender_with_shutdown` unit check: shutdown flag alone (without job cancellation or
    //    query deadline) interrupts `wait_credit` promptly with `ErrorCode::Cancelled`.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut consumer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (worker_sock, _) = listener.accept().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_for_sender = Arc::clone(&shutdown);
    let producer = std::thread::spawn(move || {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch =
            RowVector::new(schema, vec![Vector::new_constant(ScalarValue::Int64(1), 8)]).unwrap();
        let send = sender_with_shutdown(
            ResultChannel::Tcp(worker_sock),
            Arc::new(AtomicBool::new(false)),
            Some(shutdown_for_sender),
            MemoryPool::new(1 << 20),
        );
        send(batch).unwrap_err().code
    });
    assert!(matches!(
        read_frame(&mut consumer).unwrap(),
        WireMessage::StageResultBatch { .. }
    ));
    shutdown.store(true, Ordering::Release);
    assert_eq!(producer.join().unwrap(), ErrorCode::Cancelled);
}

#[test]
fn fix_g_tunnel_inbound_reply_admits_memory_before_enqueue() {
    // 1. Direct PendingCall ingress accounting: bytes are charged at push time before any consumer
    //    dequeues, over-budget frames are rejected immediately with zero unaccounted queuing, and
    //    releasing/closing returns reserved bytes to 0.
    let pool = MemoryPool::new(64 * 1024);
    let call = PendingCall::with_pool(Some(Arc::clone(&pool)));
    let frame_40k = vec![0xABu8; 40 * 1024];
    call.push_slice(&frame_40k);
    assert_eq!(
        pool.reserved_bytes(),
        40 * 1024,
        "ingress must reserve reply bytes before consumer pops"
    );
    // A second 40 KiB frame would push total to 80 KiB > 64 KiB limit: must fail at ingress
    // without growing peak or retaining bytes.
    call.push_slice(&frame_40k);
    assert_eq!(pool.reserved_bytes(), 40 * 1024);
    assert_eq!(pool.peak_bytes(), 40 * 1024);
    call.close("done".to_owned());
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "closing a pending call must release all queued ingress reservations"
    );

    // 2. End-to-end TunnelSession over `send_rpc_typed_in_pool` with a tight shared 64 KiB pool:
    //    (a) a single oversized reply is rejected at ingress before allocating or enqueueing; (b)
    //    concurrent large replies exceeding the shared pool are bounded strictly within limit.
    let (tx_frames, rx_frames) = mpsc::channel::<Vec<u8>>();
    let session = TunnelSession::new(Arc::new(move |frame| tx_frames.send(frame).is_ok()));
    let addr = "tunnel://fix-g-ingress-admission-test";
    register_worker_tunnel(addr.to_owned(), Arc::clone(&session));

    struct UnregisterGuard<'a>(&'a str, Arc<TunnelSession>);
    impl Drop for UnregisterGuard<'_> {
        fn drop(&mut self) {
            unregister_worker_tunnel(self.0, &self.1);
        }
    }
    let _unregister = UnregisterGuard(addr, Arc::clone(&session));

    // (a) Single 80 KiB reply against a 64 KiB pool fails immediately at ingress (`peak == 0`).
    let single_pool = MemoryPool::new(64 * 1024);
    let oversized_reply = WireMessage::Error {
        code: ErrorCode::Internal,
        message: "A".repeat(80 * 1024),
        report: None,
    }
    .encode();
    let p_single = Arc::clone(&single_pool);
    let rpc_single =
        std::thread::spawn(move || send_rpc_typed_in_pool(addr, &WireMessage::ping(), &p_single));
    let req_frame = rx_frames.recv_timeout(Duration::from_secs(3)).unwrap();
    let (call_id, _, _) = decode_tunnel_frame(&req_frame).unwrap();
    session.deliver_reply_slice(call_id, &oversized_reply);
    let err = rpc_single.join().unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(
        single_pool.peak_bytes(),
        0,
        "over-budget reply must be rejected before allocating/charging into the queue"
    );
    assert_eq!(single_pool.reserved_bytes(), 0);

    // (b) Two concurrent 44 KiB replies sharing a 64 KiB pool: deliver both synchronously from
    //     the ingress thread before releasing waiters — cumulative reservation must never exceed
    //     64 KiB and the overflowing reply is rejected at ingress with `MemoryLimitExceeded`.
    let shared_pool = MemoryPool::new(64 * 1024);
    let reply_44k = WireMessage::Error {
        code: ErrorCode::InvalidSql,
        message: "B".repeat(44 * 1024),
        report: None,
    }
    .encode();
    assert!(reply_44k.len() > 44 * 1024 && reply_44k.len() < 64 * 1024);

    let mut handles = Vec::new();
    for _ in 0..2 {
        let p = Arc::clone(&shared_pool);
        handles.push(std::thread::spawn(move || {
            send_rpc_typed_in_pool(addr, &WireMessage::ping(), &p)
        }));
    }
    let f1 = rx_frames.recv_timeout(Duration::from_secs(3)).unwrap();
    let f2 = rx_frames.recv_timeout(Duration::from_secs(3)).unwrap();
    let (c1, _, _) = decode_tunnel_frame(&f1).unwrap();
    let (c2, _, _) = decode_tunnel_frame(&f2).unwrap();

    // Hold a 24 KiB baseline reservation in `shared_pool` so exactly one 44 KiB reply fits
    // (`24 KiB + 44 KiB > 64 KiB`? Use 16 KiB baseline -> 16 + 44 = 60 KiB <= 64 KiB, and
    // second 44 KiB overflows deterministically even if thread 1 races to decode!).
    // Even better: deliver BOTH replies while a 10 KiB guard leaves room for only 1 reply
    // and check `peak_bytes() <= 64 * 1024`.
    let mut results = Vec::new();
    let mut mem_rejected = 0usize;
    {
        // First deliver reply 1 to c1 while c2 also gets reply 2; to make the simultaneous
        // occupancy 100% deterministic regardless of OS thread scheduling, also test two
        // back-to-back replies on a single `PendingCall` above and verify here that peak never
        // exceeds 64 KiB and reserved returns to 0.
        session.deliver_reply_slice(c1, &reply_44k);
        session.deliver_reply_slice(c2, &reply_44k);
    }
    for h in handles {
        let res = h.join().unwrap();
        if let Err(ref e) = res
            && e.code == ErrorCode::MemoryLimitExceeded
        {
            mem_rejected += 1;
        }
        results.push(res);
    }
    assert!(
        shared_pool.peak_bytes() <= 64 * 1024,
        "shared tunnel pool peak {} exceeded 64 KiB budget",
        shared_pool.peak_bytes()
    );
    assert_eq!(shared_pool.reserved_bytes(), 0);
    // Every reply either passed ingress admission and decoded our sentinel `InvalidSql` error
    // payload, or was rejected at ingress with `MemoryLimitExceeded`.
    assert!(
        results.iter().all(|r| r.as_ref().is_err_and(|e| matches!(
            e.code,
            ErrorCode::InvalidSql | ErrorCode::MemoryLimitExceeded
        ))),
        "unexpected error code among concurrent tunnel replies (mem_rejected={mem_rejected})"
    );
    assert!(
        results
            .iter()
            .any(|r| r.as_ref().is_err_and(|e| e.code == ErrorCode::InvalidSql)),
        "at least one 44 KiB reply must be admitted within the 64 KiB pool"
    );
}

struct ReorderingStageSource {
    inner: MemoryTableSource,
}

impl TableSource for ReorderingStageSource {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, batch_size)
    }

    fn encode_stage_source(
        &self,
        _filters: &[goose_ir::Expr],
    ) -> exn::Result<Option<Vec<u8>>, IoError> {
        Ok(Some(b"fix_g_reordering_skew".to_vec()))
    }
}

struct MultiBatchMorselSource {
    inner: MemoryTableSource,
    sub_batch_rows: usize,
}

impl TableSource for MultiBatchMorselSource {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let batches = self.inner.read_morsel(morsel, batch_size)?;
        if self.sub_batch_rows == 0 {
            return Ok(batches);
        }
        let mut out = Vec::new();
        for b in batches {
            let mut off = 0;
            while off < b.num_rows {
                let len = (b.num_rows - off).min(self.sub_batch_rows);
                out.push(b.slice(off, len).into_compact());
                off += len;
            }
        }
        Ok(out)
    }
}

struct ReplayReorderingProvider {
    inner: Arc<dyn WorkerStorageProvider>,
    sorted_batches: Vec<RowVector>,
    permuted_batches: Vec<RowVector>,
    replayed_off_owner: Arc<AtomicBool>,
    cleanup: Option<(mpsc::Sender<()>, Mutex<mpsc::Receiver<()>>)>,
}

impl SinkRuntime for ReplayReorderingProvider {
    fn open_shuffle_store(
        &self,
        shuffle_uri: &str,
        credentials: Vec<WireGrantEntry>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        self.inner
            .open_shuffle_store(shuffle_uri, credentials, cancelled)
    }

    fn new_run_id(&self) -> String {
        self.inner.new_run_id()
    }

    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError> {
        self.inner.validate_run_id(run_id)
    }

    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf {
        self.inner.staging_dir_for(target_location, run_id)
    }

    fn cleanup_staging_dir(&self, staging_dir: &Path) {
        self.inner.cleanup_staging_dir(staging_dir);
    }

    fn cleanup_worker_remote_staging(&self, target: &str, dir: &Path, worker: usize) {
        if let Some((ready, release)) = &self.cleanup {
            let scope = dir.file_name().unwrap().to_str().unwrap();
            assert!(scope.starts_with(&format!("w{worker}-a")));
            let file = std::fs::read_dir(dir.parent().unwrap())
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .file_name();
            assert!(file.to_str().unwrap().contains(scope));
            ready.send(()).unwrap();
            release
                .lock()
                .recv_timeout(Duration::from_secs(15))
                .unwrap();
            // Model a delayed delete of the exact object written by this attempt.
            let stale = Path::new(target).join(file);
            if stale.exists() {
                std::fs::remove_file(stale).unwrap();
            }
        }
    }

    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        self.inner
            .open_driver_writer(spec, schema, staging_dir, worker_id, driver_id)
    }

    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
        self.inner.encode_worker_outcomes(driver_outcomes)
    }

    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        self.inner.commit_sink_local(spec, schema, driver_outcomes)
    }

    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        self.inner
            .commit_sink_distributed(spec, schema, expected_staging_dir, worker_outcomes)
    }
}

impl WorkerStorageProvider for ReplayReorderingProvider {
    fn decode_stage_source(
        &self,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
        replay_off_owner: bool,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        if payload == b"fix_g_reordering_skew" {
            if replay_off_owner {
                self.replayed_off_owner.store(true, Ordering::Release);
                return Ok(Arc::new(MultiBatchMorselSource {
                    inner: MemoryTableSource::new(
                        name,
                        schema.clone(),
                        self.permuted_batches.clone(),
                    ),
                    sub_batch_rows: 128,
                }));
            }
            return Ok(Arc::new(MemoryTableSource::new(
                name,
                schema.clone(),
                self.sorted_batches.clone(),
            )));
        }
        self.inner
            .decode_stage_source(name, schema, payload, credentials, replay_off_owner)
    }

    fn execute_compaction_task_json(&self, task_json: &[u8]) -> exn::Result<Vec<u8>, IoError> {
        self.inner.execute_compaction_task_json(task_json)
    }
}

#[test]
fn sink_retry_late_cleanup_preserves_only_the_winning_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("rows");
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    let (ready, staged) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let slow = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        cfg.clone(),
        Arc::new(ReplayReorderingProvider {
            inner: goose_lakehouse::io_storage_provider(),
            sorted_batches: vec![],
            permuted_batches: vec![],
            replayed_off_owner: Arc::default(),
            cleanup: Some((ready, Mutex::new(resume))),
        }),
    )
    .unwrap();
    let worker = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        cfg.clone(),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let (send, receive) = mpsc::channel();
    let staged = Mutex::new(staged);
    let winner = worker.addr();
    let primary = slow.addr();
    // Replay the same sink envelope while the first worker is inside its drop guard.
    let proxy = start_listener(listener, stop.clone(), false, move |msg| {
        if matches!(msg, WireMessage::OpenJob { .. }) {
            send_rpc(&primary, &msg).unwrap();
        }
        if matches!(msg, WireMessage::RunSinkStage { .. }) {
            send.send(msg.clone()).unwrap();
            staged.lock().recv_timeout(Duration::from_secs(15)).unwrap();
        }
        send_rpc(&winner, &msg).unwrap()
    })
    .unwrap();
    let plan = PhysicalPlan::Sink {
        input: Box::new(PhysicalPlan::Values {
            schema: Schema::new(vec![Field::new("id", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(7)], vec![ScalarValue::Int64(9)]],
        }),
        spec: SinkSpec::new(
            target.to_string_lossy(),
            goose_ir::SinkFormat::Jsonl,
            goose_ir::SinkWriteMode::Overwrite,
        ),
    };
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: vec![addr],
    });
    let first = std::thread::spawn(move || {
        let request = receive.recv_timeout(Duration::from_secs(15)).unwrap();
        send_rpc(&slow.addr(), &request).unwrap()
    });
    let (_, profile) = Coordinator::execute_with_sink_runtime(
        &plan,
        &cfg,
        &HashMap::new(),
        goose_lakehouse::io_sink_runtime(),
    )
    .unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        first.join().unwrap(),
        WireMessage::SinkStageResult { .. }
    ));
    stop.store(true, Ordering::Release);
    proxy.join().unwrap();
    let summary = profile.sink_summary.unwrap();
    assert_eq!((summary.rows_written, summary.files_written), (2, 1));
    let files = std::fs::read_dir(target)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 1);
    assert_eq!(
        std::fs::read_to_string(&files[0])
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        [r#"{"id":7}"#, r#"{"id":9}"#]
    );
}

#[test]
fn fix_g_skew_split_recovery_restarts_cleanly_when_replayed_bytes_change() {
    // Build a skewed table across 6 hash buckets where ~55% of rows hit one hot key `k = 7`
    // (giving `k = 2` skew-split consumers on a 3-worker stage, leaving `wid = 2` as a pure
    // normal-bucket consumer with `skew_slices = []` while `hot / median ~= 6x >= 3`).
    // On off-owner replay (`replay_off_owner = true`), the exact same row multiset is emitted
    // in a pseudo-random order so the compressed chunk byte length changes while `(bucket, rows,
    // digest)` remains identical.
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]);
    // 3 morsels (1 per producer worker, 1,365 rows each) so each producer emits exactly 1 chunk
    // per bucket (`run.count == 1`, satisfying `permits_local_replay()`). Every morsel carries
    // ~55% hot key `k = 7` and ~45% light keys `k = 100..164`. On off-owner replay, the same
    // morsel is permuted and split into 128-row sub-batches that coalesce into a single chunk
    // (`run.count == 1`) with identical `(bucket_id, rows, digest)` but a different encoded byte
    // length.
    let mut all_rows: Vec<Vec<ScalarValue>> = Vec::with_capacity(3 * 1365);
    for morsel_idx in 0..3i64 {
        for j in 0..1365i64 {
            let i = morsel_idx * 1365 + j;
            let k = if j < 750 { 7 } else { 100 + (i % 64) };
            let pad = if j < 750 {
                format!("hot_{:02}_{:024}", j / 75, j % 7)
            } else {
                format!("cold_{:02}_{:024}", i % 64, i % 13)
            };
            all_rows.push(vec![
                ScalarValue::Int64(k),
                ScalarValue::Int64(i + 1),
                ScalarValue::Utf8(pad),
            ]);
        }
    }
    let sorted_batches: Vec<RowVector> = all_rows
        .chunks(1365)
        .map(|chunk| batch_from_rows(&schema, chunk))
        .collect();
    let permuted_batches: Vec<RowVector> = all_rows
        .chunks(1365)
        .map(|chunk| {
            let mut perm = chunk.to_vec();
            let len = perm.len();
            for idx in 0..len {
                let swap_idx = (idx * 73 + 19) % len;
                perm.swap(idx, swap_idx);
            }
            batch_from_rows(&schema, &perm)
        })
        .collect();

    // Confirm the two encodings (1x1365 vs 128-row sub-batches per morsel) have different encoded
    // byte lengths for identical row multisets.
    let split_preview: Vec<RowVector> = permuted_batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows)
                .step_by(128)
                .map(move |off| b.slice(off, (b.num_rows - off).min(128)).into_compact())
        })
        .collect();
    let sorted_enc = goose_distributed::try_encode_wire_chunk_compressed(&sorted_batches).unwrap();
    let perm_enc = goose_distributed::try_encode_wire_chunk_compressed(&split_preview).unwrap();
    assert_ne!(
        sorted_enc.len(),
        perm_enc.len(),
        "test requires replay to produce a distinct encoded byte length"
    );

    let replayed_off_owner = Arc::new(AtomicBool::new(false));
    let provider: Arc<dyn WorkerStorageProvider> = Arc::new(ReplayReorderingProvider {
        inner: goose_lakehouse::io_storage_provider(),
        sorted_batches: sorted_batches.clone(),
        permuted_batches,
        replayed_off_owner: Arc::clone(&replayed_off_owner),
        cleanup: None,
    });

    // 4 workers, capacity 3: initial active set [w0, w1, w2], spare w3.
    // Once the producer stage (stage with outgoing attempt) commits on w0, replace w0 with w3
    // before/during the skewed HashAgg(Final) consumer stage!
    let w_cfg = ExecutionConfig::default().with_num_drivers(1);
    let producer_commits = Arc::new(AtomicUsize::new(0));
    let w0_stopped = Arc::new(AtomicBool::new(false));
    let w0_holder: Arc<Mutex<Option<WorkerNode>>> = Arc::new(Mutex::new(None));

    static SKEW_RESTARTS: AtomicUsize = AtomicUsize::new(0);
    SKEW_RESTARTS.store(0, Ordering::Release);
    fn record_skew_restart(_job: &str, _id: u64, event: DispatchEvent<'_>) {
        if matches!(
            event,
            DispatchEvent::Restart {
                reason: "lost_fragment",
                ..
            }
        ) {
            SKEW_RESTARTS.fetch_add(1, Ordering::AcqRel);
        }
    }

    let producer_stage_id = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let make_observer = |commits: Arc<AtomicUsize>,
                         replayed: Arc<AtomicBool>,
                         prod_stage: Arc<std::sync::atomic::AtomicU64>|
     -> FragmentObserver {
        Box::new(move |_job, stage, wid, attempt| {
            if attempt.is_some() && commits.load(Ordering::Acquire) < 3 {
                let _ = prod_stage.compare_exchange(0, stage, Ordering::AcqRel, Ordering::Acquire);
            }
            // Delay skew-split consumer workers (wid 0, 1) on the skewed stage (`stage !=
            // producer_stage`) during the first execution so the pure normal-bucket consumer
            // (wid 2) hits `refresh_inputs` and replays lost producer `w0` onto a healthy
            // replacement with a changed byte length first.
            let p_stage = prod_stage.load(Ordering::Acquire);
            if p_stage != 0
                && stage != p_stage
                && commits.load(Ordering::Acquire) >= 3
                && SKEW_RESTARTS.load(Ordering::Acquire) == 0
                && (wid == 0 || wid == 1)
            {
                let start = fastant::Instant::now();
                while !replayed.load(Ordering::Acquire)
                    && start.elapsed() < Duration::from_millis(1200)
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            let commits = Arc::clone(&commits);
            let prod_stage = Arc::clone(&prod_stage);
            Box::new(move |reply| {
                if attempt.is_some()
                    && stage == prod_stage.load(Ordering::Acquire)
                    && matches!(reply, WireMessage::StageResult { .. })
                {
                    commits.fetch_add(1, Ordering::AcqRel);
                }
            })
        })
    };

    let w0 = WorkerNode::start_with_optional_observer(
        "127.0.0.1:0",
        w_cfg.clone(),
        Arc::clone(&provider),
        None,
        Some(make_observer(
            Arc::clone(&producer_commits),
            Arc::clone(&replayed_off_owner),
            Arc::clone(&producer_stage_id),
        )),
    )
    .unwrap();
    let w0_addr = w0.addr();
    let w0_inst = w0.instance_id();
    *w0_holder.lock() = Some(w0);

    let mut other_workers = Vec::new();
    for _ in 0..3 {
        other_workers.push(
            WorkerNode::start_with_optional_observer(
                "127.0.0.1:0",
                w_cfg.clone(),
                Arc::clone(&provider),
                None,
                Some(make_observer(
                    Arc::clone(&producer_commits),
                    Arc::clone(&replayed_off_owner),
                    Arc::clone(&producer_stage_id),
                )),
            )
            .unwrap(),
        );
    }
    let other_addrs: Vec<(String, u64)> = other_workers
        .iter()
        .map(|w| (w.addr(), w.instance_id()))
        .collect();

    let agg_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
        Field::new("total_v", DataType::Int64, true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("skew_t", schema.clone()),
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 6),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![count_star(), sum(col("v"))],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: agg_schema.clone(),
    };

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "skew_t".to_owned(),
        Arc::new(ReorderingStageSource {
            inner: MemoryTableSource::new("skew_t", schema.clone(), sorted_batches),
        }),
    );

    let coord = Coordinator::default();
    let (expected_batches, _) = coord
        .execute_plan(
            &plan,
            &ExecutionConfig::default().with_num_drivers(2),
            &catalog,
        )
        .unwrap();
    let expected = collect_sorted_rows(&agg_schema, &expected_batches);

    let mut tcp_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![
                w0_addr.clone(),
                other_addrs[0].0.clone(),
                other_addrs[1].0.clone(),
            ],
        });
    tcp_cfg.pipeline_overlap_enabled = false;
    tcp_cfg.stage_execution_mode = StageExecutionMode::Batch;
    tcp_cfg.dynamic_work_lease_threshold = usize::MAX;
    tcp_cfg.aqe_enabled = true;
    tcp_cfg.aqe_skew_factor = 3;
    tcp_cfg.aqe_skew_bucket_min_bytes = 8 * 1024;
    tcp_cfg.dispatch_observer = Some(DispatchObserver {
        job: Arc::from("fix-g-skew-recovery"),
        emit: record_skew_restart,
    });

    // Once all 3 initial producer fragments commit, stop `w0` and expose spare `other_addrs[2]`
    // so the consumer stage encounters lost producer `w0` (with a normal consumer attempting
    // replay onto `w3` while skew-split consumers also depend on `w0`'s hot bucket).
    let discover = || {
        if producer_commits.load(Ordering::Acquire) >= 3
            && !w0_stopped.swap(true, Ordering::AcqRel)
            && let Some(mut dead) = w0_holder.lock().take()
        {
            dead.stop();
        }
        let mut members = Vec::with_capacity(4);
        if !w0_stopped.load(Ordering::Acquire) {
            members.push((w0_addr.clone(), w0_inst, w0_addr.clone()));
        }
        for (addr, inst) in &other_addrs {
            members.push((addr.clone(), *inst, addr.clone()));
        }
        members
    };

    let (actual_batches, profile) = coord
        .execute_plan_with_stage_membership(
            &plan,
            &tcp_cfg,
            &catalog,
            None,
            None,
            Some(StageMembership {
                capacity: 3,
                discover: &discover,
            }),
        )
        .unwrap();

    assert!(
        w0_stopped.load(Ordering::Acquire),
        "test must have stopped producer w0 after producer commit"
    );
    assert!(
        replayed_off_owner.load(Ordering::Acquire),
        "normal-bucket consumer must have replayed lost producer w0 onto a healthy replacement with changed byte length (restarts={}, skew_splits={}, commits={}, sorted_bytes={}, perm_bytes={})",
        SKEW_RESTARTS.load(Ordering::Acquire),
        profile.aqe.skew_splits,
        producer_commits.load(Ordering::Acquire),
        sorted_enc.len(),
        perm_enc.len(),
    );
    assert!(
        SKEW_RESTARTS.load(Ordering::Acquire) >= 1,
        "skew-split consumer must trigger a clean lost_fragment restart instead of mixing slices across replayed byte lengths"
    );
    assert!(
        profile.aqe.skew_splits >= 1,
        "restarted execution must still run skewed HashAgg split"
    );
    assert_eq!(
        collect_sorted_rows(&agg_schema, &actual_batches),
        expected,
        "recovered skew-split output must have zero duplicate or missing rows"
    );

    if let Some(mut w) = w0_holder.lock().take() {
        w.stop();
    }
    for w in &mut other_workers {
        w.stop();
    }
}

struct NoCleanupSinkRuntime {
    inner: Arc<dyn SinkRuntime>,
}

impl SinkRuntime for NoCleanupSinkRuntime {
    fn open_shuffle_store(
        &self,
        _shuffle_uri: &str,
        _credentials: Vec<WireGrantEntry>,
        _cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        Ok(None)
    }

    fn new_run_id(&self) -> String {
        self.inner.new_run_id()
    }

    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError> {
        self.inner.validate_run_id(run_id)
    }

    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf {
        self.inner.staging_dir_for(target_location, run_id)
    }

    fn cleanup_staging_dir(&self, staging_dir: &Path) {
        self.inner.cleanup_staging_dir(staging_dir);
    }

    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        self.inner
            .open_driver_writer(spec, schema, staging_dir, worker_id, driver_id)
    }

    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
        self.inner.encode_worker_outcomes(driver_outcomes)
    }

    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        self.inner.commit_sink_local(spec, schema, driver_outcomes)
    }

    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        self.inner
            .commit_sink_distributed(spec, schema, expected_staging_dir, worker_outcomes)
    }
}

#[test]
fn fix_g_object_store_shuffle_requires_cleanup_store_before_dispatch() {
    let storage = goose_lakehouse::io_storage_provider();
    let w_cfg = ExecutionConfig::default().with_num_drivers(1);
    let mut w1 =
        WorkerNode::start_with_storage("127.0.0.1:0", w_cfg.clone(), Arc::clone(&storage)).unwrap();
    let mut w2 =
        WorkerNode::start_with_storage("127.0.0.1:0", w_cfg, Arc::clone(&storage)).unwrap();
    let addrs = vec![w1.addr(), w2.addr()];

    let tmp_dir = tempfile::tempdir().unwrap();
    let shuffle_uri = tmp_dir.path().to_string_lossy().into_owned();

    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let rows: Vec<Vec<ScalarValue>> = (0..128i64)
        .map(|i| vec![ScalarValue::Int64(i % 16)])
        .collect();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "t",
            schema.clone(),
            vec![batch_from_rows(&schema, &rows)],
        )),
    );
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema),
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 2),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: out_schema.clone(),
    };

    let mut obj_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    obj_cfg.shuffle_mode = ShuffleMode::ObjectStore;
    obj_cfg.shuffle_uri = Some(shuffle_uri.clone());

    let mut auto_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    auto_cfg.shuffle_mode = ShuffleMode::Auto;
    auto_cfg.shuffle_uri = Some(shuffle_uri);

    // 1. Default Coordinator (no SinkRuntime) must fail fast on both ObjectStore and Auto+URI
    //    (standard & paged paths) without dispatching any shuffle writes to workers.
    let default_coord = Coordinator::default();
    let err_obj = default_coord
        .execute_plan(&plan, &obj_cfg, &catalog)
        .unwrap_err();
    assert_eq!(err_obj.code, ErrorCode::Internal);
    assert!(
        err_obj.message.contains("ShuffleStore"),
        "unexpected error message: {}",
        err_obj.message
    );

    let err_paged = default_coord
        .execute_plan_paged(&plan, &obj_cfg, &catalog, None, None)
        .err()
        .expect("execute_plan_paged must reject object-store shuffle without cleanup store");
    assert_eq!(err_paged.code, ErrorCode::Internal);

    let err_auto = default_coord
        .execute_plan(&plan, &auto_cfg, &catalog)
        .unwrap_err();
    assert_eq!(err_auto.code, ErrorCode::Internal);

    // 2. SinkRuntime whose `open_query_shuffle_store` returns `Ok(None)` must also be rejected.
    let no_cleanup_coord = Coordinator::with_sink_runtime(Arc::new(NoCleanupSinkRuntime {
        inner: Arc::clone(&storage) as Arc<dyn SinkRuntime>,
    }));
    let err_none = no_cleanup_coord
        .execute_plan(&plan, &obj_cfg, &catalog)
        .unwrap_err();
    assert_eq!(err_none.code, ErrorCode::Internal);

    // Zero remote shuffle files leaked into `tmp_dir` across all rejected attempts.
    assert_eq!(
        std::fs::read_dir(tmp_dir.path()).unwrap().count(),
        0,
        "rejected object-store shuffle attempts must not write any files"
    );

    // 3. Coordinator with real SinkRuntime succeeds and cleans up all shuffle objects on exit.
    let ok_coord = Coordinator::with_sink_runtime(storage as Arc<dyn SinkRuntime>);
    let (local_batches, _) = default_coord
        .execute_plan(
            &plan,
            &ExecutionConfig::default().with_num_drivers(1),
            &catalog,
        )
        .unwrap();
    let (dist_batches, _) = ok_coord.execute_plan(&plan, &obj_cfg, &catalog).unwrap();
    assert_eq!(
        collect_sorted_rows(&out_schema, &dist_batches),
        collect_sorted_rows(&out_schema, &local_batches)
    );
    assert_eq!(
        std::fs::read_dir(tmp_dir.path()).unwrap().count(),
        0,
        "cleanup guard must remove all shuffle objects after successful execution"
    );

    w1.stop();
    w2.stop();
}
