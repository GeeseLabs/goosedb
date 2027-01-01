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

//! Comprehensive tests for three-tier shuffle reservoir dynamic overflow, hybrid Local + Remote
//! per-stage manifests, G2-G4 fixes (roster reachability, unified entry points, coalesce retries,
//! deferred PendingGC cleanup), and Lean 4 `ShuffleProtocol.lean` trace export.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_distributed::Coordinator;
use goose_distributed::DistributedGlobalContext;
use goose_distributed::WorkerNode;
use goose_distributed::cluster::StageMembership;
use goose_distributed::cluster::StageRoster;
use goose_distributed::partition_store::ExchangeDirectory;
use goose_distributed::partition_store::FetchChunkRequest;
use goose_distributed::partition_store::FetchChunkResponse;
use goose_distributed::partition_store::ShufflePartitionStore;
use goose_distributed::protocol::WireMessage;
use goose_distributed::pull_stream::PullShuffleConfig;
use goose_distributed::pull_stream::PullShuffleStream;
use goose_distributed::pull_stream::ShuffleChunkFetcher;
use goose_distributed::shuffle_reservoir::AdmitOutcome;
use goose_distributed::shuffle_reservoir::DrainRoute;
use goose_distributed::shuffle_reservoir::ShuffleReservoirConfig;
use goose_distributed::shuffle_reservoir::ShuffleReservoirCore;
use goose_distributed::shuffle_reservoir::export_shuffle_trace_jsonl;
use goose_distributed::transport::send_rpc;
use goose_exec::ExecGlobalContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::ShuffleMode;
use goose_exec::StageExecutionMode;
use goose_exec::engine::ExchangeBatchStream;
use goose_exec::error::ExecError;
use goose_exec::pool::MorselThreadPool;
use goose_io::IoGlobalContext;
use goose_io::object_store::io_runtime;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_vector::IoError;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use goose_vector::WireChunkSpan;
use goose_vector::WireGrantEntry;
use goose_vector::WorkerStorageProvider;
use goose_vector::encode_row_vector_chunk;
use parking_lot::Mutex;

use crate::common::make_batch;

#[test]
fn instances_share_runtime_pools_and_keep_separate_accounting() {
    let root = || {
        GlobalContext::isolated()
            .independent_runtime()
            .parallelism(2)
            .build()
    };
    let host = root();
    let _entered = host.enter();
    let io = IoGlobalContext::of(&host);
    let exec = ExecGlobalContext::of(&host);
    let dist = DistributedGlobalContext::of(&host);
    let runtime = io_runtime();
    let pool = MorselThreadPool::for_host(&host);
    for (child, shared) in [(host.fork_instance(), true), (root(), false)] {
        let _child = child.enter();
        assert_eq!(
            Arc::ptr_eq(&pool, &MorselThreadPool::for_host(&child)),
            shared
        );
        assert_eq!(Arc::ptr_eq(&runtime, &io_runtime()), shared);
        assert!(!Arc::ptr_eq(&io, &IoGlobalContext::of(&child)));
        assert!(!Arc::ptr_eq(&exec, &ExecGlobalContext::of(&child)));
        assert!(!Arc::ptr_eq(&dist, &DistributedGlobalContext::of(&child)));
        let (tx, rx) = std::sync::mpsc::channel();
        DistributedGlobalContext::of(&child).spawn_background_reconcile_for_host(
            Arc::clone(&child),
            move || {
                tx.send(GlobalContext::current()).unwrap();
            },
        );
        let observed = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(Arc::ptr_eq(&child, &observed));
    }
}

fn i64_batch(col0: &[i64], col1: &[i64]) -> RowVector {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    make_batch(
        &schema,
        vec![
            col0.iter().copied().map(ScalarValue::Int64).collect(),
            col1.iter().copied().map(ScalarValue::Int64).collect(),
        ],
    )
}

fn collect_i64_pairs(batches: &[RowVector]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for b in batches {
        for r in 0..b.num_rows {
            if b.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                continue;
            }
            let k = match b.columns[0].get_scalar(r) {
                goose_ir::ScalarValue::Int64(v) => v,
                other => panic!("unexpected col0 scalar {other:?}"),
            };
            let v = match b.columns[1].get_scalar(r) {
                goose_ir::ScalarValue::Int64(v) => v,
                other => panic!("unexpected col1 scalar {other:?}"),
            };
            rows.push((k, v));
        }
    }
    rows.sort_unstable();
    rows
}

/// In-memory [`ShuffleStore`] supporting deterministic cleanup failure injection (e.g. HTTP 503)
/// and one-shot write fault injection (e.g. for `CoalesceShuffleSegments` retry verification).
type ManifestMap = HashMap<ShuffleSegmentId, (Vec<u8>, Vec<u8>)>;
type NamedTraceList = Vec<(&'static str, String)>;

struct MockObjectShuffleStore {
    segments: Mutex<HashMap<ShuffleSegmentId, Vec<u8>>>,
    manifests: Mutex<ManifestMap>,
    fail_next_cleanups: AtomicUsize,
    fail_writer_at_index: Mutex<Option<usize>>,
    writer_calls: AtomicUsize,
    cleanup_calls: AtomicUsize,
    uploaded_segments: AtomicUsize,
    range_calls: AtomicUsize,
}

impl MockObjectShuffleStore {
    fn new(fail_next_cleanups: usize) -> Arc<Self> {
        Arc::new(Self {
            segments: Mutex::default(),
            manifests: Mutex::default(),
            fail_next_cleanups: AtomicUsize::new(fail_next_cleanups),
            fail_writer_at_index: Mutex::new(None),
            writer_calls: AtomicUsize::new(0),
            cleanup_calls: AtomicUsize::new(0),
            uploaded_segments: AtomicUsize::new(0),
            range_calls: AtomicUsize::new(0),
        })
    }

    fn inject_writer_failure_at(&self, call_idx: usize) {
        *self.fail_writer_at_index.lock() = Some(call_idx);
    }

    fn object_count(&self) -> usize {
        self.segments.lock().len() + self.manifests.lock().len()
    }
}

struct MockSegmentWriter<'a> {
    store: &'a MockObjectShuffleStore,
    id: ShuffleSegmentId,
    buf: Vec<u8>,
}

impl ShuffleSegmentWriter for MockSegmentWriter<'_> {
    fn append(&mut self, data: Vec<u8>) -> exn::Result<(), IoError> {
        self.buf.extend_from_slice(&data);
        Ok(())
    }

    fn finish(&mut self) -> exn::Result<(), IoError> {
        self.store
            .segments
            .lock()
            .insert(self.id, std::mem::take(&mut self.buf));
        self.store.uploaded_segments.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

impl ShuffleStore for MockObjectShuffleStore {
    fn segment_block_bytes(&self) -> usize {
        64 * 1024
    }

    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        let idx = self.writer_calls.fetch_add(1, Ordering::Relaxed);
        let should_fail = {
            let mut slot = self.fail_writer_at_index.lock();
            if *slot == Some(idx) {
                *slot = None;
                true
            } else {
                false
            }
        };
        if should_fail {
            exn::bail!(IoError::transport(
                "Simulated transient S3 503 during segment_writer"
            ));
        }
        Ok(Box::new(MockSegmentWriter {
            store: self,
            id,
            buf: Vec::new(),
        }))
    }

    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), IoError> {
        self.manifests.lock().insert(id, (index, completion));
        Ok(())
    }

    fn completion(&self, id: ShuffleSegmentId, max_bytes: usize) -> exn::Result<Vec<u8>, IoError> {
        let map = self.manifests.lock();
        let (_, comp) = map
            .get(&id)
            .ok_or_else(|| IoError::transport("Missing mock completion"))?;
        if comp.len() > max_bytes {
            exn::bail!(IoError::data_corruption("Completion exceeds max_bytes"));
        }
        Ok(comp.clone())
    }

    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, IoError> {
        let map = self.manifests.lock();
        let (idx, _) = map
            .get(&id)
            .ok_or_else(|| IoError::transport("Missing mock index"))?;
        Ok(idx.len() as u64)
    }

    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError> {
        self.range_calls.fetch_add(1, Ordering::Relaxed);
        let start = start as usize;
        if index {
            let map = self.manifests.lock();
            let (idx, _) = map
                .get(&id)
                .ok_or_else(|| IoError::transport("Missing mock index"))?;
            Ok(idx[start..start + len].to_vec())
        } else {
            let map = self.segments.lock();
            let seg = map
                .get(&id)
                .ok_or_else(|| IoError::transport("Missing mock segment"))?;
            Ok(seg[start..start + len].to_vec())
        }
    }

    fn cleanup_job(&self, job_id: u64) -> exn::Result<(), IoError> {
        self.cleanup_calls.fetch_add(1, Ordering::Relaxed);
        let remaining =
            self.fail_next_cleanups
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        if remaining.is_ok() {
            exn::bail!(IoError::transport("Simulated S3 503 ServiceUnavailable"));
        }
        self.segments.lock().retain(|id, _| id.job != job_id);
        self.manifests.lock().retain(|id, _| id.job != job_id);
        Ok(())
    }
}

/// Configurable mock local [`SpillRuntime`] supporting 80% disk quota simulation
/// and deterministic `ENOSPC` fault injection.
struct FaultyLocalSpillRuntime {
    fail_after_files: Option<usize>,
    disk_usage_override: Mutex<Option<(u64, u64)>>,
    files_created: AtomicUsize,
    bytes_spilled: std::sync::atomic::AtomicU64,
}

impl FaultyLocalSpillRuntime {
    fn new(fail_after_files: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            fail_after_files,
            disk_usage_override: Mutex::new(None),
            files_created: AtomicUsize::new(0),
            bytes_spilled: std::sync::atomic::AtomicU64::new(0),
        })
    }

    fn set_disk_usage(&self, usage: Option<(u64, u64)>) {
        *self.disk_usage_override.lock() = usage;
    }
}

struct InMemSpillWriter {
    chunks: Vec<Vec<u8>>,
    bytes_counter: Arc<FaultyLocalSpillRuntime>,
    fail_write: bool,
}

impl SpillFileWriter for InMemSpillWriter {
    fn retained_bytes(&self) -> usize {
        self.chunks.iter().map(Vec::len).sum()
    }

    fn write_batch(&mut self, _batch: &RowVector) -> exn::Result<u64, IoError> {
        exn::bail!(IoError::internal("not used"))
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        if self.fail_write {
            exn::bail!(IoError::new(
                ErrorCode::QuotaExceeded,
                "Simulated local disk ENOSPC"
            ));
        }
        self.chunks.push(bytes.to_vec());
        let n = bytes.len() as u64;
        self.bytes_counter
            .bytes_spilled
            .fetch_add(n, Ordering::Relaxed);
        Ok(n)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new(InMemSpillReader {
            chunks: self.chunks,
        }))
    }
}

struct InMemSpillReader {
    chunks: Vec<Vec<u8>>,
}

impl SpillFileReader for InMemSpillReader {
    fn num_batches(&self) -> usize {
        self.chunks.len()
    }

    fn read_batch(&self, _idx: usize) -> exn::Result<RowVector, IoError> {
        exn::bail!(IoError::internal("not used"))
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        let mut out = Vec::with_capacity(indices.len());
        for &idx in indices {
            let data = self.chunks[idx].clone();
            let len = data.len();
            out.push(WireChunkSpan {
                bytes: data,
                ranges: std::iter::once(0..len).collect(),
            });
        }
        Ok(out)
    }
}

impl SpillRuntime for FaultyLocalSpillRuntime {
    fn create_spill_file(&self, _tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        let idx = self.files_created.fetch_add(1, Ordering::Relaxed);
        let fail_write = self.fail_after_files.is_some_and(|limit| idx >= limit);
        Ok(Box::new(InMemSpillWriter {
            chunks: Vec::new(),
            bytes_counter: Arc::new(FaultyLocalSpillRuntime {
                fail_after_files: self.fail_after_files,
                disk_usage_override: Mutex::new(*self.disk_usage_override.lock()),
                files_created: AtomicUsize::new(0),
                bytes_spilled: std::sync::atomic::AtomicU64::new(0),
            }),
            fail_write,
        }))
    }

    fn bytes_spilled(&self) -> u64 {
        self.bytes_spilled.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.files_created.load(Ordering::Relaxed) as u64
    }

    fn local_disk_usage(&self) -> Option<(u64, u64)> {
        *self.disk_usage_override.lock()
    }
}

struct LocalMapFetcher {
    stores: BTreeMap<String, Arc<ShufflePartitionStore>>,
}

impl ShuffleChunkFetcher for LocalMapFetcher {
    fn fetch_remote(
        &self,
        addr: &str,
        req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, ExecError> {
        let store = self
            .stores
            .get(addr)
            .ok_or_else(|| ExecError::transport(format!("Unknown producer {addr}")))?;
        store.fetch_chunks(req).map_err(exn::Exn::new)
    }
}

#[test]
fn reservoir_core_dual_watermark_work_conserving_and_adaptive_scaling() {
    // Adaptive slot scaling must remain positive and scale up on larger memory envelopes.
    let small = ShuffleReservoirConfig::for_host(256 << 20);
    let large = ShuffleReservoirConfig::for_host(64usize << 30);
    assert!(small.local_slots >= 1 && small.s3_slots >= 1);
    assert!(large.local_slots >= small.local_slots);
    assert!(large.s3_slots >= small.s3_slots);
    assert_eq!(small.high_watermark, (256 << 20) * 65 / 100);
    assert_eq!(small.low_watermark, (256 << 20) * 45 / 100);

    // Dual-watermark hysteresis: gate opens at >= 65%, stays open until <= 45%.
    let cfg = ShuffleReservoirConfig::with_limits(100, 80, 1, 2);
    let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
    assert_eq!(core.produce(64), AdmitOutcome::Admitted);
    assert!(!core.draining);
    assert_eq!(core.produce(6), AdmitOutcome::GateOpened);
    assert!(core.draining);
    assert_eq!(core.gate_peak_mem, 70);

    // Local slot 1 taken -> second drain immediately overflows to S3 (work-conserving).
    assert_eq!(core.dispatch_drain(15, false), DrainRoute::Local);
    assert_eq!(core.dispatch_drain(15, false), DrainRoute::S3);
    assert_eq!(core.dispatch_drain(15, false), DrainRoute::S3);
    // All local + S3 slots saturated -> backpressure.
    assert_eq!(core.dispatch_drain(10, false), DrainRoute::Backpressure);

    // Completing local drops mem from 70 -> 55 (> 45%): gate MUST remain open.
    assert!(!core.complete_local(15, true));
    assert!(core.draining);
    // Completing S3 drops mem from 55 -> 40 (<= 45%): gate closes with drained >= High - Low.
    assert!(core.complete_s3(15, true));
    assert!(!core.draining);
    assert!(core.drained_since_open >= cfg.high_watermark - cfg.low_watermark);
    assert!(!core.complete_s3(15, true));

    // Tunnel consumer rejected while local blocks exist.
    assert!(!core.admit_consumer(true));
    assert!(!core.consumer_has_tunnel);
    // Killing worker with local blocks bumps attempt monotonically.
    let before_attempt = core.attempt;
    assert!(core.worker_kill(true));
    assert_eq!(core.attempt, before_attempt + 1);
    assert_eq!(core.replays_remote_only, 0);

    // Deferred S3 GC drains to zero after reconcile_cleanup.
    assert!(!core.finish_or_cancel_job(true, false));
    assert!(core.pending_s3_gc > 0);
    assert!(core.reconcile_cleanup(true, true));
    assert_eq!(core.pending_local_gc, 0);
    assert_eq!(core.pending_s3_gc, 0);
    assert_eq!(core.mem_used(), 0);
}

#[test]
fn hybrid_partition_store_enospc_s3_overflow_and_skew_slice_exact_parity() {
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let pool = MemoryPool::new(128 * 1024);
    let cfg = ShuffleReservoirConfig::with_limits(128 * 1024, u64::MAX, 1, 2);
    let store = ShufflePartitionStore::with_reservoir_config(pool.clone(), false, cfg);
    // Local spill succeeds for the first file, then hits ENOSPC -> seamless failover to S3!
    let local_spill = FaultyLocalSpillRuntime::new(Some(1));
    let s3_store = MockObjectShuffleStore::new(0);
    let cancelled = Arc::new(AtomicBool::new(false));
    let job_id = 9001;

    let writer = store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id,
            attempt_id: 77,
            producer_id: 0,
            num_partitions: 4,
            consume_once: false,
            spill: Some(local_spill.clone()),
            overflow_store: Some(s3_store.clone()),
            cancelled: cancelled.clone(),
        })
        .unwrap();

    let mut expected_rows = Vec::new();
    for step in 0..48i64 {
        let part = (step % 4) as u16;
        let ks: Vec<i64> = (0..256).map(|j| step * 1000 + j).collect();
        let vs: Vec<i64> = ks.iter().map(|&k| k * 3 + i64::from(part)).collect();
        for (&k, &v) in ks.iter().zip(&vs) {
            expected_rows.push((k, v));
        }
        let batch = i64_batch(&ks, &vs);
        let wire = Arc::new(encode_row_vector_chunk(&[batch]));
        writer.append_wire_outcome(part, wire).unwrap();
    }
    expected_rows.sort_unstable();
    writer.add_rows(expected_rows.len() as u64);
    let table = writer.seal().unwrap();

    // Must have overflowed blocks to S3 after local ENOSPC while retaining earlier local blocks!
    assert!(
        !table.remote_extents.is_empty(),
        "expected remote overflow extents after local ENOSPC"
    );
    assert!(
        s3_store.uploaded_segments.load(Ordering::Relaxed) >= 1,
        "expected S3 overflow segment uploads"
    );

    // Build ExchangeDirectory and verify full-partition hybrid read + skew-sliced hybrid read.
    let dir = ExchangeDirectory::from_tables(55, 4, vec![("p0".to_owned(), table)]).unwrap();
    let frozen = dir.freeze();
    let decoded = frozen.decode().unwrap();
    assert_eq!(decoded, dir);
    assert!(decoded.has_remote_extents());

    let fetcher = Arc::new(LocalMapFetcher {
        stores: BTreeMap::from([("p0".to_owned(), store.clone())]),
    });

    // 1. Full partition read across all 4 partitions (mixes Local + Remote blocks).
    let read_pool = MemoryPool::new(16 * 1024 * 1024);
    let slices = decoded.plan_worker_slices(&[0, 1, 2, 3], 0, false);
    let remote = slices
        .iter()
        .find(|s| s.remote_block.is_some())
        .expect("hybrid directory must emit remote_block slices");
    // Reject an unaffordable physical block before starting the object read.
    let tight = MemoryPool::new(remote.remote_block.as_ref().unwrap().wire_len as usize - 1);
    let reads = s3_store.range_calls.load(Ordering::Relaxed);
    let rejected = PullShuffleStream::with_sources(
        job_id,
        vec![remote.clone()],
        tight.clone(),
        goose_distributed::pull_stream::PullShuffleSources {
            fetcher: fetcher.clone(),
            local: None,
            overflow_store: Some(s3_store.clone()),
        },
        cancelled.clone(),
        PullShuffleConfig::for_pool(&tight, 0, false),
    );
    assert_eq!(
        rejected.next_batch().unwrap_err().code,
        ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(s3_store.range_calls.load(Ordering::Relaxed), reads);
    assert_eq!(tight.reserved_bytes(), 0);
    let stream = PullShuffleStream::with_sources(
        job_id,
        slices,
        read_pool.clone(),
        goose_distributed::pull_stream::PullShuffleSources {
            fetcher: fetcher.clone(),
            local: None,
            overflow_store: Some(s3_store.clone()),
        },
        cancelled.clone(),
        PullShuffleConfig::for_pool(&read_pool, 2, false),
    );
    let mut actual_full = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        actual_full.push(batch);
    }
    assert_eq!(collect_i64_pairs(&actual_full), expected_rows);
    drop(stream);
    assert_eq!(read_pool.reserved_bytes(), 0);

    // 2. Skew-sliced hybrid read (split all 4 partitions across 3 consumers, cutting across both
    //    Local and RemoteBlockExtent boundaries) -> exact parity, zero duplicates/drops!
    let mut skew_batches = Vec::new();
    for slice_idx in 0..3u16 {
        let skew_splits = vec![
            (0, slice_idx, 3),
            (1, slice_idx, 3),
            (2, slice_idx, 3),
            (3, slice_idx, 3),
        ];
        let worker_slices =
            decoded.plan_worker_slices_with_skew(&[], &skew_splits, u32::from(slice_idx), false);
        let s = PullShuffleStream::with_sources(
            job_id,
            worker_slices,
            read_pool.clone(),
            goose_distributed::pull_stream::PullShuffleSources {
                fetcher: fetcher.clone(),
                local: None,
                overflow_store: Some(s3_store.clone()),
            },
            cancelled.clone(),
            PullShuffleConfig::for_pool(&read_pool, 2, false),
        );
        while let Some(batch) = s.next_batch().unwrap() {
            skew_batches.push(batch);
        }
    }
    assert_eq!(collect_i64_pairs(&skew_batches), expected_rows);
    assert_eq!(read_pool.reserved_bytes(), 0);

    // Clearing the job releases all hot memory and inflight slots back to exact zero.
    store.clear_job(job_id);
    s3_store.cleanup_job(job_id).unwrap();
    assert_eq!(s3_store.object_count(), 0);
    let snap = DistributedGlobalContext::of(store.host()).shuffle_reservoir_snapshot();
    assert_eq!(snap.inflight_local_slots, 0);
    assert_eq!(snap.inflight_s3_slots, 0);
}

#[test]
fn disk_80pct_threshold_routes_directly_to_s3_without_enospc() {
    let pool = MemoryPool::new(96 * 1024);
    let cfg = ShuffleReservoirConfig::with_limits(96 * 1024, u64::MAX, 2, 2);
    let store = ShufflePartitionStore::with_reservoir_config(pool, false, cfg);
    let local_spill = FaultyLocalSpillRuntime::new(None);
    // Simulate local spill volume at 85% utilization (>= 80% threshold).
    local_spill.set_disk_usage(Some((85, 100)));
    let s3_store = MockObjectShuffleStore::new(0);
    let cancelled = Arc::new(AtomicBool::new(false));

    let writer = store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id: 9002,
            attempt_id: 88,
            producer_id: 0,
            num_partitions: 2,
            consume_once: false,
            spill: Some(local_spill.clone()),
            overflow_store: Some(s3_store.clone()),
            cancelled,
        })
        .unwrap();

    for i in 0..32i64 {
        let ks: Vec<i64> = (0..256).map(|j| i * 1000 + j).collect();
        let batch = i64_batch(&ks, &ks);
        let wire = Arc::new(encode_row_vector_chunk(&[batch]));
        writer.append_wire_outcome((i % 2) as u16, wire).unwrap();
    }
    let table = writer.seal().unwrap();
    assert_eq!(
        local_spill.files_created(),
        0,
        "local disk >= 80% must bypass local spill and overflow directly to S3"
    );
    assert!(!table.remote_extents.is_empty());
    store.clear_job(9002);
    s3_store.cleanup_job(9002).unwrap();
    assert_eq!(s3_store.object_count(), 0);
}

#[test]
fn g2_roster_excludes_tunnel_workers_when_direct_required() {
    let mut w1 = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr1 = w1.addr();
    let inst1 = w1.instance_id();
    let discover = || {
        vec![
            (addr1.clone(), inst1, "direct-1".to_owned()),
            (
                "tunnel://remote-w2#99".to_owned(),
                99,
                "tunnel-2".to_owned(),
            ),
        ]
    };
    let roster = StageRoster::new(
        std::slice::from_ref(&addr1),
        Some(StageMembership {
            capacity: 4,
            discover: &discover,
        }),
    );

    // When upstream holds Local partitions (`require_direct = true`), tunnel workers MUST NOT be
    // admitted into the consumer roster.
    let direct_only = roster.workers_for(42, None, true).unwrap();
    assert_eq!(direct_only, vec![addr1.clone()]);
    assert!(
        direct_only
            .iter()
            .all(|a| !goose_distributed::transport::is_tunnel_addr(a))
    );
    // Single-worker tunnel cluster without remote shuffle runs locally (`is_single_worker()`) and
    // must remain admissible.
    let solo_tunnel = vec!["tunnel://solo-w1#1".to_owned()];
    let solo_roster = StageRoster::new(&solo_tunnel, None);
    assert_eq!(
        solo_roster.workers_for(43, None, false).unwrap(),
        solo_tunnel
    );
    w1.stop();
}

#[test]
fn r2_raii_slot_guard_cancel_safety_and_anti_livelock() {
    // 1. P0-1 & P0-2 Trigger A: cancelling an attempt mid-drain must release slots via RAII without
    //    poisoning `local_disk_healthy`, so subsequent queries on the same worker continue spilling
    //    to local disk cleanly.
    let pool = MemoryPool::new(128 * 1024);
    let cfg = ShuffleReservoirConfig::with_limits(128 * 1024, u64::MAX, 1, 1);
    let store = ShufflePartitionStore::with_reservoir_config(pool, true, cfg);
    let local_spill = FaultyLocalSpillRuntime::new(None);
    let cancelled = Arc::new(AtomicBool::new(true));
    let cancelled_writer = store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id: 9101,
            attempt_id: 101,
            producer_id: 0,
            num_partitions: 2,
            consume_once: false,
            spill: Some(local_spill.clone()),
            overflow_store: None,
            cancelled,
        })
        .unwrap();
    let err = cancelled_writer
        .append_wire_outcome(0, Arc::new(vec![0x11u8; 8 * 1024]))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
    drop(cancelled_writer);

    // Subsequent healthy attempt on the SAME store without S3 must NOT livelock or see poisoned
    // local disk health, even when local disk reports >= 80% utilization (P0-2 Trigger B).
    local_spill.set_disk_usage(Some((90, 100)));
    let ok_writer = store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id: 9102,
            attempt_id: 102,
            producer_id: 0,
            num_partitions: 2,
            consume_once: false,
            spill: Some(local_spill.clone()),
            overflow_store: None,
            cancelled: Arc::new(AtomicBool::new(false)),
        })
        .unwrap();
    ok_writer
        .append_wire_outcome(0, Arc::new(vec![0x22u8; 8 * 1024]))
        .unwrap();
    let table = ok_writer.seal().unwrap();
    assert!(table.has_local_chunks);
    assert!(table.remote_extents.is_empty());
    store.clear_job(9101);
    store.clear_job(9102);

    // 2. P0-2 Trigger C: pool 100 KiB with 50 KiB hot (< 65%, gate closed) + incoming 60 KiB chunk
    //    (> remaining 50 KiB) must force-drain hot chunks instead of livelocking.
    let tight_pool = MemoryPool::new(100 * 1024);
    let tight_cfg = ShuffleReservoirConfig::with_limits(100 * 1024, u64::MAX, 1, 1);
    let tight_store = ShufflePartitionStore::with_reservoir_config(tight_pool, false, tight_cfg);
    let tight_spill = FaultyLocalSpillRuntime::new(None);
    let w = tight_store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id: 9103,
            attempt_id: 103,
            producer_id: 0,
            num_partitions: 2,
            consume_once: false,
            spill: Some(tight_spill),
            overflow_store: None,
            cancelled: Arc::new(AtomicBool::new(false)),
        })
        .unwrap();
    w.append_wire_outcome(0, Arc::new(vec![0x33u8; 50 * 1024]))
        .unwrap();
    w.append_wire_outcome(1, Arc::new(vec![0x44u8; 60 * 1024]))
        .unwrap();
    let t = w.seal().unwrap();
    assert!(t.has_local_chunks);
    tight_store.clear_job(9103);
}

#[test]
fn g3_prepare_pipeline_stage_rejects_overlap_above_45pct_low_watermark() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: Some(1024 * 1024),
        ..Default::default()
    };
    let mut worker = WorkerNode::start("127.0.0.1:0", cfg).unwrap();
    let addr = worker.addr();
    let job_id = 77_001;
    let ack = send_rpc(
        &addr,
        &WireMessage::OpenJob {
            profile_shuffle: false,
            job_id,
            scan_credit: None,
            read_limits: Default::default(),
        },
    )
    .unwrap();
    assert!(matches!(ack, WireMessage::Ack));

    // Below 45% low watermark: PreparePipelineStage succeeds with Pong.
    let ok_reply = send_rpc(
        &addr,
        &WireMessage::PreparePipelineStage {
            job_id,
            stage_id: 1 | (1u64 << 63),
            reserve: true,
            tenant: goose_ir::TenantTag::default(),
            deadline: Default::default(),
        },
    )
    .unwrap();
    assert!(matches!(ok_reply, WireMessage::Pong { .. }));
    let _ = send_rpc(
        &addr,
        &WireMessage::PreparePipelineStage {
            job_id,
            stage_id: 1 | (1u64 << 63),
            reserve: false,
            tenant: goose_ir::TenantTag::default(),
            deadline: Default::default(),
        },
    )
    .unwrap();

    // Fill worker shuffle store past 45% low watermark -> PreparePipelineStage returns
    // PipelineBusy.
    let store = worker.partition_store();
    let limit = store.limit_bytes();
    let target = (limit / 100) * 50;
    let cancelled = Arc::new(AtomicBool::new(false));
    let writer = store
        .begin_attempt(job_id, 501, 0, 1, None, cancelled)
        .unwrap();
    let payload = Arc::new(vec![0xABu8; target]);
    writer.append_wire(0, payload).unwrap();
    let busy_reply = send_rpc(
        &addr,
        &WireMessage::PreparePipelineStage {
            job_id,
            stage_id: 2 | (1u64 << 63),
            reserve: true,
            tenant: goose_ir::TenantTag::default(),
            deadline: Default::default(),
        },
    )
    .unwrap();
    assert!(
        matches!(busy_reply, WireMessage::PipelineBusy),
        "expected PipelineBusy above 45% low watermark, got {busy_reply:?}"
    );

    drop(writer);
    let _ = send_rpc(&addr, &WireMessage::ClearJob { job_id });
    worker.stop();
}

/// Minimal `WorkerStorageProvider` backed by a local `TempDir` + shared [`MockObjectShuffleStore`]
/// so end-to-end distributed queries exercise S3 503 cleanup reconciliation and unified Auto paths.
struct MockClusterStorage {
    shuffle_store: Arc<MockObjectShuffleStore>,
    spill_dir: PathBuf,
}

impl SinkRuntime for MockClusterStorage {
    fn open_shuffle_store(
        &self,
        _shuffle_uri: &str,
        _credentials: Vec<WireGrantEntry>,
        _cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        Ok(Some(self.shuffle_store.clone()))
    }

    fn open_spill_runtime(&self) -> exn::Result<Option<Arc<dyn SpillRuntime>>, IoError> {
        Ok(Some(Arc::new(goose_io::DiskSpillRuntime::new(
            self.spill_dir.clone(),
        ))))
    }

    fn new_run_id(&self) -> String {
        "test-run".to_owned()
    }

    fn validate_run_id(&self, _run_id: &str) -> exn::Result<(), IoError> {
        Ok(())
    }

    fn staging_dir_for(&self, _target_location: &str, run_id: &str) -> PathBuf {
        self.spill_dir.join(run_id)
    }

    fn cleanup_staging_dir(&self, _staging_dir: &Path) {}

    fn open_driver_writer(
        &self,
        _spec: &SinkSpec,
        _schema: &Schema,
        _staging_dir: &Path,
        _worker_id: usize,
        _driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        exn::bail!(IoError::internal("not used"))
    }

    fn encode_worker_outcomes(
        &self,
        _driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<Vec<u8>, IoError> {
        Ok(Vec::new())
    }

    fn commit_sink_local(
        &self,
        _spec: &SinkSpec,
        _schema: &Schema,
        _driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        exn::bail!(IoError::internal("not used"))
    }

    fn commit_sink_distributed(
        &self,
        _spec: &SinkSpec,
        _schema: &Schema,
        _expected_staging_dir: &Path,
        _worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        exn::bail!(IoError::internal("not used"))
    }
}

impl WorkerStorageProvider for MockClusterStorage {
    fn decode_stage_source(
        &self,
        _name: &str,
        _schema: &Schema,
        _payload: &[u8],
        _credentials: Vec<WireGrantEntry>,
        _replay_off_owner: bool,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        exn::bail!(IoError::internal("memory tables only"))
    }

    fn execute_compaction_task_json(&self, _task_json: &[u8]) -> exn::Result<Vec<u8>, IoError> {
        exn::bail!(IoError::internal("not used"))
    }
}

#[test]
fn g4_deferred_cleanup_on_s3_503_reconciles_to_zero_and_range_order_auto_parity() {
    let tmp = tempfile::tempdir().unwrap();
    // Inject two S3 503 cleanup failures before backend recovers.
    let s3_store = MockObjectShuffleStore::new(2);
    let storage: Arc<dyn WorkerStorageProvider> = Arc::new(MockClusterStorage {
        shuffle_store: s3_store.clone(),
        spill_dir: tmp.path().join("spill"),
    });

    let worker_cfg = ExecutionConfig {
        memory_limit_bytes: Some(16 * 1024 * 1024),
        ..Default::default()
    };
    let mut w0 =
        WorkerNode::start_with_storage("127.0.0.1:0", worker_cfg.clone(), storage.clone()).unwrap();
    let mut w1 =
        WorkerNode::start_with_storage("127.0.0.1:0", worker_cfg, storage.clone()).unwrap();
    let addrs = vec![w0.addr(), w1.addr()];

    let rows_k: Vec<i64> = (0..4_000).map(|i| (i * 37) % 1000).collect();
    let rows_v: Vec<i64> = (0..4_000).collect();
    let batch = i64_batch(&rows_k, &rows_v);
    let schema = (*batch.schema).clone();
    let table: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), vec![batch]));
    let mut catalog = HashMap::new();
    catalog.insert("t".to_owned(), table);

    // Plan with ORDER BY (exercises sampled parallel range sort entry point under
    // ObjectStore/Auto).
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        exprs: vec![
            SortExpr {
                expr: col("k"),
                asc: true,
                nulls_first: false,
            },
            SortExpr {
                expr: col("v"),
                asc: true,
                nulls_first: false,
            },
        ],
    };

    let local_cfg = ExecutionConfig::default().with_execution_mode(ExecutionMode::Local);
    let (expected_batches, _) = Coordinator::execute(&plan, &local_cfg, &catalog).unwrap();
    let expected = collect_i64_pairs(&expected_batches);

    // 1. Run under ObjectStore so cleanup runs on drop and hits simulated S3 503 twice.
    let mut obj_cfg =
        ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    obj_cfg.shuffle_mode = ShuffleMode::ObjectStore;
    obj_cfg.shuffle_uri = Some("s3://mock-bucket/shuffle".to_owned());
    obj_cfg.stage_execution_mode = StageExecutionMode::Batch;
    let host = GlobalContext::isolated().build();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let coord = Coordinator::with_sink_runtime_for_host(
        Arc::clone(&host),
        storage.clone() as Arc<dyn SinkRuntime>,
    );
    let (obj_batches, _) = coord.execute_plan(&plan, &obj_cfg, &catalog).unwrap();
    assert_eq!(collect_i64_pairs(&obj_batches), expected);

    // First cleanup failed with 503 -> must be queued in PendingGC (`pending_shuffle_cleanups >=
    // 1`).
    let exec_ctx = DistributedGlobalContext::of(&host);
    assert!(
        exec_ctx.pending_shuffle_cleanups() >= 1,
        "failed S3 cleanup must enqueue into background reconcile_cleanup"
    );
    // Second attempt still hits 503 -> stays pending.
    let _ = exec_ctx.reconcile_shuffle_cleanup();
    // Third attempt succeeds -> drains to 0 objects and 0 pending jobs!
    let reconciled = exec_ctx.reconcile_shuffle_cleanup();
    assert!(reconciled >= 1);
    assert_eq!(exec_ctx.pending_shuffle_cleanups(), 0);
    assert_eq!(s3_store.object_count(), 0);

    // 2. Run under ShuffleMode::Auto with shuffle_uri on direct TCP -> exact parity!
    let mut auto_cfg =
        ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    auto_cfg.shuffle_mode = ShuffleMode::Auto;
    auto_cfg.shuffle_uri = Some("s3://mock-bucket/shuffle".to_owned());
    auto_cfg.stage_execution_mode = StageExecutionMode::Auto;
    let (auto_batches, _) = coord.execute_plan(&plan, &auto_cfg, &catalog).unwrap();
    assert_eq!(collect_i64_pairs(&auto_batches), expected);

    w0.stop();
    w1.stop();
}

#[test]
fn g4_coalesce_shuffle_segments_retries_single_group_on_transient_503() {
    let tmp = tempfile::tempdir().unwrap();
    let s3_store = MockObjectShuffleStore::new(0);
    // 4 workers produce 4 segments (writer calls 0..4); call 4 is the first coalesce group write.
    s3_store.inject_writer_failure_at(4);
    let storage: Arc<dyn WorkerStorageProvider> = Arc::new(MockClusterStorage {
        shuffle_store: s3_store.clone(),
        spill_dir: tmp.path().join("spill"),
    });

    let mut workers = Vec::new();
    for _ in 0..4 {
        let cfg = ExecutionConfig {
            memory_limit_bytes: Some(16 * 1024 * 1024),
            ..Default::default()
        };
        workers.push(WorkerNode::start_with_storage("127.0.0.1:0", cfg, storage.clone()).unwrap());
    }
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

    let mut batches = Vec::new();
    for b in 0..4i64 {
        let rows_k: Vec<i64> = (0..256).map(|i| (b * 256 + i) % 64).collect();
        let rows_v: Vec<i64> = (0..256).map(|i| b * 256 + i).collect();
        batches.push(i64_batch(&rows_k, &rows_v));
    }
    let schema = (*batches[0].schema).clone();
    let table: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches));
    let mut catalog = HashMap::new();
    catalog.insert("t".to_owned(), table);

    let plan = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        partitioning: goose_ir::Partitioning::Hash(vec![col("k")], 4),
    };
    let local_cfg = ExecutionConfig::default().with_execution_mode(ExecutionMode::Local);
    let (expected_batches, _) = Coordinator::execute(&plan, &local_cfg, &catalog).unwrap();
    let expected = collect_i64_pairs(&expected_batches);

    let host = GlobalContext::isolated().build();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let before_retries = DistributedGlobalContext::of(&host)
        .shuffle_reservoir_snapshot()
        .coalesce_retries_total;
    let mut cfg = ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: addrs,
    });
    cfg.aqe_enabled = false;
    cfg.shuffle_mode = ShuffleMode::ObjectStore;
    cfg.shuffle_uri = Some("s3://mock-bucket/shuffle-coalesce".to_owned());
    cfg.stage_execution_mode = StageExecutionMode::Batch;
    cfg.object_store_coalesce_min_producers = 4;
    cfg.object_store_coalesce_max_cell_bytes = u64::MAX;

    let coord =
        Coordinator::with_sink_runtime_for_host(Arc::clone(&host), storage as Arc<dyn SinkRuntime>);
    let (actual_batches, _) = coord.execute_plan(&plan, &cfg, &catalog).unwrap();
    assert_eq!(collect_i64_pairs(&actual_batches), expected);

    let after_retries = DistributedGlobalContext::of(&host)
        .shuffle_reservoir_snapshot()
        .coalesce_retries_total;
    assert!(
        after_retries > before_retries,
        "expected CoalesceShuffleSegments single-group retry to increment coalesce_retries_total"
    );
    assert_eq!(s3_store.object_count(), 0);

    for mut w in workers {
        w.stop();
    }
}

/// Deterministic PRNG for randomized ShuffleReservoirCore Lean trace fuzzing.
struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

fn collect_shuffle_lean_traces() -> (NamedTraceList, NamedTraceList) {
    let mut valid = Vec::new();

    // 1. Dual-watermark hysteresis (65% open -> 45% close).
    {
        let cfg = ShuffleReservoirConfig::with_limits(100, 80, 2, 2);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        core.produce(30);
        core.produce(34);
        core.produce(6); // 70 >= 65 -> gateOpened
        core.dispatch_drain(15, false);
        core.dispatch_drain(15, false);
        core.complete_local(15, true); // 55 > 45 -> stays open
        core.complete_local(15, true); // 40 <= 45 -> gateClosed
        core.consume_hot(40);
        core.finish_or_cancel_job(true, true);
        let frames = core.take_trace();
        valid.push((
            "01_dual_watermark_hysteresis.jsonl",
            export_shuffle_trace_jsonl(&init, &frames),
        ));
    }

    // 2. Local slot saturation -> work-conserving S3 overflow -> all-full backpressure.
    {
        let cfg = ShuffleReservoirConfig::with_limits(100, 80, 1, 2);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        core.produce(75);
        core.dispatch_drain(20, false); // local slot 0
        core.dispatch_drain(20, false); // local full -> S3 slot 0
        core.dispatch_drain(20, false); // S3 slot 1
        core.dispatch_drain(10, false); // all full -> backpressure
        core.produce(30); // > 100 -> backpressure
        core.complete_s3(20, true);
        core.complete_local(20, true);
        core.complete_s3(20, true);
        core.finish_or_cancel_job(true, true);
        let frames = core.take_trace();
        valid.push((
            "02_local_slot_saturation_s3_overflow.jsonl",
            export_shuffle_trace_jsonl(&init, &frames),
        ));
    }

    // 3. Local disk 80% cap & ENOSPC failover to S3.
    {
        let cfg = ShuffleReservoirConfig::with_limits(100, 25, 2, 2);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        core.produce(80);
        core.dispatch_drain(20, false); // local
        core.dispatch_drain(20, false); // 20 + 20 > 25 diskCap -> S3
        core.complete_local(20, false); // ENOSPC -> localFailedFallback
        core.dispatch_drain(20, false); // local unhealthy -> S3
        core.complete_s3(20, true);
        core.complete_s3(20, true);
        core.finish_or_cancel_job(true, true);
        let frames = core.take_trace();
        valid.push((
            "03_disk_80pct_and_enospc_failover.jsonl",
            export_shuffle_trace_jsonl(&init, &frames),
        ));
    }

    // 4. Roster reachability + tunnel stage remote-only zero replay + local kill replay.
    {
        let cfg = ShuffleReservoirConfig::with_limits(100, 80, 1, 2);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        // Tunnel stage emits remote-only -> kill incurs 0 replays.
        core.set_topology(false);
        core.admit_consumer(true);
        core.produce(70);
        core.dispatch_drain(30, false); // tunnel -> S3
        core.complete_s3(30, true);
        core.worker_kill(true); // remoteZeroReplay
        core.finish_or_cancel_job(true, true);
        // Back to direct topology with local blocks -> tunnel consumer rejected, kill bumps
        // attempt.
        core.set_topology(true);
        let cfg2 = ShuffleReservoirConfig::with_limits(100, 80, 1, 2);
        let mut core2 = ShuffleReservoirCore::new(cfg2, true, true, true);
        let init2 = core2.snapshot();
        core2.enable_trace();
        core2.produce(70);
        core2.dispatch_drain(25, false);
        core2.complete_local(25, true);
        core2.admit_consumer(true); // rejected!
        core2.worker_kill(true); // replayedLocal, attempt++
        core2.finish_or_cancel_job(true, true);
        let frames1 = core.take_trace();
        let frames2 = core2.take_trace();
        valid.push((
            "04_tunnel_remote_zero_replay.jsonl",
            export_shuffle_trace_jsonl(&init, &frames1),
        ));
        valid.push((
            "05_local_rejects_tunnel_and_replays.jsonl",
            export_shuffle_trace_jsonl(&init2, &frames2),
        ));
    }

    // 5. S3 503 deferred PendingGC + multi-step reconcile_cleanup -> zero leak.
    {
        let cfg = ShuffleReservoirConfig::with_limits(100, 80, 1, 2);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        core.produce(70);
        core.dispatch_drain(15, false);
        core.dispatch_drain(20, false);
        core.complete_local(15, true);
        core.complete_s3(20, true);
        core.finish_or_cancel_job(false, false); // both deferred
        core.reconcile_cleanup(true, false); // local cleaned, S3 still 503
        core.reconcile_cleanup(true, true); // S3 cleaned -> gcClean
        let frames = core.take_trace();
        valid.push((
            "06_pending_gc_s3_503_reconcile.jsonl",
            export_shuffle_trace_jsonl(&init, &frames),
        ));
    }

    // 6. Deterministic 120-step randomized fuzz trace ending in zero leak.
    {
        let cfg = ShuffleReservoirConfig::with_limits(120, 96, 2, 3);
        let mut core = ShuffleReservoirCore::new(cfg, true, true, true);
        let init = core.snapshot();
        core.enable_trace();
        let mut rng = XorShift64(0x5EED_510F_F10E_0001);
        let mut inflight_local: Vec<usize> = Vec::new();
        let mut inflight_s3: Vec<usize> = Vec::new();
        for _ in 0..120 {
            match rng.next() % 7 {
                0 | 1 => {
                    let b = ((rng.next() % 25) + 5) as usize;
                    core.produce(b);
                }
                2 | 3 => {
                    if core.draining && core.hot_mem_bytes > 0 {
                        let b = (((rng.next() % 18) + 4) as usize).min(core.hot_mem_bytes);
                        match core.dispatch_drain(b, false) {
                            DrainRoute::Local => inflight_local.push(b),
                            DrainRoute::S3 => inflight_s3.push(b),
                            DrainRoute::Backpressure => {}
                        }
                    }
                }
                4 => {
                    if let Some(b) = inflight_local.pop() {
                        core.complete_local(b, true);
                    }
                }
                5 => {
                    if let Some(b) = inflight_s3.pop() {
                        core.complete_s3(b, true);
                    }
                }
                _ => {
                    if core.hot_mem_bytes > 0 {
                        let b = (((rng.next() % 10) + 1) as usize).min(core.hot_mem_bytes);
                        core.consume_hot(b);
                    }
                }
            }
        }
        while let Some(b) = inflight_local.pop() {
            core.complete_local(b, true);
        }
        while let Some(b) = inflight_s3.pop() {
            core.complete_s3(b, true);
        }
        core.finish_or_cancel_job(true, false);
        core.reconcile_cleanup(true, true);
        let frames = core.take_trace();
        valid.push((
            "07_randomized_reservoir_fuzz.jsonl",
            export_shuffle_trace_jsonl(&init, &frames),
        ));
    }

    // Negative controls: crafted violations that Lean 4 `trace-verifier` MUST reject non-zero.
    let invalid = vec![
        (
            "01_mem_overflow.jsonl",
            concat!(
                "{\"protocol\":\"shuffle\",\"initial\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":false,\"hotMemBytes\":0,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":0,\"drainedSinceOpen\":0,\"localBlocks\":0,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n",
                "{\"event\":{\"produce\":{\"bytes\":101}},\"action\":\"admitted\",\"post\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":true,\"hotMemBytes\":101,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":101,\"drainedSinceOpen\":0,\"localBlocks\":0,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n"
            )
            .to_owned(),
        ),
        (
            "02_premature_gate_close.jsonl",
            concat!(
                "{\"protocol\":\"shuffle\",\"initial\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":false,\"hotMemBytes\":0,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":0,\"drainedSinceOpen\":0,\"localBlocks\":0,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n",
                "{\"event\":{\"produce\":{\"bytes\":70}},\"action\":\"gateOpened\",\"post\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":true,\"hotMemBytes\":70,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":70,\"drainedSinceOpen\":0,\"localBlocks\":0,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n",
                "{\"event\":{\"consumeHot\":{\"bytes\":10}},\"action\":\"gateClosed\",\"post\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":false,\"hotMemBytes\":60,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":70,\"drainedSinceOpen\":10,\"localBlocks\":0,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n"
            )
            .to_owned(),
        ),
        (
            "03_tunnel_on_local_blocks.jsonl",
            concat!(
                "{\"protocol\":\"shuffle\",\"initial\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":false,\"hotMemBytes\":0,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":0,\"drainedSinceOpen\":0,\"localBlocks\":1,\"remoteBlocks\":0,\"consumerHasTunnel\":false,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n",
                "{\"event\":{\"admitConsumer\":{\"isTunnel\":true}},\"action\":\"consumerAdmitted\",\"post\":{\"cfg\":{\"memLimit\":100,\"highWatermark\":65,\"lowWatermark\":45,\"diskCap\":80,\"localSlots\":1,\"s3Slots\":1},\"directTopology\":true,\"localDiskHealthy\":true,\"s3Enabled\":true,\"draining\":false,\"hotMemBytes\":0,\"inflightLocalBytes\":0,\"inflightS3Bytes\":0,\"qLocal\":0,\"qS3\":0,\"localDiskUsed\":0,\"s3CommittedBytes\":0,\"gatePeakMem\":0,\"drainedSinceOpen\":0,\"localBlocks\":1,\"remoteBlocks\":0,\"consumerHasTunnel\":true,\"stageHasTunnel\":false,\"attempt\":1,\"replaysLocal\":0,\"replaysRemoteOnly\":0,\"pendingLocalGc\":0,\"pendingS3Gc\":0}}\n"
            )
            .to_owned(),
        ),
    ];

    (valid, invalid)
}

#[test]
#[ignore = "exports Rust ShuffleReservoir traces for formal/memory-protocol trace-verifier"]
fn dump_rust_shuffle_traces_for_lean_verifier() {
    let out_dir = GlobalContext::current()
        .env_var_os("GOOSE_LEAN_SHUFFLE_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("goose-lean-shuffle-traces"));
    let valid_dir = out_dir.join("valid");
    let invalid_dir = out_dir.join("invalid");
    std::fs::create_dir_all(&valid_dir).unwrap();
    std::fs::create_dir_all(&invalid_dir).unwrap();

    let (valid, invalid) = collect_shuffle_lean_traces();
    for (name, jsonl) in &valid {
        std::fs::write(valid_dir.join(name), jsonl).unwrap();
    }
    for (name, jsonl) in &invalid {
        std::fs::write(invalid_dir.join(name), jsonl).unwrap();
    }
    assert!(valid.len() >= 5);
    assert!(invalid.len() >= 3);
}

#[test]
fn hot_local_admits_up_to_65pct_high_watermark_and_respects_45pct_drain_hysteresis() {
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let limit = 256 * 1024;
    let pool = MemoryPool::new(limit);
    let cfg = ShuffleReservoirConfig::with_limits(limit, u64::MAX, 2, 2);
    assert_eq!(cfg.high_watermark, limit * 65 / 100);
    assert_eq!(cfg.low_watermark, limit * 45 / 100);
    let store = ShufflePartitionStore::with_reservoir_config(pool.clone(), false, cfg);
    let local_spill = FaultyLocalSpillRuntime::new(None);
    let cancelled = Arc::new(AtomicBool::new(false));
    let job_id = 9099;

    let writer = store
        .begin_attempt_with(goose_distributed::partition_store::AttemptSpec {
            job_id,
            attempt_id: 101,
            producer_id: 0,
            num_partitions: 2,
            consume_once: false,
            spill: Some(local_spill),
            overflow_store: None,
            cancelled,
        })
        .unwrap();

    // Pin 40% of the pool (strictly above the old 25% cap, safely below the 65% high watermark).
    let mut pin = goose_exec::MemoryReservation::new(Some(pool.clone()), "pin_40pct");
    pin.try_grow(limit * 40 / 100).unwrap();

    let batch = i64_batch(&(0..128).collect::<Vec<_>>(), &(0..128).collect::<Vec<_>>());
    assert!(
        writer.try_append_local_rows(0, &batch).unwrap(),
        "HotLocal must admit zero-copy batches in the 25%..65% reservoir band"
    );

    // Pin right below high watermark so charging `batch` reaches `>= high_watermark`: HotLocal
    // must reject even at the exact `== high_watermark` boundary (aligned with ShuffleProtocol).
    let batch_charge = {
        let before = pool.reserved_bytes();
        let probe = goose_exec::test_utils::spill_buffer::charge_batch(
            &batch.compact(),
            Some(pool.clone()),
            "probe",
            None,
        )
        .unwrap();
        let delta = pool.reserved_bytes() - before;
        drop(probe);
        delta
    };
    let exact_fill = cfg
        .high_watermark
        .saturating_sub(pool.reserved_bytes())
        .saturating_sub(batch_charge);
    pin.try_grow(exact_fill).unwrap();
    assert!(
        !writer.try_append_local_rows(0, &batch).unwrap(),
        "HotLocal must reject when post-charge reserved_bytes >= 65% high watermark"
    );

    // Release back below 45% low watermark: HotLocal resumes cleanly.
    drop(pin);
    assert!(
        writer.try_append_local_rows(1, &batch).unwrap(),
        "HotLocal must resume once pool drops below 45% low watermark"
    );

    let table = writer.seal().unwrap();
    assert!(table.has_local_chunks);
    assert!(table.partition_bytes[0] > 0);
    assert!(table.partition_bytes[1] > 0);
    store.clear_job(job_id);
    assert_eq!(pool.reserved_bytes(), 0);
    let snap = DistributedGlobalContext::of(store.host()).shuffle_reservoir_snapshot();
    assert_eq!(snap.inflight_local_slots, 0);
    assert_eq!(snap.inflight_s3_slots, 0);
}
