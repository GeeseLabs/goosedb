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

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::MemoryPool;
use goose_exec::distributed::DistributedError;
use goose_exec::distributed::WorkerNode;
use goose_exec::distributed::partition_store::CompactPartitionTable;
use goose_exec::distributed::partition_store::ExchangeDirectory;
use goose_exec::distributed::partition_store::FetchChunkRequest;
use goose_exec::distributed::partition_store::FetchChunkResponse;
use goose_exec::distributed::partition_store::FetchStatus;
use goose_exec::distributed::partition_store::PartitionByteSlice;
use goose_exec::distributed::partition_store::ShufflePartitionStore;
use goose_exec::distributed::protocol::BufReader;
use goose_exec::distributed::protocol::BufWriter;
use goose_exec::distributed::protocol::KeyRange;
use goose_exec::distributed::protocol::RpcLane;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::pull_stream::PullShuffleConfig;
use goose_exec::distributed::pull_stream::PullShuffleStream;
use goose_exec::distributed::pull_stream::ShuffleChunkFetcher;
use goose_exec::distributed::runtime_filter_codec::MAX_RF_WIRE_BYTES;
use goose_exec::distributed::runtime_filter_codec::compact_key_range_for_wire;
use goose_exec::distributed::runtime_filter_codec::decode_bounded_key_range;
use goose_exec::distributed::runtime_filter_codec::encode_bounded_key_range;
use goose_exec::distributed::transport::DataLaneShuffleFetcher;
use goose_exec::distributed::transport::send_control_rpc;
use goose_exec::engine::ExchangeBatchStream;
use goose_io::DiskSpillRuntime;
use goose_io::ObjectStoreSpillRuntime;
use goose_io::QuerySpillAccount;
use goose_io::TieredSpillRuntime;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BloomFilter;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::SpillRuntime;
use goose_vector::WireChunkCompression;

use crate::common::TestDir;
use crate::common::make_batch;

fn test_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ])
}

fn make_rows_batch(start_id: i64, count: usize, tag: &str) -> RowVector {
    let schema = test_schema();
    let ids: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Int64(start_id + i as i64))
        .collect();
    let payloads: Vec<ScalarValue> = (0..count)
        .map(|i| ScalarValue::Utf8(format!("{tag}-{}-payload-data", start_id + i as i64)))
        .collect();
    make_batch(&schema, vec![ids, payloads])
}

fn encode_batch(batch: &RowVector) -> Arc<Vec<u8>> {
    let mut enc = RowVectorChunkEncoder::default();
    enc.try_push(batch).unwrap();
    Arc::new(enc.finish_maybe_compressed(false))
}

fn collect_ids(stream: &dyn ExchangeBatchStream) -> Vec<i64> {
    let mut ids = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let col = &batch.columns[0];
        for row in 0..batch.num_rows {
            if let ScalarValue::Int64(v) = col.get_scalar(row) {
                ids.push(v);
            }
        }
    }
    ids
}

fn local_file_uri(path: &Path) -> String {
    let canonical = path.to_string_lossy().replace('\\', "/");
    if canonical.starts_with('/') {
        format!("file://{canonical}")
    } else {
        format!("file:///{canonical}")
    }
}

struct InMemoryStoreFetcher {
    stores: BTreeMap<String, Arc<ShufflePartitionStore>>,
}

impl ShuffleChunkFetcher for InMemoryStoreFetcher {
    fn fetch_remote(
        &self,
        addr: &str,
        req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, goose_exec::ExecError> {
        let store = self
            .stores
            .get(addr)
            .ok_or_else(|| goose_exec::ExecError::internal(format!("unknown peer {addr}")))?;
        store.fetch_chunks(req).map_err(exn::Exn::new)
    }
}

struct PanicFetcher;

impl ShuffleChunkFetcher for PanicFetcher {
    fn fetch_remote(
        &self,
        addr: &str,
        _req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, goose_exec::ExecError> {
        panic!("unexpected remote fetch to {addr} on local-only bypass path");
    }
}

struct StubLz4Codec;

impl WireChunkCompression for StubLz4Codec {
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
        // Simple deterministic RLE compressor so goose-exec tests verify compressed path
        // without requiring external codec initialization.
        let mut out = Vec::with_capacity(raw.len());
        let mut i = 0;
        while i < raw.len() {
            let b = raw[i];
            let mut run = 1usize;
            while i + run < raw.len() && raw[i + run] == b && run < 255 {
                run += 1;
            }
            out.push(run as u8);
            out.push(b);
            i += run;
        }
        (out.len() < raw.len()).then_some(out)
    }

    fn decompress(
        &self,
        src: &[u8],
        uncompressed_len: usize,
    ) -> exn::Result<Vec<u8>, goose_vector::VectorError> {
        if !src.len().is_multiple_of(2) {
            exn::bail!(goose_vector::VectorError::data_corruption(
                "Invalid RLE stream length"
            ));
        }
        let mut out = Vec::with_capacity(uncompressed_len);
        for pair in src.as_chunks::<2>().0 {
            let run = usize::from(pair[0]);
            if out.len().saturating_add(run) > uncompressed_len {
                exn::bail!(goose_vector::VectorError::data_corruption(
                    "RLE stream exceeds expected length"
                ));
            }
            out.resize(out.len() + run, pair[1]);
        }
        if out.len() != uncompressed_len {
            exn::bail!(goose_vector::VectorError::data_corruption(
                "RLE stream truncated"
            ));
        }
        Ok(out)
    }
}

#[test]
fn compact_directory_roundtrip_and_zero_copy_freeze() {
    let table0 = CompactPartitionTable::local_only(
        101,
        0,
        12_345,
        (0..64).map(|p| (p as u64 + 1) * 1024).collect(),
    );
    let table1 = CompactPartitionTable::local_only(
        102,
        1,
        54_321,
        (0..64).map(|p| (p as u64 + 1) * 2048).collect(),
    );

    let dir = ExchangeDirectory::from_tables(
        77,
        64,
        vec![
            ("10.0.0.1:9001".to_owned(), table0),
            ("10.0.0.2:9001".to_owned(), table1),
        ],
    )
    .unwrap();
    assert_eq!(dir.total_rows(), 66_666);
    assert_eq!(dir.per_partition_bytes()[0], 3072);

    let frozen = dir.freeze();
    let arc_a = frozen.wire_arc();
    let arc_b = frozen.wire_arc();
    assert!(Arc::ptr_eq(&arc_a, &arc_b));
    assert_eq!(frozen.exchange_id(), 77);
    assert_eq!(frozen.num_partitions(), 64);
    assert_eq!(frozen.decode().unwrap(), dir);

    // Truncated bytes must fail as DataCorruption without OOM.
    let truncated = &frozen.as_bytes()[..frozen.as_bytes().len() - 5];
    let err = ExchangeDirectory::decode_bytes(truncated).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn skew_byte_range_slicing_exact_coverage_zero_duplicates_zero_drops() {
    let pool = MemoryPool::new(64 << 20);
    let store0 = ShufflePartitionStore::new(pool.clone(), false);
    let store1 = ShufflePartitionStore::new(pool.clone(), false);
    let cancelled = Arc::new(AtomicBool::new(false));

    let w0 = store0
        .begin_attempt(1, 10, 0, 4, None, cancelled.clone())
        .unwrap();
    let w1 = store1
        .begin_attempt(1, 11, 1, 4, None, cancelled.clone())
        .unwrap();

    let mut expected_ids = Vec::new();
    let mut next_id = 0i64;
    // Skew partition 0 heavily with 40 variable-sized chunks on each producer; keep partitions
    // 1..3 small so only partition 0 crosses the skew threshold.
    for chunk_i in 0..40 {
        let rows0 = 17 + (chunk_i % 13) * 7;
        let b0 = make_rows_batch(next_id, rows0, "p0-skew");
        expected_ids.extend(next_id..next_id + rows0 as i64);
        next_id += rows0 as i64;
        w0.append_wire(0, encode_batch(&b0)).unwrap();
        w0.add_rows(rows0 as u64);

        let rows1 = 23 + (chunk_i % 11) * 5;
        let b1 = make_rows_batch(next_id, rows1, "p1-skew");
        expected_ids.extend(next_id..next_id + rows1 as i64);
        next_id += rows1 as i64;
        w1.append_wire(0, encode_batch(&b1)).unwrap();
        w1.add_rows(rows1 as u64);
    }
    for part in 1..4u16 {
        let b0 = make_rows_batch(next_id, 10, "small-w0");
        expected_ids.extend(next_id..next_id + 10);
        next_id += 10;
        w0.append_wire(part, encode_batch(&b0)).unwrap();
        w0.add_rows(10);

        let b1 = make_rows_batch(next_id, 12, "small-w1");
        expected_ids.extend(next_id..next_id + 12);
        next_id += 12;
        w1.append_wire(part, encode_batch(&b1)).unwrap();
        w1.add_rows(12);
    }

    let t0 = w0.seal().unwrap();
    let t1 = w1.seal().unwrap();
    let dir =
        ExchangeDirectory::from_tables(9, 4, vec![("w0".to_owned(), t0), ("w1".to_owned(), t1)])
            .unwrap();

    // Slice skewed partition 0 across 4 workers at non-chunk-aligned byte boundaries while
    // assigning small partitions 1..4 to workers 1..4.
    let per_worker: Vec<_> = (0u16..4)
        .map(|w| {
            let assigned: &[u16] = if w == 0 {
                &[]
            } else {
                std::slice::from_ref(&w)
            };
            dir.plan_worker_slices_with_skew(assigned, &[(0, w, 4)], u32::from(w), false)
        })
        .collect();
    let skew_slices_total: usize = per_worker
        .iter()
        .flatten()
        .filter(|s| s.partition_id == 0)
        .count();
    assert!(
        skew_slices_total >= 4,
        "expected skewed partition 0 to split into multiple byte ranges, got {skew_slices_total}"
    );

    let fetcher = Arc::new(InMemoryStoreFetcher {
        stores: BTreeMap::from([("w0".to_owned(), store0), ("w1".to_owned(), store1)]),
    });
    let mut actual_ids = Vec::new();
    for worker_slices in per_worker {
        let mut cfg = PullShuffleConfig::for_pool(&pool, 0, false);
        // Force multi-RPC pagination even within a single skew byte slice.
        cfg.max_batch_fetch_bytes = 1500;
        let stream = PullShuffleStream::new(
            1,
            worker_slices,
            pool.clone(),
            fetcher.clone(),
            None,
            cancelled.clone(),
            cfg,
        );
        actual_ids.extend(collect_ids(&stream));
    }

    expected_ids.sort_unstable();
    actual_ids.sort_unstable();
    assert_eq!(actual_ids, expected_ids);
}

#[test]
fn three_tier_backing_hot_nvme_object_and_tiered_overflow() {
    let dir = TestDir::new("pull_shuffle_three_tier");
    let pool = MemoryPool::new(32 << 20);
    let cancelled = Arc::new(AtomicBool::new(false));

    // Tier 1: HotLocal zero-copy bypass (zero wire bytes, zero remote calls).
    {
        let store = ShufflePartitionStore::new(pool.clone(), false);
        let writer = store
            .begin_attempt(10, 1, 0, 2, None, cancelled.clone())
            .unwrap();
        let b0 = make_rows_batch(0, 64, "local0");
        let b1 = make_rows_batch(64, 64, "local1");
        assert!(writer.try_append_local_rows(0, &b0).unwrap());
        assert!(writer.try_append_local_rows(1, &b1).unwrap());
        writer.add_rows(128);
        let table = writer.seal().unwrap();
        assert!(store.job_hot_bytes(10) > 0);

        let ex_dir =
            ExchangeDirectory::from_tables(1, 2, vec![("local".to_owned(), table)]).unwrap();
        let slices = ex_dir.plan_worker_slices(&[0, 1], 0, false);
        let stream = PullShuffleStream::new(
            10,
            slices,
            pool.clone(),
            Arc::new(PanicFetcher),
            Some(("local".to_owned(), store.clone())),
            cancelled.clone(),
            PullShuffleConfig::for_pool(&pool, 0, true),
        );
        let mut ids = collect_ids(&stream);
        ids.sort_unstable();
        assert_eq!(ids, (0..128i64).collect::<Vec<_>>());
        let stats = stream.stats();
        assert_eq!(stats.local_zero_copy_batches, 2);
        assert_eq!(stats.wire_bytes_fetched, 0);
        assert_eq!(stats.remote_fetches, 0);

        // Evict hot wire chunks on another attempt and verify hot memory drops to 0.
        let w_evict = store
            .begin_attempt(11, 2, 0, 1, None, cancelled.clone())
            .unwrap();
        w_evict.append_wire(0, encode_batch(&b0)).unwrap();
        w_evict.seal().unwrap();
        assert!(store.job_hot_bytes(11) > 0);
        let nvme = DiskSpillRuntime::new(dir.path().join("evict_nvme"));
        let evicted = store.evict_hot(11, usize::MAX, &nvme, &cancelled).unwrap();
        assert!(evicted > 0);
        assert_eq!(store.job_hot_bytes(11), 0);
        let resp = store
            .fetch_chunks(FetchChunkRequest {
                job_id: 11,
                exchange_id: 1,
                attempt_id: 2,
                partition_id: 0,
                byte_offset: 0,
                end_offset: u64::MAX,
                max_bytes: 1 << 20,
                wait_ms: 0,
                pipelined: false,
            })
            .unwrap();
        assert_eq!(resp.status, FetchStatus::Eof);
        assert_eq!(resp.chunks.len(), 1);
    }

    // Tier 2 (async local NVMe), Tier 3 (diskless ObjectStore), and Tier 2->3 (Tiered overflow).
    let nvme_rt: Arc<dyn SpillRuntime> =
        Arc::new(DiskSpillRuntime::new(dir.path().join("nvme_spill")));
    let obj_dir = dir.path().join("obj_spill");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let obj_rt: Arc<dyn SpillRuntime> = Arc::new(
        ObjectStoreSpillRuntime::open(
            &local_file_uri(&obj_dir),
            StorageCredentials::default(),
            QuerySpillAccount::new("pull-obj-test", Some(256 << 20)),
        )
        .unwrap(),
    );
    let tiered_local_dir = dir.path().join("tiered_local");
    let tiered_remote_dir = dir.path().join("tiered_remote");
    std::fs::create_dir_all(&tiered_remote_dir).unwrap();
    let tiered_account = QuerySpillAccount::new("pull-tiered-remote", Some(16 << 20));
    let tiered_local = DiskSpillRuntime::new_with_account(
        tiered_local_dir,
        QuerySpillAccount::new("pull-tiered-local", Some(32 * 1024)),
    );
    let tiered_remote = ObjectStoreSpillRuntime::open(
        &local_file_uri(&tiered_remote_dir),
        StorageCredentials::default(),
        tiered_account,
    )
    .unwrap();
    let tiered_rt: Arc<dyn SpillRuntime> = Arc::new(TieredSpillRuntime::new(
        Some(tiered_local),
        Some(tiered_remote),
    ));

    for (case_idx, spill_rt) in [nvme_rt, obj_rt, tiered_rt].into_iter().enumerate() {
        let store = ShufflePartitionStore::new(pool.clone(), true);
        let job_id = 100 + case_idx as u64;
        let writer = store
            .begin_attempt(job_id, 1, 0, 8, Some(spill_rt), cancelled.clone())
            .unwrap();
        let mut expected = Vec::new();
        let mut next_id = 0i64;
        for i in 0..32 {
            let p = (i % 8) as u16;
            let batch = make_rows_batch(next_id, 40, "spilled-tier");
            expected.extend(next_id..next_id + 40);
            next_id += 40;
            let spilled = writer.append_wire(p, encode_batch(&batch)).unwrap();
            assert!(
                spilled > 0,
                "case {case_idx} must write through SpillRuntime"
            );
            writer.add_rows(40);
        }
        let table = writer.seal().unwrap();
        assert_eq!(store.job_hot_bytes(job_id), 0);

        let ex_dir = ExchangeDirectory::from_tables(5, 8, vec![("p0".to_owned(), table)]).unwrap();
        let slices = ex_dir.plan_worker_slices(&(0..8u16).collect::<Vec<_>>(), 0, false);
        let fetcher = Arc::new(InMemoryStoreFetcher {
            stores: BTreeMap::from([("p0".to_owned(), store.clone())]),
        });
        let stream = PullShuffleStream::new(
            job_id,
            slices,
            pool.clone(),
            fetcher,
            None,
            cancelled.clone(),
            PullShuffleConfig::for_pool(&pool, 2, false),
        );
        let mut actual = collect_ids(&stream);
        actual.sort_unstable();
        assert_eq!(actual, expected, "case {case_idx} row parity mismatch");
        store.clear_job(job_id);
    }
}

#[test]
fn pipelined_over_pull_live_streaming_and_abort_wakeup() {
    let pool = MemoryPool::new(16 << 20);
    let store = ShufflePartitionStore::new(pool.clone(), false);
    let cancelled = Arc::new(AtomicBool::new(false));

    let writer = store
        .begin_attempt(20, 1, 0, 1, None, cancelled.clone())
        .unwrap();
    let unsealed_dir = ExchangeDirectory {
        exchange_id: 3,
        num_partitions: 1,
        producer_addrs: vec!["p0".to_owned()],
        entries: vec![
            goose_exec::distributed::partition_store::ProducerPartitionEntry {
                attempt_id: 1,
                producer_id: 0,
                addr_idx: 0,
                total_rows: 0,
                partition_bytes: vec![0],
                has_local_chunks: true,
                remote_extents: Vec::new(),
            },
        ],
    };
    let slices = unsealed_dir.plan_worker_slices(&[0], 0, true);
    let fetcher = Arc::new(InMemoryStoreFetcher {
        stores: BTreeMap::from([("p0".to_owned(), store.clone())]),
    });
    let mut cfg = PullShuffleConfig::for_pool(&pool, 0, true);
    cfg.pipelined_wait_ms = 0;
    let stream = PullShuffleStream::new(
        20,
        slices,
        pool.clone(),
        fetcher.clone(),
        None,
        cancelled.clone(),
        cfg,
    );

    // Before producer writes anything, poll_batch must yield Pending (zero blocking).
    assert!(matches!(stream.poll_batch().unwrap(), Poll::Pending));

    // Producer emits chunk 1 while still running -> consumer sees it immediately!
    writer
        .append_wire(0, encode_batch(&make_rows_batch(0, 10, "pipe1")))
        .unwrap();
    let Poll::Ready(Some(batch1)) = stream.poll_batch().unwrap() else {
        panic!("expected live pipelined chunk 1");
    };
    assert_eq!(batch1.num_rows, 10);

    // No chunk 2 yet -> Pending again.
    assert!(matches!(stream.poll_batch().unwrap(), Poll::Pending));

    // Producer emits chunk 2 and seals -> consumer receives chunk 2 then EOF.
    writer
        .append_wire(0, encode_batch(&make_rows_batch(10, 15, "pipe2")))
        .unwrap();
    writer.seal().unwrap();
    let Poll::Ready(Some(batch2)) = stream.poll_batch().unwrap() else {
        panic!("expected live pipelined chunk 2");
    };
    assert_eq!(batch2.num_rows, 15);
    assert!(matches!(stream.poll_batch().unwrap(), Poll::Ready(None)));

    // Producer abort wakes a waiting pipelined consumer immediately with the exact error.
    let writer_abort = store
        .begin_pipelined_attempt(21, 2, 0, 1, None, cancelled.clone())
        .unwrap();
    let store_for_thread = store.clone();
    // Signal from the blocking fetch itself and freeze its deadline until the producer aborts.
    struct FetchClock(mpsc::Sender<()>);
    impl goose_ir::runtime::Clock for FetchClock {
        fn now_ns(&self) -> u64 {
            let _ = self.0.send(());
            0
        }
    }
    let (waiting, ready) = mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let host = goose_ir::GlobalContext::isolated()
            .monotonic_clock(Arc::new(FetchClock(waiting)))
            .build();
        let _guard = host.enter();
        store_for_thread.fetch_chunks(FetchChunkRequest {
            job_id: 21,
            exchange_id: 4,
            attempt_id: 2,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 65_536,
            wait_ms: 50,
            pipelined: true,
        })
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    writer_abort.abort(DistributedError::internal("synthetic producer boom"));
    let err = waiter.join().unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);
    assert!(err.message.contains("synthetic producer boom"));
}

#[test]
fn dropping_prefetch_interrupts_a_silent_peer() {
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let pool = MemoryPool::new(64 << 20);
    let stream = PullShuffleStream::new(
        1,
        vec![PartitionByteSlice {
            exchange_id: 1,
            attempt_id: 1,
            producer_id: 0,
            producer_addr: peer.local_addr().unwrap().to_string(),
            partition_id: 0,
            start_offset: 0,
            end_offset: 1024,
            remote_block: None,
        }],
        pool.clone(),
        DataLaneShuffleFetcher::new(None, Some(pool.clone())),
        None,
        Arc::default(),
        PullShuffleConfig::for_pool(&pool, 1, false),
    );
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(peer.accept().unwrap().0).unwrap());
    let socket = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(stream);
        done.send(()).unwrap();
    });
    wait.recv_timeout(Duration::from_secs(2))
        .expect("prefetch waited for peer");
    drop(socket);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn pull_stream_enforces_max_inflight_fetch_bytes_with_prefetch() {
    let pool = MemoryPool::new(32 << 20);
    let store = ShufflePartitionStore::new(pool.clone(), false);
    let cancelled = Arc::new(AtomicBool::new(false));
    let writer = store
        .begin_attempt(30, 1, 0, 4, None, cancelled.clone())
        .unwrap();

    let mut expected = Vec::new();
    let mut next_id = 0i64;
    for p in 0..4u16 {
        for _ in 0..12 {
            let b = make_rows_batch(next_id, 64, "bounded");
            expected.extend(next_id..next_id + 64);
            next_id += 64;
            writer.append_wire(p, encode_batch(&b)).unwrap();
        }
    }
    let table = writer.seal().unwrap();
    let dir = ExchangeDirectory::from_tables(8, 4, vec![("p0".to_owned(), table)]).unwrap();
    let slices = dir.plan_worker_slices(&[0, 1, 2, 3], 0, false);

    let max_inflight = 128 * 1024;
    let cfg = PullShuffleConfig {
        max_inflight_fetch_bytes: max_inflight,
        max_batch_fetch_bytes: 32 * 1024,
        prefetch_workers: 3,
        pipelined_wait_ms: 0,
        preserve_order: false,
        pipelined: false,
    };
    let fetcher = Arc::new(InMemoryStoreFetcher {
        stores: BTreeMap::from([("p0".to_owned(), store)]),
    });
    let stream = PullShuffleStream::new(30, slices, pool, fetcher, None, cancelled, cfg);
    let mut actual = collect_ids(&stream);
    actual.sort_unstable();
    assert_eq!(actual, expected);

    let stats = stream.stats();
    assert!(stats.remote_fetches >= 4);
    // Allow at most one oversized chunk slack above cap when chunks slightly cross boundary;
    // with 64-row chunks (~2 KiB), peak must stay well within `max_inflight + 32 KiB`.
    assert!(
        stats.peak_inflight_bytes <= max_inflight + 32 * 1024,
        "peak inflight {} exceeded budget {}",
        stats.peak_inflight_bytes,
        max_inflight
    );
}

#[test]
fn real_multi_worker_tcp_pull_shuffle_and_control_lane_isolation() {
    let dir = TestDir::new("pull_shuffle_tcp_isolation");
    let mut w0 = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let mut w1 = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr0 = w0.addr();
    let addr1 = w1.addr();

    let job_id = 9001u64;
    let cancelled = Arc::new(AtomicBool::new(false));
    let nvme = Arc::new(DiskSpillRuntime::new(dir.path().join("w1_nvme")));

    // Worker 0 publishes hot + local rows; Worker 1 spills through DiskSpillRuntime.
    let writer0 = w0
        .partition_store()
        .begin_attempt(job_id, 1, 0, 2, None, cancelled.clone())
        .unwrap();
    let writer1 = w1
        .partition_store()
        .begin_attempt(job_id, 2, 1, 2, Some(nvme), cancelled.clone())
        .unwrap();

    let mut expected = Vec::new();
    let mut next_id = 0i64;
    for i in 0..16 {
        let p = (i % 2) as u16;
        let b0 = make_rows_batch(next_id, 50, "tcp-w0");
        expected.extend(next_id..next_id + 50);
        next_id += 50;
        writer0.try_append_local_rows(p, &b0).unwrap();

        let b1 = make_rows_batch(next_id, 50, "tcp-w1");
        expected.extend(next_id..next_id + 50);
        next_id += 50;
        writer1.append_wire(p, encode_batch(&b1)).unwrap();
    }
    let t0 = writer0.seal().unwrap();
    let t1 = writer1.seal().unwrap();

    let ex_dir =
        ExchangeDirectory::from_tables(42, 2, vec![(addr0.clone(), t0), (addr1.clone(), t1)])
            .unwrap();
    let slices = ex_dir.plan_worker_slices(&[0, 1], 0, false);

    // Consumer running on worker 0 reads worker 0 locally zero-copy and worker 1 over real TCP
    // `RpcLane::Data` (`OpenDataChannel` -> `DataFetchServer`).
    let pool = MemoryPool::new(32 << 20);
    let fetcher = DataLaneShuffleFetcher::new(None, Some(pool.clone()));
    let stream = PullShuffleStream::new(
        job_id,
        slices,
        pool.clone(),
        fetcher,
        Some((addr0.clone(), w0.partition_store())),
        cancelled.clone(),
        PullShuffleConfig::for_pool(&pool, 2, false),
    );
    let mut actual = collect_ids(&stream);
    actual.sort_unstable();
    assert_eq!(actual, expected);
    assert!(stream.stats().remote_fetches >= 1);
    assert!(stream.stats().local_zero_copy_batches >= 1);

    // Control-plane vs Data-plane physical isolation proof:
    // Hold 4 concurrent `Data` lane sockets waiting on an unsealed partition while sending
    // 20 `Ping` RPCs on `RpcLane::Control`. Every `Ping` must succeed immediately on its own
    // control lane without ever queueing behind the blocked `DataFetchServer` workers.
    let unsealed_writer = w1
        .partition_store()
        .begin_attempt(job_id + 1, 99, 1, 1, None, cancelled.clone())
        .unwrap();
    let data_done = Arc::new(AtomicUsize::new(0));
    let mut data_threads = Vec::new();
    for _ in 0..4 {
        let target = addr1.clone();
        let done = Arc::clone(&data_done);
        data_threads.push(std::thread::spawn(move || {
            let f = DataLaneShuffleFetcher::new(None, None);
            let resp = f
                .fetch_remote(
                    &target,
                    FetchChunkRequest {
                        job_id: job_id + 1,
                        exchange_id: 99,
                        attempt_id: 99,
                        partition_id: 0,
                        byte_offset: 0,
                        end_offset: u64::MAX,
                        max_bytes: 65_536,
                        wait_ms: 40,
                        pipelined: true,
                    },
                )
                .unwrap();
            assert_eq!(resp.status, FetchStatus::Pending);
            done.fetch_add(1, Ordering::Release);
        }));
    }
    // Fire control-plane Ping RPCs concurrently with the blocked data-lane fetches.
    for _ in 0..20 {
        let ping = WireMessage::ping();
        assert_eq!(ping.lane(), RpcLane::Control);
        let reply = send_control_rpc(&addr1, &ping).unwrap();
        assert!(matches!(reply, WireMessage::Pong { .. }));
    }
    for h in data_threads {
        h.join().unwrap();
    }
    assert_eq!(data_done.load(Ordering::Acquire), 4);
    unsealed_writer.seal().unwrap();

    // ClearJob on Control lane clears partition_store state on the worker.
    let _ = send_control_rpc(&addr0, &WireMessage::ClearJob { job_id }).unwrap();
    assert_eq!(w0.partition_store().job_hot_bytes(job_id), 0);

    w0.stop();
    w1.stop();
}

#[test]
fn bounded_runtime_filter_folding_compression_and_memory_charging() {
    goose_vector::install_wire_chunk_compression(Arc::new(StubLz4Codec));

    // 1. Oversized Bloom (16384 words = 128 KiB) folded to 8 KiB (1024 words) must have ZERO false
    //    negatives across all inserted keys.
    let mut bloom = KeyRange::with_words(vec![0u64; 16_384], true);
    let keys: Vec<i64> = (0..500).map(|i| i * 100_003 - 50_000).collect();
    for &k in &keys {
        bloom.insert_key(k, None);
    }
    let folded = compact_key_range_for_wire(&bloom, 8 * 1024);
    assert!(folded.is_bloom());
    assert_eq!(folded.words().len(), 1024);
    assert_eq!(
        (folded.min, folded.max, folded.mask),
        (bloom.min, bloom.max, bloom.mask)
    );
    let bf = BloomFilter::from_blocks(Arc::new(folded.words().to_vec()));
    for &k in &keys {
        assert!(
            bf.might_contain_hash(goose_ir::hash::hash_u64(k as u64)),
            "folded bloom had false negative for key {k}"
        );
    }

    // 2. Oversized exact ring converts to bounded Bloom with ZERO false negatives.
    let mut exact = KeyRange::with_words(vec![0u64; 2048], false);
    let exact_keys: Vec<i64> = (0..300).map(|i| i * 37).collect();
    for &k in &exact_keys {
        exact.insert_key(k, None);
    }
    assert!(!exact.is_bloom());
    let converted = compact_key_range_for_wire(&exact, 2 * 1024);
    assert!(converted.is_bloom());
    assert_eq!(converted.words().len(), 256);
    let bf2 = BloomFilter::from_blocks(Arc::new(converted.words().to_vec()));
    for &k in &exact_keys {
        assert!(bf2.might_contain_hash(goose_ir::hash::hash_u64(k as u64)));
    }

    // 3. Saturated Bloom (>50% bits set) degrades cleanly to MinMax + 64-bit mask.
    let mut saturated = KeyRange::with_words(vec![u64::MAX; 1024], true);
    saturated.min = 1;
    saturated.max = 1_000_000;
    saturated.mask = u64::MAX;
    let degraded = compact_key_range_for_wire(&saturated, 1024);
    assert!(!degraded.is_bloom());
    assert!(degraded.words().is_empty());
    assert_eq!(
        (degraded.min, degraded.max, degraded.mask),
        (1, 1_000_000, u64::MAX)
    );

    // 4. Wire encode/decode uses LZ4 compression for sparse >= 4 KiB Bloom and enforces strict
    //    MemoryPool charging on decode.
    let mut w = BufWriter::new();
    encode_bounded_key_range(&bloom, 16 * 1024, &mut w);
    assert!(
        w.buf.len() < 16 * 1024,
        "expected sparse Bloom to compress below 16 KiB, got {}",
        w.buf.len()
    );

    let ok_pool = MemoryPool::new(1 << 20);
    let mut r = BufReader::new(&w.buf);
    let (decoded, res) =
        decode_bounded_key_range(&mut r, MAX_RF_WIRE_BYTES, Some(&ok_pool)).unwrap();
    assert_eq!(r.remaining(), 0);
    assert_eq!(res.bytes(), decoded.words().len() * 8);
    let bf3 = BloomFilter::from_blocks(Arc::new(decoded.words().to_vec()));
    for &k in &keys {
        assert!(bf3.might_contain_hash(goose_ir::hash::hash_u64(k as u64)));
    }

    // Tight pool rejects allocation with MemoryLimitExceeded before allocating ring!
    let tiny_pool = MemoryPool::new(1024);
    let mut r_tight = BufReader::new(&w.buf);
    let err =
        decode_bounded_key_range(&mut r_tight, MAX_RF_WIRE_BYTES, Some(&tiny_pool)).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
}

#[test]
fn batched_tcp_pull_coalesces_64_buckets_into_single_rpc_and_preserves_order() {
    let producer = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr = producer.addr();
    let job_id = 9102u64;
    let cancelled = Arc::new(AtomicBool::new(false));
    let pool = MemoryPool::new(64 * 1024 * 1024);

    // 1. 64 small buckets from one producer must coalesce into ONE FetchShuffleBatch RPC.
    let writer = producer
        .partition_store()
        .begin_attempt(job_id, 701, 0, 64, None, Arc::clone(&cancelled))
        .unwrap();
    let mut expected_unordered = Vec::new();
    for p in 0..64u16 {
        if p % 7 == 0 {
            continue; // leave some buckets empty to exercise sparse directories
        }
        let id = i64::from(p) * 100;
        let b = make_rows_batch(id, 4, "batch64");
        expected_unordered.extend(id..id + 4);
        writer.append_wire(p, encode_batch(&b)).unwrap();
    }
    let table = writer.seal().unwrap();
    let dir = ExchangeDirectory::from_tables(1, 64, vec![(addr.clone(), table)]).unwrap();
    let all_buckets: Vec<u16> = (0..64).collect();
    let slices = dir.plan_worker_slices(&all_buckets, 0, false);

    let fetcher = DataLaneShuffleFetcher::new(None, Some(Arc::clone(&pool)));
    let cfg = PullShuffleConfig::for_pool(&pool, 4, false);
    let stream = PullShuffleStream::new(
        job_id,
        slices,
        Arc::clone(&pool),
        fetcher.clone(),
        None,
        Arc::clone(&cancelled),
        cfg,
    );
    let first = stream.next_batch().unwrap().unwrap();
    // The remaining slices pin exactly one reply, including status and length fields.
    let payload = stream.stats().wire_bytes_fetched as usize;
    let retained = pool.reserved_bytes();
    assert!(
        retained >= payload && retained <= payload + 5 + 64 * 17,
        "{retained} for {payload}"
    );
    let mut got = collect_ids(&stream);
    got.extend((0..first.num_rows).map(|row| {
        let ScalarValue::Int64(id) = first.column(0).get_scalar(row) else {
            panic!("expected id")
        };
        id
    }));
    assert_eq!(pool.reserved_bytes(), 0);
    got.sort_unstable();
    assert_eq!(got, expected_unordered);
    assert_eq!(
        stream.stats().remote_fetches,
        1,
        "expected 64 small buckets from 1 producer to coalesce into 1 batched RPC, got {:?}",
        stream.stats()
    );

    // 2. Strict `preserve_order = true` with small batch budget across multi-chunk buckets must
    //    preserve exact slice order even when the server stops mid-batch on `MoreData`.
    let ordered_writer = producer
        .partition_store()
        .begin_attempt(job_id, 702, 0, 16, None, Arc::clone(&cancelled))
        .unwrap();
    let mut expected_ordered = Vec::new();
    let mut next_id = 10_000i64;
    for p in 0..16u16 {
        for _ in 0..4 {
            let b = make_rows_batch(next_id, 32, "ordered_batch");
            expected_ordered.extend(next_id..next_id + 32);
            next_id += 32;
            ordered_writer.append_wire(p, encode_batch(&b)).unwrap();
        }
    }
    let ordered_table = ordered_writer.seal().unwrap();
    let ordered_dir =
        ExchangeDirectory::from_tables(2, 16, vec![(addr.clone(), ordered_table)]).unwrap();
    let ordered_slices = ordered_dir.plan_worker_slices(&(0..16).collect::<Vec<_>>(), 0, false);
    let ordered_cfg = PullShuffleConfig {
        max_inflight_fetch_bytes: 256 * 1024,
        max_batch_fetch_bytes: 6 * 1024, // forces multiple mid-batch stops on MoreData
        prefetch_workers: 0,
        pipelined_wait_ms: 0,
        preserve_order: true,
        pipelined: false,
    };
    let ordered_stream = PullShuffleStream::new(
        job_id,
        ordered_slices,
        Arc::clone(&pool),
        fetcher,
        None,
        cancelled,
        ordered_cfg,
    );
    let got_ordered = collect_ids(&ordered_stream);
    assert_eq!(got_ordered, expected_ordered);
    assert!(
        ordered_stream.stats().remote_fetches < 16 * 4,
        "expected ordered batching to reduce RPC count, got {:?}",
        ordered_stream.stats()
    );

    drop(producer);
}

#[test]
fn large_bloom_above_4mib_roundtrips_without_4mib_folding_or_saturation() {
    goose_vector::install_wire_chunk_compression(Arc::new(StubLz4Codec));
    const {
        assert!(MAX_RF_WIRE_BYTES > 4 * 1024 * 1024);
    }

    // Build an 8 MiB blocked Bloom (1 << 20 words = 67.1M bits) with 8M keys (~38% bit density):
    // folding down to 4 MiB pushes density >60% (>50% threshold) and drops the Bloom, whereas
    // encoding under MAX_RF_WIRE_BYTES preserves all 8 MiB intact with zero false negatives.
    let words_len = 1usize << 20;
    let mut bloom = KeyRange::with_words(vec![0u64; words_len], true);
    let total_keys = 8_000_000i64;
    for k in 0..total_keys {
        bloom.insert_key(k.wrapping_mul(37), None);
    }

    // Confirm a 4 MiB clamp would have saturated and dropped this Bloom.
    let crushed = compact_key_range_for_wire(&bloom, 4 * 1024 * 1024);
    assert!(
        !crushed.is_bloom() && crushed.words().is_empty(),
        "expected 4 MiB clamp to saturate and drop an 8 MiB / 8M-key Bloom"
    );

    let mut w = BufWriter::new();
    encode_bounded_key_range(&bloom, MAX_RF_WIRE_BYTES, &mut w);
    let pool = MemoryPool::new(64 * 1024 * 1024);
    let mut r = BufReader::new(&w.buf);
    let (decoded, res) = decode_bounded_key_range(&mut r, MAX_RF_WIRE_BYTES, Some(&pool)).unwrap();
    assert_eq!(r.remaining(), 0);
    assert!(decoded.is_bloom());
    assert_eq!(decoded.words().len(), words_len);
    assert_eq!(res.bytes(), words_len * 8);

    let bf = BloomFilter::from_blocks(Arc::new(decoded.words().to_vec()));
    for k in (0..total_keys).step_by(997) {
        assert!(
            bf.might_contain_hash(goose_ir::hash::hash_u64(k.wrapping_mul(37) as u64)),
            "decoded 8 MiB Bloom had false negative for key index {k}"
        );
    }
}

#[test]
fn plan_worker_slices_with_skew_balances_coarse_multi_producer_chunks() {
    let pool = MemoryPool::new(32 << 20);
    let cancelled = Arc::new(AtomicBool::new(false));

    // Case 1: 3 producers each emitting 2 uneven chunks (25% + 75%) on hot partition 0.
    // Per-producer slicing into k=3 ranges places both chunk start offsets < total/3 on every
    // producer, collapsing 100% of rows onto worker 0; producer-aware LPT skew slicing must
    // spread chunks across all 3 workers with exact zero-duplicate / zero-drop parity.
    // Case 2: 3 producers each emitting a single chunk on hot partition 0.
    // Case 3: 1 oversized producer alongside 2 small producers across 3 workers.
    // Case 4: 1 producer emitting 6 chunks on hot partition 0.
    let cases: &[(&str, &[&[usize]], u16)] = &[
        (
            "three_producers_two_uneven_chunks",
            &[&[200, 600], &[200, 600], &[180, 540]],
            3,
        ),
        (
            "three_producers_single_chunk_each",
            &[&[500], &[500], &[500]],
            3,
        ),
        (
            "one_heavy_producer_among_three",
            &[&[100], &[100], &[200, 200, 200, 200, 200, 200]],
            3,
        ),
        ("single_producer_six_chunks", &[&[200; 6]], 3),
    ];

    for (case_idx, &(label, producer_chunks, k)) in cases.iter().enumerate() {
        let job_id = 900 + case_idx as u64;
        let mut stores = BTreeMap::new();
        let mut tables = Vec::new();
        let mut expected_ids = Vec::new();
        let mut next_id = 0i64;

        for (p_idx, chunk_sizes) in producer_chunks.iter().enumerate() {
            let store = ShufflePartitionStore::new(pool.clone(), false);
            let writer = store
                .begin_attempt(
                    job_id,
                    100 + p_idx as u64,
                    p_idx as u32,
                    2,
                    None,
                    cancelled.clone(),
                )
                .unwrap();
            for &rows in *chunk_sizes {
                let batch = make_rows_batch(next_id, rows, label);
                expected_ids.extend(next_id..next_id + rows as i64);
                next_id += rows as i64;
                writer.append_wire(0, encode_batch(&batch)).unwrap();
                writer.add_rows(rows as u64);
            }
            let addr = format!("p{p_idx}");
            tables.push((addr.clone(), writer.seal().unwrap()));
            stores.insert(addr, store);
        }

        let dir = ExchangeDirectory::from_tables(job_id, 2, tables).unwrap();
        let fetcher = Arc::new(InMemoryStoreFetcher { stores });

        let mut actual_ids = Vec::new();
        let mut per_worker_counts = Vec::new();
        for w in 0..k {
            let slices = dir.plan_worker_slices_with_skew(&[], &[(0, w, k)], u32::from(w), false);
            let cfg = PullShuffleConfig::for_pool(&pool, 0, false);
            let stream = PullShuffleStream::new(
                job_id,
                slices,
                pool.clone(),
                fetcher.clone(),
                None,
                cancelled.clone(),
                cfg,
            );
            let ids = collect_ids(&stream);
            per_worker_counts.push(ids.len());
            actual_ids.extend(ids);
        }

        expected_ids.sort_unstable();
        actual_ids.sort_unstable();
        assert_eq!(actual_ids, expected_ids, "{label}: row parity mismatch");
        assert!(
            per_worker_counts.iter().all(|&c| c > 0),
            "{label}: expected every skew-split worker to receive rows, got {per_worker_counts:?}"
        );
    }
}
