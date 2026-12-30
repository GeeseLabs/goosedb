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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_distributed::test_utils::ext::*;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_vector::RowVector;
use parking_lot::Mutex;

use super::committed::*;
use super::*;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::engine::ExchangeBatchStream;

mod manifest_tests {
    use super::*;
    #[test]
    fn skew_slices_continue_across_selected_attempts_and_reopen_identically() {
        let mut spec = IncomingExchangeSpec {
            exchange_id: 6,
            total_buckets: 3,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![],
            committed: vec![
                ChunkRun {
                    attempt: 20,
                    fragment: 0,
                    bucket: 2,
                    count: 2,
                },
                ChunkRun {
                    attempt: 27,
                    fragment: 1,
                    bucket: 2,
                    count: 6,
                },
            ],
            pull_directory: None,
            pipelined: false,
            membership_facts: None,
        };
        for _ in 0..2 {
            assert_eq!(
                committed_chunks(&spec)
                    .map(|(r, n)| (r.attempt, n))
                    .collect::<Vec<_>>(),
                vec![(20, 1), (27, 2), (27, 5)]
            );
        }
        spec.committed.clear();
        assert_eq!(committed_chunks(&spec).count(), 0);
    }

    #[test]
    fn rotated_committed_chunks_preserve_skew_slices_and_spread_producers() {
        let spec = IncomingExchangeSpec {
            exchange_id: 9,
            total_buckets: 4,
            is_broadcast: false,
            assigned_buckets: vec![],
            skew_slices: vec![crate::distributed::protocol::SkewChunkSlice {
                bucket_id: 2,
                chunk_offset: 1,
                chunk_stride: 3,
            }],
            producer_addrs: vec![
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                "127.0.0.1:3".into(),
                "127.0.0.1:4".into(),
            ],
            committed: (0..4u32)
                .map(|fragment| ChunkRun {
                    attempt: 10 + u64::from(fragment),
                    fragment,
                    bucket: 2,
                    count: 3,
                })
                .collect(),
            pull_directory: None,
            pipelined: false,
            membership_facts: None,
        };
        let canonical: std::collections::BTreeSet<_> = committed_chunks_rotated(&spec, 0)
            .map(|(r, seq)| (r.fragment, seq))
            .collect();
        for worker_id in 0..4u32 {
            let items: Vec<_> = committed_chunks_rotated(&spec, worker_id)
                .map(|(r, seq)| (r.fragment, seq))
                .collect();
            assert_eq!(items[0].0, worker_id);
            let set: std::collections::BTreeSet<_> = items.into_iter().collect();
            assert_eq!(set, canonical);
        }
    }
}

mod replay_tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn committed_object_replay_reads_near_frames_once() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::new_constant(ScalarValue::Int64(1), rows)],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };
        let run = ChunkRun {
            attempt: 10,
            fragment: 0,
            bucket: 0,
            count: 3,
        };
        let mut writer = Publisher::open(&store, 7, 10, 0, 2, &pool).unwrap();
        for seq in 0..3 {
            writer.append(0, seq, frame(1 + seq as usize)).unwrap();
        }
        writer.finish().unwrap().publish(vec![42]).unwrap();
        let segment = Segment::open(&store, 7, run, &pool).unwrap();
        let chunks = (0u64..3).map(move |seq| (run, seq));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                host: Arc::clone(&host),
                peers: HashMap::new(),
                pool: pool.clone(),
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource {
                    segments: HashMap::from([((10, 0), segment)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };
        // An earlier read retains the remaining window. Failing to acquire the
        // next frame's charge must leave that frame available for the retry.
        let mut occupied = MemoryReservation::new(Some(pool.clone()), "Earlier read");
        occupied.try_grow(pool.available_bytes()).unwrap();
        {
            let mut cursor = stream.inner.cursor.lock();
            cursor.in_flight = 1;
            assert!(
                stream
                    .inner
                    .source
                    .claim(&mut cursor, &pool)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(cursor.chunks.peek().unwrap().1, 0);
            cursor.in_flight = 0;
        }
        drop(occupied);
        let before = io.shuffle_metrics.snapshot();
        for count in 1..=3 {
            assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, count);
        }
        assert!(stream.next_batch().unwrap().is_none());
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 2);
        assert_eq!(after.get_requests - before.get_requests, 1);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(7).unwrap();
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn committed_object_store_offset_ordering_and_prefetch_coalesces_contiguous_buckets() {
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io.clone());
        let _host = host.enter();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(128 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val, rows| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::new_constant(ScalarValue::Int64(val), rows)],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        // Two producers each flush 4 buckets in order (0, 1, 2, 3) across 4 flushes.
        // Worker 0 owns contiguous buckets 0 and 1, separated from the next flush by
        // large (>64 KiB) payloads in buckets 2 and 3.
        let mut committed = Vec::new();
        let mut segments = HashMap::new();
        for frag in 0u32..2 {
            let attempt = 20 + u64::from(frag);
            let mut writer = Publisher::open(&store, 8, attempt, frag as usize, 4, &pool).unwrap();
            for seq in 0u64..4 {
                writer
                    .append(0, seq, frame((frag * 100 + seq as u32) as i64, 2))
                    .unwrap();
                writer
                    .append(1, seq, frame((frag * 100 + 50 + seq as u32) as i64, 3))
                    .unwrap();
                writer.append(2, seq, vec![0u8; 40 << 10]).unwrap();
                writer.append(3, seq, vec![0u8; 40 << 10]).unwrap();
            }
            writer.finish().unwrap().publish(vec![1]).unwrap();
            for b in 0u16..2 {
                committed.push(ChunkRun {
                    attempt,
                    fragment: frag,
                    bucket: b,
                    count: 4,
                });
            }
            let seg = Segment::open(&store, 8, committed[committed.len() - 1], &pool).unwrap();
            segments.insert((attempt, frag), seg);
        }

        let spec = IncomingExchangeSpec {
            exchange_id: 1,
            is_broadcast: false,
            total_buckets: 4,
            assigned_buckets: vec![0, 1],
            skew_slices: vec![],
            committed,
            producer_addrs: vec!["w0".into(), "w1".into()],
            pull_directory: None,
            pipelined: false,
            membership_facts: None,
        };
        let chunks = committed_chunks_for_store(&spec, 0, &segments);
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                host: Arc::clone(&host),
                peers: HashMap::new(),
                pool: pool.clone(),
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: chunks.peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        let before = io.shuffle_metrics.snapshot();
        let mut total_rows = 0usize;
        let mut batch_count = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            total_rows += batch.num_rows;
            batch_count += 1;
        }
        let after = io.shuffle_metrics.snapshot();
        assert_eq!(batch_count, 16);
        assert_eq!(total_rows, 2 * 4 * (2 + 3));
        // Each flush's bucket 0 and bucket 1 are contiguous (0-byte gap) -> 8 coalesced ranges!
        assert_eq!(after.coalesced_ranges - before.coalesced_ranges, 8);
        assert_eq!(after.get_requests - before.get_requests, 8);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(8).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_memory_pressure_does_not_fail_stream() {
        use std::sync::Arc;

        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::ShuffleStore;
        use goose_vector::Vector;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let write_pool = MemoryPool::unbounded();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let frame = |val| {
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::new_constant(ScalarValue::Int64(val), 4)],
            )
            .unwrap();
            goose_vector::encode_row_vector_chunk(&[batch])
        };

        let mut writer = Publisher::open(&store, 9, 30, 0, 1, &write_pool).unwrap();
        for seq in 0u64..4 {
            writer.append(0, seq, frame(seq as i64)).unwrap();
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let run = ChunkRun {
            attempt: 30,
            fragment: 0,
            bucket: 0,
            count: 4,
        };
        let pool = MemoryPool::new(4 << 20);
        let seg = Segment::open(&store, 9, run, &pool).unwrap();
        let mut segments = HashMap::new();
        segments.insert((30, 0), seg);

        // Hold almost the entire pool to simulate a downstream operator retaining memory while
        // the speculative store prefetch worker runs.
        let mut downstream = goose_exec::MemoryReservation::new(Some(pool.clone()), "downstream");
        let hold = pool.available_bytes().saturating_sub(16);
        downstream.try_grow(hold).unwrap();

        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new((0u64..4).map(move |seq| (run, seq)));
        let inner = Arc::new(CommittedInner {
            host: goose_ir::GlobalContext::builder_from_host().build(),
            peers: HashMap::new(),
            pool: pool.clone(),
            cancelled: Default::default(),
            cv: Default::default(),
            enable_prefetch: true,
            prefetch_stopped: AtomicBool::new(false),
            source: ChunkSource { segments },
            cursor: Arc::new(Mutex::new(CommittedCursor {
                chunks: chunks.peekable(),
                encoded: Default::default(),
                encoded_bytes: 0,
                ready: Default::default(),
                in_flight: 0,
                prefetch_in_flight: 0,
                prefetch_in_flight_bytes: 0,
                delivered: 0,
                prefetch_started: true,
                prefetch_error: None,
            })),
        });

        // Running the prefetch worker under full memory pressure must back off quietly without
        // recording a fatal `prefetch_error`.
        run_prefetch_worker(Arc::clone(&inner));
        assert!(inner.cursor.lock().prefetch_error.is_none());

        // Once downstream frees memory, the consumer must drain every chunk cleanly.
        drop(downstream);
        let stream = CommittedStream {
            inner,
            prefetch_handles: Mutex::default(),
        };
        let mut rows = 0usize;
        while let Some(batch) = stream.next_batch().unwrap() {
            rows += batch.num_rows;
        }
        assert_eq!(rows, 16);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(9).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn store_prefetch_allows_parallel_coalesced_reads_above_64_chunks() {
        use std::sync::atomic::AtomicUsize;

        use goose_vector::ShuffleSegmentId;
        use goose_vector::ShuffleSegmentWriter;
        use goose_vector::ShuffleStore;
        use parking_lot::Condvar;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct BarrierReadStore {
            inner: Arc<dyn ShuffleStore>,
            in_flight: AtomicUsize,
            max_in_flight: AtomicUsize,
            barrier: (Mutex<usize>, Condvar),
        }

        impl ShuffleStore for BarrierReadStore {
            fn segment_block_bytes(&self) -> usize {
                self.inner.segment_block_bytes()
            }
            fn segment_writer(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
                self.inner.segment_writer(id)
            }
            fn publish(
                &self,
                id: ShuffleSegmentId,
                index: Vec<u8>,
                completion: Vec<u8>,
            ) -> exn::Result<(), goose_io::IoError> {
                self.inner.publish(id, index, completion)
            }
            fn completion(
                &self,
                id: ShuffleSegmentId,
                max_bytes: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                self.inner.completion(id, max_bytes)
            }
            fn segment_index_len(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<u64, goose_io::IoError> {
                self.inner.segment_index_len(id)
            }
            fn segment_range(
                &self,
                id: ShuffleSegmentId,
                index: bool,
                start: u64,
                len: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                if !index {
                    let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    self.max_in_flight.fetch_max(cur, Ordering::AcqRel);
                    let (lock, cv) = &self.barrier;
                    let mut seen = lock.lock();
                    *seen = (*seen).max(cur);
                    if *seen >= 2 {
                        cv.notify_all();
                    } else {
                        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(15);
                        while *seen < 2 {
                            let rem = deadline.saturating_duration_since(fastant::Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            cv.wait_for(&mut seen, rem);
                        }
                    }
                    drop(seen);
                    let res = self.inner.segment_range(id, index, start, len);
                    self.in_flight.fetch_sub(1, Ordering::AcqRel);
                    return res;
                }
                self.inner.segment_range(id, index, start, len)
            }
            fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
                self.inner.cleanup_job(job)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "goose-store-prefetch-par-{}",
            goose_io::new_run_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let inner_store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let barrier_store = Arc::new(BarrierReadStore {
            inner: inner_store,
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            barrier: (Mutex::new(0), Condvar::new()),
        });
        let store: Arc<dyn ShuffleStore> = barrier_store.clone();

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch =
            RowVector::new(schema, vec![Vector::new_constant(ScalarValue::Int64(1), 2)]).unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let write_pool = MemoryPool::unbounded();
        let mut segments = HashMap::new();
        let mut all_chunks = Vec::new();
        // Two producer segments each holding 100 (> 64) small contiguous chunks so each coalesces
        // into a single Range GET; byte-bounded prefetch must let both run concurrently.
        for fragment in 0..2u32 {
            let mut pub_w =
                Publisher::open(&store, 11, 40, fragment as usize, 1, &write_pool).unwrap();
            for seq in 0..100u64 {
                pub_w.append(0, seq, encoded.clone()).unwrap();
            }
            pub_w.finish().unwrap().publish(vec![1]).unwrap();
            let run = ChunkRun {
                attempt: 40,
                fragment,
                bucket: 0,
                count: 100,
            };
            segments.insert(
                (40, fragment),
                Segment::open(&store, 11, run, &write_pool).unwrap(),
            );
            for seq in 0..100u64 {
                all_chunks.push((run, seq));
            }
        }

        let pool = MemoryPool::new(64 << 20);
        let chunks: Box<dyn Iterator<Item = (ChunkRun, u64)> + Send> =
            Box::new(all_chunks.into_iter());
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                host: goose_ir::GlobalContext::builder_from_host().build(),
                peers: HashMap::new(),
                pool: pool.clone(),
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource { segments },
                cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
            }),
            prefetch_handles: Mutex::default(),
        };

        let mut rows = 0usize;
        while let Some(b) = stream.next_batch().unwrap() {
            rows += b.num_rows;
        }
        assert_eq!(rows, 400);
        assert!(
            barrier_store.max_in_flight.load(Ordering::Acquire) >= 2,
            "expected >= 2 concurrent store Range GETs above 64 chunks, observed {}",
            barrier_store.max_in_flight.load(Ordering::Acquire)
        );
        {
            let cur = stream.inner.cursor.lock();
            assert_eq!(cur.encoded_bytes, 0);
            assert_eq!(cur.prefetch_in_flight_bytes, 0);
        }
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(11).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn ttff_exchange_stream_tracks_pull_and_push_paths() {
        struct DelayedStream {
            polls: AtomicU64,
        }
        impl crate::engine::ExchangeBatchStream for DelayedStream {
            fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
                std::thread::sleep(std::time::Duration::from_millis(5));
                Ok(None)
            }
            fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
                if self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    Ok(std::task::Poll::Pending)
                } else {
                    Ok(std::task::Poll::Ready(None))
                }
            }
        }

        // Pull path (`next_batch`): records non-zero TTFF once.
        let pull_slot = Arc::new(AtomicU64::new(0));
        let pull = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&pull_slot),
        );
        assert!(pull.next_batch().unwrap().is_none());
        let first = pull_slot.load(Ordering::Relaxed);
        assert!(first > 1, "expected pull TTFF > 0, got {first}");

        // Push path (`poll_batch`: Pending -> Ready): records TTFF from first poll to Ready.
        let push_slot = Arc::new(AtomicU64::new(0));
        let push = TtffExchangeStream::wrap(
            Arc::new(DelayedStream {
                polls: AtomicU64::new(0),
            }),
            Some(&push_slot),
        );
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Pending
        ));
        assert_eq!(push_slot.load(Ordering::Relaxed), 0);
        assert!(matches!(
            push.poll_batch().unwrap(),
            std::task::Poll::Ready(None)
        ));
        assert!(push_slot.load(Ordering::Relaxed) > 1);
    }

    #[test]
    fn committed_stream_latches_consumer_decode_error_for_sibling_drivers() {
        let pool = MemoryPool::new(16 << 20);
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let chunks = vec![(run, 0u64)].into_iter();
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                host: goose_ir::GlobalContext::builder_from_host().build(),
                peers: HashMap::new(),
                pool: pool.clone(),
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: false,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource {
                    segments: HashMap::new(),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: VecDeque::from([(
                        0u32,
                        ChunkPayload::from_owner(vec![0xFF, 0x00, 0xAB, 0xCD]),
                    )]),
                    encoded_bytes: 4,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: false,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::default(),
        };

        // First driver decodes the corrupted buffered frame and fails.
        let first_err = stream
            .next_batch()
            .expect_err("corrupted buffered frame must fail first driver");
        // Second driver calling next_batch must observe the latched sticky error, NOT Ok(None) EOF.
        let second_err = stream
            .next_batch()
            .expect_err("sibling driver must observe latched error instead of silent EOF");
        assert_eq!(second_err.code, first_err.code);
        assert_eq!(second_err.message, first_err.message);
    }

    #[test]
    fn async_store_prefetch_submit_failure_surfaces_error_instead_of_silent_eof() {
        use goose_vector::ShuffleRangePrefetcher;
        use goose_vector::ShuffleRangeRequest;
        use goose_vector::ShuffleRangeResult;
        use goose_vector::ShuffleStore;

        use crate::distributed::packed::Publisher;
        use crate::distributed::packed::Segment;

        struct ClosedPrefetcher;
        impl ShuffleRangePrefetcher for ClosedPrefetcher {
            fn submit(&self, _req: ShuffleRangeRequest) -> bool {
                false
            }
            fn try_recv(&self) -> Option<ShuffleRangeResult> {
                None
            }
            fn is_disconnected(&self) -> bool {
                true
            }
        }

        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(goose_io::IoGlobalContext::default());
        host.set_extension(io);
        let _host = host.enter();

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::new(32 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::new_constant(ScalarValue::Int64(7), 8)],
        )
        .unwrap();
        let encoded = goose_vector::encode_row_vector_chunk(&[batch]);

        let mut writer = Publisher::open(&store, 77, 1, 0, 1, &pool).unwrap();
        writer.append(0, 0, encoded).unwrap();
        writer.finish().unwrap().publish(vec![8]).unwrap();

        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 1,
        };
        let seg = Segment::open(&store, 77, run, &pool).unwrap();
        let chunks = std::iter::once((run, 0u64));
        let stream = CommittedStream {
            inner: Arc::new(CommittedInner {
                host: Arc::clone(&host),
                peers: HashMap::new(),
                pool,
                cancelled: Default::default(),
                cv: Default::default(),
                enable_prefetch: true,
                prefetch_stopped: AtomicBool::new(false),
                source: ChunkSource {
                    segments: HashMap::from([((1, 0), seg)]),
                },
                cursor: Arc::new(Mutex::new(CommittedCursor {
                    chunks: (Box::new(chunks) as Box<dyn Iterator<Item = _> + Send>).peekable(),
                    encoded: Default::default(),
                    encoded_bytes: 0,
                    ready: Default::default(),
                    in_flight: 0,
                    prefetch_in_flight: 0,
                    prefetch_in_flight_bytes: 0,
                    delivered: 0,
                    prefetch_started: true,
                    prefetch_error: None,
                })),
            }),
            prefetch_handles: Mutex::new(PrefetchRuntime::AsyncStore(Arc::new(
                AsyncStorePrefetch {
                    prefetcher: Box::new(ClosedPrefetcher),
                    pending: Mutex::new((0, HashMap::new())),
                },
            ))),
        };

        let err = stream
            .next_batch()
            .expect_err("closed async range prefetcher must error instead of silent EOF");
        assert!(
            err.message.contains("terminated unexpectedly"),
            "unexpected error: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
