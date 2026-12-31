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

use goose_exec::distributed::cluster::StageRoster;

#[test]
fn stage_roster_opened_partitioned_separates_lost_workers_for_clear_job() {
    let initial = vec![
        "127.0.0.1:41001".to_owned(),
        "127.0.0.1:41002".to_owned(),
        "127.0.0.1:41003".to_owned(),
    ];
    let roster = StageRoster::new(&initial, None);
    {
        let mut members = roster.members.lock();
        members.lost.insert("127.0.0.1:41002".to_owned());
    }

    let (live, lost) = roster.opened_partitioned();
    assert_eq!(
        live,
        vec!["127.0.0.1:41001".to_owned(), "127.0.0.1:41003".to_owned()]
    );
    assert_eq!(lost, vec!["127.0.0.1:41002".to_owned()]);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn direct_tcp_connect_enables_so_keepalive() {
    use std::ffi::c_int;
    use std::ffi::c_void;
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;
    use std::os::fd::RawFd;

    #[cfg(target_os = "linux")]
    const SOL_SOCKET: c_int = 1;
    #[cfg(target_os = "linux")]
    const SO_KEEPALIVE: c_int = 9;
    #[cfg(target_os = "macos")]
    const SOL_SOCKET: c_int = 0xffff;
    #[cfg(target_os = "macos")]
    const SO_KEEPALIVE: c_int = 0x0008;

    unsafe extern "C" {
        fn getsockopt(
            socket: RawFd,
            level: c_int,
            name: c_int,
            value: *mut c_void,
            option_len: *mut u32,
        ) -> c_int;
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accept_thread = std::thread::spawn(move || listener.accept().unwrap());

    let stream = goose_exec::distributed::transport::connect(&addr).unwrap();
    let _server = accept_thread.join().unwrap();

    let mut enabled: c_int = 0;
    let mut len = std::mem::size_of::<c_int>() as u32;
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_SOCKET,
            SO_KEEPALIVE,
            (&mut enabled as *mut c_int).cast::<c_void>(),
            &mut len,
        )
    };
    assert_eq!(rc, 0, "getsockopt(SO_KEEPALIVE) must succeed");
    assert_ne!(
        enabled, 0,
        "direct TCP coordinator/worker sockets must enable SO_KEEPALIVE"
    );
}

#[test]
fn stage_sessions_push_distinguishes_closed_full_and_spawn_failed() {
    use std::sync::Arc;

    use goose_exec::distributed::protocol::WireMessage;
    use goose_exec::distributed::stage_sessions::QueuePushError;
    use goose_exec::distributed::stage_sessions::StageSessions;
    use goose_ir::ErrorCode;
    use parking_lot::Condvar;
    use parking_lot::Mutex;

    let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let gate_worker = Arc::clone(&gate);
    let sessions = StageSessions::new(1, 0, move |_item: usize| {
        let (lock, cv) = &*gate_worker;
        let mut st = lock.lock();
        st.0 = true;
        cv.notify_all();
        while !st.1 {
            cv.wait(&mut st);
        }
    });

    // First item occupies the single session slot.
    sessions.push(1).unwrap();
    {
        let (lock, cv) = &*gate;
        let mut st = lock.lock();
        while !st.0 {
            cv.wait(&mut st);
        }
    }

    // Second item hits `Full` -> maps to ErrorCode::QuotaExceeded.
    let err_full = sessions
        .push(2)
        .expect_err("saturated StageSessions must fail with Full");
    assert!(matches!(err_full, QueuePushError::Full(2)));
    let (item, wire_full) = err_full.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 2);
    assert!(matches!(
        wire_full,
        WireMessage::Error {
            code: ErrorCode::QuotaExceeded,
            ..
        }
    ));

    // Release and close -> subsequent push hits `Closed` -> maps to retryable ErrorCode::Transport.
    {
        let (lock, cv) = &*gate;
        lock.lock().1 = true;
        cv.notify_all();
    }
    sessions.close();
    let err_closed = sessions
        .push(3)
        .expect_err("stopped StageSessions must fail with Closed");
    assert!(matches!(err_closed, QueuePushError::Closed(3)));
    let (item, wire_closed) = err_closed.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 3);
    assert!(matches!(
        wire_closed,
        WireMessage::Error {
            code: ErrorCode::Transport,
            ..
        }
    ));

    // SpawnFailed maps to retryable ErrorCode::Transport preserving the OS error message.
    let err_spawn = QueuePushError::SpawnFailed {
        item: 4usize,
        source: std::io::Error::from(std::io::ErrorKind::WouldBlock),
    };
    let (item, wire_spawn) = err_spawn.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 4);
    match wire_spawn {
        WireMessage::Error { code, message, .. } => {
            assert_eq!(code, ErrorCode::Transport);
            assert!(
                message.contains("Failed to spawn worker stage thread"),
                "unexpected message: {message}"
            );
        }
        other => panic!("expected WireMessage::Error, got {other:?}"),
    }
}

#[test]
fn shuffle_partition_store_multi_group_spilled_fetch_evicts_and_propagates_oom_without_deadlock() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_exec::MemoryPool;
    use goose_exec::MemoryReservation;
    use goose_exec::distributed::partition_store::FetchChunkRequest;
    use goose_exec::distributed::partition_store::FetchStatus;
    use goose_exec::distributed::partition_store::ShufflePartitionStore;
    use goose_exec::test_utils::ext::MemoryPoolTestExt;
    use goose_io::DiskSpillRuntime;
    use goose_ir::ErrorCode;
    use parking_lot::Mutex;

    let dir = tempfile::tempdir().unwrap();
    let spill = Arc::new(DiskSpillRuntime::new(dir.path()));

    // (a) Single-thread multi-group `materialize_wire_chunks` must invoke `SpillArbiter::retry`
    // on Group 1 even while Group 0's materialized `OwnedSpan` sits in `results`.
    let (done_tx, done_rx) = mpsc::channel();
    let spill_a = Arc::clone(&spill);
    let worker_a = std::thread::spawn(move || {
        let pool = MemoryPool::new(64 * 1024);
        let store = ShufflePartitionStore::new(Arc::clone(&pool), false);
        let cancelled = Arc::new(AtomicBool::new(false));
        let job_id = 7101u64;
        store.set_job_arbiter(job_id, Arc::clone(pool.spill_arbiter_ref()));

        let writer = store
            .begin_attempt(job_id, 1, 0, 1, Some(spill_a.clone()), cancelled.clone())
            .unwrap();
        let c0 = Arc::new(vec![0x11u8; 8 * 1024]);
        let c1 = Arc::new(vec![0x22u8; 8 * 1024]);
        writer.append_wire(0, Arc::clone(&c0)).unwrap();
        // Evict chunk 0 into spill file A.
        assert!(
            store
                .evict_hot(job_id, 16 * 1024, spill_a.as_ref(), &cancelled)
                .unwrap()
                > 0
        );
        writer.append_wire(0, Arc::clone(&c1)).unwrap();
        // Evict chunk 1 into a separate spill file B (`spilled_groups.len() == 2`).
        assert!(
            store
                .evict_hot(job_id, 16 * 1024, spill_a.as_ref(), &cancelled)
                .unwrap()
                > 0
        );
        let table = writer.seal().unwrap();

        // Occupy 52 KiB of the 64 KiB pool (`spilled_budget == 16 KiB`) with a spillable
        // reservation so Group 0 (8 KiB) fits in the 12 KiB headroom, leaving 4 KiB free —
        // forcing Group 1 (8 KiB) to call `SpillArbiter::retry` while Group 0's `OwnedSpan` is
        // already materialized on the same thread's stack.
        let mut victim_res = MemoryReservation::new(Some(Arc::clone(&pool)), "SpillableVictim");
        victim_res.try_grow(52 * 1024).unwrap();
        let victim = Arc::new(Mutex::new(victim_res));
        let _reg = pool.spill_arbiter_ref().register(&victim);

        let resp = store
            .fetch_chunks(FetchChunkRequest {
                job_id,
                exchange_id: 1,
                attempt_id: 1,
                partition_id: 0,
                byte_offset: 0,
                end_offset: table.partition_bytes[0],
                max_bytes: 64 * 1024,
                wait_ms: 0,
                pipelined: false,
            })
            .unwrap();
        assert_eq!(resp.status, FetchStatus::Eof);
        assert_eq!(resp.chunks.len(), 2);
        assert_eq!(&resp.chunks[0][..], c0.as_slice());
        assert_eq!(&resp.chunks[1][..], c1.as_slice());
        assert_eq!(
            victim.lock().bytes(),
            0,
            "SpillArbiter must evict victim during Group 1 replay"
        );
        drop(resp);
        store.clear_job(job_id);
        assert_eq!(pool.reserved_bytes(), 0);
        done_tx.send(()).unwrap();
    });
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("multi-group spilled fetch self-deadlocked instead of calling SpillArbiter::retry");
    worker_a.join().unwrap();

    // (b) When unspillable memory prevents Group 1 from fitting, `reserve_replay` must return
    // `ErrorCode::MemoryLimitExceeded` instead of livelocking forever on Group 0's `OwnedSpan`.
    let (oom_tx, oom_rx) = mpsc::channel();
    let spill_b = Arc::clone(&spill);
    let worker_b = std::thread::spawn(move || {
        let pool = MemoryPool::new(64 * 1024);
        let store = ShufflePartitionStore::new(Arc::clone(&pool), false);
        let cancelled = Arc::new(AtomicBool::new(false));
        let job_id = 7102u64;

        let writer = store
            .begin_attempt(job_id, 1, 0, 1, Some(spill_b.clone()), cancelled.clone())
            .unwrap();
        writer
            .append_wire(0, Arc::new(vec![0x33u8; 8 * 1024]))
            .unwrap();
        store
            .evict_hot(job_id, 16 * 1024, spill_b.as_ref(), &cancelled)
            .unwrap();
        writer
            .append_wire(0, Arc::new(vec![0x44u8; 8 * 1024]))
            .unwrap();
        store
            .evict_hot(job_id, 16 * 1024, spill_b.as_ref(), &cancelled)
            .unwrap();
        let table = writer.seal().unwrap();

        let mut pinned = MemoryReservation::new(Some(Arc::clone(&pool)), "UnspillableAnchor");
        pinned.try_grow(52 * 1024).unwrap();

        let err = store
            .fetch_chunks(FetchChunkRequest {
                job_id,
                exchange_id: 1,
                attempt_id: 1,
                partition_id: 0,
                byte_offset: 0,
                end_offset: table.partition_bytes[0],
                max_bytes: 64 * 1024,
                wait_ms: 0,
                pipelined: false,
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        store.clear_job(job_id);
        drop(pinned);
        assert_eq!(pool.reserved_bytes(), 0);
        oom_tx.send(()).unwrap();
    });
    oom_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("multi-group spilled OOM livelocked instead of returning MemoryLimitExceeded");
    worker_b.join().unwrap();
}

#[test]
fn shuffle_partition_store_replay_waits_for_inflight_owned_span_release() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_exec::MemoryPool;
    use goose_exec::MemoryReservation;
    use goose_exec::distributed::partition_store::FetchChunkRequest;
    use goose_exec::distributed::partition_store::FetchStatus;
    use goose_exec::distributed::partition_store::ShufflePartitionStore;
    use goose_io::DiskSpillRuntime;

    let dir = tempfile::tempdir().unwrap();
    let spill = Arc::new(DiskSpillRuntime::new(dir.path()));
    let pool = MemoryPool::new(64 * 1024);
    let store = ShufflePartitionStore::new(Arc::clone(&pool), false);
    let cancelled = Arc::new(AtomicBool::new(false));
    let job_id = 7103u64;

    let writer = store
        .begin_attempt(job_id, 1, 0, 2, Some(spill.clone()), cancelled.clone())
        .unwrap();
    let c0 = Arc::new(vec![0xAAu8; 16 * 1024]);
    let c1 = Arc::new(vec![0xBBu8; 16 * 1024]);
    let sync_spilled = writer.append_wire(0, Arc::clone(&c0)).unwrap()
        + writer.append_wire(1, Arc::clone(&c1)).unwrap();
    let evicted = store
        .evict_hot(job_id, 64 * 1024, spill.as_ref(), &cancelled)
        .unwrap();
    let (table, async_spilled, _) = writer.seal_with_async_stats().unwrap();
    assert!(
        sync_spilled + evicted + async_spilled > 0,
        "expected writer chunks to be spilled (sync={sync_spilled}, evicted={evicted}, async={async_spilled})"
    );
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "all hot shuffle memory must be released once writer spills and seals"
    );

    // Pin 40 KiB of the 64 KiB pool so only one 16 KiB `OwnedSpan` fits in the remaining 24 KiB.
    let mut pinned = MemoryReservation::new(Some(Arc::clone(&pool)), "PinnedPoolHeadroom");
    pinned.try_grow(40 * 1024).unwrap();

    // Fetch partition 0 first: `ReplayLease` drops on return (`active == 0`), leaving only the
    // returned `OwnedSpan` (`active_spans == 1`) holding 16 KiB in `pool` (8 KiB free).
    let resp0 = store
        .fetch_chunks(FetchChunkRequest {
            job_id,
            exchange_id: 1,
            attempt_id: 1,
            partition_id: 0,
            byte_offset: 0,
            end_offset: table.partition_bytes[0],
            max_bytes: 16 * 1024,
            wait_ms: 0,
            pipelined: false,
        })
        .unwrap();
    assert_eq!(resp0.status, FetchStatus::Eof);
    assert_eq!(&resp0.chunks[0][..], c0.as_slice());

    // Thread 2 requests partition 1 (16 KiB > 8 KiB free) while `resp0`'s `OwnedSpan` is held
    // for 180 ms (past the legacy 100 ms `MAX_TRANSIENT_WAITS` cliff). It must stay blocked on
    // `replays.changed` (neither succeeding nor OOMing) and succeed once `resp0` drops.
    let start_barrier = Arc::new(Barrier::new(2));
    let b2 = Arc::clone(&start_barrier);
    let store2 = Arc::clone(&store);
    let end1 = table.partition_bytes[1];
    let (res1_tx, res1_rx) = mpsc::channel();
    let fetcher = std::thread::spawn(move || {
        b2.wait();
        let res = store2.fetch_chunks(FetchChunkRequest {
            job_id,
            exchange_id: 1,
            attempt_id: 1,
            partition_id: 1,
            byte_offset: 0,
            end_offset: end1,
            max_bytes: 16 * 1024,
            wait_ms: 0,
            pipelined: false,
        });
        let _ = res1_tx.send(res);
    });

    start_barrier.wait();
    assert!(
        matches!(
            res1_rx.recv_timeout(Duration::from_millis(180)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "concurrent replay must remain waiting on inflight OwnedSpan past legacy 100 ms cliff"
    );
    drop(resp0);

    let resp1 = res1_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("fetcher must wake and complete once OwnedSpan drops")
        .expect("concurrent replay must wait for inflight OwnedSpan release instead of OOMing");
    fetcher.join().unwrap();
    assert_eq!(resp1.status, FetchStatus::Eof);
    assert_eq!(&resp1.chunks[0][..], c1.as_slice());
    drop(resp1);

    // Part (b): 25 sequential small `OwnedSpan` releases (> legacy `MAX_PEER_REPLAY_WAITS = 20`)
    // advancing `state.epoch` must reset `stalled_waits` so a waiting larger replay succeeds
    // once the final blocking span releases.
    let writer_b = store
        .begin_attempt(job_id, 2, 0, 2, Some(spill.clone()), cancelled.clone())
        .unwrap();
    let big = Arc::new(vec![0xCCu8; 16 * 1024]);
    let small = Arc::new(vec![0xDDu8; 4 * 1024]);
    // With 40 KiB (62.5%) pinned in the 64 KiB pool, appending 16 KiB raises usage to 87.5%
    // (>= 65% reservoir high watermark), so background auto-spill may drain chunks before
    // `evict_hot` runs. Count synchronous, evicted, and async-drained spill bytes together and
    // assert spilled state is settled after `seal_with_async_stats()`.
    let sync_spilled_b = writer_b.append_wire(0, Arc::clone(&big)).unwrap()
        + writer_b.append_wire(1, Arc::clone(&small)).unwrap();
    let evicted_b = store
        .evict_hot(job_id, 64 * 1024, spill.as_ref(), &cancelled)
        .unwrap();
    let (table_b, async_spilled_b, _) = writer_b.seal_with_async_stats().unwrap();
    assert!(
        sync_spilled_b + evicted_b + async_spilled_b > 0,
        "expected writer_b chunks to be spilled (sync={sync_spilled_b}, evicted={evicted_b}, async={async_spilled_b})"
    );
    assert_eq!(
        pool.reserved_bytes(),
        40 * 1024,
        "only pinned headroom should remain once writer_b spills and seals"
    );

    // Hold one 16 KiB `OwnedSpan` blocking `big`, while churning 25 small 4 KiB `OwnedSpan`s
    // in the remaining 8 KiB headroom to advance `epoch` 25+ times before dropping the blocker.
    let blocker = store
        .fetch_chunks(FetchChunkRequest {
            job_id,
            exchange_id: 2,
            attempt_id: 2,
            partition_id: 0,
            byte_offset: 0,
            end_offset: table_b.partition_bytes[0],
            max_bytes: 16 * 1024,
            wait_ms: 0,
            pipelined: false,
        })
        .unwrap();
    let b_churn = Arc::new(Barrier::new(2));
    let b_churn2 = Arc::clone(&b_churn);
    let store_big = Arc::clone(&store);
    let end_big = table_b.partition_bytes[0];
    let (big_tx, big_rx) = mpsc::channel();
    let big_waiter = std::thread::spawn(move || {
        b_churn2.wait();
        let res = store_big.fetch_chunks(FetchChunkRequest {
            job_id,
            exchange_id: 2,
            attempt_id: 2,
            partition_id: 0,
            byte_offset: 0,
            end_offset: end_big,
            max_bytes: 16 * 1024,
            wait_ms: 0,
            pipelined: false,
        });
        let _ = big_tx.send(res);
    });
    b_churn.wait();
    for _ in 0..25 {
        let s = store
            .fetch_chunks(FetchChunkRequest {
                job_id,
                exchange_id: 2,
                attempt_id: 2,
                partition_id: 1,
                byte_offset: 0,
                end_offset: table_b.partition_bytes[1],
                max_bytes: 4 * 1024,
                wait_ms: 0,
                pipelined: false,
            })
            .unwrap();
        assert!(
            matches!(
                big_rx.recv_timeout(Duration::from_millis(8)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "big replay must not prematurely OOM while peer OwnedSpans advance epoch"
        );
        drop(s);
    }
    drop(blocker);

    let big_resp = big_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("big replay must wake and complete once blocker drops")
        .expect("progressing epoch updates must not falsely exhaust stalled_waits");
    big_waiter.join().unwrap();
    assert_eq!(big_resp.status, FetchStatus::Eof);
    assert_eq!(&big_resp.chunks[0][..], big.as_slice());
    drop(big_resp);

    store.clear_job(job_id);
    drop(pinned);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn consume_once_overlapped_spill_and_direct_s3_upload_preserve_readability_and_drain_on_clear_job()
{
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_exec::MemoryPool;
    use goose_exec::distributed::partition_store::AttemptSpec;
    use goose_exec::distributed::partition_store::FetchChunkRequest;
    use goose_exec::distributed::partition_store::ShufflePartitionStore;
    use goose_exec::distributed::shuffle_reservoir::ShuffleReservoirConfig;
    use goose_io::DiskSpillRuntime;
    use goose_vector::IoError;
    use goose_vector::ShuffleSegmentId;
    use goose_vector::ShuffleSegmentWriter;
    use goose_vector::ShuffleStore;
    use parking_lot::Condvar;
    use parking_lot::Mutex;

    // 1. Overlapped `consume_once = true` under `force_spill = true` AND under tight-pool spill
    // must keep `readable_bytes` advancing immediately BEFORE `seal()` (never freezing behind an
    // unsealed `PendingSpill` shard writer).
    let dir = tempfile::tempdir().unwrap();
    for force_spill in [true, false] {
        let spill = Arc::new(DiskSpillRuntime::new(dir.path().join(if force_spill {
            "force"
        } else {
            "pressure"
        })));
        let pool = MemoryPool::new(4 * 1024);
        let store = ShufflePartitionStore::new(Arc::clone(&pool), force_spill);
        let cancelled = Arc::new(AtomicBool::new(false));
        let job_id = if force_spill { 7201 } else { 7202 };
        let writer = store
            .begin_pipelined_attempt(job_id, 1, 0, 1, Some(spill), cancelled)
            .unwrap();

        // Append two 3 KiB chunks (under `!force_spill`, chunk 0 fits in 4 KiB hot memory and
        // chunk 1 spills directly while producer is still unsealed).
        let payload0 = Arc::new(vec![0xA1u8; 3 * 1024]);
        let payload1 = Arc::new(vec![0xB2u8; 3 * 1024]);
        writer.append_wire(0, Arc::clone(&payload0)).unwrap();
        writer.append_wire(0, Arc::clone(&payload1)).unwrap();

        // Fetch BOTH chunks BEFORE `writer.seal()`!
        let mut cursor = 0u64;
        let mut fetched = Vec::new();
        while fetched.len() < 2 {
            let resp = store
                .fetch_chunks(FetchChunkRequest {
                    job_id,
                    exchange_id: 1,
                    attempt_id: 1,
                    partition_id: 0,
                    byte_offset: cursor,
                    end_offset: u64::MAX,
                    max_bytes: 64 * 1024,
                    wait_ms: 20,
                    pipelined: true,
                })
                .unwrap();
            assert!(
                !resp.chunks.is_empty(),
                "consume_once spilled chunk froze readable_bytes before seal (force_spill={force_spill})"
            );
            cursor = resp.next_offset;
            for c in resp.chunks {
                fetched.push(c.to_vec());
            }
        }
        assert_eq!(fetched[0], payload0.as_slice());
        assert_eq!(fetched[1], payload1.as_slice());
        let _table = writer.seal().unwrap();
        store.clear_job(job_id);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // 2. Controllable mock S3 `ShuffleStore` to verify: (a) `write_direct_chunk` S3 upload error
    //    rollback & `byte_offset` lookup without duplicate `pending_spill_count += 1` or `VecDeque`
    //    index shift; (b) `clear_job` cancelling and waiting for in-flight async S3 drains so zero
    //    late PUTs occur after `clear_job` returns.
    struct MockS3Store {
        fail_writes: AtomicBool,
        gate_writes: AtomicBool,
        saw_interrupted: AtomicBool,
        in_append: (Mutex<usize>, Condvar),
        allow_finish: (Mutex<bool>, Condvar),
        completed_puts: AtomicUsize,
    }

    impl MockS3Store {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                fail_writes: AtomicBool::new(false),
                gate_writes: AtomicBool::new(false),
                saw_interrupted: AtomicBool::new(false),
                in_append: (Mutex::new(0), Condvar::new()),
                allow_finish: (Mutex::new(true), Condvar::new()),
                completed_puts: AtomicUsize::new(0),
            })
        }
    }

    struct MockS3Writer<'a> {
        store: &'a MockS3Store,
    }

    impl ShuffleSegmentWriter for MockS3Writer<'_> {
        fn append(&mut self, _data: Vec<u8>) -> exn::Result<(), IoError> {
            if self.store.gate_writes.load(Ordering::Acquire) {
                {
                    let (mu, cv) = &self.store.in_append;
                    *mu.lock() += 1;
                    cv.notify_all();
                }
                let (mu, cv) = &self.store.allow_finish;
                let mut open = mu.lock();
                while !*open {
                    cv.wait(&mut open);
                }
                if goose_vector::io_scheduler::interrupted() {
                    self.store.saw_interrupted.store(true, Ordering::Release);
                }
            }
            if self.store.fail_writes.load(Ordering::Acquire) {
                exn::bail!(IoError::internal("simulated s3 upload failure"));
            }
            Ok(())
        }

        fn finish(&mut self) -> exn::Result<(), IoError> {
            self.store.completed_puts.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
    }

    impl ShuffleStore for MockS3Store {
        fn segment_block_bytes(&self) -> usize {
            64 * 1024
        }
        fn segment_writer(
            &self,
            _id: ShuffleSegmentId,
        ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
            Ok(Box::new(MockS3Writer { store: self }))
        }
        fn publish(
            &self,
            _id: ShuffleSegmentId,
            _index: Vec<u8>,
            _completion: Vec<u8>,
        ) -> exn::Result<(), IoError> {
            Ok(())
        }
        fn completion(
            &self,
            _id: ShuffleSegmentId,
            _max_bytes: usize,
        ) -> exn::Result<Vec<u8>, IoError> {
            Ok(Vec::new())
        }
        fn segment_index_len(&self, _id: ShuffleSegmentId) -> exn::Result<u64, IoError> {
            Ok(0)
        }
        fn segment_range(
            &self,
            _id: ShuffleSegmentId,
            _index: bool,
            _start: u64,
            _len: usize,
        ) -> exn::Result<Vec<u8>, IoError> {
            Ok(Vec::new())
        }
        fn cleanup_job(&self, _job_id: u64) -> exn::Result<(), IoError> {
            Ok(())
        }
    }

    // 2(a): `write_direct_chunk` S3 error rollback + success without duplicate
    // `pending_spill_count` and Subsequent hot chunks remaining readable.
    let s3 = MockS3Store::new();
    let pool_s3 = MemoryPool::new(2048);
    let store_s3 = ShufflePartitionStore::new(Arc::clone(&pool_s3), false);
    let writer_s3 = store_s3
        .begin_attempt_with(AttemptSpec {
            job_id: 7203,
            attempt_id: 1,
            producer_id: 0,
            num_partitions: 1,
            consume_once: false,
            spill: None,
            overflow_store: Some(s3.clone()),
            cancelled: Arc::new(AtomicBool::new(false)),
        })
        .unwrap();

    // First oversized chunk (4 KiB > 2 KiB pool) fails S3 upload -> rolls back
    // `pending_spill_count` and tail `Draining` slot cleanly.
    s3.fail_writes.store(true, Ordering::Release);
    assert!(
        writer_s3
            .append_wire(0, Arc::new(vec![0xCCu8; 4096]))
            .is_err()
    );
    // Re-enable S3 writes: oversized chunk 0 (0..4096) succeeds via `write_direct_chunk`, then
    // small hot chunk 1 (4096..4608) is appended and must be readable immediately (proving
    // `pending_spill_count` returned to `0`, NOT stuck at `1` from a duplicate `+= 1`!).
    s3.fail_writes.store(false, Ordering::Release);
    writer_s3
        .append_wire(0, Arc::new(vec![0xDDu8; 4096]))
        .unwrap();
    let hot_tail = Arc::new(vec![0xEEu8; 512]);
    writer_s3.append_wire(0, Arc::clone(&hot_tail)).unwrap();

    let tail_resp = store_s3
        .fetch_chunks(FetchChunkRequest {
            job_id: 7203,
            exchange_id: 1,
            attempt_id: 1,
            partition_id: 0,
            byte_offset: 4096,
            end_offset: 4608,
            max_bytes: 4096,
            wait_ms: 0,
            pipelined: true,
        })
        .unwrap();
    assert_eq!(
        tail_resp.chunks.len(),
        1,
        "hot chunk after direct S3 write must be readable immediately (pending_spill_count == 0)"
    );
    assert_eq!(&tail_resp.chunks[0][..], hot_tail.as_slice());
    let sealed_s3 = writer_s3.seal().unwrap();
    assert_eq!(sealed_s3.remote_extents.len(), 1);
    assert_eq!(sealed_s3.remote_extents[0].start_offset, 0);
    assert_eq!(sealed_s3.remote_extents[0].end_offset, 4096);
    store_s3.clear_job(7203);

    // 2(b): `clear_job` waits for in-flight async S3 drains before returning.
    let s3_async = MockS3Store::new();
    s3_async.gate_writes.store(true, Ordering::Release);
    *s3_async.allow_finish.0.lock() = false;

    let mut cfg = ShuffleReservoirConfig::for_host(16 * 1024);
    cfg.mem_limit = 16 * 1024;
    cfg.low_watermark = 2 * 1024;
    cfg.high_watermark = 4 * 1024;
    cfg.drain_block_bytes = 4 * 1024;
    let pool_async = MemoryPool::new(16 * 1024);
    let store_async =
        ShufflePartitionStore::with_reservoir_config(Arc::clone(&pool_async), false, cfg);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let writer_async = store_async
        .begin_attempt_with(AttemptSpec {
            job_id: 7204,
            attempt_id: 1,
            producer_id: 0,
            num_partitions: 1,
            consume_once: false,
            spill: None,
            overflow_store: Some(s3_async.clone()),
            cancelled: Arc::clone(&cancel_flag),
        })
        .unwrap();

    // Cross the 4 KiB high watermark so `try_dispatch_drains` pushes an async S3 drain task.
    writer_async
        .append_wire(0, Arc::new(vec![0x55u8; 6 * 1024]))
        .unwrap();
    {
        let (mu, cv) = &s3_async.in_append;
        let mut count = mu.lock();
        while *count == 0 {
            cv.wait(&mut count);
        }
    }

    let (cleared_tx, cleared_rx) = mpsc::channel();
    let store_for_clear = Arc::clone(&store_async);
    let clearer = std::thread::spawn(move || {
        store_for_clear.clear_job(7204);
        cleared_tx.send(()).unwrap();
    });

    // Wait until `clear_job` has detached attempt `(7204, 1)` from the store and entered its
    // drain barrier; while the S3 PUT is still gated, `clear_job` must NOT return yet and must
    // NOT mutate the caller-owned `cancel_flag`.
    while store_async
        .fetch_chunks(FetchChunkRequest {
            job_id: 7204,
            exchange_id: 1,
            attempt_id: 1,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 16 * 1024,
            wait_ms: 0,
            pipelined: false,
        })
        .is_ok()
    {
        std::thread::yield_now();
    }
    assert!(
        !cancel_flag.load(Ordering::Acquire),
        "clear_job must not mutate caller-owned shared cancel flag"
    );
    assert_eq!(
        cleared_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "clear_job must wait for in-flight async S3 drain before returning"
    );

    // Release the gated S3 PUT and verify `clear_job` finishes with all PUTs accounted for and
    // the drain thread observed its attempt-private interrupt flag without mutating `cancel_flag`.
    {
        let (mu, cv) = &s3_async.allow_finish;
        *mu.lock() = true;
        cv.notify_all();
    }
    cleared_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("clear_job must complete once in-flight drain finishes");
    clearer.join().unwrap();
    assert!(
        !cancel_flag.load(Ordering::Acquire),
        "clear_job must leave caller-owned shared cancel flag untouched"
    );
    assert!(
        s3_async.saw_interrupted.load(Ordering::Acquire),
        "clear_job must interrupt in-flight drain InterruptScope via attempt-private flag"
    );
    let puts_at_clear = s3_async.completed_puts.load(Ordering::Acquire);
    assert_eq!(puts_at_clear, 1);
    drop(writer_async);
    assert_eq!(pool_async.reserved_bytes(), 0);
}

#[test]
fn data_fetch_server_interrupts_stalled_tcp_consumer_on_clear_job() {
    use std::io::Read;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_exec::ExecutionConfig;
    use goose_exec::PhysicalPlan;
    use goose_exec::WorkerNode;
    use goose_exec::distributed::partition_store::FetchChunkRequest;
    use goose_exec::distributed::protocol::WireMessage;
    use goose_exec::distributed::transport::connect;
    use goose_exec::distributed::transport::read_frame;
    use goose_exec::distributed::transport::send_control_rpc;
    use goose_exec::distributed::transport::send_rpc;
    use goose_exec::distributed::transport::write_frame;

    let mut worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addr = worker.addr();

    for (mode_idx, use_deadline) in [false, true].into_iter().enumerate() {
        let job_id = 7301u64 + mode_idx as u64;
        let ack = send_control_rpc(
            &addr,
            &WireMessage::OpenJob {
                required_udfs: vec![],
                profile_shuffle: false,
                job_id,
                scan_credit: None,
                read_limits: Default::default(),
            },
        )
        .unwrap();
        assert!(matches!(ack, WireMessage::Ack));

        // Publish 32 MiB of shuffle payload so a single `FetchShuffleChunkReply` overflows
        // loopback TCP send+receive buffers and blocks `DataFetchServer` inside `write_frame`.
        let total_payload_bytes = 32 * 1024 * 1024usize;
        let writer = worker
            .partition_store()
            .begin_attempt(job_id, 1, 0, 1, None, Arc::new(AtomicBool::new(false)))
            .unwrap();
        let chunk = Arc::new(vec![0x7Au8; 1024 * 1024]);
        for _ in 0..32 {
            writer.append_wire(0, Arc::clone(&chunk)).unwrap();
        }
        let table = writer.seal().unwrap();

        let qd = goose_vector::QueryDeadline::after_ms(use_deadline.then_some(250));
        if use_deadline {
            let empty_plan = PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: goose_ir::Schema::empty(),
            };
            let stage_reply = send_rpc(
                &addr,
                &WireMessage::RunStage {
                    stream_results: false,
                    attempt: None,
                    job_id,
                    stage_id: 1,
                    worker_id: 0,
                    num_workers: 1,
                    plan: empty_plan.into(),
                    stage_scans: Vec::new(),
                    outgoing: None,
                    incoming_shuffle: None,
                    incoming_object_store_exchanges: Vec::new(),
                    incoming_exchanges: Vec::new(),
                    split_policy: None,
                    memory_limit_bytes: None,
                    deadline: qd,
                    query_deadline: qd,
                    max_scan_bytes: None,
                    tenant: goose_ir::TenantTag::default(),
                },
            )
            .unwrap();
            assert!(matches!(stage_reply, WireMessage::StageResult { .. }));
        }

        let mut data_sock = connect(&addr).unwrap();
        write_frame(&mut data_sock, &WireMessage::OpenDataChannel).unwrap();
        let upgrade = read_frame(&mut data_sock).unwrap();
        assert!(matches!(upgrade, WireMessage::OpenDataChannelAck));

        write_frame(
            &mut data_sock,
            &WireMessage::FetchShuffleChunk {
                req: FetchChunkRequest {
                    job_id,
                    exchange_id: 1,
                    attempt_id: 1,
                    partition_id: 0,
                    byte_offset: 0,
                    end_offset: table.partition_bytes[0],
                    max_bytes: 64 * 1024 * 1024,
                    wait_ms: 0,
                    pipelined: false,
                },
            },
        )
        .unwrap();

        // Read the first 16 bytes so `DataFetchServer` is guaranteed to be inside `write_frame`,
        // then leave the socket unread so it stalls on the TCP send window.
        let mut prefix = [0u8; 16];
        data_sock.read_exact(&mut prefix).unwrap();

        if !use_deadline {
            let clear_ack = send_control_rpc(&addr, &WireMessage::ClearJob { job_id }).unwrap();
            assert!(
                matches!(clear_ack, WireMessage::Pong { .. }),
                "unexpected ClearJob reply: {clear_ack:?}"
            );
        } else {
            while qd.remaining_ms() != Some(0) {
                std::thread::yield_now();
            }
        }

        let (closed_tx, closed_rx) = mpsc::channel();
        let drain_reader = std::thread::spawn(move || {
            let mut buf = vec![0u8; 64 * 1024];
            let mut read_bytes = 16usize;
            loop {
                match data_sock.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => read_bytes += n,
                }
            }
            closed_tx.send(read_bytes).unwrap();
        });

        let read_bytes = closed_rx
            .recv_timeout(Duration::from_secs(4))
            .expect("DataFetchServer did not abort stalled write_frame promptly");
        drain_reader.join().unwrap();
        assert!(
            read_bytes < total_payload_bytes,
            "expected stalled write_frame to abort mid-stream (read {read_bytes} of {total_payload_bytes})"
        );
        if use_deadline {
            let _ = send_control_rpc(&addr, &WireMessage::ClearJob { job_id }).unwrap();
        }
    }
    worker.stop();
}
