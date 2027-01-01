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

use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use fastant::Instant;
use goose_distributed::pull_stream::ShuffleChunkFetcher;
use goose_distributed::test_utils::StoreTestExt;
use goose_distributed::test_utils::ext::*;
use parking_lot::Mutex;

use super::client::*;
use super::framing::*;
use super::*;
use crate::distributed::partition_store::FetchChunkRequest;
use crate::distributed::partition_store::FetchChunkResponse;
use crate::distributed::partition_store::FetchStatus;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::WireMessage;

#[test]
fn root_delivery_error_is_recorded_before_stopping_the_worker() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let recorded = AtomicBool::new(false);
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (mut socket, _) = listener.accept().unwrap();
            read_frame(&mut socket).unwrap();
            let row = goose_vector::RowVector::new_with_rows(
                Arc::new(goose_ir::Schema::empty()),
                Vec::new(),
                1,
            )
            .unwrap();
            write_frame(
                &mut socket,
                &WireMessage::StageResultBatch {
                    bytes: goose_vector::encode_row_vector_chunk(&[row]).into(),
                },
            )
            .unwrap();
            assert!(matches!(
                read_frame(&mut socket).unwrap(),
                WireMessage::StopResultStream
            ));
            assert!(recorded.load(Ordering::Acquire));
        });
        let sink: crate::engine::RootOutput =
            Arc::new(|_| Err(goose_exec::ExecError::transport("output closed").into()));
        let error = send_result_stage(
            &addr,
            &WireMessage::ping(),
            &sink,
            goose_exec::MemoryPool::unbounded(),
            |error| {
                assert_eq!(error.code, goose_ir::ErrorCode::Transport);
                assert_eq!(error.message, "output closed");
                assert!(!recorded.swap(true, Ordering::AcqRel));
            },
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Transport);
        worker.join().unwrap();
    });
}

#[test]
fn failed_root_reply_cannot_be_checked_out_for_the_next_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = thread::spawn(move || {
        let (mut failed, _) = listener.accept().unwrap();
        read_frame(&mut failed).unwrap();
        write_frame(
            &mut failed,
            &WireMessage::error(goose_ir::ErrorCode::Cancelled, "root closed"),
        )
        .unwrap();
        failed
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        assert_eq!(failed.read(&mut [0]).unwrap(), 0);
        let (mut fresh, _) = listener.accept().unwrap();
        assert!(matches!(
            read_frame(&mut fresh).unwrap(),
            WireMessage::Ping { .. }
        ));
        write_frame(&mut fresh, &WireMessage::Ack).unwrap();
    });
    let sink: crate::engine::RootOutput = Arc::new(|_| Ok(()));
    let error = send_result_stage(
        &addr,
        &WireMessage::ping(),
        &sink,
        goose_exec::MemoryPool::unbounded(),
        |_| panic!("worker reply failed before result delivery"),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(matches!(
        send_rpc(&addr, &WireMessage::ping()).unwrap(),
        WireMessage::Ack
    ));
    server.join().unwrap();
}

#[test]
fn credit_listener_accepts_charges_and_rejects_frames_over_16_kib() {
    use std::sync::atomic::AtomicUsize;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicUsize::new(0));
    let received = seen.clone();
    let server = start_listener(listener, shutdown.clone(), true, move |message| {
        assert!(matches!(
            message,
            WireMessage::ChargeScanBytes { bytes: 1024, .. }
        ));
        received.fetch_add(1, Ordering::Relaxed);
        WireMessage::ScanCreditGranted {
            granted_bytes: 2048,
        }
    })
    .unwrap();
    let mut socket = TcpStream::connect(addr).unwrap();
    let report = WireMessage::ChargeScanBytes {
        job_id: 1,
        worker: "reader".into(),
        bytes: 1024,
        desired_bytes: 4096,
        refund_bytes: 0,
    };
    let valid = write_frame(&mut socket, &report).and_then(|()| read_frame(&mut socket));

    let mut oversized = TcpStream::connect(addr).unwrap();
    oversized
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    oversized
        .write_all(&(16 * 1024u32 + 1).to_le_bytes())
        .unwrap();
    let capped = match oversized.read(&mut [0]) {
        Ok(0) => true,
        Err(error) => error.kind() == io::ErrorKind::ConnectionReset,
        Ok(_) => false,
    };
    shutdown.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
    assert!(matches!(
        valid,
        Ok(WireMessage::ScanCreditGranted {
            granted_bytes: 2048
        })
    ));
    assert!(
        capped,
        "oversized frame length should close the connection without reading its body"
    );
    assert_eq!(seen.load(Ordering::Relaxed), 1);
}

#[test]
fn cleanup_rpcs_survive_an_expired_query_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        for _ in 0..2 {
            let request = read_frame(&mut socket).unwrap();
            assert!(matches!(
                request,
                WireMessage::CancelJob { job_id: 42 } | WireMessage::ClearJob { job_id: 42 }
            ));
            write_frame(&mut socket, &WireMessage::Ack).unwrap();
        }
    });
    let _scope = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    for message in [
        WireMessage::CancelJob { job_id: 42 },
        WireMessage::ClearJob { job_id: 42 },
    ] {
        assert!(matches!(
            send_rpc(&addr.to_string(), &message).unwrap(),
            WireMessage::Ack
        ));
    }
    let error = send_rpc(&addr.to_string(), &WireMessage::ping()).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    peer.join().unwrap();
}

#[test]
fn direct_rpc_auth_precedes_requests_and_limits_pool_reuse() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let token = RpcAuthToken::new("fixture-worker-token");
    let server = start_listener_with_auth(
        listener,
        shutdown.clone(),
        false,
        Some(token.clone().with_additional(["previous-fixture-token"])),
        |_| WireMessage::Ack,
    )
    .unwrap();
    let send = |auth: Option<&RpcAuthToken>| send_rpc_with_auth(&addr, &WireMessage::ping(), auth);
    let assert_denied = |auth: Option<&RpcAuthToken>| {
        let error = send(auth).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Internal);
        assert!(error.message.contains("cluster credentials"));
    };
    assert_denied(None);
    for _ in 0..2 {
        assert!(matches!(send(Some(&token)).unwrap(), WireMessage::Ack));
    }
    assert_denied(None);
    let previous = RpcAuthToken::new("previous-fixture-token");
    assert!(matches!(send(Some(&previous)).unwrap(), WireMessage::Ack));
    let wrong = RpcAuthToken::new("different-fixture-token");
    assert_denied(Some(&wrong));
    server.stop();
    assert!(shutdown.load(Ordering::Acquire));
}

#[test]
fn stop_wakes_an_idle_listener() {
    // Without a wake, each idle reactor finishes its 200 ms poll first: 6 s in total.
    let started = Instant::now();
    for _ in 0..30 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let server =
            start_listener_with_auth(listener, shutdown, true, None, |_| WireMessage::Ack).unwrap();
        // A reply shows that the reactor is running.
        assert!(matches!(
            send_rpc(&addr, &WireMessage::ping()).unwrap(),
            WireMessage::Ack
        ));
        server.stop();
    }
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn stage_rpc_stops_waiting_for_a_silent_worker_at_the_query_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let msg = WireMessage::RunStage {
        stage: goose_distributed::protocol::StageEnvelope {
            job_id: 1,
            stage_id: 1,
            worker_id: 0,
            num_workers: 1,
            plan: Arc::new(goose_exec::PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: goose_ir::Schema::empty(),
            }),
            stage_scans: vec![],
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            split_policy: None,
            memory_limit_bytes: None,
            deadline: goose_vector::QueryDeadline::after_ms(Some(40)),
            tenant: goose_ir::TenantTag::default(),
            max_scan_bytes: None,
        },
        stream_results: false,
        attempt: None,
        outgoing: None,
        query_deadline: goose_vector::QueryDeadline::after_ms(Some(40)),
    };
    // The listener accepts connections in its backlog but sends no response.
    let t = Instant::now();
    let error = send_rpc(&addr, &msg).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(t.elapsed() < Duration::from_secs(1));
}

#[test]
fn transport_pools_scale_with_cpu() {
    assert_eq!(pool_sizes(1), (2, 1));
    assert_eq!(pool_sizes(8), (16, 8));
    assert_eq!(pool_sizes(24), (48, 24));
    assert_eq!(pool_sizes(96), (192, 96));
    assert_eq!(pool_sizes(256), (256, 128));
}

#[test]
fn bulk_shuffle_frames_use_the_transfer_budget() {
    for tag in [
        WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG,
        WireMessage::FETCH_SHUFFLE_BATCH_REPLY_TAG,
    ] {
        assert_eq!(frame_timeout(Some(tag)), TRANSFER_TIMEOUT);
    }
    assert_eq!(frame_timeout(None), FRAME_TIMEOUT);
    assert_eq!(
        frame_timeout(Some(WireMessage::ping().encode()[0])),
        FRAME_TIMEOUT
    );
    let sample_req = FetchChunkRequest {
        job_id: 1,
        exchange_id: 2,
        attempt_id: 3,
        partition_id: 0,
        byte_offset: 0,
        end_offset: 64,
        max_bytes: 64,
        wait_ms: 0,
        pipelined: false,
    };
    for msg in [
        WireMessage::FetchShuffleChunk { req: sample_req },
        WireMessage::FetchShuffleBatch {
            max_total_bytes: 64,
            stop_on_incomplete: false,
            reqs: vec![sample_req],
        },
    ] {
        assert_eq!(reply_timeout(&msg), TRANSFER_TIMEOUT);
        assert_eq!(request_write_timeout(&msg), FRAME_TIMEOUT);
    }
    assert_eq!(reply_timeout(&WireMessage::ping()), FRAME_TIMEOUT);
    // Control requests keep the control frame budget for their write, whatever their reply
    // may take.
    for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
        assert_eq!(request_write_timeout(&msg), FRAME_TIMEOUT);
    }
    assert_eq!(
        reply_timeout(&WireMessage::CancelJob { job_id: 1 }),
        FRAME_TIMEOUT
    );
    assert!(TRANSFER_TIMEOUT > FRAME_TIMEOUT);
}

fn bulk_fetch_reply(bytes: usize) -> WireMessage {
    WireMessage::FetchShuffleChunkReply {
        resp: FetchChunkResponse {
            status: FetchStatus::Eof,
            next_offset: bytes as u64,
            chunks: vec![ChunkPayload::from(vec![7; bytes])],
        },
    }
}

fn frame_bytes(msg: &WireMessage) -> Vec<u8> {
    let payload = msg.encode();
    let mut frame = (payload.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&payload);
    frame
}

/// A connected client and server socket pair.
fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    (client, server)
}

#[test]
fn only_shuffle_transfer_headers_get_the_transfer_deadline() {
    let header = |tag| FrameHeader {
        len: 64,
        tag,
        deadline: Instant::now() + Duration::from_millis(100),
    };
    for tag in [
        WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG,
        WireMessage::FETCH_SHUFFLE_BATCH_REPLY_TAG,
    ] {
        let extended = header(tag).with_transfer_deadline().unwrap();
        let left = extended.deadline.saturating_duration_since(Instant::now());
        assert!(left > TRANSFER_TIMEOUT - Duration::from_secs(5), "{tag}");
    }
    // Results, health, credit and control frames keep the deadline their caller chose.
    for tag in [
        WireMessage::RESULT_BATCH_TAG,
        WireMessage::ping().encode()[0],
        WireMessage::CancelJob { job_id: 1 }.encode()[0],
    ] {
        let original = header(tag);
        let kept = original.with_transfer_deadline().unwrap();
        assert!(kept.deadline == original.deadline, "{tag}");
    }
}

#[test]
fn reading_a_header_does_not_extend_its_deadline() {
    let (mut client, mut server) = socket_pair();
    client
        .write_all(&frame_bytes(&bulk_fetch_reply(64)))
        .unwrap();
    let before = Instant::now();
    let header = TimeoutCache::default()
        .read_header(&mut server, MAX_FRAME_BYTES, Duration::from_millis(100))
        .unwrap();
    assert!(header.deadline <= before + Duration::from_secs(1));
}

#[test]
fn the_transfer_deadline_is_capped_by_the_query_deadline() {
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(200)).enter();
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG,
        deadline: Instant::now(),
    };
    let extended = header.with_transfer_deadline().unwrap();
    assert!(extended.deadline <= Instant::now() + Duration::from_millis(200));
    assert!(
        deadline_after(TRANSFER_TIMEOUT).unwrap() <= Instant::now() + Duration::from_millis(200)
    );
    // A header read under a longer budget does not carry it past the query deadline.
    let outer = FrameHeader {
        len: 64,
        tag: WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let capped = outer.with_transfer_deadline().unwrap();
    assert!(capped.deadline <= Instant::now() + Duration::from_millis(200));
}

#[test]
fn the_transfer_deadline_never_exceeds_the_transfer_budget() {
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::FETCH_SHUFFLE_BATCH_REPLY_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let capped = header.with_transfer_deadline().unwrap();
    assert!(capped.deadline <= Instant::now() + TRANSFER_TIMEOUT);
}

#[test]
fn an_expired_query_deadline_fails_the_transfer_deadline_at_once() {
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let error = header
        .with_transfer_deadline()
        .err()
        .expect("no budget is left");
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
}

#[test]
fn an_expired_query_deadline_stops_a_partial_body_and_releases_its_memory() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&bulk_fetch_reply(4096));
    // The header and half the body arrive; the rest never does.
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(100)).enter();
    let started = Instant::now();
    let error = timeouts
        .read_body_in(&mut server, header, Some(&pool))
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(!is_transient_failure(&error));
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() >= 4096);
}

#[test]
fn an_interrupted_partial_body_fails_as_cancelled_and_releases_its_memory() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&bulk_fetch_reply(4096));
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (blocked, waiting) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let _interrupt = InterruptScope::enter(&[&stop]);
            blocked.send(()).unwrap();
            timeouts.read_body_in(&mut server, header, Some(&pool))
        });
        waiting.recv().unwrap();
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        let error = reader.join().unwrap().unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_peer_closing_mid_body_is_a_transient_failure() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&bulk_fetch_reply(4096));
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    drop(client);
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let error = timeouts
        .read_body_in(&mut server, header, Some(&pool))
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_partial_header_times_out_as_a_transient_failure() {
    let (mut client, mut server) = socket_pair();
    client.write_all(&[9, 0]).unwrap();
    let error = TimeoutCache::default()
        .read_header(&mut server, MAX_FRAME_BYTES, Duration::from_millis(50))
        .err()
        .expect("a partial header must not decode");
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
}

#[test]
fn transient_failures_exclude_peer_replies_cancellation_and_local_errors() {
    use crate::distributed::DistributedError;
    for kind in [
        io::ErrorKind::TimedOut,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::UnexpectedEof,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::BrokenPipe,
    ] {
        assert!(
            is_transient_failure(&link_error("TCP read", io::Error::from(kind))),
            "{kind:?}"
        );
    }
    // A local failure that a fresh connection cannot fix.
    assert!(!is_transient_failure(&link_error(
        "TCP connect",
        io::Error::new(io::ErrorKind::InvalidInput, "invalid address")
    )));
    // A transport error without an I/O cause, even with a timeout-like message.
    assert!(!is_transient_failure(&exn::Exn::new(
        DistributedError::transport("TCP read payload error: timed out")
    )));
    assert!(!is_transient_failure(&exn::Exn::new(
        DistributedError::cancelled("Query deadline expired")
    )));
    let reply = unwrap_rpc_response(
        "worker",
        WireMessage::error(
            goose_ir::ErrorCode::Transport,
            "Committed producer output is unavailable",
        ),
    )
    .unwrap_err();
    assert!(!is_transient_failure(&reply));
    // Oversized frames and unresolvable addresses are permanent.
    let (mut client, mut server) = socket_pair();
    client
        .write_all(&frame_bytes(&bulk_fetch_reply(4096)))
        .unwrap();
    let oversized = TimeoutCache::default()
        .read_header(&mut server, 64, TRANSFER_TIMEOUT)
        .err()
        .expect("an oversized frame must be rejected");
    assert!(!is_transient_failure(&oversized));
    let unresolvable = send_rpc("not-an-address", &WireMessage::ping()).unwrap_err();
    assert!(!is_transient_failure(&unresolvable));
}

/// How long a test waits for a step that should take milliseconds, so a regression fails
/// the test instead of hanging it.
const TEST_STEP: Duration = Duration::from_secs(10);

#[test]
fn an_interrupt_scope_stops_a_blocked_reply_wait() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let (requested, waiting) = std::sync::mpsc::channel();
    let (observed, release) = std::sync::mpsc::channel::<()>();
    thread::scope(|scope| {
        // Owned by the scope body, so a failed assertion drops it and frees the server.
        let observed = observed;
        let server = scope.spawn(move || {
            // Read the request but never reply. The connection stays open until the test
            // has seen the cancellation, so only the interrupt can end the wait.
            let mut peer = accept_within(&listener, TEST_STEP).expect("the RPC connects");
            let request = read_frame(&mut peer).unwrap();
            assert!(matches!(request, WireMessage::Ping { .. }));
            requested.send(()).unwrap();
            let _ = release.recv_timeout(TEST_STEP);
            drop(peer);
        });
        let rpc = scope.spawn(|| {
            // A backstop: a broken interrupt fails the assertions below instead of hanging.
            let _backstop = goose_vector::QueryDeadline::after_ms(Some(30_000)).enter();
            let _interrupt = InterruptScope::enter(&[&stop]);
            send_rpc(&addr, &WireMessage::ping())
        });
        waiting
            .recv_timeout(TEST_STEP)
            .expect("the server reads the request");
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        let error = rpc.join().unwrap().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(!is_transient_failure(&error));
        drop(observed);
        server.join().unwrap();
    });
}

#[test]
fn listener_credit_and_transfer_pools_are_bounded_separately() {
    assert_eq!(credit_pool_size(1), 1);
    assert_eq!(credit_pool_size(8), 8);
    assert_eq!(credit_pool_size(64), 64);
    assert_eq!(credit_pool_size(256), 64);
    assert_eq!(pool_sizes(256).1, 128);
}

#[test]
fn split_listener_addresses_are_scoped_to_the_job() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let pool = ConnectionPool::default();
    let first = pool
        .checkout(&addr, &ConnectionScope::current(Some(1)))
        .unwrap();
    let local = first.local_addr().unwrap();
    let (_old, _) = listener.accept().unwrap();
    pool.release(&addr, ConnectionScope::current(Some(1)), first);
    assert_ne!(
        pool.checkout(&addr, &ConnectionScope::current(Some(2)))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
    assert_eq!(
        pool.checkout(&addr, &ConnectionScope::current(Some(1)))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
}

#[test]
fn reused_socket_closed_for_writing_retries_on_a_fresh_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let scope = ConnectionScope::default();
    let pool = ConnectionPool::default();
    let old = pool.checkout(&addr, &scope).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    old.shutdown(std::net::Shutdown::Write).unwrap();
    pool.release(&addr, scope.clone(), old);
    let ping = WireMessage::ping();
    let (prefix, body) = ping.payload_parts();
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let (_fresh, reused) = pool
        .send_request(&addr, &scope, &prefix, &body, deadline)
        .unwrap();
    assert!(!reused);
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    let (mut peer, _) = listener.accept().unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::Ping { .. }
    ));
}

#[test]
fn checkout_reuses_live_socket_and_discards_clean_eof() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let pool = ConnectionPool::default();
    let stream = pool
        .checkout(&addr, &ConnectionScope::current(None))
        .unwrap();
    let local = stream.local_addr().unwrap();
    let (peer, _) = listener.accept().unwrap();
    pool.release(&addr, ConnectionScope::current(None), stream);
    let stream = pool
        .checkout(&addr, &ConnectionScope::current(None))
        .unwrap();
    assert_eq!(stream.local_addr().unwrap(), local);
    drop(peer);
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(stream.peek(&mut [0]).unwrap(), 0);
    pool.release(&addr, ConnectionScope::current(None), stream);
    assert_ne!(
        pool.checkout(&addr, &ConnectionScope::current(None))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
}

#[test]
fn shuffle_saturation_preserves_control_frames_and_recovers_on_the_same_socket() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let bulk = WireMessage::FetchShuffleChunkReply {
        resp: FetchChunkResponse {
            status: FetchStatus::MoreData,
            next_offset: 8192,
            chunks: vec![ChunkPayload::from(vec![42; 8192])],
        },
    };
    {
        let _slot = scheduler
            .network
            .try_acquire(&goose_ir::TenantTag::default(), 1)
            .unwrap();
        {
            let _deadline = goose_vector::QueryDeadline::after_ms(Some(50)).enter();
            assert_eq!(
                write_frame(&mut client, &bulk).unwrap_err().code,
                goose_ir::ErrorCode::Cancelled
            );
        }
        write_frame(&mut client, &WireMessage::ping()).unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::Ping { .. }
        ));
        write_frame(&mut client, &WireMessage::CancelJob { job_id: 1 }).unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::CancelJob { job_id: 1 }
        ));
    }
    write_frame(&mut client, &bulk).unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::FetchShuffleChunkReply { resp } if resp.chunks.len() == 1 && resp.chunks[0].len() == 8192
    ));
    assert_eq!(scheduler.network.available(), 1);
}

#[test]
fn worker_serves_control_requests_while_bulk_replies_wait_for_network_admission() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let tag = goose_ir::TenantTag::default();
    let slot = scheduler.network.try_acquire(&tag, 1).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let node = start_listener(listener, shutdown.clone(), false, |msg| match msg {
        WireMessage::FetchShuffleChunk { .. } => WireMessage::FetchShuffleChunkReply {
            resp: FetchChunkResponse {
                status: FetchStatus::Eof,
                next_offset: 4096,
                chunks: vec![ChunkPayload::from(vec![9; 4096])],
            },
        },
        _ => WireMessage::Ack,
    })
    .unwrap();
    let request = WireMessage::FetchShuffleChunk {
        req: FetchChunkRequest {
            job_id: 1,
            exchange_id: 1,
            attempt_id: 0,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 65_536,
            wait_ms: 0,
            pipelined: false,
        },
    };
    let mut clients = Vec::new();
    for _ in 0..pool_sizes(host_cpus()).0 + 2 {
        let mut stream = TcpStream::connect(addr).unwrap();
        write_frame(&mut stream, &request).unwrap();
        clients.push(stream);
    }
    let until = Instant::now() + Duration::from_secs(5);
    while scheduler.network.statistics().queued < pool_sizes(host_cpus()).1 {
        assert!(Instant::now() < until, "bulk handlers did not saturate");
        thread::yield_now();
    }
    let mut control = TcpStream::connect(addr).unwrap();
    for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
        write_frame(&mut control, &msg).unwrap();
        assert!(matches!(
            read_frame_bounded(&mut control, MAX_FRAME_BYTES, Duration::from_secs(2)).unwrap(),
            WireMessage::Ack
        ));
    }
    drop(slot);
    for mut stream in clients {
        assert!(matches!(
            read_frame(&mut stream).unwrap(),
            WireMessage::FetchShuffleChunkReply { resp } if resp.chunks.len() == 1 && resp.chunks[0].len() == 4096
        ));
    }
    // Reusing a data connection must not reuse the previous query's tenant.
    let WireMessage::FetchShuffleChunk { req } = request else {
        unreachable!()
    };
    for id in ["read-a", "read-b"] {
        let tenant = goose_ir::TenantTag::new(id, 250).unwrap();
        let fetcher = DataLaneShuffleFetcher::for_tenant(None, None, tenant.clone());
        fetcher.fetch_remote(&addr.to_string(), req).unwrap();
        let usage = scheduler.network_receive.snapshot();
        let row = usage.iter().find(|row| row.tenant_id == id).unwrap();
        assert_eq!(row.weight, tenant.weight());
        assert_eq!(row.completed_ops, 1);
    }
    shutdown.store(true, Ordering::Release);
    node.join().unwrap();
    assert_eq!(scheduler.network.available(), 1);
    assert_eq!(scheduler.network_receive.available(), 1);
}

#[test]
fn bounded_worker_rpc_pool_handles_burst_above_pool_size_and_joins_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
        WireMessage::Ping { .. } => WireMessage::Pong {
            instance_id: 1,
            cpu_cores: 4,
            slot_capacity: 8,
            active_tasks: 0,
        },
        other => WireMessage::error(
            goose_ir::ErrorCode::Internal,
            format!("unexpected message: {other:?}"),
        ),
    })
    .unwrap();

    // Fire more concurrent TCP connections than RPC threads to verify
    // burst queueing without deadlocking or spawning unbounded threads.
    let burst = pool_sizes(host_cpus()).0 + 56;
    let ok_count = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..burst {
            let addr = &addr;
            let ok_count = &ok_count;
            s.spawn(move || {
                let mut stream = connect(addr).unwrap();
                write_frame(&mut stream, &WireMessage::ping()).unwrap();
                let resp = read_frame(&mut stream).unwrap();
                assert!(matches!(resp, WireMessage::Pong { cpu_cores: 4, .. }));
                ok_count.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(ok_count.load(Ordering::Relaxed), burst);

    let t0 = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "bounded RPC pool listener must join cleanly on shutdown"
    );
}

#[test]
fn stage_pool_prevents_shuffle_deadlock_above_rpc_pool_size() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let addr_for_handler = addr.clone();
    let shutdown = Arc::new(AtomicBool::new(false));
    let pushed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pushed_handler = Arc::clone(&pushed);
    let handle = start_listener(
        listener,
        Arc::clone(&shutdown),
        false,
        move |msg| match msg {
            WireMessage::RunStage { stage, .. } => {
                // Blocking stage pulls shuffle data from the SAME worker listener.
                // Because RunStage runs on the separate stage-execution pool, fast leaf
                // FetchShuffleChunk RPCs never deadlock behind 64+ active stages.
                let fetch = WireMessage::FetchShuffleChunk {
                    req: FetchChunkRequest {
                        job_id: stage.job_id,
                        exchange_id: 1,
                        attempt_id: 1,
                        partition_id: 0,
                        byte_offset: 0,
                        end_offset: u64::MAX,
                        max_bytes: 4096,
                        wait_ms: 0,
                        pipelined: false,
                    },
                };
                if let Err(e) = send_data_rpc(&addr_for_handler, &fetch, None) {
                    return WireMessage::error(e.code, e.message.clone());
                }
                WireMessage::Ack
            }
            WireMessage::FetchShuffleChunk { .. } => {
                pushed_handler.fetch_add(1, Ordering::Relaxed);
                WireMessage::FetchShuffleChunkReply {
                    resp: FetchChunkResponse {
                        status: FetchStatus::Eof,
                        next_offset: 5,
                        chunks: vec![ChunkPayload::from(b"chunk".to_vec())],
                    },
                }
            }
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        },
    )
    .unwrap();

    let burst = pool_sizes(host_cpus()).0 + 24;
    let ok_count = std::sync::atomic::AtomicUsize::new(0);
    let empty_plan = crate::planner::PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: goose_ir::Schema::empty(),
    };
    std::thread::scope(|s| {
        for i in 0..burst {
            let addr = &addr;
            let ok_count = &ok_count;
            let plan = empty_plan.clone();
            s.spawn(move || {
                let mut stream = connect(addr).unwrap();
                write_frame(
                    &mut stream,
                    &WireMessage::RunStage {
                        stage: goose_distributed::protocol::StageEnvelope {
                            job_id: i as u64 + 1,
                            stage_id: 1,
                            worker_id: 0,
                            num_workers: 1,
                            plan: plan.into(),
                            stage_scans: Vec::new(),
                            incoming_shuffle: None,
                            incoming_object_store_exchanges: Vec::new(),
                            incoming_exchanges: Vec::new(),
                            deadline: Default::default(),
                            tenant: goose_ir::TenantTag::default(),
                            max_scan_bytes: None,
                            split_policy: None,
                            memory_limit_bytes: None,
                        },
                        stream_results: false,
                        attempt: None,
                        outgoing: None,
                        query_deadline: Default::default(),
                    },
                )
                .unwrap();
                let resp = read_frame(&mut stream).unwrap();
                assert!(matches!(resp, WireMessage::Ack), "unexpected: {resp:?}");
                ok_count.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(ok_count.load(Ordering::Relaxed), burst);
    assert_eq!(pushed.load(Ordering::Relaxed), burst);

    let t0 = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "worker listener with stage pool must join cleanly on shutdown"
    );
}

#[test]
fn unserved_silent_connection_times_out_within_initial_window() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle =
        start_listener(listener, Arc::clone(&shutdown), true, |_| WireMessage::Ack).unwrap();

    let mut silent = connect(&addr).unwrap();
    silent
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let t0 = Instant::now();
    let mut buf = [0u8; 1];
    let n = silent.read(&mut buf).unwrap();
    assert_eq!(n, 0, "silent unserved socket should be closed with EOF");
    assert!(
        t0.elapsed() < Duration::from_secs(4),
        "unserved split connection must not hold thread for 60s (took {:?})",
        t0.elapsed()
    );

    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
}

#[test]
fn reused_keepalive_connection_is_not_delayed_by_silent_idle_peers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
        WireMessage::Ping { .. } => WireMessage::Ack,
        WireMessage::FetchShuffleChunk { .. } => WireMessage::FetchShuffleChunkReply {
            resp: FetchChunkResponse {
                status: FetchStatus::MoreData,
                next_offset: 640,
                chunks: vec![ChunkPayload::from(vec![11; 640])],
            },
        },
        other => WireMessage::error(
            goose_ir::ErrorCode::Internal,
            format!("unexpected message: {other:?}"),
        ),
    })
    .unwrap();

    // Keep more silent keep-alive sockets open than RPC worker threads so any timed peek
    // loop on idle connections would stall every subsequent round-trip on the active socket.
    let silent_count = pool_sizes(host_cpus()).0 + 16;
    let mut silent_peers = Vec::with_capacity(silent_count);
    for _ in 0..silent_count {
        let mut stream = connect(&addr).unwrap();
        stream.set_nodelay(true).unwrap();
        write_frame(&mut stream, &WireMessage::ping()).unwrap();
        assert!(matches!(read_frame(&mut stream).unwrap(), WireMessage::Ack));
        silent_peers.push(stream);
    }

    let mut active = connect(&addr).unwrap();
    active.set_nodelay(true).unwrap();
    let fetch = WireMessage::FetchShuffleChunk {
        req: FetchChunkRequest {
            job_id: 7,
            exchange_id: 2,
            attempt_id: 1,
            partition_id: 3,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 65_536,
            wait_ms: 0,
            pipelined: false,
        },
    };
    let t0 = Instant::now();
    for _ in 0..200 {
        write_frame(&mut active, &fetch).unwrap();
        assert!(matches!(
            read_frame(&mut active).unwrap(),
            WireMessage::FetchShuffleChunkReply { .. }
        ));
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "200 sequential reused-socket shuffle pulls took {elapsed:?} with {silent_count} silent peers"
    );

    let t_stop = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
    assert!(
        t_stop.elapsed() < Duration::from_secs(1),
        "listener with silent keep-alive peers must shut down promptly without unpark"
    );
    drop(active);
    drop(silent_peers);
}

#[test]
fn pull_committed_chunks_set_nodelay_and_complete_without_nagle_stalls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let single_chunk = ChunkPayload::from(vec![0x5Au8; 256]);
    let batch_chunk = ChunkPayload::from(vec![0xA5u8; 64]);
    let single_srv = single_chunk.clone();
    let batch_srv = batch_chunk.clone();
    let handle = start_listener(
        listener,
        Arc::clone(&shutdown),
        false,
        move |msg| match msg {
            WireMessage::FetchShuffleChunk { req } if req.max_bytes == 1 => {
                WireMessage::FetchShuffleChunkReply {
                    resp: FetchChunkResponse {
                        status: FetchStatus::MoreData,
                        next_offset: 256,
                        chunks: vec![single_srv.clone()],
                    },
                }
            }
            WireMessage::FetchShuffleChunk { req } => WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::MoreData,
                    next_offset: u64::from(req.max_bytes) * 64,
                    chunks: vec![batch_srv.clone(); req.max_bytes as usize],
                },
            },
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        },
    )
    .unwrap();

    let mut client = connect(&addr).unwrap();
    assert!(
        client.nodelay().unwrap(),
        "connect() must enable TCP_NODELAY"
    );

    let t0 = Instant::now();
    for seq in 0..50u64 {
        write_frame(
            &mut client,
            &WireMessage::FetchShuffleChunk {
                req: FetchChunkRequest {
                    job_id: 1,
                    exchange_id: 1,
                    attempt_id: 1,
                    partition_id: 0,
                    byte_offset: seq * 256,
                    end_offset: u64::MAX,
                    max_bytes: 1,
                    wait_ms: 0,
                    pipelined: false,
                },
            },
        )
        .unwrap();
        match read_frame(&mut client).unwrap() {
            WireMessage::FetchShuffleChunkReply { resp } => {
                assert_eq!(resp.chunks.len(), 1);
                assert_eq!(resp.chunks[0].len(), 256);
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }
    for batch_len in [16usize, 64usize] {
        for _ in 0..25 {
            write_frame(
                &mut client,
                &WireMessage::FetchShuffleChunk {
                    req: FetchChunkRequest {
                        job_id: 1,
                        exchange_id: 1,
                        attempt_id: 1,
                        partition_id: 0,
                        byte_offset: 0,
                        end_offset: u64::MAX,
                        max_bytes: batch_len as u32,
                        wait_ms: 0,
                        pipelined: false,
                    },
                },
            )
            .unwrap();
            match read_frame(&mut client).unwrap() {
                WireMessage::FetchShuffleChunkReply { resp } => {
                    assert_eq!(resp.chunks.len(), batch_len);
                    assert_eq!(resp.chunks[0].len(), 64);
                }
                other => panic!("unexpected response: {other:?}"),
            }
        }
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "100 sequential single/batch committed chunk pulls took {elapsed:?} (possible Nagle/Delayed-ACK stall)"
    );

    shutdown.store(true, Ordering::Release);
    drop(client);
    handle.join().unwrap();
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    let (server, _) = listener.accept().unwrap();
    (client, server)
}

#[test]
fn timeout_cache_reuses_socket_settings_across_frames() {
    let (mut client, mut server) = tcp_pair();
    let writer_handle = thread::spawn(move || {
        let mut tx = TimeoutCache::default();
        for i in 0..64u64 {
            tx.write_frame(&mut client, &WireMessage::CancelJob { job_id: i })
                .unwrap();
        }
        tx.write_sets
    });

    let mut rx = TimeoutCache::default();
    for i in 0..64u64 {
        let header = match rx
            .read_header_with_poll(&mut server, Duration::from_secs(5), 256, FRAME_TIMEOUT)
            .unwrap()
        {
            PollHeader::Frame(h) => h,
            _ => panic!("expected frame {i}"),
        };
        let msg = rx.read_body(&mut server, header).unwrap();
        assert!(matches!(msg, WireMessage::CancelJob { job_id } if job_id == i));
    }
    let write_sets = writer_handle.join().unwrap();
    assert_eq!(write_sets, 1, "expected 1 SO_SNDTIMEO across 64 writes");
    assert_eq!(
        rx.read_sets, 1,
        "expected 1 SO_RCVTIMEO across 64 poll+reads"
    );
}

#[test]
fn timeout_cache_extends_poll_timeout_for_an_incomplete_header() {
    let (mut client, mut server) = tcp_pair();
    let payload = WireMessage::OpenDataChannel.encode();
    let len = (payload.len() as u32).to_le_bytes();
    client.write_all(&len[..2]).unwrap();

    // Wait for the reader to switch from the short poll to the frame deadline.
    // A fixed pause could let the writer finish before the reader even started.
    #[cfg(unix)]
    let socket = server.try_clone().unwrap();
    #[cfg(windows)]
    let reader_ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    #[cfg(windows)]
    let writer_ready = std::sync::Arc::clone(&reader_ready);
    let writer = thread::spawn(move || {
        #[cfg(unix)]
        {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !socket
                .read_timeout()
                .unwrap()
                .is_some_and(|t| t > Duration::from_secs(1))
            {
                assert!(
                    Instant::now() < deadline,
                    "frame timeout was never installed"
                );
                thread::park_timeout(Duration::from_millis(1));
            }
        }
        #[cfg(windows)]
        {
            // Winsock stores SO_RCVTIMEO per duplicated socket handle, so a
            // cloned handle cannot observe the reader's updated timeout. Sync
            // on the barrier right before the reader starts, then wait well
            // past the 15ms poll timeout so the reader must install
            // FRAME_TIMEOUT to avoid failing with TimedOut.
            writer_ready.wait();
            let resume_at = Instant::now() + Duration::from_millis(150);
            while let Some(remaining) = resume_at.checked_duration_since(Instant::now()) {
                thread::park_timeout(remaining);
            }
        }
        client.write_all(&len[2..]).unwrap();
        client.write_all(&payload).unwrap();
    });
    let mut rx = TimeoutCache::default();
    #[cfg(windows)]
    reader_ready.wait();
    let PollHeader::Frame(header) = rx
        .read_header_with_poll(&mut server, Duration::from_millis(15), 256, FRAME_TIMEOUT)
        .unwrap()
    else {
        panic!("expected a complete frame");
    };
    assert!(
        rx.read_sets >= 2,
        "expected both poll timeout and extended frame timeout to be installed"
    );
    assert!(matches!(
        rx.read_body(&mut server, header).unwrap(),
        WireMessage::OpenDataChannel
    ));
    writer.join().unwrap();
}

#[test]
fn timeout_cache_shortens_a_long_socket_timeout_for_a_nearer_deadline() {
    let (_client, mut server) = tcp_pair();
    let mut rx = TimeoutCache::default();
    rx.ensure_read_timeout(&server, Duration::from_secs(5))
        .unwrap();
    let err = rx
        .read_header(&mut server, 256, Duration::from_millis(30))
        .err()
        .expect("short deadline must time out");
    assert_eq!(err.code, goose_ir::ErrorCode::Transport);
    // The OS rounds socket timeouts to its timer resolution.
    assert!(server.read_timeout().unwrap().unwrap() < Duration::from_secs(1));
}

#[test]
fn zero_frame_length_is_corruption_even_when_the_peer_closes_before_the_tag() {
    let (mut client, mut server) = tcp_pair();
    client.write_all(&0u32.to_le_bytes()).unwrap();
    drop(client);
    let corrupt = TimeoutCache::default()
        .read_header(&mut server, 256, Duration::from_secs(5))
        .err()
        .expect("zero-length frame must fail");
    assert_eq!(corrupt.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn idle_pool_retains_four_sockets_per_peer_across_64_peers() {
    let host = goose_ir::GlobalContext::isolated().build();
    let _host = host.enter();
    const PEERS: usize = 64;
    let now = Instant::now();
    let scope = ConnectionScope::default;
    let mut idle: Vec<IdleEntry<usize>> = Vec::new();
    for round in 0..4 {
        for peer in 0..PEERS {
            let id = round * PEERS + peer;
            assert!(retain_idle(
                &mut idle,
                &format!("w{peer}:7000"),
                scope(),
                now,
                id
            ));
        }
    }
    // Rotating through every peer keeps all 256 sockets without FIFO eviction.
    assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
    assert!(idle.iter().enumerate().all(|(i, entry)| entry.3 == i));
    for peer in 0..PEERS {
        let addr = format!("w{peer}:7000");
        assert_eq!(idle.iter().filter(|entry| entry.0 == addr).count(), 4);
    }
    // A new endpoint evicts the oldest socket at the global cap.
    assert!(retain_idle(&mut idle, "new:7000", scope(), now, usize::MAX));
    assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
    assert_eq!(idle[0].3, 1);
    assert_eq!(idle.last().map(|entry| entry.3), Some(usize::MAX));
}

#[test]
fn idle_pool_caps_one_peer_and_expires_stale_sockets() {
    let start = Instant::now();
    let mut idle: Vec<IdleEntry<usize>> = Vec::new();
    for id in 0..MAX_IDLE_PER_PEER {
        assert!(retain_idle(
            &mut idle,
            "hot:1",
            ConnectionScope::default(),
            start,
            id
        ));
    }
    assert!(!retain_idle(
        &mut idle,
        "hot:1",
        ConnectionScope::default(),
        start,
        99
    ));
    assert!(retain_idle(
        &mut idle,
        "hot:1",
        ConnectionScope::current(Some(7)),
        start,
        100
    ));
    assert_eq!(idle.len(), MAX_IDLE_PER_PEER);
    let later = start + IDLE_CONNECTION_TTL + Duration::from_millis(1);
    assert!(retain_idle(
        &mut idle,
        "cold:1",
        ConnectionScope::default(),
        later,
        101
    ));
    assert_eq!(idle.len(), 1);
    assert_eq!(idle[0].3, 101);
}

#[test]
fn rpc_reply_in_query_pool_succeeds_when_process_receive_pool_is_full() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(1 << 30))
        .build();
    let _host = host.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let process_pool = goose_distributed::DistributedGlobalContext::of(&host).receive_pool();
    assert_eq!(process_pool.limit_bytes(), MAX_FRAME_BYTES);
    let mut pinned = goose_exec::MemoryReservation::new(Some(process_pool.clone()), "fill process");
    pinned.try_resize(process_pool.limit_bytes()).unwrap();

    let payload = vec![7u8; MAX_SPLIT_FRAME_BYTES + 1024];
    let serve_once = |payload: Vec<u8>| {
        let reply_msg = WireMessage::FetchShuffleChunkReply {
            resp: FetchChunkResponse {
                status: FetchStatus::Eof,
                next_offset: payload.len() as u64,
                chunks: vec![ChunkPayload::from(payload)],
            },
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut tc = TimeoutCache::default();
            let req = tc
                .read_frame_bounded(&mut stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
                .unwrap();
            assert!(matches!(req, WireMessage::Ping { .. }));
            tc.write_frame(&mut stream, &reply_msg).unwrap();
        });
        (addr, handle)
    };

    let (addr1, server1) = serve_once(payload.clone());
    let query_pool = goose_exec::MemoryPool::new(4 * MAX_FRAME_BYTES);
    let got = send_rpc_typed_in_pool(&addr1, &WireMessage::ping(), &query_pool).unwrap();
    assert!(matches!(
        got,
        WireMessage::FetchShuffleChunkReply { resp } if resp.chunks.len() == 1 && resp.chunks[0].len() == payload.len()
    ));
    assert_eq!(query_pool.reserved_bytes(), 0);
    server1.join().unwrap();

    // Use a fresh endpoint so the pooled keep-alive socket from `addr1` cannot race
    // server-side close (`ErrorCode::Transport`) before reading the oversized reply.
    let (addr2, server2) = serve_once(payload);
    let err = send_rpc(&addr2, &WireMessage::ping()).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    drop(pinned);
    server2.join().unwrap();
}

#[test]
fn process_receive_pool_scales_with_host_memory_up_to_four_frames() {
    let small_host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(512 << 20))
        .build();
    let dist = goose_distributed::DistributedGlobalContext::for_host(&small_host);
    assert_eq!(
        dist.receive_pool().limit_bytes(),
        ((512 << 20) / 8).clamp(MAX_FRAME_BYTES, 4 * MAX_FRAME_BYTES)
    );

    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(16 << 30))
        .build();
    let _host = host.enter();
    assert_eq!(
        goose_distributed::DistributedGlobalContext::of(&host)
            .receive_pool()
            .limit_bytes(),
        4 * MAX_FRAME_BYTES
    );
}

#[test]
fn a_spent_attempt_deadline_fails_at_once_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let ping = WireMessage::ping();
    let (prefix, body) = ping.payload_parts();
    let error = ConnectionPool::default()
        .send_request(
            &addr,
            &ConnectionScope::default(),
            &prefix,
            &body,
            Instant::now(),
        )
        .err()
        .expect("no time is left");
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "a spent deadline must not connect"
    );
    assert!(remaining_before(Instant::now(), "Reply").is_err());
    let left = remaining_before(Instant::now() + Duration::from_secs(1), "Reply").unwrap();
    assert!(left > Duration::ZERO && left <= Duration::from_secs(1));
    // The query deadline caps the attempt deadline.
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let error = remaining_before(Instant::now() + Duration::from_secs(1), "Reply").unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
}

#[test]
fn connecting_and_authenticating_stay_within_the_attempt_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (done, finished) = std::sync::mpsc::channel::<()>();
    thread::scope(|scope| {
        // Owned by the scope body, so a failed assertion drops it and frees the server.
        let done = done;
        let server = scope.spawn(move || {
            // Accept the connection but never answer its authentication.
            let peer = accept_within(&listener, TEST_STEP);
            let _ = finished.recv_timeout(TEST_STEP);
            drop(peer);
        });
        let token = RpcAuthToken::new("test-token");
        let ping = WireMessage::ping();
        let (prefix, body) = ping.payload_parts();
        let started = Instant::now();
        let error = ConnectionPool::default()
            .send_request(
                &addr,
                &ConnectionScope::with_token(None, Some(&token)),
                &prefix,
                &body,
                Instant::now() + Duration::from_millis(200),
            )
            .err()
            .expect("authentication cannot finish");
        // Well within the connect timeout the authentication would otherwise get.
        assert!(started.elapsed() < CONNECT_TIMEOUT / 2);
        assert!(is_transient_failure(&error));
        drop(done);
        server.join().unwrap();
    });
}

#[test]
fn cancelling_a_job_stops_its_blocked_reply_and_releases_the_payload() {
    struct Charged {
        bytes: Vec<u8>,
        _charge: goose_exec::MemoryReservation,
    }
    impl AsRef<[u8]> for Charged {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    const REPLY_BYTES: usize = 64 << 20;
    let pool = goose_exec::MemoryPool::new(2 * REPLY_BYTES);
    let cancelled = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let job_cancelled = Arc::clone(&cancelled);
    let scopes: TransferScopes = Arc::new(move |job| {
        (job == 7).then(|| {
            (
                Arc::clone(&job_cancelled),
                goose_vector::QueryDeadline::default(),
            )
        })
    });
    let (replied, reply_ready) = std::sync::mpsc::channel();
    let reply_pool = pool.clone();
    let server = start_stage_listener(
        listener,
        shutdown.clone(),
        false,
        None,
        Some(scopes),
        move |msg, _| {
            assert!(matches!(
                msg,
                WireMessage::FetchShuffleChunk {
                    req: FetchChunkRequest { job_id: 7, .. }
                }
            ));
            let mut charge = goose_exec::MemoryReservation::new(Some(reply_pool.clone()), "reply");
            charge.try_grow(REPLY_BYTES).unwrap();
            let _ = replied.send(());
            WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::Eof,
                    next_offset: REPLY_BYTES as u64,
                    chunks: vec![ChunkPayload::from_owner(Charged {
                        bytes: vec![1; REPLY_BYTES],
                        _charge: charge,
                    })],
                },
            }
        },
    )
    .unwrap();
    let mut client = TcpStream::connect(addr).unwrap();
    write_frame(&mut client, &test_fetch(7)).unwrap();
    let mut listener = ListenerGuard(shutdown, Some(server));
    reply_ready.recv_timeout(TEST_STEP).unwrap();
    assert_eq!(pool.reserved_bytes(), REPLY_BYTES);
    // Wait until the reply is actually on the wire, so the cancellation stops a write in
    // progress rather than one that has not started.
    client.set_read_timeout(Some(TEST_STEP)).unwrap();
    let mut received = vec![0; 64 << 10];
    let mut total = client.read(&mut received).unwrap();
    assert!(total > 0, "the reply has started");
    // The client reads no further, so the reply write blocks once the socket buffers fill.
    cancelled.store(true, Ordering::Release);
    let started = Instant::now();
    while pool.reserved_bytes() != 0 {
        assert!(
            started.elapsed() < TEST_STEP,
            "a cancelled job's reply must stop well before the transfer timeout"
        );
        thread::sleep(Duration::from_millis(1));
    }
    // The reply was cut short: the connection ends before the whole payload arrived.
    loop {
        match client.read(&mut received) {
            Ok(0) | Err(_) => break,
            Ok(read) => total += read,
        }
    }
    assert!(
        total < REPLY_BYTES,
        "the cancelled reply was not sent in full"
    );
    drop(client);
    let server = listener.1.take().unwrap();
    listener.0.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
}

/// Stops a listener however the test ends, so a failed assertion cannot leave it serving.
struct ListenerGuard(Arc<AtomicBool>, Option<thread::JoinHandle<()>>);

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
        if let Some(server) = self.1.take() {
            server.thread().unpark();
            let _ = server.join();
        }
    }
}

fn test_fetch(job_id: u64) -> WireMessage {
    WireMessage::FetchShuffleChunk {
        req: FetchChunkRequest {
            job_id,
            exchange_id: 2,
            attempt_id: 1,
            partition_id: 0,
            byte_offset: 0,
            end_offset: 64,
            max_bytes: 64,
            wait_ms: 0,
            pipelined: false,
        },
    }
}

/// A stage listener whose shuffle transfers resolve their job through `scopes`. It records
/// every message it handles and acknowledges each.
fn scoped_listener(
    scopes: TransferScopes,
) -> (String, Arc<Mutex<Vec<WireMessage>>>, ListenerGuard) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handled = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&handled);
    let server = start_stage_listener(
        listener,
        shutdown.clone(),
        false,
        None,
        Some(scopes),
        move |msg, _| {
            seen.lock().push(msg);
            WireMessage::Ack
        },
    )
    .unwrap();
    (addr, handled, ListenerGuard(shutdown, Some(server)))
}

fn expect_cancelled(reply: WireMessage) {
    match reply {
        WireMessage::Error { code, .. } => assert_eq!(code, goose_ir::ErrorCode::Cancelled),
        other => panic!("expected a cancellation reply, got {other:?}"),
    }
}

#[test]
fn transfers_of_stopped_or_absent_jobs_get_an_error_reply() {
    // Job 7 is cancelled, job 9 is past its query deadline and job 8 is gone. Each reply
    // reports that, although the job scope it belongs to has already stopped.
    let scopes: TransferScopes = Arc::new(|job| match job {
        7 => Some((
            Arc::new(AtomicBool::new(true)),
            goose_vector::QueryDeadline::default(),
        )),
        9 => Some((
            Arc::default(),
            goose_vector::QueryDeadline::after_ms(Some(0)),
        )),
        _ => None,
    });
    let (addr, handled, _listener) = scoped_listener(scopes);
    for job in [7, 9] {
        let mut client = TcpStream::connect(&addr).unwrap();
        write_frame(&mut client, &test_fetch(job)).unwrap();
        expect_cancelled(read_frame(&mut client).unwrap());
    }
    // A job the worker does not know is reported as lost, like the inbox does.
    let mut client = TcpStream::connect(&addr).unwrap();
    write_frame(&mut client, &test_fetch(8)).unwrap();
    match read_frame(&mut client).unwrap() {
        WireMessage::Error { code, message, .. } => {
            assert_eq!(code, goose_ir::ErrorCode::Transport);
            assert!(message.contains("missing"), "{message}");
        }
        other => panic!("expected a lost-job reply, got {other:?}"),
    }
    assert!(handled.lock().is_empty());
}

#[test]
fn a_transfer_waiting_for_admission_holds_no_connection() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let bulk = bulk_fetch_reply(64);
    let (prefix, body) = bulk.payload_parts();
    let pool = ConnectionPool::default();
    {
        let _slot = scheduler
            .network
            .try_acquire(&goose_ir::TenantTag::default(), 1)
            .unwrap();
        let error = pool
            .send_request(
                &addr,
                &ConnectionScope::default(),
                &prefix,
                &body,
                Instant::now() + Duration::from_millis(200),
            )
            .err()
            .expect("admission is never granted");
        assert!(error.message.contains("admission"), "{error:?}");
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "no connection is taken before admission"
        );
    }
    // Once admitted, the request connects and is sent.
    let (conn, reused) = pool
        .send_request(
            &addr,
            &ConnectionScope::default(),
            &prefix,
            &body,
            Instant::now() + TEST_STEP,
        )
        .unwrap();
    assert!(!reused);
    let mut peer = accept_within(&listener, TEST_STEP).unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::FetchShuffleChunkReply { .. }
    ));
    drop(conn);
    assert_eq!(scheduler.network.available(), 1);
}

#[test]
fn an_abandonable_wait_ends_at_its_deadline_or_interrupt() {
    // The operation outlives every wait below; it ends on its own once released.
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let blocked = Arc::new(Mutex::new(blocked));
    let op = |blocked: &Arc<Mutex<std::sync::mpsc::Receiver<()>>>| {
        let blocked = Arc::clone(blocked);
        move || {
            let _ = blocked.lock().recv_timeout(TEST_STEP);
            Ok(())
        }
    };
    let started = Instant::now();
    let error =
        run_abandonable(Instant::now() + Duration::from_millis(100), op(&blocked)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() < Duration::from_secs(5));
    let stop = Arc::new(AtomicBool::new(false));
    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let _interrupt = InterruptScope::enter(&[&stop]);
            run_abandonable(Instant::now() + 3 * TEST_STEP, op(&blocked))
        });
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        assert!(waiter.join().unwrap().is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    drop(release);
    assert_eq!(
        run_abandonable(Instant::now() + TEST_STEP, || Ok(5)).unwrap(),
        5
    );
}

#[test]
fn a_stalled_transfer_body_fails_at_its_idle_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let mut peer = accept_within(&listener, TEST_STEP).unwrap();
    let mut tc = TimeoutCache::default();
    let mut body = [0; 64];
    // Bytes that keep arriving within the idle limit are read in full.
    thread::scope(|scope| {
        scope.spawn(|| {
            for part in [[1; 16]; 4] {
                client.write_all(&part).unwrap();
                thread::sleep(Duration::from_millis(20));
            }
        });
        tc.read_exact_progressing(
            &mut peer,
            &mut body,
            Instant::now() + TEST_STEP,
            Duration::from_millis(500),
        )
        .unwrap();
    });
    assert_eq!(body, [1; 64]);
    // A stalled body must report the earlier deadline, even on platforms
    // that return WouldBlock when a socket read times out.
    let short = Duration::from_millis(100);
    for (budget, idle, reason) in [
        (6 * TEST_STEP, short, "TCP transfer stalled"),
        (short, 6 * TEST_STEP, "TCP frame deadline expired"),
    ] {
        client.write_all(&[2; 8]).unwrap();
        let started = Instant::now();
        let error = tc
            .read_exact_progressing(&mut peer, &mut body, started + budget, idle)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(error.to_string(), reason);
        assert!(started.elapsed() < TEST_STEP);
    }
    drop(client);
}

#[test]
fn fetch_batch_frame_overflow_and_local_abort_preserve_consume_once_chunks() {
    use crate::distributed::job_registry::WorkerJobRegistry;
    use crate::distributed::partition_store::FetchChunkRequest;
    use crate::distributed::partition_store::FetchStatus;
    use crate::distributed::partition_store::ShufflePartitionStore;
    use crate::distributed::protocol::WireMessage;

    let store = ShufflePartitionStore::new(goose_exec::MemoryPool::new(16 * 1024 * 1024), false);
    let inbox = WorkerJobRegistry::default();
    let job_id = 4242u64;
    let attempt_id = 77u64;
    let cancelled = Arc::new(AtomicBool::new(false));
    store.open_job(job_id);
    inbox.open(job_id);

    let writer = store
        .begin_pipelined_attempt(job_id, attempt_id, 0, 3, None, Arc::clone(&cancelled))
        .unwrap();
    let p0_payload = vec![0xAAu8; 128];
    let p1_payload = vec![0xBBu8; 180];
    let p2_payload = vec![0xCCu8; 128];
    writer.append_wire(0, Arc::new(p0_payload.clone())).unwrap();
    writer.append_wire(1, Arc::new(p1_payload.clone())).unwrap();
    writer.append_wire(2, Arc::new(p2_payload.clone())).unwrap();
    let _table = writer.seal().unwrap();

    let mk_req = |partition_id: u16| FetchChunkRequest {
        job_id,
        exchange_id: 1,
        attempt_id,
        partition_id,
        byte_offset: 0,
        end_offset: u64::MAX,
        max_bytes: 4096,
        wait_ms: 0,
        pipelined: true,
    };

    // Frame limit 320B (`max_batch_bytes = 160B`):
    // - p0 (128B) fits (`used_bytes = 128 < 160`, `frame_wire_bytes = 5 + 145 = 150B`,
    //   `remaining_frame = 153B > 0`), so idx=1 executes `try_fetch_chunks_non_blocking(p1)`.
    // - p1 is a single 180B chunk (`resp_wire_len = 197B`), so `150 + 197 = 347 > 320` hits the
    //   frame-overflow break and must drop `PendingConsumeReclaim` WITHOUT reclaiming p1.
    let WireMessage::FetchShuffleBatchReply { resps } =
        super::data_server::handle_fetch_batch_with_frame_limit(
            &store,
            &inbox,
            4096,
            false,
            vec![mk_req(0), mk_req(1)],
            320,
        )
    else {
        panic!("expected FetchShuffleBatchReply");
    };
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].status, FetchStatus::Eof);
    assert_eq!(resps[0].chunks.len(), 1);
    assert_eq!(&*resps[0].chunks[0], p0_payload.as_slice());

    // Follow-up fetch of p1 must still return its full payload (no silent row loss).
    let retry_p1 = store.fetch_chunks(mk_req(1)).unwrap();
    assert_eq!(retry_p1.status, FetchStatus::Eof);
    assert_eq!(retry_p1.chunks.len(), 1);
    assert_eq!(&*retry_p1.chunks[0], p1_payload.as_slice());

    // Local non-blocking fetch: dropping `PendingConsumeReclaim` uncommitted (simulating a
    // tight-pool abort before committing the slice) must leave p2 intact for retry.
    let (local_first, pending) = store
        .try_fetch_local_non_blocking(mk_req(2))
        .unwrap()
        .expect("p2 present");
    assert_eq!(local_first.status, FetchStatus::Eof);
    assert_eq!(local_first.items.len(), 1);
    assert!(pending.is_some());
    drop(pending);

    let (local_retry, pending_commit) = store
        .try_fetch_local_non_blocking(mk_req(2))
        .unwrap()
        .expect("p2 still intact after dropped reclaim");
    assert_eq!(local_retry.status, FetchStatus::Eof);
    assert_eq!(local_retry.items.len(), 1);
    match &local_retry.items[0] {
        crate::distributed::partition_store::LocalFetchItem::Wire(buf) => {
            assert_eq!(&**buf, p2_payload.as_slice());
        }
        crate::distributed::partition_store::LocalFetchItem::Rows(_) => {
            panic!("expected wire payload")
        }
    }
    store.commit_consume_once_reclaim(pending_commit.expect("reclaim handle"));

    // After committing reclaim, hot memory for p2 has been released.
    let after_commit = store.fetch_chunks(mk_req(2)).unwrap();
    assert_eq!(after_commit.status, FetchStatus::Eof);
    assert!(after_commit.chunks.is_empty());
}

/// Accepts one connection within `limit`, so a test whose client never connects fails
/// instead of hanging in `accept`.
fn accept_within(
    listener: &std::net::TcpListener,
    limit: Duration,
) -> std::io::Result<std::net::TcpStream> {
    listener.set_nonblocking(true)?;
    let deadline = fastant::Instant::now() + limit;
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if fastant::Instant::now() >= deadline {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "no connection arrived",
                    ));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => return Err(error),
        }
    }
}
