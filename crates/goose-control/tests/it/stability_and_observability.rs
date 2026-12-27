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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::ErrorEnvelope;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_control::jobs::default_max_concurrent_jobs;
use goose_control::jobs::default_max_queued_jobs;
use goose_control::worker_channel::WorkerChannelClient;
use goose_control::worker_channel::WorkerChannelClientMsg;
use goose_control::worker_channel::WorkerChannelConfig;
use goose_control::worker_channel::WorkerChannelServerMsg;
use goose_control::worker_channel::WorkerChannelTimeouts;
use goose_control::worker_channel::accept_worker_channel_with_timeouts;
use goose_control::worker_channel::ws::WsMessage;
use goose_control::worker_channel::ws::WsRole;
use goose_control::worker_channel::ws::WsStream;
use goose_control::worker_channel::ws::connect_websocket;
use goose_control::worker_channel::ws::websocket_accept_key;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_exec::distributed::transport::decode_tunnel_frame;
use goose_exec::distributed::transport::encode_tunnel_frame;
use goose_io::IoError;
use goose_io::IoMorsel;
use goose_io::MemoryTableSource;
use goose_io::ScanPlanStats;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

struct GateState {
    entered: bool,
    released: bool,
}

struct BlockingTable {
    inner: MemoryTableSource,
    gate: Arc<(Mutex<GateState>, Condvar)>,
}

impl BlockingTable {
    fn new(gate: Arc<(Mutex<GateState>, Condvar)>) -> Self {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let col = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![col]).unwrap();
        Self {
            inner: MemoryTableSource::new("slow_gate", schema, vec![batch]),
            gate,
        }
    }
}

impl TableSource for BlockingTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_rows: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let (lock, cv) = &*self.gate;
        let mut st = lock.lock();
        st.entered = true;
        cv.notify_all();
        while !st.released {
            if goose_vector::ScanByteBudget::current()
                .read_cancellation()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                exn::bail!(IoError::new(ErrorCode::Cancelled, "Job cancelled"));
            }
            cv.wait_for(&mut st, Duration::from_millis(20));
        }
        drop(st);
        self.inner.read_morsel(morsel, batch_rows)
    }
}

async fn accept_mock_ws(listener: &TcpListener) -> WsStream<tokio::net::TcpStream> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut buf = vec![0u8; 4096];
    let mut n = 0;
    while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
        let read = sock.read(&mut buf[n..]).await.unwrap();
        assert!(read > 0);
        n += read;
    }
    let header_text = std::str::from_utf8(&buf[..n]).unwrap();
    let key = header_text
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("sec-websocket-key")
                .then(|| v.trim().to_owned())
        })
        .unwrap();
    let accept = websocket_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         \r\n"
    );
    sock.write_all(resp.as_bytes()).await.unwrap();
    WsStream::new(sock, WsRole::Server, Vec::new())
}

#[tokio::test]
async fn ws_tunnel_heartbeat_ack_timeout_and_coordinator_half_open_eviction() {
    // 1. Worker side: connect to a silent mock coordinator that sends `Registered` then ignores
    //    `Heartbeat` and `Ping`, verifying `heartbeat()` times out and marks the client closed.
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let hold_open = Arc::new(AtomicBool::new(true));
    let hold_open_srv = Arc::clone(&hold_open);
    let mock_server = tokio::spawn(async move {
        let mut ws = accept_mock_ws(&mock_listener).await;
        let WsMessage::Binary(hello_frame) = ws.read_message(64 * 1024).await.unwrap() else {
            panic!("expected binary Hello");
        };
        let (call_id, kind, payload) = decode_tunnel_frame(&hello_frame).unwrap();
        assert_eq!(call_id, 0);
        assert_eq!(kind, TUNNEL_FRAME_CONTROL);
        let _: WorkerChannelClientMsg = serde_json::from_slice(payload).unwrap();
        let reg = serde_json::to_vec(&WorkerChannelServerMsg::Registered {
            generation: 1,
            rpc_addr: "tunnel://silent-test#1".into(),
        })
        .unwrap();
        ws.write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &reg))
            .await
            .unwrap();
        // Stay open silently until client closes.
        while hold_open_srv.load(Ordering::Acquire) {
            match ws
                .read_message_timeout(64 * 1024, Duration::from_millis(50))
                .await
            {
                Ok(WsMessage::Close) | Err(_) if !hold_open_srv.load(Ordering::Acquire) => break,
                _ => {}
            }
        }
    });

    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default().with_num_drivers(1),
        goose_io::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let cfg = WorkerChannelConfig {
        coordinator_url: format!("http://{mock_addr}"),
        worker_id: "silent-worker".into(),
        memory_budget_bytes: None,
        direct_tcp_addr: None,
        http_addr: None,
        auth_token: None,
    };
    let timeouts = WorkerChannelTimeouts {
        hello_timeout: Duration::from_secs(2),
        keepalive_interval: Duration::from_millis(60),
        read_idle_timeout: Duration::from_millis(200),
        write_timeout: Duration::from_millis(200),
        outbound_send_timeout: Duration::from_millis(100),
        outbound_queue_capacity: 4,
    };
    let client = WorkerChannelClient::connect_with_timeouts(&worker, &cfg, timeouts)
        .await
        .unwrap();
    let hb_err = client
        .heartbeat(0, 1, None, Duration::from_millis(120))
        .await
        .expect_err("silent coordinator must fail heartbeat without HeartbeatAck");
    assert_eq!(hb_err.code, ErrorCode::Timeout);
    assert!(
        client.is_closed(),
        "failed HeartbeatAck must mark worker tunnel unhealthy for reconnect"
    );
    hold_open.store(false, Ordering::Release);
    client.close().await;
    let _ = mock_server.await;
    worker.stop();

    // 2. Coordinator side: silent half-open client must be evicted after read_idle_timeout.
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let coord_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coord_addr = coord_listener.local_addr().unwrap();
    let coord_ctrl = control.clone();
    let coord_task = tokio::spawn(async move {
        let (mut sock, _) = coord_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            let read = sock.read(&mut buf[n..]).await.unwrap();
            assert!(read > 0);
            n += read;
        }
        let header_text = std::str::from_utf8(&buf[..n]).unwrap();
        let key = header_text
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = websocket_accept_key(&key);
        accept_worker_channel_with_timeouts(
            sock,
            Vec::new(),
            accept,
            coord_ctrl,
            WorkerChannelTimeouts {
                hello_timeout: Duration::from_secs(2),
                keepalive_interval: Duration::from_millis(40),
                read_idle_timeout: Duration::from_millis(120),
                write_timeout: Duration::from_millis(200),
                outbound_send_timeout: Duration::from_millis(100),
                outbound_queue_capacity: 4,
            },
        )
        .await
    });

    let mut raw_ws = connect_websocket(
        &format!("http://{coord_addr}/api/v1/internal/worker/channel"),
        &[],
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let hello = serde_json::to_vec(&WorkerChannelClientMsg::Hello {
        worker_id: "half-open-worker".into(),
        instance_id: 99,
        cpu_cores: 2,
        slot_capacity: 2,
        memory_budget_bytes: None,
        direct_tcp_addr: None,
        http_addr: None,
        protocol_version: Some(goose_control::WORKER_PROTOCOL_VERSION),
        engine_version: Some(goose_control::ENGINE_VERSION.to_owned()),
        git_sha: Some(goose_control::GIT_SHA.to_owned()),
    })
    .unwrap();
    raw_ws
        .write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &hello))
        .await
        .unwrap();
    let _registered = raw_ws.read_message(64 * 1024).await.unwrap();
    assert_eq!(control.cluster.healthy_workers().len(), 1);

    // Go completely silent (never answer Ping or send Heartbeat). Coordinator must close within
    // read_idle_timeout and mark the worker offline.
    tokio::time::timeout(Duration::from_secs(2), coord_task)
        .await
        .expect("coordinator must evict silent half-open tunnel promptly")
        .unwrap()
        .unwrap();
    assert_eq!(control.cluster.healthy_workers().len(), 0);
    drop(raw_ws);
}

#[tokio::test]
async fn tunnel_hello_and_heartbeat_supply_pool_memory_budget() {
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let cluster = &control.cluster;
    let guard = cluster.start_pool(Default::default()).unwrap();
    let pool = guard.pool_for_test();
    let server = crate::common::TestHttpServer::start(control.clone()).await;
    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default().with_num_drivers(1),
        goose_io::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let budget = 256 << 20;
    let cfg = WorkerChannelConfig {
        coordinator_url: format!("http://{}", server.addr),
        worker_id: "budget".into(),
        memory_budget_bytes: Some(budget),
        direct_tcp_addr: None,
        http_addr: None,
        auth_token: None,
    };
    let channel = WorkerChannelClient::connect(&worker, &cfg).await.unwrap();
    assert_eq!(
        cluster.healthy_workers()[0].memory_budget_bytes,
        Some(budget)
    );
    assert!(cluster.set_worker_memory_budget("budget", None));
    channel
        .heartbeat(0, 1, None, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        cluster.healthy_workers()[0].memory_budget_bytes,
        Some(budget)
    );
    let lease = pool
        .acquire_with_demand(
            cluster,
            "first",
            goose_control::pool::PoolAcquireRequest {
                need: 1,
                bytes: 1,
                affinity_keys: &[],
                estimated_memory_bytes: budget,
            },
            None,
            |_| Ok(()),
        )
        .unwrap();
    assert!(pool.select_workers_preview(cluster, 1, &[], 1).is_empty());
    drop(lease);
    assert_eq!(pool.select_workers_preview(cluster, 1, &[], 1), ["budget"]);
    channel.close().await;
    worker.stop();
    server.stop().await;
}

#[tokio::test]
async fn ws_tunnel_heartbeat_waiters_stay_aligned_across_send_heartbeat_and_cancel() {
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let (release_tx, mut release_rx) = asyncband::mpsc::bounded::<()>(8);

    let mock_server = tokio::spawn(async move {
        let mut ws = accept_mock_ws(&mock_listener).await;
        let WsMessage::Binary(_) = ws.read_message(64 * 1024).await.unwrap() else {
            panic!("expected Hello");
        };
        let reg = serde_json::to_vec(&WorkerChannelServerMsg::Registered {
            generation: 1,
            rpc_addr: "tunnel://hb-align#1".into(),
        })
        .unwrap();
        ws.write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &reg))
            .await
            .unwrap();

        // Wait until all 3 heartbeats (untracked + cancelled + final tracked) have arrived, then
        // reply with 3 HeartbeatAcks in order only after `release_rx` signals.
        let mut seen_heartbeats = 0usize;
        while seen_heartbeats < 3 {
            match ws.read_message(64 * 1024).await.unwrap() {
                WsMessage::Ping(p) => ws.write_pong(&p).await.unwrap(),
                WsMessage::Pong(_) => {}
                WsMessage::Binary(frame) => {
                    let (0, TUNNEL_FRAME_CONTROL, payload) = decode_tunnel_frame(&frame).unwrap()
                    else {
                        continue;
                    };
                    if matches!(
                        serde_json::from_slice::<WorkerChannelClientMsg>(payload),
                        Ok(WorkerChannelClientMsg::Heartbeat { .. })
                    ) {
                        seen_heartbeats += 1;
                    }
                }
                WsMessage::Close => return,
            }
        }
        let _ = release_rx.recv().await;
        let ack = serde_json::to_vec(&WorkerChannelServerMsg::HeartbeatAck).unwrap();
        for _ in 0..3 {
            ws.write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &ack))
                .await
                .unwrap();
        }
        let _ = ws.read_message(64 * 1024).await;
    });

    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default().with_num_drivers(1),
        goose_io::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let cfg = WorkerChannelConfig {
        coordinator_url: format!("http://{mock_addr}"),
        worker_id: "hb-align-worker".into(),
        memory_budget_bytes: None,
        direct_tcp_addr: None,
        http_addr: None,
        auth_token: None,
    };
    let client = WorkerChannelClient::connect_with_timeouts(
        &worker,
        &cfg,
        WorkerChannelTimeouts {
            hello_timeout: Duration::from_secs(2),
            keepalive_interval: Duration::from_secs(5),
            read_idle_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(2),
            outbound_send_timeout: Duration::from_secs(1),
            outbound_queue_capacity: 2,
        },
    )
    .await
    .unwrap();

    // 1. Untracked fire-and-forget heartbeat.
    client.send_heartbeat(0, 1, None).unwrap();

    // 2. Tracked heartbeat polled once (enqueued onto wire) and then cancelled/dropped mid-flight.
    {
        let mut hb = std::pin::pin!(client.heartbeat(0, 1, None, Duration::from_secs(5)));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(hb.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }

    // 3. Final tracked heartbeat: release server acks after queuing it, and verify it receives its
    //    own ack without misalignment or channel closure.
    let hb3 = client.heartbeat(0, 1, None, Duration::from_secs(5));
    release_tx.try_send(()).unwrap();
    hb3.await
        .expect("final tracked heartbeat must align with its own HeartbeatAck");
    assert!(!client.is_closed());

    client.close().await;
    let _ = mock_server.await;
    worker.stop();
}

#[test]
fn default_concurrency_scales_bidirectionally_with_cpu_and_memory() {
    // Tiny container (1 vCPU / 512 MiB) scales down to 1 concurrent / 4 queued.
    assert_eq!(default_max_concurrent_jobs(1, Some(512 << 20)), 1);
    assert_eq!(default_max_queued_jobs(1), 4);

    // Small container (1 vCPU / 1 GiB) scales down to 2 concurrent / 8 queued.
    assert_eq!(default_max_concurrent_jobs(1, Some(1usize << 30)), 2);
    assert_eq!(default_max_queued_jobs(2), 8);

    // Mid-size host (4 vCPU / 8 GiB).
    assert_eq!(default_max_concurrent_jobs(4, Some(8usize << 30)), 8);
    assert_eq!(default_max_queued_jobs(8), 32);

    // Large hosts scale linearly upward with no artificial 64 / 256 ceiling.
    assert_eq!(default_max_concurrent_jobs(64, Some(256usize << 30)), 128);
    assert_eq!(default_max_queued_jobs(128), 512);
    assert_eq!(default_max_concurrent_jobs(192, Some(1024usize << 30)), 384);
    assert_eq!(default_max_queued_jobs(384), 1536);

    // Memory-constrained high-CPU container is bounded by cgroup memory.
    assert_eq!(default_max_concurrent_jobs(16, Some(1usize << 30)), 2);
}

#[tokio::test]
async fn global_concurrency_admission_rejects_429_and_cancel_pool_stays_isolated() {
    let gate = Arc::new((
        Mutex::new(GateState {
            entered: false,
            released: false,
        }),
        Condvar::new(),
    ));
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(64)),
            JobOptions {
                insecure_no_auth: true,
                max_concurrent_jobs: Some(1),
                max_queued_jobs: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
    control
        .catalog
        .register_custom_table("slow_gate", Arc::new(BlockingTable::new(Arc::clone(&gate))));

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .unwrap();
    let addr = server.local_addr();
    let base = format!("http://{addr}");
    let (shutdown, guard) = asyncband::shutdown::new();
    let serve_task = tokio::spawn(server.serve(guard.watch()));

    // Job 1 occupies the single execution slot.
    let r1 = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(r#"{"sql":"SELECT * FROM slow_gate","wait_ms":0}"#.as_bytes()),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(r1.status, 202);
    let j1: Value = serde_json::from_slice(&r1.body).unwrap();
    let job1_id = j1["job_id"].as_str().unwrap().to_owned();

    // Wait deterministically on the gate Condvar until Job 1 enters scan().
    tokio::task::spawn_blocking({
        let gate = Arc::clone(&gate);
        move || {
            let (lock, cv) = &*gate;
            let mut st = lock.lock();
            while !st.entered {
                cv.wait(&mut st);
            }
        }
    })
    .await
    .unwrap();

    // Job 2 occupies the single queue slot (total admitted = 2 = 1 concurrent + 1 queued).
    let r2 = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(r#"{"sql":"SELECT 2","wait_ms":0}"#.as_bytes()),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(r2.status, 202);
    let j2: Value = serde_json::from_slice(&r2.body).unwrap();
    let job2_id = j2["job_id"].as_str().unwrap().to_owned();

    let metrics = control.prometheus_metrics();
    for gauge in ["goose_jobs_queued 1", "goose_queued_jobs 1"] {
        assert!(metrics.lines().any(|line| line == gauge), "{gauge}");
    }

    // Job 3 exceeds global concurrency + queue limit -> HTTP 429 QuotaExceeded.
    let r3 = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(r#"{"sql":"SELECT 3","wait_ms":0}"#.as_bytes()),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(r3.status, 429, "body={}", String::from_utf8_lossy(&r3.body));
    let j3: Value = serde_json::from_slice(&r3.body).unwrap();
    assert_eq!(j3["error"]["code"], "quota_exceeded");
    assert_eq!(control.jobs.rejected_job_count(), 1);

    // Cancel queued Job 2 on the isolated control pool while Job 1 is STILL blocked:
    // this must immediately drop Job 2 from the queue and release its admission slot so a new
    // submission is accepted before Job 1 finishes.
    let c2 = http_request(
        "DELETE",
        &format!("{base}/api/v1/jobs/{job2_id}"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(c2.status, 200);
    let c2_json: Value = serde_json::from_slice(&c2.body).unwrap();
    assert_eq!(c2_json["state"], "CANCELLED");
    assert_eq!(
        control.jobs.queued_job_count(),
        0,
        "cancelling queued job must decrement queued count immediately"
    );

    // While Job 1 is still running, submitting a replacement queued job must succeed (HTTP 202).
    let r3b = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(r#"{"sql":"SELECT 33","wait_ms":0}"#.as_bytes()),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(
        r3b.status,
        202,
        "cancelling queued Job 2 must immediately free admission slot while Job 1 is running; body={}",
        String::from_utf8_lossy(&r3b.body)
    );
    let j3b: Value = serde_json::from_slice(&r3b.body).unwrap();
    let job3b_id = j3b["job_id"].as_str().unwrap().to_owned();

    // Cancel running Job 1 on isolated control pool without deadlocking behind execution slot.
    let c1 = http_request(
        "DELETE",
        &format!("{base}/api/v1/jobs/{job1_id}"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(c1.status, 200);

    // Release gate so Job 1 unwinds and replacement queued Job 3b executes to completion.
    {
        let (lock, cv) = &*gate;
        lock.lock().released = true;
        cv.notify_all();
    }
    let _ = control.jobs.wait(&job1_id, Duration::from_secs(5)).await;
    let done3b = control
        .jobs
        .wait(&job3b_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(done3b.state, goose_control::JobState::Succeeded);

    let r4 = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(r#"{"sql":"SELECT 42 AS answer","wait_ms":5000}"#.as_bytes()),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(r4.status, 200);
    let j4: Value = serde_json::from_slice(&r4.body).unwrap();
    assert_eq!(j4["state"], "SUCCEEDED");

    shutdown.request_shutdown();
    let _ = serve_task.await;
}

#[test]
fn sanitize_error_preserves_enospc_and_erofs_and_redacts_host_paths() {
    for raw in [
        "Cannot access '/var/lib/goose/scratch/spill_01.tmp': No space left on device (os error 28)",
        "Cannot access 'C:\\goose\\scratch\\spill_01.tmp': There is not enough space on the disk. (os error 112)",
    ] {
        let enospc = ControlError::new(ErrorCode::Internal, raw);
        let env_enospc = ErrorEnvelope::from_control_error(500, &enospc);
        assert!(
            env_enospc.message.contains("ENOSPC"),
            "expected ENOSPC to be preserved for `{raw}`, got: {}",
            env_enospc.message
        );
        assert!(!env_enospc.message.contains("spill_01.tmp"));
    }

    for raw in [
        "Cannot access '/mnt/ro_disk/cache.dat': Read-only file system (os error 30)",
        "Cannot access 'D:\\ro_disk\\cache.dat': The media is write protected. (os error 19)",
    ] {
        let erofs = ControlError::new(ErrorCode::Transport, raw);
        let env_erofs = ErrorEnvelope::from_control_error(503, &erofs);
        assert!(
            env_erofs.message.contains("EROFS"),
            "expected EROFS to be preserved for `{raw}`, got: {}",
            env_erofs.message
        );
        assert!(!env_erofs.message.contains("cache.dat"));
    }

    let eacces = ControlError::new(
        ErrorCode::Internal,
        "Cannot access '/etc/shadow': Permission denied (os error 13)",
    );
    let env_eacces = ErrorEnvelope::from_control_error(500, &eacces);
    assert_eq!(env_eacces.message, "Server filesystem permission denied");
}

#[test]
fn prometheus_metrics_export_query_histogram_errors_slow_queries_and_governor() {
    let cfg = ControlPlaneConfig {
        slow_query_threshold_ms: Some(0),
        ..Default::default()
    };
    let control = ControlPlane::new(cfg);

    let ok = control.execute_sql("SELECT 1 AS x", None).unwrap();
    assert_eq!(ok.total_rows, 1);
    let err = control.execute_sql("SELECT * FROM nonexistent_metrics_table", None);
    assert!(err.is_err());

    let metrics = control.prometheus_metrics();
    for needle in [
        "# TYPE goose_query_duration_seconds histogram",
        "goose_query_duration_seconds_bucket{le=\"+Inf\"} 2",
        "goose_query_duration_seconds_count 2",
        "goose_queries_completed_total{status=\"succeeded\"} 1",
        "goose_queries_completed_total{status=\"failed\"} 1",
        "goose_queries_completed_total{status=\"cancelled\"} 0",
        "goose_query_errors_total{code=\"table_not_found\"} 1",
        "goose_slow_queries_total 2",
        "goose_jobs_max_concurrent ",
        "goose_jobs_max_queued ",
        "goose_jobs_rejected_total 0",
        "# TYPE goose_spill_governor_live_bytes gauge",
        "# TYPE goose_spill_governor_pressure_state gauge",
        "# TYPE goose_spill_governor_fills_suspended gauge",
    ] {
        assert!(
            metrics.contains(needle),
            "expected /metrics to contain `{needle}`;\nfull output:\n{metrics}"
        );
    }
    #[cfg(target_os = "linux")]
    assert!(
        metrics.contains("goose_process_rss_bytes "),
        "expected Linux /metrics to include goose_process_rss_bytes"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn worker_channel_client_close_does_not_deadlock_on_current_thread_with_saturated_queue() {
    use asyncband::event::ManualResetEvent;
    use goose_exec::distributed::protocol::WireMessage;
    use goose_exec::distributed::transport::TUNNEL_FRAME_REQUEST;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sent_ping = Arc::new(ManualResetEvent::new());
    let sent_ping_srv = Arc::clone(&sent_ping);
    let server = tokio::spawn(async move {
        let mut ws = accept_mock_ws(&listener).await;
        let WsMessage::Binary(hello_frame) = ws.read_message(64 * 1024).await.unwrap() else {
            panic!("expected binary Hello");
        };
        let (call_id, kind, _) = decode_tunnel_frame(&hello_frame).unwrap();
        assert_eq!(call_id, 0);
        assert_eq!(kind, TUNNEL_FRAME_CONTROL);
        let reg = serde_json::to_vec(&WorkerChannelServerMsg::Registered {
            generation: 1,
            rpc_addr: "tunnel://deadlock-test#1".into(),
        })
        .unwrap();
        ws.write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &reg))
            .await
            .unwrap();
        // Dispatch a request onto the worker's tunnel dispatcher, then close without draining.
        let req = encode_tunnel_frame(
            1,
            TUNNEL_FRAME_REQUEST,
            &WireMessage::Ping {
                version: goose_exec::distributed::protocol::PROTOCOL_VERSION,
            }
            .encode(),
        );
        let _ = ws.write_binary(&req).await;
        sent_ping_srv.set();
        let _ = ws
            .read_message_timeout(64 * 1024, Duration::from_secs(1))
            .await;
        drop(ws);
    });

    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default().with_num_drivers(1),
        goose_io::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let cfg = WorkerChannelConfig {
        coordinator_url: format!("http://{addr}"),
        worker_id: "current-thread-worker".into(),
        memory_budget_bytes: None,
        direct_tcp_addr: None,
        http_addr: None,
        auth_token: None,
    };
    let timeouts = WorkerChannelTimeouts {
        hello_timeout: Duration::from_secs(2),
        keepalive_interval: Duration::from_secs(10),
        read_idle_timeout: Duration::from_secs(10),
        write_timeout: Duration::from_secs(10),
        outbound_send_timeout: Duration::from_secs(10),
        outbound_queue_capacity: 1,
    };
    let client = WorkerChannelClient::connect_with_timeouts(&worker, &cfg, timeouts)
        .await
        .unwrap();
    sent_ping.wait().await;
    tokio::time::timeout(Duration::from_secs(3), client.close())
        .await
        .expect("WorkerChannelClient::close must not deadlock on a current_thread runtime");
    let _ = server.await;
    worker.stop();
}
