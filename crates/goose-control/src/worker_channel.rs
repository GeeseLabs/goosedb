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

//! Worker-initiated outbound WebSocket control channel (`GET /api/v1/internal/worker/channel`).
//!
//! Workers behind NAT, proxies, or serverless container boundaries connect outbound to the
//! coordinator's HTTP/HTTPS endpoint over RFC 6455 WebSocket. Coordinator-to-worker stage RPCs,
//! streaming results, heartbeats, drain signals, and worker-to-coordinator scan-credit debits
//! multiplex over this single authenticated bidirectional channel.

use std::sync::Arc;
use std::time::Duration;

use asyncband::mpsc;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_exec::distributed::transport::TUNNEL_FRAME_REPLY;
use goose_exec::distributed::transport::TUNNEL_FRAME_REQUEST;
use goose_exec::distributed::transport::TunnelSender;
use goose_exec::distributed::transport::TunnelSession;
use goose_exec::distributed::transport::decode_tunnel_frame;
use goose_exec::distributed::transport::dispatch_coordinator_tunnel_request;
use goose_exec::distributed::transport::encode_tunnel_frame;
use goose_exec::distributed::transport::register_worker_tunnel;
use goose_exec::distributed::transport::tunnel_coordinator_addr;
use goose_exec::distributed::transport::unregister_worker_tunnel;
use goose_io::ws::WsMessage;
use goose_io::ws::WsRole;
use goose_io::ws::WsStream;
use goose_io::ws::connect_websocket;
use goose_io::ws::websocket_accept_key;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ControlPlane;
use crate::cluster::TunnelWorkerRegistration;
use crate::http_protocol::ParsedHttpRequest;

const MAX_TUNNEL_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelClientMsg {
    Hello {
        worker_id: String,
        instance_id: u64,
        cpu_cores: usize,
        #[serde(default)]
        slot_capacity: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direct_tcp_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        http_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        protocol_version: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        engine_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        git_sha: Option<String>,
    },
    Heartbeat {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        active_tasks: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_cores: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<goose_io::caching::CacheStats>,
    },
    Drain {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelServerMsg {
    Registered {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        rpc_addr: String,
    },
    HeartbeatAck,
    DrainAck,
    Error {
        message: String,
    },
}

enum OutboundWs {
    Binary(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

fn encode_control_frame<T: Serialize>(msg: &T) -> exn::Result<Vec<u8>, ControlError> {
    let body = serde_json::to_vec(msg)
        .map_err(|e| ControlError::internal(format!("Control frame JSON encode error: {e}")))?;
    Ok(encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &body))
}

/// Validates WebSocket upgrade headers and returns the `Sec-WebSocket-Accept` value.
pub(crate) fn validate_ws_upgrade(req: &ParsedHttpRequest) -> exn::Result<String, ControlError> {
    if req.headers.contains_key("origin") {
        exn::bail!(ControlError::access_denied(
            "Origin header is not allowed on worker control channel"
        ));
    }
    let upgrade = req
        .headers
        .get("upgrade")
        .map(String::as_str)
        .unwrap_or_default();
    if !upgrade.eq_ignore_ascii_case("websocket") {
        exn::bail!(ControlError::invalid_sql(
            "Expected Upgrade: websocket header"
        ));
    }
    let connection = req
        .headers
        .get("connection")
        .map(String::as_str)
        .unwrap_or_default();
    if !connection
        .split(',')
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
    {
        exn::bail!(ControlError::invalid_sql(
            "Expected Connection: Upgrade header"
        ));
    }
    let version = req
        .headers
        .get("sec-websocket-version")
        .map(|s| s.trim())
        .unwrap_or_default();
    if version != "13" {
        exn::bail!(ControlError::invalid_sql(
            "Unsupported Sec-WebSocket-Version (expected 13)"
        ));
    }
    let key = req
        .headers
        .get("sec-websocket-key")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ControlError::invalid_sql("Missing Sec-WebSocket-Key header"))?;
    Ok(websocket_accept_key(key))
}

struct TunnelRegistrationGuard {
    control: ControlPlane,
    worker_id: String,
    tunnel_addr: String,
    generation: u64,
    session: Arc<TunnelSession>,
}

impl Drop for TunnelRegistrationGuard {
    fn drop(&mut self) {
        self.session.close("Worker control channel disconnected");
        let _global = self.control.global.enter();
        unregister_worker_tunnel(&self.tunnel_addr, &self.session);
        self.control.cluster.mark_worker_offline_if_generation(
            &self.worker_id,
            self.generation,
            "tunnel_disconnected",
        );
    }
}

/// Completes the HTTP 101 WebSocket upgrade on the coordinator and serves a connected worker
/// until the channel closes.
pub(crate) async fn accept_worker_channel(
    mut stream: TcpStream,
    leftover: Vec<u8>,
    accept_key: String,
    control: ControlPlane,
) -> exn::Result<(), ControlError> {
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept_key}\r\n\
         \r\n"
    );
    stream
        .write_all(response.as_bytes())
        .await
        .map_err(|e| ControlError::transport(format!("WebSocket 101 write error: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| ControlError::transport(format!("WebSocket 101 flush error: {e}")))?;

    let ws = WsStream::new(stream, WsRole::Server, leftover);
    let (mut reader, mut writer) = ws.into_split();

    let hello_msg = tokio::time::timeout(HELLO_TIMEOUT, reader.read_message(64 * 1024))
        .await
        .map_err(|_| ControlError::transport("Timed out waiting for worker channel Hello"))?
        .map_err(ControlError::from_io)?;
    let WsMessage::Binary(hello_frame) = hello_msg else {
        exn::bail!(ControlError::transport(
            "Expected binary Hello frame on worker control channel"
        ));
    };
    let (call_id, kind, payload) =
        decode_tunnel_frame(&hello_frame).map_err(ControlError::from_distributed)?;
    if call_id != 0 || kind != TUNNEL_FRAME_CONTROL {
        exn::bail!(ControlError::transport(
            "Expected control Hello frame on worker control channel"
        ));
    }
    let WorkerChannelClientMsg::Hello {
        worker_id,
        instance_id,
        cpu_cores,
        slot_capacity,
        direct_tcp_addr,
        http_addr,
        protocol_version,
        engine_version,
        git_sha,
    } = serde_json::from_slice(payload).map_err(|e| {
        ControlError::invalid_sql(format!("Invalid worker channel Hello JSON: {e}"))
    })?
    else {
        exn::bail!(ControlError::invalid_sql(
            "First worker channel message must be Hello"
        ));
    };

    if let Err(err) = crate::cluster::validate_worker_version_with_git_sha(
        &worker_id,
        protocol_version,
        engine_version.as_deref(),
        git_sha.as_deref(),
    ) {
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::Error {
            message: err.message.clone(),
        })?;
        let _ = writer.write_binary(&err_frame).await;
        let _ = writer.write_close().await;
        return Err(err);
    }

    let (tx, mut rx) = mpsc::unbounded::<OutboundWs>();
    let send_tx: TunnelSender = {
        let tx = tx.clone();
        Arc::new(move |bytes| tx.send(OutboundWs::Binary(bytes)).is_ok())
    };
    let session = TunnelSession::new(send_tx);
    let generation = control.cluster.next_worker_generation();
    let tunnel_addr = format!("tunnel://{worker_id}#{generation}");
    let slots = if slot_capacity > 0 {
        slot_capacity
    } else {
        goose_exec::distributed::worker_capacity(cpu_cores.max(1), None)
    };

    {
        let _global = control.global.enter();
        register_worker_tunnel(tunnel_addr.clone(), Arc::clone(&session));
    }
    let reg_result = control
        .cluster
        .register_tunnel_worker(TunnelWorkerRegistration {
            worker_id: worker_id.clone(),
            tunnel_addr: tunnel_addr.clone(),
            direct_tcp_addr,
            http_addr,
            cpu_cores,
            slot_capacity: slots,
            instance_id,
            generation,
            build: crate::cluster::WorkerBuildInfo::from_registration(
                protocol_version,
                engine_version,
                git_sha,
            ),
        });
    if let Err(err) = reg_result {
        {
            let _global = control.global.enter();
            unregister_worker_tunnel(&tunnel_addr, &session);
        }
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::Error {
            message: err.message.clone(),
        })?;
        let _ = writer.write_binary(&err_frame).await;
        let _ = writer.write_close().await;
        return Err(err);
    }

    let _guard = TunnelRegistrationGuard {
        control: control.clone(),
        worker_id: worker_id.clone(),
        tunnel_addr: tunnel_addr.clone(),
        generation,
        session: Arc::clone(&session),
    };

    let registered = encode_control_frame(&WorkerChannelServerMsg::Registered {
        generation,
        rpc_addr: tunnel_addr.clone(),
    })?;
    writer
        .write_binary(&registered)
        .await
        .map_err(ControlError::from_io)?;

    let writer_task = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(KEEPALIVE_INTERVAL);
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_interval.tick().await;
        loop {
            tokio::select! {
                outbound = rx.recv() => {
                    let Ok(msg) = outbound else {
                        break;
                    };
                    let res = match msg {
                        OutboundWs::Binary(bytes) => writer.write_binary(&bytes).await,
                        OutboundWs::Pong(bytes) => writer.write_pong(&bytes).await,
                        OutboundWs::Close => {
                            let _ = writer.write_close().await;
                            break;
                        }
                    };
                    if res.is_err() {
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if writer.write_ping(b"goose").await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    loop {
        let msg = match reader.read_message(MAX_TUNNEL_MESSAGE_BYTES).await {
            Ok(msg) => msg,
            Err(_) => break,
        };
        match msg {
            WsMessage::Close => break,
            WsMessage::Ping(payload) => {
                if tx.send(OutboundWs::Pong(payload)).is_err() {
                    break;
                }
            }
            WsMessage::Pong(_) => {}
            WsMessage::Binary(frame) => {
                let Ok((call_id, kind, payload)) = decode_tunnel_frame(&frame) else {
                    break;
                };
                match kind {
                    TUNNEL_FRAME_REPLY => {
                        session.deliver_reply_slice(call_id, payload);
                    }
                    TUNNEL_FRAME_REQUEST => {
                        let reply = {
                            let _global = control.global.enter();
                            dispatch_coordinator_tunnel_request(&tunnel_addr, call_id, payload)
                        };
                        if tx.send(OutboundWs::Binary(reply)).is_err() {
                            break;
                        }
                    }
                    TUNNEL_FRAME_CONTROL if call_id == 0 => {
                        let Ok(ctrl) = serde_json::from_slice::<WorkerChannelClientMsg>(payload)
                        else {
                            break;
                        };
                        let response = match ctrl {
                            WorkerChannelClientMsg::Heartbeat {
                                generation: hb_gen,
                                active_tasks,
                                cpu_cores,
                                cache,
                            } => match control.cluster.heartbeat_with_cache(
                                &worker_id,
                                Some(hb_gen),
                                active_tasks,
                                cpu_cores,
                                cache,
                            ) {
                                Ok(_) => WorkerChannelServerMsg::HeartbeatAck,
                                Err(e) => WorkerChannelServerMsg::Error {
                                    message: e.message.clone(),
                                },
                            },
                            WorkerChannelClientMsg::Drain { generation: d_gen } => {
                                match control
                                    .cluster
                                    .drain_worker_generation(&worker_id, Some(d_gen))
                                {
                                    Ok(_) => WorkerChannelServerMsg::DrainAck,
                                    Err(e) => WorkerChannelServerMsg::Error {
                                        message: e.message.clone(),
                                    },
                                }
                            }
                            WorkerChannelClientMsg::Hello { .. } => WorkerChannelServerMsg::Error {
                                message: "Duplicate Hello on active worker channel".into(),
                            },
                        };
                        if let Ok(encoded) = encode_control_frame(&response)
                            && tx.send(OutboundWs::Binary(encoded)).is_err()
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    let _ = tx.send(OutboundWs::Close);
    drop(tx);
    let _ = writer_task.await;
    Ok(())
}

/// Configuration for connecting a worker process to a coordinator over an outbound WebSocket
/// control channel.
pub struct WorkerChannelConfig {
    pub coordinator_url: String,
    pub worker_id: String,
    pub direct_tcp_addr: Option<String>,
    pub http_addr: Option<String>,
    pub auth_token: Option<String>,
}

/// Live worker-side control channel connection returned by [`WorkerChannelClient::connect`].
pub struct WorkerChannelClient {
    generation: u64,
    rpc_addr: String,
    coord_addr: String,
    tx: mpsc::UnboundedSender<OutboundWs>,
    coord_session: Arc<TunnelSession>,
    reader_task: Option<tokio::task::JoinHandle<()>>,
    writer_task: Option<tokio::task::JoinHandle<()>>,
}

impl WorkerChannelClient {
    /// Connects outbound to `<coordinator_url>/api/v1/internal/worker/channel`, completes the
    /// `Hello`/`Registered` handshake, and starts pumping stage & scan-credit RPCs.
    pub async fn connect(
        worker: &WorkerNode,
        cfg: &WorkerChannelConfig,
    ) -> exn::Result<Self, ControlError> {
        let base = cfg.coordinator_url.trim_end_matches('/');
        let channel_url = format!("{base}/api/v1/internal/worker/channel");
        let auth_header = cfg.auth_token.as_deref().map(|t| format!("Bearer {t}"));
        let mut headers = Vec::new();
        if let Some(auth) = auth_header.as_deref() {
            headers.push(("Authorization", auth));
        }
        let ws = connect_websocket(&channel_url, &headers, Duration::from_secs(10))
            .await
            .map_err(ControlError::from_io)?;
        let (mut reader, mut writer) = ws.into_split();

        let hello = encode_control_frame(&WorkerChannelClientMsg::Hello {
            worker_id: cfg.worker_id.clone(),
            instance_id: worker.instance_id(),
            cpu_cores: worker.cpu_cores(),
            slot_capacity: worker.slot_capacity(),
            direct_tcp_addr: cfg.direct_tcp_addr.clone(),
            http_addr: cfg.http_addr.clone(),
            protocol_version: Some(crate::cluster::WORKER_PROTOCOL_VERSION),
            engine_version: Some(crate::cluster::ENGINE_VERSION.to_owned()),
            git_sha: Some(crate::cluster::GIT_SHA.to_owned()),
        })?;
        writer
            .write_binary(&hello)
            .await
            .map_err(ControlError::from_io)?;

        let ack = tokio::time::timeout(HELLO_TIMEOUT, reader.read_message(64 * 1024))
            .await
            .map_err(|_| ControlError::transport("Timed out waiting for coordinator registration"))?
            .map_err(ControlError::from_io)?;
        let WsMessage::Binary(ack_frame) = ack else {
            exn::bail!(ControlError::transport(
                "Coordinator closed channel before registration"
            ));
        };
        let (call_id, kind, payload) =
            decode_tunnel_frame(&ack_frame).map_err(ControlError::from_distributed)?;
        if call_id != 0 || kind != TUNNEL_FRAME_CONTROL {
            exn::bail!(ControlError::transport(
                "Unexpected non-control frame during worker registration"
            ));
        }
        let (generation, rpc_addr) = match serde_json::from_slice::<WorkerChannelServerMsg>(payload)
            .map_err(|e| ControlError::transport(format!("Invalid registration reply JSON: {e}")))?
        {
            WorkerChannelServerMsg::Registered {
                generation,
                rpc_addr,
            } => (generation, rpc_addr),
            WorkerChannelServerMsg::Error { message } => {
                exn::bail!(ControlError::cas_conflict(message));
            }
            _ => exn::bail!(ControlError::transport(
                "Unexpected server control message during worker registration"
            )),
        };

        let (tx, mut rx) = mpsc::unbounded::<OutboundWs>();
        let send_tx: TunnelSender = {
            let tx = tx.clone();
            Arc::new(move |bytes| tx.send(OutboundWs::Binary(bytes)).is_ok())
        };
        let coord_session = TunnelSession::new_worker_client(Arc::clone(&send_tx));
        let coord_addr = tunnel_coordinator_addr(&rpc_addr);
        register_worker_tunnel(coord_addr.clone(), Arc::clone(&coord_session));
        let dispatcher = worker.tunnel_dispatcher(send_tx);

        let writer_task = tokio::spawn(async move {
            while let Ok(msg) = rx.recv().await {
                let res = match msg {
                    OutboundWs::Binary(bytes) => writer.write_binary(&bytes).await,
                    OutboundWs::Pong(bytes) => writer.write_pong(&bytes).await,
                    OutboundWs::Close => {
                        let _ = writer.write_close().await;
                        break;
                    }
                };
                if res.is_err() {
                    break;
                }
            }
        });

        let reader_tx = tx.clone();
        let reader_coord = Arc::clone(&coord_session);
        let reader_coord_addr = coord_addr.clone();
        let global = goose_ir::GlobalContext::current();
        let reader_task = tokio::spawn(global.scope(async move {
            loop {
                let msg = match reader.read_message(MAX_TUNNEL_MESSAGE_BYTES).await {
                    Ok(msg) => msg,
                    Err(_) => break,
                };
                match msg {
                    WsMessage::Close => break,
                    WsMessage::Ping(payload) => {
                        if reader_tx.send(OutboundWs::Pong(payload)).is_err() {
                            break;
                        }
                    }
                    WsMessage::Pong(_) => {}
                    WsMessage::Binary(frame) => {
                        let Ok((call_id, kind, payload)) = decode_tunnel_frame(&frame) else {
                            break;
                        };
                        if call_id == 0 && kind == TUNNEL_FRAME_CONTROL {
                            if let Ok(WorkerChannelServerMsg::Error { .. }) =
                                serde_json::from_slice::<WorkerChannelServerMsg>(payload)
                            {
                                break;
                            }
                            continue;
                        }
                        if kind == TUNNEL_FRAME_REPLY && call_id.is_multiple_of(2) {
                            reader_coord.deliver_reply_slice(call_id, payload);
                        } else if dispatcher.dispatch_frame(&frame).is_err() {
                            break;
                        }
                    }
                }
            }
            reader_coord.close("Coordinator control channel closed");
            unregister_worker_tunnel(&reader_coord_addr, &reader_coord);
            dispatcher.close();
            let _ = reader_tx.send(OutboundWs::Close);
        }));

        Ok(Self {
            generation,
            rpc_addr,
            coord_addr,
            tx,
            coord_session,
            reader_task: Some(reader_task),
            writer_task: Some(writer_task),
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn rpc_addr(&self) -> &str {
        &self.rpc_addr
    }

    pub fn is_closed(&self) -> bool {
        self.coord_session.is_closed()
            || self
                .reader_task
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
    }

    pub fn send_heartbeat(
        &self,
        active_tasks: usize,
        cpu_cores: usize,
        cache: Option<goose_io::caching::CacheStats>,
    ) -> exn::Result<(), ControlError> {
        let frame = encode_control_frame(&WorkerChannelClientMsg::Heartbeat {
            generation: self.generation,
            active_tasks,
            cpu_cores: Some(cpu_cores),
            cache,
        })?;
        self.tx
            .send(OutboundWs::Binary(frame))
            .map_err(|_| ControlError::transport("Worker control channel is closed"))?;
        Ok(())
    }

    pub fn send_drain(&self) -> exn::Result<(), ControlError> {
        let frame = encode_control_frame(&WorkerChannelClientMsg::Drain {
            generation: self.generation,
        })?;
        self.tx
            .send(OutboundWs::Binary(frame))
            .map_err(|_| ControlError::transport("Worker control channel is closed"))?;
        Ok(())
    }

    pub async fn close(mut self) {
        let _ = self.tx.send(OutboundWs::Close);
        self.coord_session.close("Worker shutting down");
        unregister_worker_tunnel(&self.coord_addr, &self.coord_session);
        if let Some(writer) = self.writer_task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
        }
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
            let _ = reader.await;
        }
    }
}

impl Drop for WorkerChannelClient {
    fn drop(&mut self) {
        self.coord_session.close("Worker control channel dropped");
        unregister_worker_tunnel(&self.coord_addr, &self.coord_session);
        let _ = self.tx.send(OutboundWs::Close);
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
        }
        if let Some(writer) = self.writer_task.take() {
            writer.abort();
        }
    }
}
