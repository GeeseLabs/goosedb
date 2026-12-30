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

//! Coordinator-side WebSocket upgrade and worker tunnel server loop.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_distributed::transport::TUNNEL_FRAME_REPLY;
use goose_distributed::transport::TUNNEL_FRAME_REQUEST;
use goose_distributed::transport::TunnelSession;
use goose_distributed::transport::decode_tunnel_frame;
use goose_distributed::transport::dispatch_coordinator_tunnel_request;
use goose_distributed::transport::register_worker_tunnel;
use goose_distributed::transport::unregister_worker_tunnel;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ControlPlane;
use crate::cluster::WorkerHeartbeat;
use crate::cluster::WorkerRegistration;
use crate::cluster::WorkerTransport;
use crate::worker_channel::MAX_TUNNEL_MESSAGE_BYTES;
use crate::worker_channel::WorkerChannelClientMsg;
use crate::worker_channel::WorkerChannelServerMsg;
use crate::worker_channel::WorkerChannelTimeouts;
use crate::worker_channel::encode_control_frame;
use crate::worker_channel::queue::BoundedWsQueue;
use crate::worker_channel::queue::OutboundWs;
use crate::worker_channel::queue::WsWriterContext;
use crate::worker_channel::queue::bounded_tunnel_sender;
use crate::worker_channel::queue::configure_ws_tcp_keepalive;
use crate::worker_channel::queue::spawn_ws_writer_loop;
use crate::worker_channel::queue::ws_timeout;
use crate::worker_channel::ws::WsMessage;
use crate::worker_channel::ws::WsRole;
use crate::worker_channel::ws::WsStream;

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
    stream: TcpStream,
    leftover: Vec<u8>,
    accept_key: String,
    control: ControlPlane,
) -> exn::Result<(), ControlError> {
    accept_worker_channel_with_timeouts(
        stream,
        leftover,
        accept_key,
        control,
        WorkerChannelTimeouts::default(),
    )
    .await
}

/// Completes the HTTP 101 WebSocket upgrade with explicit liveness and queue bounds.
pub async fn accept_worker_channel_with_timeouts(
    mut stream: TcpStream,
    leftover: Vec<u8>,
    accept_key: String,
    control: ControlPlane,
    timeouts: WorkerChannelTimeouts,
) -> exn::Result<(), ControlError> {
    let _ = stream.set_nodelay(true);
    configure_ws_tcp_keepalive(&stream);
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept_key}\r\n\
         \r\n"
    );
    ws_timeout(timeouts.write_timeout, async {
        stream.write_all(response.as_bytes()).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| ControlError::timeout("Timed out writing WebSocket 101 response"))?
    .map_err(|e| ControlError::transport(format!("WebSocket 101 write error: {e}")))?;

    let ws = WsStream::new(stream, WsRole::Server, leftover);
    let (mut reader, mut writer) = ws.into_split();

    let hello_msg = reader
        .read_message_timeout(64 * 1024, timeouts.hello_timeout)
        .await
        .map_err(|e| {
            if e.code == goose_ir::ErrorCode::Timeout {
                ControlError::transport("Timed out waiting for worker channel Hello").into()
            } else {
                e
            }
        })?;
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
        memory_budget_bytes,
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
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::error(&err))?;
        let _ = writer
            .write_binary_timeout(&err_frame, timeouts.write_timeout)
            .await;
        let _ = writer.write_close_timeout(timeouts.write_timeout).await;
        return Err(err);
    }

    let queue = BoundedWsQueue::new(
        Arc::clone(&control.global),
        timeouts.outbound_queue_capacity,
    );
    let closed = Arc::new(AtomicBool::new(false));
    let send_tx = bounded_tunnel_sender(
        Arc::clone(&queue),
        timeouts.outbound_send_timeout,
        Arc::clone(&closed),
    );
    let session = TunnelSession::new(send_tx);
    let generation = control.cluster.next_worker_generation();
    let tunnel_addr = format!("tunnel://{worker_id}#{generation}");
    let slots = if slot_capacity > 0 {
        slot_capacity
    } else {
        goose_distributed::cluster::worker_capacity_for_host(
            &control.global,
            cpu_cores.max(1),
            None,
        )
    };

    {
        let _global = control.global.enter();
        register_worker_tunnel(tunnel_addr.clone(), Arc::clone(&session));
    }
    let reg_result = control.cluster.register_tunnel_worker(WorkerRegistration {
        worker_id: worker_id.clone(),
        http_addr,
        cpu_cores,
        slot_capacity: slots,
        memory_budget_bytes,
        instance_id,
        build: crate::cluster::WorkerBuildInfo::from_registration(
            protocol_version,
            engine_version,
            git_sha,
        ),
        transport: WorkerTransport::Tunnel {
            tunnel_addr: tunnel_addr.clone(),
            direct_tcp_addr,
            generation,
        },
    });
    if let Err(err) = reg_result {
        {
            let _global = control.global.enter();
            unregister_worker_tunnel(&tunnel_addr, &session);
        }
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::error(&err))?;
        let _ = writer
            .write_binary_timeout(&err_frame, timeouts.write_timeout)
            .await;
        let _ = writer.write_close_timeout(timeouts.write_timeout).await;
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
        .write_binary_timeout(&registered, timeouts.write_timeout)
        .await?;

    let writer_task = spawn_ws_writer_loop(
        writer,
        WsWriterContext {
            global: Arc::clone(&control.global),
            queue: Arc::clone(&queue),
            closed: Arc::clone(&closed),
            session: Arc::clone(&session),
            timeouts,
            worker_log_id: Some(worker_id.clone()),
        },
        || {},
    );

    let mut graceful_close = false;
    loop {
        if closed.load(Ordering::Acquire) {
            break;
        }
        let msg = match reader
            .read_message_timeout(MAX_TUNNEL_MESSAGE_BYTES, timeouts.read_idle_timeout)
            .await
        {
            Ok(msg) => msg,
            Err(err) => {
                if err.code == goose_ir::ErrorCode::Timeout {
                    log::warn!(
                        "Worker tunnel '{worker_id}' (generation={generation}) timed out after {:?} without frames/pong; closing half-open channel",
                        timeouts.read_idle_timeout
                    );
                }
                break;
            }
        };
        match msg {
            WsMessage::Close => {
                graceful_close = true;
                break;
            }
            WsMessage::Ping(payload) => {
                if !queue.push_pong(payload) {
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
                        if !queue.push_control(OutboundWs::Binary(reply)) {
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
                                memory_budget_bytes,
                                cache,
                            } => match control.cluster.record_heartbeat(WorkerHeartbeat {
                                worker_id: &worker_id,
                                generation: Some(hb_gen),
                                active_tasks,
                                cpu_cores,
                                cache,
                                memory_budget_bytes,
                                shuffle_reservoir: None,
                            }) {
                                Ok(_) => WorkerChannelServerMsg::HeartbeatAck,
                                Err(e) => WorkerChannelServerMsg::error(&e),
                            },
                            WorkerChannelClientMsg::Drain { generation: d_gen } => {
                                match control
                                    .cluster
                                    .drain_worker_generation(&worker_id, Some(d_gen))
                                {
                                    Ok(_) => WorkerChannelServerMsg::DrainAck,
                                    Err(e) => WorkerChannelServerMsg::error(&e),
                                }
                            }
                            WorkerChannelClientMsg::Hello { .. } => {
                                WorkerChannelServerMsg::error(&ControlError::invalid_request(
                                    "Duplicate Hello on active worker channel",
                                ))
                            }
                        };
                        if let Ok(encoded) = encode_control_frame(&response)
                            && !queue.push_control(OutboundWs::Binary(encoded))
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    closed.store(true, Ordering::Release);
    if graceful_close {
        queue.close_with_frame();
    } else {
        queue.close_abort();
    }
    let writer_abort = writer_task.abort_handle();
    if ws_timeout(timeouts.write_timeout, writer_task)
        .await
        .is_err()
    {
        writer_abort.abort();
    }
    Ok(())
}
