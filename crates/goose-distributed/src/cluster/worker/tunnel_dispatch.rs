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

//! Worker-side control-tunnel RPC dispatcher and concurrent stage session queue.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::DistributedError;
use crate::cluster::worker::TunnelStageCall;
use crate::cluster::worker::WorkerState;
use crate::cluster::worker::handle_stage_request;
use crate::cluster::worker::handle_worker_request;
use crate::protocol::RpcLane;
use crate::protocol::WireMessage;
use crate::result_stream::ResultChannel;
use crate::stage_sessions::StageSessions;
use crate::transport::TUNNEL_FRAME_REPLY;
use crate::transport::TUNNEL_FRAME_REQUEST;
use crate::transport::TunnelSender;
use crate::transport::decode_tunnel_frame;
use crate::transport::encode_tunnel_frame;
use crate::transport::tunnel::PendingCall;
use crate::transport::tunnel::TunnelResultChannel;

/// Dispatches coordinator-initiated RPCs arriving on an outbound worker control tunnel into the
/// worker's bounded stage and control thread pools without blocking the tunnel reader loop.
pub struct WorkerTunnelDispatcher {
    stages: Arc<StageSessions<TunnelStageCall>>,
    control: Arc<StageSessions<(u64, WireMessage)>>,
    data: Arc<StageSessions<(u64, WireMessage)>>,
    active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>>,
    send_tx: TunnelSender,
    state: Arc<WorkerState>,
    generation: u64,
    closed: AtomicBool,
}

impl WorkerTunnelDispatcher {
    pub(crate) fn new(
        state: Arc<WorkerState>,
        shutdown: Arc<AtomicBool>,
        send_tx: TunnelSender,
    ) -> Self {
        let (stage_threads, _) =
            crate::transport::pool_sizes(state.host.available_parallelism().max(1));
        let active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let st_stage = Arc::clone(&state);
        let sh_stage = Arc::clone(&shutdown);
        let tx_stage = Arc::clone(&send_tx);
        let streams_stage = Arc::clone(&active_streams);
        let stages = StageSessions::new(
            1024,
            stage_threads,
            move |(call_id, msg, stream_rx): (u64, WireMessage, Option<Arc<PendingCall>>)| {
                let channel = stream_rx.map(|rx| {
                    ResultChannel::Tunnel(TunnelResultChannel::new(
                        call_id,
                        Arc::clone(&tx_stage),
                        rx,
                    ))
                });
                let (reply, _charge) = crate::cluster::worker::dispatch::stage_reply(
                    msg, &st_stage, &sh_stage, channel,
                );
                streams_stage.lock().remove(&call_id);
                let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                let _ = (tx_stage)(frame);
            },
        );

        static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);
        let generation = NEXT_GENERATION.fetch_add(1, Ordering::Relaxed);
        let st_ctrl = Arc::clone(&state);
        let sh_ctrl = Arc::clone(&shutdown);
        let tx_ctrl = Arc::clone(&send_tx);
        let control = StageSessions::new(1024, stage_threads.clamp(2, 8), move |(call_id, msg)| {
            let reply = match msg {
                WireMessage::OpenJob { job_id, .. }
                | WireMessage::ClearJob { job_id }
                | WireMessage::CancelJob { job_id } => {
                    // Serialize changes of ownership with disconnect cleanup.
                    let mut owners = st_ctrl.tunnel_jobs.lock();
                    let open = matches!(msg, WireMessage::OpenJob { .. });
                    let clear = matches!(msg, WireMessage::ClearJob { .. });
                    if owners
                        .get(&job_id)
                        .is_some_and(|&owner| owner > generation || (!open && owner != generation))
                    {
                        WireMessage::error(ErrorCode::Cancelled, "Stale tunnel job")
                    } else {
                        if open {
                            owners.insert(job_id, generation);
                        }
                        let reply = handle_worker_request(msg, &st_ctrl, &sh_ctrl);
                        if clear && !matches!(reply, WireMessage::Error { .. }) {
                            owners.remove(&job_id);
                        }
                        reply
                    }
                }
                _ => handle_worker_request(msg, &st_ctrl, &sh_ctrl),
            };
            let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
            let _ = (tx_ctrl)(frame);
        });

        let st_data = Arc::clone(&state);
        let sh_data = Arc::clone(&shutdown);
        let tx_data = Arc::clone(&send_tx);
        let data = StageSessions::new(1024, stage_threads.clamp(2, 8), move |(call_id, msg)| {
            let reply = handle_stage_request(msg, &st_data, &sh_data, None);
            let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
            let _ = (tx_data)(frame);
        });

        Self {
            stages,
            control,
            data,
            active_streams,
            send_tx,
            state,
            generation,
            closed: AtomicBool::new(false),
        }
    }

    /// Dispatches one binary frame received from the coordinator over the control tunnel.
    pub fn dispatch_frame(&self, frame: &[u8]) -> exn::Result<(), DistributedError> {
        let (call_id, kind, payload) = decode_tunnel_frame(frame)?;
        match kind {
            TUNNEL_FRAME_REPLY => {
                let target = self.active_streams.lock().get(&call_id).cloned();
                if let Some(stream) = target {
                    stream.push_slice(payload);
                }
                Ok(())
            }
            TUNNEL_FRAME_REQUEST => {
                let msg = match WireMessage::decode(payload) {
                    Ok(msg) => msg,
                    Err(e) => {
                        let reply = WireMessage::error(e.code, e.message.clone());
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                        return Ok(());
                    }
                };
                if msg.lane() == RpcLane::Data {
                    if let Err(err) = self
                        .data
                        .push_for_host(Arc::clone(&self.state.host), (call_id, msg))
                    {
                        let (_, reply) = err.into_item_and_wire_error("Worker data queue");
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                    }
                } else if msg.is_blocking_stage_message() {
                    let stream_rx = if matches!(
                        msg,
                        WireMessage::RunStage {
                            stream_results: true,
                            ..
                        }
                    ) {
                        let rx = Arc::new(PendingCall::default());
                        let mut streams = self.active_streams.lock();
                        if self.closed.load(Ordering::Acquire) {
                            return Err(DistributedError::transport("Control tunnel closed").into());
                        }
                        streams.insert(call_id, Arc::clone(&rx));
                        Some(rx)
                    } else {
                        None
                    };
                    if let Err(err) = self
                        .stages
                        .push_for_host(Arc::clone(&self.state.host), (call_id, msg, stream_rx))
                    {
                        self.active_streams.lock().remove(&call_id);
                        let (_, reply) = err.into_item_and_wire_error("Worker request queue");
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                    }
                } else if let Err(err) = self
                    .control
                    .push_for_host(Arc::clone(&self.state.host), (call_id, msg))
                {
                    let (_, reply) = err.into_item_and_wire_error("Worker control queue");
                    let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                    let _ = (self.send_tx)(out);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Stops accepting new calls, wakes any blocked streaming stages, and joins worker threads.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let streams: Vec<_> = self
            .active_streams
            .lock()
            .drain()
            .map(|(_, rx)| rx)
            .collect();
        for rx in streams {
            rx.close("Control tunnel disconnected".to_owned());
        }
        // Finish in-flight opens before taking the ownership snapshot.
        self.control.close();
        {
            let state = &self.state;
            let mut owners = state.tunnel_jobs.lock();
            // Wake all producers and consumers before waiting for any stage to drain.
            for (&id, &owner) in owners.iter() {
                if owner == self.generation {
                    if let Ok(flag) = state.inbox.flag(id) {
                        flag.store(true, Ordering::Release);
                    }
                    state.partition_store.cancel_job(id);
                }
            }
            owners.retain(|&id, owner| {
                if *owner != self.generation {
                    return true;
                }
                // A disconnected coordinator cannot accept credit refunds.
                handle_worker_request(
                    WireMessage::CancelJob { job_id: id },
                    state,
                    &state.shutdown,
                );
                state.partition_store.clear_job(id);
                false
            });
        }
        self.data.close();
        self.stages.close();
    }
}

impl Drop for WorkerTunnelDispatcher {
    fn drop(&mut self) {
        self.close();
    }
}

/// Observes only physical fragment dispatch and its terminal reply.
pub type FragmentObserver =
    Box<dyn Fn(u64, u64, usize, Option<u64>) -> Box<dyn FnOnce(&WireMessage) + Send> + Send + Sync>;
