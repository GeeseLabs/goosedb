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

//! Dedicated worker data-plane fetch server for pull-based `ShufflePartition` transfers.
//!
//! When a peer opens a persistent data-lane socket (`WireMessage::OpenDataChannel`), the
//! worker listener hands the socket off immediately to [`DataFetchServer`]. All subsequent
//! `FetchShuffleChunk` requests and spill reads execute inside this server's bounded
//! [`StageSessions`] pool — physically isolated from control-plane heartbeats (`Ping`),
//! `CancelJob`, `WorkLease`, and stage launch traffic.

use std::collections::HashMap;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::job_registry::WorkerJobRegistry;
use crate::distributed::partition_store::FetchChunkRequest;
use crate::distributed::partition_store::FetchChunkResponse;
use crate::distributed::partition_store::FetchStatus;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::WireMessage;
use crate::distributed::stage_sessions::StageSessions;
use crate::distributed::transport::FRAME_TIMEOUT;
use crate::distributed::transport::MAX_FRAME_BYTES;
use crate::distributed::transport::framing::InterruptScope;
use crate::distributed::transport::framing::PollHeader;
use crate::distributed::transport::framing::TimeoutCache;
use crate::distributed::transport::framing::host_cpus;

const DATA_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DATA_IDLE_TIMEOUT_NS: u64 = 60_000_000_000;

/// Scales maximum concurrent data-plane connections with host CPU count and `RLIMIT_NOFILE`.
pub(crate) fn data_connection_limit(cpus: usize, open_file_limit: Option<usize>) -> usize {
    let by_cpus = cpus.max(1).saturating_mul(16).clamp(32, 4096);
    match open_file_limit {
        Some(nofile) => by_cpus.min((nofile / 4).max(32)).min(nofile.max(1)),
        None => by_cpus,
    }
}

struct ActiveConnection {
    id: u64,
    socket: TcpStream,
    shutdown: Arc<AtomicBool>,
}

/// Dedicated server pool handling persistent `RpcLane::Data` pull-shuffle sockets.
pub(crate) struct DataFetchServer {
    next_conn_id: AtomicU64,
    active_sockets: Arc<Mutex<HashMap<u64, TcpStream>>>,
    sessions: Arc<StageSessions<ActiveConnection>>,
}

impl DataFetchServer {
    /// Creates a new isolated data-plane server serving `store`.
    pub(crate) fn new(
        store: Arc<ShufflePartitionStore>,
        inbox: Arc<WorkerJobRegistry>,
    ) -> Arc<Self> {
        let cpus = host_cpus();
        let warm = cpus.clamp(1, 64);
        let max_conns =
            data_connection_limit(cpus, goose_ir::GlobalContext::current().open_file_limit());
        let active_sockets: Arc<Mutex<HashMap<u64, TcpStream>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sockets_ref = Arc::clone(&active_sockets);
        let sessions = StageSessions::new(max_conns, warm, move |conn: ActiveConnection| {
            serve_data_connection(&store, &inbox, conn.socket, &conn.shutdown);
            sockets_ref.lock().remove(&conn.id);
        });
        Arc::new(Self {
            next_conn_id: AtomicU64::new(1),
            active_sockets,
            sessions,
        })
    }

    /// Accepts a freshly upgraded `OpenDataChannel` socket onto the isolated data lane.
    pub(crate) fn accept(&self, socket: TcpStream, shutdown: Arc<AtomicBool>) {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        let Ok(control_clone) = socket.try_clone() else {
            return;
        };
        let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        self.active_sockets.lock().insert(id, control_clone);
        let conn = ActiveConnection {
            id,
            socket,
            shutdown,
        };
        if let Err(err) = self.sessions.push(conn) {
            self.active_sockets.lock().remove(&id);
            let (mut rejected, reply) = err.into_item_and_wire_error("Worker data fetch pool");
            let mut tc = TimeoutCache::default();
            let _ = tc.write_frame(&mut rejected.socket, &reply);
            let _ = rejected.socket.shutdown(Shutdown::Both);
        }
    }

    /// Shuts down every active data-plane socket and joins all data-plane worker threads.
    pub(crate) fn close(&self) {
        let sockets: Vec<TcpStream> = self.active_sockets.lock().drain().map(|(_, s)| s).collect();
        for socket in sockets {
            let _ = socket.shutdown(Shutdown::Both);
        }
        self.sessions.close();
    }
}

fn serve_data_connection(
    store: &ShufflePartitionStore,
    inbox: &WorkerJobRegistry,
    mut socket: TcpStream,
    shutdown: &AtomicBool,
) {
    let mut timeouts = TimeoutCache::default();
    if timeouts
        .write_frame(&mut socket, &WireMessage::OpenDataChannelAck)
        .is_err()
    {
        let _ = socket.shutdown(Shutdown::Both);
        return;
    }

    let mut last_activity_ns = GlobalContext::current().monotonic_ns();
    while !shutdown.load(Ordering::Acquire) {
        let header = match timeouts.read_header_with_poll(
            &mut socket,
            DATA_POLL_INTERVAL,
            MAX_FRAME_BYTES,
            FRAME_TIMEOUT,
        ) {
            Ok(PollHeader::Eof) => break,
            Ok(PollHeader::Idle) => {
                let now_ns = GlobalContext::current().monotonic_ns();
                if now_ns.saturating_sub(last_activity_ns) >= DATA_IDLE_TIMEOUT_NS {
                    break;
                }
                continue;
            }
            Ok(PollHeader::Frame(h)) => h,
            Err(_) => break,
        };

        let msg = match timeouts.read_body(&mut socket, header) {
            Ok(msg) => msg,
            Err(err) => {
                let _ = timeouts
                    .write_frame(&mut socket, &WireMessage::from_distributed((*err).clone()));
                break;
            }
        };

        let transfer_scope = msg
            .transfer_job()
            .and_then(|job_id| inbox.transfer_scope(job_id));
        let write_ok = {
            let _transfer_deadline = transfer_scope
                .as_ref()
                .map(|(_, deadline)| deadline.enter());
            let _transfer_interrupt = transfer_scope
                .as_ref()
                .map(|(cancelled, _)| InterruptScope::enter(&[cancelled]));
            let stopped_err = if transfer_scope
                .as_ref()
                .is_some_and(|(cancelled, _)| cancelled.load(Ordering::Acquire))
            {
                Some(WireMessage::error(
                    ErrorCode::Cancelled,
                    "Worker job cancelled",
                ))
            } else if transfer_scope.is_some()
                && goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                Some(WireMessage::error(
                    ErrorCode::Cancelled,
                    "Query deadline expired",
                ))
            } else {
                None
            };
            let reply = match stopped_err {
                Some(err) => err,
                None => match msg {
                    WireMessage::FetchShuffleChunk { req } => handle_fetch_chunk(store, inbox, req),
                    WireMessage::FetchShuffleBatch {
                        max_total_bytes,
                        stop_on_incomplete,
                        reqs,
                    } => {
                        handle_fetch_batch(store, inbox, max_total_bytes, stop_on_incomplete, reqs)
                    }
                    other => WireMessage::from_distributed(DistributedError::new(
                        ErrorCode::DataCorruption,
                        format!("Unexpected message on data fetch channel: {other:?}"),
                    )),
                },
            };
            if matches!(&reply, WireMessage::Error { .. }) {
                drop((_transfer_interrupt, _transfer_deadline));
            }
            timeouts.write_frame(&mut socket, &reply).is_ok()
        };

        if !write_ok {
            break;
        }
        last_activity_ns = GlobalContext::current().monotonic_ns();
    }
    let _ = socket.shutdown(Shutdown::Both);
}

fn record_sent_shuffle_chunks(
    inbox: &WorkerJobRegistry,
    req: &FetchChunkRequest,
    resp: &FetchChunkResponse,
) {
    if req.partition_id == crate::distributed::protocol::COMPLETION_BUCKET || resp.chunks.is_empty()
    {
        return;
    }
    let Some(recorder) = inbox.shuffle_profile(req.job_id) else {
        return;
    };
    let frames = resp.chunks.len() as u64;
    let bytes: u64 = resp
        .chunks
        .iter()
        .fold(0u64, |acc, c| acc.saturating_add(c.len() as u64));
    let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
        exchange: req.exchange_id,
        sender: None,
        receiver: None,
    });
    crate::metrics::shuffle::record(
        &peer,
        &[
            (crate::metrics::shuffle::ShuffleMetric::SentFrames, frames),
            (crate::metrics::shuffle::ShuffleMetric::SentBytes, bytes),
            (
                crate::metrics::shuffle::ShuffleMetric::SentWireBytes,
                bytes.saturating_add(frames.saturating_mul(4)),
            ),
        ],
    );
}

pub(crate) fn handle_fetch_chunk(
    store: &ShufflePartitionStore,
    inbox: &WorkerJobRegistry,
    req: FetchChunkRequest,
) -> WireMessage {
    match store.fetch_chunks(req) {
        Ok(resp) => {
            record_sent_shuffle_chunks(inbox, &req, &resp);
            WireMessage::FetchShuffleChunkReply { resp }
        }
        Err(err) => WireMessage::from_distributed(err),
    }
}

pub(crate) fn handle_fetch_batch(
    store: &ShufflePartitionStore,
    inbox: &WorkerJobRegistry,
    max_total_bytes: u32,
    stop_on_incomplete: bool,
    reqs: Vec<FetchChunkRequest>,
) -> WireMessage {
    handle_fetch_batch_with_frame_limit(
        store,
        inbox,
        max_total_bytes,
        stop_on_incomplete,
        reqs,
        MAX_FRAME_BYTES,
    )
}

pub fn handle_fetch_batch_with_frame_limit(
    store: &ShufflePartitionStore,
    inbox: &WorkerJobRegistry,
    max_total_bytes: u32,
    stop_on_incomplete: bool,
    reqs: Vec<FetchChunkRequest>,
    max_frame_bytes: usize,
) -> WireMessage {
    let max_batch_bytes = usize::try_from(max_total_bytes.max(1))
        .unwrap_or(usize::MAX)
        .min((max_frame_bytes / 2).max(1));
    let mut used_bytes = 0usize;
    let mut frame_wire_bytes = 5usize; // tag + resp_count
    let mut resps = Vec::with_capacity(reqs.len());
    for (idx, mut req) in reqs.into_iter().enumerate() {
        if idx > 0 && used_bytes >= max_batch_bytes {
            break;
        }
        let remaining_frame = max_frame_bytes
            .saturating_sub(frame_wire_bytes)
            .saturating_sub(17); // 13B entry header + at least one 4B chunk len
        if idx > 0 && remaining_frame == 0 {
            break;
        }
        let avail = if idx == 0 {
            max_batch_bytes.saturating_sub(used_bytes).max(1)
        } else {
            max_batch_bytes
                .saturating_sub(used_bytes)
                .min(remaining_frame)
                .max(1)
        };
        req.max_bytes = req
            .max_bytes
            .min(u32::try_from(avail).unwrap_or(u32::MAX))
            .max(1);
        let fetched = if idx == 0 {
            store.fetch_chunks(req).map(|resp| Some((resp, None)))
        } else {
            store.try_fetch_chunks_non_blocking(req)
        };
        match fetched {
            Ok(Some((resp, pending_reclaim))) => {
                let resp_chunk_bytes: usize = resp
                    .chunks
                    .iter()
                    .fold(0usize, |acc, c| acc.saturating_add(c.len()));
                let resp_wire_len = 13usize
                    .saturating_add(resp.chunks.len().saturating_mul(4))
                    .saturating_add(resp_chunk_bytes);
                if idx > 0 && frame_wire_bytes.saturating_add(resp_wire_len) > max_frame_bytes {
                    // Drop `pending_reclaim` without committing so the partition's chunks stay
                    // intact for the client's follow-up fetch.
                    break;
                }
                record_sent_shuffle_chunks(inbox, &req, &resp);
                let status = resp.status;
                used_bytes = used_bytes.saturating_add(resp_chunk_bytes);
                frame_wire_bytes = frame_wire_bytes.saturating_add(resp_wire_len);
                resps.push(resp);
                if let Some(reclaim) = pending_reclaim {
                    store.commit_consume_once_reclaim(reclaim);
                }
                if stop_on_incomplete && status != FetchStatus::Eof {
                    break;
                }
            }
            Ok(None) => break,
            Err(err) => return WireMessage::from_distributed(err),
        }
    }
    WireMessage::FetchShuffleBatchReply { resps }
}
