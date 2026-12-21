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

use std::io;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_vector::GooseFrame;
use goose_vector::QueryDeadline;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::decode_row_vector_chunk;
use goose_vector::row_vector_chunk_decode_reservation;
use parking_lot::Mutex;

use super::DistributedError;
use super::protocol::ChunkPayload;
use super::protocol::WireMessage;
use super::transport::read_frame_bounded;
use super::transport::tunnel::TunnelResultChannel;
use super::transport::write_frame;
use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::engine::RootOutput;

const TARGET_BYTES: usize = 1 << 20;

pub fn deliver(
    sink: &RootOutput,
    pool: Arc<MemoryPool>,
    bytes: ChunkPayload,
) -> exn::Result<(), DistributedError> {
    let needed =
        row_vector_chunk_decode_reservation(&bytes).map_err(DistributedError::from_vector)?;
    let mut charge = MemoryReservation::new(Some(pool), "Root result decode");
    charge
        .try_grow(needed)
        .map_err(DistributedError::from_exec)?;
    let batches = decode_row_vector_chunk(&bytes).map_err(DistributedError::from_vector)?;
    // Mounted vectors now own their buffers. A paused consumer must not hold
    // host-wide ingress bytes or transient decompression headroom.
    drop(bytes);
    charge
        .try_resize(crate::memory_pool::estimate_batches_bytes(&batches))
        .map_err(DistributedError::from_exec)?;
    for batch in batches {
        if batch.active_rows() != 0 {
            sink(batch).map_err(DistributedError::from_exec)?;
        }
    }
    Ok(())
}

/// Transport sink for streaming root stage result batches back to the coordinator.
pub enum ResultChannel {
    Tcp(TcpStream),
    Tunnel(TunnelResultChannel),
}

impl ResultChannel {
    fn send_batch(&mut self, msg: &WireMessage) -> exn::Result<(), DistributedError> {
        match self {
            Self::Tcp(socket) => write_frame(socket, msg).inspect_err(|_| {
                // The length prefix or any prefix of the body may be on the
                // wire. Forbid the stage handler from appending a terminal frame.
                let _ = socket.shutdown(Shutdown::Both);
            }),
            Self::Tunnel(channel) => channel.send_batch(msg),
        }
    }

    fn wait_credit(
        &mut self,
        cancelled: &AtomicBool,
        shutdown: Option<&AtomicBool>,
    ) -> exn::Result<(), DistributedError> {
        match self {
            Self::Tcp(socket) => wait_credit(socket, cancelled, shutdown),
            Self::Tunnel(channel) => channel.wait_credit(cancelled, shutdown),
        }
    }
}

/// One outstanding packet per root fragment. The response doubles as credit for
/// its successor, so the worker stops pulling while the consumer processes it.
#[cfg(feature = "test-utils")]
pub fn sender(
    channel: ResultChannel,
    cancelled: Arc<AtomicBool>,
    pool: Arc<MemoryPool>,
) -> RootOutput {
    sender_with_shutdown(channel, cancelled, None, pool)
}

/// Variant of [`sender`] that also observes a worker-wide shutdown flag so
/// worker shutdown interrupts stalled result credit waits without hanging.
pub fn sender_with_shutdown(
    channel: ResultChannel,
    cancelled: Arc<AtomicBool>,
    shutdown: Option<Arc<AtomicBool>>,
    pool: Arc<MemoryPool>,
) -> RootOutput {
    let channel = Mutex::new(channel);
    Arc::new(move |batch| {
        let mut channel = channel.lock();
        let mut offset = 0;
        while offset < batch.num_rows {
            let mut count = batch.num_rows - offset;
            let mut charge = MemoryReservation::new(Some(pool.clone()), "Root result encode");
            let bytes = loop {
                let slice = if count == batch.num_rows {
                    batch.clone()
                } else {
                    batch.slice(offset, count)
                };
                if slice.active_rows() == 0 {
                    break None;
                }
                let workspace = GooseFrame::encode_workspace_bound(&slice).saturating_add(8);
                // A dictionary may own large unused values even in a small
                // logical slice. Narrow the slice before allocating its frame.
                if count > 1 && workspace > 8 * TARGET_BYTES {
                    count = count.div_ceil(2);
                    continue;
                }
                if let Err(error) = charge.try_resize(workspace) {
                    if count == 1 {
                        return Err(error);
                    }
                    count = count.div_ceil(2);
                    continue;
                }
                let mut encoder = RowVectorChunkEncoder::default();
                encoder.try_push(&slice).map_err(ExecError::from_vector)?;
                charge.try_resize(encoder.capacity_bytes())?;
                let compress = charge
                    .try_grow(encoder.encoded_bytes().saturating_mul(3))
                    .is_ok();
                let bytes = encoder.finish_maybe_compressed(compress);
                charge.try_resize(bytes.capacity())?;
                if count == 1 || bytes.len() <= TARGET_BYTES {
                    break Some(bytes);
                }
                count = count.div_ceil(2);
            };
            offset += count;
            let Some(bytes) = bytes else { continue };
            let result = channel
                .send_batch(&WireMessage::StageResultBatch {
                    bytes: bytes.into(),
                })
                .and_then(|()| channel.wait_credit(&cancelled, shutdown.as_deref()));
            if let Err(error) = result {
                cancelled.store(true, Ordering::Release);
                return Err(ExecError::from_distributed(error));
            }
        }
        Ok(())
    })
}

fn wait_credit(
    stream: &mut TcpStream,
    cancelled: &AtomicBool,
    shutdown: Option<&AtomicBool>,
) -> exn::Result<(), DistributedError> {
    loop {
        if cancelled.load(Ordering::Acquire)
            || shutdown.is_some_and(|flag| flag.load(Ordering::Acquire))
            || QueryDeadline::current().remaining_ms() == Some(0)
        {
            let _ = stream.shutdown(Shutdown::Both);
            exn::bail!(DistributedError::cancelled("Root result stream cancelled"));
        }
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .map_err(|e| DistributedError::transport(e.to_string()))?;
        match stream.peek(&mut [0]) {
            Ok(0) => exn::bail!(DistributedError::cancelled(
                "Root result consumer disconnected"
            )),
            Ok(_) => break,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => exn::bail!(DistributedError::transport(e.to_string())),
        }
    }
    match read_frame_bounded(stream, 1, Duration::from_secs(5)).inspect_err(|_| {
        let _ = stream.shutdown(Shutdown::Both);
    })? {
        WireMessage::ResultCredit => Ok(()),
        WireMessage::StopResultStream => {
            Err(DistributedError::cancelled("Root result consumer stopped").into())
        }
        _ => {
            let _ = stream.shutdown(Shutdown::Both);
            Err(DistributedError::data_corruption("Unexpected root result acknowledgement").into())
        }
    }
}
