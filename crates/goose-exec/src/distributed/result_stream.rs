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

use std::collections::VecDeque;
use std::io;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_vector::GooseFrame;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::row_vector_chunk_decode_reservation;
use parking_lot::Mutex;

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::distributed::DistributedError;
use crate::distributed::decode_wire_chunk;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::WireMessage;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::pull_stream::PullShuffleStats;
use crate::distributed::pull_stream::PullShuffleStream;
use crate::distributed::pull_stream::ShuffleChunkFetcher;
use crate::distributed::transport::framing::write_frame_for;
use crate::distributed::transport::read_frame_bounded;
use crate::distributed::transport::tunnel::TunnelResultChannel;
use crate::engine::ExchangeBatchStream;
use crate::engine::RootOutput;

const TARGET_BYTES: usize = 1 << 20;

pub fn deliver(
    sink: &RootOutput,
    pool: Arc<MemoryPool>,
    bytes: ChunkPayload,
) -> exn::Result<(), DistributedError> {
    let (batches, _charge) = decode(pool, bytes)?;
    for batch in batches {
        if batch.active_rows() != 0 {
            sink(batch)?;
        }
    }
    Ok(())
}

pub(crate) fn decode(
    pool: Arc<MemoryPool>,
    bytes: ChunkPayload,
) -> exn::Result<(Vec<RowVector>, MemoryReservation), DistributedError> {
    let needed =
        row_vector_chunk_decode_reservation(&bytes).map_err(DistributedError::from_vector)?;
    let mut charge = MemoryReservation::new(Some(pool), "Root result decode");
    charge.try_grow(needed)?;
    let batches = decode_wire_chunk(&bytes).map_err(DistributedError::from_vector)?;
    // Mounted vectors now own their buffers. A paused consumer must not hold
    // host-wide ingress bytes or transient decompression headroom.
    drop(bytes);
    charge.try_resize(crate::memory_pool::estimate_batches_bytes(&batches))?;
    Ok((batches, charge))
}

/// Transport sink for streaming root stage result batches back to the coordinator.
pub enum ResultChannel {
    Tcp(TcpStream),
    Tunnel(TunnelResultChannel),
}

impl ResultChannel {
    fn send_batch(
        &mut self,
        tenant: &goose_ir::TenantTag,
        msg: &WireMessage,
    ) -> exn::Result<(), DistributedError> {
        match self {
            Self::Tcp(socket) => write_frame_for(tenant, socket, msg).inspect_err(|_| {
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
#[cfg(feature = "test-utils")]
pub fn sender_with_shutdown(
    channel: ResultChannel,
    cancelled: Arc<AtomicBool>,
    shutdown: Option<Arc<AtomicBool>>,
    pool: Arc<MemoryPool>,
) -> RootOutput {
    sender_for_tenant(Default::default(), channel, cancelled, shutdown, pool)
}

pub(crate) fn sender_for_tenant(
    tenant: goose_ir::TenantTag,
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
                .send_batch(
                    &tenant,
                    &WireMessage::StageResultBatch {
                        bytes: bytes.into(),
                    },
                )
                .and_then(|()| channel.wait_credit(&cancelled, shutdown.as_deref()));
            if let Err(error) = result {
                cancelled.store(true, Ordering::Release);
                return Err(error);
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

/// Slices at most `max_rows` active rows across a carry buffer and `next_batch` producer,
/// returning `(page_batches, remaining_row_budget)`.
pub(crate) fn slice_batch_page(
    carry: &mut Option<RowVector>,
    max_rows: usize,
    mut next_batch: impl FnMut() -> exn::Result<Option<RowVector>, ExecError>,
) -> exn::Result<(Vec<RowVector>, usize), ExecError> {
    let mut out = Vec::new();
    let mut remaining = max_rows;
    while remaining > 0 {
        let batch = if let Some(pending) = carry.take() {
            pending
        } else {
            let Some(next) = next_batch()? else {
                break;
            };
            next
        };
        let active = batch.active_rows();
        if active == 0 {
            continue;
        }
        if active <= remaining {
            remaining -= active;
            out.push(batch);
        } else {
            let compact = batch.into_compact();
            let head = compact.slice(0, remaining);
            let tail = compact.slice(remaining, compact.num_rows - remaining);
            *carry = Some(tail);
            out.push(head);
            remaining = 0;
            break;
        }
    }
    Ok((out, remaining))
}

/// Paged terminal result puller for large `SELECT` outputs stored in worker
/// [`ShufflePartitionStore`]s.
///
/// Streams pages of up to `max_rows` rows on demand while strictly bounding buffered bytes via
/// [`PullShuffleConfig::max_inflight_fetch_bytes`], ensuring the coordinator never materializes
/// or proxies the entire query result set in memory.
pub struct ResultPartitionPager {
    streams: Mutex<VecDeque<PullShuffleStream>>,
    completed_stats: Mutex<PullShuffleStats>,
    carry: Mutex<Option<RowVector>>,
    cancelled: Arc<AtomicBool>,
    deadline: QueryDeadline,
}

impl ResultPartitionPager {
    /// Opens a paged reader across all terminal partitions listed in `directory`.
    pub fn open(
        job_id: u64,
        directory: &ExchangeDirectory,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let all_parts: Vec<u16> = (0..directory.num_partitions).collect();
        let slices = directory.plan_worker_slices(&all_parts, 0, false);
        let stream = PullShuffleStream::new(
            job_id,
            slices,
            pool,
            fetcher,
            local,
            cancelled.clone(),
            config,
        );
        let mut streams = VecDeque::with_capacity(1);
        streams.push_back(stream);
        Self {
            streams: Mutex::new(streams),
            completed_stats: Mutex::new(PullShuffleStats::default()),
            carry: Mutex::new(None),
            cancelled,
            deadline: QueryDeadline::current(),
        }
    }

    /// Opens a paged reader that drains `directory` one producer slice at a time in strict
    /// producer order (`0..W`), preserving global ordering across range-sorted worker outputs.
    pub fn open_ordered(
        job_id: u64,
        directory: &ExchangeDirectory,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let all_parts: Vec<u16> = (0..directory.num_partitions).collect();
        let mut slices = directory.plan_worker_slices(&all_parts, 0, false);
        slices.sort_by_key(|s| (s.producer_id, s.partition_id));
        let mut streams = VecDeque::with_capacity(slices.len());
        for slice in slices {
            streams.push_back(PullShuffleStream::new(
                job_id,
                vec![slice],
                Arc::clone(&pool),
                Arc::clone(&fetcher),
                local.clone(),
                Arc::clone(&cancelled),
                config,
            ));
        }
        Self {
            streams: Mutex::new(streams),
            completed_stats: Mutex::new(PullShuffleStats::default()),
            carry: Mutex::new(None),
            cancelled,
            deadline: QueryDeadline::current(),
        }
    }

    fn next_stream_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            let mut streams = self.streams.lock();
            let Some(front) = streams.front() else {
                return Ok(None);
            };
            match front.next_batch()? {
                Some(batch) => return Ok(Some(batch)),
                None => {
                    let done = streams.pop_front().expect("front exists");
                    let st = done.stats();
                    let mut acc = self.completed_stats.lock();
                    acc.remote_fetches = acc.remote_fetches.saturating_add(st.remote_fetches);
                    acc.local_fetches = acc.local_fetches.saturating_add(st.local_fetches);
                    acc.wire_bytes_fetched =
                        acc.wire_bytes_fetched.saturating_add(st.wire_bytes_fetched);
                    acc.local_zero_copy_batches = acc
                        .local_zero_copy_batches
                        .saturating_add(st.local_zero_copy_batches);
                    acc.pending_polls = acc.pending_polls.saturating_add(st.pending_polls);
                    acc.peak_inflight_bytes = acc.peak_inflight_bytes.max(st.peak_inflight_bytes);
                }
            }
        }
    }

    /// Reads the next page containing at most `max_rows` rows (`Ok(Vec::new())` at EOF).
    pub fn next_page(&self, max_rows: usize) -> exn::Result<Vec<RowVector>, ExecError> {
        let _deadline = self.deadline.enter();
        let check = || -> exn::Result<(), ExecError> {
            if self.cancelled.load(Ordering::Acquire)
                || QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(ExecError::cancelled("Result paging cancelled"));
            }
            Ok(())
        };
        check()?;
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        let mut carry = self.carry.lock();
        let (out, _) = slice_batch_page(&mut carry, max_rows, || {
            check()?;
            self.next_stream_batch()
        })?;
        check()?;
        Ok(out)
    }

    /// Returns underlying pull-shuffle diagnostics (including peak in-flight bytes).
    #[cfg(feature = "test-utils")]
    pub fn stats(&self) -> PullShuffleStats {
        let mut acc = *self.completed_stats.lock();
        let streams = self.streams.lock();
        for s in streams.iter() {
            let st = s.stats();
            acc.remote_fetches = acc.remote_fetches.saturating_add(st.remote_fetches);
            acc.local_fetches = acc.local_fetches.saturating_add(st.local_fetches);
            acc.wire_bytes_fetched = acc.wire_bytes_fetched.saturating_add(st.wire_bytes_fetched);
            acc.local_zero_copy_batches = acc
                .local_zero_copy_batches
                .saturating_add(st.local_zero_copy_batches);
            acc.pending_polls = acc.pending_polls.saturating_add(st.pending_polls);
            acc.peak_inflight_bytes = acc.peak_inflight_bytes.max(st.peak_inflight_bytes);
        }
        acc
    }
}
