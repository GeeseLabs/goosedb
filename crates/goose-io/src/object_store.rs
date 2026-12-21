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
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

pub use bytes::Bytes;
use goose_ir::ErrorCode;
use parking_lot::Mutex;
use parquet::file::metadata::ParquetMetaData;

use crate::error::IoError;

pub(crate) mod meta_pipeline;
#[cfg(feature = "test-utils")]
pub(crate) mod sim;
pub(crate) mod wire_reads;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use sim::SimulatedObjectStore;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use sim::SimulatedObjectStoreConfig;
pub use wire_reads::WireReadSnapshot;
pub use wire_reads::WireReads;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Global lazily-initialized multi-threaded `tokio` runtime dedicated solely to async I/O.
/// Compute threads on `MorselThreadPool` remain 100% synchronous and never embed `.await`
/// inside vectorized decode/filter/join/aggregate loops.
pub fn io_runtime() -> Arc<crate::IoRuntime> {
    crate::IoGlobalContext::current().runtime()
}

pub(crate) fn spawn_blocking_io<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let deadline = io_deadline();
    io_runtime().spawn_blocking(move || {
        let _host = host.enter();
        let _tenant = tenant.enter();
        let _deadline = deadline.replace();
        work()
    })
}
pub(crate) fn spawn_io<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    io_runtime().spawn(scope_io(io_deadline(), future))
}

tokio::task_local! { static QUERY_SCAN: goose_vector::ScanByteBudget; }

pub(crate) fn query_scan() -> goose_vector::ScanByteBudget {
    QUERY_SCAN
        .try_with(Clone::clone)
        .unwrap_or_else(|_| goose_vector::ScanByteBudget::current())
}

tokio::task_local! {
    static IO_DEADLINE: goose_vector::QueryDeadline;
    static IN_IO_SCOPE: ();
}

pub(crate) fn in_async_io_scope() -> bool {
    IN_IO_SCOPE.try_with(|()| true).unwrap_or(false)
}

pub(crate) fn scope_io<F: Future>(
    deadline: goose_vector::QueryDeadline,
    future: F,
) -> impl Future<Output = F::Output> {
    goose_ir::GlobalContext::current().scope(
        goose_ir::TenantTag::current()
            .scope(IN_IO_SCOPE.scope((), scope_request(query_scan(), deadline, future))),
    )
}

/// Carry the caller's budget and deadline into a long-lived I/O task. The
/// operation decides where it is safe to interrupt a transfer.
pub(crate) fn scope_request<F: Future>(
    budget: goose_vector::ScanByteBudget,
    deadline: goose_vector::QueryDeadline,
    future: F,
) -> impl Future<Output = F::Output> {
    IO_DEADLINE.scope(deadline, QUERY_SCAN.scope(budget, future))
}

pub(crate) fn io_deadline() -> goose_vector::QueryDeadline {
    IO_DEADLINE
        .try_with(|deadline| *deadline)
        .unwrap_or_else(|_| goose_vector::QueryDeadline::current())
}

pub(crate) async fn wait_for_cancellation(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Cancel only reads. Write publication and cleanup use their own interruption rules.
pub(crate) async fn query_read<T>(
    budget: &goose_vector::ScanByteBudget,
    deadline: goose_vector::QueryDeadline,
    future: impl Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    let future = QUERY_SCAN.scope(budget.clone(), future);
    let Some(flag) = budget.read_cancellation() else {
        return before_deadline(deadline, future).await;
    };
    tokio::select! {
        biased;
        () = wait_for_cancellation(flag) => Err(IoError::new(goose_ir::ErrorCode::Cancelled, "Storage read cancelled").into()),
        result = before_deadline(deadline, future) => result,
    }
}

pub(crate) async fn before_deadline<T>(
    deadline: goose_vector::QueryDeadline,
    future: impl Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    match deadline.remaining_ms() {
        Some(0) => exn::bail!(IoError::new(
            goose_ir::ErrorCode::Cancelled,
            "Storage deadline expired"
        )),
        Some(ms) => tokio::time::timeout(std::time::Duration::from_millis(ms), future)
            .await
            .map_err(|_| {
                IoError::new(goose_ir::ErrorCode::Cancelled, "Storage deadline expired")
            })?,
        None => future.await,
    }
}

struct AbortTaskOnDrop(Option<tokio::task::AbortHandle>);

impl Drop for AbortTaskOnDrop {
    fn drop(&mut self) {
        if let Some(abort) = self.0.take() {
            abort.abort();
        }
    }
}

/// Submits a `'static` async I/O future onto the resident `goose-io` runtime and waits
/// synchronously via an `io_oneshot` `Condvar` receiver on the calling non-reactor thread.
///
/// The future is polled exclusively on `goose-io` worker threads, eliminating same-stack
/// async-mutex re-entrancy, `tokio::task::block_in_place` thread bursts, and nested
/// thread-local parker wakeup collisions.
pub fn run_io<F>(fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    run_io_with_deadline(io_deadline(), fut)
}

pub(crate) fn run_cleanup_io<F>(fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    run_io_with_deadline(goose_vector::QueryDeadline::after_ms(Some(15_000)), fut)
}

fn run_io_with_deadline<F>(deadline: goose_vector::QueryDeadline, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // Fast path (`Handle::try_current().is_err()`) verifies pure synchronous threads (such as
    // `MorselThreadPool`) in a single TLS read; when called from `tokio::task::spawn_blocking`,
    // `Handle::try_current()` is `Ok`, so we reject `goose-io` worker threads and any future
    // running inside an async `goose-io` scope.
    assert!(
        tokio::runtime::Handle::try_current().is_err()
            || (!crate::global::is_io_runtime_thread() && !in_async_io_scope()),
        "run_io must never be called from an async goose-io runtime thread"
    );
    let (tx, rx) = crate::io_channel::io_oneshot();
    let scoped = scope_io(deadline, fut);
    let task = io_runtime().spawn(async move {
        let outcome = crate::io_channel::CatchUnwindFuture(Box::pin(scoped)).await;
        tx.send(outcome);
    });
    let mut abort_guard = AbortTaskOnDrop(Some(task.abort_handle()));
    let received = rx.recv_blocking();
    abort_guard.0 = None;
    match received {
        Some(Ok(out)) => out,
        Some(Err(payload)) => std::panic::resume_unwind(payload),
        None => panic!("Async I/O task aborted before delivering oneshot result"),
    }
}

pub use goose_parquet::ByteRange;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalesceOptions {
    /// Maximum gap between adjacent ranges to merge into a single coalesced span.
    pub max_gap_bytes: usize,
    /// Maximum total byte length of a coalesced span (single input ranges larger than
    /// this are preserved intact and then split via multi-stream striping).
    pub max_coalesced_bytes: usize,
    /// Maximum byte length per physical GET request; larger coalesced spans are striped
    /// across parallel GET futures (`0` disables striping).
    pub stripe_size_bytes: usize,
}

impl Default for CoalesceOptions {
    fn default() -> Self {
        Self {
            max_gap_bytes: 128 * 1024,            // 128 KiB
            max_coalesced_bytes: 8 * 1024 * 1024, // 8 MiB
            stripe_size_bytes: 4 * 1024 * 1024,   // 4 MiB
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreMetricsSnapshot {
    pub get_requests: u64,
    pub bytes_requested: u64,
    pub bytes_transferred: u64,
    pub too_many_requests: u64,
    pub range_reads: u64,
    pub retries_after_429: u64,
    pub service_unavailable: u64,
    pub retries_after_503: u64,
    pub hedged_reads: u64,
    pub hedge_wins: u64,
    pub sealed_segments: u64,
    pub aborted_uploads: u64,
    pub coalesced_ranges: u64,
    pub striped_subrequests: u64,
    pub cache_hits: u64,
    pub io_wait_ns: u64,
    pub inflight_current: u64,
    pub max_inflight: u64,
}

#[derive(Debug, Default)]
pub struct ObjectStoreMetrics {
    // Keep process cache totals monotonic when an individual reader resets its diagnostics.
    retired_reads: parking_lot::Mutex<(u64, u64)>,
    pub get_requests: AtomicU64,
    pub bytes_requested: AtomicU64,
    pub bytes_transferred: AtomicU64,
    pub(crate) hedge_cooldown_until_ms: AtomicU64,
    pub too_many_requests: AtomicU64,
    pub range_reads: AtomicU64,
    pub retries_after_429: AtomicU64,
    pub service_unavailable: AtomicU64,
    pub retries_after_503: AtomicU64,
    pub hedged_reads: AtomicU64,
    pub hedge_wins: AtomicU64,
    pub sealed_segments: AtomicU64,
    pub aborted_uploads: AtomicU64,
    pub coalesced_ranges: AtomicU64,
    pub striped_subrequests: AtomicU64,
    pub cache_hits: AtomicU64,
    pub io_wait_ns: AtomicU64,
    pub inflight_current: AtomicU64,
    pub max_inflight: AtomicU64,
}

impl ObjectStoreMetrics {
    pub(crate) fn record_timed_get(&self, bytes: usize, started: fastant::Instant) {
        let elapsed_ns = started.elapsed().as_nanos() as u64;
        self.get_requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_transferred
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.io_wait_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
        query_scan().observe_s3_read(bytes as u64);
    }

    /// Snapshot the physical store and optional sparse-cache layers together.
    pub fn snapshot_for(
        store: &dyn ObjectStore,
    ) -> (
        ObjectStoreMetricsSnapshot,
        Option<crate::caching::CacheStats>,
    ) {
        (
            store.metrics().map(Self::snapshot).unwrap_or_default(),
            store.cache_stats(),
        )
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> ObjectStoreMetricsSnapshot {
        ObjectStoreMetricsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            bytes_requested: self.bytes_requested.load(Ordering::Relaxed),
            bytes_transferred: self.bytes_transferred.load(Ordering::Relaxed),
            too_many_requests: self.too_many_requests.load(Ordering::Relaxed),
            range_reads: self.range_reads.load(Ordering::Relaxed),
            retries_after_429: self.retries_after_429.load(Ordering::Relaxed),
            service_unavailable: self.service_unavailable.load(Ordering::Relaxed),
            retries_after_503: self.retries_after_503.load(Ordering::Relaxed),
            hedged_reads: self.hedged_reads.load(Ordering::Relaxed),
            hedge_wins: self.hedge_wins.load(Ordering::Relaxed),
            sealed_segments: self.sealed_segments.load(Ordering::Relaxed),
            aborted_uploads: self.aborted_uploads.load(Ordering::Relaxed),
            coalesced_ranges: self.coalesced_ranges.load(Ordering::Relaxed),
            striped_subrequests: self.striped_subrequests.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            io_wait_ns: self.io_wait_ns.load(Ordering::Relaxed),
            inflight_current: self.inflight_current.load(Ordering::Relaxed),
            max_inflight: self.max_inflight.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn lifetime_reads(&self) -> (u64, u64) {
        let retired = self.retired_reads.lock();
        (
            retired.0 + self.get_requests.load(Ordering::Relaxed),
            retired.1 + self.bytes_transferred.load(Ordering::Relaxed),
        )
    }

    pub fn reset(&self) {
        {
            let mut retired = self.retired_reads.lock();
            retired.0 += self.get_requests.swap(0, Ordering::Relaxed);
            retired.1 += self.bytes_transferred.swap(0, Ordering::Relaxed);
        }
        self.bytes_requested.store(0, Ordering::Relaxed);
        self.too_many_requests.store(0, Ordering::Relaxed);
        self.range_reads.store(0, Ordering::Relaxed);
        self.retries_after_429.store(0, Ordering::Relaxed);
        self.service_unavailable.store(0, Ordering::Relaxed);
        self.retries_after_503.store(0, Ordering::Relaxed);
        self.hedged_reads.store(0, Ordering::Relaxed);
        self.hedge_wins.store(0, Ordering::Relaxed);
        self.sealed_segments.store(0, Ordering::Relaxed);
        self.aborted_uploads.store(0, Ordering::Relaxed);
        self.coalesced_ranges.store(0, Ordering::Relaxed);
        self.striped_subrequests.store(0, Ordering::Relaxed);
        self.cache_hits.store(0, Ordering::Relaxed);
        self.io_wait_ns.store(0, Ordering::Relaxed);
        // The current gauge belongs to live requests and their RAII guards.
        self.max_inflight.store(0, Ordering::Relaxed);
        self.max_inflight.fetch_max(
            self.inflight_current.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
    }

    #[inline]
    pub(crate) fn enter_inflight(&self) -> InflightGuard<&Self> {
        InflightGuard::new(self)
    }
}

pub(crate) struct InflightGuard<M: std::borrow::Borrow<ObjectStoreMetrics>> {
    metrics: M,
    _wire: Option<wire_reads::WireRead>,
}
impl<M: std::borrow::Borrow<ObjectStoreMetrics>> InflightGuard<M> {
    pub(crate) fn new(metrics: M) -> Self {
        let m = metrics.borrow();
        let current = m.inflight_current.fetch_add(1, Ordering::AcqRel) + 1;
        m.max_inflight.fetch_max(current, Ordering::AcqRel);
        Self {
            metrics,
            _wire: None,
        }
    }

    pub(crate) fn wire(metrics: M, reads: &Arc<WireReads>, bytes: Option<u64>) -> Self {
        let mut guard = Self::new(metrics);
        guard._wire = Some(reads.start(bytes));
        guard
    }
}
impl<M: std::borrow::Borrow<ObjectStoreMetrics>> Drop for InflightGuard<M> {
    fn drop(&mut self) {
        self.metrics
            .borrow()
            .inflight_current
            .fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn validate_range_len(range: ByteRange, len: usize) -> exn::Result<(), IoError> {
    if len != range.len {
        exn::bail!(IoError::transport(format!(
            "ObjectStore range at {} returned {len} bytes, expected {}",
            range.start, range.len
        )));
    }
    Ok(())
}

pub(crate) fn validate_range_batch(
    ranges: &[ByteRange],
    buffers: &[Bytes],
) -> exn::Result<(), IoError> {
    if ranges.len() != buffers.len() {
        exn::bail!(IoError::transport(format!(
            "ObjectStore returned {} buffers for {} ranges",
            buffers.len(),
            ranges.len()
        )));
    }
    for (&range, bytes) in ranges.iter().zip(buffers) {
        validate_range_len(range, bytes.len())?;
    }
    Ok(())
}

pub(crate) mod span_internal {
    /// Planned coalesced byte span mapping back to one or more original requested ranges.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct CoalescedSpan {
        pub start: u64,
        pub end: u64,
        /// `(original_index, range_start, range_end)` for every input range satisfied by this
        /// span.
        pub members: Vec<(usize, u64, u64)>,
    }
}
pub(crate) use span_internal::CoalescedSpan;

/// Plans sorted, merged byte spans from arbitrary (possibly unsorted, duplicate, or zero-length)
/// input ranges, honoring `max_gap_bytes` and `max_coalesced_bytes`.
/// Returns `(spans, total_requested_bytes, merged_range_savings)`.
pub(crate) fn plan_coalesced_spans(
    ranges: &[ByteRange],
    opts: CoalesceOptions,
) -> exn::Result<(Vec<CoalescedSpan>, u64, u64), IoError> {
    if ranges.is_empty() {
        return Ok((Vec::new(), 0, 0));
    }

    let mut non_empty: Vec<(usize, u64, u64)> = Vec::with_capacity(ranges.len());
    let mut total_requested = 0u64;
    for (idx, r) in ranges.iter().enumerate() {
        if r.len == 0 {
            continue;
        }
        let end = r.checked_end()?;
        total_requested = total_requested.saturating_add(r.len as u64);
        non_empty.push((idx, r.start, end));
    }

    if non_empty.is_empty() {
        return Ok((Vec::new(), 0, 0));
    }

    non_empty.sort_unstable_by_key(|&(idx, start, end)| (start, end, idx));

    let max_gap = opts.max_gap_bytes as u64;
    let max_coalesced = opts.max_coalesced_bytes as u64;

    let mut spans: Vec<CoalescedSpan> = Vec::with_capacity(non_empty.len());
    let (first_idx, first_start, first_end) = non_empty[0];
    let mut cur = CoalescedSpan {
        start: first_start,
        end: first_end,
        members: vec![(first_idx, first_start, first_end)],
    };

    for &(idx, start, end) in &non_empty[1..] {
        let gap = start.saturating_sub(cur.end);
        let new_end = cur.end.max(end);
        let new_len = new_end - cur.start;
        let fully_contained = end <= cur.end;
        let can_merge = if max_coalesced == 0 {
            fully_contained
        } else {
            gap <= max_gap && (new_len <= max_coalesced || fully_contained)
        };

        if can_merge {
            cur.end = new_end;
            cur.members.push((idx, start, end));
        } else {
            spans.push(cur);
            cur = CoalescedSpan {
                start,
                end,
                members: vec![(idx, start, end)],
            };
        }
    }
    spans.push(cur);

    let savings = non_empty.len().saturating_sub(spans.len()) as u64;
    Ok((spans, total_requested, savings))
}

/// Splits a coalesced span into 1 or more physical stripe sub-ranges according to
/// `stripe_size_bytes`.
pub(crate) fn split_span_stripes(
    span_start: u64,
    span_end: u64,
    stripe_size_bytes: usize,
) -> Vec<(u64, usize)> {
    let span_len = (span_end - span_start) as usize;
    if stripe_size_bytes == 0 || span_len <= stripe_size_bytes {
        return vec![(span_start, span_len)];
    }
    let stripe = stripe_size_bytes as u64;
    let count = span_len.div_ceil(stripe_size_bytes);
    let mut out = Vec::with_capacity(count);
    let mut off = span_start;
    while off < span_end {
        let len = (span_end - off).min(stripe) as usize;
        out.push((off, len));
        off += len as u64;
    }
    out
}

pub(crate) struct CoalescedPlan {
    pub(crate) spans: Vec<CoalescedSpan>,
    pub(crate) requests: Vec<(usize, usize, u64, usize)>,
}

pub(crate) fn prepare_coalesced_requests(
    ranges: &[ByteRange],
    opts: CoalesceOptions,
    metrics: Option<&ObjectStoreMetrics>,
    count_requested: bool,
) -> exn::Result<Option<CoalescedPlan>, IoError> {
    let (spans, total_requested, savings) = plan_coalesced_spans(ranges, opts)?;
    if spans.is_empty() {
        return Ok(None);
    }
    if let Some(m) = metrics {
        if count_requested {
            m.bytes_requested
                .fetch_add(total_requested, Ordering::Relaxed);
        }
        if savings > 0 {
            m.coalesced_ranges.fetch_add(savings, Ordering::Relaxed);
        }
    }
    let mut requests = Vec::new();
    let mut striped_total = 0u64;
    for (span_idx, span) in spans.iter().enumerate() {
        let stripes = split_span_stripes(span.start, span.end, opts.stripe_size_bytes);
        if stripes.len() > 1 {
            striped_total += stripes.len() as u64;
        }
        for (stripe_idx, (s_start, s_len)) in stripes.into_iter().enumerate() {
            requests.push((span_idx, stripe_idx, s_start, s_len));
        }
    }
    if let Some(m) = metrics
        && striped_total > 0
    {
        m.striped_subrequests
            .fetch_add(striped_total, Ordering::Relaxed);
    }
    Ok(Some(CoalescedPlan { spans, requests }))
}

/// Reassembles original input ranges from one span's fetched stripe buffers with zero-copy slicing
/// whenever an input range lies within a single stripe.
pub(crate) fn reassemble_span_into_outputs(
    span: &CoalescedSpan,
    stripes: &[(u64, Bytes)],
    outputs: &mut [Bytes],
) -> exn::Result<(), IoError> {
    for &(orig_idx, r_start, r_end) in &span.members {
        // Fast path: range lies entirely inside one stripe -> zero-copy Bytes::slice.
        if let Some(slice) = stripes.iter().find_map(|(s_start, s_buf)| {
            let s_end = *s_start + s_buf.len() as u64;
            (r_start >= *s_start && r_end <= s_end)
                .then(|| s_buf.slice((r_start - *s_start) as usize..(r_end - *s_start) as usize))
        }) {
            outputs[orig_idx] = slice;
            continue;
        }
        // Cross-stripe path: copy exact overlapping portions into one contiguous buffer.
        let total_len = (r_end - r_start) as usize;
        let mut merged = Vec::with_capacity(total_len);
        for (s_start, s_buf) in stripes {
            let s_end = *s_start + s_buf.len() as u64;
            let ov_start = r_start.max(*s_start);
            let ov_end = r_end.min(s_end);
            if ov_start < ov_end {
                let rel_s = (ov_start - *s_start) as usize;
                let rel_e = (ov_end - *s_start) as usize;
                merged.extend_from_slice(&s_buf[rel_s..rel_e]);
            }
        }
        if merged.len() != total_len {
            exn::bail!(IoError::transport(
                "ObjectStore stripes do not cover the requested range"
            ));
        }
        outputs[orig_idx] = Bytes::from(merged);
    }
    Ok(())
}

struct ReadyState {
    queue: VecDeque<usize>,
    queued: Vec<bool>,
    parent: Option<Waker>,
}

struct ReadyQueue {
    state: Mutex<ReadyState>,
}

struct SlotWaker {
    index: usize,
    ready: Arc<ReadyQueue>,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let parent = {
            let mut state = self.ready.state.lock();
            if !state.queued[self.index] {
                state.queued[self.index] = true;
                state.queue.push_back(self.index);
            }
            state.parent.clone()
        };
        if let Some(waker) = parent {
            waker.wake();
        }
    }
}

pub(crate) mod test_internal {
    use super::*;

    /// Zero-dependency concurrent future join combinator for borrowed futures (`Pin<Box<dyn Future
    /// + Send + '_>>`) with O(1)-per-wakeup readiness tracking.
    pub struct JoinAllResults<'a, T> {
        pub(super) futures: Vec<Option<BoxFuture<'a, exn::Result<T, IoError>>>>,
        pub(super) results: Vec<Option<T>>,
        pub(super) wakers: Vec<Waker>,
        pub(super) ready: Arc<ReadyQueue>,
        pub(super) remaining: usize,
    }
}
pub(crate) use test_internal::JoinAllResults;

impl<'a, T: Unpin> JoinAllResults<'a, T> {
    pub fn new(futures: Vec<BoxFuture<'a, exn::Result<T, IoError>>>) -> Self {
        let len = futures.len();
        let ready = Arc::new(ReadyQueue {
            state: Mutex::new(ReadyState {
                queue: (0..len).collect(),
                queued: vec![true; len],
                parent: None,
            }),
        });
        let wakers = (0..len)
            .map(|index| {
                Waker::from(Arc::new(SlotWaker {
                    index,
                    ready: Arc::clone(&ready),
                }))
            })
            .collect();
        Self {
            futures: futures.into_iter().map(Some).collect(),
            results: (0..len).map(|_| None).collect(),
            wakers,
            ready,
            remaining: len,
        }
    }
}

impl<T: Unpin> Future for JoinAllResults<'_, T> {
    type Output = exn::Result<Vec<T>, IoError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.remaining == 0 {
            let out = this
                .results
                .iter_mut()
                .map(|r| r.take().expect("missing join result"))
                .collect();
            return Poll::Ready(Ok(out));
        }

        {
            let mut state = this.ready.state.lock();
            if !state
                .parent
                .as_ref()
                .is_some_and(|w| w.will_wake(cx.waker()))
            {
                state.parent = Some(cx.waker().clone());
            }
        }

        // Bound polls per turn so self-waking futures (e.g. `yield_now`) cannot starve the runtime.
        let poll_limit = this.futures.len().max(32);
        let mut polls = 0usize;
        loop {
            if polls >= poll_limit {
                let has_more = !this.ready.state.lock().queue.is_empty();
                if has_more {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                break;
            }
            let next_idx = {
                let mut state = this.ready.state.lock();
                let idx = state.queue.pop_front();
                if let Some(i) = idx {
                    state.queued[i] = false;
                }
                idx
            };
            let Some(idx) = next_idx else {
                break;
            };
            let Some(fut) = this.futures[idx].as_mut() else {
                continue;
            };
            polls += 1;
            let mut slot_cx = Context::from_waker(&this.wakers[idx]);
            match fut.as_mut().poll(&mut slot_cx) {
                Poll::Ready(Ok(val)) => {
                    this.futures[idx] = None;
                    this.results[idx] = Some(val);
                    this.remaining -= 1;
                    if this.remaining == 0 {
                        let out = this
                            .results
                            .iter_mut()
                            .map(|r| r.take().expect("missing join result"))
                            .collect();
                        return Poll::Ready(Ok(out));
                    }
                }
                Poll::Ready(Err(err)) => {
                    // Drop remaining futures immediately to cancel in-flight work.
                    for slot in &mut this.futures {
                        *slot = None;
                    }
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => {}
            }
        }

        Poll::Pending
    }
}

/// Size and optional stable version from one metadata request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectReadMetadata {
    pub length: u64,
    pub version: Option<u64>,
}

pub(crate) fn verify_pinned_metadata(
    actual: exn::Result<ObjectReadMetadata, IoError>,
    expected: ObjectReadMetadata,
) -> exn::Result<(), IoError> {
    match actual {
        Ok(actual) if actual == expected => Ok(()),
        Err(error) if error.code != ErrorCode::TableNotFound => Err(error),
        _ => exn::bail!(IoError::cas_conflict("Object changed during a pinned read")),
    }
}

pub(crate) fn verify_pinned_ranges(
    ranges: &[ByteRange],
    expected: ObjectReadMetadata,
) -> exn::Result<(), IoError> {
    if ranges
        .iter()
        .any(|range| range.end().is_none_or(|end| end > expected.length))
    {
        exn::bail!(IoError::cas_conflict(
            "Read range exceeds the pinned object length"
        ));
    }
    Ok(())
}

/// Object-safe async object-storage interface supporting single range GETs and
/// coalesced + multi-stream striped multi-range GETs over forward-slash object keys or URIs.
pub trait ObjectStore: Send + Sync {
    /// True when the store performs admission at the backend or local device.
    fn schedules_reads(&self) -> bool {
        false
    }

    /// Whether a local Parquet scan can reread this store's same file ranges after
    /// releasing prefetch tickets. A cache wrapper must preserve its origin's answer.
    fn supports_local_replay(&self) -> bool {
        false
    }

    /// Checks access before a cache may satisfy a read without contacting the origin.
    /// Implementations must not make remote I/O requests.
    fn authorize_read(&self, _key: &str) -> exn::Result<(), IoError> {
        Ok(())
    }

    /// Async counterpart to [`ObjectStore::authorize_read`] for callers already running on
    /// an async runtime so workload credential refreshes never invoke blocking runtime bridges.
    fn authorize_read_async<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<(), IoError>> {
        Box::pin(async move { self.authorize_read(key) })
    }

    /// Authorizes a cached read and returns the namespace associated with that decision.
    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.authorize_read(key)?;
        Ok(self.cache_namespace(key))
    }

    /// Async counterpart to [`ObjectStore::authorized_cache_namespace`] for async store paths.
    fn authorized_cache_namespace_async<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<String>, IoError>> {
        Box::pin(async move { self.authorized_cache_namespace(key) })
    }

    /// Maximum age of a successful version probe that can be reused by a cache.
    /// Stores requiring freshness on each request should keep the default.
    fn version_lease_ttl(&self, _key: &str) -> Option<std::time::Duration> {
        None
    }

    /// A stable version of the bytes returned by this store. Unversioned stores bypass persistent
    /// caching.
    fn version<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async { Ok(None) })
    }

    fn get_with_hint<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
        _hint: crate::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.get_range(key, start, len)
    }

    fn read_all_with_hint<'a>(
        &'a self,
        key: &'a str,
        hint: crate::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let len = self.file_len(key).await?;
            if len == 0 {
                return Ok(Bytes::new());
            }
            let len_usize = usize::try_from(len).map_err(|_| {
                IoError::data_corruption(format!("Object '{key}' exceeds addressable size ({len})"))
            })?;
            self.get_with_hint(key, 0, len_usize, hint).await
        })
    }

    /// Optional cache namespace (such as a custom S3/GCS/Azure endpoint authority) mixed into
    /// persistent cache keys so distinct storage endpoints sharing identical bucket/key URIs never
    /// collide inside a process-wide cache.
    fn cache_namespace(&self, _key: &str) -> Option<String> {
        None
    }

    fn cache_stats(&self) -> Option<crate::CacheStats> {
        None
    }

    /// Optionally fetch the last min(length, max_bytes) bytes and the total length
    /// from one response. Returning None selects the ordinary metadata and range path.
    fn try_read_suffix<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        Box::pin(async move {
            Ok(self
                .try_read_suffix_with_metadata(key, max_bytes)
                .await?
                .map(|(meta, bytes)| (meta.length, bytes)))
        })
    }

    /// As above, with the stable version from the same response when supplied by the store.
    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        _key: &'a str,
        _max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        Box::pin(async { Ok(None) })
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>>;

    /// Fetches length and the stable version when available.
    /// Stores that obtain both in one operation should override this method.
    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            if self.version_lease_ttl(key).is_some() {
                match self.version(key).await {
                    Ok(Some((length, version))) => {
                        return Ok(ObjectReadMetadata {
                            length,
                            version: Some(version),
                        });
                    }
                    Ok(None) => {}
                    Err(error) if error.code == ErrorCode::Transport => {}
                    Err(error) => return Err(error),
                }
            }
            self.file_len(key).await.map(|length| ObjectReadMetadata {
                length,
                version: None,
            })
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>>;

    /// Reads a prefetch window or deferred scan ranges under the same cache policy.
    /// The total is the compressed bytes scheduled for prefetch across the scan.
    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        _planned_bytes: u64,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.get_ranges_coalesced(key, ranges, opts)
    }

    fn get_ranges_coalesced<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(async move {
            if ranges.is_empty() {
                return Ok(Vec::new());
            }
            let mut outputs = vec![Bytes::new(); ranges.len()];
            let Some(plan) = prepare_coalesced_requests(ranges, opts, self.metrics(), false)?
            else {
                return Ok(outputs);
            };

            let mut stripe_meta: Vec<(usize, ByteRange)> = Vec::with_capacity(plan.requests.len());
            let mut futs: Vec<BoxFuture<'_, exn::Result<Bytes, IoError>>> =
                Vec::with_capacity(plan.requests.len());
            for (span_idx, _stripe_idx, s_start, s_len) in plan.requests {
                stripe_meta.push((span_idx, ByteRange::new(s_start, s_len)));
                futs.push(self.get_range(key, s_start, s_len));
            }

            let buffers = JoinAllResults::new(futs).await?;
            let mut per_span: Vec<Vec<(u64, Bytes)>> = vec![Vec::new(); plan.spans.len()];
            for ((span_idx, range), buf) in stripe_meta.into_iter().zip(buffers) {
                validate_range_len(range, buf.len())?;
                per_span[span_idx].push((range.start, buf));
            }
            for (span, stripes) in plan.spans.iter().zip(per_span.iter()) {
                reassemble_span_into_outputs(span, stripes, &mut outputs)?;
            }
            Ok(outputs)
        })
    }

    /// Retrieves ranges using the requested cache tier when the store supports caching.
    fn get_ranges_coalesced_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        _hint: crate::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.get_ranges_coalesced(key, ranges, opts)
    }

    /// Retrieves ranges only if the object's metadata still matches the expected snapshot.
    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: crate::CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(async move {
            self.authorize_read_async(key).await?;
            verify_pinned_ranges(ranges, expected)?;
            verify_pinned_metadata(self.file_metadata(key).await, expected)?;
            let result = self
                .get_ranges_coalesced_with_hint(key, ranges, opts, hint)
                .await;
            verify_pinned_metadata(self.file_metadata(key).await, expected)?;
            result
        })
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        None
    }
}

/// Loads Parquet file metadata via tail-read GET(s) through `ObjectStore` without
/// touching local filesystem handles directly.
pub fn load_parquet_metadata_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
    load_parquet_metadata_from_store_with_len(store, key, None)
}

/// Loads Parquet metadata for an object whose length the caller already knows, so reading it
/// needs no size probe (`HEAD`) before the footer range read.
pub fn load_parquet_metadata_from_store_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    known_len: Option<u64>,
) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
    let (file_len, meta, _, _) =
        load_parquet_metadata_and_tail_with_len(store, key, false, known_len)?;
    Ok((file_len, meta))
}

/// Loads Parquet metadata from `store` and also returns the raw Parquet footer bytes
/// (`footer_len + 8` bytes ending in `PAR1`) so self-contained stage scans can ship already-loaded
/// footers directly to workers without re-reading them.
pub fn load_parquet_metadata_with_footer_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes), IoError> {
    let (len, metadata, footer, _) = load_parquet_metadata_and_tail_from_store(store, key, false)?;
    Ok((len, metadata, footer))
}

pub(crate) use goose_parquet::metadata::PARQUET_FOOTER_PREFETCH_BYTES;
pub(crate) use goose_parquet::metadata::PARQUET_MIN_FILE_BYTES;
pub(crate) use goose_parquet::metadata::PARQUET_TRAILER_BYTES;

pub(crate) fn load_parquet_metadata_and_tail_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    load_parquet_metadata_and_tail_with_len(store, key, footer_only, None)
}

/// Same as [`load_parquet_metadata_and_tail_from_store`], but the caller already knows the
/// object length (from an Iceberg manifest or a listing), so no size probe is needed.
pub(crate) fn load_parquet_metadata_and_tail_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = io_deadline();
    let budget = goose_vector::ScanByteBudget::current();
    run_io(async move {
        query_read(&budget, deadline, async move {
            let io = crate::IoGlobalContext::current();
            io.read(
                store.as_ref(),
                PARQUET_FOOTER_PREFETCH_BYTES,
                read_parquet_footer(&store, &key, footer_only, listed_len, None),
            )
            .await
        })
        .await
    })
}

pub(crate) struct RawParquetFooter {
    pub(crate) file_len: u64,
    pub(crate) footer_start: u64,
    pub(crate) raw_footer: Bytes,
    pub(crate) tail: Bytes,
}

fn wrap_listed_len_footer_error(
    key: &str,
    listed_len: Option<u64>,
    error: exn::Exn<IoError>,
) -> exn::Exn<IoError> {
    // A length taken from a manifest or a listing is another system's hint.
    // When the object does not match it, point at the hint instead of at the
    // file, but only for outcomes that are about the bytes: a corrupted
    // footer is re-framed, a short or out-of-bounds read stays `Transport`
    // so callers keep retrying with the recorded length named, and anything
    // else (cancelled, expired) is passed through so it is not misreported.
    match (listed_len, error.code) {
        (Some(len), goose_ir::ErrorCode::DataCorruption) => {
            error.raise(IoError::data_corruption(format!(
                "Parquet footer of {} does not match the recorded length {len} bytes (from the \
                 Iceberg manifest or listing)",
                crate::redact_uri(key)
            )))
        }
        (Some(len), goose_ir::ErrorCode::Transport) => error.raise(IoError::transport(format!(
            "reading {} with the recorded length {len} bytes (from the Iceberg manifest \
                 or listing) failed",
            crate::redact_uri(key)
        ))),
        _ => error,
    }
}

pub(crate) async fn read_parquet_footer(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let raw = fetch_parquet_footer_bytes(store, key, footer_only, listed_len, budget).await?;
    decode_parquet_footer_metadata(key, listed_len, raw)
}

/// Fetches raw Parquet footer + tail bytes asynchronously without performing CPU Thrift parsing.
pub(crate) async fn fetch_parquet_footer_bytes(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<RawParquetFooter, IoError> {
    fetch_parquet_footer_bytes_inner(store, key, footer_only, listed_len, budget)
        .await
        .map_err(|error| wrap_listed_len_footer_error(key, listed_len, error))
}

/// Parses previously fetched Parquet footer bytes on a CPU worker thread.
pub(crate) fn decode_parquet_footer_metadata(
    key: &str,
    listed_len: Option<u64>,
    raw: RawParquetFooter,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let RawParquetFooter {
        file_len,
        footer_start,
        raw_footer,
        tail,
    } = raw;
    use crate::decoded_cache::Cache;
    use crate::decoded_cache::Key;
    let cache = Cache::<Arc<ParquetMetaData>>::current();
    let version = Key::new(key, file_len, &raw_footer, ("remote", footer_start));
    if let Some(metadata) = cache.get(version) {
        return Ok((file_len, metadata, raw_footer, tail));
    }
    let meta = goose_parquet::metadata::decode_parquet_footer_metadata(
        raw_footer.clone(),
        footer_start,
        file_len,
    )
    .map_err(|e| {
        wrap_listed_len_footer_error(
            key,
            listed_len,
            exn::Exn::new(IoError::data_corruption(format!(
                "Failed to parse Parquet metadata {}: {e}",
                crate::redact_uri(key)
            ))),
        )
    })?;
    let meta = Arc::new(meta);
    cache.insert(version, meta.clone(), meta.memory_size());
    Ok((file_len, meta, raw_footer, tail))
}

async fn fetch_parquet_footer_bytes_inner(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<RawParquetFooter, IoError> {
    let limit = if footer_only {
        PARQUET_TRAILER_BYTES
    } else {
        PARQUET_FOOTER_PREFETCH_BYTES
    };
    let too_small = |len: u64| {
        IoError::data_corruption(format!(
            "Parquet file {} too small ({len} bytes)",
            crate::redact_uri(key)
        ))
    };
    // A recorded length addresses the tail directly. Otherwise a suffix read returns the
    // length and the tail in one request, and stores without one take a size probe first.
    let suffix = if listed_len.is_none() {
        store.try_read_suffix(key, limit as usize).await?
    } else {
        None
    };
    let (file_len, tail) = match suffix {
        Some(suffix) => suffix,
        None => {
            let len = match listed_len {
                Some(len) => len,
                None => store.file_len(key).await?,
            };
            if len < PARQUET_MIN_FILE_BYTES {
                exn::bail!(too_small(len));
            }
            let n = len.min(limit);
            let bytes = store
                .get_with_hint(key, len - n, n as usize, crate::CacheHint::HotMetadata)
                .await?;
            (len, bytes)
        }
    };
    if file_len < PARQUET_MIN_FILE_BYTES {
        exn::bail!(too_small(file_len));
    }
    let tail_len = file_len.min(limit) as usize;
    let tail_start = file_len - tail_len as u64;
    validate_range_len(ByteRange::new(tail_start, tail_len), tail.len())?;
    let total_footer_bytes =
        goose_parquet::metadata::footer_length(&tail, file_len, || crate::redact_uri(key))?;

    let footer_start = file_len - total_footer_bytes;
    // Concurrent discovery shares one byte window. A single oversized footer
    // takes the whole window and can still be opened just as in serial mode.
    let _permit = if let Some((semaphore, capacity)) = budget {
        Some(
            semaphore
                .acquire(
                    usize::try_from(total_footer_bytes)
                        .unwrap_or(usize::MAX)
                        .saturating_mul(2)
                        .clamp(1, capacity),
                )
                .await,
        )
    } else {
        None
    };
    let raw_footer: Bytes = if footer_start >= tail_start {
        let offset = (footer_start - tail_start) as usize;
        tail.slice(offset..)
    } else {
        let missing_len = usize::try_from(tail_start - footer_start).map_err(|_| {
            IoError::data_corruption("Parquet footer prefix exceeds addressable size")
        })?;
        let combined_len = missing_len
            .checked_add(tail.len())
            .ok_or_else(|| IoError::overflow("Parquet footer size overflow"))?;
        let prefix = store
            .get_with_hint(
                key,
                footer_start,
                missing_len,
                crate::CacheHint::HotMetadata,
            )
            .await?;
        validate_range_len(ByteRange::new(footer_start, missing_len), prefix.len())?;
        let mut combined = Vec::with_capacity(combined_len);
        combined.extend_from_slice(&prefix);
        combined.extend_from_slice(&tail);
        Bytes::from(combined)
    };

    Ok(RawParquetFooter {
        file_len,
        footer_start,
        raw_footer,
        tail,
    })
}

pub(crate) async fn admitted_range_async(
    store: &dyn ObjectStore,
    key: &str,
    start: u64,
    length: usize,
) -> exn::Result<Bytes, IoError> {
    crate::IoGlobalContext::current()
        .read_transferred(
            store,
            length as u64,
            store.get_range(key, start, length),
            |bytes| bytes.len() as u64,
        )
        .await
}

pub(crate) async fn admitted_hot_bytes_async(
    store: &dyn ObjectStore,
    key: &str,
) -> exn::Result<Bytes, IoError> {
    crate::IoGlobalContext::current()
        .read_transferred(
            store,
            0,
            store.read_all_with_hint(key, crate::CacheHint::HotMetadata),
            |bytes| bytes.len() as u64,
        )
        .await
}

pub(crate) fn admitted_range(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    start: u64,
    length: usize,
) -> exn::Result<Bytes, IoError> {
    let key = key.to_owned();
    admitted_transfer(
        store,
        length as u64,
        move |st| async move { st.get_range(&key, start, length).await },
        |bytes| bytes.len() as u64,
    )
}

/// Reads a metadata range under host admission and keeps the hot-metadata cache hint.
pub(crate) fn admitted_metadata_range(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    start: u64,
    length: usize,
) -> exn::Result<Bytes, IoError> {
    let key = key.to_owned();
    admitted_transfer(
        store,
        length as u64,
        move |st| async move {
            st.get_with_hint(&key, start, length, crate::CacheHint::HotMetadata)
                .await
        },
        |bytes| bytes.len() as u64,
    )
}

/// Reads the object length and up to `max_bytes` of its tail in one admitted request.
/// `None` means the store has no suffix read; the caller then reads the length and a range.
pub(crate) fn admitted_try_read_suffix(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    max_bytes: usize,
) -> exn::Result<Option<(u64, Bytes)>, IoError> {
    let key = key.to_owned();
    admitted_transfer(
        store,
        max_bytes as u64,
        move |st| async move { st.try_read_suffix(&key, max_bytes).await },
        |suffix| suffix.as_ref().map_or(0, |(_, bytes)| bytes.len() as u64),
    )
}

fn admitted_transfer<T, F, Fut>(
    store: &Arc<dyn ObjectStore>,
    bytes: u64,
    read: F,
    transferred: impl FnOnce(&T) -> u64 + Send + 'static,
) -> exn::Result<T, IoError>
where
    T: Send + 'static,
    F: FnOnce(Arc<dyn ObjectStore>) -> Fut + Send + 'static,
    Fut: Future<Output = exn::Result<T, IoError>> + Send + 'static,
{
    let store = Arc::clone(store);
    let deadline = io_deadline();
    run_io(before_deadline(deadline, async move {
        let io = crate::IoGlobalContext::current();
        io.read_transferred(store.as_ref(), bytes, read(Arc::clone(&store)), transferred)
            .await
    }))
}

pub(crate) fn admitted_file_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<u64, IoError> {
    let key = key.to_owned();
    admitted_transfer(
        store,
        0,
        move |st| async move { st.file_len(&key).await },
        |_| 0,
    )
}

pub(crate) use goose_parquet::parquet_error_to_io;
