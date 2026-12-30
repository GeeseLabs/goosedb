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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::RawWaker;
use std::task::RawWakerVTable;
use std::task::Wake;
use std::task::Waker;

pub use bytes::Bytes;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;
use goose_vector::source::ShuffleRequestObserver;
use parking_lot::Mutex;

use crate::IoError;

pub(crate) mod local;
pub(crate) mod memory;
pub(crate) mod meta_pipeline;
#[cfg(feature = "test-utils")]
pub(crate) mod sim;
pub(crate) mod wire_reads;
pub use local::LocalFileStore;
pub use local::file_version;
#[cfg(feature = "test-utils")]
pub use sim::SimulatedObjectStore;
#[cfg(feature = "test-utils")]
pub use sim::SimulatedObjectStoreConfig;
pub use wire_reads::WireReadSnapshot;
pub use wire_reads::WireReads;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) fn ambient_host() -> Arc<GlobalContext> {
    GlobalContext::current()
}

pub(crate) fn ambient_io() -> Arc<crate::IoGlobalContext> {
    crate::IoGlobalContext::of(&ambient_host())
}

pub(crate) fn ambient_host_and_io() -> (Arc<GlobalContext>, Arc<crate::IoGlobalContext>) {
    let host = ambient_host();
    let io = crate::IoGlobalContext::of(&host);
    (host, io)
}

/// Global lazily-initialized multi-threaded `tokio` runtime dedicated solely to async I/O.
/// Compute threads on `MorselThreadPool` remain 100% synchronous and never embed `.await`
/// inside vectorized decode/filter/join/aggregate loops.
pub fn io_runtime() -> Arc<crate::IoRuntime> {
    let (_, io) = ambient_host_and_io();
    io_runtime_for(&io)
}

/// Returns the async I/O runtime owned by `io`.
pub fn io_runtime_for(io: &crate::IoGlobalContext) -> Arc<crate::IoRuntime> {
    io.runtime()
}

pub(crate) fn spawn_blocking_io<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let (host, io) = ambient_host_and_io();
    spawn_blocking_io_for_host(&io, host, io_deadline(), work)
}

pub(crate) fn spawn_blocking_io_for_host<T: Send + 'static>(
    io: &crate::IoGlobalContext,
    host: Arc<GlobalContext>,
    deadline: QueryDeadline,
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    io.runtime().spawn_blocking(move || {
        let _host = host.enter();
        let _deadline = deadline.replace();
        work()
    })
}

pub(crate) fn spawn_io<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    Arc::new(IoRequestContext::capture()).spawn_io(future)
}

/// Owned by the operation. Sibling futures can use distinct requests on one executor task.
#[derive(Clone, Default)]
pub struct IoRequestContext {
    pub(crate) host: Option<Arc<GlobalContext>>,
    pub(crate) io: Option<Arc<crate::IoGlobalContext>>,
    pub(crate) tenant: TenantTag,
    pub(crate) budget: ScanByteBudget,
    pub(crate) deadline: QueryDeadline,
    pub(crate) read: Option<Arc<crate::io_scheduler::AdmittedRead>>,
    pub(crate) observer: Option<ShuffleRequestObserver>,
    pub(crate) upload: Option<Upload>,
    pub(crate) abort: bool,
}

#[derive(Clone)]
pub(crate) enum Upload {
    Staged(Option<Arc<AtomicBool>>),
    Shuffle(Arc<AtomicBool>),
}

// ObjectStore decorators accept opaque futures. Pass the request through poll's Context
// without changing their public signatures. Each binding owns a unique forwarding waker.
// Only weak references live in the instance, never on the polling thread or Tokio task.
pub(crate) type RequestBindings =
    Mutex<HashMap<usize, (Option<tokio::task::Id>, Weak<IoRequestContext>)>>;

struct Forward {
    parent: Waker,
    request: Weak<IoRequestContext>,
}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<Forward>;
};

const FORWARD_VTABLE: RawWakerVTable = RawWakerVTable::new(
    forward_clone,
    forward_wake,
    forward_wake_by_ref,
    forward_drop,
);

unsafe fn forward_clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` was produced by `Arc::into_raw` of a live `Forward`.
    unsafe { Arc::increment_strong_count(data.cast::<Forward>()) };
    RawWaker::new(data, &FORWARD_VTABLE)
}

unsafe fn forward_wake(data: *const ()) {
    // SAFETY: `wake` consumes one owned strong reference created by `into_raw` or `clone`.
    let forward = unsafe { Arc::from_raw(data.cast::<Forward>()) };
    forward.parent.wake_by_ref();
}

unsafe fn forward_wake_by_ref(data: *const ()) {
    // SAFETY: `data` borrows a live `Arc<Forward>` owned by the calling `Waker`.
    let forward = unsafe { &*data.cast::<Forward>() };
    forward.parent.wake_by_ref();
}

unsafe fn forward_drop(data: *const ()) {
    // SAFETY: `drop` consumes one owned strong reference created by `into_raw` or `clone`.
    unsafe { drop(Arc::from_raw(data.cast::<Forward>())) };
}

fn forward_waker(parent: Waker, request: Weak<IoRequestContext>) -> Waker {
    let raw = RawWaker::new(
        Arc::into_raw(Arc::new(Forward { parent, request })).cast(),
        &FORWARD_VTABLE,
    );
    // SAFETY: `FORWARD_VTABLE` upholds the `RawWaker` contract over `Arc<Forward>`.
    unsafe { Waker::from_raw(raw) }
}

struct RequestBinding {
    io: Arc<crate::IoGlobalContext>,
    parent: Waker,
    waker: Waker,
}

impl Drop for RequestBinding {
    fn drop(&mut self) {
        self.io
            .requests
            .lock()
            .remove(&(self.waker.data() as usize));
    }
}

impl IoRequestContext {
    /// Captures the caller's scan budget and deadline bound explicitly to `host` and `io`.
    pub fn for_host(host: Arc<GlobalContext>, io: Arc<crate::IoGlobalContext>) -> Self {
        Self {
            host: Some(host),
            io: Some(io),
            budget: query_scan(),
            deadline: io_deadline(),
            ..Self::default()
        }
    }

    pub(crate) fn resolved_host_and_io(&self) -> (Arc<GlobalContext>, Arc<crate::IoGlobalContext>) {
        match (&self.host, &self.io) {
            (Some(host), Some(io)) => (Arc::clone(host), Arc::clone(io)),
            (Some(host), None) => (Arc::clone(host), crate::IoGlobalContext::of(host)),
            (None, Some(io)) => (ambient_host_and_io().0, Arc::clone(io)),
            (None, None) => ambient_host_and_io(),
        }
    }

    /// Set the scheduling identity for this operation and its child requests.
    pub fn with_tenant(mut self, tenant: TenantTag) -> Self {
        if self.tenant != tenant {
            self.read = None;
            self.tenant = tenant;
        }
        self
    }

    pub fn tenant(&self) -> &TenantTag {
        &self.tenant
    }

    /// Capture the caller's scan budget and deadline with the default tenant.
    pub fn capture() -> Self {
        let (host, io) = ambient_host_and_io();
        Self::for_host(host, io)
    }

    fn from_poll(cx: &Context<'_>) -> Option<Arc<Self>> {
        if std::ptr::eq(cx.waker().vtable(), &FORWARD_VTABLE) {
            // SAFETY: Every waker carrying `&FORWARD_VTABLE` was created by `forward_waker`
            // from `Arc::into_raw` of a live `Forward`.
            let forward = unsafe { &*cx.waker().data().cast::<Forward>() };
            forward.request.upgrade()
        } else {
            None
        }
    }

    pub async fn for_poll() -> Arc<Self> {
        std::future::poll_fn(|cx| Poll::Ready(Self::from_poll(cx)))
            .await
            .unwrap_or_else(|| Arc::new(Self::capture()))
    }

    /// Preserve the enclosing deadline and budget when changing scheduling identity.
    pub(crate) async fn run_for_tenant<F: Future>(tenant: &TenantTag, future: F) -> F::Output {
        let request = Self::for_poll().await;
        if request.tenant == *tenant {
            future.await
        } else {
            Arc::unwrap_or_clone(request)
                .with_tenant(tenant.clone())
                .run(future)
                .await
        }
    }

    pub fn spawn_io<F>(mut self: Arc<Self>, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (host, io) = self.resolved_host_and_io();
        if self.host.is_none() || self.io.is_none() {
            let slot = Arc::make_mut(&mut self);
            slot.host = Some(Arc::clone(&host));
            slot.io = Some(Arc::clone(&io));
        }
        io.runtime().spawn(host.scope(self.bind(future)))
    }

    pub fn run<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        Arc::new(self).bind(future)
    }

    pub async fn bind<F: Future>(mut self: Arc<Self>, future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut binding: Option<RequestBinding> = None;
        std::future::poll_fn(move |cx| {
            if binding
                .as_ref()
                .is_none_or(|b| !b.parent.will_wake(cx.waker()))
            {
                if self.host.is_none() || self.io.is_none() {
                    let (host, io) = Self::from_poll(cx)
                        .map(|parent| parent.resolved_host_and_io())
                        .unwrap_or_else(ambient_host_and_io);
                    let slot = Arc::make_mut(&mut self);
                    if slot.host.is_none() {
                        slot.host = Some(host);
                    }
                    if slot.io.is_none() {
                        slot.io = Some(io);
                    }
                }
                let (_, io) = self.resolved_host_and_io();
                let weak = Arc::downgrade(&self);
                let waker = forward_waker(cx.waker().clone(), Weak::clone(&weak));
                io.requests
                    .lock()
                    .insert(waker.data() as usize, (tokio::task::try_id(), weak));
                binding = Some(RequestBinding {
                    io,
                    parent: cx.waker().clone(),
                    waker,
                });
            }
            let waker = &binding.as_ref().expect("bound request").waker;
            future.as_mut().poll(&mut Context::from_waker(waker))
        })
        .await
    }
}

pub(crate) fn query_scan() -> ScanByteBudget {
    ScanByteBudget::current()
}

pub(crate) fn io_deadline() -> QueryDeadline {
    QueryDeadline::current()
}

pub(crate) fn scope_io<F: Future>(
    deadline: QueryDeadline,
    future: F,
) -> impl Future<Output = F::Output> {
    let captured = IoRequestContext {
        deadline,
        ..IoRequestContext::capture()
    };
    scope_io_with_captured(captured, deadline, future)
}

pub(crate) fn scope_io_for_host<F: Future>(
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    deadline: QueryDeadline,
    future: F,
) -> impl Future<Output = F::Output> {
    let captured = IoRequestContext {
        deadline,
        ..IoRequestContext::for_host(host, io)
    };
    scope_io_with_captured(captured, deadline, future)
}

fn scope_io_with_captured<F: Future>(
    captured: IoRequestContext,
    deadline: QueryDeadline,
    future: F,
) -> impl Future<Output = F::Output> {
    let (host, _) = captured.resolved_host_and_io();
    // A reader built inside run_io inherits its caller's admission and deadline.
    // A deferred reader constructed on a compute thread owns the captured snapshot.
    host.scope(async move {
        let mut request = std::future::poll_fn(|cx| Poll::Ready(IoRequestContext::from_poll(cx)))
            .await
            .unwrap_or_else(|| Arc::new(captured));
        if deadline != QueryDeadline::default() && deadline != request.deadline {
            Arc::make_mut(&mut request).deadline = deadline;
        }
        request.bind(future).await
    })
}

pub(crate) async fn scope_request<F: Future>(
    budget: ScanByteBudget,
    deadline: QueryDeadline,
    future: F,
) -> F::Output {
    let mut request = IoRequestContext::for_poll().await;
    let ctx = Arc::make_mut(&mut request);
    ctx.budget = budget;
    ctx.deadline = deadline;
    request.bind(future).await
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
    let future = scope_request(budget.clone(), deadline, future);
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
    let deadline = deadline.earliest(IoRequestContext::for_poll().await.deadline);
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
    run_io_with_request(IoRequestContext::capture(), fut)
}

/// Submits a `'static` async I/O future onto `io`'s runtime under `host`.
pub fn run_io_for_host<F>(
    host: &Arc<GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    fut: F,
) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    run_io_with_request(
        IoRequestContext::for_host(Arc::clone(host), Arc::clone(io)),
        fut,
    )
}

pub(crate) fn run_cleanup_io<F>(fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    run_cleanup_io_for_tenant(TenantTag::default(), fut)
}

pub(crate) fn run_cleanup_io_for_tenant<F>(tenant: TenantTag, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let request = IoRequestContext {
        deadline: QueryDeadline::after_ms(Some(15_000)),
        ..IoRequestContext::capture().with_tenant(tenant)
    };
    run_io_with_request(request, fut)
}

pub(crate) fn run_cleanup_io_for_host<F>(
    host: &Arc<GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    tenant: TenantTag,
    fut: F,
) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let deadline = {
        let _entered = host.enter();
        QueryDeadline::after_ms(Some(15_000))
    };
    let request = IoRequestContext {
        deadline,
        ..IoRequestContext::for_host(Arc::clone(host), Arc::clone(io)).with_tenant(tenant)
    };
    run_io_with_request(request, fut)
}

/// Run one operation on the I/O runtime with explicit scheduling and scan state.
pub fn run_io_with_request<F>(mut request: IoRequestContext, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    assert!(
        !crate::global::is_io_runtime_thread(),
        "run_io must never be called from an async goose-io runtime thread"
    );
    let (host, io) = request.resolved_host_and_io();
    request.host = Some(Arc::clone(&host));
    request.io = Some(Arc::clone(&io));
    let (tx, rx) = crate::io_channel::io_oneshot();
    let scoped = host.scope(request.run(fut));
    let task = io.runtime().spawn(async move {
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
    }

    pub(crate) async fn record_read(&self, bytes: usize, started: fastant::Instant) {
        self.record_timed_get(bytes, started);
        IoRequestContext::for_poll()
            .await
            .budget
            .observe_s3_read(bytes as u64);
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

pub(crate) struct ReadyQueue {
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
    /// Zero-dependency concurrent future join combinator for borrowed futures (`Pin<Box<dyn Future
    /// + Send + '_>>`) with O(1)-per-wakeup readiness tracking.
    pub struct JoinAllResults<'a, T> {
        pub(crate) futures:
            Vec<Option<crate::object_store::BoxFuture<'a, exn::Result<T, crate::IoError>>>>,
        pub(crate) results: Vec<Option<T>>,
        pub(crate) wakers: Vec<std::task::Waker>,
        pub(crate) ready: std::sync::Arc<crate::object_store::ReadyQueue>,
        pub(crate) remaining: usize,
        pub(crate) started: bool,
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
            started: false,
        }
    }
}

impl<'a, T: Unpin + 'a> Future for JoinAllResults<'a, T> {
    type Output = exn::Result<Vec<T>, IoError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if !this.started {
            this.started = true;
            // The join replaces the parent waker with independent slot wakers.
            if let Some(request) = IoRequestContext::from_poll(cx) {
                for slot in &mut this.futures {
                    *slot = slot
                        .take()
                        .map(|f| Box::pin(request.clone().bind(f)) as BoxFuture<'_, _>);
                }
            }
        }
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
pub(crate) async fn admitted_range_async(
    store: &dyn ObjectStore,
    key: &str,
    start: u64,
    length: usize,
) -> exn::Result<Bytes, IoError> {
    let request = IoRequestContext::for_poll().await;
    let (_, io) = request.resolved_host_and_io();
    io.read_transferred(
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
    let request = IoRequestContext::for_poll().await;
    let (_, io) = request.resolved_host_and_io();
    io.read_transferred(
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
    admitted_transfer_with_request(IoRequestContext::capture(), store, bytes, read, transferred)
}

fn admitted_transfer_with_request<T, F, Fut>(
    request: IoRequestContext,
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
    let deadline = request.deadline;
    let (_, io) = request.resolved_host_and_io();
    run_io_with_request(
        request,
        before_deadline(deadline, async move {
            io.read_transferred(store.as_ref(), bytes, read(Arc::clone(&store)), transferred)
                .await
        }),
    )
}

pub(crate) type FileStamps = Arc<[(String, u64, u64)]>;

/// Preserve listing order so each version belongs to the same reader slot.
pub(crate) fn file_stamps(
    keys: &[String],
    store: Option<&Arc<dyn ObjectStore>>,
) -> exn::Result<Option<FileStamps>, IoError> {
    let mut stamps = Vec::with_capacity(keys.len());
    for key in keys {
        let (len, version) = if crate::is_remote_uri(key) {
            let Some(store) = store else { return Ok(None) };
            let uri = key.clone();
            let Some(stamp) = admitted_transfer(
                store,
                0,
                move |st| async move { st.version(&uri).await },
                |_| 0,
            )?
            else {
                return Ok(None);
            };
            stamp
        } else {
            file_version(&crate::local_path_from_location(key)?)?
        };
        stamps.push((key.clone(), len, version));
    }
    Ok(Some(stamps.into()))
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
