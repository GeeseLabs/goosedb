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
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::RawWaker;
use std::task::RawWakerVTable;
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

pub(crate) mod coalesce;
pub mod local;
pub mod memory;
pub mod meta_pipeline;
pub(crate) mod metrics;
#[cfg(feature = "test-utils")]
pub(crate) mod sim;
pub(crate) mod wire_reads;
pub use coalesce::CoalesceOptions;
pub use coalesce::JoinAllResults;
pub(crate) use coalesce::plan_coalesced_spans;
pub(crate) use coalesce::prepare_coalesced_requests;
pub(crate) use coalesce::reassemble_span_into_outputs;
#[cfg(feature = "test-utils")]
pub(crate) use coalesce::span_internal;
#[cfg(feature = "test-utils")]
pub(crate) use coalesce::split_span_stripes;
#[cfg(feature = "test-utils")]
pub(crate) use coalesce::test_internal;
pub(crate) use coalesce::validate_range_batch;
pub(crate) use coalesce::validate_range_len;
pub use local::LocalFileStore;
pub use local::file_version;
pub(crate) use metrics::InflightGuard;
pub use metrics::ObjectStoreMetrics;
pub use metrics::ObjectStoreMetricsSnapshot;
#[cfg(feature = "test-utils")]
pub use sim::SimulatedObjectStore;
#[cfg(feature = "test-utils")]
pub use sim::SimulatedObjectStoreConfig;
pub use wire_reads::WireReadSnapshot;
pub use wire_reads::WireReads;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Resolves the lexically entered [`GlobalContext`] on this thread, or probes host
/// capabilities via [`GlobalContext::builder_from_host`] when no scope is active.
///
/// Never consults a process-wide ambient singleton (`GlobalContext::current`).
pub fn default_host() -> Arc<GlobalContext> {
    GlobalContext::entered().unwrap_or_else(|| GlobalContext::builder_from_host().build())
}

pub fn default_io() -> Arc<crate::IoGlobalContext> {
    crate::IoGlobalContext::of(&default_host())
}

pub fn default_host_and_io() -> (Arc<GlobalContext>, Arc<crate::IoGlobalContext>) {
    let host = default_host();
    let io = crate::IoGlobalContext::of(&host);
    (host, io)
}

/// Global lazily-initialized multi-threaded `tokio` runtime dedicated solely to async I/O.
/// Compute threads on `MorselThreadPool` remain 100% synchronous and never embed `.await`
/// inside vectorized decode/filter/join/aggregate loops.
pub fn io_runtime() -> Arc<crate::IoRuntime> {
    let (_, io) = default_host_and_io();
    io_runtime_for(&io)
}

/// Returns the async I/O runtime owned by `io`.
pub fn io_runtime_for(io: &crate::IoGlobalContext) -> Arc<crate::IoRuntime> {
    io.runtime()
}

/// Returns the async I/O runtime owned by `host`'s [`crate::IoGlobalContext`].
pub fn io_runtime_for_host(host: &GlobalContext) -> Arc<crate::IoRuntime> {
    crate::IoGlobalContext::of(host).runtime()
}

pub(crate) fn spawn_blocking_io<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let (host, io) = default_host_and_io();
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
        let _deadline = deadline.replace_for_host(Arc::clone(&host));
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
#[derive(Clone)]
pub struct IoRequestContext {
    pub(crate) host: Arc<GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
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
            host,
            io,
            tenant: TenantTag::default(),
            budget: query_scan(),
            deadline: io_deadline(),
            read: None,
            observer: None,
            upload: None,
            abort: false,
        }
    }

    /// Captures the caller's scan budget and deadline bound explicitly to `io` and its host.
    pub fn for_io(io: Arc<crate::IoGlobalContext>) -> Self {
        let host = Arc::clone(io.host());
        Self::for_host(host, io)
    }

    pub fn resolved_host_and_io(&self) -> (Arc<GlobalContext>, Arc<crate::IoGlobalContext>) {
        (Arc::clone(&self.host), Arc::clone(&self.io))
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
        let (host, io) = default_host_and_io();
        Self::for_host(host, io)
    }

    pub(crate) fn from_poll(cx: &Context<'_>) -> Option<Arc<Self>> {
        if std::ptr::eq(cx.waker().vtable(), &FORWARD_VTABLE) {
            // SAFETY: Every waker carrying `&FORWARD_VTABLE` was created by `forward_waker`
            // from `Arc::into_raw` of a live `Forward`.
            let forward = unsafe { &*cx.waker().data().cast::<Forward>() };
            forward.request.upgrade()
        } else {
            None
        }
    }

    pub async fn try_for_poll() -> Option<Arc<Self>> {
        std::future::poll_fn(|cx| Poll::Ready(Self::from_poll(cx))).await
    }

    pub async fn for_poll_or_host(
        host: &Arc<GlobalContext>,
        io: &Arc<crate::IoGlobalContext>,
    ) -> Arc<Self> {
        Self::try_for_poll()
            .await
            .unwrap_or_else(|| Arc::new(Self::for_host(Arc::clone(host), Arc::clone(io))))
    }

    pub async fn for_poll_or_io(io: &Arc<crate::IoGlobalContext>) -> Arc<Self> {
        Self::try_for_poll()
            .await
            .unwrap_or_else(|| Arc::new(Self::for_io(Arc::clone(io))))
    }

    pub async fn for_poll() -> Arc<Self> {
        Self::try_for_poll()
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

    pub fn spawn_io<F>(self: Arc<Self>, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let host = Arc::clone(&self.host);
        let io = Arc::clone(&self.io);
        io.runtime().spawn(host.scope(self.bind(future)))
    }

    pub fn run<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        Arc::new(self).bind(future)
    }

    pub async fn bind<F: Future>(self: Arc<Self>, future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut binding: Option<RequestBinding> = None;
        std::future::poll_fn(move |cx| {
            if binding
                .as_ref()
                .is_none_or(|b| !b.parent.will_wake(cx.waker()))
            {
                let io = Arc::clone(&self.io);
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

pub fn io_deadline() -> QueryDeadline {
    QueryDeadline::current()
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
    let host = Arc::clone(&captured.host);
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

pub async fn before_deadline<T>(
    deadline: goose_vector::QueryDeadline,
    future: impl Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    let remaining_ms = match IoRequestContext::try_for_poll().await {
        Some(request) => deadline
            .earliest(request.deadline)
            .remaining_ms_for_host(&request.host),
        None => deadline.remaining_ms(),
    };
    match remaining_ms {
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

/// Submits a `'static` async I/O future onto `host`'s [`crate::IoGlobalContext`] runtime.
pub fn run_io_on<F>(host: &Arc<GlobalContext>, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let io = crate::IoGlobalContext::of(host);
    run_io_for_host(host, &io, fut)
}

/// Submits a cleanup `'static` async I/O future with a 15s deadline onto `host`'s I/O runtime.
pub fn run_cleanup_io_on<F>(host: &Arc<GlobalContext>, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let io = crate::IoGlobalContext::of(host);
    run_cleanup_io_for_host(host, &io, TenantTag::default(), fut)
}

pub fn run_cleanup_io<F>(fut: F) -> F::Output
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
    let captured = IoRequestContext::capture().with_tenant(tenant);
    let (host, _) = captured.resolved_host_and_io();
    let request = IoRequestContext {
        deadline: QueryDeadline::after_ms_for_host(&host, Some(15_000)),
        ..captured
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
    let deadline = QueryDeadline::after_ms_for_host(host, Some(15_000));
    let request = IoRequestContext {
        deadline,
        ..IoRequestContext::for_host(Arc::clone(host), Arc::clone(io)).with_tenant(tenant)
    };
    run_io_with_request(request, fut)
}

/// Run one operation on the I/O runtime with explicit scheduling and scan state.
pub fn run_io_with_request<F>(request: IoRequestContext, fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let host = Arc::clone(&request.host);
    let io = Arc::clone(&request.io);
    assert!(
        !io.is_io_runtime_thread_in(),
        "run_io must never be called from an async goose-io runtime thread"
    );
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
pub async fn admitted_range_async(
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

pub async fn admitted_hot_bytes_async(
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

pub fn admitted_range(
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
pub fn admitted_metadata_range(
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
pub fn admitted_try_read_suffix(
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

pub fn admitted_file_len(store: &Arc<dyn ObjectStore>, key: &str) -> exn::Result<u64, IoError> {
    let key = key.to_owned();
    admitted_transfer(
        store,
        0,
        move |st| async move { st.file_len(&key).await },
        |_| 0,
    )
}

pub use goose_parquet::parquet_error_to_io;
