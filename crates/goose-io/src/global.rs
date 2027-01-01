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
use std::ops::Deref;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::runtime::GlobalService;
use goose_ir::runtime::GlobalServices;
use goose_ir::runtime::RuntimeLimits;
use goose_ir::runtime::Slot;
use parking_lot::Mutex;
use parking_lot::RwLock;
use reqwest::Client;
use tokio::runtime::Handle;
use tokio::runtime::Runtime;

use crate::HttpUrlPolicy;
use crate::caching::CachingObjectStore;
use crate::object_store::IoRequestContext;

/// One I/O worker per pair of cores on large hosts. Reserve enough room
/// for in-flight reads and uploads on memory-constrained containers.
pub(crate) fn io_worker_count(host: &GlobalContext) -> usize {
    workers_for(host.available_parallelism(), host.memory_capacity_bytes())
}

fn workers_for(cores: usize, memory: Option<usize>) -> usize {
    let memory_slots = memory.map_or(32, |bytes| bytes / (128 << 20));
    cores.div_ceil(2).max(cores.min(4)).min(memory_slots.max(1))
}

/// Shared I/O executor. A custom executor can be installed on an I/O context.
pub struct IoRuntime(Option<Runtime>);

impl IoRuntime {
    pub fn new(runtime: Runtime) -> Self {
        Self(Some(runtime))
    }
}

impl Deref for IoRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Runtime {
        self.0
            .as_ref()
            .expect("I/O runtime is available while borrowed")
    }
}

impl Drop for IoRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            if Handle::try_current().is_ok() {
                std::thread::spawn(move || drop(runtime));
            } else {
                drop(runtime);
            }
        }
    }
}

pub const MAX_UNCERTAIN_PUBLISHES: usize = 256;
pub const UNCERTAIN_PUBLISH_HANDOFF_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
pub struct UncertainPublishes {
    pub prefixes: VecDeque<(String, Instant)>,
    pub saturated_at: Option<Instant>,
}

impl UncertainPublishes {
    pub fn expire(&mut self, now: Instant) {
        let expired = |retained_at: Instant| {
            retained_at
                .checked_add(UNCERTAIN_PUBLISH_HANDOFF_TTL)
                .is_some_and(|deadline| deadline <= now)
        };
        self.prefixes.retain(|(_, time)| !expired(*time));
        if self.saturated_at.is_some_and(expired) {
            self.saturated_at = None;
        }
    }

    /// Drops what expired and returns the time of a new entry.
    fn refresh(&mut self) -> Instant {
        let now = Instant::now();
        self.expire(now);
        now
    }

    /// Records `prefix`, or returns `false` when no more prefixes can be tracked.
    fn retain(&mut self, prefix: &str, now: Instant) -> bool {
        let prefix = crate::canonicalize_remote_uri(prefix).unwrap_or_else(|_| prefix.to_owned());
        if let Some((_, retained_at)) = self
            .prefixes
            .iter_mut()
            .find(|(candidate, _)| candidate == &prefix)
        {
            *retained_at = now;
            return true;
        }
        if self.prefixes.len() == MAX_UNCERTAIN_PUBLISHES {
            // Until the outstanding guards have had time to run, suppress cleanup of untracked
            // prefixes as well. Keep the fallback finite.
            self.saturated_at = Some(now);
            return false;
        }
        self.prefixes.push_back((prefix, now));
        true
    }
}

const MAX_DEFERRED_SEGMENT_ABORTS: usize = 1024;
const MAX_SEGMENT_ABORT_ATTEMPTS: u32 = 32;
const MAX_SEGMENT_ABORT_TTL_NS: u64 = 3_600_000_000_000;
const SEGMENT_ABORT_BASE_BACKOFF_NS: u64 = 1_000_000_000;
const SEGMENT_ABORT_MAX_BACKOFF_NS: u64 = 60_000_000_000;

pub struct DeferredSegmentAbort {
    pub(crate) writer: opendal::Writer,
    pub(crate) observer: Option<goose_vector::source::ShuffleRequestObserver>,
    attempts: u32,
    enqueued_ns: u64,
    next_retry_ns: u64,
}

/// Resources shared by database instances derived from one host.
pub(crate) struct IoGlobalServices {
    pub(crate) cores: usize,
    workers: usize,
    io_runtime: OnceLock<Arc<IoRuntime>>,
    spill_io_pool: OnceLock<Arc<crate::spill::async_writer::SpillIoPool>>,
    pub(crate) descriptors: Arc<Mutex<crate::pread::FdPool>>,
    #[cfg(target_os = "linux")]
    pub(crate) rings: Arc<crate::uring::linux::LinuxUringPool>,
    pub(crate) s3_probes: Mutex<HashMap<S3CasProbeKey, S3CasProbeOutcome>>,
}

impl IoGlobalServices {
    pub(crate) fn is_io_runtime_thread(&self) -> bool {
        Handle::try_current().is_ok_and(|handle| {
            self.io_runtime
                .get()
                .is_some_and(|runtime| runtime.handle().id() == handle.id())
        })
    }
}

impl GlobalService for IoGlobalServices {
    const SLOT: fn(&GlobalServices) -> &Slot = |s| &s.io;

    fn new(limits: &RuntimeLimits) -> Self {
        Self {
            cores: limits.cores.max(1),
            workers: workers_for(limits.cores, limits.memory),
            io_runtime: OnceLock::new(),
            spill_io_pool: OnceLock::new(),
            descriptors: Arc::new(Mutex::new(crate::pread::FdPool::for_limit(
                limits.open_files,
            ))),
            #[cfg(target_os = "linux")]
            rings: Arc::new(crate::uring::linux::LinuxUringPool::new(limits.cores)),
            s3_probes: Default::default(),
        }
    }
}

impl goose_ir::runtime::Service for IoGlobalContext {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.io;
}

#[derive(PartialEq, Eq, Hash)]
pub(crate) struct S3CasProbeKey {
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) catalog_root: String,
}

#[derive(Clone)]
pub(crate) enum S3CasProbeOutcome {
    Supported,
    Unsupported(String),
}

/// Caches, admission and publication state for one database instance.
pub struct IoGlobalContext {
    pub(crate) services: Arc<IoGlobalServices>,
    pub(crate) requests: crate::object_store::RequestBindings,
    custom_runtime: Option<Arc<IoRuntime>>,
    pub(crate) decoded: crate::decoded_cache::DecodedCaches,
    pub shuffle_metrics: Arc<crate::ObjectStoreMetrics>,
    pub wire_reads: Arc<crate::object_store::WireReads>,
    pub(crate) shuffle_hedge: Arc<Semaphore>,
    pub weighted_io: Arc<crate::io_scheduler::WeightedIoLimiter>,
    pub(crate) scheduler: Arc<goose_vector::io_scheduler::HostIoScheduler>,
    pub(crate) devices: Arc<goose_vector::io_scheduler::DeviceQueues>,
    pub(crate) io_semaphore: Arc<Semaphore>,
    shared_http: OnceLock<Client>,
    confined_http: OnceLock<Client>,
    object_http: OnceLock<Client>,
    confined_object_http: OnceLock<Client>,
    pub(crate) parquet_snapshots: crate::parquet_reader::Snapshots,
    pub(crate) object_cache: RwLock<Option<Arc<CachingObjectStore>>>,
    pub(crate) uncertain_publishes: Mutex<UncertainPublishes>,
    deferred_segment_aborts: Mutex<VecDeque<DeferredSegmentAbort>>,
    reconcile_aborts_in_flight: AtomicBool,
    spill_governor: Arc<crate::spill::governor::SpillGovernor>,
    spill_upload_slots: Arc<crate::spill::object::WorkerUploadSlots>,
    stripe_encode_threads: Arc<AtomicUsize>,
    container_memory: Option<goose_vector::ContainerMemory>,
}

impl Default for IoGlobalContext {
    fn default() -> Self {
        let host = GlobalContext::builder_from_host().build();
        Self::from_scheduler(
            Arc::new(goose_vector::io_scheduler::HostIoScheduler::for_host(&host)),
            &host,
        )
    }
}
impl IoGlobalContext {
    pub fn for_host(host: &GlobalContext) -> Self {
        Self::from_scheduler(
            host.service_or_init(goose_vector::io_scheduler::HostIoScheduler::for_host),
            host,
        )
    }
    fn from_scheduler(
        scheduler: Arc<goose_vector::io_scheduler::HostIoScheduler>,
        host: &GlobalContext,
    ) -> Self {
        let object_capacity = scheduler.object_capacity();
        let weighted_io = scheduler.objects.clone();
        let devices = scheduler.devices.clone();
        let services: Arc<IoGlobalServices> = host.runtime_service();
        let spill_governor = Arc::new(
            crate::spill::governor::SpillGovernor::default()
                .with_io_services(Arc::clone(&services)),
        );
        Self {
            services,
            requests: Default::default(),
            custom_runtime: None,
            decoded: crate::decoded_cache::DecodedCaches::for_host(host),
            shuffle_metrics: Default::default(),
            wire_reads: Default::default(),
            shuffle_hedge: Arc::new(Semaphore::new(1)),
            weighted_io,
            io_semaphore: Arc::new(Semaphore::new(object_capacity)),
            scheduler,
            devices,
            shared_http: OnceLock::new(),
            confined_http: OnceLock::new(),
            object_http: OnceLock::new(),
            confined_object_http: OnceLock::new(),
            parquet_snapshots: Default::default(),
            object_cache: RwLock::new(None),
            uncertain_publishes: Mutex::default(),
            deferred_segment_aborts: Mutex::default(),
            reconcile_aborts_in_flight: AtomicBool::new(false),
            spill_governor,
            spill_upload_slots: Arc::new(crate::spill::object::WorkerUploadSlots::new(
                crate::spill::object::SpillUploadPolicy::for_host(host).max_worker_uploads,
            )),
            stripe_encode_threads: Arc::new(AtomicUsize::new(0)),
            container_memory: goose_vector::ContainerMemory::current_for_host(host),
        }
    }
}

impl IoGlobalContext {
    pub fn of(host: &GlobalContext) -> Arc<Self> {
        host.service_or_init(Self::for_host)
    }

    pub fn is_io_runtime_thread_in(&self) -> bool {
        Handle::try_current().is_ok_and(|handle| {
            if let Some(runtime) = &self.custom_runtime {
                // A custom executor may also host the synchronous caller via spawn_blocking.
                // Only reject its I/O tasks, which cannot wait for their own executor.
                let task = tokio::task::try_id();
                return runtime.handle().id() == handle.id()
                    && self
                        .requests
                        .lock()
                        .values()
                        .any(|(owner, _)| *owner == task);
            }
            self.services
                .io_runtime
                .get()
                .is_some_and(|runtime| runtime.handle().id() == handle.id())
        })
    }

    /// Live queues for `host`, including devices kept alive by open readers or writers.
    pub fn queue_snapshots_for_host(
        host: &GlobalContext,
    ) -> Vec<(String, goose_vector::io_scheduler::IoQueueSnapshot)> {
        Self::of(host).queue_snapshots_in()
    }

    fn queue_snapshots_in(&self) -> Vec<(String, goose_vector::io_scheduler::IoQueueSnapshot)> {
        let mut rows = vec![
            ("object".into(), self.weighted_io.statistics()),
            ("catalog".into(), self.scheduler.catalog.statistics()),
            ("shuffle_send".into(), self.scheduler.network.statistics()),
            (
                "shuffle_receive".into(),
                self.scheduler.network_receive.statistics(),
            ),
        ];
        rows.extend(
            self.devices
                .active_devices()
                .into_iter()
                .map(|(id, queue)| (format!("device/{id}"), queue.statistics())),
        );
        rows
    }
    pub fn invalidate_parquet_snapshots(&self, path: Option<&std::path::Path>) {
        self.parquet_snapshots.invalidate(path);
    }

    pub fn available_parallelism(&self) -> usize {
        self.services.cores
    }

    pub fn host(&self) -> &Arc<GlobalContext> {
        self.scheduler.host()
    }

    /// Instance-scoped counter tracking active `.goose` stripe column-encoder threads so
    /// concurrent sink writers share one `<= available_parallelism()` thread budget.
    pub fn stripe_encode_threads(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.stripe_encode_threads)
    }

    pub fn container_memory(&self) -> Option<goose_vector::ContainerMemory> {
        self.container_memory.clone()
    }

    pub fn read_budget(&self) -> goose_vector::eval_memory::ReadBudget {
        goose_vector::eval_memory::ReadBudget::current_with_memory(self.container_memory.clone())
    }

    async fn admit_read(
        &self,
        request: &IoRequestContext,
        store: &dyn crate::ObjectStore,
        bytes: u64,
    ) -> exn::Result<Option<crate::io_scheduler::ObjectIoPermit>, crate::IoError> {
        if store.schedules_reads() || request.owns_read_credit(&self.weighted_io) {
            return Ok(None);
        }
        crate::io_scheduler::acquire_transfer(
            &self.weighted_io,
            &self.io_semaphore,
            request.tenant(),
            bytes,
            request,
        )
        .await
        .map(Some)
    }
    pub async fn read<T>(
        &self,
        store: &dyn crate::ObjectStore,
        bytes: u64,
        read: impl std::future::Future<Output = exn::Result<T, crate::IoError>>,
    ) -> exn::Result<T, crate::IoError> {
        let request = IoRequestContext::for_poll_or_host(
            self.scheduler.host(),
            &crate::IoGlobalContext::of(self.scheduler.host()),
        )
        .await;
        let mut permit = self.admit_read(&request, store, bytes).await?;
        crate::io_scheduler::scope_read(request, permit.as_mut(), &self.weighted_io, read).await
    }
    pub async fn read_transferred<T>(
        &self,
        store: &dyn crate::ObjectStore,
        bytes: u64,
        read: impl std::future::Future<Output = exn::Result<T, crate::IoError>>,
        transferred: impl FnOnce(&T) -> u64,
    ) -> exn::Result<T, crate::IoError> {
        let request = IoRequestContext::for_poll_or_host(
            self.scheduler.host(),
            &crate::IoGlobalContext::of(self.scheduler.host()),
        )
        .await;
        let mut lease = self.admit_read(&request, store, bytes).await?;
        let value =
            crate::io_scheduler::scope_read(request, lease.as_mut(), &self.weighted_io, read)
                .await?;
        if let Some(lease) = &mut lease {
            lease.transferred(transferred(&value));
        }
        Ok(value)
    }
    /// Limits simultaneous admitted object transfers across scans and shuffles sharing this host.
    pub fn with_io_concurrency(mut self, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        self.weighted_io = Arc::new(crate::io_scheduler::WeightedIoLimiter::for_host(
            Arc::clone(self.scheduler.host()),
            capacity,
        ));
        self.io_semaphore = Arc::new(Semaphore::new(capacity));
        self
    }

    /// Limits concurrent positional reads and spill transfers per local filesystem device.
    pub fn with_local_io_concurrency(mut self, capacity: usize) -> Self {
        self.devices = Arc::new(goose_vector::io_scheduler::DeviceQueues::for_host(
            Arc::clone(self.scheduler.host()),
            capacity,
        ));
        self
    }

    /// Returns the host-wide local spill capacity governor.
    pub fn spill_governor(&self) -> &Arc<crate::spill::governor::SpillGovernor> {
        &self.spill_governor
    }

    /// Configures a custom [`crate::spill::governor::SpillGovernor`] for this host context.
    pub fn with_spill_governor(
        mut self,
        governor: Arc<crate::spill::governor::SpillGovernor>,
    ) -> Self {
        self.spill_governor = governor;
        self
    }

    pub(crate) fn spill_io_pool(&self) -> Arc<crate::spill::async_writer::SpillIoPool> {
        self.services
            .spill_io_pool
            .get_or_init(|| Arc::new(crate::spill::async_writer::SpillIoPool::new()))
            .clone()
    }

    pub(crate) fn spill_upload_slots(&self) -> Arc<crate::spill::object::WorkerUploadSlots> {
        Arc::clone(&self.spill_upload_slots)
    }

    pub fn with_runtime(runtime: Runtime) -> Self {
        Self {
            custom_runtime: Some(Arc::new(IoRuntime::new(runtime))),
            ..Self::default()
        }
    }

    pub fn retain_uncertain_prefix(&self, prefix: &str) {
        let mut pending = self.uncertain_publishes.lock();
        let now = pending.refresh();
        pending.retain(prefix.trim_end_matches('/'), now);
    }

    pub fn retain_uncertain_uploads<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let mut pending = self.uncertain_publishes.lock();
        let now = pending.refresh();
        for key in keys {
            // Extract the cleanup directory before any partition subdirectories.
            for (at, _) in key.match_indices("/data/") {
                let start = at + "/data/".len();
                let Some((run, _)) = key[start..].split_once('/') else {
                    continue;
                };
                if !run.starts_with("staged-") && !run.starts_with("compact-") {
                    continue;
                }
                if !pending.retain(&key[..start + run.len()], now) {
                    return;
                }
            }
        }
    }

    pub fn has_uncertain_uploads(&self, prefix: &str) -> bool {
        let prefix = prefix.trim_end_matches('/');
        let prefix = crate::canonicalize_remote_uri(prefix).unwrap_or_else(|_| prefix.to_owned());
        let mut pending = self.uncertain_publishes.lock();
        let _ = pending.refresh();
        pending.saturated_at.is_some()
            || pending
                .prefixes
                .iter()
                .any(|(candidate, _)| *candidate == prefix)
    }

    pub fn take_uncertain_uploads(&self, prefix: &str) -> bool {
        let prefix = prefix.trim_end_matches('/');
        let prefix = crate::canonicalize_remote_uri(prefix).unwrap_or_else(|_| prefix.to_owned());
        let mut pending = self.uncertain_publishes.lock();
        pending.expire(Instant::now());
        if let Some(index) = pending
            .prefixes
            .iter()
            .position(|(candidate, _)| *candidate == prefix)
        {
            pending.prefixes.remove(index);
            true
        } else {
            pending.saturated_at.is_some()
        }
    }

    pub(crate) fn runtime(&self) -> Arc<IoRuntime> {
        if let Some(runtime) = &self.custom_runtime {
            return runtime.clone();
        }
        self.services
            .io_runtime
            .get_or_init(|| {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(self.services.workers)
                    .thread_name("goose-io")
                    .enable_all()
                    .build()
                    .expect("Failed to initialize Goose async I/O runtime");
                Arc::new(IoRuntime::new(runtime))
            })
            .clone()
    }

    pub(crate) fn defer_segment_abort(
        &self,
        writer: opendal::Writer,
        observer: Option<goose_vector::source::ShuffleRequestObserver>,
    ) {
        let now = self.scheduler.host().monotonic_ns();
        let mut q = self.deferred_segment_aborts.lock();
        while q.len() >= MAX_DEFERRED_SEGMENT_ABORTS {
            q.pop_front();
        }
        q.push_back(DeferredSegmentAbort {
            writer,
            observer,
            attempts: 0,
            enqueued_ns: now,
            next_retry_ns: now.saturating_add(SEGMENT_ABORT_BASE_BACKOFF_NS),
        });
    }

    /// Number of unfinished multipart shuffle uploads awaiting background abort reconciliation.
    pub fn pending_segment_aborts(&self) -> usize {
        self.deferred_segment_aborts.lock().len()
    }

    /// Retries aborting all unfinished multipart shuffle uploads immediately (ignoring backoff),
    /// used on graceful shutdown and in deterministic tests.
    pub fn reconcile_aborted_uploads(&self) -> usize {
        self.reconcile_aborted_uploads_inner(false)
    }

    /// Retries aborting deferred multipart shuffle uploads whose exponential backoff has elapsed,
    /// dropping entries that exceed retry/TTL bounds. Single-flight guarded so concurrent ticks
    /// never pile up.
    pub fn reconcile_aborted_uploads_due(&self) -> usize {
        self.reconcile_aborted_uploads_inner(true)
    }

    fn reconcile_aborted_uploads_inner(&self, respect_backoff: bool) -> usize {
        if self
            .reconcile_aborts_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return 0;
        }
        struct SingleFlightGuard<'a>(&'a AtomicBool);
        impl Drop for SingleFlightGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _flight = SingleFlightGuard(&self.reconcile_aborts_in_flight);

        let now = self.scheduler.host().monotonic_ns();
        let mut due = Vec::new();
        {
            let mut q = self.deferred_segment_aborts.lock();
            let count = q.len();
            for _ in 0..count {
                let Some(item) = q.pop_front() else {
                    break;
                };
                if !respect_backoff || now >= item.next_retry_ns {
                    due.push(item);
                } else {
                    q.push_back(item);
                }
            }
            if due.is_empty() {
                return 0;
            }
        }
        let mut aborted = 0usize;
        let mut still_pending = Vec::new();
        for mut item in due {
            let host = Arc::clone(self.scheduler.host());
            let (ok, mut item) = crate::object_store::run_cleanup_io_on(&host, async move {
                let ok = crate::shuffle_store::abort_segment_writer_once(
                    &mut item.writer,
                    item.observer.as_ref(),
                )
                .await;
                (ok, item)
            });
            if ok {
                self.shuffle_metrics
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                aborted += 1;
            } else {
                item.attempts = item.attempts.saturating_add(1);
                let retry_now = self.scheduler.host().monotonic_ns();
                let expired = item.attempts >= MAX_SEGMENT_ABORT_ATTEMPTS
                    || retry_now.saturating_sub(item.enqueued_ns) >= MAX_SEGMENT_ABORT_TTL_NS;
                if !expired {
                    let shift = item.attempts.saturating_sub(1).min(6);
                    let backoff = SEGMENT_ABORT_BASE_BACKOFF_NS
                        .saturating_mul(1u64 << shift)
                        .min(SEGMENT_ABORT_MAX_BACKOFF_NS);
                    item.next_retry_ns = retry_now.saturating_add(backoff);
                    still_pending.push(item);
                }
            }
        }
        if !still_pending.is_empty() {
            let mut q = self.deferred_segment_aborts.lock();
            for item in still_pending {
                if q.len() < MAX_DEFERRED_SEGMENT_ABORTS {
                    q.push_back(item);
                }
            }
        }
        aborted
    }

    pub(crate) fn http_client(&self, policy: HttpUrlPolicy, follow_redirects: bool) -> Client {
        let pool = match (policy, follow_redirects) {
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, true) => &self.shared_http,
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, true) => &self.confined_http,
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, false) => &self.object_http,
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, false) => &self.confined_object_http,
        };
        pool.get_or_init(|| {
            build_http_client(|| {
                let builder = policy.configure_client(Client::builder());
                let builder = if follow_redirects {
                    builder
                } else {
                    builder.redirect(reqwest::redirect::Policy::none())
                };
                builder
                    .connect_timeout(Duration::from_secs(10))
                    .user_agent(concat!("goose-io/", env!("CARGO_PKG_VERSION")))
            })
            .expect("Failed to initialize shared HTTP client")
        })
        .clone()
    }
}

/// Builds a `reqwest::Client` using system CA certificates, falling back to an empty
/// trust store when the host/container has no installed CA bundle.
///
/// This prevents client initialization from failing or panicking on plain `http://` / `ws://`
/// workloads inside minimal container images without `ca-certificates`, while keeping
/// `https://` / `wss://` strictly fail-closed (untrusted certificates are still rejected).
pub fn build_http_client(
    configure: impl Fn() -> reqwest::ClientBuilder,
) -> Result<Client, reqwest::Error> {
    match configure().build() {
        Ok(client) => Ok(client),
        Err(primary_err) => configure()
            .tls_certs_only(std::iter::empty())
            .build()
            .map_err(|_| primary_err),
    }
}
