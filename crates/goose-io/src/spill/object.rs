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

//! Diskless object-store spill runtime (`ObjectStoreSpillRuntime`) with bounded
//! multipart upload concurrency, aggregate staging workspace caps, CRC32/range-length
//! verification, cancellation-safe aborts, and deferred remote cleanup reconciliation.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::SpillWorkspace;
use goose_vector::WireChunkSpan;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::IoError;
use crate::ObjectStore;
use crate::credentials::StorageCredentials;
use crate::opendal_store::OpenDalObjectStore;
use crate::spill::codec;
use crate::spill::codec::BatchIndex;
use crate::spill::codec::ChunkIndex;
use crate::spill::governor::QuerySpillAccount;
use crate::spill::governor::SpillGovernor;

/// Default multipart upload part size (`8 MiB`).
pub const DEFAULT_REMOTE_SPILL_PART_BYTES: usize = 8 * 1024 * 1024;
/// Fallback upload workspace when host memory capacity is unknown.
pub const DEFAULT_MAX_REMOTE_SPILL_WORKSPACE_BYTES: usize = 64 * 1024 * 1024;
/// Default bounded retry count for transient part-write transport failures.
pub const DEFAULT_MAX_PART_RETRIES: usize = 2;

const REMOTE_COALESCE_MAX_GAP_BYTES: u64 = 64 * 1024;
const REMOTE_COALESCE_MAX_SPAN_BYTES: u64 = 8 * 1024 * 1024;
const CLEANUP_DEADLINE_MS: u64 = 10_000;
const ABORT_DEADLINE_MS: u64 = 5_000;

/// Streaming upload handle for one immutable remote spill segment object.
pub trait RemoteSpillUpload: Send {
    fn write_part(&mut self, bytes: Bytes) -> exn::Result<(), IoError>;
    fn complete(self: Box<Self>) -> exn::Result<(), IoError>;
    fn abort(self: Box<Self>);
}

/// Abstract remote object-storage backend used by [`ObjectStoreSpillRuntime`].
///
/// Production uses [`OpenDalSpillBackend`]; deterministic fault-injection tests can supply
/// an in-memory implementation.
pub trait RemoteSpillBackend: Send + Sync {
    fn start_upload(
        &self,
        key: &str,
        part_bytes: usize,
    ) -> exn::Result<Box<dyn RemoteSpillUpload>, IoError>;

    fn read_range(&self, key: &str, offset: u64, len: usize) -> exn::Result<Bytes, IoError>;

    fn delete_object(&self, key: &str) -> exn::Result<(), IoError>;
}

/// OpenDAL-backed [`RemoteSpillBackend`] supporting S3, GCS, Azure Blob, and `file://` stores.
pub struct OpenDalSpillBackend {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    store: Arc<OpenDalObjectStore>,
}

impl OpenDalSpillBackend {
    pub fn open(root_uri: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::open_for_host(host, io, root_uri, credentials)
    }

    pub fn open_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let store = {
            let _entered = host.enter();
            OpenDalObjectStore::from_uri(root_uri, credentials)?
                .with_metrics(io.shuffle_metrics.clone())
        };
        Ok(Self {
            host,
            io,
            store: Arc::new(store),
        })
    }

    pub fn from_store(store: Arc<OpenDalObjectStore>) -> Self {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::from_store_for_host(host, io, store)
    }

    pub fn from_store_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        store: Arc<OpenDalObjectStore>,
    ) -> Self {
        Self { host, io, store }
    }
}

struct OpenDalSpillUpload {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    key: String,
    writer: Option<opendal::Writer>,
}

async fn while_uploading<T>(
    upload: impl Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    let request = crate::object_store::IoRequestContext::for_poll().await;
    let scans = &request.budget;
    let bounded = crate::object_store::before_deadline(request.deadline, upload);
    let Some(flag) = scans.read_cancellation() else {
        return bounded.await;
    };
    tokio::select! {
        biased;
        () = crate::object_store::wait_for_cancellation(flag) =>
            Err(IoError::new(ErrorCode::Cancelled, "Remote spill upload cancelled").into()),
        result = bounded => result,
    }
}

impl RemoteSpillUpload for OpenDalSpillUpload {
    fn write_part(&mut self, bytes: Bytes) -> exn::Result<(), IoError> {
        let Some(mut writer) = self.writer.take() else {
            exn::bail!(IoError::internal("Remote spill upload already closed"));
        };
        let key = self.key.clone();
        let (writer, res) =
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                let res = while_uploading(async {
                    writer.write(bytes).await.map_err(|e| {
                        crate::opendal_store::map_opendal_error(e, "write remote spill part", &key)
                    })
                })
                .await;
                (writer, res)
            });
        self.writer = Some(writer);
        res
    }

    fn complete(mut self: Box<Self>) -> exn::Result<(), IoError> {
        let Some(mut writer) = self.writer.take() else {
            exn::bail!(IoError::internal("Remote spill upload already closed"));
        };
        let key = self.key.clone();
        let (writer, result) =
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                let result = while_uploading(async {
                    writer
                        .close()
                        .await
                        .map_err(|e| {
                            crate::opendal_store::map_opendal_error(
                                e,
                                "complete remote spill upload",
                                &key,
                            )
                        })
                        .map(|_| ())
                })
                .await;
                (writer, result)
            });
        if result.is_err() {
            self.writer = Some(writer);
        }
        result
    }

    fn abort(self: Box<Self>) {
        drop(self);
    }
}

impl Drop for OpenDalSpillUpload {
    fn drop(&mut self) {
        let Some(mut writer) = self.writer.take() else {
            return;
        };
        let host = Arc::clone(&self.host);
        let io = Arc::clone(&self.io);
        if on_io_thread() {
            let _entered = host.enter();
            io.defer_segment_abort(writer, None);
            return;
        }
        let io_for_abort = Arc::clone(&io);
        crate::object_store::run_cleanup_io_for_host(
            &host,
            &io,
            goose_ir::TenantTag::default(),
            async move {
                let deadline = QueryDeadline::after_ms(Some(ABORT_DEADLINE_MS));
                if let Err(error) = crate::object_store::before_deadline(deadline, async {
                    writer
                        .abort()
                        .await
                        .map_err(|e| IoError::transport(e.to_string()).into())
                })
                .await
                {
                    log::warn!("Remote spill abort deferred: {}", error.code);
                    io_for_abort.defer_segment_abort(writer, None);
                }
            },
        );
    }
}

impl RemoteSpillBackend for OpenDalSpillBackend {
    fn start_upload(
        &self,
        key: &str,
        part_bytes: usize,
    ) -> exn::Result<Box<dyn RemoteSpillUpload>, IoError> {
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        let writer = crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            while_uploading(store.segment_writer(&key_owned, part_bytes.max(1), 1)).await
        })?;
        Ok(Box::new(OpenDalSpillUpload {
            host: Arc::clone(&self.host),
            io: Arc::clone(&self.io),
            key: key.to_owned(),
            writer: Some(writer),
        }))
    }

    fn read_range(&self, key: &str, offset: u64, len: usize) -> exn::Result<Bytes, IoError> {
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            store.get_range(&key_owned, offset, len).await
        })
    }

    fn delete_object(&self, key: &str) -> exn::Result<(), IoError> {
        if on_io_thread() {
            // A synchronous delete cannot wait on its own executor.
            exn::bail!(IoError::transport(
                "Remote spill deletion requires a cleanup worker"
            ));
        }
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        let deadline = {
            let _entered = self.host.enter();
            QueryDeadline::after_ms(Some(CLEANUP_DEADLINE_MS))
        }
        .earliest(QueryDeadline::current());
        crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            crate::object_store::scope_request(
                goose_vector::ScanByteBudget::default(),
                deadline,
                crate::object_store::before_deadline(deadline, store.delete_object(&key_owned)),
            )
            .await
        })
    }
}

/// Resource policy bounding multipart upload concurrency and staging workspace memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpillUploadPolicy {
    pub part_bytes: usize,
    pub max_worker_uploads: usize,
    pub max_query_uploads: usize,
    pub max_workspace_bytes: usize,
    pub max_part_retries: usize,
}

impl Default for SpillUploadPolicy {
    fn default() -> Self {
        Self::for_host(&crate::object_store::ambient_host())
    }
}

impl SpillUploadPolicy {
    pub fn for_host(host: &GlobalContext) -> Self {
        let max_worker_uploads = crate::global::io_worker_count(host);
        let max_query_uploads = max_worker_uploads.div_ceil(2);
        // Allow independent staging across writers, but cap each query at
        // one thirty-second of the host memory budget.
        let workspace = host
            .memory_capacity_bytes()
            .map_or(DEFAULT_MAX_REMOTE_SPILL_WORKSPACE_BYTES, |n| n / 32);
        Self {
            part_bytes: DEFAULT_REMOTE_SPILL_PART_BYTES,
            max_worker_uploads,
            max_query_uploads,
            max_workspace_bytes: workspace
                .min(max_query_uploads.saturating_mul(4 * DEFAULT_REMOTE_SPILL_PART_BYTES))
                .max(4096),
            max_part_retries: DEFAULT_MAX_PART_RETRIES,
        }
    }
}

/// Observable runtime statistics for bounded remote spill uploads and workspace memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpillUploadStats {
    pub active_uploads: usize,
    pub peak_active_uploads: usize,
    pub current_workspace_bytes: usize,
    pub peak_workspace_bytes: usize,
    pub uploaded_segments: u64,
    pub aborted_uploads: u64,
    pub pending_cleanup_objects: usize,
    pub waiting_uploads: usize,
}

/// Host-wide concurrent remote upload slot pool (`<= max_worker_uploads` per worker).
pub(crate) struct WorkerUploadSlots {
    active: Mutex<usize>,
    limit: usize,
    cv: Condvar,
}

impl WorkerUploadSlots {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            active: Mutex::new(0),
            limit: limit.max(1),
            cv: Condvar::new(),
        }
    }

    fn acquire(
        self: &Arc<Self>,
        query: &ObjectSpillShared,
    ) -> exn::Result<WorkerSlotPermit, IoError> {
        let mut active = self.active.lock();
        while *active >= self.limit {
            query.wait_for_slot(&self.cv, &mut active)?;
        }
        query.check_active()?;
        *active += 1;
        Ok(WorkerSlotPermit {
            slots: Arc::clone(self),
        })
    }
}

struct WorkerSlotPermit {
    slots: Arc<WorkerUploadSlots>,
}

impl Drop for WorkerSlotPermit {
    fn drop(&mut self) {
        let mut active = self.slots.active.lock();
        *active = active.saturating_sub(1);
        self.slots.cv.notify_one();
    }
}

struct QueryUploadState {
    active_uploads: usize,
    peak_active_uploads: usize,
    current_workspace_bytes: usize,
    peak_workspace_bytes: usize,
}

struct QueryUploadBudget {
    policy: SpillUploadPolicy,
    worker_slots: Arc<WorkerUploadSlots>,
    state: Mutex<QueryUploadState>,
    cv: Condvar,
    waiting_uploads: AtomicUsize,
    uploaded_segments: AtomicU64,
    aborted_uploads: AtomicU64,
}

impl QueryUploadBudget {
    fn new(policy: SpillUploadPolicy, worker_slots: Arc<WorkerUploadSlots>) -> Self {
        Self {
            policy: SpillUploadPolicy {
                part_bytes: policy.part_bytes.max(4096),
                max_worker_uploads: policy.max_worker_uploads.max(1),
                max_query_uploads: policy.max_query_uploads.max(1),
                max_workspace_bytes: policy.max_workspace_bytes.max(4096),
                max_part_retries: policy.max_part_retries,
            },
            worker_slots,
            state: Mutex::new(QueryUploadState {
                active_uploads: 0,
                peak_active_uploads: 0,
                current_workspace_bytes: 0,
                peak_workspace_bytes: 0,
            }),
            cv: Condvar::new(),
            waiting_uploads: AtomicUsize::new(0),
            uploaded_segments: AtomicU64::new(0),
            aborted_uploads: AtomicU64::new(0),
        }
    }

    fn effective_workspace_limit(&self) -> usize {
        if let Some(container) = goose_vector::ContainerMemory::current() {
            let cap = (container.effective_limit() / 4).max(64 << 10);
            self.policy.max_workspace_bytes.min(cap)
        } else {
            self.policy.max_workspace_bytes
        }
    }

    fn try_reserve_staging(&self, bytes: usize, open_writers: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let limit = self.effective_workspace_limit();
        let per_writer = (limit / open_writers.max(1)).min(self.policy.part_bytes);
        let mut st = self.state.lock();
        if bytes > per_writer || st.current_workspace_bytes.saturating_add(bytes) > limit {
            return false;
        }
        st.current_workspace_bytes = st.current_workspace_bytes.saturating_add(bytes);
        st.peak_workspace_bytes = st.peak_workspace_bytes.max(st.current_workspace_bytes);
        true
    }

    fn release_workspace(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut st = self.state.lock();
        st.current_workspace_bytes = st.current_workspace_bytes.saturating_sub(bytes);
    }

    fn track_transient_workspace(&self, bytes: usize) -> WorkspaceGuard<'_> {
        if bytes != 0 {
            let mut st = self.state.lock();
            st.current_workspace_bytes = st.current_workspace_bytes.saturating_add(bytes);
            st.peak_workspace_bytes = st.peak_workspace_bytes.max(st.current_workspace_bytes);
        }
        WorkspaceGuard {
            budget: self,
            bytes,
        }
    }

    fn acquire_upload(
        self: &Arc<Self>,
        query: &ObjectSpillShared,
    ) -> exn::Result<UploadPermit, IoError> {
        {
            let mut st = self.state.lock();
            while st.active_uploads >= self.policy.max_query_uploads {
                query.wait_for_slot(&self.cv, &mut st)?;
            }
            query.check_active()?;
            st.active_uploads += 1;
            st.peak_active_uploads = st.peak_active_uploads.max(st.active_uploads);
        }

        let query_guard = QuerySlotPermit {
            budget: Arc::clone(self),
        };
        let worker_permit = self.worker_slots.acquire(query)?;
        Ok(UploadPermit {
            _worker: worker_permit,
            _query: query_guard,
        })
    }

    fn stats(&self, pending_cleanup_objects: usize) -> SpillUploadStats {
        let st = self.state.lock();
        SpillUploadStats {
            active_uploads: st.active_uploads,
            peak_active_uploads: st.peak_active_uploads,
            current_workspace_bytes: st.current_workspace_bytes,
            peak_workspace_bytes: st.peak_workspace_bytes,
            uploaded_segments: self.uploaded_segments.load(Ordering::Relaxed),
            aborted_uploads: self.aborted_uploads.load(Ordering::Relaxed),
            pending_cleanup_objects,
            waiting_uploads: self.waiting_uploads.load(Ordering::Acquire),
        }
    }
}

struct WorkspaceGuard<'a> {
    budget: &'a QueryUploadBudget,
    bytes: usize,
}

impl Drop for WorkspaceGuard<'_> {
    fn drop(&mut self) {
        self.budget.release_workspace(self.bytes);
    }
}

struct QuerySlotPermit {
    budget: Arc<QueryUploadBudget>,
}

impl Drop for QuerySlotPermit {
    fn drop(&mut self) {
        let mut st = self.budget.state.lock();
        st.active_uploads = st.active_uploads.saturating_sub(1);
        self.budget.cv.notify_one();
    }
}

struct UploadPermit {
    _worker: WorkerSlotPermit,
    _query: QuerySlotPermit,
}

fn on_io_thread() -> bool {
    crate::global::is_io_runtime_thread()
}

// Reserve cleanup capacity before publication. Even a prolonged outage cannot
// overflow the queue or force us to discard a key that still needs deletion.
const MAX_TRACKED_SEGMENTS: usize = 65_536;
const RECONCILE_BATCH: usize = 64;

struct PendingRemoteCleanup {
    backend: Arc<dyn RemoteSpillBackend>,
    account: Weak<QuerySpillAccount>,
    pending: Arc<AtomicUsize>,
    key: String,
    bytes: u64,
}

#[derive(Default)]
pub(crate) struct RemoteCleanupQueue {
    tracked: AtomicUsize,
    queue: Mutex<VecDeque<PendingRemoteCleanup>>,
    draining: Mutex<()>,
}

impl RemoteCleanupQueue {
    pub(crate) fn reserve(&self) -> bool {
        self.tracked
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < MAX_TRACKED_SEGMENTS).then_some(n + 1)
            })
            .is_ok()
    }

    fn attempt(&self, item: PendingRemoteCleanup) -> bool {
        if let Err(err) = item.backend.delete_object(&item.key)
            && err.code != ErrorCode::TableNotFound
        {
            log::warn!(
                "Remote spill delete deferred for '{}': {}",
                crate::redact_uri(&item.key),
                err.code
            );
            self.queue.lock().push_back(item);
            return false;
        }
        if let Some(account) = item.account.upgrade() {
            account.clear_remote_cleanup_pending(item.bytes);
        }
        item.pending.fetch_sub(1, Ordering::Release);
        self.tracked.fetch_sub(1, Ordering::Release);
        true
    }

    pub(crate) fn reconcile(&self, owner: Option<&Arc<AtomicUsize>>) -> usize {
        let Some(_guard) = self.draining.try_lock() else {
            return 0;
        };
        let limit = if owner.is_some() {
            MAX_TRACKED_SEGMENTS
        } else {
            RECONCILE_BATCH
        };
        self.retry(owner, limit, 1)
    }

    fn retry(&self, owner: Option<&Arc<AtomicUsize>>, limit: usize, passes: usize) -> usize {
        let deadline = QueryDeadline::after_ms(Some(CLEANUP_DEADLINE_MS));
        let _scope = deadline.replace();
        let mut done = 0;
        for _ in 0..passes {
            let count = self.queue.lock().len().min(limit);
            for _ in 0..count {
                if deadline.remaining_ms() == Some(0) {
                    return done;
                }
                let mut queue = self.queue.lock();
                let Some(item) = queue.pop_front() else { break };
                if owner.is_some_and(|o| !Arc::ptr_eq(o, &item.pending)) {
                    queue.push_back(item);
                    continue;
                }
                drop(queue);
                done += usize::from(self.attempt(item));
            }
        }
        done
    }

    pub(crate) fn drain(&self) {
        if self.tracked.load(Ordering::Acquire) == 0 || on_io_thread() {
            return;
        }
        let _guard = self.draining.lock();
        self.retry(None, MAX_TRACKED_SEGMENTS, 3);
        let left = self.queue.lock().len();
        if left != 0 {
            log::warn!("{left} remote spill objects still awaiting cleanup");
        }
    }
}

impl Drop for RemoteCleanupQueue {
    fn drop(&mut self) {
        self.drain();
        for item in self.queue.get_mut() {
            log::error!(
                "Remote spill object still pending at host shutdown: {}",
                crate::redact_uri(&item.key)
            );
        }
    }
}

struct ObjectSpillShared {
    host: Arc<GlobalContext>,
    backend: Arc<dyn RemoteSpillBackend>,
    prefix: String,
    account: Arc<QuerySpillAccount>,
    budget: Arc<QueryUploadBudget>,
    cancelled: Option<Arc<AtomicBool>>,
    bytes_spilled: AtomicU64,
    live_bytes: AtomicU64,
    files_created: AtomicU64,
    next_file_seq: AtomicU64,
    open_writers: AtomicUsize,
    governor: Arc<SpillGovernor>,
    pending: Arc<AtomicUsize>,
}

impl ObjectSpillShared {
    fn check_active(&self) -> exn::Result<(), IoError> {
        self.account.check_active(self.account.generation())?;
        if self
            .cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
            || goose_vector::ScanByteBudget::current()
                .read_cancellation()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            || crate::object_store::io_deadline().remaining_ms() == Some(0)
        {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Remote spill cancelled"));
        }
        Ok(())
    }

    fn wait_for_slot<T>(
        &self,
        cv: &Condvar,
        state: &mut parking_lot::MutexGuard<'_, T>,
    ) -> exn::Result<(), IoError> {
        self.check_active()?;
        // Atomic cancellation has no condvar notification. Bound both waits
        // even when a query has no deadline and the current uploader is stuck.
        let timeout = crate::object_store::io_deadline().cap(std::time::Duration::from_millis(5));
        self.budget.waiting_uploads.fetch_add(1, Ordering::Release);
        cv.wait_for(state, timeout);
        self.budget.waiting_uploads.fetch_sub(1, Ordering::Release);
        self.check_active()
    }

    fn delete_or_defer(&self, key: String, bytes: u64) {
        self.pending.fetch_add(1, Ordering::Release);
        let item = PendingRemoteCleanup {
            backend: self.backend.clone(),
            account: Arc::downgrade(&self.account),
            pending: self.pending.clone(),
            key,
            bytes,
        };
        if on_io_thread() {
            self.governor.remote.queue.lock().push_back(item);
        } else {
            let _scope = QueryDeadline::after_ms(Some(CLEANUP_DEADLINE_MS)).replace();
            self.governor.remote.attempt(item);
        }
    }
}

impl Drop for ObjectSpillShared {
    fn drop(&mut self) {
        if self.pending.load(Ordering::Acquire) != 0 && !on_io_thread() {
            self.governor.remote.reconcile(Some(&self.pending));
        }
    }
}

/// Concrete object-store [`SpillRuntime`] storing immutable spill segments under
/// `<root_uri>/spill/v1/<generation>/<file_seq>/seg_<seg_seq>.gsf`.
#[derive(Clone)]
pub struct ObjectStoreSpillRuntime {
    shared: Arc<ObjectSpillShared>,
}

impl ObjectStoreSpillRuntime {
    /// Opens an OpenDAL-backed remote spill runtime rooted at `root_uri`.
    pub fn open(
        root_uri: &str,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::open_for_host(host, io, root_uri, credentials, account)
    }

    /// Opens an OpenDAL-backed remote spill runtime bound explicitly to `host` and `io`.
    pub fn open_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
    ) -> exn::Result<Self, IoError> {
        let trimmed = root_uri.trim_end_matches('/');
        if trimmed.is_empty() {
            exn::bail!(IoError::invalid_sql("Remote spill URI must not be empty"));
        }
        let policy = SpillUploadPolicy::for_host(&host);
        let backend = Arc::new(OpenDalSpillBackend::open_for_host(
            Arc::clone(&host),
            Arc::clone(&io),
            trimmed,
            credentials,
        )?);
        Ok(Self::with_backend_for_host(
            host, io, trimmed, backend, account, policy, None,
        ))
    }

    /// Creates a remote spill runtime backed by an explicit [`RemoteSpillBackend`] and policy.
    pub fn with_backend(
        root_uri: &str,
        backend: Arc<dyn RemoteSpillBackend>,
        account: Arc<QuerySpillAccount>,
        policy: SpillUploadPolicy,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::with_backend_for_host(host, io, root_uri, backend, account, policy, cancelled)
    }

    /// Creates a remote spill runtime backed by an explicit `host`, `io`,
    /// [`RemoteSpillBackend`], and policy.
    pub fn with_backend_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        backend: Arc<dyn RemoteSpillBackend>,
        account: Arc<QuerySpillAccount>,
        policy: SpillUploadPolicy,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        crate::storage_provider::ensure_wire_chunk_compression();
        let trimmed = root_uri.trim_end_matches('/');
        let generation = crate::sink::lock::new_run_id_for_host(&host);
        let prefix = format!("{trimmed}/spill/v1/{generation}");
        let shared_slots = io.spill_upload_slots();
        let worker_slots = if policy.max_worker_uploads == shared_slots.limit {
            shared_slots
        } else {
            Arc::new(WorkerUploadSlots::new(policy.max_worker_uploads))
        };
        let budget = Arc::new(QueryUploadBudget::new(policy, worker_slots));
        Self {
            shared: Arc::new(ObjectSpillShared {
                host,
                backend,
                prefix,
                account,
                budget,
                cancelled,
                bytes_spilled: AtomicU64::new(0),
                live_bytes: AtomicU64::new(0),
                files_created: AtomicU64::new(0),
                next_file_seq: AtomicU64::new(1),
                open_writers: AtomicUsize::new(0),
                governor: io.spill_governor().clone(),
                pending: Arc::default(),
            }),
        }
    }

    pub fn with_cancellation(mut self, cancelled: Option<Arc<AtomicBool>>) -> Self {
        if let Some(shared) = Arc::get_mut(&mut self.shared) {
            shared.cancelled = cancelled;
            return self;
        }
        let run_id = crate::sink::lock::new_run_id_for_host(&self.shared.host);
        let shared = Arc::new(ObjectSpillShared {
            host: Arc::clone(&self.shared.host),
            backend: Arc::clone(&self.shared.backend),
            prefix: format!("{}/{run_id}", self.shared.prefix),
            account: Arc::clone(&self.shared.account),
            budget: Arc::clone(&self.shared.budget),
            cancelled,
            bytes_spilled: AtomicU64::new(0),
            live_bytes: AtomicU64::new(0),
            files_created: AtomicU64::new(0),
            next_file_seq: AtomicU64::new(1),
            open_writers: AtomicUsize::new(0),
            governor: self.shared.governor.clone(),
            pending: Arc::default(),
        });
        Self { shared }
    }

    pub fn prefix(&self) -> &str {
        &self.shared.prefix
    }

    pub fn account(&self) -> &Arc<QuerySpillAccount> {
        &self.shared.account
    }

    pub fn upload_stats(&self) -> SpillUploadStats {
        let pending = self.shared.pending.load(Ordering::Acquire);
        self.shared.budget.stats(pending)
    }

    /// Retries deferred remote object deletions whose initial delete failed.
    /// Returns the number of objects reconciled.
    pub fn reconcile_cleanup(&self) -> usize {
        self.shared
            .governor
            .remote
            .reconcile(Some(&self.shared.pending))
    }

    pub fn create_object_spill_file(
        &self,
        tag: &str,
    ) -> exn::Result<ObjectSpillFileWriter, IoError> {
        self.shared.check_active()?;
        let file_seq = self.shared.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let safe_tag: String = tag
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let file_prefix = format!("{}/{safe_tag}_{file_seq}", self.shared.prefix);
        self.shared.files_created.fetch_add(1, Ordering::Relaxed);
        self.shared.open_writers.fetch_add(1, Ordering::AcqRel);
        let spill_workspace = goose_vector::ContainerMemory::current().map(|b| b.spill_workspace());
        Ok(ObjectSpillFileWriter {
            shared: Arc::clone(&self.shared),
            file_prefix,
            next_seg_seq: 0,
            segments: Vec::new(),
            staging: Vec::new(),
            staging_reserved_workspace: 0,
            staging_reserved_quota: 0,
            spill_workspace,
            frame_scratch: Vec::new(),
            index: Vec::new(),
            index_chunks_bytes: 0,
            uncompressed_bytes: 0,
            compressed_bytes: 0,
            failed: None,
        })
    }
}

impl SpillRuntime for ObjectStoreSpillRuntime {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        Ok(Box::new(self.create_object_spill_file(tag)?))
    }

    fn bytes_spilled(&self) -> u64 {
        self.shared.bytes_spilled.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.shared.files_created.load(Ordering::Relaxed)
    }

    fn live_bytes(&self) -> u64 {
        self.shared.live_bytes.load(Ordering::Relaxed)
    }
}

struct SealedRemoteSegment {
    shared: Arc<ObjectSpillShared>,
    key: String,
    length: u64,
}

impl Drop for SealedRemoteSegment {
    fn drop(&mut self) {
        sub_saturating(&self.shared.live_bytes, self.length);
        self.shared.account.release_remote_live(self.length);
        self.shared
            .delete_or_defer(std::mem::take(&mut self.key), self.length);
    }
}

#[derive(Debug, Clone)]
struct RemoteBatchEntry {
    segment_idx: usize,
    batch: BatchIndex,
}

/// Sequential writer compressing [`goose_vector::GooseFrame`] batches and flushing bounded
/// immutable multipart segments to object storage.
pub struct ObjectSpillFileWriter {
    shared: Arc<ObjectSpillShared>,
    file_prefix: String,
    next_seg_seq: u64,
    segments: Vec<Arc<SealedRemoteSegment>>,
    staging: Vec<u8>,
    staging_reserved_workspace: usize,
    staging_reserved_quota: u64,
    spill_workspace: Option<Arc<SpillWorkspace>>,
    frame_scratch: Vec<u8>,
    index: Vec<RemoteBatchEntry>,
    index_chunks_bytes: usize,
    uncompressed_bytes: u64,
    compressed_bytes: u64,
    failed: Option<IoError>,
}

impl ObjectSpillFileWriter {
    pub(crate) fn num_batches(&self) -> usize {
        self.index.len()
    }

    pub fn uncompressed_bytes(&self) -> u64 {
        self.uncompressed_bytes
    }

    pub fn compressed_bytes(&self) -> u64 {
        self.compressed_bytes
    }

    pub fn finish_object(mut self) -> exn::Result<ObjectSpillFileReader, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;
        if !self.staging.is_empty() {
            self.flush_staging()?;
        }
        let segments = std::mem::take(&mut self.segments);
        let index = std::mem::take(&mut self.index);
        Ok(ObjectSpillFileReader { segments, index })
    }

    fn next_segment_key(&mut self) -> String {
        let seq = self.next_seg_seq;
        self.next_seg_seq += 1;
        format!("{}/seg_{seq}.gsf", self.file_prefix)
    }

    fn upload_bytes_as_segment(
        &mut self,
        payload: Vec<u8>,
        quota_reserved: u64,
    ) -> exn::Result<usize, IoError> {
        let total_len = payload.len() as u64;
        let key = self.next_segment_key();
        let part_bytes = self.shared.budget.policy.part_bytes;
        let max_retries = self.shared.budget.policy.max_part_retries;

        let _scan = self
            .shared
            .account
            .upload_budget(self.shared.cancelled.clone())
            .enter();
        let result: exn::Result<(), IoError> = (|| {
            let _permit = self.shared.budget.acquire_upload(&self.shared)?;
            let _workspace_guard = self.shared.budget.track_transient_workspace(payload.len());
            self.shared.check_active()?;
            let mut upload = self.shared.backend.start_upload(&key, part_bytes)?;
            let raw = Bytes::from(payload);
            let mut offset = 0usize;
            while offset < raw.len() {
                if let Err(err) = self.shared.check_active() {
                    upload.abort();
                    self.shared
                        .budget
                        .aborted_uploads
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                let end = offset.saturating_add(part_bytes).min(raw.len());
                let part = raw.slice(offset..end);
                let mut attempts = 0usize;
                loop {
                    match upload.write_part(part.clone()) {
                        Ok(()) => break,
                        Err(err) => {
                            if is_retryable_part_error(&err)
                                && attempts < max_retries
                                && self.shared.check_active().is_ok()
                            {
                                attempts += 1;
                                continue;
                            }
                            upload.abort();
                            self.shared
                                .budget
                                .aborted_uploads
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(err);
                        }
                    }
                }
                offset = end;
            }
            if let Err(err) = self.shared.check_active() {
                upload.abort();
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
            if !self.shared.governor.reserve_remote_segment() {
                upload.abort();
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                exn::bail!(IoError::new(
                    ErrorCode::QuotaExceeded,
                    "Remote spill cleanup capacity exhausted"
                ));
            }
            if let Err(err) = upload.complete() {
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                // A lost completion acknowledgement may still have published the object.
                self.shared.account.defer_remote_cleanup(total_len);
                self.shared.delete_or_defer(key.clone(), total_len);
                return Err(err);
            }
            Ok(())
        })();

        if let Err(err) = result {
            self.shared.account.release_remote_pending(quota_reserved);
            self.failed = Some((*err).clone());
            return Err(err);
        }

        self.shared.account.commit_remote(quota_reserved, total_len);
        self.shared
            .live_bytes
            .fetch_add(total_len, Ordering::Relaxed);
        self.shared
            .budget
            .uploaded_segments
            .fetch_add(1, Ordering::Relaxed);
        let seg_idx = self.segments.len();
        self.segments.push(Arc::new(SealedRemoteSegment {
            shared: Arc::clone(&self.shared),
            key,
            length: total_len,
        }));
        self.shared.check_active()?;
        Ok(seg_idx)
    }

    fn flush_staging(&mut self) -> exn::Result<usize, IoError> {
        let payload = std::mem::take(&mut self.staging);
        let reserved_ws = std::mem::take(&mut self.staging_reserved_workspace);
        let reserved_quota = std::mem::take(&mut self.staging_reserved_quota);
        self.shared.budget.release_workspace(reserved_ws);
        self.upload_bytes_as_segment(payload, reserved_quota)
    }

    /// Ensures space for a contiguous batch of `total_bytes` inside either the current
    /// staging segment or a freshly flushed segment, returning `(segment_idx, start_offset)`.
    fn stage_or_upload_blocks(
        &mut self,
        blocks: Vec<(Vec<u8>, u32, u32)>,
    ) -> exn::Result<(usize, Vec<ChunkIndex>), IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;

        let total_len: usize = blocks.iter().map(|(b, _, _)| b.len()).sum();
        let total_len_u64 = total_len as u64;
        self.shared.account.reserve_remote(total_len_u64)?;

        let open_writers = self.shared.open_writers.load(Ordering::Acquire);
        let can_stage = self
            .shared
            .budget
            .try_reserve_staging(total_len, open_writers);

        if can_stage
            && self.staging.len().saturating_add(total_len) <= self.shared.budget.policy.part_bytes
        {
            let seg_idx = self.segments.len();
            let chunks = append_staged_blocks(&mut self.staging, blocks).inspect_err(|_| {
                self.shared.account.release_remote_pending(total_len_u64);
                self.shared.budget.release_workspace(total_len);
            })?;
            self.staging_reserved_workspace =
                self.staging_reserved_workspace.saturating_add(total_len);
            self.staging_reserved_quota = self.staging_reserved_quota.saturating_add(total_len_u64);
            if self.staging.len() >= self.shared.budget.policy.part_bytes {
                self.flush_staging()?;
            }
            return Ok((seg_idx, chunks));
        }

        if can_stage {
            // We reserved staging workspace for `total_len`, but staging + total_len exceeds
            // one segment target -> release the temporary staging reservation before flushing.
            self.shared.budget.release_workspace(total_len);
        }

        // Flush existing staging first (if non-empty) so segment indices remain monotonic.
        if !self.staging.is_empty()
            && let Err(err) = self.flush_staging()
        {
            self.shared.account.release_remote_pending(total_len_u64);
            return Err(err);
        }

        // Now either stage in the fresh empty buffer if it fits within budget, or upload directly
        // as an immutable segment without retaining staging workspace across idle writers.
        if total_len < self.shared.budget.policy.part_bytes
            && self
                .shared
                .budget
                .try_reserve_staging(total_len, open_writers)
        {
            let seg_idx = self.segments.len();
            let chunks = append_staged_blocks(&mut self.staging, blocks).inspect_err(|_| {
                self.shared.account.release_remote_pending(total_len_u64);
                self.shared.budget.release_workspace(total_len);
            })?;
            self.staging_reserved_workspace = total_len;
            self.staging_reserved_quota = total_len_u64;
            return Ok((seg_idx, chunks));
        }

        // Upload directly as a dedicated immutable segment (supports multi-part streaming!).
        let mut payload = Vec::with_capacity(total_len);
        let chunks = append_staged_blocks(&mut payload, blocks).inspect_err(|_| {
            self.shared.account.release_remote_pending(total_len_u64);
        })?;
        let seg_idx = self.upload_bytes_as_segment(payload, total_len_u64)?;
        Ok((seg_idx, chunks))
    }

    fn append(&mut self, batch: &RowVector, streaming: bool) -> exn::Result<u64, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;

        let mut all_blocks: Vec<(Vec<u8>, u32, u32)> = Vec::new();
        let mut batch_spans: Vec<(usize, usize, usize)> = Vec::new();
        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        let res = {
            let mut emit_block = |compressed: &[u8], uncompressed_len: u32, crc32: u32| {
                let comp_len = u32::try_from(compressed.len())
                    .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
                all_blocks.push((compressed.to_vec(), uncompressed_len, crc32));
                Ok(ChunkIndex {
                    file_offset: 0,
                    compressed_len: comp_len,
                    uncompressed_len,
                    crc32,
                })
            };
            let mut finish_batch = |rows: usize,
                                    total_uncompressed: usize,
                                    chunks: Vec<ChunkIndex>,
                                    _compressed: u64,
                                    _is_lz4: bool| {
                batch_spans.push((rows, total_uncompressed, chunks.len()));
            };
            codec::encode_row_batch_with_workspace(
                batch,
                streaming,
                codec::CompressionMode::ForceLz4,
                &mut frame_scratch,
                self.spill_workspace.as_ref(),
                &mut emit_block,
                &mut finish_batch,
            )
        };
        self.frame_scratch = frame_scratch;
        res?;

        let mut blocks_iter = all_blocks.into_iter();
        let mut total_written = 0u64;
        for (rows, total_uncompressed, block_count) in batch_spans {
            let blocks: Vec<_> = blocks_iter.by_ref().take(block_count).collect();
            let batch_compressed: u64 = blocks.iter().map(|(b, _, _)| b.len() as u64).sum();
            let (seg_idx, chunks) = self.stage_or_upload_blocks(blocks)?;
            self.uncompressed_bytes = self
                .uncompressed_bytes
                .saturating_add(total_uncompressed as u64);
            self.compressed_bytes = self.compressed_bytes.saturating_add(batch_compressed);
            goose_vector::ScanByteBudget::current().observe_spill(batch_compressed);
            self.shared
                .bytes_spilled
                .fetch_add(batch_compressed, Ordering::Relaxed);
            self.index_chunks_bytes = self
                .index_chunks_bytes
                .saturating_add(chunks.capacity() * size_of::<ChunkIndex>());
            self.index.push(RemoteBatchEntry {
                segment_idx: seg_idx,
                batch: BatchIndex::Rows {
                    rows,
                    total_uncompressed_len: total_uncompressed,
                    chunks,
                },
            });
            total_written = total_written.saturating_add(batch_compressed);
        }
        Ok(total_written)
    }
}

impl Drop for ObjectSpillFileWriter {
    fn drop(&mut self) {
        self.shared.open_writers.fetch_sub(1, Ordering::AcqRel);
        if self.staging_reserved_workspace != 0 {
            self.shared
                .budget
                .release_workspace(self.staging_reserved_workspace);
            self.staging_reserved_workspace = 0;
        }
        if self.staging_reserved_quota != 0 {
            self.shared
                .account
                .release_remote_pending(self.staging_reserved_quota);
            self.staging_reserved_quota = 0;
        }
        // Dropping `self.segments` automatically deletes any sealed segments belonging to an
        // aborted writer (and is empty after `finish_object` moves ownership to the reader).
    }
}

impl SpillFileWriter for ObjectSpillFileWriter {
    fn retained_bytes(&self) -> usize {
        self.staging
            .capacity()
            .saturating_add(self.frame_scratch.capacity())
            .saturating_add(self.index.capacity() * size_of::<RemoteBatchEntry>())
            .saturating_add(self.index_chunks_bytes)
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, false)
    }

    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, true)
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill chunk exceeds u32::MAX"))?;
        let crc = crc32fast::hash(bytes);
        let (seg_idx, mut chunks) =
            self.stage_or_upload_blocks(vec![(bytes.to_vec(), len, crc)])?;
        let block = chunks.pop().expect("single wire chunk");
        self.index.push(RemoteBatchEntry {
            segment_idx: seg_idx,
            batch: BatchIndex::Wire(block),
        });
        let written = u64::from(len);
        self.compressed_bytes = self.compressed_bytes.saturating_add(written);
        self.uncompressed_bytes = self.uncompressed_bytes.saturating_add(written);
        goose_vector::ScanByteBudget::current().observe_spill(written);
        self.shared
            .bytes_spilled
            .fetch_add(written, Ordering::Relaxed);
        Ok(written)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new((*self).finish_object()?))
    }
}

/// Thread-safe random-access spill reader over immutable remote segment objects.
pub struct ObjectSpillFileReader {
    segments: Vec<Arc<SealedRemoteSegment>>,
    index: Vec<RemoteBatchEntry>,
}

impl ObjectSpillFileReader {
    pub fn segment_keys(&self) -> Vec<&str> {
        self.segments.iter().map(|s| s.key.as_str()).collect()
    }

    fn read_exact_range(
        segment: &SealedRemoteSegment,
        offset: u64,
        len: usize,
    ) -> exn::Result<Bytes, IoError> {
        segment.shared.check_active()?;
        let data = {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            segment
                .shared
                .backend
                .read_range(&segment.key, offset, len)?
        };
        if data.len() != len {
            exn::bail!(IoError::data_corruption(format!(
                "Truncated remote spill range for '{}' at offset {offset}: expected {len} bytes, got {}",
                crate::redact_uri(&segment.key),
                data.len()
            )));
        }
        Ok(data)
    }
}

impl SpillFileReader for ObjectSpillFileReader {
    fn num_batches(&self) -> usize {
        self.index.len()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.index.get(idx)?.batch.batch_rows()
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.batch.decoded_batch_bytes())
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.batch.read_working_bytes())
    }

    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let BatchIndex::Wire(block) = entry.batch else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let segment = self
            .segments
            .get(entry.segment_idx)
            .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
        let data =
            Self::read_exact_range(segment, block.file_offset, block.uncompressed_len as usize)?;
        codec::verify_wire_chunk(&data, block.crc32)?;
        Ok(data.to_vec())
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        if indices.len() <= 1 {
            return indices
                .iter()
                .map(|&idx| {
                    let bytes = self.read_wire_chunk(idx)?;
                    let len = bytes.len();
                    Ok(WireChunkSpan {
                        bytes,
                        ranges: std::iter::once(0..len).collect(),
                    })
                })
                .collect();
        }
        let mut items = Vec::with_capacity(indices.len());
        for &idx in indices {
            let Some(entry) = self.index.get(idx) else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            let BatchIndex::Wire(block) = entry.batch else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            items.push((entry.segment_idx, block));
        }

        codec::read_coalesced_wire_chunks(
            &items,
            REMOTE_COALESCE_MAX_GAP_BYTES,
            REMOTE_COALESCE_MAX_SPAN_BYTES,
            |seg_idx, span_start, span_len| {
                let segment = self
                    .segments
                    .get(seg_idx)
                    .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
                Ok(Self::read_exact_range(segment, span_start, span_len)?.to_vec())
            },
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption(format!(
                "Spill batch index {idx} out of bounds (len {})",
                self.index.len()
            )));
        };
        let BatchIndex::Rows {
            total_uncompressed_len,
            chunks,
            ..
        } = &entry.batch
        else {
            exn::bail!(IoError::data_corruption("Expected a spilled batch"));
        };
        let segment = self
            .segments
            .get(entry.segment_idx)
            .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
        codec::decode_row_batch(
            crate::redact_uri(&segment.key),
            *total_uncompressed_len,
            chunks,
            |offset, dst| {
                let data = Self::read_exact_range(segment, offset, dst.len())?;
                dst.copy_from_slice(&data);
                Ok(())
            },
        )
    }
}

fn append_staged_blocks(
    dst: &mut Vec<u8>,
    blocks: Vec<(Vec<u8>, u32, u32)>,
) -> exn::Result<Vec<ChunkIndex>, IoError> {
    let mut chunks = Vec::with_capacity(blocks.len());
    for (bytes, uncompressed_len, crc32) in blocks {
        let offset = dst.len() as u64;
        let comp_len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
        dst.extend_from_slice(&bytes);
        chunks.push(ChunkIndex {
            file_offset: offset,
            compressed_len: comp_len,
            uncompressed_len,
            crc32,
        });
    }
    Ok(chunks)
}

fn is_retryable_part_error(err: &IoError) -> bool {
    matches!(err.code, ErrorCode::Transport | ErrorCode::Timeout)
}

fn sub_saturating(counter: &AtomicU64, delta: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}
