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

//! Bounded multipart upload concurrency permits, staging workspace caps, and deferred remote
//! cleanup reconciliation for [`crate::spill::object::ObjectStoreSpillRuntime`].

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::IoError;
use crate::spill::governor::QuerySpillAccount;
use crate::spill::object::ObjectSpillShared;
use crate::spill::object::RemoteSpillBackend;
use crate::spill::object::backend::CLEANUP_DEADLINE_MS;

/// Default multipart upload part size (`8 MiB`).
pub const DEFAULT_REMOTE_SPILL_PART_BYTES: usize = 8 * 1024 * 1024;
/// Fallback upload workspace when host memory capacity is unknown.
pub const DEFAULT_MAX_REMOTE_SPILL_WORKSPACE_BYTES: usize = 64 * 1024 * 1024;
/// Default bounded retry count for transient part-write transport failures.
pub const DEFAULT_MAX_PART_RETRIES: usize = 2;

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
        Self::for_host(&crate::object_store::default_host())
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
    pub(crate) limit: usize,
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

pub(crate) struct QueryUploadBudget {
    pub(crate) policy: SpillUploadPolicy,
    worker_slots: Arc<WorkerUploadSlots>,
    memory: Option<goose_vector::ContainerMemory>,
    state: Mutex<QueryUploadState>,
    cv: Condvar,
    pub(crate) waiting_uploads: AtomicUsize,
    pub(crate) uploaded_segments: AtomicU64,
    pub(crate) aborted_uploads: AtomicU64,
}

impl QueryUploadBudget {
    pub(crate) fn new(
        policy: SpillUploadPolicy,
        worker_slots: Arc<WorkerUploadSlots>,
        memory: Option<goose_vector::ContainerMemory>,
    ) -> Self {
        Self {
            policy: SpillUploadPolicy {
                part_bytes: policy.part_bytes.max(4096),
                max_worker_uploads: policy.max_worker_uploads.max(1),
                max_query_uploads: policy.max_query_uploads.max(1),
                max_workspace_bytes: policy.max_workspace_bytes.max(4096),
                max_part_retries: policy.max_part_retries,
            },
            worker_slots,
            memory,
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
        if let Some(container) = &self.memory {
            let cap = (container.effective_limit() / 4).max(64 << 10);
            self.policy.max_workspace_bytes.min(cap)
        } else {
            self.policy.max_workspace_bytes
        }
    }

    pub(crate) fn try_reserve_staging(&self, bytes: usize, open_writers: usize) -> bool {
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

    pub(crate) fn release_workspace(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut st = self.state.lock();
        st.current_workspace_bytes = st.current_workspace_bytes.saturating_sub(bytes);
    }

    pub(crate) fn track_transient_workspace(&self, bytes: usize) -> WorkspaceGuard<'_> {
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

    pub(crate) fn acquire_upload(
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

    pub(crate) fn stats(&self, pending_cleanup_objects: usize) -> SpillUploadStats {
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

pub(crate) struct WorkspaceGuard<'a> {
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

pub(crate) struct UploadPermit {
    _worker: WorkerSlotPermit,
    _query: QuerySlotPermit,
}

// Reserve cleanup capacity before publication. Even a prolonged outage cannot
// overflow the queue or force us to discard a key that still needs deletion.
const MAX_TRACKED_SEGMENTS: usize = 65_536;
const RECONCILE_BATCH: usize = 64;

pub(crate) struct PendingRemoteCleanup {
    pub(crate) backend: Arc<dyn RemoteSpillBackend>,
    pub(crate) account: Weak<QuerySpillAccount>,
    pub(crate) pending: Arc<AtomicUsize>,
    pub(crate) key: String,
    pub(crate) bytes: u64,
}

#[derive(Default)]
pub(crate) struct RemoteCleanupQueue {
    io_services: Option<Arc<crate::global::IoGlobalServices>>,
    tracked: AtomicUsize,
    pub(crate) queue: Mutex<VecDeque<PendingRemoteCleanup>>,
    draining: Mutex<()>,
}

impl RemoteCleanupQueue {
    pub(crate) fn for_host(host: &GlobalContext) -> Self {
        Self {
            io_services: Some(host.runtime_service()),
            tracked: AtomicUsize::new(0),
            queue: Mutex::new(VecDeque::new()),
            draining: Mutex::new(()),
        }
    }

    pub(crate) fn set_io_services(&mut self, services: Arc<crate::global::IoGlobalServices>) {
        self.io_services = Some(services);
    }

    fn on_io_thread(&self) -> bool {
        self.io_services
            .as_ref()
            .is_some_and(|services| services.is_io_runtime_thread())
    }

    pub(crate) fn reserve(&self) -> bool {
        self.tracked
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < MAX_TRACKED_SEGMENTS).then_some(n + 1)
            })
            .is_ok()
    }

    pub(crate) fn attempt(&self, item: PendingRemoteCleanup) -> bool {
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
        if self.tracked.load(Ordering::Acquire) == 0 || self.on_io_thread() {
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
