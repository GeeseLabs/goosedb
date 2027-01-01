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

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::ops::Bound::Excluded;
use std::ops::Bound::Unbounded;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::OpenDalObjectStore;
use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::ControlError;
use crate::jobs::JobRecord;
use crate::jobs::JobState;

pub trait JobStore: Send + Sync {
    fn create(&self, job: &JobRecord) -> exn::Result<(), ControlError>;
    fn update(&self, job: &JobRecord) -> exn::Result<(), ControlError>;
    fn get(&self, id: &str) -> Option<JobRecord>;
    fn contains(&self, id: &str) -> bool {
        self.get(id).is_some()
    }
    fn list(&self, state: Option<JobState>, limit: usize) -> Vec<JobRecord>;
    /// The total includes matching records on both sides of the cursor.
    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
        include_internal: bool,
    ) -> (Vec<JobRecord>, usize) {
        let mut rows = self.list(state, usize::MAX);
        rows.retain(|r| {
            (include_internal || !r.ephemeral)
                && tenant.is_none_or(|id| id == r.tenant_id)
                && subject.is_none_or(|id| id == r.owner_subject)
        });
        let total = rows.len();
        if let Some(cursor) = cursor {
            rows.retain(|r| r.job_id.as_str() < cursor);
        }
        rows.truncate(limit);
        (rows, total)
    }
    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        self.list(None, usize::MAX).into_iter().find(|r| {
            r.tenant_id == tenant
                && r.owner_subject == subject
                && r.idempotency_key.as_deref() == Some(key)
        })
    }
    fn find_for_tenant(&self, tenant: &str, key: &str) -> Option<JobRecord> {
        self.list(None, usize::MAX)
            .into_iter()
            .find(|j| j.tenant_id == tenant && j.idempotency_key.as_deref() == Some(key))
    }
    fn adopt_host_capacity(&self, _max_terminal_history: usize) {}
}

type Index = BTreeMap<String, JobRecord>;
fn list(index: &Index, state: Option<JobState>, limit: usize) -> Vec<JobRecord> {
    index
        .values()
        .rev()
        .filter(|j| state.is_none_or(|s| j.state == s))
        .take(limit)
        .cloned()
        .collect()
}
fn keyed(index: &Index, tenant: &str, subject: Option<&str>, key: &str) -> Option<JobRecord> {
    index
        .values()
        .filter(|j| {
            j.tenant_id == tenant
                && subject.is_none_or(|s| s == j.owner_subject)
                && j.idempotency_key.as_deref() == Some(key)
        })
        // Old attempts remain addressable by ID. Prefer a binding that cannot be replaced.
        .max_by_key(|j| (!j.can_rebind(), &j.job_id))
        .cloned()
}
fn check(index: &Index, job: &JobRecord, create: bool) -> exn::Result<(), ControlError> {
    if index.contains_key(&job.job_id) == create {
        return Err(exn::Exn::new(ControlError::cas_conflict("Job ID conflict")));
    }
    if create
        && let Some(prior) = job
            .idempotency_key
            .as_deref()
            .and_then(|k| keyed(index, &job.tenant_id, Some(&job.owner_subject), k))
    {
        if !crate::jobs::payload_hashes_compatible(
            prior.payload_hash.as_deref(),
            job.payload_hash.as_deref(),
        ) {
            return Err(ControlError::conflict(crate::jobs::IDEMPOTENCY_MISMATCH).into());
        }
        if !prior.can_rebind() {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "Job idempotency key already exists",
            )));
        }
    }
    Ok(())
}

const MAX_EPHEMERAL_HISTORY: usize = 64;

#[derive(Default)]
struct MemoryJobs {
    rows: Index,
    completed: VecDeque<String>,
    completed_ephemeral: VecDeque<String>,
}

pub struct MemoryJobStore {
    jobs: Mutex<MemoryJobs>,
    max_terminal_history: AtomicUsize,
    auto_scale: bool,
}
impl MemoryJobStore {
    /// JobManager limits active jobs. Retain completed jobs in publication order.
    pub fn new(max_terminal_history: usize) -> Self {
        Self {
            jobs: Mutex::default(),
            max_terminal_history: AtomicUsize::new(max_terminal_history.max(1)),
            auto_scale: false,
        }
    }

    pub(crate) fn auto_scaled(initial_history: usize) -> Self {
        Self {
            jobs: Mutex::default(),
            max_terminal_history: AtomicUsize::new(initial_history.max(1)),
            auto_scale: true,
        }
    }

    fn put(&self, job: &JobRecord, create: bool) -> exn::Result<(), ControlError> {
        let mut jobs = self.jobs.lock();
        check(&jobs.rows, job, create)?;
        let prior = jobs.rows.insert(job.job_id.clone(), job.clone());
        let was_evictable = prior.is_some_and(|r| r.state.terminal() && !r.publication_uncertain);
        let is_evictable = job.state.terminal() && !job.publication_uncertain;
        let max_terminal = self.max_terminal_history.load(Ordering::Relaxed);
        let (queue, max_history) = if job.ephemeral {
            (
                &mut jobs.completed_ephemeral,
                max_terminal.min(MAX_EPHEMERAL_HISTORY),
            )
        } else {
            (&mut jobs.completed, max_terminal)
        };
        if is_evictable && !was_evictable {
            queue.push_back(job.job_id.clone());
            if queue.len() > max_history {
                let oldest = queue.pop_front().expect("history exceeded limit");
                jobs.rows.remove(&oldest);
            }
        } else if was_evictable && !is_evictable {
            queue.retain(|id| id != &job.job_id);
        }
        Ok(())
    }
}
impl JobStore for MemoryJobStore {
    fn adopt_host_capacity(&self, max_terminal_history: usize) {
        if self.auto_scale {
            self.max_terminal_history
                .store(max_terminal_history.max(1), Ordering::Relaxed);
        }
    }

    fn create(&self, j: &JobRecord) -> exn::Result<(), ControlError> {
        self.put(j, true)
    }
    fn update(&self, j: &JobRecord) -> exn::Result<(), ControlError> {
        self.put(j, false)
    }
    fn get(&self, id: &str) -> Option<JobRecord> {
        self.jobs.lock().rows.get(id).cloned()
    }
    fn contains(&self, id: &str) -> bool {
        self.jobs.lock().rows.contains_key(id)
    }
    fn list(&self, s: Option<JobState>, n: usize) -> Vec<JobRecord> {
        list(&self.jobs.lock().rows, s, n)
    }
    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
        include_internal: bool,
    ) -> (Vec<JobRecord>, usize) {
        let index = &self.jobs.lock().rows;
        let matches = |job: &&JobRecord| {
            (include_internal || !job.ephemeral)
                && tenant.is_none_or(|id| id == job.tenant_id)
                && subject.is_none_or(|id| id == job.owner_subject)
                && state.is_none_or(|s| s == job.state)
        };
        let total = if include_internal && state.is_none() && tenant.is_none() && subject.is_none()
        {
            index.len()
        } else {
            index.values().filter(matches).count()
        };
        let rows = index
            .range::<str, _>((Unbounded, cursor.map_or(Unbounded, Excluded)))
            .rev()
            .map(|(_, job)| job)
            .filter(matches)
            .take(limit)
            .cloned()
            .collect();
        (rows, total)
    }
    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        keyed(&self.jobs.lock().rows, tenant, Some(subject), key)
    }
    fn find_for_tenant(&self, tenant: &str, key: &str) -> Option<JobRecord> {
        keyed(&self.jobs.lock().rows, tenant, None, key)
    }
}

pub(crate) struct ObjectStoreJobStore {
    pub coordinator_id: String,
    pub hot: Arc<dyn JobStore>,
    pub remote: Arc<OpenDalObjectStore>,
    pub lease: Arc<crate::jobs::lease::StateLease>,
    pub results: Arc<crate::jobs::results::Results>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Binding {
    job_id: String,
    payload_hash: Option<String>,
}

struct BindingClaim {
    path: String,
    etag: String,
    prior: Option<bytes::Bytes>,
}

const INTERRUPTED: &str = "Coordinator restarted before job completed";

impl ObjectStoreJobStore {
    fn root(&self) -> &str {
        self.remote.root_uri().expect("state root")
    }

    fn binding(&self, tenant: &str, subject: &str, key: &str) -> String {
        let mut hash = blake3::Hasher::new();
        for part in [tenant, subject, key] {
            hash.update(&(part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        format!(
            "{}/idempotency/{}.json",
            self.root(),
            hash.finalize().to_hex()
        )
    }

    fn job_path(&self, id: &str) -> String {
        format!("{}/jobs/{id}.json", self.root())
    }

    // Only a confirmed missing object permits recovery of a dangling binding.
    fn read<T: serde::de::DeserializeOwned>(
        &self,
        path: String,
    ) -> exn::Result<Option<T>, ControlError> {
        let store = self.remote.clone();
        match goose_io::run_io_on(
            &self.remote.host,
            async move { store.read_all(&path).await },
        ) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                ControlError::internal(format!("Invalid coordinator state: {e}")).into()
            }),
            Err(e) if e.code == ErrorCode::TableNotFound => Ok(None),
            Err(e) => Err(ControlError::from_io(e)),
        }
    }

    fn read_job(&self, id: &str) -> exn::Result<Option<JobRecord>, ControlError> {
        let mut record = self.read::<JobRecord>(self.job_path(id))?;
        // Older coordinators persisted only the transport code and recovery message.
        if let Some(job) = &mut record
            && job.state == JobState::Failed
            && job.error_code.as_deref() == Some(ErrorCode::Transport.as_str())
            && job.error.as_deref() == Some(INTERRUPTED)
        {
            Self::mark_interrupted(job);
        }
        Ok(record)
    }

    fn claim_binding(&self, job: &JobRecord) -> exn::Result<Option<BindingClaim>, ControlError> {
        let Some(key) = &job.idempotency_key else {
            return Ok(None);
        };
        let path = self.binding(&job.tenant_id, &job.owner_subject, key);
        let bytes = serde_json::to_vec(&Binding {
            job_id: job.job_id.clone(),
            payload_hash: job.payload_hash.clone(),
        })
        .map_err(|e| ControlError::internal(e.to_string()))?;
        for _ in 0..2 {
            let store = self.remote.clone();
            let key = path.clone();
            let previous = goose_io::run_io_on(&self.remote.host, async move {
                store.read_with_etag(&key).await
            })
            .map_err(ControlError::from_io)?;
            let (expected, prior) = if let Some((etag, data)) = previous {
                let binding: Binding = serde_json::from_slice(&data)
                    .map_err(|e| ControlError::internal(format!("Invalid job binding: {e}")))?;
                if !crate::jobs::is_valid_job_id(&binding.job_id) {
                    exn::bail!(ControlError::internal("Invalid bound job ID"));
                }
                let prior = self.read_job(&binding.job_id)?;
                if !crate::jobs::payload_hashes_compatible(
                    binding.payload_hash.as_deref(),
                    job.payload_hash.as_deref(),
                ) && prior.as_ref().is_some_and(|p| {
                    p.job_id == binding.job_id
                        && p.tenant_id == job.tenant_id
                        && p.owner_subject == job.owner_subject
                        && p.idempotency_key == job.idempotency_key
                }) {
                    return Err(ControlError::conflict(crate::jobs::IDEMPOTENCY_MISMATCH).into());
                }
                if !prior.is_some_and(|prior| {
                    prior.job_id == binding.job_id
                        && prior.tenant_id == job.tenant_id
                        && prior.owner_subject == job.owner_subject
                        && prior.idempotency_key == job.idempotency_key
                        && crate::jobs::payload_hashes_compatible(
                            prior.payload_hash.as_deref(),
                            binding.payload_hash.as_deref(),
                        )
                        && crate::jobs::payload_hashes_compatible(
                            binding.payload_hash.as_deref(),
                            job.payload_hash.as_deref(),
                        )
                        && prior.can_rebind()
                }) {
                    break;
                }
                (Some(etag), Some(data))
            } else {
                (None, None)
            };
            if let Some(etag) = self.write(&path, expected, bytes.clone())? {
                return Ok(Some(BindingClaim { path, etag, prior }));
            }
        }
        Err(ControlError::cas_conflict("Job idempotency key already exists").into())
    }

    fn write(
        &self,
        path: &str,
        expected: Option<String>,
        bytes: Vec<u8>,
    ) -> exn::Result<Option<String>, ControlError> {
        self.lease.ensure_held()?;
        let path = path.to_owned();
        let store = self.remote.clone();
        goose_io::run_io_on(&self.remote.host, async move {
            match expected {
                Some(etag) => {
                    store
                        .write_if_match_returning_etag(&path, &etag, bytes)
                        .await
                }
                None => store.write_if_not_exists_returning_etag(&path, bytes).await,
            }
        })
        .map_err(ControlError::from_io)
    }

    // Recovery and completion race for the same unfinished version. A terminal
    // record is immutable, including when the first PUT lost its acknowledgement.
    fn publish(&self, job: &JobRecord) -> exn::Result<Option<JobRecord>, ControlError> {
        let path = self.job_path(&job.job_id);
        let store = self.remote.clone();
        let key = path.clone();
        let current = goose_io::run_io_on(&self.remote.host, async move {
            store.read_with_etag(&key).await
        })
        .map_err(ControlError::from_io)?;
        let expected = if let Some((etag, data)) = current {
            let saved: JobRecord =
                serde_json::from_slice(&data).map_err(|e| ControlError::internal(e.to_string()))?;
            if saved.job_id != job.job_id {
                exn::bail!(ControlError::internal("Mismatched job ID"));
            }
            if saved.state.terminal() {
                return Ok(Some(saved));
            }
            Some(etag)
        } else {
            None
        };
        let bytes = serde_json::to_vec(job).map_err(|e| ControlError::internal(e.to_string()))?;
        if self.write(&path, expected, bytes)?.is_some() {
            return Ok(None);
        }
        let winner = self
            .read_job(&job.job_id)?
            .filter(|r| r.job_id == job.job_id && r.state.terminal())
            .ok_or_else(|| ControlError::cas_conflict("Concurrent job update"))?;
        Ok(Some(winner))
    }

    fn discard(&self, path: String) {
        if self.lease.is_lost() {
            return;
        }
        let store = self.remote.clone();
        if let Err(e) = goose_io::run_io_on(&self.remote.host, async move {
            store.delete_object(&path).await
        }) {
            log::warn!("Cannot remove unclaimed coordinator state: {e}");
        }
    }

    fn mark_interrupted(job: &mut JobRecord) {
        job.recovered_interrupted = true;
        if let Some(detail) = &mut job.error_detail {
            detail.retryable = false;
        }
    }

    fn interrupted(&self, mut job: JobRecord) -> JobRecord {
        job.result_uri = None;
        job.state_id
            .get_or_insert_with(|| self.lease.state_id().to_owned());
        job.finish_with_error(
            &self.lease.global,
            &ControlError::new(ErrorCode::Transport, INTERRUPTED),
            None,
        );
        Self::mark_interrupted(&mut job);
        match self.publish(&job) {
            Ok(Some(winner)) => return winner,
            Ok(None) => {}
            Err(e) => log::warn!("Cannot persist recovered job: {e}"),
        }
        job
    }

    fn reconcile_uncertain(&self, mut job: JobRecord) -> JobRecord {
        let mut clean = job.clone();
        clean.publication_uncertain = false;
        clean.result_uri = None;
        let _cleanup = goose_vector::QueryDeadline::default().replace();
        match self.publish(&clean) {
            Ok(Some(winner)) => {
                let _ = self.hot.update(&winner);
                winner
            }
            Ok(None) => {
                self.results.discard(&clean.job_id);
                let _ = self.hot.update(&clean);
                clean
            }
            Err(e) => {
                log::warn!("Cannot reconcile uncertain job publication: {e}");
                job.publication_uncertain = true;
                job
            }
        }
    }

    /// Unfinished records belong to an earlier coordinator (`epoch < first_epoch`),
    /// this coordinator (`first_epoch <= epoch <= held.epoch`), or a newer
    /// successor coordinator (`epoch > held.epoch`).
    fn load(&self, id: &str, missing: impl FnOnce() -> Option<JobRecord>) -> Option<JobRecord> {
        if let Some(job) = self.hot.get(id) {
            return Some(if job.publication_uncertain {
                self.reconcile_uncertain(job)
            } else {
                job
            });
        }
        if !crate::jobs::is_valid_job_id(id) {
            return None;
        }
        let job = match self.read_job(id) {
            Ok(Some(job)) if job.job_id != id => return None,
            Ok(Some(job)) if job.state.terminal() => job,
            Ok(Some(job)) => match crate::jobs::job_epoch(&job.job_id) {
                Some(epoch) if epoch < self.lease.first_epoch() => self.interrupted(job),
                // Our initial PUT may be visible before the claim or hot insertion.
                Some(epoch) if self.lease.issued(epoch) => return self.hot.get(id),
                // A newer coordinator holds the lease and owns this live job; mark
                // our lease lost and return it without persisting a bogus INTERRUPTED
                // state or caching a non-terminal remote record in `self.hot`.
                Some(_) => {
                    self.lease.mark_lost();
                    return Some(job);
                }
                None if job.coordinator_id == self.coordinator_id => return self.hot.get(id),
                None => self.interrupted(job),
            },
            Ok(None) => {
                let missing_job = missing()?;
                match crate::jobs::job_epoch(&missing_job.job_id) {
                    Some(epoch) if epoch < self.lease.first_epoch() => {
                        self.interrupted(missing_job)
                    }
                    Some(epoch) if self.lease.issued(epoch) => return self.hot.get(id),
                    Some(_) => {
                        self.lease.mark_lost();
                        return Some(missing_job);
                    }
                    None => self.interrupted(missing_job),
                }
            }
            Err(e) => {
                log::warn!("Cannot read coordinator state: {e}");
                return None;
            }
        };
        let _ = self.hot.create(&job);
        Some(job)
    }
}

impl JobStore for ObjectStoreJobStore {
    fn create(&self, job: &JobRecord) -> exn::Result<(), ControlError> {
        // Ephemeral UI helper jobs stay strictly in the local hot cache and never persist to
        // durable object storage.
        if job.ephemeral {
            return self.hot.create(job);
        }
        // Even without a key, a successor must be able to find an in-flight job by ID.
        let bytes = serde_json::to_vec(job).map_err(|e| ControlError::internal(e.to_string()))?;
        if self
            .write(&self.job_path(&job.job_id), None, bytes)?
            .is_none()
        {
            exn::bail!(ControlError::cas_conflict("Job ID conflict"));
        }
        let binding = self
            .claim_binding(job)
            .inspect_err(|_| self.discard(self.job_path(&job.job_id)))?;
        let rollback = |binding: Option<BindingClaim>| {
            if !self.lease.is_lost() {
                if let Some(BindingClaim { path, etag, prior }) = binding {
                    if let Some(bytes) = prior {
                        if let Err(e) = self.write(&path, Some(etag), bytes.to_vec()) {
                            log::warn!("Cannot restore job binding: {e}");
                            return;
                        }
                    } else {
                        self.discard(path);
                    }
                }
                self.discard(self.job_path(&job.job_id));
            }
        };
        // A takeover during a slow PUT must fence dispatch and leave recovery to the new owner.
        // A transient lease-check error must still roll back the unpublished objects.
        if let Err(err) = self.lease.ensure_held() {
            rollback(binding);
            return Err(err);
        }
        self.hot.create(job).inspect_err(|_| rollback(binding))
    }

    fn update(&self, job: &JobRecord) -> exn::Result<(), ControlError> {
        if !job.state.terminal() {
            return self.hot.update(job);
        }
        if job.ephemeral {
            self.hot.update(job)?;
            self.results.prune_expired_files(&*self.hot);
            return Ok(());
        }
        let (winner, error) = match self.publish(job) {
            Ok(None) => return self.hot.update(job),
            Ok(Some(winner)) => (
                winner,
                ControlError::cas_conflict("Job already finished").into(),
            ),
            Err(e) => {
                let mut failed = job.clone();
                failed.result_uri = None;
                let error = if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                    let timeout = crate::jobs::StopReason::Timeout.error();
                    failed.finish_with_error(&self.lease.global, &timeout, None);
                    timeout.into()
                } else {
                    if job.state == JobState::Succeeded {
                        failed.finish_with_error(
                            &self.lease.global,
                            &ControlError::new(e.code, "Cannot persist job state"),
                            None,
                        );
                    }
                    e
                };
                // Read the durable winner outside the query deadline. If unfinished,
                // fence a delayed PUT with a conditional terminal write before cleanup.
                let _cleanup = goose_vector::QueryDeadline::default().replace();
                match self.publish(&failed) {
                    Ok(Some(winner)) => failed = winner,
                    Ok(None) => {}
                    Err(e) => {
                        failed.publication_uncertain = true;
                        log::warn!("Cannot reconcile job publication: {e}");
                    }
                }
                (failed, error)
            }
        };
        self.hot.update(&winner)?;
        if winner.same_result(job) {
            return Ok(());
        }
        Err(error)
    }

    fn get(&self, id: &str) -> Option<JobRecord> {
        self.load(id, || None)
    }

    fn contains(&self, id: &str) -> bool {
        self.hot.contains(id)
    }

    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        self.hot
            .find_for_owner(tenant, subject, key)
            .map(|j| {
                if j.publication_uncertain {
                    self.reconcile_uncertain(j)
                } else {
                    j
                }
            })
            .filter(|j| !j.can_rebind())
            .or_else(|| {
                let entry: Binding = self
                    .read(self.binding(tenant, subject, key))
                    .inspect_err(|e| log::warn!("Cannot read idempotency binding: {e}"))
                    .ok()??;
                self.load(&entry.job_id, || {
                    // Older claims can outlive their record. Preserve the original ID
                    // and hash to prevent an unverified second execution.
                    let mut job = JobRecord::new(
                        entry.job_id.clone(),
                        &crate::jobs::JobRequest::default(),
                        &self.lease.global,
                    );
                    job.coordinator_id = self.coordinator_id.clone();
                    job.state_id = Some(self.lease.state_id().to_owned());
                    job.tenant_id = tenant.into();
                    job.owner_subject = subject.into();
                    job.idempotency_key = Some(key.into());
                    job.payload_hash = entry.payload_hash.clone();
                    Some(job)
                })
                .filter(|j| {
                    j.tenant_id == tenant
                        && j.owner_subject == subject
                        && j.idempotency_key.as_deref() == Some(key)
                        && j.payload_hash == entry.payload_hash
                })
            })
    }

    fn list(&self, state: Option<JobState>, limit: usize) -> Vec<JobRecord> {
        self.hot.list(state, limit)
    }

    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
        include_internal: bool,
    ) -> (Vec<JobRecord>, usize) {
        self.hot
            .list_before(state, limit, tenant, subject, cursor, include_internal)
    }
}
