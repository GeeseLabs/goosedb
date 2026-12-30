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

mod auth;
#[cfg(feature = "test-utils")]
pub mod format;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod format;
mod id;
mod inputs;
mod lease;
#[cfg(feature = "test-utils")]
pub mod live;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod live;
mod params;
mod pool;
#[cfg(feature = "test-utils")]
pub mod results;
#[cfg(not(feature = "test-utils"))]
mod results;
mod runner;
mod scratch;
mod store;
mod types;
pub(crate) mod uploads;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use parking_lot::Mutex;
use parking_lot::RwLock;
use serde_json::Value;

pub use self::auth::AuthState;
pub use self::auth::Authenticator;
pub use self::auth::BearerToken;
pub use self::auth::ClusterTokens;
#[cfg(feature = "test-utils")]
pub use self::id::CROCKFORD_FOR_TEST;
pub use self::id::JobIdGenerator;
use self::id::encode_job_id;
pub use self::id::is_valid_job_id;
pub(crate) use self::id::job_epoch;
pub use self::id::new_job_id;
pub use self::id::new_job_id_for_host;
pub(crate) use self::id::resume_after;
pub use self::params::bind_params;
pub(crate) use self::pool::ControlPool;
use self::pool::QueryExecutionPool;
pub use self::results::PageError;
pub(crate) use self::results::ResultData;
use self::results::Results;
pub(crate) use self::results::logical_schema;
pub(crate) use self::results::lossless_value;
use self::runner::Active;
use self::runner::ActiveOutput;
use self::runner::DurableAttempt;
use self::runner::JobReservation;
use self::runner::StopReason;
use self::runner::ceiling;
pub use self::store::JobStore;
pub use self::store::MemoryJobStore;
pub use self::types::CHUNK_ROWS;
pub use self::types::DEFAULT_MAX_INPUT_BYTES;
pub use self::types::DEFAULT_MAX_INPUT_ROWS;
pub use self::types::FragmentAttemptDto;
pub(crate) use self::types::JobEnvelope;
pub use self::types::JobLimits;
pub use self::types::JobOptions;
pub use self::types::JobProgressDto;
pub use self::types::JobRecord;
pub use self::types::JobRequest;
pub use self::types::JobResultManifestDto;
pub use self::types::JobState;
pub use self::types::JobStoreTier;
pub(crate) use self::types::QueryInclude;
use self::types::ResultMode;
pub(crate) use self::types::SessionNamespace;
pub(crate) use self::types::SubmissionOptions;
pub use self::types::default_max_concurrent_jobs;
pub use self::types::default_max_input_bytes;
pub use self::types::default_max_input_bytes_for_host;
pub use self::types::default_max_queued_jobs;
pub(crate) use self::types::is_stream_result_mode;
pub(crate) use self::types::normalize_result_mode;
pub use self::uploads::StreamingSha256;
use crate::ControlError;
use crate::ControlPlane;

pub(crate) const IDEMPOTENCY_MISMATCH: &str = "Idempotency key already binds a different request";
pub(crate) const UNATTACHED: &str = "Result stream was not attached in time";
pub(crate) const CANCELLED: &str = "Job cancelled";

pub struct JobManager {
    global: RwLock<Arc<goose_ir::GlobalContext>>,
    ids: Arc<JobIdGenerator>,
    pub(crate) submitted_jobs: AtomicU64,
    pub(crate) rejected_jobs: AtomicU64,
    max_concurrent_jobs: usize,
    max_queued_jobs: usize,
    exec_pool: QueryExecutionPool,
    pub(crate) coordinator_id: String,
    pub store: Arc<dyn JobStore>,
    pub options: JobOptions,
    pub(crate) uploads: uploads::Uploads,
    results: Arc<Results>,
    lease: Option<Arc<lease::StateLease>>,
    // Only the local store may be accessed under active.
    hot: Arc<dyn JobStore>,
    active: Mutex<HashMap<String, Active>>,
    preflight_finished: parking_lot::Condvar,
    prune_in_flight: AtomicBool,
    last_prune_ms: AtomicU64,
}

fn runtime() -> tokio::runtime::Handle {
    tokio::runtime::Handle::try_current()
        .unwrap_or_else(|_| goose_io::io_runtime().handle().clone())
}

impl JobManager {
    pub fn in_memory(store: Arc<dyn JobStore>) -> Self {
        Self::in_memory_with_global(
            store,
            Arc::clone(goose_ir::GlobalContext::global()),
            Arc::default(),
        )
    }

    pub(crate) fn in_memory_with_global(
        store: Arc<dyn JobStore>,
        global: Arc<goose_ir::GlobalContext>,
        ids: Arc<JobIdGenerator>,
    ) -> Self {
        let options = JobOptions::for_host(&global);
        let results = Results::memory(
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        );
        Self::with_results(
            global,
            ids,
            store,
            options,
            results,
            uploads::Uploads::default(),
            goose_io::new_run_id(),
            None,
        )
    }

    pub fn new(store: Arc<dyn JobStore>, options: JobOptions) -> exn::Result<Self, ControlError> {
        Self::new_with_global(
            store,
            options,
            Arc::clone(goose_ir::GlobalContext::global()),
            Arc::default(),
        )
    }

    pub(crate) fn new_with_global(
        store: Arc<dyn JobStore>,
        options: JobOptions,
        global: Arc<goose_ir::GlobalContext>,
        ids: Arc<JobIdGenerator>,
    ) -> exn::Result<Self, ControlError> {
        let tier = options.job_store_tier;
        JobStoreTier::resolve(
            tier.as_str(),
            options.scratch_dir.as_deref(),
            options.state_uri.as_deref(),
        )
        .map_err(ControlError::invalid_sql)?;
        let mut results = Results::new(
            options
                .scratch_dir
                .as_deref()
                .filter(|_| tier == JobStoreTier::Scratch),
            options.max_inline_result_bytes,
            options.max_cached_result_bytes,
        )?;
        let uploads = uploads::Uploads::new(
            options
                .scratch_dir
                .as_deref()
                .filter(|_| tier != JobStoreTier::ObjectStore),
        )?;
        let coordinator_id = goose_io::new_run_id();
        let mut lease = None;
        if tier == JobStoreTier::ObjectStore {
            let root = options
                .state_uri
                .as_deref()
                .expect("validated state URI")
                .trim_end_matches('/');
            let remote = Arc::new(
                goose_io::OpenDalObjectStore::from_uri(
                    root,
                    options.state_credentials.clone().unwrap_or_default(),
                )
                .map_err(ControlError::from_io)?,
            );
            let held = lease::StateLease::acquire(
                Arc::clone(&global),
                remote.clone(),
                root,
                coordinator_id.clone(),
            )?;
            held.watch(options.lease_check_interval);
            lease = Some(held);
            results.remote = Some(remote);
            results.lease = lease.clone();
        }
        Ok(Self::with_results(
            global,
            ids,
            store,
            options,
            results,
            uploads,
            coordinator_id,
            lease,
        ))
    }

    pub(crate) fn global_context(&self) -> Arc<goose_ir::GlobalContext> {
        Arc::clone(&self.global.read())
    }

    pub(crate) fn set_global_context(&self, global: Arc<goose_ir::GlobalContext>) {
        self.exec_pool.set_global_context(Arc::clone(&global));
        *self.global.write() = global;
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal constructor wires pre-validated store, results, uploads, and optional remote lease"
    )]
    fn with_results(
        global: Arc<goose_ir::GlobalContext>,
        ids: Arc<JobIdGenerator>,
        hot: Arc<dyn JobStore>,
        options: JobOptions,
        results: Results,
        uploads: uploads::Uploads,
        coordinator_id: String,
        lease: Option<Arc<lease::StateLease>>,
    ) -> Self {
        hot.adopt_host_capacity(options.memory_job_store_capacity(&global));
        let results = Arc::new(results);
        let store: Arc<dyn JobStore> = match (&results.remote, &lease) {
            (Some(remote), Some(lease)) => Arc::new(store::ObjectStoreJobStore {
                hot: hot.clone(),
                remote: remote.clone(),
                coordinator_id: coordinator_id.clone(),
                lease: lease.clone(),
                results: Arc::clone(&results),
            }),
            _ => hot.clone(),
        };
        let max_concurrent_jobs = options.effective_max_concurrent_jobs_for_host(&global);
        let max_queued_jobs = options.effective_max_queued_jobs_for_host(&global);
        let exec_pool = QueryExecutionPool::new(Arc::clone(&global), max_concurrent_jobs);
        Self {
            global: RwLock::new(global),
            ids,
            store,
            hot,
            options,
            results,
            lease,
            uploads,
            submitted_jobs: AtomicU64::new(0),
            rejected_jobs: AtomicU64::new(0),
            max_concurrent_jobs,
            max_queued_jobs,
            exec_pool,
            coordinator_id,
            active: Mutex::default(),
            preflight_finished: parking_lot::Condvar::new(),
            prune_in_flight: AtomicBool::new(false),
            last_prune_ms: AtomicU64::new(0),
        }
    }

    pub(crate) fn prune_expired_results(&self) {
        self.results.prune_expired_files(&*self.store);
    }

    fn maybe_run_throttled_prune(&self, control: &ControlPlane) {
        const PRUNE_INTERVAL_MS: u64 = 5_000;
        let _context = control.global.enter();
        let now_ms = control.global.monotonic_ns() / 1_000_000;
        let prev = self.last_prune_ms.load(Ordering::Relaxed);
        if prev != 0 && now_ms.saturating_sub(prev) < PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .prune_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _reset = PruneReset(&self.prune_in_flight);
        self.last_prune_ms.store(now_ms.max(1), Ordering::Relaxed);
        self.results.prune_expired_files(&*self.store);
        self.uploads.prune(&control.global);
    }

    pub fn max_concurrent_jobs(&self) -> usize {
        self.max_concurrent_jobs
    }

    pub fn max_queued_jobs(&self) -> usize {
        self.max_queued_jobs
    }

    pub fn running_job_count(&self) -> usize {
        self.exec_pool.running_jobs()
    }

    pub fn queued_job_count(&self) -> usize {
        self.exec_pool.queued_jobs()
    }

    pub fn rejected_job_count(&self) -> u64 {
        self.rejected_jobs.load(Ordering::Relaxed)
    }

    fn publication(&self, id: &str) -> Option<Arc<Mutex<()>>> {
        self.active.lock().get(id).map(|a| a.publication.clone())
    }

    fn release(&self, id: &str, succeeded: bool) {
        // Keep the event reachable by wait() until the terminal write has finished.
        // Drop the entry outside the lock since it can abort a multipart upload.
        let Some(mut entry) = self.active.lock().remove(id) else {
            return;
        };
        if entry.pending_key.is_some() {
            self.preflight_finished.notify_all();
        }
        if let Some(stream) = entry.output.take_stream() {
            stream.publish(succeeded);
        }
    }

    fn reserve<T>(
        self: &Arc<Self>,
        control: &ControlPlane,
        req: &JobRequest,
        prepare: impl FnOnce(&mut JobRecord) -> exn::Result<T, ControlError>,
    ) -> exn::Result<(JobRecord, Option<(JobReservation, T)>), ControlError> {
        let _context = control.global.enter();
        for statement in goose_sql::split_sql_statements(&req.sql) {
            goose_sql::parse_context_sql(&statement).map_err(ControlError::from_sql)?;
        }
        let has_uploads = req.inputs.values().any(|v| v.starts_with("upload:"));
        let raw_hash = req
            .idempotency_key
            .is_some()
            .then(|| request_payload_hash(req, &req.inputs))
            .transpose()?;
        let content_hash = if req.idempotency_key.is_some() {
            if has_uploads {
                Some(
                    self.uploads
                        .by_content(control, &req.inputs)
                        .and_then(|inputs| request_payload_hash(req, &inputs)),
                )
            } else {
                raw_hash.clone().map(Ok)
            }
        } else {
            None
        };
        let hash_matches = |existing: &JobRecord,
                            content_hash: &Option<exn::Result<String, ControlError>>|
         -> bool {
            let Some(raw) = raw_hash.as_deref() else {
                return existing.payload_hash.is_none();
            };
            let content = content_hash.as_ref().and_then(|res| res.as_deref().ok());
            payload_hash_matches(existing.payload_hash.as_deref(), content, raw)
        };
        let read_limits =
            control.query_read_limits(req.workspace.as_ref(), req.limits.max_inflight_reads)?;
        let replay =
            |existing: JobRecord, content_hash: Option<exn::Result<String, ControlError>>| {
                if hash_matches(&existing, &content_hash) {
                    return Ok((existing, None));
                }
                if let Some(Err(err)) = content_hash {
                    return Err(err);
                }
                exn::bail!(ControlError::conflict(IDEMPOTENCY_MISMATCH));
            };
        // Exhausting an epoch's sequence writes the lease, so issue the ID before
        // taking the active lock.
        let id = match &self.lease {
            Some(lease) => encode_job_id(u128::from(lease.next_id()?)),
            None => self.ids.next(&control.global),
        };
        let mut active = self.active.lock();
        if let Some(key) = &req.idempotency_key {
            // Concurrent retries share the first submission even when it occupies the last slot.
            while active.values().any(|entry| {
                entry.tenant == req.tenant.id()
                    && entry.subject == control.principal.subject
                    && entry.pending_key.as_ref() == Some(key)
            }) {
                self.preflight_finished.wait(&mut active);
            }
            if let Some(existing) =
                self.hot
                    .find_for_owner(req.tenant.id(), &control.principal.subject, key)
                && !(self.results.remote.is_some() && existing.publication_uncertain)
                && (!existing.can_rebind() || !hash_matches(&existing, &content_hash))
            {
                return replay(existing, content_hash);
            }
        }
        let result_mode = ResultMode::parse(req.result_mode.as_deref())?;
        if result_mode.is_spill_parquet() && self.options.job_store_tier == JobStoreTier::Memory {
            exn::bail!(ControlError::invalid_request(
                "spill_parquet requires a scratch or object-store job store"
            ));
        }
        // Pair admission under the active lock with the drain's final cancellation sweep.
        if control.is_draining() {
            exn::bail!(ControlError::transport("Coordinator is draining"));
        }
        let mut job = JobRecord::new(id, req, &control.global);
        job.state_id = self.state_id().map(str::to_owned);
        job.owner_subject = control.principal.subject.clone();
        let streaming = result_mode.is_stream();
        if streaming {
            job.result_uri = Some("stream://pending".into());
        }
        job.coordinator_id = self.coordinator_id.clone();
        let timeout = ceiling(req.limits.timeout_ms, self.options.default_timeout_ms);
        let deadline = goose_vector::QueryDeadline::after_ms(ceiling(
            timeout,
            control.principal.quota.max_timeout_ms,
        ));
        let flag = Arc::<AtomicBool>::default();
        let budget = goose_vector::ScanByteBudget::tracked_with_cancellation(
            ceiling(
                req.limits.max_scan_bytes,
                self.options.default_max_scan_bytes,
            ),
            Some(flag.clone()),
        );
        budget
            .set_read_limits(read_limits)
            .map_err(ControlError::from_io)?;
        // Preflight shares cancellation and read admission. Its byte ceiling is independent of
        // execution.
        let preflight = budget.with_stage_limit(ceiling(
            req.limits.max_scan_bytes,
            self.options.default_max_scan_bytes,
        ));
        let publication = Arc::new(Mutex::new(()));
        let output = if streaming {
            ActiveOutput::Stream(Arc::new(live::LiveArrow::new(flag.clone())))
        } else {
            ActiveOutput::Buffered
        };
        active.insert(
            job.job_id.clone(),
            Active {
                pool_wait_ns: None,
                admitted: false,
                publication: publication.clone(),
                tenant: req.tenant.id().into(),
                subject: control.principal.subject.clone(),
                cluster: Arc::downgrade(&control.cluster),
                output,
                budget,
                flag,
                deadline,
                reason: None,
                done: Arc::default(),
                timer: None,
                attach_timer: None,
                pending_key: req.idempotency_key.clone(),
            },
        );
        drop(active);
        let mut reservation = JobReservation {
            manager: self.clone(),
            id: job.job_id.clone(),
            published: false,
        };
        // The reservation owns the pending key even on a remote hit or a
        // payload conflict. Its Drop wakes retries on every early return.
        if self.results.remote.is_some()
            && let Some(key) = &req.idempotency_key
            && let Some(existing) =
                self.store
                    .find_for_owner(req.tenant.id(), &job.owner_subject, key)
            && (!existing.can_rebind() || !hash_matches(&existing, &content_hash))
        {
            if !hash_matches(&existing, &content_hash) {
                return replay(existing, content_hash);
            }
            if existing.publication_uncertain {
                exn::bail!(ControlError::transport(
                    "Cannot reconcile prior job publication state"
                ));
            }
            return replay(existing, content_hash);
        }
        job.payload_hash = match (content_hash.transpose()?, raw_hash) {
            (Some(content), Some(raw)) if has_uploads => Some(format!("{content}|{raw}")),
            (Some(content), _) => Some(content),
            (None, _) => None,
        };
        let deadline_scope = deadline.enter();
        let deadline = goose_vector::QueryDeadline::current();
        let mut active = self.active.lock();
        let max_total = self
            .max_concurrent_jobs
            .saturating_add(self.max_queued_jobs);
        let global_admitted = active.values().filter(|entry| entry.admitted).count();
        if global_admitted >= max_total {
            self.rejected_jobs.fetch_add(1, Ordering::Relaxed);
            return Err(ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                format!(
                    "Server concurrency limit reached ({global_admitted}/{max_total} active and queued jobs); retry later"
                ),
            )
            .into());
        }
        if control.principal.quota.max_concurrency.is_some_and(|max| {
            active
                .values()
                .filter(|entry| {
                    entry.admitted
                        && entry.tenant == req.tenant.id()
                        && entry.subject == control.principal.subject
                })
                .count()
                >= max as usize
        }) {
            return Err(ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                "Principal concurrent job quota reached",
            )
            .into());
        }
        let entry = active.get_mut(&job.job_id).expect("pending reservation");
        if let Some(reason) = entry.reason {
            return Err(reason.error().into());
        }
        entry.admitted = true;
        entry.deadline = deadline;
        drop(active);
        // Preflight and execution consume the same deadline. A deadline failure must
        // publish a terminal job even if a lower layer reports cancellation first.
        let prepared = if deadline.remaining_ms() == Some(0) {
            None
        } else {
            let _scope = preflight.enter();
            match prepare(&mut job) {
                Ok(value) => Some(value),
                Err(e)
                    if e.code == goose_ir::ErrorCode::Timeout
                        || deadline.remaining_ms() == Some(0) =>
                {
                    None
                }
                Err(e) => return Err(e),
            }
        };
        drop(deadline_scope);
        // The pending key still serializes retries while the remote claim is in flight.
        let _publishing = publication.lock();
        if let Some(reason) = self
            .active
            .lock()
            .get(&job.job_id)
            .and_then(|entry| entry.reason)
        {
            return Err(reason.error().into());
        }
        self.store.create(&job)?;
        self.submitted_jobs.fetch_add(1, Ordering::Relaxed);
        goose_io::execution_log::event("job_submitted", || {
            serde_json::json!({
                "job_id": job.job_id,
                "tenant": job.tenant_id,
                "state": "queued",
            })
        });
        log::info!(
            "job_submitted job_id={} tenant={} state=queued",
            job.job_id,
            job.tenant_id,
        );
        reservation.published = true;
        let timeout = deadline.remaining_ms();
        let Some(prepared) = prepared.filter(|_| timeout != Some(0)) else {
            job.finish_with_error(&control.global, &StopReason::Timeout.error(), None);
            self.store.update(&job)?;
            return Ok((job, None));
        };
        let timer = |delay: Duration, reason: StopReason, stream: Option<Arc<live::LiveArrow>>| {
            let manager = Arc::downgrade(self);
            let pool = control.cancel_pool.clone();
            let tenant = req.tenant.clone();
            let id = job.job_id.clone();
            runtime()
                .spawn(control.global.scope(async move {
                    if let Some(stream) = stream {
                        stream.wait_ready().await;
                    }
                    tokio::time::sleep(delay).await;
                    if let Some(manager) = manager.upgrade() {
                        let timed_out = id.clone();
                        match pool
                            .run(tenant, move || manager.stop(&timed_out, reason))
                            .await
                        {
                            Ok(Ok(_)) => {}
                            Ok(Err(err)) => {
                                log::warn!("Failed to stop timed-out job {id}: {err}");
                            }
                            Err(err) => {
                                log::warn!("Timeout stop task failed for job {id}: {err}");
                            }
                        }
                    }
                }))
                .abort_handle()
        };
        let mut active = self.active.lock();
        let entry = active
            .get_mut(&job.job_id)
            .expect("reserved job remains active until publication");
        entry.timer = timeout.map(|ms| timer(Duration::from_millis(ms), StopReason::Timeout, None));
        entry.attach_timer = entry.output.stream().cloned().map(|stream| {
            timer(
                self.options.stream_attach_timeout,
                StopReason::Unattached,
                Some(stream),
            )
        });
        if entry.pending_key.take().is_some() {
            self.preflight_finished.notify_all();
        }
        Ok((job, Some((reservation, prepared))))
    }

    fn stop(&self, id: &str, reason: StopReason) -> exn::Result<JobRecord, ControlError> {
        // Declared before `_publishing` so if anything unwinds before explicit drop,
        // `_publishing` is released before `JobReservation::drop` acquires `publication`.
        let mut removed_task = None;
        let publication = self.publication(id);
        let _publishing = publication.as_ref().map(|lock| lock.lock());
        let mut active = self.active.lock();
        let Some(a) = active.get_mut(id) else {
            drop(active);
            return self
                .store
                .get(id)
                .ok_or_else(|| ControlError::not_found("Unknown job").into());
        };
        let mut job = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::not_found("Unknown job"))?;
        if job.state.terminal()
            || (reason == StopReason::Unattached
                && !a
                    .output
                    .stream()
                    .is_some_and(|live| live.cancel_unattached()))
        {
            return Ok(job);
        }
        let cluster = a.cluster.upgrade();
        let reason = *a.reason.get_or_insert(reason);
        a.flag.store(true, Ordering::Release);
        if matches!(job.state, JobState::Queued) {
            removed_task = self.exec_pool.cancel_queued(id);
        }
        if removed_task.is_some() {
            let host = self.global_context();
            a.stop_timers();
            a.observe_pool_wait(&host, &mut job.progress);
            a.pool_wait_ns = None;
            job.finish_with_error(&host, &reason.error(), None);
        }
        drop(active);
        self.exec_pool.wake_all();
        if let Some(c) = cluster {
            c.wake_pool();
        }
        if let Some(task) = removed_task {
            let update_result = self.store.update(&job);
            // Release `_publishing` before dropping the removed queued task so its `JobReservation`
            // drop can acquire `publication` and immediately free the admission slot without
            // waiting for occupied execution threads.
            drop(_publishing);
            drop(task);
            update_result?;
        }
        Ok(job)
    }

    pub(crate) fn hot_record(&self, id: &str) -> Option<JobRecord> {
        self.hot.get(id)
    }

    pub(crate) fn live_record(&self, mut job: JobRecord) -> JobRecord {
        if !job.state.terminal() {
            if let Some(active) = self.active.lock().get(&job.job_id) {
                let host = self.global_context();
                active.observe_pool_wait(&host, &mut job.progress);
                job.observe_scan(&active.budget);
            } else if let Some(finished) = self.hot.get(&job.job_id) {
                // Publication can complete after the caller reads the running record.
                // The terminal record already contains the final observation.
                job = finished;
            }
        }
        job.bytes_scanned = job.bytes_scanned.max(job.progress.bytes_scanned);
        job.public()
    }

    pub async fn wait(&self, id: &str, timeout: Duration) -> Option<JobRecord> {
        self.wait_optional(id, Some(timeout)).await
    }

    pub async fn wait_optional(&self, id: &str, timeout: Option<Duration>) -> Option<JobRecord> {
        let done = self.active.lock().get(id).map(|a| a.done.clone());
        if let Some(done) = done {
            match timeout {
                Some(limit) => {
                    let _ = tokio::time::timeout(limit, done.wait()).await;
                }
                None => done.wait().await,
            }
        }
        self.store.get(id).map(|job| self.live_record(job))
    }

    fn take_attempt(&self, id: &str) -> Option<Arc<Mutex<DurableAttempt>>> {
        let mut active = self.active.lock();
        match &mut active.get_mut(id)?.output {
            ActiveOutput::Durable { attempt, .. } => attempt.take(),
            _ => None,
        }
    }

    pub(crate) fn discard_attempt(&self, id: &str) {
        // Remote writer cleanup may block on storage. Release the active lock first.
        drop(self.take_attempt(id));
    }

    /// Each physical attempt starts with an empty unpublished writer. Dropping an
    /// earlier failed attempt releases both inline batches and scratch files.
    pub(crate) fn root_output(
        &self,
        id: &str,
        schema: &goose_ir::Schema,
    ) -> Option<goose_exec::engine::RootOutput> {
        let mut active = self.active.lock();
        let job = active.get_mut(id)?;
        let schema = Arc::new(schema.clone());
        match &mut job.output {
            ActiveOutput::Stream(stream) => {
                let stream = Arc::clone(stream);
                Some(Arc::new(move |mut batch| {
                    batch.schema = schema.clone();
                    stream.push(&batch).map_err(|e| {
                        let error = goose_exec::ExecError::new(e.code, e.message.clone());
                        e.raise(error)
                    })
                }))
            }
            ActiveOutput::Durable {
                force_parquet,
                ephemeral,
                attempt: slot,
            } => {
                let attempt = Arc::new(Mutex::new(DurableAttempt {
                    writer: self
                        .results
                        .writer(id, &schema, *force_parquet)
                        .ephemeral(*ephemeral),
                    logical_bytes: 0,
                }));
                let previous = slot.replace(attempt.clone());
                let flag = job.flag.clone();
                drop(active);
                // Aborting a previous remote writer may block on storage.
                drop(previous);
                Some(Arc::new(move |mut batch| {
                    if flag.load(Ordering::Acquire) {
                        return Err(goose_exec::ExecError::cancelled(CANCELLED).into());
                    }
                    batch.schema = schema.clone();
                    if batch.selection.is_some() {
                        batch = batch.compact();
                    }
                    let mut output = attempt.lock();
                    output.logical_bytes = output
                        .logical_bytes
                        .saturating_add(batch.logical_byte_size());
                    output.writer.push(batch).map_err(|e| {
                        let error = goose_exec::ExecError::new(e.code, e.message.clone());
                        e.raise(error)
                    })
                }))
            }
            ActiveOutput::Buffered => None,
        }
    }

    pub(crate) fn emitted_rows(&self, id: &str) -> Option<usize> {
        let active = self.active.lock();
        let job = active.get(id)?;
        match &job.output {
            ActiveOutput::Stream(live) => Some(live.rows.load(Ordering::Acquire)),
            ActiveOutput::Durable { attempt, .. } => {
                let attempt = attempt.clone()?;
                drop(active);
                Some(attempt.lock().writer.rows())
            }
            ActiveOutput::Buffered => None,
        }
    }

    pub(crate) fn live_output(&self, id: &str) -> Option<Arc<live::LiveArrow>> {
        self.active.lock().get(id)?.output.stream().cloned()
    }

    pub fn cancel_job(&self, id: &str) -> exn::Result<JobRecord, ControlError> {
        self.stop(id, StopReason::Cancelled)
    }

    /// Counts in-flight submissions, including requests binding before job publication.
    pub fn coordinator_id(&self) -> &str {
        &self.coordinator_id
    }

    /// Identifies the durable state root in object-store mode. It survives
    /// coordinator restarts, unlike the coordinator ID.
    pub fn state_id(&self) -> Option<&str> {
        self.lease.as_deref().map(lease::StateLease::state_id)
    }

    /// Whether a client-supplied coordinator scope names this coordinator or
    /// the state root it holds.
    pub(crate) fn in_scope(&self, scope: &str) -> bool {
        scope == self.coordinator_id || self.state_id() == Some(scope)
    }

    /// Resolves once a newer coordinator has taken the state root. The holder
    /// must then exit without draining, since every further state write fails.
    pub async fn lease_lost(&self) {
        match &self.lease {
            Some(lease) => lease.wait_lost().await,
            None => std::future::pending().await,
        }
    }

    /// Signal every reservation synchronously, including preflight and unattached streams.
    pub fn cancel_all(&self) {
        let mut active = self.active.lock();
        let cluster = active.values().find_map(|job| job.cluster.upgrade());
        for job in active.values_mut() {
            job.reason.get_or_insert(StopReason::Cancelled);
            job.flag.store(true, Ordering::Release);
            if let Some(stream) = job.output.stream() {
                stream.cancel_unattached();
            }
        }
        drop(active);
        self.exec_pool.wake_all();
        if let Some(cluster) = cluster {
            cluster.wake_pool();
        }
    }

    pub fn active_job_count(&self) -> usize {
        self.active.lock().len()
    }

    pub(crate) fn data(&self, r: &JobRecord) -> Result<ResultData, PageError> {
        self.results.open(r)
    }

    pub fn page(
        &self,
        r: &JobRecord,
        cursor: usize,
        limit: usize,
    ) -> Result<Vec<Vec<Value>>, results::PageError> {
        self.results.page(r, cursor, limit)
    }
}

struct PruneReset<'a>(&'a AtomicBool);

impl Drop for PruneReset<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Diagnostic message recorded when a live job output expires without a consumer attaching.
#[cfg(feature = "test-utils")]
pub const UNATTACHED_FOR_TEST: &str = UNATTACHED;

/// Diagnostic message recorded when an asynchronous job is cancelled.
#[cfg(feature = "test-utils")]
pub const CANCELLED_FOR_TEST: &str = CANCELLED;

#[cfg(feature = "test-utils")]
impl JobManager {
    pub fn results_for_test(&self) -> &results::Results {
        &self.results
    }

    pub fn live_output_for_test(&self, id: &str) -> Option<Arc<live::LiveArrow>> {
        self.live_output(id)
    }

    pub fn waiting_for_test(
        &self,
        id: &str,
        need: usize,
        state: JobState,
    ) -> exn::Result<(), ControlError> {
        self.waiting(id, need, state)
    }

    pub fn stop_timeout_for_test(&self, id: &str) -> exn::Result<JobRecord, ControlError> {
        self.stop(id, StopReason::Timeout)
    }

    pub fn session_for_request_for_test(
        control: &ControlPlane,
        req: &mut JobRequest,
    ) -> ControlPlane {
        Self::session_for_request(control, req)
    }

    pub fn reserve_for_test<T, F>(
        self: &Arc<Self>,
        control: &ControlPlane,
        req: &JobRequest,
        prepare: F,
    ) -> exn::Result<(JobRecord, Option<(impl Drop + use<T, F>, T)>), ControlError>
    where
        F: FnOnce(&mut JobRecord) -> exn::Result<T, ControlError>,
    {
        self.reserve(control, req, prepare)
    }

    pub fn run_for_test(
        &self,
        control: &ControlPlane,
        id: &str,
        req: JobRequest,
        max_rows: Option<usize>,
        capture_final_read: bool,
    ) -> exn::Result<crate::QueryExecutionResponse, ControlError> {
        self.run(control, id, req, max_rows, capture_final_read)
    }

    pub fn dry_run_read_only_for_test(
        &self,
        control: &ControlPlane,
        req: JobRequest,
    ) -> exn::Result<bool, ControlError> {
        Ok(self.dry_run(control, req)?.read_only)
    }
}

fn request_payload_hash(
    req: &JobRequest,
    inputs: &std::collections::BTreeMap<String, String>,
) -> exn::Result<String, ControlError> {
    let mut h = blake3::Hasher::new();
    let fingerprint = req
        .workspace
        .as_ref()
        .cloned()
        .unwrap_or_default()
        .canonical_digest();
    serde_json::to_writer(
        &mut h,
        &(
            &req.sql,
            &req.params,
            fingerprint,
            req.limits.timeout_ms,
            req.limits.memory_limit,
            req.limits.max_scan_bytes,
            normalize_result_mode(req.result_mode.as_deref()),
            inputs,
        ),
    )
    .map_err(|e| ControlError::internal(e.to_string()))?;
    if req.read_only {
        h.update(b"read_only:1");
    }
    if req.ephemeral {
        h.update(b"ephemeral:1");
    }
    // The label alone cannot distinguish a managed owner named "adhoc".
    let kind = match &req.write_origin {
        goose_ir::WriteOriginWire::Adhoc => 0,
        goose_ir::WriteOriginWire::Managed(_) => 1,
        goose_ir::WriteOriginWire::Override => 2,
    };
    let label = req.write_origin.label();
    h.update(&[kind]);
    h.update(&(label.len() as u64).to_le_bytes());
    h.update(label.as_bytes());
    if let Some(mode) = req.stage_execution_mode {
        h.update(mode.as_str().as_bytes());
    }
    if let Some(limit) = req.limits.max_recursion_depth {
        h.update(b"max_recursion_depth");
        h.update(&limit.to_le_bytes());
    }
    if let Some(limit) = req.limits.max_inflight_reads {
        h.update(b"max_inflight_reads");
        h.update(&limit.get().to_le_bytes());
    }
    Ok(h.finalize().to_hex().to_string())
}

fn split_payload_hash(stored: &str) -> (&str, Option<&str>) {
    stored
        .split_once('|')
        .map_or((stored, Some(stored)), |(content, raw)| {
            (content, Some(raw))
        })
}

fn payload_hash_matches(existing: Option<&str>, content_hex: Option<&str>, raw_hex: &str) -> bool {
    let Some(stored) = existing else {
        return false;
    };
    let (stored_content, stored_raw) = split_payload_hash(stored);
    match content_hex {
        Some(content) => stored_content == content,
        None => stored_raw == Some(raw_hex),
    }
}

pub(crate) fn payload_hashes_compatible(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => split_payload_hash(a).0 == split_payload_hash(b).0,
        (None, None) => true,
        _ => false,
    }
}
