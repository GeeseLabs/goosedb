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

use std::cell::RefCell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

mod cpu;
pub use cpu::NO_FLOW_OP;
pub use cpu::QueryCpuScope;
pub use cpu::ThreadCpuSnapshot;
pub use cpu::ThreadFlowOpGuard;
pub use cpu::current_thread_flow_op;
pub use cpu::enter_thread_flow_op;
pub use cpu::flush_active_query_cpu;
pub use cpu::maybe_flush_active_query_cpu;
mod read_limits;
mod work;
use read_limits::ReadAdmission;
pub use read_limits::ReadLimiter;
pub use read_limits::ReadLimits;
pub use work::ScanInventory;
pub use work::ScanOccurrences;
pub use work::ScanPass;
pub use work::ShardSnapshot;
pub use work::WorkerScanSnapshot;

use crate::IoError;

/// Shared charge for decompressed bytes produced by all drivers in one query.
#[derive(Clone, Default)]
pub struct ScanByteBudget {
    ledgers: Arc<[Arc<ScanBudgetState>]>,
    progress: Option<Arc<ScanProgress>>,
    remote_charges: Arc<[RemoteScanCharge]>,
    shard_attempt: Option<Arc<work::ShardAttempt>>,
    read_admission: Option<Arc<std::sync::OnceLock<ReadAdmission>>>,
    /// Stops this operation's reads in place of the flag it was tracked with.
    cancellation: Option<Arc<AtomicBool>>,
}

/// Debits the coordinator's ledger before a distributed reader accepts bytes.
pub type RemoteScanCharge = Arc<dyn Fn(usize) -> Result<(), IoError> + Send + Sync>;

impl std::fmt::Debug for ScanByteBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanByteBudget")
            .field("remaining", &self.remaining())
            .field("remote", &!self.remote_charges.is_empty())
            .finish_non_exhaustive()
    }
}

/// A completed RPC for one fixed logical fragment. Shard i of n owns scan indices i, i+n, ...
#[derive(Debug, Clone)]
pub struct FragmentAttempt {
    pub stage: u64,
    pub shard: usize,
    pub width: usize,
    pub attempt: u64,
    pub worker: String,
    pub replay: bool,
    pub committed: bool,
    pub error: Option<String>,
    /// Coordinator time in Unix milliseconds, absent on success.
    pub failed_at_ms: Option<u64>,
    pub scanned_splits: u64,
    pub output_chunks: u64,
}

#[derive(Debug)]
struct ScanProgress {
    cpu: Arc<cpu::QueryCpuLedger>,
    cancelled: Option<Arc<AtomicBool>>,
    attempts: Mutex<VecDeque<FragmentAttempt>>,
    work: Mutex<work::ScanWork>,
    completed_scan_bytes: AtomicU64,
    distributed_execution_id: AtomicU64,
    stages: AtomicU64,
    finished_stages: AtomicU64,
    spilled: AtomicU64,
    planned: AtomicU64,
    completed: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    prefetch_resident_bytes: AtomicU64,
    s3_bytes_read: AtomicU64,
}

impl ScanProgress {
    fn new(host: Arc<goose_ir::GlobalContext>, cancelled: Option<Arc<AtomicBool>>) -> Self {
        Self {
            cpu: Arc::new(cpu::QueryCpuLedger::new(host)),
            cancelled,
            attempts: Mutex::default(),
            work: Mutex::default(),
            completed_scan_bytes: AtomicU64::new(0),
            distributed_execution_id: AtomicU64::new(0),
            stages: AtomicU64::new(0),
            finished_stages: AtomicU64::new(0),
            spilled: AtomicU64::new(0),
            planned: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            prefetch_resident_bytes: AtomicU64::new(0),
            s3_bytes_read: AtomicU64::new(0),
        }
    }

    fn counters(&self) -> [&AtomicU64; 9] {
        [
            &self.distributed_execution_id,
            &self.stages,
            &self.finished_stages,
            &self.spilled,
            &self.planned,
            &self.completed,
            &self.rows,
            &self.bytes,
            &self.completed_scan_bytes,
        ]
    }
}

/// Accounting at a statement boundary within a possibly multi-statement job.
pub struct ScanCheckpoint {
    charged: u64,
    work: work::ScanWork,
    counters: [u64; 9],
    attempts: Vec<FragmentAttempt>,
}

#[derive(Debug)]
struct ScanBudgetState {
    used: AtomicU64,
    limit: u64,
}

impl ScanBudgetState {
    fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicU64::new(0),
            limit,
        })
    }

    fn remaining(&self) -> u64 {
        self.limit - self.used.load(Ordering::Relaxed)
    }

    fn lease(&self, minimum: u64, desired: u64) -> Result<u64, IoError> {
        let used = self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let available = self.limit - used;
                (available >= minimum).then_some(used + available.min(desired))
            })
            .map_err(|_| {
                IoError::new(
                    goose_ir::ErrorCode::QuotaExceeded,
                    format!("Decompressed scan exceeds max_scan_bytes {}", self.limit),
                )
            })?;
        Ok((self.limit - used).min(desired))
    }

    fn refund(&self, bytes: u64) -> u64 {
        let used = self
            .used
            .update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.saturating_sub(bytes)
            });
        bytes.min(used)
    }
}

// Flatten inherited ledgers and callbacks once per operation. An entered caller
// may already include the configured budget, even several scopes deep.
fn append_unique<T: ?Sized>(items: &mut Vec<Arc<T>>, inherited: &[Arc<T>]) {
    for item in inherited {
        if !items.iter().any(|prior| Arc::ptr_eq(prior, item)) {
            items.push(item.clone());
        }
    }
}

thread_local! {
    static CURRENT: RefCell<Option<ScanByteBudget>> = const { RefCell::new(None) };
}

pub struct ScanBudgetScope(Option<ScanByteBudget>, PhantomData<*mut ()>);

impl Drop for ScanBudgetScope {
    fn drop(&mut self) {
        CURRENT.replace(self.0.take());
    }
}

/// Marks a scheduled execution stage finished when its handler unwinds.
pub struct ExecutionStage(Option<Arc<ScanProgress>>);
impl Drop for ExecutionStage {
    fn drop(&mut self) {
        if let Some(p) = &self.0 {
            p.finished_stages.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl ScanByteBudget {
    /// Correlates coordinator job progress with grants and attempts on remote workers.
    pub fn set_distributed_execution_id(&self, id: u64) {
        if let Some(progress) = &self.progress {
            progress
                .distributed_execution_id
                .store(id, Ordering::Relaxed);
        }
    }

    pub fn distributed_execution_id(&self) -> Option<u64> {
        self.progress
            .as_ref()
            .map(|p| p.distributed_execution_id.load(Ordering::Relaxed))
            .filter(|&id| id != 0)
    }

    pub fn record_fragment(&self, attempt: FragmentAttempt) {
        if let Some(progress) = &self.progress {
            let mut entries = progress.attempts.lock().expect("fragment accounting lock");
            if entries.len() == 1024 {
                // A successful replacement must not evict the failure it repaired.
                if let Some(index) = entries.iter().position(|a| a.committed) {
                    entries.remove(index);
                } else if attempt.committed {
                    return;
                } else {
                    entries.pop_front();
                }
            }
            entries.push_back(attempt);
        }
    }

    pub fn fragment_attempts(&self) -> Vec<FragmentAttempt> {
        self.progress.as_ref().map_or_else(Vec::new, |p| {
            p.attempts
                .lock()
                .expect("fragment accounting lock")
                .iter()
                .cloned()
                .collect()
        })
    }

    pub fn enter_stage(&self) -> ExecutionStage {
        if let Some(p) = &self.progress {
            p.stages.fetch_add(1, Ordering::Relaxed);
        }
        ExecutionStage(self.progress.clone())
    }

    /// Current one-based stage, stages discovered so far, and physical spill bytes written.
    pub fn stage_progress(&self) -> (u64, u64, u64) {
        self.progress.as_ref().map_or((0, 0, 0), |p| {
            let completed = p.finished_stages.load(Ordering::Relaxed);
            let total = p.stages.load(Ordering::Relaxed);
            (
                completed.saturating_add(1).min(total),
                total,
                p.spilled.load(Ordering::Relaxed),
            )
        })
    }

    pub fn observe_spill(&self, bytes: u64) {
        if let Some(p) = &self.progress {
            p.spilled.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.saturating_add(bytes)
            });
        }
    }

    #[inline]
    pub fn is_tracked(&self) -> bool {
        self.progress.is_some()
    }

    #[inline]
    pub fn add_prefetch_bytes(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.progress
        {
            p.prefetch_resident_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn sub_prefetch_bytes(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.progress
        {
            p.prefetch_resident_bytes
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_sub(bytes)
                });
        }
    }

    #[inline]
    pub fn prefetch_resident_bytes(&self) -> u64 {
        self.progress
            .as_ref()
            .map_or(0, |p| p.prefetch_resident_bytes.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn observe_s3_read(&self, bytes: u64) {
        if bytes != 0
            && let Some(p) = &self.progress
        {
            p.s3_bytes_read.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn s3_bytes_read(&self) -> u64 {
        self.progress
            .as_ref()
            .map_or(0, |p| p.s3_bytes_read.load(Ordering::Relaxed))
    }

    /// Cumulative split, row, byte and spill counters reported by one remote stage attempt.
    pub fn worker_progress(&self) -> [u64; 4] {
        let (_, done, rows, bytes) = self.progress().unwrap_or_default();
        [done, rows, bytes, self.stage_progress().2]
    }

    fn merge_worker_progress(&self, previous: &mut [u64; 4], sample: [u64; 4]) {
        if let Some(p) = &self.progress {
            for ((counter, last), value) in [&p.completed, &p.rows, &p.bytes, &p.spilled]
                .into_iter()
                .zip(previous)
                .zip(sample)
            {
                let delta = value.saturating_sub(*last);
                counter.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(delta)
                });
                *last = (*last).max(value);
            }
        }
    }

    pub fn merge_static_snapshot(
        &self,
        prior: &mut [u64; 5],
        execution: u64,
        snapshot: &WorkerScanSnapshot,
    ) {
        let mut sample = snapshot.counters;
        self.merge_shards(execution, &snapshot.shards);
        let Some(p) = &self.progress else {
            return;
        };
        sample[0] = sample[0].min(sample[4]);
        p.planned.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
            v.saturating_add(sample[4].saturating_sub(prior[4]))
        });
        prior[4] = prior[4].max(sample[4]);
        self.merge_worker_progress(
            (&mut prior[..4]).try_into().expect("four counters"),
            sample[..4].try_into().expect("four counters"),
        );
    }

    pub fn with_stage_limit(&self, limit: Option<u64>) -> Self {
        Self {
            ledgers: Self::new(limit).ledgers,
            progress: self.progress.clone(),
            remote_charges: self.remote_charges.clone(),
            shard_attempt: self.shard_attempt.clone(),
            read_admission: self.read_admission.clone(),
            cancellation: self.cancellation.clone(),
        }
    }

    /// Stops this operation's reads with `cancelled`, which must also be set whenever the
    /// flag that the budget was tracked with is.
    pub fn with_cancellation(mut self, cancelled: Arc<AtomicBool>) -> Self {
        self.cancellation = Some(cancelled);
        self
    }

    pub fn new(limit: Option<u64>) -> Self {
        let mut budget = Self::default();
        if let Some(limit) = limit {
            budget.ledgers = Arc::from([ScanBudgetState::new(limit)]);
        }
        budget
    }

    pub fn tracked(limit: Option<u64>) -> Self {
        Self::tracked_with_cancellation(limit, None)
    }

    pub fn tracked_for_host(host: Arc<goose_ir::GlobalContext>, limit: Option<u64>) -> Self {
        Self::tracked_with_cancellation_for_host(host, limit, None)
    }

    /// Share the execution flag with storage reads on asynchronous I/O threads.
    pub fn tracked_with_cancellation(
        limit: Option<u64>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        Self::tracked_with_cancellation_for_host(
            goose_ir::GlobalContext::current(),
            limit,
            cancelled,
        )
    }

    /// Share the execution flag with storage reads on asynchronous I/O threads, binding query
    /// CPU clock reads directly to `host`.
    pub fn tracked_with_cancellation_for_host(
        host: Arc<goose_ir::GlobalContext>,
        limit: Option<u64>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        let mut budget = Self::new(limit);
        budget.read_admission = Some(Arc::default());
        budget.progress = Some(Arc::new(ScanProgress::new(host, cancelled)));
        budget
    }

    /// Track a separate operation while charging the caller's ledger and remote reader.
    #[cfg(feature = "test-utils")]
    pub fn tracked_child(&self, limit: Option<u64>, cancelled: Option<Arc<AtomicBool>>) -> Self {
        let child = match &self.progress {
            Some(progress) => Self::tracked_with_cancellation_for_host(
                Arc::clone(progress.cpu.host()),
                None,
                cancelled,
            ),
            None => Self::tracked_with_cancellation(None, cancelled),
        };
        child.with_parent_limits(limit, &[self])
    }

    /// Keep this operation's progress observer. The first ledger is private to
    /// the operation so retries can refund exactly its own debits to each parent.
    pub fn with_parent_limits(self, limit: Option<u64>, parents: &[&Self]) -> Self {
        self.with_parent_limits_and_reads(limit, ReadLimits::default(), parents)
    }

    /// Intersect read ceilings independently of the progress and cancellation observer.
    pub fn with_parent_limits_and_reads(
        mut self,
        limit: Option<u64>,
        mut reads: ReadLimits,
        parents: &[&Self],
    ) -> Self {
        let mut ledgers = Vec::new();
        let mut callbacks = Vec::new();
        for parent in std::iter::once(&self).chain(parents.iter().copied()) {
            append_unique(&mut ledgers, &parent.ledgers);
            append_unique(&mut callbacks, &parent.remote_charges);
            if let Some(limits) = parent.read_limits() {
                reads.intersect(limits.clone());
            }
        }
        if !reads.is_empty() {
            let admissions = std::iter::once(&self)
                .chain(parents.iter().copied())
                .filter_map(|budget| budget.read_admission.as_ref()?.get());
            self.read_admission =
                Some(Arc::new(ReadAdmission::inherited(reads, admissions).into()));
        }
        if limit.is_some() || !ledgers.is_empty() {
            ledgers.insert(0, ScanBudgetState::new(limit.unwrap_or(u64::MAX)));
        }
        self.ledgers = ledgers.into();
        self.remote_charges = callbacks.into();
        self
    }

    pub fn set_read_limits(&self, limits: ReadLimits) -> exn::Result<(), IoError> {
        if limits.is_empty() {
            return Ok(());
        }
        let admission = self
            .read_admission
            .as_ref()
            .ok_or_else(|| IoError::invalid_sql("Read limits require a tracked query"))?;
        // A repeated OpenJob must reuse active permits, including during stage recovery.
        let current = admission.get_or_init(|| ReadAdmission::new(limits.clone()));
        if current.limits != limits {
            exn::bail!(IoError::invalid_sql(
                "Conflicting limits for an active query"
            ));
        }
        Ok(())
    }

    pub fn read_limits(&self) -> Option<&ReadLimits> {
        Some(&self.read_admission.as_ref()?.get()?.limits)
    }

    pub fn read_limiters(&self, store: &str) -> [Option<Arc<ReadLimiter>>; 2] {
        self.read_admission
            .as_ref()
            .and_then(|admission| admission.get())
            .map_or_else(Default::default, |a| a.for_store(store))
    }

    pub fn read_cancellation(&self) -> Option<&AtomicBool> {
        self.cancellation
            .as_deref()
            .or_else(|| self.progress.as_ref()?.cancelled.as_deref())
    }

    /// Uses this observer with the entered caller's shared byte limit.
    pub fn with_ambient_limit(&self) -> Self {
        let ambient = Self::current();
        Self {
            ledgers: if ambient.ledgers.is_empty() {
                self.ledgers.clone()
            } else {
                ambient.ledgers
            },
            progress: self.progress.clone(),
            remote_charges: if ambient.remote_charges.is_empty() {
                self.remote_charges.clone()
            } else {
                ambient.remote_charges
            },
            shard_attempt: self.shard_attempt.clone(),
            read_admission: self.read_admission.clone(),
            cancellation: self.cancellation.clone(),
        }
    }

    /// Capture the completed statements in this query before starting another one.
    pub fn checkpoint(&self) -> ScanCheckpoint {
        ScanCheckpoint {
            work: self.progress.as_ref().map_or_else(Default::default, |p| {
                p.work.lock().expect("query scan work").checkpoint()
            }),
            charged: self.charged_bytes().unwrap_or_default(),
            counters: self
                .progress
                .as_ref()
                .map_or([0; 9], |p| p.counters().map(|c| c.load(Ordering::Relaxed))),
            attempts: self.fragment_attempts(),
        }
    }

    /// Restore the statement boundary after the failed attempt and its workers have stopped.
    pub fn restore_checkpoint(&self, checkpoint: &ScanCheckpoint) {
        if let Some(used) = self.charged_bytes() {
            self.refund(used.saturating_sub(checkpoint.charged));
        }
        if let Some(progress) = &self.progress {
            *progress.work.lock().expect("query scan work") = checkpoint.work.checkpoint();
            // Roll back committed work, but keep diagnostics from the abandoned execution.
            progress
                .attempts
                .lock()
                .expect("fragment accounting lock")
                .retain(|a| {
                    !a.committed || checkpoint.attempts.iter().any(|p| p.attempt == a.attempt)
                });
            for (counter, value) in progress.counters().into_iter().zip(checkpoint.counters) {
                counter.store(value, Ordering::Relaxed);
            }
        }
    }

    /// Starts a new progress interval, preserving the caller's query-wide scan charge.
    #[cfg(feature = "test-utils")]
    pub fn reset_progress(&self) {
        if let Some(progress) = &self.progress {
            *progress.work.lock().expect("query scan work") = Default::default();
            progress
                .attempts
                .lock()
                .expect("fragment accounting lock")
                .clear();
            for counter in progress.counters() {
                counter.store(0, Ordering::Relaxed);
            }
        }
    }

    pub fn plan_splits(&self, count: usize) {
        if let Some(progress) = &self.progress {
            progress
                .planned
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(count as u64)
                });
        }
    }

    pub fn finish_split(&self) {
        if let Some(progress) = &self.progress {
            progress
                .completed
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(1)
                });
        }
    }

    pub fn observe_scan(&self, rows: usize, bytes: usize) {
        if let Some(progress) = &self.progress {
            progress
                .rows
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(rows as u64)
                });
            progress
                .bytes
                .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    v.saturating_add(bytes as u64)
                });
            cpu::maybe_flush_active_query_cpu();
        }
    }

    pub fn progress(&self) -> Option<(u64, u64, u64, u64)> {
        self.progress.as_ref().map(|p| {
            (
                p.planned.load(Ordering::Relaxed),
                p.completed.load(Ordering::Relaxed),
                p.rows.load(Ordering::Relaxed),
                p.bytes.load(Ordering::Relaxed),
            )
        })
    }

    pub fn enter(&self) -> ScanBudgetScope {
        ScanBudgetScope(CURRENT.replace(Some(self.clone())), PhantomData)
    }

    pub fn current() -> Self {
        Self::current_entered().unwrap_or_default()
    }

    /// Returns the entered budget, including an explicitly unlimited query scope.
    pub fn current_entered() -> Option<Self> {
        CURRENT.with_borrow(Clone::clone)
    }

    /// Reader charges accepted by the finite byte ledger, including partially completed scans.
    pub fn charged_bytes(&self) -> Option<u64> {
        self.ledgers
            .first()
            .map(|state| state.used.load(Ordering::Relaxed))
    }

    pub fn remaining(&self) -> Option<u64> {
        self.ledgers.iter().map(|state| state.remaining()).min()
    }

    pub fn with_remote_charge(mut self, charge: Option<RemoteScanCharge>) -> Self {
        self.remote_charges = charge.into_iter().collect();
        self
    }

    pub fn charge(&self, bytes: usize) -> Result<(), IoError> {
        self.lease_up_to(bytes as u64, bytes as u64).map(|_| ())
    }

    pub fn requires_scan_credit(&self) -> bool {
        !self.ledgers.is_empty() || !self.remote_charges.is_empty()
    }

    /// Reserve at least the current read and as much additional credit as fits.
    pub fn lease_up_to(&self, min_bytes: u64, desired_bytes: u64) -> Result<u64, IoError> {
        let mut reserved = desired_bytes.max(min_bytes);
        // A successful remote debit cannot be rolled back if a second one fails.
        if reserved > 0 && self.remote_charges.len() > 1 {
            return Err(IoError::invalid_sql(
                "A scan cannot debit multiple independent remote budgets",
            ));
        }
        // Remote debits are final. Never prepay speculative worker credit.
        if !self.remote_charges.is_empty() {
            reserved = min_bytes;
        }
        for (index, ledger) in self.ledgers.iter().enumerate() {
            let grant = ledger.lease(min_bytes, reserved);
            let unused = reserved - grant.as_ref().copied().unwrap_or(0);
            if unused > 0 {
                for prior in &self.ledgers[..index] {
                    prior.refund(unused);
                }
            }
            reserved = grant?;
        }
        if reserved > 0
            && let Some(remote) = self.remote_charges.first()
            && let Err(error) = usize::try_from(reserved)
                .map_err(|_| IoError::overflow("Scan debit exceeds address space"))
                .and_then(|bytes| remote(bytes))
        {
            self.refund(reserved);
            return Err(error);
        }
        Ok(reserved)
    }

    pub fn refund(&self, unused_bytes: u64) {
        if unused_bytes != 0
            && let Some((local, parents)) = self.ledgers.split_first()
        {
            let refund = local.refund(unused_bytes);
            for parent in parents {
                parent.refund(refund);
            }
        }
    }
}
