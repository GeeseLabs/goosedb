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

//! Bounded query execution thread pool and isolated control-plane cancel/IO pools.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use parking_lot::Mutex;

use super::CANCELLED;
use super::StopReason;
use crate::ControlError;
use crate::WorkloadClass;
use crate::cluster::monotonic_now_ns;

/// Number of execution slots reserved exclusively for [`WorkloadClass::Interactive`] queries
/// when total pool concurrency is at least `2`, preventing heavy batch/maintenance jobs from
/// filling every worker slot and head-of-line blocking short interactive queries.
pub(crate) fn interactive_reserved_slots(max_workers: usize) -> usize {
    if max_workers >= 2 {
        (max_workers / 4).max(1)
    } else {
        0
    }
}

fn non_interactive_cap(max_workers: usize) -> usize {
    max_workers.saturating_sub(interactive_reserved_slots(max_workers))
}

struct QueuedPoolTask {
    seq: u64,
    job_id: Option<String>,
    class: WorkloadClass,
    sched_tenant: goose_ir::TenantTag,
    run: Box<dyn FnOnce() + Send + 'static>,
}

struct QueryPoolQueue {
    next_seq: u64,
    tasks: Vec<QueuedPoolTask>,
    clock: goose_ir::WfqClock,
    live_workers: usize,
    running_jobs: usize,
    running_non_interactive: usize,
    sync_waiters: usize,
    closed: bool,
}

impl QueryPoolQueue {
    fn can_run(&self, class: WorkloadClass, max_workers: usize) -> bool {
        if self.running_jobs >= max_workers {
            return false;
        }
        match class {
            WorkloadClass::Interactive => true,
            WorkloadClass::Batch | WorkloadClass::Maintain => {
                self.running_non_interactive < non_interactive_cap(max_workers)
            }
        }
    }

    fn pop_next_eligible(&mut self, max_workers: usize) -> Option<QueuedPoolTask> {
        let idx = self
            .tasks
            .iter()
            .enumerate()
            .filter(|(_, task)| self.can_run(task.class, max_workers))
            .min_by_key(|(_, task)| {
                (
                    self.clock.vruntime(task.sched_tenant.id()),
                    Reverse(task.sched_tenant.weight()),
                    task.seq,
                )
            })
            .map(|(i, _)| i)?;
        Some(self.tasks.remove(idx))
    }

    fn runnable_demand(&self, max_workers: usize) -> usize {
        let non_interactive_room =
            non_interactive_cap(max_workers).saturating_sub(self.running_non_interactive);
        let non_interactive_queued = self
            .tasks
            .iter()
            .filter(|task| task.class != WorkloadClass::Interactive)
            .count();
        let interactive_queued = self.tasks.len().saturating_sub(non_interactive_queued);
        let runnable_queued = non_interactive_queued
            .min(non_interactive_room)
            .saturating_add(interactive_queued);
        self.running_jobs.saturating_add(runnable_queued)
    }
}

struct QueryPoolState {
    thread_name: &'static str,
    max_workers: usize,
    queue: Mutex<QueryPoolQueue>,
    wake: parking_lot::Condvar,
}

pub(super) struct QueryExecutionPool {
    state: Arc<QueryPoolState>,
}

pub(super) struct SyncExecSlotGuard {
    state: Arc<QueryPoolState>,
    class: WorkloadClass,
    sched_tenant: goose_ir::TenantTag,
    started_ns: u64,
}

impl Drop for SyncExecSlotGuard {
    fn drop(&mut self) {
        let elapsed_ms = (monotonic_now_ns().saturating_sub(self.started_ns) / 1_000_000).max(1);
        let mut q = self.state.queue.lock();
        q.running_jobs = q.running_jobs.saturating_sub(1);
        if self.class != WorkloadClass::Interactive {
            q.running_non_interactive = q.running_non_interactive.saturating_sub(1);
        }
        q.clock.charge(&self.sched_tenant, elapsed_ms);
        q.clock.deactivate(&self.sched_tenant);
        self.state.wake.notify_all();
    }
}

impl QueryExecutionPool {
    pub(super) fn new(max_workers: usize) -> Self {
        Self::named(max_workers, "goose-query-exec")
    }

    fn named(max_workers: usize, thread_name: &'static str) -> Self {
        Self {
            state: Arc::new(QueryPoolState {
                thread_name,
                max_workers: max_workers.max(1),
                queue: Mutex::new(QueryPoolQueue {
                    next_seq: 0,
                    tasks: Vec::new(),
                    clock: goose_ir::WfqClock::new(1_000),
                    live_workers: 0,
                    running_jobs: 0,
                    running_non_interactive: 0,
                    sync_waiters: 0,
                    closed: false,
                }),
                wake: parking_lot::Condvar::new(),
            }),
        }
    }

    pub(super) fn submit(
        &self,
        job_id: Option<String>,
        task: impl FnOnce() + Send + 'static,
    ) -> Result<(), std::io::Error> {
        self.submit_with_class(job_id, WorkloadClass::Interactive, task)
    }

    pub(super) fn submit_with_class(
        &self,
        job_id: Option<String>,
        class: WorkloadClass,
        task: impl FnOnce() + Send + 'static,
    ) -> Result<(), std::io::Error> {
        let sched_tenant = class.scheduling_tenant(&goose_ir::TenantTag::current());
        let mut q = self.state.queue.lock();
        q.next_seq = q.next_seq.wrapping_add(1);
        let seq = q.next_seq;
        q.clock.activate(&sched_tenant);
        q.tasks.push(QueuedPoolTask {
            seq,
            job_id,
            class,
            sched_tenant,
            run: Box::new(task),
        });
        let demand = q.runnable_demand(self.state.max_workers);
        let should_spawn = q.live_workers < self.state.max_workers && demand > q.live_workers;
        if should_spawn {
            q.live_workers += 1;
            let state = Arc::clone(&self.state);
            let name = state.thread_name;
            drop(q);
            if let Err(err) = std::thread::Builder::new()
                .name(name.into())
                .spawn(move || Self::worker_loop(state))
            {
                let rolled_back = {
                    let mut q = self.state.queue.lock();
                    q.live_workers = q.live_workers.saturating_sub(1);
                    if q.live_workers == 0 {
                        let removed = q
                            .tasks
                            .iter()
                            .rposition(|entry| entry.seq == seq)
                            .map(|pos| q.tasks.remove(pos));
                        if let Some(ref task) = removed {
                            q.clock.deactivate(&task.sched_tenant);
                        }
                        self.state.wake.notify_all();
                        Some(removed)
                    } else {
                        self.state.wake.notify_all();
                        None
                    }
                };
                if let Some(removed) = rolled_back {
                    // Drop the task (and any JobReservation it owns) outside the pool lock.
                    drop(removed);
                    return Err(err);
                }
            }
        } else {
            self.state.wake.notify_all();
        }
        Ok(())
    }

    /// Removes a queued (not yet started) job task so cancellation releases its admission slot
    /// and pinned resources immediately while running slots are occupied.
    pub(super) fn cancel_queued(&self, job_id: &str) -> Option<Box<dyn FnOnce() + Send + 'static>> {
        let mut q = self.state.queue.lock();
        let pos = q
            .tasks
            .iter()
            .position(|entry| entry.job_id.as_deref() == Some(job_id))?;
        let removed = q.tasks.remove(pos);
        q.clock.deactivate(&removed.sched_tenant);
        self.state.wake.notify_all();
        Some(removed.run)
    }

    pub(super) fn wake_all(&self) {
        self.state.wake.notify_all();
    }

    pub(super) fn acquire_sync_slot_with_class(
        &self,
        class: WorkloadClass,
        flag: Option<&AtomicBool>,
        deadline: goose_vector::QueryDeadline,
    ) -> exn::Result<SyncExecSlotGuard, ControlError> {
        let sched_tenant = class.scheduling_tenant(&goose_ir::TenantTag::current());
        let mut q = self.state.queue.lock();
        q.sync_waiters = q.sync_waiters.saturating_add(1);
        q.clock.activate(&sched_tenant);
        let result = loop {
            if flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                break Err(ControlError::cancelled(CANCELLED).into());
            }
            if deadline.remaining_ms() == Some(0) {
                break Err(StopReason::Timeout.error().into());
            }
            if q.can_run(class, self.state.max_workers) {
                q.running_jobs += 1;
                if class != WorkloadClass::Interactive {
                    q.running_non_interactive += 1;
                }
                break Ok(SyncExecSlotGuard {
                    state: Arc::clone(&self.state),
                    class,
                    sched_tenant: sched_tenant.clone(),
                    started_ns: monotonic_now_ns(),
                });
            }
            let wait = deadline
                .remaining_ms()
                .map_or(Duration::from_millis(25), |ms| {
                    Duration::from_millis(ms.min(25))
                });
            self.state.wake.wait_for(&mut q, wait);
        };
        q.sync_waiters = q.sync_waiters.saturating_sub(1);
        if result.is_err() {
            q.clock.deactivate(&sched_tenant);
        }
        result
    }

    fn worker_loop(state: Arc<QueryPoolState>) {
        loop {
            let task = {
                let mut q = state.queue.lock();
                loop {
                    if let Some(task) = q.pop_next_eligible(state.max_workers) {
                        q.running_jobs += 1;
                        if task.class != WorkloadClass::Interactive {
                            q.running_non_interactive += 1;
                        }
                        break Some(task);
                    }
                    if q.closed && q.tasks.is_empty() {
                        q.live_workers = q.live_workers.saturating_sub(1);
                        break None;
                    }
                    let waited = state.wake.wait_for(&mut q, Duration::from_secs(30));
                    if waited.timed_out() && q.tasks.is_empty() {
                        q.live_workers = q.live_workers.saturating_sub(1);
                        break None;
                    }
                }
            };
            let Some(task) = task else {
                return;
            };
            let started_ns = monotonic_now_ns();
            let class = task.class;
            let sched_tenant = task.sched_tenant;
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task.run));
            let elapsed_ms = (monotonic_now_ns().saturating_sub(started_ns) / 1_000_000).max(1);
            let mut q = state.queue.lock();
            q.running_jobs = q.running_jobs.saturating_sub(1);
            if class != WorkloadClass::Interactive {
                q.running_non_interactive = q.running_non_interactive.saturating_sub(1);
            }
            q.clock.charge(&sched_tenant, elapsed_ms);
            q.clock.deactivate(&sched_tenant);
            state.wake.notify_all();
        }
    }

    pub(super) fn running_jobs(&self) -> usize {
        self.state.queue.lock().running_jobs
    }

    pub(super) fn queued_jobs(&self) -> usize {
        let q = self.state.queue.lock();
        q.tasks.len().saturating_add(q.sync_waiters)
    }
}

impl Drop for QueryExecutionPool {
    fn drop(&mut self) {
        let mut q = self.state.queue.lock();
        q.closed = true;
        self.state.wake.notify_all();
    }
}

fn control_cancel_pool() -> &'static QueryExecutionPool {
    static POOL: std::sync::OnceLock<QueryExecutionPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| QueryExecutionPool::named(4, "goose-control-cancel"))
}

fn control_io_pool() -> &'static QueryExecutionPool {
    static POOL: std::sync::OnceLock<QueryExecutionPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| QueryExecutionPool::named(8, "goose-control-io"))
}

async fn run_on_pool<F, T>(pool: &'static QueryExecutionPool, run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let (tx, mut rx) = asyncband::mpsc::bounded::<Result<T, &'static str>>(1);
    if pool
        .submit(None, move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _tenant = tenant.enter();
                let _context = global.enter();
                run()
            }))
            .map_err(|_| "control task panicked");
            let _ = tx.try_send(outcome);
        })
        .is_err()
    {
        return Err("control worker spawn failed");
    }
    rx.recv()
        .await
        .map_err(|_| "control task cancelled")
        .and_then(|res| res)
}

pub(crate) async fn spawn_control_cancel<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    run_on_pool(control_cancel_pool(), run).await
}

pub(crate) async fn spawn_control_io_blocking<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    run_on_pool(control_io_pool(), run).await
}

pub(crate) fn submit_control_cancel(run: impl FnOnce() + Send + 'static) {
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    if let Err(err) = control_cancel_pool().submit(None, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _tenant = tenant.enter();
            let _context = global.enter();
            run();
        }));
    }) {
        log::warn!("Failed to schedule background control cancellation: {err}");
    }
}
