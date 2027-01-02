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

//! Worker loop, driver queue state, and scope completion guards for [`MorselThreadPool`].

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::pool::CpuCharge;
use crate::pool::DriverBlock;
use crate::pool::DriverTicket;
use crate::pool::MorselThreadPool;
use crate::pool::NodePoolScope;
use crate::pool::QuantumBudget;
use crate::pool::QuantumStep;
use crate::pool::nested_ns;
use crate::pool::node_pool_clone;
use crate::pool::profiling;
use crate::pool::replace_current_driver;
use crate::pool::replace_current_pipeline_driver;
use crate::pool::replace_driver_host;
use crate::pool::try_active_driver_host;

pub(crate) type ErasedFn =
    *const (dyn Fn(usize, &QuantumBudget<'_>) -> QuantumStep<()> + Sync + 'static);
pub(crate) struct Completion {
    pub(crate) remaining: usize,
    pub(crate) in_flight: usize,
    pub(crate) panic: Option<Box<dyn Any + Send>>,
    /// Set when the scope's caller unwinds: queued drivers were retired and
    /// in-flight claims retire after their current quantum.
    pub(crate) abandoned: bool,
}

/// Keeps a scope's stack frame alive until no worker can call its borrowed closure.
///
/// Declared after every local the erased closure borrows, so it drops first. When
/// the caller unwinds, it retires the scope's queued drivers and waits for in-flight
/// claims, which would otherwise read freed stack memory.
pub(crate) struct ScopeCompletion<'a> {
    pub(crate) shared: &'a PoolState,
    pub(crate) task: &'a Arc<ScopeTask>,
}

impl Drop for ScopeCompletion<'_> {
    fn drop(&mut self) {
        let task = self.task;
        let mut c = if std::thread::panicking() {
            let mut q = self.shared.queue.lock();
            q.ready.retain(|r| !Arc::ptr_eq(&r.task, task));
            q.waiting.retain(|(_, _, t, _)| !Arc::ptr_eq(t, task));
            let mut c = task.completion.lock();
            c.abandoned = true;
            // Every driver not in flight has just left the queues for good.
            c.remaining = c.in_flight;
            drop(q);
            c
        } else {
            task.completion.lock()
        };
        while c.remaining != 0 || c.in_flight != 0 {
            task.done_cv.wait(&mut c);
        }
        drop(c);
        let mut q = self.shared.queue.lock();
        q.clock.deactivate(&task.query.tenant);
        self.shared
            .active
            .store(q.clock.active_tenants(), Ordering::Relaxed);
    }
}

/// Retires a claimed driver if `run_claim` unwinds before settling it, so a scope
/// waiting on `remaining` and `in_flight` cannot hang.
struct ClaimSettlement<'a> {
    shared: &'a PoolState,
    task: &'a ScopeTask,
    settled: bool,
}

impl Drop for ClaimSettlement<'_> {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut c = self.task.completion.lock();
        c.in_flight -= 1;
        c.remaining -= 1;
        if c.remaining == 0 {
            self.task.done_cv.notify_all();
            self.shared.changed.notify_all();
        }
    }
}

pub(crate) enum Driver0State {
    Running,
    Ready(u64),
    Parked(goose_ir::task_path::Wait, u64),
}

pub(crate) struct Driver0Path {
    handle: goose_ir::task_path::ScopeHandle,
    state: Driver0State,
}

impl Driver0Path {
    pub(crate) fn new(handle: goose_ir::task_path::ScopeHandle) -> Self {
        Self {
            handle,
            state: Driver0State::Running,
        }
    }

    pub(crate) fn transition(&mut self, next: Driver0State) {
        let now = self.handle.now_ns();
        match self.state {
            Driver0State::Running => {}
            Driver0State::Ready(since) => {
                self.handle.add_wait(
                    goose_ir::task_path::Wait::PoolQueue,
                    now.saturating_sub(since),
                );
            }
            Driver0State::Parked(reason, since) => {
                self.handle.add_wait(reason, now.saturating_sub(since));
            }
        }
        self.state = match next {
            Driver0State::Running => Driver0State::Running,
            Driver0State::Ready(_) => Driver0State::Ready(now),
            Driver0State::Parked(reason, _) => Driver0State::Parked(reason, now),
        };
    }
}

/// Live query resources shared by worker claims and shuffle continuations.
/// Capture once at submission, independently of driver tuning and scheduling state.
pub(crate) struct QueryExecutionScope {
    node: Option<Arc<MorselThreadPool>>,
    context: Option<Arc<goose_ir::GlobalContext>>,
    pub(crate) tenant: goose_ir::TenantTag,
    deadline: goose_vector::QueryDeadline,
    scan_budget: goose_vector::ScanByteBudget,
}

impl QueryExecutionScope {
    // Simulation and credit continuations run on the query's bound pool.
    pub(crate) fn capture() -> Self {
        let node = node_pool_clone();
        let host = node
            .as_ref()
            .and_then(|p| p.host().cloned())
            .or_else(try_active_driver_host);
        let tenant = node
            .as_ref()
            .map_or_else(Default::default, |p| p.tenant().clone());
        Self::for_optional_host(host, tenant, node)
    }

    pub(crate) fn for_optional_host(
        context: Option<Arc<goose_ir::GlobalContext>>,
        tenant: goose_ir::TenantTag,
        node: Option<Arc<MorselThreadPool>>,
    ) -> Self {
        Self {
            context,
            tenant,
            node,
            deadline: goose_vector::QueryDeadline::current(),
            scan_budget: goose_vector::ScanByteBudget::current(),
        }
    }

    pub(crate) fn host(&self) -> Option<&Arc<goose_ir::GlobalContext>> {
        self.context.as_ref()
    }

    /// Install the submitting query for synchronous APIs that still read ambient state.
    #[must_use]
    pub(crate) fn enter(
        &self,
    ) -> (
        impl Drop,
        impl Drop,
        Option<goose_ir::GlobalContextGuard>,
        NodePoolScope,
    ) {
        let node = MorselThreadPool::enter_worker(self.node.clone());
        let context = self.context.as_ref().map(goose_ir::GlobalContext::enter);
        let deadline = self
            .deadline
            .replace_for_optional_host(self.context.clone());
        let scan = self.scan_budget.enter();
        (scan, deadline, context, node)
    }
}

pub(crate) struct ScopeTask {
    pub(crate) profile_pipeline: usize,
    pub(crate) profiling_active: bool,
    pub(crate) profile_owner: Option<goose_ir::timeline::OperatorContext>,
    pub(crate) flow_op: u32,
    pub(crate) driver0_path: Option<Mutex<Driver0Path>>,
    pub(crate) pool: std::sync::Weak<PoolState>,
    pub(crate) query: QueryExecutionScope,
    pub(crate) func: ErasedFn,
    pub(crate) nested: bool,
    pub(crate) worker_node: bool,
    pub(crate) completion: Mutex<Completion>,
    pub(crate) done_cv: Condvar,
}

// Safety: calls are made only from exclusive driver claims. The scoped caller
// keeps the Sync closure alive until every driver and in-flight claim has retired.
unsafe impl Send for ScopeTask {}
unsafe impl Sync for ScopeTask {}

pub(crate) struct Runnable {
    pub(crate) task: Arc<ScopeTask>,
    pub(crate) drivers: VecDeque<usize>,
}
pub(crate) struct QueueState {
    pub(crate) profiling: profiling::DriverQueues,
    pub(crate) running: BTreeMap<String, usize>,
    pub(crate) ready: VecDeque<Runnable>,
    pub(crate) waiting: Vec<(fastant::Instant, Option<DriverBlock>, Arc<ScopeTask>, usize)>,
    pub(crate) clock: goose_ir::WfqClock,
    pub(crate) shutdown: bool,
}
impl QueueState {
    pub(crate) fn start_driver(&mut self, tenant: &goose_ir::TenantTag) {
        if let Some(count) = self.running.get_mut(tenant.id()) {
            *count += 1;
        } else {
            self.running.insert(tenant.id().to_owned(), 1);
        }
    }
    pub(crate) fn stop_driver(&mut self, tenant: &goose_ir::TenantTag) {
        if let Some(count) = self.running.get_mut(tenant.id()) {
            *count -= 1;
            if *count == 0 {
                self.running.remove(tenant.id());
            }
        }
    }
    fn ready_driver(&mut self, task: Arc<ScopeTask>, driver: usize) {
        self.profiling.ready(task.profile_pipeline, driver);
        if driver == 0
            && let Some(d0) = &task.driver0_path
        {
            d0.lock().transition(Driver0State::Ready(0));
        }
        if let Some(entry) = self.ready.iter_mut().find(|r| Arc::ptr_eq(&r.task, &task)) {
            entry.drivers.push_back(driver);
        } else {
            self.ready.push_back(Runnable {
                task,
                drivers: VecDeque::from([driver]),
            });
        }
    }

    pub(crate) fn wake_due(&mut self) {
        if self.waiting.is_empty() {
            return;
        }
        let now = fastant::Instant::now();
        let mut i = 0;
        while i < self.waiting.len() {
            let (at, reason, _, _) = &self.waiting[i];
            if *at <= now
                || reason
                    .as_ref()
                    .and_then(DriverBlock::ticket)
                    .is_some_and(DriverTicket::changed)
            {
                let (_, _, task, d) = self.waiting.swap_remove(i);
                self.ready_driver(task, d);
            } else {
                i += 1;
            }
        }
    }

    pub(crate) fn claim(&mut self, nested_only: bool) -> Option<(Arc<ScopeTask>, usize)> {
        self.wake_due();
        let i = if self.ready.len() == 1 && (!nested_only || self.ready[0].task.nested) {
            0
        } else {
            self.ready
                .iter()
                .enumerate()
                .filter(|(_, r)| !nested_only || r.task.nested)
                .min_by_key(|(_, r)| {
                    (
                        self.clock.vruntime(r.task.query.tenant.id()),
                        !r.task.nested,
                    )
                })
                .map(|(i, _)| i)?
        };
        self.claim_at(i)
    }
    pub(crate) fn claim_at(&mut self, i: usize) -> Option<(Arc<ScopeTask>, usize)> {
        let mut runnable = self.ready.remove(i)?;
        let driver = runnable.drivers.pop_front()?;
        let task = runnable.task.clone();
        self.profiling.dispatch(task.profile_pipeline, driver);
        if !runnable.drivers.is_empty() {
            self.ready.push_back(runnable);
        }
        if task.worker_node {
            self.start_driver(&task.query.tenant);
        }
        task.completion.lock().in_flight += 1;
        Some((task, driver))
    }
}
pub(crate) struct PoolState {
    pub(crate) queue: Mutex<QueueState>,
    pub(crate) changed: Condvar,
    pub(crate) active: AtomicUsize,
    pub(crate) outer: AtomicUsize,
    /// Runs every scope cooperatively on its calling thread under this runtime.
    pub(crate) sim: Option<Arc<goose_ir::runtime::SimRuntime>>,
}

impl PoolState {
    pub(crate) fn new(sim: Option<Arc<goose_ir::runtime::SimRuntime>>) -> Self {
        Self {
            queue: Mutex::new(QueueState {
                profiling: Default::default(),
                running: BTreeMap::new(),
                ready: VecDeque::new(),
                waiting: Vec::new(),
                clock: goose_ir::WfqClock::new(2_000_000),
                shutdown: false,
            }),
            changed: Condvar::new(),
            active: AtomicUsize::new(0),
            outer: AtomicUsize::new(0),
            sim,
        }
    }

    pub(crate) fn contended(&self) -> bool {
        self.active.load(Ordering::Relaxed) > 1 || self.outer.load(Ordering::Relaxed) > 1
    }

    pub(crate) fn wait(&self, q: &mut parking_lot::MutexGuard<'_, QueueState>) {
        if let Some(at) = q.waiting.iter().map(|(at, _, _, _)| *at).min() {
            self.changed
                .wait_for(q, at.saturating_duration_since(fastant::Instant::now()));
        } else {
            self.changed.wait(q);
        }
    }
}

pub(crate) struct PausedDriver<'a>(pub(crate) &'a PoolState, pub(crate) &'a goose_ir::TenantTag);
impl Drop for PausedDriver<'_> {
    fn drop(&mut self) {
        self.0.queue.lock().start_driver(self.1);
    }
}

pub(crate) struct OuterScope<'a>(pub(crate) &'a AtomicUsize);
impl Drop for OuterScope<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn with_driver<T>(
    pool: &PoolState,
    query: &QueryExecutionScope,
    pipeline: usize,
    driver: usize,
    run: impl FnOnce() -> T,
) -> T {
    let _query_cpu = query.scan_budget.enter_query_cpu();
    struct Restore(
        Option<(*const PoolState, goose_ir::TenantTag)>,
        Option<Arc<goose_ir::GlobalContext>>,
        Option<(usize, usize)>,
    );
    impl Drop for Restore {
        fn drop(&mut self) {
            replace_current_pipeline_driver(self.2);
            replace_driver_host(self.1.take());
            replace_current_driver(self.0.take());
        }
    }
    let _guard = Restore(
        replace_current_driver(Some((std::ptr::from_ref(pool), query.tenant.clone()))),
        replace_driver_host(query.context.clone()),
        replace_current_pipeline_driver(Some((pipeline, driver))),
    );
    run()
}

pub(crate) fn worker_loop(shared: &PoolState) {
    let mut q = shared.queue.lock();
    loop {
        if q.shutdown {
            return;
        }
        if let Some((task, driver)) = q.claim(false) {
            drop(q);
            run_claim(shared, &task, driver, false);
            // Release the task outside the queue lock so dropping a pool handle
            // retained by the task cannot re-enter `shared.queue` on this thread.
            drop(task);
            q = shared.queue.lock();
        } else {
            goose_ir::timeline::worker_park(true);
            shared.wait(&mut q);
            goose_ir::timeline::worker_park(false);
        }
    }
}

pub(crate) fn run_claim(shared: &PoolState, task: &Arc<ScopeTask>, driver: usize, external: bool) {
    let mut settlement = ClaimSettlement {
        shared,
        task,
        settled: false,
    };
    let _query = task.query.enter();
    let _flow_op = (task.flow_op != goose_vector::NO_FLOW_OP)
        .then(|| goose_vector::enter_thread_flow_op(task.flow_op));
    let start = fastant::Instant::now();
    let budget = QuantumBudget {
        shared,
        tenant: &task.query.tenant,
        start,
        external,
        task: Some(task),
        nested_ns: nested_ns(),
        sim: None,
    };
    let cpu = task
        .worker_node
        .then(|| CpuCharge::start_for_host(task.query.host().map(Arc::as_ref)));
    // Safety: the caller observes both remaining and in_flight under completion.lock().
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _driver = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Driver {
            pipeline: task.profile_pipeline,
            driver,
            owner: task.profile_owner,
        });
        with_driver(shared, &task.query, task.profile_pipeline, driver, || {
            if driver == 0
                && let Some(d0) = &task.driver0_path
            {
                d0.lock().transition(Driver0State::Running);
            }
            unsafe { (&*task.func)(driver, &budget) }
        })
    }));
    let quantum_end_ns = if driver == 0 {
        task.driver0_path
            .as_ref()
            .map(|d0| d0.lock().handle.now_ns())
    } else {
        None
    };
    let elapsed = cpu
        .map_or_else(
            || budget.elapsed_ns(),
            |c| c.elapsed_for_host(task.query.host().map(Arc::as_ref)),
        )
        .max(1);
    let mut next = match result {
        Ok(step) => step,
        Err(payload) => {
            let mut completion = task.completion.lock();
            if completion.panic.is_none() {
                completion.panic = Some(payload);
            } else {
                drop(completion);
                // A payload destructor can re-enter the scheduler or itself panic.
                if let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                    std::mem::forget(nested);
                }
            }
            QuantumStep::Done
        }
    };
    let mut q = shared.queue.lock();
    if let (Some(end_ns), Some(d0)) = (quantum_end_ns, &task.driver0_path) {
        let d0 = d0.lock();
        let settle_gap = d0.handle.now_ns().saturating_sub(end_ns);
        d0.handle.add_os_off_cpu(settle_gap);
    }
    let mut c = task.completion.lock();
    if task.worker_node {
        q.stop_driver(&task.query.tenant);
    }
    q.clock.charge(&task.query.tenant, elapsed);
    if c.abandoned {
        next = QuantumStep::Done;
    }
    match next {
        QuantumStep::Continue(()) => {
            q.ready_driver(task.clone(), driver);
            shared.changed.notify_all();
        }
        QuantumStep::Wait((), delay) => {
            if driver == 0
                && let Some(d0) = &task.driver0_path
            {
                d0.lock().transition(Driver0State::Parked(
                    goose_ir::task_path::Wait::PoolQueue,
                    0,
                ));
            }
            q.profiling.park(task, driver, delay, None);
            let at = fastant::Instant::now() + delay;
            let earlier = q.waiting.iter().all(|(old, _, _, _)| *old > at);
            q.waiting.push((at, None, task.clone(), driver));
            if earlier {
                shared.changed.notify_all();
            }
        }
        QuantumStep::Blocked((), reason) => {
            if driver == 0
                && let Some(d0) = &task.driver0_path
            {
                d0.lock()
                    .transition(Driver0State::Parked(reason.task_wait(), 0));
            }
            q.profiling
                .park(task, driver, reason.timeout(), Some(&reason));
            q.waiting.push((
                fastant::Instant::now() + reason.timeout(),
                Some(reason),
                task.clone(),
                driver,
            ));
            shared.changed.notify_all();
        }
        QuantumStep::Done => {
            c.remaining -= 1;
            if c.remaining == 0 {
                task.done_cv.notify_all();
                shared.changed.notify_all();
            }
        }
    }
    c.in_flight -= 1;
    settlement.settled = true;
}

#[cfg(feature = "test-utils")]
#[derive(Clone)]
pub(crate) struct DetachedScopeFixture {
    state: Arc<PoolState>,
    task: Arc<ScopeTask>,
}

#[cfg(feature = "test-utils")]
impl DetachedScopeFixture {
    pub(crate) fn new(remaining: usize, in_flight: usize) -> Self {
        let state = Arc::new(PoolState::new(None));
        let query = QueryExecutionScope::capture();
        state.queue.lock().clock.activate(&query.tenant);
        let func: &'static (dyn Fn(usize, &QuantumBudget<'_>) -> QuantumStep<()> + Sync) =
            Box::leak(Box::new(|_: usize, _: &QuantumBudget<'_>| {
                QuantumStep::Continue(())
            }));
        let task = Arc::new(ScopeTask {
            profile_pipeline: 0,
            profiling_active: false,
            profile_owner: None,
            flow_op: goose_vector::NO_FLOW_OP,
            driver0_path: None,
            pool: Arc::downgrade(&state),
            query,
            func: std::ptr::from_ref(func),
            nested: false,
            worker_node: false,
            completion: Mutex::new(Completion {
                remaining,
                in_flight,
                panic: None,
                abandoned: false,
            }),
            done_cv: Condvar::new(),
        });
        Self { state, task }
    }

    pub(crate) fn push_ready(&self, drivers: &[usize]) {
        self.state.queue.lock().ready.push_back(Runnable {
            task: self.task.clone(),
            drivers: drivers.iter().copied().collect(),
        });
    }

    pub(crate) fn unwind_scope_completion(&self) {
        let _completion = ScopeCompletion {
            shared: &self.state,
            task: &self.task,
        };
        panic!("caller unwinds while a driver is in flight");
    }

    pub(crate) fn unwind_claim_settlement(&self) {
        let _settlement = ClaimSettlement {
            shared: &self.state,
            task: &self.task,
            settled: false,
        };
        panic!("scheduler bookkeeping failed");
    }

    pub(crate) fn notify_done_cv(&self) -> bool {
        self.task.done_cv.notify_one()
    }

    pub(crate) fn completion_state(&self) -> (bool, usize, usize) {
        let c = self.task.completion.lock();
        (c.abandoned, c.remaining, c.in_flight)
    }

    pub(crate) fn queue_state(&self) -> (bool, bool, usize) {
        let q = self.state.queue.lock();
        (
            q.ready.is_empty(),
            q.waiting.is_empty(),
            q.clock.active_tenants(),
        )
    }

    pub(crate) fn run_claim(&self, driver: usize, nested: bool) {
        run_claim(&self.state, &self.task, driver, nested);
    }
}
