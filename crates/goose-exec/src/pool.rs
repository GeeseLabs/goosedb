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

//! Schedule drivers on a shared [`MorselThreadPool`]. The morsel dispatcher
//! assigns scan work and driver credits control when a task can resume.

pub(crate) mod credit;
pub(crate) mod morsel;
pub(crate) mod profiling;
pub(crate) mod sim;

use std::any::Any;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::task_path::Wait;
use parking_lot::Condvar;
use parking_lot::Mutex;

pub(crate) use self::profiling::DriverUsage;

thread_local! {
    static NODE_POOL: RefCell<Option<Arc<MorselThreadPool>>> = const { RefCell::new(None) };
    static NESTED_CPU: Cell<u64> = const { Cell::new(0) };
    static DELEGATED_CPU: Cell<u64> = const { Cell::new(0) };
    static WORKER_POOL: Cell<*const PoolState> = const { Cell::new(std::ptr::null()) };
    static NESTED_NS: Cell<u64> = const { Cell::new(0) };
    static CURRENT_DRIVER: RefCell<Option<(*const PoolState, goose_ir::TenantTag)>> = const { RefCell::new(None) };
    static CURRENT_PIPELINE_DRIVER: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

/// Returns the active `(pipeline_id, driver_id)` on the current worker thread, even when
/// timeline profiling is not enabled.
#[inline]
#[cfg(feature = "test-utils")]
pub(crate) fn current_pipeline_driver() -> Option<(usize, usize)> {
    CURRENT_PIPELINE_DRIVER.get()
}

pub(crate) struct NodePoolScope(Option<Arc<MorselThreadPool>>);
impl Drop for NodePoolScope {
    fn drop(&mut self) {
        NODE_POOL.set(self.0.take());
    }
}

#[derive(Clone, Copy)]
struct ThreadTimer {
    cpu: Option<u64>,
    wall: fastant::Instant,
}
impl ThreadTimer {
    fn start() -> Self {
        Self {
            cpu: goose_ir::GlobalContext::current().thread_cpu_time_ns(),
            wall: fastant::Instant::now(),
        }
    }
    fn elapsed(self) -> u64 {
        self.cpu
            .and_then(|start| {
                goose_ir::GlobalContext::current()
                    .thread_cpu_time_ns()
                    .map(|end| end.saturating_sub(start))
            })
            .unwrap_or_else(|| self.wall.elapsed().as_nanos() as u64)
    }
}

#[derive(Clone, Copy)]
struct CpuCharge {
    start: ThreadTimer,
    nested: u64,
    delegated: u64,
}
impl CpuCharge {
    fn start() -> Self {
        Self {
            start: ThreadTimer::start(),
            nested: NESTED_CPU.get(),
            delegated: DELEGATED_CPU.get(),
        }
    }
    fn elapsed(self) -> u64 {
        self.start
            .elapsed()
            .saturating_sub(NESTED_CPU.get().saturating_sub(self.nested))
            .saturating_add(DELEGATED_CPU.get().saturating_sub(self.delegated))
    }
}

pub(crate) const DEFAULT_CPU_QUANTUM_NS: u64 = 2_500_000;

/// A producer advances this generation when input or output credit changes.
/// A generation observed before polling closes the check-to-park race.
#[derive(Default)]
pub struct DriverSignal {
    generation: std::sync::atomic::AtomicU64,
    pools: Mutex<SignalListeners>,
    local: Condvar,
}

#[derive(Default)]
struct SignalListeners {
    pools: Vec<std::sync::Weak<PoolState>>,
    profiled_waits: Vec<std::sync::Weak<std::sync::atomic::AtomicU64>>,
}

impl DriverSignal {
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(crate) fn notify(&self) {
        let subscribers = {
            let mut listeners = self.pools.lock();
            self.generation.fetch_add(1, Ordering::Release);
            if !listeners.profiled_waits.is_empty()
                && let Some(at) = goose_ir::timeline::timestamp()
            {
                for wake in listeners
                    .profiled_waits
                    .drain(..)
                    .filter_map(|w| w.upgrade())
                {
                    wake.store(at, Ordering::Release);
                }
            }
            std::mem::take(&mut listeners.pools)
        };
        self.local.notify_all();
        for pool in subscribers.into_iter().filter_map(|p| p.upgrade()) {
            let _queue = pool.queue.lock();
            pool.changed.notify_all();
        }
    }
}

struct PoolIoWaker {
    pool: std::sync::Weak<PoolState>,
    wake: Option<std::sync::Weak<std::sync::atomic::AtomicU64>>,
}

impl goose_vector::IoSignalWaker for PoolIoWaker {
    fn wake(&self) {
        if let Some(wake) = self.wake.as_ref().and_then(|w| w.upgrade())
            && let Some(at) = goose_ir::timeline::timestamp()
        {
            wake.store(at, Ordering::Release);
        }
        if let Some(pool) = self.pool.upgrade() {
            let _queue = pool.queue.lock();
            pool.changed.notify_all();
        }
    }
}

#[derive(Default)]
struct LocalIoWaiter {
    notified: Mutex<bool>,
    cv: Condvar,
}

impl goose_vector::IoSignalWaker for LocalIoWaiter {
    fn wake(&self) {
        *self.notified.lock() = true;
        self.cv.notify_all();
    }
}

#[derive(Clone)]
enum TicketSource {
    Pool(Arc<DriverSignal>),
    Io(Arc<dyn goose_vector::IoWakeSignal>),
}

#[derive(Clone)]
pub struct DriverTicket {
    source: TicketSource,
    observed: u64,
    /// A wait limit of the blocked source on the context's monotonic clock, such as a
    /// capacity timeout. A simulated scheduler wakes the driver there to observe it.
    until_ns: Option<u64>,
}

impl DriverTicket {
    pub(crate) fn new(signal: &Arc<DriverSignal>, observed: u64) -> Self {
        Self {
            source: TicketSource::Pool(signal.clone()),
            observed,
            until_ns: None,
        }
    }

    pub(crate) fn from_io(signal: Arc<dyn goose_vector::IoWakeSignal>, observed: u64) -> Self {
        Self {
            source: TicketSource::Io(signal),
            observed,
            until_ns: None,
        }
    }

    fn subscribe(
        &self,
        pool: &std::sync::Weak<PoolState>,
        wake: Option<&Arc<std::sync::atomic::AtomicU64>>,
    ) {
        match &self.source {
            TicketSource::Pool(signal) => {
                let mut listeners = signal.pools.lock();
                if self.changed() {
                    if let Some(wake) = wake {
                        // The signal arrived before registration. This driver is ready at park
                        // time.
                        wake.store(0, Ordering::Release);
                    }
                    return;
                }
                if !listeners.pools.iter().any(|p| p.ptr_eq(pool)) {
                    listeners.pools.push(pool.clone());
                }
                if let Some(wake) = wake {
                    listeners.profiled_waits.retain(|w| w.strong_count() != 0);
                    listeners.profiled_waits.push(Arc::downgrade(wake));
                }
            }
            TicketSource::Io(signal) => {
                let waker = Arc::new(PoolIoWaker {
                    pool: pool.clone(),
                    wake: wake.map(Arc::downgrade),
                });
                if !signal.subscribe(waker, self.observed)
                    && let Some(wake) = wake
                {
                    wake.store(0, Ordering::Release);
                }
            }
        }
    }

    fn changed(&self) -> bool {
        match &self.source {
            TicketSource::Pool(signal) => signal.generation() != self.observed,
            TicketSource::Io(signal) => signal.generation() != self.observed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverBlockKind {
    ScanIo,
    SinkIo,

    ExchangeInput,
    OutputCredit,
}

#[derive(Clone)]
pub struct DriverBlock {
    pub kind: DriverBlockKind,
    pub ticket: Option<DriverTicket>,
}

impl DriverBlock {
    pub fn scan_io(ticket: Option<DriverTicket>) -> Self {
        Self {
            kind: DriverBlockKind::ScanIo,
            ticket,
        }
    }

    pub fn sink_io(ticket: Option<DriverTicket>) -> Self {
        Self {
            kind: DriverBlockKind::SinkIo,
            ticket,
        }
    }

    pub fn exchange_input(ticket: Option<DriverTicket>) -> Self {
        Self {
            kind: DriverBlockKind::ExchangeInput,
            ticket,
        }
    }

    pub fn output_credit(ticket: Option<DriverTicket>) -> Self {
        Self {
            kind: DriverBlockKind::OutputCredit,
            ticket,
        }
    }

    fn state(&self) -> &'static str {
        match self.kind {
            DriverBlockKind::ScanIo => "scan IO",
            DriverBlockKind::SinkIo => "sink IO",
            DriverBlockKind::ExchangeInput => "exchange input",
            DriverBlockKind::OutputCredit => "output credit",
        }
    }
    fn ticket(&self) -> Option<&DriverTicket> {
        self.ticket.as_ref()
    }
    fn timeout(&self) -> Duration {
        // A source without notifications must be polled. Notified drivers
        // still revisit deadlines and external cancellation during silence.
        const CANCELLATION_RECHECK: Duration = Duration::from_millis(50);
        const UNNOTIFIED_POLL: Duration = Duration::from_millis(2);
        if self.ticket().is_some() {
            CANCELLATION_RECHECK
        } else {
            UNNOTIFIED_POLL
        }
    }
    fn task_wait(&self) -> goose_ir::task_path::Wait {
        match self.kind {
            DriverBlockKind::ScanIo => Wait::ScanIo,
            DriverBlockKind::ExchangeInput => Wait::Input,
            DriverBlockKind::SinkIo | DriverBlockKind::OutputCredit => Wait::Credit,
        }
    }
    fn sampled_wait(&self) -> Option<goose_ir::task_path::Interval> {
        Some(goose_ir::task_path::wait(self.task_wait()))
    }
    pub(crate) fn wait_local(&self) {
        if goose_ir::runtime::simulation_installed() {
            let context = goose_ir::GlobalContext::current();
            if let Some(runtime) = context.simulation() {
                return sim::wait_local(runtime, self);
            }
        }
        if let Some(t) = self.ticket() {
            match &t.source {
                TicketSource::Pool(signal) => {
                    let mut guard = signal.pools.lock();
                    if !t.changed() {
                        let _wait = goose_ir::timeline::enter(|| {
                            goose_ir::timeline::Activity::Wait(self.state())
                        });
                        let _sample = self.sampled_wait();
                        signal.local.wait_for(&mut guard, self.timeout());
                    }
                }
                TicketSource::Io(signal) => {
                    if !t.changed() {
                        let waiter = Arc::new(LocalIoWaiter::default());
                        let waiter_dyn: Arc<dyn goose_vector::IoSignalWaker> =
                            Arc::clone(&waiter) as _;
                        if signal.subscribe(waiter_dyn, t.observed) {
                            let mut notified = waiter.notified.lock();
                            if !*notified && !t.changed() {
                                let _wait = goose_ir::timeline::enter(|| {
                                    goose_ir::timeline::Activity::Wait(self.state())
                                });
                                let _sample = self.sampled_wait();
                                waiter.cv.wait_for(&mut notified, self.timeout());
                            }
                        }
                    }
                }
            }
        } else {
            let _wait =
                goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Wait(self.state()));
            let _sample = self.sampled_wait();
            std::thread::sleep(self.timeout());
        }
    }
}

pub enum QuantumStep<S> {
    Continue(S),
    Wait(S, Duration),
    Blocked(S, DriverBlock),
    Done,
}

/// Disengage the outer driver's timer while a nested scope executes or waits.
struct NestedTimer {
    cpu: Option<ThreadTimer>,
    previous_cpu: u64,
    start: fastant::Instant,
    previous: u64,
}
impl Drop for NestedTimer {
    fn drop(&mut self) {
        if let Some(cpu) = self.cpu {
            NESTED_CPU.set(self.previous_cpu.saturating_add(cpu.elapsed()));
        }
        NESTED_NS.set(
            self.previous
                .saturating_add(self.start.elapsed().as_nanos() as u64),
        );
    }
}
pub struct QuantumBudget<'a> {
    shared: &'a PoolState,
    tenant: &'a goose_ir::TenantTag,
    start: fastant::Instant,
    external: bool,
    task: Option<&'a ScopeTask>,
    nested_ns: u64,
    /// Logical work budget when the pool runs under a simulation runtime.
    sim: Option<&'a sim::SimQuantum>,
}

impl QuantumBudget<'_> {
    /// The simulated quantum this budget draws on, shared with a credit continuation
    /// that runs inside it.
    fn simulated(&self) -> Option<&sim::SimQuantum> {
        self.sim
    }

    fn elapsed_ns(&self) -> u64 {
        (self.start.elapsed().as_nanos() as u64)
            .saturating_sub(NESTED_NS.get().saturating_sub(self.nested_ns))
    }
    #[inline]
    pub fn should_yield(&self) -> bool {
        if let Some(quantum) = self.sim {
            return quantum.tick();
        }
        let tenants = self.shared.active.load(Ordering::Relaxed);
        if tenants <= 1 && self.shared.outer.load(Ordering::Relaxed) <= 1 {
            return false;
        }
        let elapsed = self.elapsed_ns();
        if elapsed < DEFAULT_CPU_QUANTUM_NS {
            return false;
        }
        if self.external && tenants > 1 {
            return true;
        }
        let q = self.shared.queue.lock();
        let id = self.tenant.id();
        let projected = q
            .clock
            .vruntime(id)
            .saturating_add(goose_ir::wfq::cost_to_vdelta(elapsed, q.clock.weight(id)));
        q.ready.iter().any(|scope| {
            if scope.task.query.tenant.id() == id {
                self.task
                    .is_none_or(|task| !std::ptr::eq(task, scope.task.as_ref()))
            } else {
                q.clock.vruntime(scope.task.query.tenant.id()) < projected
            }
        })
    }
}

type ErasedFn = *const (dyn Fn(usize, &QuantumBudget<'_>) -> QuantumStep<()> + Sync + 'static);
struct Completion {
    remaining: usize,
    in_flight: usize,
    panic: Option<Box<dyn Any + Send>>,
    /// Set when the scope's caller unwinds: queued drivers were retired and
    /// in-flight claims retire after their current quantum.
    abandoned: bool,
}

/// Keeps a scope's stack frame alive until no worker can call its borrowed closure.
///
/// Declared after every local the erased closure borrows, so it drops first. When
/// the caller unwinds, it retires the scope's queued drivers and waits for in-flight
/// claims, which would otherwise read freed stack memory.
struct ScopeCompletion<'a> {
    shared: &'a PoolState,
    task: &'a Arc<ScopeTask>,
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

enum Driver0State {
    Running,
    Ready(u64),
    Parked(goose_ir::task_path::Wait, u64),
}

struct Driver0Path {
    handle: goose_ir::task_path::ScopeHandle,
    state: Driver0State,
}

impl Driver0Path {
    fn new(handle: goose_ir::task_path::ScopeHandle) -> Self {
        Self {
            handle,
            state: Driver0State::Running,
        }
    }

    fn transition(&mut self, next: Driver0State) {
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
struct QueryExecutionScope {
    node: Option<Arc<MorselThreadPool>>,
    context: Arc<goose_ir::GlobalContext>,
    tenant: goose_ir::TenantTag,
    deadline: goose_vector::QueryDeadline,
    scan_budget: goose_vector::ScanByteBudget,
}

impl QueryExecutionScope {
    // Simulation and credit continuations run on the query's bound pool.
    fn capture() -> Self {
        let node = NODE_POOL.with_borrow(Clone::clone);
        let tenant = node
            .as_ref()
            .map_or_else(Default::default, |p| p.tenant.clone());
        Self::new(tenant, node)
    }

    fn new(tenant: goose_ir::TenantTag, node: Option<Arc<MorselThreadPool>>) -> Self {
        Self {
            context: goose_ir::GlobalContext::current(),
            tenant,
            node,
            deadline: goose_vector::QueryDeadline::current(),
            scan_budget: goose_vector::ScanByteBudget::current(),
        }
    }

    /// Install the submitting query for synchronous APIs that still read ambient state.
    #[must_use]
    fn enter(&self) -> (impl Drop, impl Drop, impl Drop, impl Drop, NodePoolScope) {
        let node = MorselThreadPool::enter_worker(self.node.clone());
        let context = self.context.enter();
        let tenant = self.tenant.enter();
        let deadline = self.deadline.replace();
        let scan = self.scan_budget.enter();
        (scan, deadline, tenant, context, node)
    }
}

struct ScopeTask {
    profile_pipeline: usize,
    profiling_active: bool,
    profile_owner: Option<goose_ir::timeline::OperatorContext>,
    flow_op: u32,
    driver0_path: Option<Mutex<Driver0Path>>,
    pool: std::sync::Weak<PoolState>,
    query: QueryExecutionScope,
    func: ErasedFn,
    nested: bool,
    worker_node: bool,
    completion: Mutex<Completion>,
    done_cv: Condvar,
}

// Safety: calls are made only from exclusive driver claims. The scoped caller
// keeps the Sync closure alive until every driver and in-flight claim has retired.
unsafe impl Send for ScopeTask {}
unsafe impl Sync for ScopeTask {}

struct Runnable {
    task: Arc<ScopeTask>,
    drivers: VecDeque<usize>,
}
struct QueueState {
    profiling: profiling::DriverQueues,
    running: BTreeMap<String, usize>,
    ready: VecDeque<Runnable>,
    waiting: Vec<(fastant::Instant, Option<DriverBlock>, Arc<ScopeTask>, usize)>,
    clock: goose_ir::WfqClock,
    shutdown: bool,
}
impl QueueState {
    fn start_driver(&mut self, tenant: &goose_ir::TenantTag) {
        if let Some(count) = self.running.get_mut(tenant.id()) {
            *count += 1;
        } else {
            self.running.insert(tenant.id().to_owned(), 1);
        }
    }
    fn stop_driver(&mut self, tenant: &goose_ir::TenantTag) {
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

    fn wake_due(&mut self) {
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

    fn claim(&mut self, nested_only: bool) -> Option<(Arc<ScopeTask>, usize)> {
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
    fn claim_at(&mut self, i: usize) -> Option<(Arc<ScopeTask>, usize)> {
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
struct PoolState {
    queue: Mutex<QueueState>,
    changed: Condvar,
    active: AtomicUsize,
    outer: AtomicUsize,
    /// Runs every scope cooperatively on its calling thread under this runtime.
    sim: Option<Arc<goose_ir::runtime::SimRuntime>>,
}

impl PoolState {
    fn new(sim: Option<Arc<goose_ir::runtime::SimRuntime>>) -> Self {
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

    fn contended(&self) -> bool {
        self.active.load(Ordering::Relaxed) > 1 || self.outer.load(Ordering::Relaxed) > 1
    }

    fn wait(&self, q: &mut parking_lot::MutexGuard<'_, QueueState>) {
        if let Some(at) = q.waiting.iter().map(|(at, _, _, _)| *at).min() {
            self.changed
                .wait_for(q, at.saturating_duration_since(fastant::Instant::now()));
        } else {
            self.changed.wait(q);
        }
    }
}

struct PausedDriver<'a>(&'a PoolState, &'a goose_ir::TenantTag);
impl Drop for PausedDriver<'_> {
    fn drop(&mut self) {
        self.0.queue.lock().start_driver(self.1);
    }
}

struct OuterScope<'a>(&'a AtomicUsize);
impl Drop for OuterScope<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Whether the calling thread's context runs under a simulation runtime. Cheap when no
/// runtime exists in the process, and never initializes a pool.
pub(crate) fn simulation_active() -> bool {
    goose_ir::runtime::simulation_installed()
        && goose_ir::GlobalContext::current().simulation().is_some()
}

/// Persistent workers shared by all tenants attached to this host context.
pub struct MorselThreadPool {
    state: Arc<PoolState>,
    num_workers: usize,
    worker_node: bool,
    tenant: goose_ir::TenantTag,
    // Bound handles share the original pool's workers and shutdown lifetime.
    owner: Option<Arc<Self>>,
}

impl MorselThreadPool {
    /// Resolve the host's shared pool, including its simulation runtime.
    pub fn for_host(host: &goose_ir::GlobalContext) -> Arc<Self> {
        host.service_or_init(crate::ExecGlobalContext::for_host)
            .morsel_pool(host)
    }

    /// Submit work under this identity without changing other users of the pool.
    pub fn for_tenant(self: &Arc<Self>, tenant: &goose_ir::TenantTag) -> Arc<Self> {
        if &self.tenant == tenant {
            return self.clone();
        }
        let owner = self.owner.as_ref().unwrap_or(self);
        Arc::new(owner.bound(tenant))
    }

    fn bound(self: &Arc<Self>, tenant: &goose_ir::TenantTag) -> Self {
        Self {
            state: self.state.clone(),
            num_workers: self.num_workers,
            worker_node: self.worker_node,
            tenant: tenant.clone(),
            owner: Some(self.clone()),
        }
    }

    /// Older operator entry points obtain their pool through `global`.
    pub(crate) fn enter_query(
        tenant: &goose_ir::TenantTag,
    ) -> (goose_ir::tenant::TenantScope, Option<NodePoolScope>) {
        let tag = tenant.enter();
        let node = (!tenant.is_default() || NODE_POOL.with_borrow(Option::is_some))
            .then(|| Self::enter_worker(Some(Self::global().for_tenant(tenant))));
        (tag, node)
    }

    pub(crate) fn enter_driver(self: &Arc<Self>) -> (NodePoolScope, goose_ir::tenant::TenantScope) {
        (Self::enter_worker(Some(self.clone())), self.tenant.enter())
    }

    pub fn global() -> Arc<Self> {
        Self::current_or_global()
    }

    /// Prefer the current worker's WFQ pool, preserving simulation isolation.
    pub fn current_or_global() -> Arc<Self> {
        // A simulation runtime on the current context outranks a worker node's pool:
        // its drivers must never reach host threads.
        let node = NODE_POOL.with_borrow(Clone::clone);
        if let Some(pool) = node.as_ref()
            && !pool.is_simulated()
            && !simulation_active()
        {
            return pool.clone();
        }
        let host = goose_ir::GlobalContext::current();
        if let Some(pool) = node
            && host
                .simulation()
                .is_some_and(|runtime| pool.simulates(runtime))
        {
            return pool;
        }
        Self::for_host(&host)
    }

    pub(crate) fn enter_worker(pool: Option<Arc<Self>>) -> NodePoolScope {
        NodePoolScope(NODE_POOL.replace(pool))
    }

    pub(crate) fn for_worker(threads: usize) -> Self {
        let mut pool = Self::new(threads);
        pool.worker_node = true;
        pool
    }

    pub fn num_workers(&self) -> usize {
        self.num_workers
    }

    /// Computes a smooth worker count in `1..=max_drivers` proportional to total work units
    /// (`rows * work_units_per_row`), avoiding binary 1-vs-all-cores scheduling cliffs while
    /// ensuring each worker receives enough work to amortize pool wake/join overhead.
    pub(crate) fn effective_workers(
        rows: usize,
        work_units_per_row: usize,
        max_drivers: usize,
    ) -> usize {
        const MIN_WORK_PER_WORKER: usize = 262_144;
        let max_d = max_drivers.max(1);
        if max_d == 1 || rows == 0 {
            return 1;
        }
        let total_work = rows.saturating_mul(work_units_per_row.max(1));
        (total_work / MIN_WORK_PER_WORKER).clamp(1, max_d)
    }

    /// A pool without host threads. Each scope runs its logical drivers on the calling
    /// thread, choosing among runnable drivers with the runtime's scheduler stream.
    /// `logical_workers` is the parallelism reported to planners.
    pub fn simulated(runtime: Arc<goose_ir::runtime::SimRuntime>, logical_workers: usize) -> Self {
        Self {
            state: Arc::new(PoolState::new(Some(runtime))),
            num_workers: logical_workers.max(1),
            worker_node: false,
            tenant: Default::default(),
            owner: None,
        }
    }

    pub fn is_simulated(&self) -> bool {
        self.state.sim.is_some()
    }

    /// Whether this pool schedules its drivers under `runtime`.
    pub(crate) fn simulates(&self, runtime: &Arc<goose_ir::runtime::SimRuntime>) -> bool {
        self.state
            .sim
            .as_ref()
            .is_some_and(|own| Arc::ptr_eq(own, runtime))
    }

    pub(crate) fn new(num_workers: usize) -> Self {
        let num_workers = num_workers.max(1);
        let state = Arc::new(PoolState::new(None));

        let mut spawned = 0usize;
        for worker_idx in 0..num_workers {
            let shared = Arc::clone(&state);
            match std::thread::Builder::new()
                .name(format!("goose-worker-{worker_idx}"))
                .spawn(move || {
                    WORKER_POOL.set(Arc::as_ptr(&shared));
                    worker_loop(&shared);
                }) {
                Ok(_) => spawned += 1,
                Err(e) if spawned == 0 => {
                    panic!("failed to spawn initial goose worker thread: {e}");
                }
                Err(_) => break,
            }
        }

        Self {
            state,
            num_workers: spawned,
            worker_node: false,
            tenant: Default::default(),
            owner: None,
        }
    }

    /// Run independent items on at most the requested number of drivers.
    /// Dynamic claims balance skew; results retain input order.
    pub(crate) fn map<T: Send + Sync>(
        &self,
        count: usize,
        drivers: usize,
        f: impl Fn(usize) -> T + Sync,
    ) -> Vec<T> {
        if count == 0 {
            return Vec::new();
        }
        if count == 1 {
            // Nested work can use its enclosing CPU grant. A new caller must
            // register even if the pool appears idle before admission.
            if !self.state.contended()
                && CURRENT_DRIVER.with_borrow(|driver| {
                    driver.as_ref().is_some_and(|(pool, tenant)| {
                        std::ptr::eq(*pool, Arc::as_ptr(&self.state)) && tenant == &self.tenant
                    })
                })
            {
                return vec![f(0)];
            }
            let result = Mutex::new(Vec::with_capacity(1));
            self.scope(1, &|i| {
                let item = f(i);
                result.lock().push(item);
            });
            return result.into_inner();
        }
        let next = AtomicUsize::new(0);
        let slots: Vec<_> = (0..count).map(|_| OnceLock::new()).collect();
        self.scope_quanta(count.min(drivers.max(1)), &|_| (), &|_, (), budget| loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= count {
                return QuantumStep::Done;
            }
            slots[i].get_or_init(|| f(i));
            if budget.should_yield() {
                return QuantumStep::Continue(());
            }
        });
        slots.into_iter().filter_map(OnceLock::into_inner).collect()
    }

    pub fn scope<F: Fn(usize) + Sync>(&self, num_tasks: usize, f: &F) {
        self.scope_quanta(num_tasks, &|_| (), &|driver, (), _| {
            f(driver);
            QuantumStep::Done
        });
    }

    pub(crate) fn worker_usage(&self) -> Vec<DriverUsage> {
        let q = self.state.queue.lock();
        let mut runnable = q.running.clone();
        for scope in &q.ready {
            *runnable
                .entry(scope.task.query.tenant.id().to_owned())
                .or_default() += scope.drivers.len();
        }
        q.clock
            .snapshot()
            .into_iter()
            .map(|row| DriverUsage {
                runnable: runnable.get(&row.tenant_id).copied().unwrap_or(0),
                tenant: row.tenant_id,
                weight: row.weight,
                service_ns: row.total_cost,
            })
            .collect()
    }

    pub fn snapshot(&self) -> Vec<goose_ir::TenantWfqSnapshot> {
        self.state.queue.lock().clock.snapshot()
    }

    pub fn scope_quanta<S: Send, Init, Step>(&self, num_drivers: usize, init: &Init, step: &Step)
    where
        Init: Fn(usize) -> S + Sync,
        Step: Fn(usize, S, &QuantumBudget<'_>) -> QuantumStep<S> + Sync,
    {
        if num_drivers == 0 {
            return;
        }
        let node = NODE_POOL
            .with_borrow(|node| {
                node.as_ref()
                    .filter(|p| std::ptr::eq(p.as_ref(), self))
                    .cloned()
            })
            .or_else(|| {
                self.owner
                    .as_ref()
                    .map(|owner| Arc::new(owner.bound(&self.tenant)))
            });
        let _node = Self::enter_worker(node.clone());
        let _tenant = self.tenant.enter();
        if let Some(runtime) = &self.state.sim {
            return sim::scope_quanta(self, runtime, num_drivers, init, step);
        }
        let path = goose_ir::task_path::Fork::detach(num_drivers);
        let branch = path.branch();
        let query = QueryExecutionScope::new(self.tenant.clone(), node);
        let tenant = &query.tenant;
        let nested = std::ptr::eq(WORKER_POOL.get(), Arc::as_ptr(&self.state));
        let in_driver = CURRENT_DRIVER.with_borrow(Option::is_some);
        let _nested_timer = in_driver.then(|| NestedTimer {
            cpu: self.worker_node.then(ThreadTimer::start),
            previous_cpu: NESTED_CPU.get(),
            start: fastant::Instant::now(),
            previous: NESTED_NS.get(),
        });
        let shared = &self.state;
        // While a nested scope is executing, the enclosing driver cannot run independently.
        let paused = self
            .worker_node
            .then(|| {
                CURRENT_DRIVER.with_borrow(|driver| {
                    driver.as_ref().and_then(|(pool, tenant)| {
                        std::ptr::eq(*pool, Arc::as_ptr(shared)).then(|| tenant.clone())
                    })
                })
            })
            .flatten();
        let _restore = paused.as_ref().map(|tenant| PausedDriver(shared, tenant));
        let mut queue = shared.queue.lock();
        if let Some(tenant) = &paused {
            queue.stop_driver(tenant);
        }
        let _outer = (!in_driver).then(|| {
            shared.outer.fetch_add(1, Ordering::Relaxed);
            OuterScope(&shared.outer)
        });
        queue.clock.activate(tenant);
        let active = queue.clock.active_tenants();
        if shared.active.swap(active, Ordering::Relaxed) == 1 && active > 1 {
            shared.changed.notify_all();
        }

        // The common one-driver case does not allocate slots or wake sleeping workers.
        let mut initial = None;
        let profile_pipeline = goose_ir::timeline::pipeline_id();
        let profiling_active = goose_ir::timeline::is_active();
        let profile_owner = goose_ir::timeline::current_operator();
        let mut initial_wait = None;
        if num_drivers == 1 && active == 1 && (!self.worker_node || nested) {
            if self.worker_node {
                queue.start_driver(tenant);
            }
            drop(queue);
            let start = fastant::Instant::now();
            let budget = QuantumBudget {
                shared,
                tenant,
                start,
                external: !nested,
                task: None,
                nested_ns: NESTED_NS.get(),
                sim: None,
            };
            let cpu = self.worker_node.then(CpuCharge::start);
            let result = catch_unwind(AssertUnwindSafe(|| {
                let _driver = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Driver {
                    pipeline: profile_pipeline,
                    driver: 0,
                    owner: profile_owner,
                });
                with_driver(shared, &query, profile_pipeline, 0, || {
                    let step_res = branch.run(0, || step(0, init(0), &budget));
                    if matches!(step_res, QuantumStep::Done) {
                        branch.completed(0);
                    }
                    step_res
                })
            }));
            queue = shared.queue.lock();
            if self.worker_node {
                queue.stop_driver(tenant);
            }
            queue.clock.charge(
                tenant,
                cpu.map_or_else(|| budget.elapsed_ns(), CpuCharge::elapsed)
                    .max(1),
            );
            match result {
                Ok(QuantumStep::Continue(s)) => initial = Some(s),
                Ok(QuantumStep::Wait(s, delay)) => {
                    initial = Some(s);
                    initial_wait = Some((delay, None));
                }
                Ok(QuantumStep::Blocked(s, reason)) => {
                    initial = Some(s);
                    initial_wait = Some((reason.timeout(), Some(reason)));
                }
                outcome => {
                    queue.clock.deactivate(tenant);
                    shared
                        .active
                        .store(queue.clock.active_tenants(), Ordering::Relaxed);
                    drop(queue);
                    if let Err(panic) = outcome {
                        resume_unwind(panic);
                    }
                    return;
                }
            }
        }

        let slots: Vec<_> = (0..num_drivers)
            .map(|_| Mutex::new(initial.take()))
            .collect();
        let run = |driver: usize, budget: &QuantumBudget<'_>| {
            let result = branch.run(driver, || {
                let saved = slots[driver].lock().take();
                let state = saved.unwrap_or_else(|| init(driver));
                match step(driver, state, budget) {
                    QuantumStep::Continue(next) => {
                        *slots[driver].lock() = Some(next);
                        QuantumStep::Continue(())
                    }
                    QuantumStep::Wait(next, delay) => {
                        *slots[driver].lock() = Some(next);
                        QuantumStep::Wait((), delay)
                    }
                    QuantumStep::Blocked(next, reason) => {
                        *slots[driver].lock() = Some(next);
                        QuantumStep::Blocked((), reason)
                    }
                    QuantumStep::Done => QuantumStep::Done,
                }
            });
            if matches!(result, QuantumStep::Done) {
                branch.completed(driver);
            }
            result
        };
        let dyn_ref: &(dyn Fn(usize, &QuantumBudget<'_>) -> QuantumStep<()> + Sync) = &run;
        // Safety: completion is signalled only after the last borrowed invocation exits.
        let erased: ErasedFn = unsafe {
            std::mem::transmute::<
                *const (dyn Fn(usize, &QuantumBudget<'_>) -> QuantumStep<()> + Sync + '_),
                ErasedFn,
            >(dyn_ref as *const _)
        };
        let flow_op = if crate::flow::is_active() {
            goose_vector::current_thread_flow_op()
        } else {
            goose_vector::NO_FLOW_OP
        };
        let task = Arc::new(ScopeTask {
            profile_pipeline,
            profiling_active,
            profile_owner,
            flow_op,
            driver0_path: path.handle().map(|h| Mutex::new(Driver0Path::new(h))),
            pool: Arc::downgrade(shared),
            query,
            func: erased,
            nested,
            worker_node: self.worker_node,
            completion: Mutex::new(Completion {
                remaining: num_drivers,
                in_flight: 0,
                panic: None,
                abandoned: false,
            }),
            done_cv: Condvar::new(),
        });
        let completion = ScopeCompletion {
            shared,
            task: &task,
        };
        // Rebind the queue lock below the guard so an unwind releases it first.
        let mut queue = queue;
        let participate = nested || (!self.worker_node && queue.clock.active_tenants() == 1);
        let run_first = participate && initial_wait.is_none();
        let initial_blocked = initial_wait.is_some();
        if let Some((delay, reason)) = initial_wait {
            if let Some(d0) = &task.driver0_path {
                let wait = reason
                    .as_ref()
                    .map_or(goose_ir::task_path::Wait::PoolQueue, DriverBlock::task_wait);
                d0.lock().transition(Driver0State::Parked(wait, 0));
            }
            queue.profiling.park(&task, 0, delay, reason.as_ref());
            queue
                .waiting
                .push((fastant::Instant::now() + delay, reason, task.clone(), 0));
            shared.changed.notify_all();
        }
        let first = usize::from(participate || initial_blocked);
        if first < num_drivers {
            if first == 0
                && let Some(d0) = &task.driver0_path
            {
                d0.lock().transition(Driver0State::Ready(0));
            }
            if task.profiling_active && task.profile_pipeline != 0 {
                for d in first..num_drivers {
                    queue.profiling.ready(task.profile_pipeline, d);
                }
            }
            queue.ready.push_back(Runnable {
                task: task.clone(),
                drivers: (first..num_drivers).collect(),
            });
            shared.changed.notify_all();
        }
        if run_first {
            if self.worker_node {
                queue.start_driver(&task.query.tenant);
            }
            task.completion.lock().in_flight += 1;
        }
        drop(queue);
        if run_first {
            run_claim(shared, &task, 0, !nested);
        }

        if participate && !nested {
            // A caller may drain its own work when the shared workers are busy.
            // Re-evaluate admission under the queue lock before every claim.
            let mut q = shared.queue.lock();
            while task.completion.lock().remaining != 0 && q.clock.active_tenants() == 1 {
                q.wake_due();
                let claim = q
                    .ready
                    .iter()
                    .position(|r| Arc::ptr_eq(&r.task, &task))
                    .and_then(|i| q.claim_at(i));
                if let Some((_, driver)) = claim {
                    drop(q);
                    run_claim(shared, &task, driver, true);
                    q = shared.queue.lock();
                } else {
                    let _idle = goose_ir::timeline::enter(|| {
                        goose_ir::timeline::Activity::Wait("scheduler idle")
                    });
                    shared.wait(&mut q);
                }
            }
        }
        if nested {
            let mut q = shared.queue.lock();
            while task.completion.lock().remaining != 0 {
                if let Some((other, driver)) = q.claim(true) {
                    drop(q);
                    run_claim(shared, &other, driver, false);
                    q = shared.queue.lock();
                } else {
                    let _idle = goose_ir::timeline::enter(|| {
                        goose_ir::timeline::Activity::Wait("scheduler idle")
                    });
                    shared.wait(&mut q);
                }
            }
        }
        let mut c = task.completion.lock();
        while c.remaining != 0 || c.in_flight != 0 {
            let _idle = goose_ir::timeline::enter(|| {
                goose_ir::timeline::Activity::Wait("scope completion")
            });
            task.done_cv.wait(&mut c);
        }
        let panic = c.panic.take();
        drop(c);
        drop(completion);
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }
}

fn with_driver<T>(
    pool: &PoolState,
    query: &QueryExecutionScope,
    pipeline: usize,
    driver: usize,
    run: impl FnOnce() -> T,
) -> T {
    let _query_cpu = query.scan_budget.enter_query_cpu();
    struct Restore(
        Option<(*const PoolState, goose_ir::TenantTag)>,
        Option<(usize, usize)>,
    );
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT_PIPELINE_DRIVER.set(self.1);
            CURRENT_DRIVER.set(self.0.take());
        }
    }
    let _guard = Restore(
        CURRENT_DRIVER.replace(Some((std::ptr::from_ref(pool), query.tenant.clone()))),
        CURRENT_PIPELINE_DRIVER.replace(Some((pipeline, driver))),
    );
    run()
}

impl Drop for MorselThreadPool {
    fn drop(&mut self) {
        if self.owner.is_some() {
            return;
        }
        self.state.queue.lock().shutdown = true;
        self.state.changed.notify_all();
    }
}

fn worker_loop(shared: &PoolState) {
    let mut q = shared.queue.lock();
    loop {
        if q.shutdown {
            return;
        }
        if let Some((task, driver)) = q.claim(false) {
            drop(q);
            run_claim(shared, &task, driver, false);
            q = shared.queue.lock();
        } else {
            goose_ir::timeline::worker_park(true);
            shared.wait(&mut q);
            goose_ir::timeline::worker_park(false);
        }
    }
}

fn run_claim(shared: &PoolState, task: &Arc<ScopeTask>, driver: usize, external: bool) {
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
        nested_ns: NESTED_NS.get(),
        sim: None,
    };
    let cpu = task.worker_node.then(CpuCharge::start);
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
        .map_or_else(|| budget.elapsed_ns(), CpuCharge::elapsed)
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
