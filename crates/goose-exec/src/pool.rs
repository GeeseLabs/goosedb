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

pub mod credit;
pub(crate) mod morsel;
pub(crate) mod profiling;
pub(crate) mod signal;
pub(crate) mod sim;
pub(crate) mod worker;

use std::cell::Cell;
use std::cell::RefCell;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use parking_lot::Condvar;
use parking_lot::Mutex;

pub use self::profiling::DriverUsage;
pub use self::signal::DriverBlock;
pub use self::signal::DriverBlockKind;
pub use self::signal::DriverSignal;
pub use self::signal::DriverTicket;
pub use self::signal::QuantumStep;
use self::worker::Completion;
#[cfg(feature = "test-utils")]
pub(crate) use self::worker::DetachedScopeFixture;
use self::worker::Driver0Path;
use self::worker::Driver0State;
use self::worker::ErasedFn;
use self::worker::OuterScope;
use self::worker::PausedDriver;
pub(crate) use self::worker::PoolState;
pub(crate) use self::worker::QueryExecutionScope;
use self::worker::Runnable;
use self::worker::ScopeCompletion;
pub(crate) use self::worker::ScopeTask;
use self::worker::run_claim;
pub(crate) use self::worker::with_driver;
use self::worker::worker_loop;

struct WorkerThreadState {
    node_pool: RefCell<Option<Arc<MorselThreadPool>>>,
    nested_cpu: Cell<u64>,
    delegated_cpu: Cell<u64>,
    worker_pool: Cell<*const PoolState>,
    nested_ns: Cell<u64>,
    current_driver: RefCell<Option<(*const PoolState, goose_ir::TenantTag)>>,
    driver_host: RefCell<Option<Arc<goose_ir::GlobalContext>>>,
    current_pipeline_driver: Cell<Option<(usize, usize)>>,
}

impl WorkerThreadState {
    const fn new() -> Self {
        Self {
            node_pool: RefCell::new(None),
            nested_cpu: Cell::new(0),
            delegated_cpu: Cell::new(0),
            worker_pool: Cell::new(std::ptr::null()),
            nested_ns: Cell::new(0),
            current_driver: RefCell::new(None),
            driver_host: RefCell::new(None),
            current_pipeline_driver: Cell::new(None),
        }
    }
}

thread_local! {
    static WORKER_STATE: WorkerThreadState = const { WorkerThreadState::new() };
}

#[inline]
pub(crate) fn nested_ns() -> u64 {
    WORKER_STATE.with(|s| s.nested_ns.get())
}

#[inline]
pub(crate) fn add_nested_ns(delta: u64) {
    WORKER_STATE.with(|s| s.nested_ns.set(s.nested_ns.get().saturating_add(delta)));
}

#[inline]
pub(crate) fn add_delegated_cpu(delta: u64) {
    WORKER_STATE.with(|s| {
        s.delegated_cpu
            .set(s.delegated_cpu.get().saturating_add(delta));
    });
}

#[inline]
pub(crate) fn worker_pool() -> *const PoolState {
    WORKER_STATE.with(|s| s.worker_pool.get())
}

#[inline]
pub(crate) fn set_worker_pool(ptr: *const PoolState) {
    WORKER_STATE.with(|s| s.worker_pool.set(ptr));
}

#[inline]
pub(crate) fn node_pool_clone() -> Option<Arc<MorselThreadPool>> {
    WORKER_STATE.with(|s| s.node_pool.borrow().clone())
}

#[inline]
pub(crate) fn replace_current_driver(
    next: Option<(*const PoolState, goose_ir::TenantTag)>,
) -> Option<(*const PoolState, goose_ir::TenantTag)> {
    WORKER_STATE.with(|s| s.current_driver.replace(next))
}

#[inline]
pub(crate) fn replace_driver_host(
    next: Option<Arc<goose_ir::GlobalContext>>,
) -> Option<Arc<goose_ir::GlobalContext>> {
    WORKER_STATE.with(|s| s.driver_host.replace(next))
}

#[inline]
pub(crate) fn current_driver_host() -> Option<Arc<goose_ir::GlobalContext>> {
    WORKER_STATE.with(|s| s.driver_host.borrow().clone())
}

#[inline]
pub fn try_active_driver_host() -> Option<Arc<goose_ir::GlobalContext>> {
    current_driver_host()
        .or_else(|| node_pool_clone().and_then(|pool| pool.host().cloned()))
        .or_else(goose_ir::GlobalContext::entered)
}

#[inline]
pub(crate) fn monotonic_ns(host: Option<&goose_ir::GlobalContext>) -> u64 {
    host.map_or_else(
        goose_ir::GlobalContext::host_monotonic_ns,
        goose_ir::GlobalContext::monotonic_ns,
    )
}

#[inline]
pub(crate) fn replace_current_pipeline_driver(
    next: Option<(usize, usize)>,
) -> Option<(usize, usize)> {
    WORKER_STATE.with(|s| s.current_pipeline_driver.replace(next))
}

/// Returns the active `(pipeline_id, driver_id)` on the current worker thread, even when
/// timeline profiling is not enabled.
#[inline]
#[cfg(feature = "test-utils")]
pub(crate) fn current_pipeline_driver() -> Option<(usize, usize)> {
    WORKER_STATE.with(|s| s.current_pipeline_driver.get())
}

pub struct NodePoolScope(Option<Arc<MorselThreadPool>>);
impl Drop for NodePoolScope {
    fn drop(&mut self) {
        WORKER_STATE.with(|s| s.node_pool.replace(self.0.take()));
    }
}

pub struct DriverHostScope(Option<Arc<goose_ir::GlobalContext>>);
impl Drop for DriverHostScope {
    fn drop(&mut self) {
        replace_driver_host(self.0.take());
    }
}

/// Binds `host` as the active driver host on the current thread until the guard drops.
pub fn enter_driver_host(host: Arc<goose_ir::GlobalContext>) -> DriverHostScope {
    DriverHostScope(replace_driver_host(Some(host)))
}

pub struct QueryHostScope {
    _pool: NodePoolScope,
    prev_host: Option<Arc<goose_ir::GlobalContext>>,
}
impl Drop for QueryHostScope {
    fn drop(&mut self) {
        replace_driver_host(self.prev_host.take());
    }
}

/// Active morsel pool handle for intra-operator parallelism. Delegates to the thread's
/// bound [`MorselThreadPool`] when inside a query or worker scope, and executes inline on
/// the calling thread when invoked directly outside a pool.
pub(crate) struct CurrentPool(Option<Arc<MorselThreadPool>>);

impl CurrentPool {
    #[inline]
    pub(crate) fn as_pool(&self) -> Option<&MorselThreadPool> {
        self.0.as_deref()
    }

    #[inline]
    pub(crate) fn num_workers(&self) -> usize {
        self.0.as_ref().map_or(1, |pool| pool.num_workers())
    }

    pub(crate) fn scope<F: Fn(usize) + Sync>(&self, num_tasks: usize, f: &F) {
        if let Some(pool) = &self.0 {
            pool.scope(num_tasks, f);
        } else {
            for idx in 0..num_tasks {
                f(idx);
            }
        }
    }

    pub(crate) fn map<T: Send + Sync>(
        &self,
        count: usize,
        drivers: usize,
        f: impl Fn(usize) -> T + Sync,
    ) -> Vec<T> {
        if let Some(pool) = &self.0 {
            pool.map(count, drivers, f)
        } else {
            (0..count).map(f).collect()
        }
    }
}

#[derive(Clone, Copy)]
struct ThreadTimer {
    cpu: Option<u64>,
    wall: fastant::Instant,
}
impl ThreadTimer {
    fn start(host: Option<&goose_ir::GlobalContext>) -> Self {
        Self {
            cpu: host.and_then(goose_ir::GlobalContext::thread_cpu_time_ns),
            wall: fastant::Instant::now(),
        }
    }
    fn elapsed(self, host: Option<&goose_ir::GlobalContext>) -> u64 {
        self.cpu
            .and_then(|start| {
                host.and_then(goose_ir::GlobalContext::thread_cpu_time_ns)
                    .map(|end| end.saturating_sub(start))
            })
            .unwrap_or_else(|| self.wall.elapsed().as_nanos() as u64)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CpuCharge {
    start: ThreadTimer,
    nested: u64,
    delegated: u64,
}
impl CpuCharge {
    pub(crate) fn start_for_host(host: Option<&goose_ir::GlobalContext>) -> Self {
        WORKER_STATE.with(|s| Self {
            start: ThreadTimer::start(host),
            nested: s.nested_cpu.get(),
            delegated: s.delegated_cpu.get(),
        })
    }
    pub(crate) fn elapsed_for_host(self, host: Option<&goose_ir::GlobalContext>) -> u64 {
        WORKER_STATE.with(|s| {
            self.start
                .elapsed(host)
                .saturating_sub(s.nested_cpu.get().saturating_sub(self.nested))
                .saturating_add(s.delegated_cpu.get().saturating_sub(self.delegated))
        })
    }
}

pub(crate) const DEFAULT_CPU_QUANTUM_NS: u64 = 2_500_000;

/// Disengage the outer driver's timer while a nested scope executes or waits.
struct NestedTimer {
    host: Option<Arc<goose_ir::GlobalContext>>,
    cpu: Option<ThreadTimer>,
    previous_cpu: u64,
    pub(crate) start: fastant::Instant,
    previous: u64,
}
impl Drop for NestedTimer {
    fn drop(&mut self) {
        WORKER_STATE.with(|s| {
            if let Some(cpu) = self.cpu {
                s.nested_cpu.set(
                    self.previous_cpu
                        .saturating_add(cpu.elapsed(self.host.as_deref())),
                );
            }
            s.nested_ns.set(
                self.previous
                    .saturating_add(self.start.elapsed().as_nanos() as u64),
            );
        });
    }
}
pub struct QuantumBudget<'a> {
    pub(crate) shared: &'a PoolState,
    pub(crate) tenant: &'a goose_ir::TenantTag,
    start: fastant::Instant,
    pub(crate) external: bool,
    pub(crate) task: Option<&'a ScopeTask>,
    pub(crate) nested_ns: u64,
    /// Logical work budget when the pool runs under a simulation runtime.
    pub(crate) sim: Option<&'a sim::SimQuantum>,
}

impl QuantumBudget<'_> {
    /// The simulated quantum this budget draws on, shared with a credit continuation
    /// that runs inside it.
    pub(crate) fn simulated(&self) -> Option<&sim::SimQuantum> {
        self.sim
    }

    pub(crate) fn elapsed_ns(&self) -> u64 {
        (self.start.elapsed().as_nanos() as u64)
            .saturating_sub(nested_ns().saturating_sub(self.nested_ns))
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

/// Whether the calling thread's context runs under a simulation runtime. Cheap when no
/// runtime exists in the process, and never initializes a pool.
pub(crate) fn simulation_active() -> bool {
    goose_ir::runtime::simulation_installed()
        && try_active_driver_host().is_some_and(|host| host.simulation().is_some())
}

pub(crate) fn simulation_active_for_host(host: &goose_ir::GlobalContext) -> bool {
    goose_ir::runtime::simulation_installed() && host.simulation().is_some()
}

/// Persistent workers shared by all tenants attached to this host context.
pub struct MorselThreadPool {
    pub(crate) state: Arc<PoolState>,
    host: Option<Arc<goose_ir::GlobalContext>>,
    num_workers: usize,
    pub(crate) worker_node: bool,
    tenant: goose_ir::TenantTag,
    // Bound handles share the original pool's workers and shutdown lifetime.
    owner: Option<Arc<Self>>,
    // Owned OS worker handles joined on drop; empty for simulated and tenant-bound pools.
    workers: Vec<std::thread::JoinHandle<()>>,
}

impl MorselThreadPool {
    /// Resolve the host's shared pool, including its simulation runtime.
    pub fn for_host(host: &goose_ir::GlobalContext) -> Arc<Self> {
        host.service_or_init(crate::ExecGlobalContext::for_host)
            .morsel_pool(host)
    }

    pub(crate) fn host(&self) -> Option<&Arc<goose_ir::GlobalContext>> {
        self.host.as_ref()
    }

    pub fn with_host(mut self, host: Arc<goose_ir::GlobalContext>) -> Self {
        self.host = Some(host);
        self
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
            host: self.host.clone(),
            num_workers: self.num_workers,
            worker_node: self.worker_node,
            tenant: tenant.clone(),
            owner: Some(self.clone()),
            workers: Vec::new(),
        }
    }

    /// The scheduling tenant identity bound to this pool handle.
    pub fn tenant(&self) -> &goose_ir::TenantTag {
        &self.tenant
    }

    /// Binds this thread to `host`'s pool (scoped to `tenant`) and records `host` as the
    /// active driver host for nested operator execution.
    pub(crate) fn enter_query_for_host(
        host: &Arc<goose_ir::GlobalContext>,
        tenant: &goose_ir::TenantTag,
    ) -> QueryHostScope {
        let pool = Self::current_or_for_host(host).for_tenant(tenant);
        let prev_host = replace_driver_host(Some(Arc::clone(host)));
        QueryHostScope {
            _pool: Self::enter_worker(Some(pool)),
            prev_host,
        }
    }

    pub(crate) fn enter_driver(self: &Arc<Self>) -> NodePoolScope {
        Self::enter_worker(Some(self.clone()))
    }

    /// Returns the pool bound to the active driver/worker scope, if any.
    pub fn try_current() -> Option<Arc<Self>> {
        let node = node_pool_clone();
        if let Some(pool) = node.as_ref()
            && !pool.is_simulated()
            && !goose_ir::runtime::simulation_installed()
        {
            return Some(pool.clone());
        }
        if let Some(host) = try_active_driver_host() {
            return Some(Self::current_or_for_host(&host));
        }
        node
    }

    /// Returns a handle to the active pool if one is bound on this thread, falling back to
    /// inline execution on the calling thread when invoked outside a query/worker pool.
    #[inline]
    pub(crate) fn current() -> CurrentPool {
        CurrentPool(Self::try_current())
    }

    /// Runs `f` across `num_tasks` on the active pool, or inline when outside a bound pool.
    pub(crate) fn current_scope<F: Fn(usize) + Sync>(num_tasks: usize, f: &F) {
        Self::current().scope(num_tasks, f);
    }

    /// Maps `0..count` across up to `drivers` on the active pool, or inline when outside one.
    pub(crate) fn current_map<T: Send + Sync>(
        count: usize,
        drivers: usize,
        f: impl Fn(usize) -> T + Sync,
    ) -> Vec<T> {
        Self::current().map(count, drivers, f)
    }

    pub fn current_or_for_host(host: &goose_ir::GlobalContext) -> Arc<Self> {
        let node = node_pool_clone();
        if let Some(pool) = node.as_ref()
            && !pool.is_simulated()
            && !simulation_active_for_host(host)
        {
            return pool.clone();
        }
        if let Some(pool) = node
            && host
                .simulation()
                .is_some_and(|runtime| pool.simulates(runtime))
        {
            return pool;
        }
        Self::for_host(host)
    }

    pub fn enter_worker(pool: Option<Arc<Self>>) -> NodePoolScope {
        NodePoolScope(WORKER_STATE.with(|s| s.node_pool.replace(pool)))
    }

    pub fn for_worker(threads: usize) -> Self {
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
            host: None,
            num_workers: logical_workers.max(1),
            worker_node: false,
            tenant: Default::default(),
            owner: None,
            workers: Vec::new(),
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

        let mut workers = Vec::with_capacity(num_workers);
        for worker_idx in 0..num_workers {
            let shared = Arc::clone(&state);
            match std::thread::Builder::new()
                .name(format!("goose-worker-{worker_idx}"))
                .spawn(move || {
                    set_worker_pool(Arc::as_ptr(&shared));
                    worker_loop(&shared);
                }) {
                Ok(handle) => workers.push(handle),
                Err(e) if workers.is_empty() => {
                    panic!("failed to spawn initial goose worker thread: {e}");
                }
                Err(_) => break,
            }
        }
        let spawned = workers.len();

        Self {
            state,
            host: None,
            num_workers: spawned,
            worker_node: false,
            tenant: Default::default(),
            owner: None,
            workers,
        }
    }

    /// Run independent items on at most the requested number of drivers.
    /// Dynamic claims balance skew; results retain input order.
    pub fn map<T: Send + Sync>(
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
                && WORKER_STATE.with(|s| {
                    let driver = s.current_driver.borrow();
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

    pub fn worker_usage(&self) -> Vec<DriverUsage> {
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
        let node = WORKER_STATE
            .with(|s| {
                s.node_pool
                    .borrow()
                    .as_ref()
                    .filter(|p| std::ptr::eq(p.as_ref(), self))
                    .cloned()
            })
            .or_else(|| {
                self.owner
                    .as_ref()
                    .map(|owner| Arc::new(owner.bound(&self.tenant)))
            });
        let _node = Self::enter_worker(node.clone());
        if let Some(runtime) = &self.state.sim {
            return sim::scope_quanta(self, runtime, num_drivers, init, step);
        }
        let path = goose_ir::task_path::Fork::detach(num_drivers);
        let branch = path.branch();
        let host = self.host.clone().or_else(try_active_driver_host);
        let query = QueryExecutionScope::for_optional_host(host, self.tenant.clone(), node);
        let tenant = &query.tenant;
        let nested = std::ptr::eq(worker_pool(), Arc::as_ptr(&self.state));
        let in_driver = WORKER_STATE.with(|s| s.current_driver.borrow().is_some());
        let _nested_timer = in_driver.then(|| NestedTimer {
            host: query.host().cloned(),
            cpu: self
                .worker_node
                .then(|| ThreadTimer::start(query.host().map(Arc::as_ref))),
            previous_cpu: WORKER_STATE.with(|s| s.nested_cpu.get()),
            start: fastant::Instant::now(),
            previous: nested_ns(),
        });
        let shared = &self.state;
        // While a nested scope is executing, the enclosing driver cannot run independently.
        let paused = self
            .worker_node
            .then(|| {
                WORKER_STATE.with(|s| {
                    s.current_driver
                        .borrow()
                        .as_ref()
                        .and_then(|(pool, tenant)| {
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
                nested_ns: nested_ns(),
                sim: None,
            };
            let cpu = self
                .worker_node
                .then(|| CpuCharge::start_for_host(query.host().map(Arc::as_ref)));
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
                cpu.map_or_else(
                    || budget.elapsed_ns(),
                    |c| c.elapsed_for_host(query.host().map(Arc::as_ref)),
                )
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
        let flow_op = if query
            .host()
            .is_some_and(|host| crate::flow::is_active_for_host(host))
        {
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

impl Drop for MorselThreadPool {
    fn drop(&mut self) {
        if self.owner.is_some() {
            return;
        }
        {
            self.state.queue.lock().shutdown = true;
        }
        self.state.changed.notify_all();
        let current = std::thread::current().id();
        for handle in self.workers.drain(..) {
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}
