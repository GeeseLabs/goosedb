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

//! Stack-preserving suspension for synchronous shuffle-producing callbacks. A
//! driver may emit more than one batch from a single join or scan callback. Its
//! stack owns the pending frame and runs only while it holds a scheduled grant.
//!
//! Under a simulation runtime the same continuations run on the cooperative pool.
//! A grant hands control to exactly one callback stack while the scheduler waits for
//! it to suspend, so only one thread ever runs. Credit exhaustion suspends the stack
//! as a blocked driver, letting the simulated consumer run and return credit. A
//! continuation's checkpoints draw on its driver's simulated quantum, so each one is a
//! single unit of virtual time and the quantum's length is drawn once.
//!
//! The stack is a host thread only because the exchange inbox and the shuffle writer
//! wait for credit from deep inside synchronous calls that cannot return to the
//! scheduler. Until those become resumable state machines, a continuation is a
//! coroutine with strict turn-taking: the scheduler sends a grant and waits for the
//! next event; the stack runs until it reports one and then waits for the next grant.
//! Neither side ever waits on a timer or sleeps, the only code that runs on both
//! threads at once is the channel transfer itself, and a finished stack releases its
//! scopes before it reports.
use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::mpsc::channel;

use parking_lot::Mutex;

use super::DEFAULT_CPU_QUANTUM_NS;
use super::DriverBlock;
#[cfg(feature = "test-utils")]
use super::DriverTicket;
use super::MorselThreadPool;
use super::NESTED_NS;
use super::QuantumStep;
use super::WORKER_POOL;
use super::with_driver;
use crate::error::ExecError;

pub enum Event {
    Ready,
    Blocked(DriverBlock),
    Done,
}
struct Grant {
    worker: bool,
    /// The driver's simulated quantum, which checkpoints draw on.
    quantum: Option<super::sim::SimQuantum>,
}
struct Continuation {
    grants: Receiver<Grant>,
    events: Sender<(Event, u64, u64)>,
    pool: Arc<MorselThreadPool>,
    start: Cell<fastant::Instant>,
    nested_start: Cell<u64>,
    cpu: Cell<Option<super::CpuCharge>>,
    /// The quantum of the current grant when the pool is simulated.
    quantum: RefCell<Option<super::sim::SimQuantum>>,
}
thread_local! {
    static CURRENT: RefCell<Option<Rc<Continuation>>> = const { RefCell::new(None) };
    /// Set on a continuation's stack once its scheduler withdrew the grant.
    static RETIRED: Cell<bool> = const { Cell::new(false) };
}
impl Continuation {
    fn resume(&self) -> bool {
        let Ok(grant) = self.grants.recv() else {
            RETIRED.set(true);
            return false;
        };
        WORKER_POOL.set(if grant.worker {
            Arc::as_ptr(&self.pool.state)
        } else {
            std::ptr::null()
        });
        self.nested_start.set(NESTED_NS.get());
        // A simulated grant is measured by its quantum alone; the host clock is never read.
        if grant.quantum.is_none() {
            self.start.set(fastant::Instant::now());
        }
        *self.quantum.borrow_mut() = grant.quantum;
        self.cpu
            .set(self.pool.worker_node.then(super::CpuCharge::start));
        true
    }
    fn report(&self, event: Event) -> bool {
        self.events
            .send((
                event,
                NESTED_NS.get().saturating_sub(self.nested_start.get()),
                self.cpu.get().map_or(0, super::CpuCharge::elapsed),
            ))
            .is_ok()
    }
    fn suspend(&self, event: Event) -> bool {
        self.report(event) && self.resume()
    }
    /// Charges one unit to the simulated quantum and reports whether the grant ends;
    /// `None` outside a simulation.
    fn tick(&self) -> Option<bool> {
        self.quantum
            .borrow()
            .as_ref()
            .map(super::sim::SimQuantum::tick)
    }
}

#[cfg(feature = "test-utils")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CreditWait {
    Resumed,
    Blocking,
    Stopped,
}

/// Suspends the current continuation until the scheduler grants credit. Without
/// a scoped continuation, returns [`CreditWait::Blocking`] so the caller uses
/// its ordinary blocking transport path.
#[cfg(feature = "test-utils")]
pub fn wait_for_credit(ticket: Option<DriverTicket>) -> CreditWait {
    CURRENT.with_borrow(|slot| match slot {
        None => CreditWait::Blocking,
        Some(c) => {
            let _wait = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::Credit);
            if c.suspend(Event::Blocked(DriverBlock::output_credit(ticket))) {
                CreditWait::Resumed
            } else {
                CreditWait::Stopped
            }
        }
    })
}

/// Whether the calling thread runs inside a credit continuation.
pub(crate) fn in_continuation() -> bool {
    CURRENT.with_borrow(Option::is_some)
}

/// Whether the scheduler retired the calling continuation: a sibling failed or the
/// scope is unwinding. The stop it causes is administrative, never the scope's error,
/// so a caller must not report it as an independent failure.
pub fn retired() -> bool {
    RETIRED.get()
}

/// Runs `work` so that a credit wait inside it suspends cooperatively. Under a
/// simulation runtime a caller outside any continuation gets one of its own, so the
/// wait never blocks the only thread; otherwise `work` runs inline and keeps any
/// enclosing continuation.
pub(crate) fn cooperative<T: Send>(
    work: impl FnOnce() -> exn::Result<T, ExecError> + Send,
) -> exn::Result<T, ExecError> {
    if !super::simulation_active() || in_continuation() {
        return work();
    }
    let work = Mutex::new(Some(work));
    let mut results = run(1, |_| {
        let work = work
            .lock()
            .take()
            .expect("a single driver runs its work once");
        work()
    })?;
    Ok(results.pop().expect("a single driver returns one result"))
}

pub fn checkpoint(blocked: Option<DriverBlock>) -> exn::Result<(), ExecError> {
    CURRENT.with_borrow(|slot| {
        if let Some(c) = slot {
            let ready = if let Some(reason) = blocked {
                let _sample = reason.sampled_wait();
                c.suspend(Event::Blocked(reason))
            } else if let Some(spent) = c.tick() {
                // Each checkpoint is one unit of the driver's quantum. The grant ends
                // when the quantum is spent or an event falls due, never by host time.
                !spent || c.suspend(Event::Ready)
            } else if c.pool.state.contended()
                && (c.start.get().elapsed().as_nanos() as u64)
                    .saturating_sub(NESTED_NS.get().saturating_sub(c.nested_start.get()))
                    >= DEFAULT_CPU_QUANTUM_NS
            {
                let _queue = goose_ir::task_path::wait(goose_ir::task_path::Wait::PoolQueue);
                c.suspend(Event::Ready)
            } else {
                true
            };
            if !ready {
                return Err(ExecError::cancelled("Shuffle driver stopped").into());
            }
        }
        Ok(())
    })
}

/// A started callback stack and its side of the hand-off.
///
/// Dropping it withdraws the grant and joins the thread before anything else drops,
/// so when a scope unwinds with suspended stacks, by a panic, a deadlock or an
/// exhausted event budget, each one runs its teardown alone and in turn. A panic of a
/// stack retired this way is discarded: the unwind already carries the first payload.
struct Stack<'scope, T> {
    grant: Option<Sender<Grant>>,
    events: Receiver<(Event, u64, u64)>,
    handle: Option<std::thread::ScopedJoinHandle<'scope, exn::Result<T, ExecError>>>,
}

impl<T> Stack<'_, T> {
    /// Hands the stack one grant and waits for its next event, or `None` once it
    /// has stopped.
    fn step(&self, grant: Grant) -> Option<Event> {
        let sender = self.grant.as_ref()?;
        sender.send(grant).ok()?;
        let (event, nested, delegated) = self.events.recv().ok()?;
        super::DELEGATED_CPU.set(super::DELEGATED_CPU.get().saturating_add(delegated));
        NESTED_NS.set(NESTED_NS.get().saturating_add(nested));
        Some(event)
    }

    /// Withdraws any grant and returns the stack's result; a panic of the stack
    /// resumes here.
    fn join(mut self) -> exn::Result<T, ExecError> {
        self.grant = None;
        let handle = self.handle.take().expect("a stack is joined once");
        handle
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }
}

impl<T> Drop for Stack<'_, T> {
    fn drop(&mut self) {
        self.grant = None;
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// At most one callback stack per logical driver. The scheduler never parks a
/// pool worker on shuffle capacity, and retains ownership of every CPU grant.
///
/// The first error retires every sibling: a stack that has not started never starts,
/// and a suspended stack resumes only to find its grant withdrawn, so it unwinds its
/// frame instead of waiting for credit from a consumer that may never come.
pub fn run<T: Send>(
    count: usize,
    work: impl Fn(usize) -> exn::Result<T, ExecError> + Sync,
) -> exn::Result<Vec<T>, ExecError> {
    let pipeline = goose_ir::timeline::pipeline_id();
    let path = goose_ir::task_path::Fork::detach(count);
    let branch = path.branch();
    let detach_ns = branch.now_ns();
    let pool = MorselThreadPool::global();
    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let deadline = goose_vector::QueryDeadline::current();
    let scan = goose_vector::ScanByteBudget::current();
    let aborted = AtomicBool::new(false);
    struct AbortOnUnwind<'a> {
        aborted: &'a AtomicBool,
        armed: bool,
    }
    impl Drop for AbortOnUnwind<'_> {
        fn drop(&mut self) {
            if self.armed {
                self.aborted.store(true, Ordering::Release);
            }
        }
    }
    std::thread::scope(|scope| {
        let first_error = Mutex::new(None);
        let results: Vec<_> = (0..count).map(|_| Mutex::new(None)).collect();
        let finish = |driver: usize, result: exn::Result<T, ExecError>| match result {
            Ok(value) => *results[driver].lock() = Some(value),
            Err(error) => {
                first_error.lock().get_or_insert(error);
                aborted.store(true, Ordering::Release);
            }
        };
        // Start the stack only after its first fair CPU admission. Queued
        // drivers have neither an operating-system thread nor a pending frame.
        let init = |driver| {
            let mut unwind_guard = AbortOnUnwind {
                aborted: &aborted,
                armed: true,
            };
            let res = 'init: {
                if aborted.load(Ordering::Acquire) {
                    break 'init Err(ExecError::cancelled(
                        "Shuffle driver retired after a sibling failed",
                    ));
                }
                let (grant, grants) = channel();
                let (events, event) = channel();
                let (host, tenant, scan, pool, work) = (
                    host.clone(),
                    tenant.clone(),
                    scan.clone(),
                    pool.clone(),
                    &work,
                );
                let branch = &branch;
                let handle = match std::thread::Builder::new()
                    .name("goose-shuffle-driver".into())
                    .spawn_scoped(scope, move || {
                        // The driver's scopes close before it reports, so nothing of this
                        // stack runs once the scheduler resumes.
                        let (continuation, result) = {
                            let _node = MorselThreadPool::enter_worker(
                                pool.worker_node.then(|| pool.clone()),
                            );
                            let _host = host.enter();
                            let _tenant = tenant.enter();
                            let _deadline = deadline.replace();
                            let _scan = scan.enter();
                            let continuation = Rc::new(Continuation {
                                grants,
                                events,
                                pool,
                                start: Cell::new(fastant::Instant::ZERO),
                                nested_start: Cell::new(0),
                                cpu: Cell::new(None),
                                quantum: RefCell::new(None),
                            });
                            if !continuation.resume() {
                                return Err(ExecError::cancelled(
                                    "Shuffle driver stopped before admission",
                                )
                                .into());
                            }
                            if driver == 0
                                && let (Some(start), Some(now)) = (detach_ns, branch.now_ns())
                            {
                                branch.add_wait(
                                    goose_ir::task_path::Wait::PoolQueue,
                                    now.saturating_sub(start),
                                );
                            }
                            CURRENT.set(Some(continuation.clone()));
                            let result = with_driver(
                                &continuation.pool.state,
                                &tenant,
                                pipeline,
                                driver,
                                || branch.run(driver, || work(driver)),
                            );
                            if result.is_ok() {
                                branch.completed(driver);
                            }
                            CURRENT.set(None);
                            (continuation, result)
                        };
                        continuation.report(Event::Done);
                        result
                    }) {
                    Ok(handle) => handle,
                    Err(e) => {
                        break 'init Err(ExecError::internal(format!(
                            "Could not start shuffle driver: {e}"
                        )));
                    }
                };
                Ok::<_, ExecError>(Stack {
                    grant: Some(grant),
                    events: event,
                    handle: Some(handle),
                })
            };
            unwind_guard.armed = false;
            res
        };
        pool.scope_quanta(count, &init, &|driver, state, budget| {
            let mut unwind_guard = AbortOnUnwind {
                aborted: &aborted,
                armed: true,
            };
            let step = 'step: {
                let stack = match state {
                    Ok(stack) => stack,
                    Err(error) => {
                        finish(driver, Err(error.into()));
                        break 'step QuantumStep::Done;
                    }
                };
                if aborted.load(Ordering::Acquire) {
                    // Withdrawing the grant resumes the stack with a stop; it returns
                    // without running more work, and the first error stays the result.
                    finish(driver, stack.join());
                    break 'step QuantumStep::Done;
                }
                let worker = std::ptr::eq(WORKER_POOL.get(), Arc::as_ptr(&pool.state));
                match stack.step(Grant {
                    worker,
                    quantum: budget.simulated().cloned(),
                }) {
                    Some(Event::Ready) => QuantumStep::Continue(Ok(stack)),
                    Some(Event::Blocked(reason)) => QuantumStep::Blocked(Ok(stack), reason),
                    Some(Event::Done) | None => {
                        finish(driver, stack.join());
                        QuantumStep::Done
                    }
                }
            };
            unwind_guard.armed = false;
            step
        });
        if let Some(error) = first_error.into_inner() {
            return Err(error);
        }
        results
            .into_iter()
            .map(|slot| {
                slot.into_inner()
                    .ok_or_else(|| ExecError::internal("Missing shuffle driver result").into())
            })
            .collect()
    })
}
