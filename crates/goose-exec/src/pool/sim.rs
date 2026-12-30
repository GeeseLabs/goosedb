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

//! Cooperative single-thread backend for [`MorselThreadPool`] under a simulation runtime.
//!
//! Every logical driver of a scope runs on the calling thread. The runtime's scheduler
//! stream picks the next runnable driver, and a quantum lasts a seeded number of
//! [`QuantumBudget::should_yield`] calls. Each call is one unit of work and advances
//! virtual time as it happens, so an event that falls due mid-quantum ends the quantum
//! and runs before the driver continues. When no driver is runnable, blocked drivers
//! first look at their sources again if anything changed since they last did; only then
//! does the clock jump to the earliest timer instead of sleeping. A scope with
//! unfinished drivers, nothing runnable, and no timer is a deadlock; an exhausted event
//! budget is a livelock. Both stop the run with a [`SimFailure`] payload that the
//! runtime also keeps for the harness. A driver panic ends the scope at once and drops
//! every sibling's state, as the run has already failed.
//!
//! A nested scope runs to completion inside the driver quantum that opened it, so a
//! driver of the enclosing scope never runs while a nested scope is on the stack.

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::runtime::EntropyDomain;
use goose_ir::runtime::EventKind;
use goose_ir::runtime::FailureKind;
use goose_ir::runtime::SimEvent;
use goose_ir::runtime::SimFailure;
use goose_ir::runtime::SimRuntime;

use crate::pool::DriverBlock;
use crate::pool::DriverTicket;
use crate::pool::MorselThreadPool;
use crate::pool::PoolState;
use crate::pool::QuantumBudget;
use crate::pool::QuantumStep;
use crate::pool::QueryExecutionScope;
use crate::pool::nested_ns;
use crate::pool::with_driver;

const SOURCE: &str = "pool";

/// Logical work budget of one quantum, counted in units of work: `should_yield` calls
/// and the checkpoints of a credit continuation, which shares its driver's quantum.
/// Each unit advances virtual time once, so a quantum has one draw of its length and
/// one owner of its virtual time.
#[derive(Clone)]
pub(crate) struct SimQuantum(Arc<QuantumUnits>);

struct QuantumUnits {
    used: AtomicU32,
    limit: u32,
    runtime: Arc<SimRuntime>,
}

impl SimQuantum {
    pub fn new(runtime: &Arc<SimRuntime>) -> Self {
        Self(Arc::new(QuantumUnits {
            used: AtomicU32::new(0),
            limit: runtime.quantum_units().max(1),
            runtime: runtime.clone(),
        }))
    }

    /// Charges one unit of work and reports whether the driver must yield: its budget
    /// is spent, or an event fell due while it worked.
    pub(crate) fn tick(&self) -> bool {
        let units = &self.0;
        let used = units.used.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        let now = units.runtime.advance_by(units.runtime.unit_ns());
        used >= units.limit || units.runtime.next_event_ns().is_some_and(|at| at <= now)
    }

    fn units(&self) -> u64 {
        u64::from(self.0.used.load(Ordering::Relaxed))
    }
}

/// Stops the run with a structured failure. The runtime keeps the first failure.
fn abort(failure: SimFailure) -> ! {
    std::panic::panic_any(failure)
}

pub fn record(runtime: &SimRuntime, event: SimEvent) {
    if let Err(failure) = runtime.record(event) {
        abort(*failure);
    }
}

fn run_due_events(runtime: &SimRuntime) -> bool {
    match runtime.run_due_events() {
        Ok(fired) => fired > 0,
        Err(failure) => abort(*failure),
    }
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The query deadline as an exact virtual instant, if one is set.
fn deadline_at(runtime: &SimRuntime) -> Option<u64> {
    goose_vector::QueryDeadline::current()
        .remaining_ns()
        .map(|ns| runtime.now_ns().saturating_add(ns))
}

pub enum Phase {
    Ready,
    Sleeping(u64),
    Blocked {
        block: DriverBlock,
        recheck: Option<u64>,
    },
    Done,
}

impl Phase {
    fn timer(&self) -> Option<u64> {
        match self {
            Self::Sleeping(at) => Some(*at),
            Self::Blocked { recheck, .. } => *recheck,
            Self::Ready | Self::Done => None,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Ready => "ready".into(),
            Self::Sleeping(at) => format!("sleeping until {at} ns"),
            Self::Blocked { block, recheck } => format!(
                "blocked on {} ({}, recheck {})",
                block.state(),
                if block.ticket().is_some() {
                    "notified"
                } else {
                    "polled"
                },
                recheck.map_or_else(|| "none".to_owned(), |at| format!("at {at} ns")),
            ),
            Self::Done => "done".into(),
        }
    }
}

/// When a blocked driver must look again without a notification: polled sources after
/// the poll interval, notified sources only at the query deadline. Neither waits past
/// the deadline.
fn recheck_at(runtime: &SimRuntime, block: &DriverBlock) -> Option<u64> {
    let deadline = deadline_at(runtime);
    if let Some(ticket) = block.ticket() {
        return deadline.into_iter().chain(ticket.until_ns).min();
    }
    let poll = runtime
        .now_ns()
        .saturating_add(duration_ns(block.timeout()));
    Some(deadline.map_or(poll, |at| at.min(poll)))
}

/// Restores the scope's tenant accounting when the scope ends or unwinds.
struct ActiveTenant<'a> {
    shared: &'a PoolState,
    tenant: &'a goose_ir::TenantTag,
}

impl Drop for ActiveTenant<'_> {
    fn drop(&mut self) {
        let mut queue = self.shared.queue.lock();
        queue.clock.deactivate(self.tenant);
        self.shared
            .active
            .store(queue.clock.active_tenants(), Ordering::Relaxed);
    }
}

pub fn scope_quanta<S, Init, Step>(
    pool: &MorselThreadPool,
    runtime: &Arc<SimRuntime>,
    num_drivers: usize,
    init: &Init,
    step: &Step,
) where
    Init: Fn(usize) -> S + Sync,
    Step: Fn(usize, S, &QuantumBudget<'_>) -> QuantumStep<S> + Sync,
{
    let shared = &pool.state;
    let query = QueryExecutionScope::capture();
    {
        let mut queue = shared.queue.lock();
        queue.clock.activate(&query.tenant);
        shared
            .active
            .store(queue.clock.active_tenants(), Ordering::Relaxed);
    }
    let _active = ActiveTenant {
        shared,
        tenant: &query.tenant,
    };
    let path = goose_ir::task_path::Fork::detach(num_drivers);
    let branch = path.branch();
    let pipeline = goose_ir::timeline::pipeline_id();
    let scope = runtime.next_sequence(EntropyDomain::Scheduler);
    let tag = |driver: usize| (scope << 16) | driver as u64;

    let mut states: Vec<Option<S>> = (0..num_drivers).map(|_| None).collect();
    let mut phases: Vec<Phase> = (0..num_drivers).map(|_| Phase::Ready).collect();
    let mut remaining = num_drivers;
    // Whether anything changed since blocked drivers last looked at their sources.
    let mut progressed = true;
    let mut ready = Vec::with_capacity(num_drivers);
    let mut delivered = runtime.events_delivered();
    while remaining > 0 {
        // An event may cancel or fail a blocked driver's source without signalling its
        // ticket, so every blocked driver looks again after events run, before any
        // runnable sibling takes the next quantum. That includes events a nested scope
        // delivered during the last quantum, which this scope never saw fire.
        run_due_events(runtime);
        let fired = runtime.events_delivered() != delivered;
        delivered = runtime.events_delivered();
        progressed |= fired;
        let now = runtime.now_ns();
        ready.clear();
        for (driver, phase) in phases.iter_mut().enumerate() {
            let wake = match phase {
                Phase::Ready => {
                    ready.push(driver);
                    continue;
                }
                Phase::Done => continue,
                Phase::Sleeping(at) => *at <= now,
                Phase::Blocked { block, recheck } => {
                    fired
                        || block.ticket().is_some_and(DriverTicket::changed)
                        || recheck.is_some_and(|at| at <= now)
                }
            };
            if wake {
                *phase = Phase::Ready;
                ready.push(driver);
                progressed = true;
                record(runtime, SimEvent::new(EventKind::Wake, SOURCE, tag(driver)));
            }
        }

        if !ready.is_empty() {
            let pick = runtime.below(EntropyDomain::Scheduler, ready.len() as u64) as usize;
            let driver = ready[pick];
            record(
                runtime,
                SimEvent::new(EventKind::Quantum, SOURCE, tag(driver)),
            );
            let quantum = SimQuantum::new(runtime);
            let state = states[driver].take();
            let budget = QuantumBudget {
                shared,
                tenant: &query.tenant,
                // Simulated quanta are measured in logical units, never in host time.
                start: fastant::Instant::ZERO,
                external: false,
                task: None,
                nested_ns: nested_ns(),
                sim: Some(&quantum),
            };
            let result = catch_unwind(AssertUnwindSafe(|| {
                with_driver(shared, &query, pipeline, driver, || {
                    branch.run(driver, || {
                        step(driver, state.unwrap_or_else(|| init(driver)), &budget)
                    })
                })
            }));
            // A quantum that never checked its budget still costs one unit.
            let units = quantum.units();
            if units == 0 {
                runtime.advance_by(runtime.unit_ns());
            }
            let cost = units.max(1).saturating_mul(runtime.unit_ns());
            shared.queue.lock().clock.charge(&query.tenant, cost.max(1));
            phases[driver] = match result {
                Ok(QuantumStep::Continue(next)) => {
                    states[driver] = Some(next);
                    progressed = true;
                    Phase::Ready
                }
                Ok(QuantumStep::Wait(next, delay)) => {
                    states[driver] = Some(next);
                    progressed = true;
                    let until = runtime.now_ns().saturating_add(duration_ns(delay));
                    Phase::Sleeping(deadline_at(runtime).map_or(until, |at| at.min(until)))
                }
                Ok(QuantumStep::Blocked(next, block)) => {
                    states[driver] = Some(next);
                    let recheck = recheck_at(runtime, &block);
                    Phase::Blocked { block, recheck }
                }
                Ok(QuantumStep::Done) => {
                    branch.completed(driver);
                    remaining -= 1;
                    progressed = true;
                    Phase::Done
                }
                // The run has failed: unwinding drops every sibling's state now, so no
                // sibling keeps polling into the event budget and hides this panic.
                Err(payload) => resume_unwind(payload),
            };
            continue;
        }

        if progressed {
            // Events fired or drivers ran since the blocked drivers last looked. A
            // notified source may also have been cancelled or failed without a signal,
            // so each one looks again before time moves to a later, unrelated timer.
            progressed = false;
            for phase in &mut phases {
                if matches!(phase, Phase::Blocked { .. }) {
                    *phase = Phase::Ready;
                }
            }
            continue;
        }
        let next_timer = phases
            .iter()
            .filter_map(Phase::timer)
            .chain(runtime.next_event_ns())
            .min();
        if let Some(at) = next_timer {
            record(
                runtime,
                SimEvent::new(EventKind::Idle, SOURCE, at.saturating_sub(now)),
            );
            runtime.advance_to(at);
            continue;
        }
        let diagnostics = phases
            .iter()
            .enumerate()
            .filter(|(_, phase)| !matches!(phase, Phase::Done))
            .map(|(driver, phase)| format!("scope {scope} driver {driver}: {}", phase.describe()))
            .collect();
        abort(runtime.fail(
            FailureKind::Deadlock,
            format!(
                "{remaining} of {num_drivers} drivers are unfinished with nothing runnable and no pending timer"
            ),
            diagnostics,
        ));
    }
    // The last quantum may have made events due; they run before the caller continues.
    run_due_events(runtime);
}

/// Completes a blocking wait without parking the only thread: deliver due events,
/// then jump virtual time to the earliest of the wait's timeout, the query deadline,
/// and the next event.
pub fn wait_local(runtime: &SimRuntime, block: &DriverBlock) {
    let changed = || block.ticket().is_some_and(DriverTicket::changed);
    if changed() {
        return;
    }
    record(runtime, SimEvent::new(EventKind::Wait, SOURCE, 0));
    if run_due_events(runtime) && changed() {
        return;
    }
    let timeout = runtime
        .now_ns()
        .saturating_add(duration_ns(block.timeout()));
    let until = deadline_at(runtime)
        .into_iter()
        .chain(block.ticket().and_then(|ticket| ticket.until_ns))
        .fold(timeout, u64::min);
    runtime.advance_to(runtime.next_event_ns().map_or(until, |at| at.min(until)));
    run_due_events(runtime);
}
