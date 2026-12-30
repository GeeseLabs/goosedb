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
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::global::simulation::clock::Clock;
use crate::global::simulation::clock::SimClock;
use crate::global::simulation::entropy::EntropyDomain;
use crate::global::simulation::entropy::SplitMix64;
use crate::global::simulation::entropy::fnv1a;
use crate::global::simulation::timer::TimerId;
use crate::global::simulation::timer::TimerWheel;

/// Number of live simulation runtimes in this process. Host paths read it with one
/// relaxed load and skip every simulation lookup while it is zero.
static INSTALLED: AtomicUsize = AtomicUsize::new(0);

/// True while any [`SimRuntime`] exists in this process.
#[inline]
pub fn simulation_installed() -> bool {
    INSTALLED.load(Ordering::Relaxed) != 0
}

/// What a recorded event represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EventKind {
    /// A scheduler quantum for one logical driver.
    Quantum,
    /// A driver resumed after a notification.
    Wake,
    /// A timer fired.
    Timer,
    /// The clock jumped to the next deadline because nothing was runnable.
    Idle,
    /// A blocking wait completed without parking a host thread.
    Wait,
    /// An injected fault fired.
    Fault,
    /// A simulated network delivery.
    Network,
    /// A simulated storage completion.
    Storage,
    /// A workload or harness step.
    Workload,
}

impl EventKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Quantum => "quantum",
            Self::Wake => "wake",
            Self::Timer => "timer",
            Self::Idle => "idle",
            Self::Wait => "wait",
            Self::Fault => "fault",
            Self::Network => "network",
            Self::Storage => "storage",
            Self::Workload => "workload",
        }
    }
}

/// A typed trace entry: the event kind, the component that produced it, and a
/// component-defined value such as a driver index or a request number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SimEvent {
    pub kind: EventKind,
    pub source: &'static str,
    pub detail: u64,
}

impl SimEvent {
    pub const fn new(kind: EventKind, source: &'static str, detail: u64) -> Self {
        Self {
            kind,
            source,
            detail,
        }
    }
}

impl fmt::Display for SimEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}#{}", self.kind.name(), self.source, self.detail)
    }
}

/// A recorded event with the virtual time at which it happened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceRecord {
    pub virtual_ns: u64,
    pub event: SimEvent,
}

/// A named decision point where the runtime may inject a fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FaultPoint {
    /// A memory reservation is refused as if the budget were exhausted.
    MemoryReserve,
    /// A fault owned by a component outside this list.
    Named(&'static str),
}

impl FaultPoint {
    pub fn name(self) -> &'static str {
        match self {
            Self::MemoryReserve => "memory_reserve",
            Self::Named(name) => name,
        }
    }
}

/// Settings for one simulation run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    /// Upper bound on recorded events. Exceeding it reports a livelock.
    pub max_events: u64,
    /// Logical work units in a scheduler quantum are drawn from this inclusive range.
    pub quantum_units: (u32, u32),
    /// Virtual time charged for one logical work unit.
    pub unit_ns: u64,
    /// Probability per million that each fault point fires.
    pub faults: BTreeMap<FaultPoint, u32>,
}

impl SimConfig {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            max_events: 1_000_000,
            quantum_units: (1, 8),
            unit_ns: 1_000,
            faults: BTreeMap::new(),
        }
    }

    pub fn max_events(mut self, max_events: u64) -> Self {
        self.max_events = max_events;
        self
    }

    pub fn quantum_units(mut self, min: u32, max: u32) -> Self {
        let min = min.max(1);
        self.quantum_units = (min, max.max(min));
        self
    }

    pub fn fault(mut self, point: FaultPoint, per_million: u32) -> Self {
        self.faults.insert(point, per_million.min(1_000_000));
        self
    }
}

/// Why a simulation stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Unfinished work with nothing runnable and no pending timer.
    Deadlock,
    /// The event budget ran out before the work finished.
    Livelock,
    /// A checked property did not hold.
    Invariant,
}

impl FailureKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Deadlock => "deadlock",
            Self::Livelock => "livelock",
            Self::Invariant => "invariant",
        }
    }
}

/// A structured failure report. It carries everything needed to replay the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimFailure {
    pub kind: FailureKind,
    pub seed: u64,
    pub virtual_ns: u64,
    /// The last event recorded before the failure.
    pub event: Option<SimEvent>,
    /// The last fault injected before the failure.
    pub fault: Option<&'static str>,
    pub invariant: String,
    pub trace_digest: u64,
    pub diagnostics: Vec<String>,
}

impl fmt::Display for SimFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} at virtual_ns={} seed={} trace_digest={:016x}: {}",
            self.kind.name(),
            self.virtual_ns,
            self.seed,
            self.trace_digest,
            self.invariant
        )?;
        if let Some(event) = self.event {
            write!(f, " (last event {event})")?;
        }
        if let Some(fault) = self.fault {
            write!(f, " (last fault {fault})")?;
        }
        for line in &self.diagnostics {
            write!(f, "\n  {line}")?;
        }
        Ok(())
    }
}

type EventAction = Box<dyn FnOnce(&SimRuntime) + Send>;

struct Scheduled {
    event: SimEvent,
    action: EventAction,
}

const TRACE_TAIL: usize = 32;

struct SimState {
    streams: BTreeMap<EntropyDomain, SplitMix64>,
    timers: TimerWheel<Scheduled>,
    events: u64,
    digest: u64,
    tail: VecDeque<TraceRecord>,
    last_fault: Option<&'static str>,
    faults_fired: u64,
    failure: Option<SimFailure>,
    sequences: BTreeMap<EntropyDomain, u64>,
}

/// Rounds of `SimRuntime::clear_pending_timers` before rearming drops count as a
/// livelock.
const CLEAR_ROUNDS: usize = 16;

/// The seeded virtual clock, entropy streams, timer wheel, and trace of one run.
///
/// Every scheduling decision, timer, wake, and injected fault is folded into a
/// 64-bit trace digest. Two runs with the same seed and the same workload produce
/// the same digest.
pub struct SimRuntime {
    config: SimConfig,
    clock: SimClock,
    hash_seed: u64,
    state: Mutex<SimState>,
    /// Events whose actions have run, on any thread and in any scope. A scheduler reads
    /// it to notice events that a nested scope delivered inside one of its quanta.
    delivered: AtomicU64,
}

impl fmt::Debug for SimRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimRuntime")
            .field("seed", &self.config.seed)
            .field("virtual_ns", &self.clock.now_ns())
            .finish_non_exhaustive()
    }
}

impl Clock for SimRuntime {
    fn now_ns(&self) -> u64 {
        self.clock.now_ns()
    }
}

impl Drop for SimRuntime {
    fn drop(&mut self) {
        INSTALLED.fetch_sub(1, Ordering::Relaxed);
    }
}

impl SimRuntime {
    pub fn new(mut config: SimConfig) -> Arc<Self> {
        // The fields are public, so a configuration built without the setters is
        // normalized here: a quantum has at least one unit, its range is ordered, and a
        // unit advances virtual time.
        let (min, max) = config.quantum_units;
        let min = min.max(1);
        config.quantum_units = (min, max.max(min));
        config.unit_ns = config.unit_ns.max(1);
        INSTALLED.fetch_add(1, Ordering::Relaxed);
        // A zero seed would be indistinguishable from an unseeded table in reports.
        let hash_seed = EntropyDomain::Hash.derive_seed(config.seed).max(1);
        Arc::new(Self {
            config,
            clock: SimClock::new(0),
            hash_seed,
            state: Mutex::new(SimState {
                streams: BTreeMap::new(),
                timers: TimerWheel::default(),
                events: 0,
                digest: fnv1a(b"goose-simulation"),
                tail: VecDeque::with_capacity(TRACE_TAIL),
                last_fault: None,
                faults_fired: 0,
                failure: None,
                sequences: BTreeMap::new(),
            }),
            delivered: AtomicU64::new(0),
        })
    }

    pub fn from_seed(seed: u64) -> Arc<Self> {
        Self::new(SimConfig::new(seed))
    }

    fn lock(&self) -> MutexGuard<'_, SimState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn seed(&self) -> u64 {
        self.config.seed
    }

    pub fn config(&self) -> &SimConfig {
        &self.config
    }

    pub fn clock(&self) -> &SimClock {
        &self.clock
    }

    pub fn now_ns(&self) -> u64 {
        self.clock.now_ns()
    }

    /// Jumps virtual time forward. Never moves it backward.
    pub fn advance_to(&self, at_ns: u64) -> u64 {
        self.clock.advance_to(at_ns)
    }

    pub fn advance_by(&self, delta_ns: u64) -> u64 {
        self.clock.advance_by(delta_ns)
    }

    /// The seed for process-local hash tables created under this runtime. It is a
    /// constant of the master seed, so table layouts never depend on draw order.
    pub fn hash_seed(&self) -> u64 {
        self.hash_seed
    }

    pub fn next_u64(&self, domain: EntropyDomain) -> u64 {
        self.lock()
            .streams
            .entry(domain)
            .or_insert_with(|| SplitMix64::new(domain.derive_seed(self.config.seed)))
            .next_u64()
    }

    /// A value in `0..bound` from `domain`.
    pub fn below(&self, domain: EntropyDomain, bound: u64) -> u64 {
        if bound <= 1 {
            return 0;
        }
        let value = self.next_u64(domain);
        ((u128::from(value) * u128::from(bound)) >> 64) as u64
    }

    /// A strictly increasing counter for identifiers that must sort by creation.
    /// Each domain counts independently, so one component's identifiers never shift
    /// when another component creates more of its own.
    pub fn next_sequence(&self, domain: EntropyDomain) -> u64 {
        let mut state = self.lock();
        let sequence = state.sequences.entry(domain).or_insert(0);
        // A wrapped counter would break creation order, so stop instead.
        *sequence = sequence
            .checked_add(1)
            .expect("simulation sequence exhausted");
        *sequence
    }

    /// Logical work units for the next scheduler quantum.
    pub fn quantum_units(&self) -> u32 {
        let (min, max) = self.config.quantum_units;
        min + self.below(EntropyDomain::Scheduler, u64::from(max - min) + 1) as u32
    }

    pub fn unit_ns(&self) -> u64 {
        self.config.unit_ns
    }

    /// Records an event in the trace and charges it to the event budget.
    /// Returns a livelock failure once the budget is exhausted.
    pub fn record(&self, event: SimEvent) -> Result<(), Box<SimFailure>> {
        let mut state = self.lock();
        self.record_locked(&mut state, event)
    }

    fn record_locked(&self, state: &mut SimState, event: SimEvent) -> Result<(), Box<SimFailure>> {
        let at = self.clock.now_ns();
        // The budget check below fails long before the counter could saturate.
        state.events = state.events.saturating_add(1);
        let mut digest = state.digest;
        for word in [
            at,
            event.kind as u64,
            fnv1a(event.source.as_bytes()),
            event.detail,
        ] {
            digest = SplitMix64::mix(digest ^ word);
        }
        state.digest = digest;
        if state.tail.len() == TRACE_TAIL {
            state.tail.pop_front();
        }
        state.tail.push_back(TraceRecord {
            virtual_ns: at,
            event,
        });
        if state.events > self.config.max_events {
            let failure = self.failure_locked(
                state,
                FailureKind::Livelock,
                format!(
                    "event budget of {} exhausted before the work finished",
                    self.config.max_events
                ),
                Vec::new(),
            );
            return Err(Box::new(failure));
        }
        Ok(())
    }

    /// Whether `point` fires now. Every positive decision is recorded in the trace and
    /// charged to the event budget, so an exhausted budget is reported here as well.
    pub fn inject(&self, point: FaultPoint) -> Result<bool, Box<SimFailure>> {
        let Some(&rate) = self.config.faults.get(&point) else {
            return Ok(false);
        };
        let domain = EntropyDomain::Faults;
        let mut state = self.lock();
        let fired = state
            .streams
            .entry(domain)
            .or_insert_with(|| SplitMix64::new(domain.derive_seed(self.config.seed)))
            .chance(rate);
        if !fired {
            return Ok(false);
        }
        state.last_fault = Some(point.name());
        state.faults_fired = state.faults_fired.saturating_add(1);
        let event = SimEvent::new(EventKind::Fault, point.name(), state.faults_fired);
        let recorded = self.record_locked(&mut state, event);
        drop(state);
        recorded.map(|()| true)
    }

    pub fn faults_fired(&self) -> u64 {
        self.lock().faults_fired
    }

    /// Schedules `action` to run when virtual time reaches `at_ns`.
    pub fn schedule_at(
        &self,
        at_ns: u64,
        event: SimEvent,
        action: impl FnOnce(&SimRuntime) + Send + 'static,
    ) -> TimerId {
        self.lock().timers.schedule(
            at_ns,
            Scheduled {
                event,
                action: Box::new(action),
            },
        )
    }

    pub fn schedule_after(
        &self,
        delay_ns: u64,
        event: SimEvent,
        action: impl FnOnce(&SimRuntime) + Send + 'static,
    ) -> TimerId {
        self.schedule_at(self.now_ns().saturating_add(delay_ns), event, action)
    }

    /// Cancels a pending event. Returns false when it already ran.
    pub fn cancel(&self, id: TimerId) -> bool {
        let removed = self.lock().timers.cancel(id);
        // The action is dropped only after the lock is released, because dropping
        // what it captured may call back into this runtime.
        removed.is_some()
    }

    /// Detaches every pending event without running it and returns how many were
    /// cleared. A finished or failed run calls this so an action that captured this
    /// runtime, a context, or a reservation never keeps it alive in a cycle.
    ///
    /// The actions are dropped only after the lock is released, because dropping what
    /// they captured may call back into this runtime. Events scheduled by those drops
    /// are cleared as well.
    ///
    /// Drops that keep scheduling new events are bounded: after `CLEAR_ROUNDS` rounds
    /// the run fails as a livelock and the rest stay pending.
    pub fn clear_pending_timers(&self) -> usize {
        let mut cleared = 0;
        for _ in 0..CLEAR_ROUNDS {
            let detached = self.lock().timers.take_all();
            if detached.is_empty() {
                return cleared;
            }
            cleared += detached.len();
            drop(detached);
        }
        if self.pending_events() > 0 {
            self.fail(
                FailureKind::Livelock,
                format!(
                    "timer actions kept scheduling events while being cleared for {CLEAR_ROUNDS} rounds"
                ),
                Vec::new(),
            );
        }
        cleared
    }

    pub fn next_event_ns(&self) -> Option<u64> {
        self.lock().timers.next_deadline()
    }

    pub fn pending_events(&self) -> usize {
        self.lock().timers.len()
    }

    /// Runs every event due at the current virtual time in `(deadline_ns, seq)` order.
    /// An action may schedule more events, including ones due immediately. Returns the
    /// first stored failure once one exists, even if a component recovered from it.
    pub fn run_due_events(&self) -> Result<usize, Box<SimFailure>> {
        let mut fired = 0;
        loop {
            let now = self.clock.now_ns();
            let mut state = self.lock();
            if let Some(failure) = &state.failure {
                return Err(Box::new(failure.clone()));
            }
            let Some((_, scheduled)) = state.timers.pop_due(now) else {
                return Ok(fired);
            };
            let recorded = self.record_locked(&mut state, scheduled.event);
            // Release the lock before the action runs or is dropped: either may call
            // back into this runtime.
            drop(state);
            recorded?;
            (scheduled.action)(self);
            self.delivered.fetch_add(1, Ordering::AcqRel);
            fired += 1;
        }
    }

    /// How many events have been delivered so far. It only grows, so a scheduler that
    /// sees it advance knows an event ran, even one delivered by a nested scope.
    pub fn events_delivered(&self) -> u64 {
        self.delivered.load(Ordering::Acquire)
    }

    /// Advances to and runs each pending event until none remain.
    pub fn run_until_idle(&self) -> Result<usize, Box<SimFailure>> {
        let mut fired = 0;
        while let Some(at) = self.next_event_ns() {
            self.advance_to(at);
            fired += self.run_due_events()?;
        }
        match self.failure() {
            Some(failure) => Err(Box::new(failure)),
            None => Ok(fired),
        }
    }

    pub fn events_recorded(&self) -> u64 {
        self.lock().events
    }

    pub fn trace_digest(&self) -> u64 {
        self.lock().digest
    }

    /// The most recent trace entries, oldest first.
    pub fn trace_tail(&self) -> Vec<TraceRecord> {
        self.lock().tail.iter().copied().collect()
    }

    /// Builds and stores a failure report. The first stored failure is kept.
    pub fn fail(
        &self,
        kind: FailureKind,
        invariant: impl Into<String>,
        diagnostics: Vec<String>,
    ) -> SimFailure {
        let mut state = self.lock();
        self.failure_locked(&mut state, kind, invariant.into(), diagnostics)
    }

    fn failure_locked(
        &self,
        state: &mut SimState,
        kind: FailureKind,
        invariant: String,
        diagnostics: Vec<String>,
    ) -> SimFailure {
        let failure = SimFailure {
            kind,
            seed: self.config.seed,
            virtual_ns: self.clock.now_ns(),
            event: state.tail.back().map(|record| record.event),
            fault: state.last_fault,
            invariant,
            trace_digest: state.digest,
            diagnostics,
        };
        state.failure.get_or_insert_with(|| failure.clone());
        failure
    }

    /// The first failure reported during the run.
    pub fn failure(&self) -> Option<SimFailure> {
        self.lock().failure.clone()
    }
}
