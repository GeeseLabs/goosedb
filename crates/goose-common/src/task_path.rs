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

//! Exclusive timing on a fragment service path. A parallel scope transfers
//! observation to a single logical driver until its caller resumes.
use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    Input,
    Credit,
    Spill,
    StageSetup,
    ScanIo,
    PoolQueue,
    ExchangeFinish,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Running,
    Waiting(Wait),
}

/// First-to-last completion spread of one parallel scope. Driver IDs are local to that scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct DriverSkew {
    pub span_ns: u64,
    pub last_driver: u64,
}

/// Disjoint breakdown of the residual `rest` (`phase_ns[4]`) bucket on a stage task attempt.
///
/// Field notes:
/// - `pool_queue_wait_ns` tracks driver 0's wait in the worker thread-pool ready queue only;
///   queuing of non-zero drivers is not included.
/// - `os_off_cpu_ns` captures off-CPU wall time while in `Running` outside explicit `Wait` guards
///   (OS scheduler preemption, mutex contention, and any page faults). Local table scans use
///   `pread` (not `mmap`) and are attributed to `scan_io_ns`.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct RestBreakdown {
    #[rkyv(with = rkyv::with::Skip)]
    pub rpc_overhead_ns: u64,
    pub stage_setup_ns: u64,
    pub scan_io_ns: u64,
    pub pool_queue_wait_ns: u64,
    pub os_off_cpu_ns: u64,
    pub exchange_finish_ns: u64,
    #[rkyv(with = rkyv::with::Skip)]
    pub residual_ns: u64,
}

impl RestBreakdown {
    pub fn merge(&mut self, other: Self) {
        self.rpc_overhead_ns += other.rpc_overhead_ns;
        self.stage_setup_ns += other.stage_setup_ns;
        self.scan_io_ns += other.scan_io_ns;
        self.pool_queue_wait_ns += other.pool_queue_wait_ns;
        self.os_off_cpu_ns += other.os_off_cpu_ns;
        self.exchange_finish_ns += other.exchange_finish_ns;
        self.residual_ns += other.residual_ns;
    }

    pub fn as_array(self) -> [u64; 7] {
        [
            self.rpc_overhead_ns,
            self.stage_setup_ns,
            self.scan_io_ns,
            self.pool_queue_wait_ns,
            self.os_off_cpu_ns,
            self.exchange_finish_ns,
            self.residual_ns,
        ]
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Sample {
    /// Execution CPU, input wait, credit wait and spill wait on the sampled path.
    pub phases: [u64; 4],
    /// Exclusive time after driver zero completes, summed over observed scopes.
    pub driver_tail_ns: u64,
    /// Widest complete scope on the sampled path.
    pub skew: Option<DriverSkew>,
    /// Worker-side wall duration of the sampled attempt (`finish - begin`).
    pub worker_wall_ns: u64,
    /// Worker-observed breakdown of `rest` (`rpc_overhead_ns` and `residual_ns` are
    /// finalized on the coordinator against coordinator wall time).
    pub breakdown: RestBreakdown,
    /// Exchange input time-to-first-frame (TTFF) on this stage attempt (max across inputs).
    pub first_frame_ns: Option<u64>,
}

impl Sample {
    fn merge(&mut self, other: Self) {
        for (total, ns) in self.phases.iter_mut().zip(other.phases) {
            *total += ns;
        }
        self.driver_tail_ns += other.driver_tail_ns;
        self.breakdown.merge(other.breakdown);
        if let Some(skew) = other.skew
            && self.skew.is_none_or(|old| old.span_ns < skew.span_ns)
        {
            self.skew = Some(skew);
        }
        if let Some(ttff) = other.first_frame_ns {
            self.first_frame_ns = Some(self.first_frame_ns.map_or(ttff, |old| old.max(ttff)));
        }
    }

    pub fn add_wait(&mut self, reason: Wait, elapsed: u64) {
        match reason {
            Wait::Input => self.phases[1] += elapsed,
            Wait::Credit => self.phases[2] += elapsed,
            Wait::Spill => self.phases[3] += elapsed,
            Wait::StageSetup => self.breakdown.stage_setup_ns += elapsed,
            Wait::ScanIo => self.breakdown.scan_io_ns += elapsed,
            Wait::PoolQueue => self.breakdown.pool_queue_wait_ns += elapsed,
            Wait::ExchangeFinish => self.breakdown.exchange_finish_ns += elapsed,
        }
    }
}

#[derive(Clone)]
enum NowSource {
    Host(Arc<crate::GlobalContext>),
    Fn(fn() -> u64),
}

impl NowSource {
    fn now_ns(&self) -> u64 {
        match self {
            Self::Host(host) => host.monotonic_ns(),
            Self::Fn(now) => now(),
        }
    }
}

#[derive(Clone)]
struct Clock {
    host: Arc<crate::GlobalContext>,
    state: State,
    now_ns: Option<fn() -> u64>,
    started: u64,
    since: u64,
    cpu: Option<u64>,
    sample: Sample,
}
// Both views of a wait are independent performance counters. There is
// no operator handle, plan identity or execution context in the samples.
struct Counters {
    path: Option<Clock>,
    operator: Option<OperatorClock>,
}

thread_local! {static CLOCK: RefCell<Counters> = const { RefCell::new(Counters{path:None,operator:None}) };}

fn replace_path(next: Option<Clock>) -> Option<Clock> {
    CLOCK.with_borrow_mut(|c| std::mem::replace(&mut c.path, next))
}

impl Clock {
    fn current_ns(&self) -> u64 {
        self.now_ns
            .map_or_else(|| self.host.monotonic_ns(), |now| now())
    }

    fn now_source(&self) -> NowSource {
        match self.now_ns {
            Some(now) => NowSource::Fn(now),
            None => NowSource::Host(Arc::clone(&self.host)),
        }
    }

    fn tick(&mut self, next: State) {
        let now = self.current_ns();
        let elapsed = now.saturating_sub(self.since);
        let cpu = self.host.thread_cpu_time_ns();
        match self.state {
            State::Running => {
                let cpu_ns = self
                    .cpu
                    .zip(cpu)
                    .map_or(0, |(a, b)| b.saturating_sub(a).min(elapsed));
                self.sample.phases[0] += cpu_ns;
                self.sample.breakdown.os_off_cpu_ns += elapsed.saturating_sub(cpu_ns);
            }
            State::Waiting(reason) => self.sample.add_wait(reason, elapsed),
        }
        self.since = now;
        self.cpu = cpu;
        self.state = next;
    }
}

pub struct Attempt(Option<Clock>, PhantomData<Rc<()>>);
impl Attempt {
    pub fn begin_host(host: Arc<crate::GlobalContext>) -> Self {
        let now = host.monotonic_ns();
        let cpu = host.thread_cpu_time_ns();
        Self(
            replace_path(Some(Clock {
                host,
                state: State::Running,
                now_ns: None,
                started: now,
                since: now,
                cpu,
                sample: Sample::default(),
            })),
            PhantomData,
        )
    }

    pub fn begin_for_host(host: Arc<crate::GlobalContext>, now_ns: fn() -> u64) -> Self {
        let now = now_ns();
        let cpu = host.thread_cpu_time_ns();
        Self(
            replace_path(Some(Clock {
                host,
                state: State::Running,
                now_ns: Some(now_ns),
                started: now,
                since: now,
                cpu,
                sample: Sample::default(),
            })),
            PhantomData,
        )
    }

    pub fn finish(self) -> Sample {
        let mut clock = replace_path(None).expect("active attempt clock");
        clock.tick(State::Running);
        clock.sample.worker_wall_ns = clock.since.saturating_sub(clock.started);
        clock.sample
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        replace_path(self.0.take());
    }
}

/// Classify a synchronous interval only while this thread services a profiled fragment.
/// Standalone work on every driver, independent of the single sampled
/// critical path. The wall duration includes explicit waits.
#[derive(Clone, Copy, Debug)]
pub struct OperatorTime {
    pub wall_ns: u64,
    pub cpu_ns: Option<u64>,
    pub waits: Sample,
}

impl Default for OperatorTime {
    fn default() -> Self {
        Self {
            wall_ns: 0,
            cpu_ns: Some(0),
            waits: Sample::default(),
        }
    }
}

impl OperatorTime {
    fn merge(&mut self, other: Self) {
        self.wall_ns = self.wall_ns.saturating_add(other.wall_ns);
        self.cpu_ns = self
            .cpu_ns
            .zip(other.cpu_ns)
            .map(|(a, b)| a.saturating_add(b));
        self.waits.merge(other.waits);
    }
}

struct OperatorClock {
    source: NowSource,
    state: State,
    start: u64,
    cpu: Option<u64>,
    since: u64,
    time: OperatorTime,
}
impl OperatorClock {
    fn resume(&mut self) {
        self.start = self.source.now_ns();
        self.since = self.start;
        self.cpu = self.source.cpu_ns();
    }
    fn stop(&mut self) {
        let end = self.source.now_ns();
        self.time.wall_ns = self
            .time
            .wall_ns
            .saturating_add(end.saturating_sub(self.start));
        self.time.cpu_ns = self
            .cpu
            .zip(self.source.cpu_ns())
            .zip(self.time.cpu_ns)
            .map(|((a, b), n)| n.saturating_add(b.saturating_sub(a)));
        self.tick(self.state, end);
    }
    fn tick(&mut self, next: State, now: u64) {
        if let State::Waiting(reason) = self.state {
            self.time
                .waits
                .add_wait(reason, now.saturating_sub(self.since));
        }
        self.state = next;
        self.since = now;
    }
}

impl NowSource {
    fn cpu_ns(&self) -> Option<u64> {
        match self {
            Self::Host(host) => host.thread_cpu_time_ns(),
            Self::Fn(_) => None,
        }
    }
}

/// Measures an exclusive interval. Its parent is suspended for the
/// duration, even if the parent was already waiting. Timers never carry
/// an operator identity between threads.
#[must_use]
pub struct OperatorTimer(Option<OperatorClock>, PhantomData<Rc<()>>);
impl OperatorTimer {
    pub fn begin(host: Option<Arc<crate::GlobalContext>>) -> Self {
        let source = host
            .map(NowSource::Host)
            .or_else(|| CLOCK.with_borrow(|c| c.path.as_ref().map(Clock::now_source)))
            .unwrap_or(NowSource::Fn(crate::GlobalContext::host_monotonic_ns));
        Self::begin_source(source)
    }
    fn begin_source(source: NowSource) -> Self {
        let scope = Self::suspend();
        let mut clock = OperatorClock {
            source,
            state: State::Running,
            start: 0,
            cpu: None,
            since: 0,
            time: OperatorTime::default(),
        };
        clock.resume();
        CLOCK.with_borrow_mut(|c| c.operator = Some(clock));
        scope
    }
    pub fn suspend() -> Self {
        let mut prior = CLOCK.with_borrow_mut(|c| c.operator.take());
        if let Some(parent) = &mut prior {
            parent.stop();
        }
        Self(prior, PhantomData)
    }
    /// End the current interval. The caller owns its metrics and
    /// decides whether to publish this measurement.
    pub fn finish(self) -> OperatorTime {
        let mut clock = CLOCK
            .with_borrow_mut(|c| c.operator.take())
            .expect("active operator timer");
        clock.stop();
        clock.time
    }
}
impl Drop for OperatorTimer {
    fn drop(&mut self) {
        if let Some(parent) = &mut self.0 {
            parent.resume();
        }
        CLOCK.with_borrow_mut(|c| c.operator = self.0.take());
    }
}

#[must_use]
pub struct Interval {
    path: Option<State>,
    operator: Option<State>,
    local: PhantomData<Rc<()>>,
}
#[inline]
fn begin_wait(reason: Wait, only_running: bool) -> Interval {
    CLOCK.with_borrow_mut(|c| {
        let eligible = |state: State| !only_running || state == State::Running;
        let path = c.path.as_mut().filter(|t| eligible(t.state)).map(|t| {
            let prior = t.state;
            t.tick(State::Waiting(reason));
            prior
        });
        let operator = c.operator.as_mut().filter(|t| eligible(t.state)).map(|t| {
            let prior = t.state;
            t.tick(State::Waiting(reason), t.source.now_ns());
            prior
        });
        Interval {
            path,
            operator,
            local: PhantomData,
        }
    })
}

#[inline]
pub fn wait(reason: Wait) -> Interval {
    begin_wait(reason, false)
}
/// Classify a wait only when the active clock is running, preserving enclosing waits.
#[inline]
pub fn wait_if_running(reason: Wait) -> Interval {
    begin_wait(reason, true)
}
impl Drop for Interval {
    #[inline]
    fn drop(&mut self) {
        if self.path.is_none() && self.operator.is_none() {
            return;
        }
        CLOCK.with_borrow_mut(|c| {
            if let Some(prior) = self.path
                && let Some(t) = &mut c.path
            {
                t.tick(prior);
            }
            if let Some(prior) = self.operator
                && let Some(t) = &mut c.operator
            {
                t.tick(prior, t.source.now_ns());
            }
        });
    }
}

#[derive(Default)]
struct ScopeMeasurement {
    sample: Sample,
    completed: usize,
    first: Option<u64>,
    zero: Option<u64>,
    last: Option<(u64, usize)>,
}

impl ScopeMeasurement {
    fn complete(&mut self, driver: usize, now: u64) {
        self.completed += 1;
        self.first = Some(self.first.map_or(now, |first| first.min(now)));
        if driver == 0 {
            self.zero = Some(now);
        }
        if self
            .last
            .is_none_or(|(last, prior)| now > last || (now == last && driver < prior))
        {
            self.last = Some((now, driver));
        }
    }

    fn sample(&self, drivers: usize) -> Sample {
        let mut result = self.sample;
        if drivers > 1
            && self.completed == drivers
            && let (Some(first), Some(zero), Some((last, driver))) =
                (self.first, self.zero, self.last)
        {
            result.merge(Sample {
                driver_tail_ns: last - zero,
                skew: Some(DriverSkew {
                    span_ns: last - first,
                    last_driver: driver as u64,
                }),
                ..Default::default()
            });
        }
        result
    }
}

/// Owned handle for attributing off-quantum waits of driver zero (pool ready queue,
/// parked block waits) directly into the enclosing `Fork` sample without `unsafe`.
#[derive(Clone)]
pub struct ScopeHandle {
    now: NowSource,
    measured: Arc<Mutex<ScopeMeasurement>>,
}

impl ScopeHandle {
    pub fn now_ns(&self) -> u64 {
        self.now.now_ns()
    }

    pub fn add_wait(&self, reason: Wait, ns: u64) {
        if ns == 0 {
            return;
        }
        self.measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .add_wait(reason, ns);
    }

    pub fn add_os_off_cpu(&self, ns: u64) {
        if ns == 0 {
            return;
        }
        self.measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .breakdown
            .os_off_cpu_ns += ns;
    }
}

/// A synchronous fork/join detaches its outer clock. Only driver zero follows
/// the recorded path, even when its quanta migrate between pool threads.
pub struct Fork {
    outer: Option<Clock>,
    operator: OperatorTimer,
    driver_times: Mutex<OperatorTime>,
    drivers: usize,
    measured: Option<Arc<Mutex<ScopeMeasurement>>>,
    // The outer clock must be restored on the thread that detached it.
    same_thread: PhantomData<*mut ()>,
}

pub struct Branch<'a> {
    host: Option<&'a Arc<crate::GlobalContext>>,
    now: Option<fn() -> u64>,
    measured: Option<&'a Mutex<ScopeMeasurement>>,
    operator: Option<(&'a NowSource, &'a Mutex<OperatorTime>)>,
}
impl Fork {
    pub fn detach(drivers: usize) -> Self {
        let outer = replace_path(None).map(|mut c| {
            c.tick(c.state);
            c
        });
        let measured = outer
            .as_ref()
            .map(|_| Arc::new(Mutex::new(ScopeMeasurement::default())));
        Self {
            outer,
            operator: OperatorTimer::suspend(),
            driver_times: Mutex::new(OperatorTime::default()),
            drivers,
            measured,
            same_thread: PhantomData,
        }
    }
    pub fn branch(&self) -> Branch<'_> {
        Branch {
            host: self.outer.as_ref().map(|c| &c.host),
            now: self.outer.as_ref().and_then(|c| c.now_ns),
            measured: self.measured.as_deref(),
            operator: self
                .operator
                .0
                .as_ref()
                .map(|c| (&c.source, &self.driver_times)),
        }
    }
    pub fn handle(&self) -> Option<ScopeHandle> {
        let now = self.outer.as_ref().map(Clock::now_source)?;
        let measured = self.measured.as_ref().map(Arc::clone)?;
        Some(ScopeHandle { now, measured })
    }
}
impl Branch<'_> {
    pub fn now_ns(&self) -> Option<u64> {
        self.now
            .map(|f| f())
            .or_else(|| self.host.map(|host| host.monotonic_ns()))
    }

    pub fn add_wait(&self, reason: Wait, ns: u64) {
        if ns == 0 {
            return;
        }
        let Some(measured) = self.measured else {
            return;
        };
        measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .add_wait(reason, ns);
    }

    pub fn run<T>(&self, driver: usize, work: impl FnOnce() -> T) -> T {
        if let Some((source, totals)) = self.operator {
            let timer = OperatorTimer::begin_source(source.clone());
            let result = self.run_path(driver, work);
            let time = timer.finish();
            totals.lock().unwrap_or_else(|p| p.into_inner()).merge(time);
            return result;
        }
        self.run_path(driver, work)
    }

    fn run_path<T>(&self, driver: usize, work: impl FnOnce() -> T) -> T {
        if driver != 0 {
            return work();
        }
        let (Some(host), Some(measured)) = (self.host, self.measured) else {
            return work();
        };
        let scope = match self.now {
            Some(now) => Attempt::begin_for_host(Arc::clone(host), now),
            None => Attempt::begin_host(Arc::clone(host)),
        };
        let result = work();
        let durations = scope.finish();
        let mut total = measured.lock().unwrap_or_else(|p| p.into_inner());
        total.sample.merge(durations);
        result
    }

    /// A yield or park leaves the logical driver live and does not count as completion.
    pub fn completed(&self, driver: usize) {
        if let (Some(timestamp), Some(measured)) = (self.now_ns(), self.measured) {
            measured
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .complete(driver, timestamp);
        }
    }
}
impl Drop for Fork {
    fn drop(&mut self) {
        if let Some(parent) = &mut self.operator.0 {
            parent.time.merge(
                *self
                    .driver_times
                    .get_mut()
                    .unwrap_or_else(|p| p.into_inner()),
            );
        }
        if let (Some(mut c), Some(measured)) = (self.outer.take(), self.measured.as_ref()) {
            let drop_now = c.current_ns();
            let sums = measured.lock().unwrap_or_else(|p| p.into_inner());
            let mut sub = sums.sample(self.drivers);
            // Attribute post-completion thread wake / scope join latency (`done_cv` /
            // `handle.join`) to `os_off_cpu_ns`, bounded by the fork's actual
            // unexplained wall slack.
            if sums.completed == self.drivers
                && let Some((last_ts, _)) = sums.last
            {
                let fork_wall = drop_now.saturating_sub(c.since);
                let accounted = sub
                    .phases
                    .into_iter()
                    .chain([
                        sub.driver_tail_ns,
                        sub.breakdown.stage_setup_ns,
                        sub.breakdown.scan_io_ns,
                        sub.breakdown.pool_queue_wait_ns,
                        sub.breakdown.os_off_cpu_ns,
                        sub.breakdown.exchange_finish_ns,
                    ])
                    .fold(0u64, u64::saturating_add);
                let slack = fork_wall.saturating_sub(accounted);
                let post_complete = drop_now.saturating_sub(last_ts).min(slack);
                sub.breakdown.os_off_cpu_ns += post_complete;
            }
            drop(sums);
            c.sample.merge(sub);
            c.since = drop_now;
            c.cpu = c.host.thread_cpu_time_ns();
            replace_path(Some(c));
        }
    }
}
