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

//! Driver wake signals, I/O wait tickets, and cooperative quantum step outcomes.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::task_path::Wait;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::pool::PoolState;
use crate::pool::sim;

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

    pub fn notify(&self) {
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
    pub(crate) until_ns: Option<u64>,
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

    pub(crate) fn subscribe(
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

    pub(crate) fn changed(&self) -> bool {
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

    pub(crate) fn sink_io(ticket: Option<DriverTicket>) -> Self {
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

    pub(crate) fn state(&self) -> &'static str {
        match self.kind {
            DriverBlockKind::ScanIo => "scan IO",
            DriverBlockKind::SinkIo => "sink IO",
            DriverBlockKind::ExchangeInput => "exchange input",
            DriverBlockKind::OutputCredit => "output credit",
        }
    }
    pub(crate) fn ticket(&self) -> Option<&DriverTicket> {
        self.ticket.as_ref()
    }
    pub(crate) fn timeout(&self) -> Duration {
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
    pub(crate) fn task_wait(&self) -> goose_ir::task_path::Wait {
        match self.kind {
            DriverBlockKind::ScanIo => Wait::ScanIo,
            DriverBlockKind::ExchangeInput => Wait::Input,
            DriverBlockKind::SinkIo | DriverBlockKind::OutputCredit => Wait::Credit,
        }
    }
    pub(crate) fn sampled_wait(&self) -> Option<goose_ir::task_path::Interval> {
        Some(goose_ir::task_path::wait(self.task_wait()))
    }
    pub(crate) fn wait_local(&self) {
        if goose_ir::runtime::simulation_installed()
            && let Some(context) = crate::pool::try_active_driver_host()
            && let Some(runtime) = context.simulation()
        {
            return sim::wait_local(runtime, self);
        }
        self.wait_local_native();
    }

    pub(crate) fn wait_local_for_host(&self, host: &goose_ir::GlobalContext) {
        if goose_ir::runtime::simulation_installed()
            && let Some(runtime) = host.simulation()
        {
            return sim::wait_local(runtime, self);
        }
        self.wait_local_native();
    }

    fn wait_local_native(&self) {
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
