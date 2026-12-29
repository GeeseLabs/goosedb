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

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use crossbeam_deque::Injector;
use crossbeam_deque::Steal;
use crossbeam_deque::Stealer;
use crossbeam_deque::Worker;
use goose_vector::IoWakeSignal;
use goose_vector::MorselIoState;
use parking_lot::Mutex;

use crate::pool::DriverTicket;

pub enum ReadyPop<T> {
    Ready(T),
    Blocked(Option<DriverTicket>),
    Empty,
}

/// Composite [`IoWakeSignal`] waking a blocked driver as soon as **any** distinct underlying
/// signal advances past its observed generation (for example when deferred morsels belong to
/// different prefetch hubs or per-morsel async slots).
struct AnyIoWakeSignal {
    signals: Vec<(Arc<dyn IoWakeSignal>, u64)>,
}

impl IoWakeSignal for AnyIoWakeSignal {
    fn generation(&self) -> u64 {
        u64::from(
            self.signals
                .iter()
                .any(|(sig, obs)| sig.generation() != *obs),
        )
    }

    fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
        if self.generation() != observed {
            return false;
        }
        for (sig, obs) in &self.signals {
            if !sig.subscribe(Arc::clone(&waker), *obs) {
                return false;
            }
        }
        true
    }
}

/// Work-stealing morsel dispatcher backed by `crossbeam_deque`.
/// Splits the initial morsels into balanced, contiguous runs, one per driver-local queue,
/// so each driver reads neighboring morsels (such as consecutive row groups of one file),
/// and enables Ready-First out-of-order stealing across drivers when remote I/O stragglers
/// are still in flight.
pub struct MorselDispatcher<T: Send> {
    injector: Injector<T>,
    workers: Vec<Mutex<Option<Worker<T>>>>,
    stealers: Vec<Stealer<T>>,
    deferred: Mutex<VecDeque<T>>,
    has_deferred: AtomicBool,
}

impl<T: Send> MorselDispatcher<T> {
    pub fn new(items: impl IntoIterator<Item = T>, num_drivers: usize) -> Self {
        let n = num_drivers.max(1);
        let injector = Injector::new();
        let mut raw_workers = Vec::with_capacity(n);
        let mut stealers = Vec::with_capacity(n);
        for _ in 0..n {
            let w = Worker::new_fifo();
            stealers.push(w.stealer());
            raw_workers.push(w);
        }
        // The first `rem` drivers take one extra morsel. Local queues avoid global contention.
        let items: Vec<T> = items.into_iter().collect();
        let (base, rem) = (items.len() / n, items.len() % n);
        let mut items = items.into_iter();
        for (idx, worker) in raw_workers.iter().enumerate() {
            for item in items.by_ref().take(base + usize::from(idx < rem)) {
                worker.push(item);
            }
        }
        let workers = raw_workers
            .into_iter()
            .map(|w| Mutex::new(Some(w)))
            .collect();
        Self {
            injector,
            workers,
            stealers,
            deferred: Mutex::new(VecDeque::new()),
            has_deferred: AtomicBool::new(false),
        }
    }

    pub fn take_worker(&self, driver_id: usize) -> Worker<T> {
        self.workers[driver_id]
            .lock()
            .take()
            .expect("Driver worker already taken")
    }

    #[cfg(feature = "test-utils")]
    pub fn pop(&self, local: &Worker<T>, driver_id: usize) -> Option<T> {
        if self.has_deferred.load(Ordering::Acquire) {
            let mut deferred = self.deferred.lock();
            if let Some(item) = deferred.pop_front() {
                if deferred.is_empty() {
                    self.has_deferred.store(false, Ordering::Release);
                }
                return Some(item);
            }
        }
        if let Some(task) = local.pop() {
            return Some(task);
        }
        loop {
            match self.injector.steal_batch_and_pop(local) {
                Steal::Success(t) => return Some(t),
                Steal::Empty => break,
                Steal::Retry => continue,
            }
        }
        let n = self.stealers.len();
        for offset in 1..n {
            let peer = (driver_id + offset) % n;
            loop {
                match self.stealers[peer].steal_batch_and_pop(local) {
                    Steal::Success(t) => return Some(t),
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
        }
        None
    }

    /// Pops the next ready morsel (`matches!(io_state(&item), MorselIoState::Ready)`), bypassing
    /// any head-of-line in-flight morsels to steal already-resident morsels from `deferred`,
    /// `local`, `injector`, or peer queues. When every remaining morsel is still in flight, parks
    /// them unpinned in `deferred` and returns [`ReadyPop::Blocked`] with an event-driven
    /// [`DriverTicket`] (or `None` when a custom source uses unnotified readiness polling).
    pub fn pop_ready(
        &self,
        local: &Worker<T>,
        driver_id: usize,
        mut io_state: impl FnMut(&T) -> MorselIoState,
    ) -> ReadyPop<T> {
        if self.has_deferred.load(Ordering::Acquire) {
            let mut deferred = self.deferred.lock();
            if let Some(idx) = deferred
                .iter()
                .position(|item| matches!(io_state(item), MorselIoState::Ready))
            {
                let ready = deferred.remove(idx).expect("checked index");
                if deferred.is_empty() {
                    self.has_deferred.store(false, Ordering::Release);
                }
                return ReadyPop::Ready(ready);
            }
        }

        let mut still_inflight: Vec<T> = Vec::new();
        let mut saw_inflight = false;

        while let Some(item) = local.pop() {
            if matches!(io_state(&item), MorselIoState::Ready) {
                self.stash_deferred(still_inflight);
                return ReadyPop::Ready(item);
            }
            saw_inflight = true;
            still_inflight.push(item);
        }

        if !saw_inflight {
            // Normal steal-on-empty fast path: batch-steal half of a peer run to preserve
            // contiguous locality on local NVMe, falling back to Ready-First scan only if
            // the stolen head happens to be in flight.
            loop {
                match self.injector.steal_batch_and_pop(local) {
                    Steal::Success(item) => {
                        if matches!(io_state(&item), MorselIoState::Ready) {
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                        break;
                    }
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
            if still_inflight.is_empty() {
                let n = self.stealers.len();
                for offset in 1..n {
                    let peer = (driver_id + offset) % n;
                    let mut stole = None;
                    loop {
                        match self.stealers[peer].steal_batch_and_pop(local) {
                            Steal::Success(item) => {
                                stole = Some(item);
                                break;
                            }
                            Steal::Empty => break,
                            Steal::Retry => continue,
                        }
                    }
                    if let Some(item) = stole {
                        if matches!(io_state(&item), MorselIoState::Ready) {
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                        break;
                    }
                }
            }
            while let Some(item) = local.pop() {
                if matches!(io_state(&item), MorselIoState::Ready) {
                    self.stash_deferred(still_inflight);
                    return ReadyPop::Ready(item);
                }
                still_inflight.push(item);
            }
        }

        // Slow path: head-of-line morsels are in flight; probe injector and peers one item at
        // a time for any already-completed morsel before yielding.
        loop {
            match self.injector.steal() {
                Steal::Success(item) => {
                    if matches!(io_state(&item), MorselIoState::Ready) {
                        self.stash_deferred(still_inflight);
                        return ReadyPop::Ready(item);
                    }
                    still_inflight.push(item);
                }
                Steal::Empty => break,
                Steal::Retry => continue,
            }
        }
        let n = self.stealers.len();
        for offset in 1..n {
            let peer = (driver_id + offset) % n;
            loop {
                match self.stealers[peer].steal() {
                    Steal::Success(item) => {
                        if matches!(io_state(&item), MorselIoState::Ready) {
                            self.stash_deferred(still_inflight);
                            return ReadyPop::Ready(item);
                        }
                        still_inflight.push(item);
                    }
                    Steal::Empty => break,
                    Steal::Retry => continue,
                }
            }
        }

        if still_inflight.is_empty() && !self.has_deferred.load(Ordering::Acquire) {
            return ReadyPop::Empty;
        }

        let mut deferred = self.deferred.lock();
        deferred.extend(still_inflight);
        if deferred.is_empty() {
            self.has_deferred.store(false, Ordering::Release);
            return ReadyPop::Empty;
        }
        self.has_deferred.store(true, Ordering::Release);
        // Re-check under the lock in case an in-flight slot completed during peer probing,
        // while collecting distinct wake signals across every remaining pending item.
        let mut unique_signals: Vec<(Arc<dyn IoWakeSignal>, u64)> = Vec::new();
        let mut saw_unnotified = false;
        let mut ready_idx = None;
        for (idx, item) in deferred.iter().enumerate() {
            match io_state(item) {
                MorselIoState::Ready => {
                    ready_idx = Some(idx);
                    break;
                }
                MorselIoState::Pending(Some((sig, obs))) => {
                    let addr = Arc::as_ptr(&sig) as *const () as usize;
                    if !unique_signals
                        .iter()
                        .any(|(existing, _)| Arc::as_ptr(existing) as *const () as usize == addr)
                    {
                        unique_signals.push((sig, obs));
                    }
                }
                MorselIoState::Pending(None) => {
                    saw_unnotified = true;
                }
            }
        }
        if let Some(idx) = ready_idx {
            let ready = deferred.remove(idx).expect("checked index");
            if deferred.is_empty() {
                self.has_deferred.store(false, Ordering::Release);
            }
            return ReadyPop::Ready(ready);
        }
        if saw_unnotified {
            // An unnotified pending split requires the shorter 2ms fallback poll interval.
            return ReadyPop::Blocked(None);
        }
        let ticket = match unique_signals.len() {
            0 => None,
            1 => {
                let (sig, obs) = unique_signals.pop().expect("single signal");
                Some(DriverTicket::from_io(sig, obs))
            }
            _ => Some(DriverTicket::from_io(
                Arc::new(AnyIoWakeSignal {
                    signals: unique_signals,
                }),
                0,
            )),
        };
        ReadyPop::Blocked(ticket)
    }

    fn stash_deferred(&self, items: Vec<T>) {
        if items.is_empty() {
            return;
        }
        let mut deferred = self.deferred.lock();
        deferred.extend(items);
        self.has_deferred
            .store(!deferred.is_empty(), Ordering::Release);
    }
}
