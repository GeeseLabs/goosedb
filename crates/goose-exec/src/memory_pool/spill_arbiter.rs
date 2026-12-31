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

//! Query-scoped arbitration at disk replay admission. Prefer larger consumers, then
//! earlier registrations. Ordinary operator-local spilling does not spend this budget.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::Weak;

use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::error::ExecError;

pub type CheckCancelled<'a> = &'a dyn Fn() -> exn::Result<(), ExecError>;

pub trait SpillConsumer: Send + Sync {
    fn reclaimable_bytes(&self) -> usize;
    /// Return the released reservation before accounting for newly retained writer memory.
    /// Any error is terminal: partial groups or rows may already have been written.
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError>;
}

/// Charge only writes issued by this eviction. Both measurements are made while
/// holding the partition writer lock so concurrent drivers cannot affect the delta.
pub struct SpillWork<'a> {
    cancelled: CheckCancelled<'a>,
    remaining: Option<u64>,
    written: u64,
    writer_growth: usize,
}

impl<'a> SpillWork<'a> {
    pub fn new(remaining: u64, cancelled: CheckCancelled<'a>) -> Self {
        Self {
            remaining: Some(remaining),
            ..Self::explicit_flush(cancelled)
        }
    }

    // An explicit flush polls each write but may still stage small slices.
    pub(crate) fn explicit_flush(cancelled: CheckCancelled<'a>) -> Self {
        Self {
            cancelled,
            remaining: None,
            written: 0,
            writer_growth: 0,
        }
    }

    pub(crate) fn is_forced(&self) -> bool {
        self.remaining.is_some()
    }

    pub(crate) fn cancellation(&self) -> CheckCancelled<'a> {
        self.cancelled
    }

    pub fn record(
        &mut self,
        written: u64,
        before: usize,
        after: usize,
    ) -> exn::Result<(), ExecError> {
        self.writer_growth = self
            .writer_growth
            .saturating_add(after.saturating_sub(before));
        self.written = self.written.saturating_add(written);
        (self.cancelled)()?;
        if self.remaining.is_some_and(|limit| self.written > limit) {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Disk replay exhausted its query-wide forced spill byte budget"
            ));
        }
        Ok(())
    }
}

/// Bound repeated tiny evictions as well as their unproductive I/O. These limits
/// cover exceptional cross-operator reclamation only. Normal partition writes
/// can process arbitrarily many multiples of the query's resident budget.
pub const MAX_STALLED_SPILLS: usize = 64;

#[derive(Default, Debug)]
pub struct SpillUsage {
    pub stalled_attempts: usize,
    /// Forced writes not yet repaid by released reservations. An eviction that
    /// returns at least the bytes it wrote leaves this unchanged, so a query can
    /// stream through many times its budget. Thrashing accumulates it instead.
    pub written: u64,
}

#[derive(Debug)]
pub struct SpillArbiter {
    consumers: Mutex<Vec<Weak<dyn SpillConsumer>>>,
    pub arbitration: Mutex<SpillUsage>,
    byte_limit: u64,
}

/// Dropping the registration waits for any outstanding spill before the operator
/// seals or transfers its state. The registry does not keep a finished plan alive.
pub struct SpillRegistration {
    arbiter: Arc<SpillArbiter>,
    consumer: Weak<dyn SpillConsumer>,
}

impl Drop for SpillRegistration {
    fn drop(&mut self) {
        let _guard = self.arbiter.arbitration.lock();
        self.arbiter
            .consumers
            .lock()
            .retain(|c| !c.ptr_eq(&self.consumer));
    }
}

impl SpillArbiter {
    /// Permit up to one complete query memory budget of compressed writes beyond
    /// the reservations those writes released.
    pub fn new(query_limit: usize) -> Self {
        Self {
            consumers: Mutex::default(),
            arbitration: Mutex::default(),
            byte_limit: query_limit as u64,
        }
    }

    pub fn register<T: SpillConsumer + 'static>(
        self: &Arc<Self>,
        consumer: &Arc<T>,
    ) -> SpillRegistration {
        let weak = Arc::downgrade(consumer) as Weak<dyn SpillConsumer>;
        self.consumers.lock().push(weak.clone());
        SpillRegistration {
            arbiter: self.clone(),
            consumer: weak,
        }
    }

    /// Call only at a source boundary, before publishing rows and outside consumer locks.
    /// Recheck admission under the gate before spending I/O on behalf of another driver.
    /// `read` must leave its state unchanged when it fails, because it can run again.
    pub fn retry<T>(
        &self,
        mut read: impl FnMut() -> exn::Result<T, ExecError>,
        check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<T, ExecError> {
        match read() {
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded => {}
            result => return result,
        }
        self.readmit(read, check_cancelled)
    }

    /// An evicted consumer must wait for its evictor to use the released memory.
    /// Enter without the optimistic read in `retry` and without any consumer lock.
    pub(crate) fn readmit<T>(
        &self,
        mut read: impl FnMut() -> exn::Result<T, ExecError>,
        check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<T, ExecError> {
        let mut usage = self.arbitration.try_lock().unwrap_or_else(|| {
            let _wait = goose_ir::timeline::enter(|| {
                goose_ir::timeline::Activity::Wait("memory arbitration")
            });
            self.arbitration.lock()
        });
        check_cancelled()?;
        let consumers: Vec<_> = self
            .consumers
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let mut ranked: Vec<_> = consumers
            .into_iter()
            .map(|consumer| (consumer.reclaimable_bytes(), consumer))
            .filter(|(bytes, _)| *bytes != 0)
            .collect();
        ranked.sort_by_key(|(bytes, _)| Reverse(*bytes));
        // A concurrent driver may have returned memory while we ranked the victims.
        check_cancelled()?;
        let mut blocked = match read() {
            Err(error) if error.code == ErrorCode::MemoryLimitExceeded => error,
            result => return result,
        };
        for (_, consumer) in ranked {
            check_cancelled()?;
            if usage.stalled_attempts >= MAX_STALLED_SPILLS || usage.written >= self.byte_limit {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "Disk replay exhausted its forced spill budget ({} stalled attempts, {} bytes written): {blocked}",
                    usage.stalled_attempts, usage.written
                )));
            }
            let mut work = SpillWork::new(self.byte_limit - usage.written, &check_cancelled);
            let result = {
                let _spill = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Spill);
                consumer.spill(&mut work)
            };
            usage.written = usage.written.saturating_add(work.written);
            // An error may follow a partial write; the owner is now failed as well.
            let released = result?;
            // Writes that returned memory made progress; only the excess counts.
            let repaid = released.saturating_sub(work.writer_growth);
            usage.written = usage.written.saturating_sub(repaid as u64);
            check_cancelled()?;
            match read() {
                Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {
                    blocked = error;
                    // Writers retain some of the victim's returned charge. Even if this
                    // victim made little progress, later victims may admit the same frame.
                    usage.stalled_attempts += 1;
                    if usage.stalled_attempts >= MAX_STALLED_SPILLS {
                        exn::bail!(ExecError::memory_limit_exceeded(format!(
                            "Disk replay exhausted its stalled attempts; last eviction returned {released} bytes of reservations and grew its writers by {} bytes: {blocked}",
                            work.writer_growth
                        )));
                    }
                }
                result => {
                    usage.stalled_attempts = 0;
                    return result;
                }
            }
        }
        Err(blocked)
    }
}
