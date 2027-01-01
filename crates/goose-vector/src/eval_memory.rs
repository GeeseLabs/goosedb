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

//! Memory admission scopes for live expression kernel allocations.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::VectorError;

/// Pool adapter backing live expression-evaluation reservations.
pub trait EvalMemoryTracker: Send + Sync {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError>;
    fn release(&self, bytes: usize);
}

// Close and drain the counter in one operation so late transfers retain ownership.
const CLOSED: usize = usize::MAX;

#[derive(Clone)]
struct ActiveScope {
    tracker: Arc<dyn EvalMemoryTracker>,
    held: Arc<AtomicUsize>,
}

thread_local! {
    // Compatibility for kernels that still use the free reservation functions.
    static ACTIVE: RefCell<Vec<ActiveScope>> = const { RefCell::new(Vec::new()) };
}

/// Owns reservations for one evaluation, independently of the calling thread's active kernel.
/// Any unabsorbed bytes held by this scope are automatically released on drop (including error
/// returns and unwinds).
pub struct EvalMemoryScope {
    entered: bool,
    current: ActiveScope,
    _not_send: PhantomData<Rc<()>>,
}

impl EvalMemoryScope {
    /// Create an explicit scope without changing admission for other kernels.
    pub fn new(tracker: Arc<dyn EvalMemoryTracker>) -> Self {
        Self {
            entered: false,
            current: ActiveScope {
                tracker,
                held: Arc::new(AtomicUsize::new(0)),
            },
            _not_send: PhantomData,
        }
    }

    #[must_use]
    pub fn enter(tracker: Arc<dyn EvalMemoryTracker>) -> Self {
        let mut scope = Self::new(tracker);
        ACTIVE.with_borrow_mut(|stack| stack.push(scope.current.clone()));
        scope.entered = true;
        scope
    }

    pub fn held_bytes(&self) -> usize {
        self.current.held.load(Ordering::Acquire)
    }

    /// Only the original tracker may absorb these reservations without a new admission.
    pub fn tracked_by(&self, tracker: &dyn EvalMemoryTracker) -> bool {
        std::ptr::addr_eq(self.current.tracker.as_ref(), tracker)
    }

    /// Atomically transfers ownership of all bytes currently held by this scope to the caller.
    pub fn take_held_bytes(&self) -> usize {
        self.current.held.swap(0, Ordering::AcqRel)
    }

    /// Releases all unabsorbed bytes currently held by this scope back to the tracker.
    fn release_all(&self) {
        let bytes = self.current.held.swap(CLOSED, Ordering::AcqRel);
        if bytes > 0 {
            self.current.tracker.release(bytes);
        }
    }
}

impl Drop for EvalMemoryScope {
    fn drop(&mut self) {
        if self.entered {
            // A reservation may absorb an outer scope while a nested kernel is live.
            ACTIVE.with_borrow_mut(|stack| {
                let index = stack
                    .iter()
                    .rposition(|s| Arc::ptr_eq(&s.held, &self.current.held))
                    .expect("entered evaluation scope");
                stack.remove(index);
            });
        }
        self.release_all();
    }
}

/// RAII reservation guard for a transient per-kernel scratch buffer (such as a reused row
/// `String`). Releases reserved bytes immediately when dropped.
#[derive(Default)]
pub struct EvalScratchGuard {
    scope: Option<ActiveScope>,
    bytes: usize,
}

impl EvalScratchGuard {
    /// Keep an admitted scratch buffer charged when it becomes a kernel output.
    pub fn transfer_to_scope(&mut self) {
        if let Some(scope) = &self.scope
            && scope
                .held
                .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    held.checked_add(self.bytes)
                        .filter(|&total| total != CLOSED)
                })
                .is_ok()
        {
            self.bytes = 0;
        }
    }

    pub fn try_reserve_additional(&mut self, extra: usize) -> exn::Result<(), VectorError> {
        self.try_reserve_total(self.bytes.saturating_add(extra))
    }

    pub fn try_resize(&mut self, total: usize) -> exn::Result<(), VectorError> {
        if total < self.bytes {
            self.scope
                .as_ref()
                .expect("charged scratch")
                .tracker
                .release(self.bytes - total);
            self.bytes = total;
            if total == 0 {
                self.scope = None;
            }
        }
        self.try_reserve_total(total)
    }

    pub fn try_reserve_total(&mut self, total: usize) -> exn::Result<(), VectorError> {
        self.try_reserve_in(None, total)
    }

    /// Bind the first charge to the supplied evaluation, inheriting the active kernel
    /// only when no scope was supplied. Growth stays with the original tracker.
    pub fn try_reserve_in(
        &mut self,
        scope: Option<&EvalMemoryScope>,
        total: usize,
    ) -> exn::Result<(), VectorError> {
        if total <= self.bytes {
            return Ok(());
        }
        let add = total - self.bytes;
        if let Some(bound) = &self.scope {
            bound.tracker.try_reserve(add)?;
        } else {
            let Some(owner) = scope
                .map(|s| s.current.clone())
                .or_else(|| ACTIVE.with_borrow(|stack| stack.last().cloned()))
            else {
                return Ok(());
            };
            owner.tracker.try_reserve(add)?;
            self.scope = Some(owner);
        }
        self.bytes = total;
        Ok(())
    }
}

impl Drop for EvalScratchGuard {
    fn drop(&mut self) {
        if self.bytes > 0
            && let Some(scope) = self.scope.take()
        {
            scope.tracker.release(self.bytes);
            self.bytes = 0;
        }
    }
}

/// Capture the query pool before dispatching I/O to another thread. Standalone
/// readers use the shared container data pool.
#[derive(Clone)]
pub struct ReadBudget {
    query: Option<Arc<dyn EvalMemoryTracker>>,
    host: Option<crate::ContainerMemory>,
}

impl ReadBudget {
    pub fn current_for_host(host: &goose_ir::GlobalContext) -> Self {
        let query = ACTIVE.with(|slot| slot.borrow().last().map(|s| Arc::clone(&s.tracker)));
        let host_budget = if query.is_none() {
            crate::ContainerMemory::current_for_host(host)
        } else {
            None
        };
        Self {
            query,
            host: host_budget,
        }
    }

    pub fn current_with_memory(host_budget: Option<crate::ContainerMemory>) -> Self {
        let query = ACTIVE.with(|slot| slot.borrow().last().map(|s| Arc::clone(&s.tracker)));
        Self {
            host: if query.is_none() { host_budget } else { None },
            query,
        }
    }

    pub fn reserve(
        &self,
        bytes: usize,
        owner: &str,
    ) -> exn::Result<ReadReservation, crate::IoError> {
        if let Some(query) = &self.query {
            query
                .try_reserve(bytes)
                .map_err(crate::IoError::from_vector)?;
        } else if let Some(host) = &self.host {
            host.try_reserve(bytes, owner)
                .map_err(crate::IoError::from_vector)?;
        }
        Ok(ReadReservation {
            budget: self.clone(),
            bytes,
        })
    }
}

pub struct ReadReservation {
    budget: ReadBudget,
    bytes: usize,
}

impl Drop for ReadReservation {
    fn drop(&mut self) {
        if let Some(query) = &self.budget.query {
            query.release(self.bytes);
        } else if let Some(host) = &self.budget.host {
            host.release(self.bytes);
        }
    }
}

/// Returns whether a bounded evaluation memory scope is currently active on this thread.
#[inline]
pub fn is_active() -> bool {
    ACTIVE.with_borrow(|stack| !stack.is_empty())
}

/// Returns the number of bytes currently held by the active evaluation memory scope, or `0`
/// when no bounded scope is active.
#[inline]
pub fn held_bytes() -> usize {
    ACTIVE.with(|slot| {
        slot.borrow()
            .last()
            .map_or(0, |s| s.held.load(Ordering::Acquire))
    })
}

/// Reserves `bytes` from the active evaluation memory scope, failing with
/// `ErrorCode::MemoryLimitExceeded` before allocation if the limit would be exceeded.
#[inline]
pub fn try_reserve_eval_bytes(bytes: usize) -> exn::Result<(), VectorError> {
    if bytes == 0 {
        return Ok(());
    }
    ACTIVE.with(|slot| {
        let borrow = slot.borrow();
        let Some(scope) = borrow.last() else {
            return Ok(());
        };
        scope.tracker.try_reserve(bytes)?;
        scope.held.fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    })
}

/// Releases up to `bytes` from the active evaluation memory scope when an intermediate vector
/// allocated inside the scope is dropped.
#[inline]
pub fn release_eval_bytes(bytes: usize) {
    if bytes == 0 {
        return;
    }
    ACTIVE.with(|slot| {
        let borrow = slot.borrow();
        let Some(scope) = borrow.last() else {
            return;
        };
        let mut cur = scope.held.load(Ordering::Acquire);
        loop {
            let release = cur.min(bytes);
            if release == 0 {
                return;
            }
            match scope.held.compare_exchange_weak(
                cur,
                cur - release,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    scope.tracker.release(release);
                    return;
                }
                Err(actual) => cur = actual,
            }
        }
    });
}
