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

//! Thread-local memory admission scope for live expression kernel allocations.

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
    static ACTIVE: RefCell<Option<ActiveScope>> = const { RefCell::new(None) };
}

/// Scoped guard activating live memory admission for kernel allocations on the current thread.
/// Any unabsorbed bytes held by this scope are automatically released on drop (including error
/// returns and unwinds).
pub struct EvalMemoryScope {
    previous: Option<ActiveScope>,
    current: ActiveScope,
    _not_send: PhantomData<Rc<()>>,
}

impl EvalMemoryScope {
    #[must_use]
    pub fn enter(tracker: Arc<dyn EvalMemoryTracker>) -> Self {
        let current = ActiveScope {
            tracker,
            held: Arc::new(AtomicUsize::new(0)),
        };
        let previous = ACTIVE.with(|slot| slot.borrow_mut().replace(current.clone()));
        Self {
            previous,
            current,
            _not_send: PhantomData,
        }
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
        ACTIVE.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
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
        if total <= self.bytes {
            return Ok(());
        }
        let add = total - self.bytes;
        let scope = match &self.scope {
            Some(s) => s.clone(),
            None => match ACTIVE.with(|slot| slot.borrow().clone()) {
                Some(s) => s,
                None => return Ok(()),
            },
        };
        scope.tracker.try_reserve(add)?;
        if self.scope.is_none() {
            self.scope = Some(scope);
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

/// Returns whether a bounded evaluation memory scope is currently active on this thread.
#[inline]
pub fn is_active() -> bool {
    ACTIVE.with(|slot| slot.borrow().is_some())
}

/// Returns the number of bytes currently held by the active evaluation memory scope, or `0`
/// when no bounded scope is active.
#[inline]
pub fn held_bytes() -> usize {
    ACTIVE.with(|slot| {
        slot.borrow()
            .as_ref()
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
        let Some(scope) = borrow.as_ref() else {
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
        let Some(scope) = borrow.as_ref() else {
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
