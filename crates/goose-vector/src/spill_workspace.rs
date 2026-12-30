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

//! Strongly typed, strictly FIFO spill workspace protocol.
//!
//! The pure synchronous state machine in `core` contains zero I/O, zero async tasks,
//! zero clocks, and zero locks. Every transition maps 1:1 to a discrete `(SpillEvent, SpillAction)`
//! step that can be recorded and checked by the refinement validator under `feature =
//! "test-utils"`.
//!
//! [`SpillWorkspace`] wraps that state machine with a thin mutex + condvar shell
//! and issues RAII, non-cloneable [`SpillPermit`] and [`SpillWriterCharge`] leases
//! physically isolated from the shared operator data pool.

pub(crate) mod core;
#[cfg(feature = "test-utils")]
mod trace;

#[cfg(feature = "test-utils")]
pub use core::DEFAULT_SPILL_SLOTS;
#[cfg(feature = "test-utils")]
pub use core::SpillAction;
#[cfg(feature = "test-utils")]
pub use core::SpillEvent;
#[cfg(feature = "test-utils")]
pub use core::SpillWorkspaceCore;
#[cfg(feature = "test-utils")]
pub use core::SpillWorkspaceSnapshot;
#[cfg(feature = "test-utils")]
pub use core::TicketId;
#[cfg(feature = "test-utils")]
pub use core::TraceFrame;
#[cfg(feature = "test-utils")]
pub use core::WaiterEntry;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
#[cfg(feature = "test-utils")]
pub use trace::TraceViolation;
#[cfg(feature = "test-utils")]
pub use trace::check_trace;
#[cfg(feature = "test-utils")]
pub use trace::check_trace_quiescent;
#[cfg(feature = "test-utils")]
pub use trace::export_trace_jsonl;
#[cfg(feature = "test-utils")]
pub use trace::export_trace_jsonl_with_data_pool_brackets;

use crate::VectorError;
use crate::container_memory::CachePadded;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterOutcome {
    Granted {
        ticket: core::TicketId,
        bytes: usize,
    },
    TooLarge {
        requested_bytes: usize,
        available_capacity: usize,
    },
}

#[derive(Debug)]
struct WorkspaceInner {
    core: core::SpillWorkspaceCore,
    outcomes: BTreeMap<core::TicketId, WaiterOutcome>,
    // A permit can be released by a different thread. Retire its owner by ticket.
    #[cfg(debug_assertions)]
    owners: BTreeMap<core::TicketId, std::thread::ThreadId>,
}

/// Thread-safe FIFO spill workspace shell issuing RAII [`SpillPermit`] and
/// [`SpillWriterCharge`] leases backed by the FIFO spill state machine.
#[derive(Debug)]
pub struct SpillWorkspace {
    inner: Mutex<WorkspaceInner>,
    cv: Condvar,
    data_pool_active: Option<Arc<CachePadded<AtomicUsize>>>,
}

impl SpillWorkspace {
    /// Creates a standalone [`SpillWorkspace`] with `total_bytes` capacity and `max_slots` slots.
    pub fn new(total_bytes: usize, max_slots: usize) -> Arc<Self> {
        Self::with_data_pool_counter(total_bytes, max_slots, None)
    }

    pub(crate) fn with_data_pool_counter(
        total_bytes: usize,
        max_slots: usize,
        data_pool_active: Option<Arc<CachePadded<AtomicUsize>>>,
    ) -> Arc<Self> {
        let effective_slots =
            if data_pool_active.is_some() && max_slots == core::DEFAULT_SPILL_SLOTS {
                core::adaptive_spill_slots()
            } else {
                max_slots
            };
        Self::with_effective_slots(total_bytes, effective_slots, data_pool_active)
    }

    pub(crate) fn with_data_pool_counter_for_host(
        total_bytes: usize,
        max_slots: usize,
        data_pool_active: Option<Arc<CachePadded<AtomicUsize>>>,
        host: &goose_ir::GlobalContext,
    ) -> Arc<Self> {
        let effective_slots =
            if data_pool_active.is_some() && max_slots == core::DEFAULT_SPILL_SLOTS {
                core::adaptive_spill_slots_for_host(host)
            } else {
                max_slots
            };
        Self::with_effective_slots(total_bytes, effective_slots, data_pool_active)
    }

    fn with_effective_slots(
        total_bytes: usize,
        effective_slots: usize,
        data_pool_active: Option<Arc<CachePadded<AtomicUsize>>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(WorkspaceInner {
                core: core::SpillWorkspaceCore::new(total_bytes, effective_slots),
                outcomes: BTreeMap::new(),
                #[cfg(debug_assertions)]
                owners: BTreeMap::new(),
            }),
            cv: Condvar::new(),
            data_pool_active,
        })
    }

    fn data_pool_active_bytes(&self) -> usize {
        self.data_pool_active
            .as_ref()
            .map_or(0, |counter| counter.0.load(Ordering::Acquire))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WorkspaceInner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Synchronizes total workspace capacity after a host envelope update.
    pub fn sync_total_bytes(&self, total_bytes: usize) {
        let mut guard = self.lock();
        if total_bytes > guard.core.total_bytes() {
            let read_data = || self.data_pool_active_bytes();
            let _ = guard
                .core
                .step_with_data_pool(core::SpillEvent::SetTotalBytes { total_bytes }, read_data);
            self.drain_ready_waiters(&mut guard);
            self.cv.notify_all();
        }
    }

    pub fn total_bytes(&self) -> usize {
        self.lock().core.total_bytes()
    }

    #[cfg(feature = "test-utils")]
    pub fn max_slots(&self) -> usize {
        self.lock().core.max_slots()
    }

    #[cfg(feature = "test-utils")]
    pub fn adaptive_slots() -> usize {
        core::adaptive_spill_slots()
    }

    pub fn writer_bytes(&self) -> usize {
        self.lock().core.writer_bytes()
    }

    pub fn active_scratch_bytes(&self) -> usize {
        self.lock().core.active_scratch_bytes()
    }

    pub fn waiter_count(&self) -> usize {
        self.lock().core.waiter_count()
    }

    /// Wakes all waiting threads (e.g. immediately after setting an external cancellation flag).
    pub fn notify_waiters(&self) {
        self.cv.notify_all();
    }

    #[cfg(feature = "test-utils")]
    pub fn enable_trace(&self) {
        self.lock().core.enable_trace();
    }

    #[cfg(feature = "test-utils")]
    pub fn take_trace(&self) -> Vec<TraceFrame> {
        self.lock().core.take_trace()
    }

    fn drain_ready_waiters(&self, guard: &mut WorkspaceInner) {
        let read_data = || self.data_pool_active_bytes();
        while let Some(front) = guard.core.front_waiter() {
            match guard
                .core
                .step_with_data_pool(core::SpillEvent::GrantHead, read_data)
            {
                core::SpillAction::Granted { ticket, bytes } => {
                    guard
                        .outcomes
                        .insert(front.ticket, WaiterOutcome::Granted { ticket, bytes });
                }
                core::SpillAction::TooLarge {
                    requested_bytes,
                    available_capacity,
                } => {
                    guard.outcomes.insert(
                        front.ticket,
                        WaiterOutcome::TooLarge {
                            requested_bytes,
                            available_capacity,
                        },
                    );
                }
                core::SpillAction::StillWaiting => break,
                other => {
                    debug_assert!(false, "unexpected GrantHead action: {other:?}");
                    break;
                }
            }
        }
    }

    /// Acquires a transient scratch [`SpillPermit`] in strict FIFO order.
    ///
    /// Returns [`ErrorCode::MemoryLimitExceeded`] immediately (without enqueueing) when
    /// `bytes` exceeds the currently available scratch capacity (`total_bytes - writer_bytes`),
    /// allowing callers to subdivide batches while holding zero permits.
    pub fn acquire_permit(
        self: &Arc<Self>,
        bytes: usize,
        owner: &str,
    ) -> exn::Result<SpillPermit, VectorError> {
        self.acquire_permit_cancellable(bytes, owner, None)
    }

    /// Acquires a transient scratch [`SpillPermit`] in strict FIFO order, aborting with
    /// [`ErrorCode::Cancelled`] and cleanly cancelling its waiter entry if `cancel` is set.
    pub fn acquire_permit_cancellable(
        self: &Arc<Self>,
        bytes: usize,
        owner: &str,
        cancel: Option<&AtomicBool>,
    ) -> exn::Result<SpillPermit, VectorError> {
        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            exn::bail!(VectorError::new(
                ErrorCode::Cancelled,
                format!("{owner} cancelled before acquiring spill workspace permit")
            ));
        }

        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        #[cfg(debug_assertions)]
        debug_assert!(
            !guard.held_by_caller(),
            "re-entrant SpillPermit acquisition on the same thread is forbidden ({owner})"
        );
        let waiter_ticket = match guard
            .core
            .step_with_data_pool(core::SpillEvent::RequestPermit { bytes }, read_data)
        {
            core::SpillAction::Granted { ticket, bytes } => {
                return Ok(guard.permit(self, ticket, bytes));
            }
            core::SpillAction::TooLarge {
                requested_bytes,
                available_capacity,
            } => {
                exn::bail!(VectorError::new(
                    ErrorCode::MemoryLimitExceeded,
                    format!(
                        "{owner} requested {requested_bytes} bytes exceeding dedicated spill workspace capacity of {available_capacity} bytes"
                    )
                ));
            }
            core::SpillAction::Enqueued { ticket, .. } => ticket,
            other => {
                exn::bail!(VectorError::new(
                    ErrorCode::Internal,
                    format!("Unexpected spill workspace RequestPermit action: {other:?}")
                ));
            }
        };

        loop {
            if let Some(outcome) = guard.outcomes.remove(&waiter_ticket) {
                match outcome {
                    WaiterOutcome::Granted { ticket, bytes } => {
                        let permit = guard.permit(self, ticket, bytes);
                        drop(guard);
                        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                            drop(permit);
                            exn::bail!(VectorError::new(
                                ErrorCode::Cancelled,
                                format!("{owner} cancelled while acquiring spill workspace permit")
                            ));
                        }
                        return Ok(permit);
                    }
                    WaiterOutcome::TooLarge {
                        requested_bytes,
                        available_capacity,
                    } => {
                        exn::bail!(VectorError::new(
                            ErrorCode::MemoryLimitExceeded,
                            format!(
                                "{owner} requested {requested_bytes} bytes exceeding dedicated spill workspace capacity of {available_capacity} bytes"
                            )
                        ));
                    }
                }
            }

            if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                let _ = guard.core.step_with_data_pool(
                    core::SpillEvent::CancelWaiter {
                        ticket: waiter_ticket,
                    },
                    read_data,
                );
                // Cancelling a head waiter may unblock subsequent queued waiters.
                self.drain_ready_waiters(&mut guard);
                self.cv.notify_all();
                exn::bail!(VectorError::new(
                    ErrorCode::Cancelled,
                    format!("{owner} cancelled while waiting for spill workspace permit")
                ));
            }

            guard = if cancel.is_some() {
                let (next, _) = self
                    .cv
                    .wait_timeout(guard, Duration::from_millis(5))
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                next
            } else {
                self.cv
                    .wait(guard)
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            };
        }
    }

    fn resize_permit(
        &self,
        ticket: core::TicketId,
        new_bytes: usize,
        owner: &str,
    ) -> exn::Result<(), VectorError> {
        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        match guard.core.step_with_data_pool(
            core::SpillEvent::ResizePermit { ticket, new_bytes },
            read_data,
        ) {
            core::SpillAction::Resized {
                old_bytes,
                new_bytes,
                ..
            } => {
                if new_bytes < old_bytes {
                    self.drain_ready_waiters(&mut guard);
                    self.cv.notify_all();
                }
                Ok(())
            }
            core::SpillAction::TooLarge {
                requested_bytes,
                available_capacity,
            } => {
                exn::bail!(VectorError::new(
                    ErrorCode::MemoryLimitExceeded,
                    format!(
                        "{owner} requested resize to {requested_bytes} bytes with {available_capacity} bytes available in dedicated spill workspace"
                    )
                ));
            }
            other => {
                exn::bail!(VectorError::new(
                    ErrorCode::Internal,
                    format!("Unexpected spill workspace ResizePermit action: {other:?}")
                ));
            }
        }
    }

    fn release_permit(&self, ticket: core::TicketId) {
        let mut guard = self.lock();
        #[cfg(debug_assertions)]
        guard.owners.remove(&ticket);
        let read_data = || self.data_pool_active_bytes();
        let _ = guard
            .core
            .step_with_data_pool(core::SpillEvent::ReleasePermit { ticket }, read_data);
        self.drain_ready_waiters(&mut guard);
        self.cv.notify_all();
    }

    fn reserve_writer_buffer(
        &self,
        delta_bytes: usize,
        owner: &str,
    ) -> exn::Result<(), VectorError> {
        if delta_bytes == 0 {
            return Ok(());
        }
        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        loop {
            match guard.core.step_with_data_pool(
                core::SpillEvent::ReserveWriterBuffer { delta_bytes },
                read_data,
            ) {
                core::SpillAction::Resized { .. } => {
                    // Growing writer_bytes shrinks available scratch capacity; pop any
                    // now-oversize head waiter immediately so the FIFO queue cannot stall.
                    self.drain_ready_waiters(&mut guard);
                    self.cv.notify_all();
                    return Ok(());
                }
                core::SpillAction::TooLarge {
                    requested_bytes,
                    available_capacity,
                } => {
                    // If transient scratch permits are currently occupying space that could
                    // satisfy this writer buffer once released, wait for them to drain.
                    let max_without_scratch = guard
                        .core
                        .total_bytes()
                        .saturating_sub(guard.core.writer_bytes());
                    let can_wait =
                        guard.core.active_permit_count() > 0 && delta_bytes <= max_without_scratch;
                    #[cfg(debug_assertions)]
                    let holds_permit = guard.held_by_caller();
                    #[cfg(not(debug_assertions))]
                    let holds_permit = false;

                    if can_wait && !holds_permit {
                        guard = self
                            .cv
                            .wait(guard)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        continue;
                    }

                    exn::bail!(VectorError::new(
                        ErrorCode::MemoryLimitExceeded,
                        format!(
                            "{owner} requested {requested_bytes} writer buffer bytes with {available_capacity} bytes available in dedicated spill workspace"
                        )
                    ));
                }
                other => {
                    exn::bail!(VectorError::new(
                        ErrorCode::Internal,
                        format!("Unexpected spill workspace ReserveWriterBuffer action: {other:?}")
                    ));
                }
            }
        }
    }

    /// Non-blocking, atomic check-and-reserve for opportunistic writer buffer tiers.
    /// Succeeds only when `writer_bytes + delta_bytes <= max_writer_bytes` and enough free
    /// workspace capacity exists without waiting on transient permits.
    pub(crate) fn try_reserve_writer_buffer_within(
        &self,
        delta_bytes: usize,
        max_writer_bytes: usize,
    ) -> bool {
        if delta_bytes == 0 {
            return true;
        }
        let mut guard = self.lock();
        let used_writers = guard.core.writer_bytes();
        if used_writers.saturating_add(delta_bytes) > max_writer_bytes {
            return false;
        }
        if used_writers
            .saturating_add(guard.core.active_scratch_bytes())
            .saturating_add(delta_bytes)
            > guard.core.total_bytes()
        {
            return false;
        }
        let read_data = || self.data_pool_active_bytes();
        match guard.core.step_with_data_pool(
            core::SpillEvent::ReserveWriterBuffer { delta_bytes },
            read_data,
        ) {
            core::SpillAction::Resized { .. } => {
                self.drain_ready_waiters(&mut guard);
                self.cv.notify_all();
                true
            }
            _ => false,
        }
    }

    fn release_writer_buffer(&self, delta_bytes: usize) {
        if delta_bytes == 0 {
            return;
        }
        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        let _ = guard.core.step_with_data_pool(
            core::SpillEvent::ReleaseWriterBuffer { delta_bytes },
            read_data,
        );
        self.drain_ready_waiters(&mut guard);
        self.cv.notify_all();
    }
}

/// RAII, non-cloneable transient scratch permit issued by [`SpillWorkspace`].
///
/// Dropping a `SpillPermit` deterministically releases its charged bytes and wakes
/// the head of the FIFO waiter queue, including across panic unwinds.
#[must_use = "dropping a SpillPermit immediately releases its reserved spill scratch bytes"]
#[derive(Debug)]
pub struct SpillPermit {
    workspace: Arc<SpillWorkspace>,
    ticket: core::TicketId,
    bytes: usize,
}

impl WorkspaceInner {
    #[cfg(debug_assertions)]
    fn held_by_caller(&self) -> bool {
        let caller = std::thread::current().id();
        self.owners.values().any(|&id| id == caller)
    }

    fn permit(
        &mut self,
        workspace: &Arc<SpillWorkspace>,
        ticket: core::TicketId,
        bytes: usize,
    ) -> SpillPermit {
        #[cfg(debug_assertions)]
        self.owners.insert(ticket, std::thread::current().id());
        SpillPermit {
            workspace: Arc::clone(workspace),
            ticket,
            bytes,
        }
    }
}

impl SpillPermit {
    #[cfg(feature = "test-utils")]
    pub fn ticket(&self) -> core::TicketId {
        self.ticket
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Shrinks the permit to `new_bytes` (no-op if `new_bytes >= self.bytes`), immediately
    /// making the freed bytes available to queued FIFO waiters.
    pub fn shrink_to(&mut self, new_bytes: usize) {
        if new_bytes >= self.bytes {
            return;
        }
        let res = self
            .workspace
            .resize_permit(self.ticket, new_bytes, "SpillPermit::shrink_to");
        debug_assert!(res.is_ok(), "shrinking an active SpillPermit cannot fail");
        if res.is_ok() {
            self.bytes = new_bytes;
        }
    }

    /// Resizes the permit to `new_bytes` (either shrinking or growing within remaining capacity).
    pub fn resize(&mut self, new_bytes: usize, owner: &str) -> exn::Result<(), VectorError> {
        if new_bytes == self.bytes {
            return Ok(());
        }
        self.workspace
            .resize_permit(self.ticket, new_bytes, owner)?;
        self.bytes = new_bytes;
        Ok(())
    }
}

impl Drop for SpillPermit {
    fn drop(&mut self) {
        self.workspace.release_permit(self.ticket);
    }
}

/// Strongly typed, RAII, non-cloneable charge for persistent compact spill writer buffers.
///
/// Physically bound to [`SpillWorkspace`] — cannot access or charge the shared operator
/// data pool at compile time.
#[must_use = "dropping a SpillWriterCharge releases its persistent writer buffer reservation"]
#[derive(Debug, Default)]
pub struct SpillWriterCharge {
    workspace: Option<Arc<SpillWorkspace>>,
    bytes: usize,
}

impl SpillWriterCharge {
    /// Creates a writer charge bound to an optional [`SpillWorkspace`].
    pub fn new(workspace: Option<Arc<SpillWorkspace>>) -> Self {
        Self {
            workspace,
            bytes: 0,
        }
    }

    /// Creates an unmetered writer charge (used when no container memory budget is active).
    pub fn unmetered() -> Self {
        Self {
            workspace: None,
            bytes: 0,
        }
    }

    pub fn is_metered(&self) -> bool {
        self.workspace.is_some()
    }

    pub fn workspace(&self) -> Option<&Arc<SpillWorkspace>> {
        self.workspace.as_ref()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn grow_to(&mut self, bytes: usize, owner: &str) -> exn::Result<(), VectorError> {
        if let Some(workspace) = &self.workspace {
            let delta = bytes.saturating_sub(self.bytes);
            workspace.reserve_writer_buffer(delta, owner)?;
            self.bytes = self.bytes.max(bytes);
        }
        Ok(())
    }

    /// Non-blocking variant of [`Self::grow_to`] that atomically enforces
    /// `writer_bytes + delta <= max_writer_bytes` and available workspace headroom without
    /// waiting on transient permits, so callers can immediately step down to a smaller tier.
    pub fn try_grow_to_within(&mut self, bytes: usize, max_writer_bytes: usize) -> bool {
        if let Some(workspace) = &self.workspace {
            let delta = bytes.saturating_sub(self.bytes);
            if !workspace.try_reserve_writer_buffer_within(delta, max_writer_bytes) {
                return false;
            }
            self.bytes = self.bytes.max(bytes);
        }
        true
    }

    pub fn shrink_to(&mut self, bytes: usize) {
        if let Some(workspace) = &self.workspace {
            let release = self.bytes.saturating_sub(bytes);
            if release > 0 {
                workspace.release_writer_buffer(release);
                self.bytes -= release;
            }
        }
    }
}

impl Drop for SpillWriterCharge {
    fn drop(&mut self) {
        if let Some(workspace) = &self.workspace
            && self.bytes > 0
        {
            workspace.release_writer_buffer(self.bytes);
        }
    }
}
