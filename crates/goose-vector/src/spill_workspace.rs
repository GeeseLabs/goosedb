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
//! [`SpillWorkspaceCore`] is a pure synchronous state machine with zero I/O, zero
//! async tasks, zero clocks, and zero locks. Every transition maps 1:1 to a discrete
//! `(SpillEvent, SpillAction)` step that can be recorded and checked by the refinement
//! validator under `feature = "test-utils"`.
//!
//! [`SpillWorkspace`] wraps [`SpillWorkspaceCore`] with a thin mutex + condvar shell
//! and issues RAII, non-cloneable [`SpillPermit`] and [`SpillWriterCharge`] leases
//! physically isolated from the shared operator data pool.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;

use crate::VectorError;
use crate::container_memory::CachePadded;

/// Default maximum number of concurrent scratch permits allowed in a [`SpillWorkspace`].
pub const DEFAULT_SPILL_SLOTS: usize = 8;

/// Monotonic identifier for both queued waiters and granted transient spill scratch permits.
///
/// A queued waiter keeps the exact same [`TicketId`] when promoted into the active set by
/// [`SpillEvent::GrantHead`], allowing 1:1 trace alignment with formal verification models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TicketId(pub u64);

impl TicketId {
    /// Sentinel identifier used in writer-buffer reservation/release actions.
    pub const WRITER_BUFFER: Self = Self(0);
}

/// Entry in the strict FIFO waiter queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaiterEntry {
    pub ticket: TicketId,
    pub requested_bytes: usize,
}

/// Pure state-machine events for [`SpillWorkspaceCore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpillEvent {
    RequestPermit { bytes: usize },
    GrantHead,
    ResizePermit { ticket: TicketId, new_bytes: usize },
    ReleasePermit { ticket: TicketId },
    CancelWaiter { ticket: TicketId },
    ReserveWriterBuffer { delta_bytes: usize },
    ReleaseWriterBuffer { delta_bytes: usize },
    SetTotalBytes { total_bytes: usize },
}

/// Pure state-machine outputs for [`SpillWorkspaceCore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpillAction {
    Granted {
        ticket: TicketId,
        bytes: usize,
    },
    Enqueued {
        ticket: TicketId,
        bytes: usize,
    },
    Resized {
        ticket: TicketId,
        old_bytes: usize,
        new_bytes: usize,
    },
    Released {
        ticket: TicketId,
        bytes: usize,
    },
    Cancelled {
        ticket: TicketId,
        bytes: usize,
    },
    TooLarge {
        requested_bytes: usize,
        available_capacity: usize,
    },
    StillWaiting,
    TotalUpdated {
        old_bytes: usize,
        new_bytes: usize,
    },
}

/// Immutable snapshot of [`SpillWorkspaceCore`] state for trace recording and refinement checks.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillWorkspaceSnapshot {
    pub total_bytes: usize,
    pub max_slots: usize,
    pub writer_bytes: usize,
    pub active_scratch_bytes: usize,
    pub active_permits: BTreeMap<TicketId, usize>,
    pub waiters: Vec<WaiterEntry>,
    pub data_pool_active_bytes: usize,
}

/// Single recorded transition `(before, event, action, after)` for refinement validation.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceFrame {
    pub before: SpillWorkspaceSnapshot,
    pub event: SpillEvent,
    pub action: SpillAction,
    pub after: SpillWorkspaceSnapshot,
}

/// Pure synchronous FIFO state machine governing dedicated spill workspace memory.
///
/// Contains no locks, no I/O, no timers, and no async state.
#[derive(Debug, Clone)]
pub struct SpillWorkspaceCore {
    total_bytes: usize,
    max_slots: usize,
    writer_bytes: usize,
    active: BTreeMap<TicketId, usize>,
    active_scratch_bytes: usize,
    waiters: VecDeque<WaiterEntry>,
    next_ticket_id: u64,
    #[cfg(feature = "test-utils")]
    trace: Option<Vec<TraceFrame>>,
}

impl SpillWorkspaceCore {
    /// Creates a new pure state machine with `total_bytes` capacity and `max_slots` concurrency.
    pub fn new(total_bytes: usize, max_slots: usize) -> Self {
        Self {
            total_bytes,
            max_slots: max_slots.max(1),
            writer_bytes: 0,
            active: BTreeMap::new(),
            active_scratch_bytes: 0,
            waiters: VecDeque::new(),
            next_ticket_id: 1,
            #[cfg(feature = "test-utils")]
            trace: None,
        }
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    pub fn max_slots(&self) -> usize {
        self.max_slots
    }

    pub fn writer_bytes(&self) -> usize {
        self.writer_bytes
    }

    pub fn active_scratch_bytes(&self) -> usize {
        self.active_scratch_bytes
    }

    pub fn active_permit_count(&self) -> usize {
        self.active.len()
    }

    pub fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    pub fn front_waiter(&self) -> Option<WaiterEntry> {
        self.waiters.front().copied()
    }

    pub fn available_scratch_capacity(&self) -> usize {
        self.total_bytes.saturating_sub(self.writer_bytes)
    }

    /// Updates total capacity when the host envelope grows (e.g. a larger worker budget).
    /// Never shrinks below currently charged bytes.
    pub fn set_total_bytes(&mut self, total_bytes: usize) {
        let floor = self.writer_bytes.saturating_add(self.active_scratch_bytes);
        let _ = self.step(SpillEvent::SetTotalBytes {
            total_bytes: total_bytes.max(floor),
        });
    }

    #[cfg(feature = "test-utils")]
    pub fn enable_trace(&mut self) {
        if self.trace.is_none() {
            self.trace = Some(Vec::new());
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn disable_trace(&mut self) {
        self.trace = None;
    }

    #[cfg(feature = "test-utils")]
    pub fn take_trace(&mut self) -> Vec<TraceFrame> {
        self.trace.as_mut().map(std::mem::take).unwrap_or_default()
    }

    #[cfg(feature = "test-utils")]
    pub fn trace(&self) -> &[TraceFrame] {
        self.trace.as_deref().unwrap_or(&[])
    }

    #[cfg(feature = "test-utils")]
    pub fn snapshot(&self, data_pool_active_bytes: usize) -> SpillWorkspaceSnapshot {
        SpillWorkspaceSnapshot {
            total_bytes: self.total_bytes,
            max_slots: self.max_slots,
            writer_bytes: self.writer_bytes,
            active_scratch_bytes: self.active_scratch_bytes,
            active_permits: self.active.clone(),
            waiters: self.waiters.iter().copied().collect(),
            data_pool_active_bytes,
        }
    }

    /// Executes one pure transition without external data-pool telemetry.
    pub fn step(&mut self, event: SpillEvent) -> SpillAction {
        self.step_with_data_pool(event, || 0)
    }

    /// Executes one pure transition, optionally recording `(before, event, action, after)`
    /// by sampling `read_data_pool` before and after applying the transition.
    pub fn step_with_data_pool(
        &mut self,
        event: SpillEvent,
        read_data_pool: impl Fn() -> usize,
    ) -> SpillAction {
        #[cfg(feature = "test-utils")]
        let before = self
            .trace
            .is_some()
            .then(|| self.snapshot(read_data_pool()));
        #[cfg(not(feature = "test-utils"))]
        let _ = &read_data_pool;

        let action = self.apply(event);

        #[cfg(feature = "test-utils")]
        if let Some(before) = before {
            let after = self.snapshot(read_data_pool());
            if let Some(trace) = &mut self.trace {
                trace.push(TraceFrame {
                    before,
                    event,
                    action,
                    after,
                });
            }
        }

        action
    }

    fn alloc_ticket(&mut self) -> TicketId {
        let ticket = TicketId(self.next_ticket_id);
        self.next_ticket_id += 1;
        ticket
    }

    fn fits_scratch(&self, bytes: usize) -> bool {
        self.active.len() < self.max_slots
            && self
                .writer_bytes
                .checked_add(self.active_scratch_bytes)
                .and_then(|used| used.checked_add(bytes))
                .is_some_and(|sum| sum <= self.total_bytes)
    }

    fn apply(&mut self, event: SpillEvent) -> SpillAction {
        match event {
            SpillEvent::RequestPermit { bytes } => {
                let available_capacity = self.available_scratch_capacity();
                if bytes > available_capacity {
                    return SpillAction::TooLarge {
                        requested_bytes: bytes,
                        available_capacity,
                    };
                }
                let ticket = self.alloc_ticket();
                // Strict FIFO: never grant ahead of queued waiters.
                if self.waiters.is_empty() && self.fits_scratch(bytes) {
                    self.active.insert(ticket, bytes);
                    self.active_scratch_bytes += bytes;
                    SpillAction::Granted { ticket, bytes }
                } else {
                    self.waiters.push_back(WaiterEntry {
                        ticket,
                        requested_bytes: bytes,
                    });
                    SpillAction::Enqueued { ticket, bytes }
                }
            }
            SpillEvent::GrantHead => {
                let Some(front) = self.waiters.front().copied() else {
                    return SpillAction::StillWaiting;
                };
                let available_capacity = self.available_scratch_capacity();
                if front.requested_bytes > available_capacity {
                    self.waiters.pop_front();
                    return SpillAction::TooLarge {
                        requested_bytes: front.requested_bytes,
                        available_capacity,
                    };
                }
                if self.fits_scratch(front.requested_bytes) {
                    self.waiters.pop_front();
                    self.active.insert(front.ticket, front.requested_bytes);
                    self.active_scratch_bytes += front.requested_bytes;
                    SpillAction::Granted {
                        ticket: front.ticket,
                        bytes: front.requested_bytes,
                    }
                } else {
                    SpillAction::StillWaiting
                }
            }
            SpillEvent::ResizePermit { ticket, new_bytes } => {
                let Some(&old_bytes) = self.active.get(&ticket) else {
                    return SpillAction::StillWaiting;
                };
                if new_bytes <= old_bytes {
                    self.active.insert(ticket, new_bytes);
                    self.active_scratch_bytes -= old_bytes - new_bytes;
                    SpillAction::Resized {
                        ticket,
                        old_bytes,
                        new_bytes,
                    }
                } else {
                    let delta = new_bytes - old_bytes;
                    let fits = self
                        .writer_bytes
                        .checked_add(self.active_scratch_bytes)
                        .and_then(|used| used.checked_add(delta))
                        .is_some_and(|sum| sum <= self.total_bytes);
                    if fits {
                        self.active.insert(ticket, new_bytes);
                        self.active_scratch_bytes += delta;
                        SpillAction::Resized {
                            ticket,
                            old_bytes,
                            new_bytes,
                        }
                    } else {
                        let available_capacity = self
                            .total_bytes
                            .saturating_sub(self.writer_bytes)
                            .saturating_sub(self.active_scratch_bytes - old_bytes);
                        SpillAction::TooLarge {
                            requested_bytes: new_bytes,
                            available_capacity,
                        }
                    }
                }
            }
            SpillEvent::ReleasePermit { ticket } => {
                let Some(bytes) = self.active.remove(&ticket) else {
                    return SpillAction::StillWaiting;
                };
                self.active_scratch_bytes -= bytes;
                SpillAction::Released { ticket, bytes }
            }
            SpillEvent::CancelWaiter { ticket } => {
                let Some(pos) = self.waiters.iter().position(|entry| entry.ticket == ticket) else {
                    return SpillAction::StillWaiting;
                };
                let entry = self
                    .waiters
                    .remove(pos)
                    .expect("waiter position just verified");
                SpillAction::Cancelled {
                    ticket: entry.ticket,
                    bytes: entry.requested_bytes,
                }
            }
            SpillEvent::ReserveWriterBuffer { delta_bytes } => {
                let old_bytes = self.writer_bytes;
                let fits = old_bytes
                    .checked_add(delta_bytes)
                    .and_then(|next_w| next_w.checked_add(self.active_scratch_bytes))
                    .is_some_and(|sum| sum <= self.total_bytes);
                if fits {
                    self.writer_bytes = old_bytes + delta_bytes;
                    SpillAction::Resized {
                        ticket: TicketId::WRITER_BUFFER,
                        old_bytes,
                        new_bytes: self.writer_bytes,
                    }
                } else {
                    let available_capacity = self
                        .total_bytes
                        .saturating_sub(old_bytes)
                        .saturating_sub(self.active_scratch_bytes);
                    SpillAction::TooLarge {
                        requested_bytes: delta_bytes,
                        available_capacity,
                    }
                }
            }
            SpillEvent::ReleaseWriterBuffer { delta_bytes } => {
                debug_assert!(self.writer_bytes >= delta_bytes);
                let released = delta_bytes.min(self.writer_bytes);
                self.writer_bytes -= released;
                SpillAction::Released {
                    ticket: TicketId::WRITER_BUFFER,
                    bytes: released,
                }
            }
            SpillEvent::SetTotalBytes { total_bytes } => {
                let used = self.writer_bytes.saturating_add(self.active_scratch_bytes);
                if total_bytes >= used {
                    let old_bytes = self.total_bytes;
                    self.total_bytes = total_bytes;
                    SpillAction::TotalUpdated {
                        old_bytes,
                        new_bytes: total_bytes,
                    }
                } else {
                    SpillAction::TooLarge {
                        requested_bytes: total_bytes,
                        available_capacity: used,
                    }
                }
            }
        }
    }
}

/// Typed error reported by [`check_trace`] and [`check_trace_quiescent`] when a trace
/// violates safety, FIFO fairness, capacity, or data-pool isolation invariants.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceViolation {
    pub message: String,
}

#[cfg(feature = "test-utils")]
impl TraceViolation {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[cfg(feature = "test-utils")]
impl std::fmt::Display for TraceViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

#[cfg(feature = "test-utils")]
impl std::error::Error for TraceViolation {}

/// Validates a recorded [`SpillWorkspaceCore`] trace against the formal safety,
/// FIFO fairness, and data-pool isolation invariants.
#[cfg(feature = "test-utils")]
pub fn check_trace(frames: &[TraceFrame]) -> Result<(), TraceViolation> {
    fn check_state(
        label: &str,
        idx: usize,
        s: &SpillWorkspaceSnapshot,
    ) -> Result<(), TraceViolation> {
        let sum: usize = s.active_permits.values().copied().sum();
        if sum != s.active_scratch_bytes {
            return Err(TraceViolation::new(format!(
                "frame {idx} ({label}): active_scratch_bytes={} != sum(active_permits)={sum}",
                s.active_scratch_bytes
            )));
        }
        if s.active_permits.len() > s.max_slots {
            return Err(TraceViolation::new(format!(
                "frame {idx} ({label}): active_permits.len()={} > max_slots={}",
                s.active_permits.len(),
                s.max_slots
            )));
        }
        match s.writer_bytes.checked_add(s.active_scratch_bytes) {
            Some(total_used) if total_used <= s.total_bytes => {}
            _ => {
                return Err(TraceViolation::new(format!(
                    "frame {idx} ({label}): capacity violated (writer={} + scratch={} > total={})",
                    s.writer_bytes, s.active_scratch_bytes, s.total_bytes
                )));
            }
        }
        for pair in s.waiters.windows(2) {
            if pair[0].ticket >= pair[1].ticket {
                return Err(TraceViolation::new(format!(
                    "frame {idx} ({label}): waiter FIFO ordering violated ({:?} >= {:?})",
                    pair[0].ticket, pair[1].ticket
                )));
            }
        }
        for entry in &s.waiters {
            if s.active_permits.contains_key(&entry.ticket) {
                return Err(TraceViolation::new(format!(
                    "frame {idx} ({label}): ticket {:?} present in both active_permits and waiters",
                    entry.ticket
                )));
            }
        }
        Ok(())
    }

    for (idx, frame) in frames.iter().enumerate() {
        let b = &frame.before;
        let a = &frame.after;
        check_state("before", idx, b)?;
        check_state("after", idx, a)?;

        if idx > 0 {
            let prev = &frames[idx - 1].after;
            if prev.total_bytes != b.total_bytes
                || prev.max_slots != b.max_slots
                || prev.writer_bytes != b.writer_bytes
                || prev.active_scratch_bytes != b.active_scratch_bytes
                || prev.active_permits != b.active_permits
                || prev.waiters != b.waiters
            {
                return Err(TraceViolation::new(format!(
                    "frame {idx}: state discontinuity from frame {}",
                    idx - 1
                )));
            }
        }

        // Data-pool isolation: spill workspace transitions must never add charges to the data pool.
        if a.data_pool_active_bytes != b.data_pool_active_bytes {
            return Err(TraceViolation::new(format!(
                "frame {idx}: data pool active bytes changed during spill transition ({} -> {})",
                b.data_pool_active_bytes, a.data_pool_active_bytes
            )));
        }

        match (frame.event, frame.action) {
            (SpillEvent::RequestPermit { bytes }, action) => {
                let avail = b.total_bytes.saturating_sub(b.writer_bytes);
                let fits = b.active_permits.len() < b.max_slots
                    && b.writer_bytes
                        .checked_add(b.active_scratch_bytes)
                        .and_then(|u| u.checked_add(bytes))
                        .is_some_and(|sum| sum <= b.total_bytes);
                if bytes > avail {
                    if !matches!(action, SpillAction::TooLarge { .. }) {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: oversize RequestPermit({bytes}) > avail({avail}) must return TooLarge, got {action:?}"
                        )));
                    }
                    if a != b {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: TooLarge mutated workspace state"
                        )));
                    }
                } else if b.waiters.is_empty() && fits {
                    match action {
                        SpillAction::Granted {
                            ticket,
                            bytes: granted,
                        } => {
                            if granted != bytes {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: granted bytes {granted} != requested {bytes}"
                                )));
                            }
                            if b.active_permits.contains_key(&ticket)
                                || a.active_permits.get(&ticket) != Some(&bytes)
                            {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: granted ticket {ticket:?} not inserted cleanly"
                                )));
                            }
                            if a.waiters != b.waiters {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: fast-path grant altered waiters"
                                )));
                            }
                        }
                        other => {
                            return Err(TraceViolation::new(format!(
                                "frame {idx}: uncontended RequestPermit({bytes}) expected Granted, got {other:?}"
                            )));
                        }
                    }
                } else {
                    match action {
                        SpillAction::Enqueued {
                            ticket,
                            bytes: queued,
                        } => {
                            if queued != bytes {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: queued bytes {queued} != requested {bytes}"
                                )));
                            }
                            if a.waiters.len() != b.waiters.len() + 1
                                || a.waiters[..b.waiters.len()] != b.waiters[..]
                                || a.waiters.last()
                                    != Some(&WaiterEntry {
                                        ticket,
                                        requested_bytes: bytes,
                                    })
                            {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: Enqueued did not append ticket {ticket:?} at tail"
                                )));
                            }
                            if a.active_permits != b.active_permits {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: Enqueued modified active_permits"
                                )));
                            }
                        }
                        SpillAction::Granted { .. } if !b.waiters.is_empty() => {
                            return Err(TraceViolation::new(format!(
                                "frame {idx}: FIFO violation — RequestPermit({bytes}) granted while {} waiter(s) queued",
                                b.waiters.len()
                            )));
                        }
                        other => {
                            return Err(TraceViolation::new(format!(
                                "frame {idx}: contended RequestPermit({bytes}) expected Enqueued, got {other:?}"
                            )));
                        }
                    }
                }
            }
            (SpillEvent::GrantHead, action) => {
                if let Some(head) = b.waiters.first().copied() {
                    let avail = b.total_bytes.saturating_sub(b.writer_bytes);
                    let fits = b.active_permits.len() < b.max_slots
                        && b.writer_bytes
                            .checked_add(b.active_scratch_bytes)
                            .and_then(|u| u.checked_add(head.requested_bytes))
                            .is_some_and(|sum| sum <= b.total_bytes);
                    if head.requested_bytes > avail {
                        if !matches!(action, SpillAction::TooLarge { .. })
                            || a.waiters != b.waiters[1..]
                        {
                            return Err(TraceViolation::new(format!(
                                "frame {idx}: GrantHead on oversize head expected TooLarge popping head, got {action:?}"
                            )));
                        }
                    } else if fits {
                        match action {
                            SpillAction::Granted { ticket, bytes } => {
                                if ticket != head.ticket
                                    || bytes != head.requested_bytes
                                    || a.waiters != b.waiters[1..]
                                    || a.active_permits.get(&ticket) != Some(&bytes)
                                {
                                    return Err(TraceViolation::new(format!(
                                        "frame {idx}: GrantHead Granted did not promote head ticket {:?} cleanly (got {ticket:?})",
                                        head.ticket
                                    )));
                                }
                            }
                            other => {
                                return Err(TraceViolation::new(format!(
                                    "frame {idx}: GrantHead with ready head expected Granted, got {other:?}"
                                )));
                            }
                        }
                    } else if action != SpillAction::StillWaiting || a != b {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: GrantHead when head cannot fit expected StillWaiting with unchanged state, got {action:?}"
                        )));
                    }
                } else if action != SpillAction::StillWaiting || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: GrantHead on empty queue expected StillWaiting, got {action:?}"
                    )));
                }
            }
            (SpillEvent::ResizePermit { ticket, new_bytes }, action) => {
                if let Some(&old_bytes) = b.active_permits.get(&ticket) {
                    let fits = new_bytes <= old_bytes
                        || b.writer_bytes
                            .checked_add(b.active_scratch_bytes)
                            .and_then(|u| u.checked_add(new_bytes - old_bytes))
                            .is_some_and(|sum| sum <= b.total_bytes);
                    if fits {
                        if action
                            != (SpillAction::Resized {
                                ticket,
                                old_bytes,
                                new_bytes,
                            })
                            || a.active_permits.get(&ticket) != Some(&new_bytes)
                        {
                            return Err(TraceViolation::new(format!(
                                "frame {idx}: ResizePermit({ticket:?}, {new_bytes}) failed refinement"
                            )));
                        }
                    } else if !matches!(action, SpillAction::TooLarge { .. }) || a != b {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: overflowing ResizePermit must return TooLarge unchanged"
                        )));
                    }
                } else if action != SpillAction::StillWaiting || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: ResizePermit on unknown ticket must return StillWaiting"
                    )));
                }
            }
            (SpillEvent::ReleasePermit { ticket }, action) => {
                if let Some(&old_bytes) = b.active_permits.get(&ticket) {
                    if action
                        != (SpillAction::Released {
                            ticket,
                            bytes: old_bytes,
                        })
                        || a.active_permits.contains_key(&ticket)
                        || a.active_scratch_bytes + old_bytes != b.active_scratch_bytes
                    {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: ReleasePermit({ticket:?}) did not release exact bytes"
                        )));
                    }
                } else if action != SpillAction::StillWaiting || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: ReleasePermit on unknown ticket must return StillWaiting"
                    )));
                }
            }
            (SpillEvent::CancelWaiter { ticket }, action) => {
                if let Some(pos) = b.waiters.iter().position(|w| w.ticket == ticket) {
                    let mut expected_waiters = b.waiters.clone();
                    let removed = expected_waiters.remove(pos);
                    if action
                        != (SpillAction::Cancelled {
                            ticket,
                            bytes: removed.requested_bytes,
                        })
                        || a.waiters != expected_waiters
                        || a.active_permits != b.active_permits
                    {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: CancelWaiter({ticket:?}) violated FIFO order preservation"
                        )));
                    }
                } else if action != SpillAction::StillWaiting || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: CancelWaiter on absent ticket must return StillWaiting"
                    )));
                }
            }
            (SpillEvent::ReserveWriterBuffer { delta_bytes }, action) => {
                let fits = b
                    .writer_bytes
                    .checked_add(delta_bytes)
                    .and_then(|w| w.checked_add(b.active_scratch_bytes))
                    .is_some_and(|sum| sum <= b.total_bytes);
                if fits {
                    if action
                        != (SpillAction::Resized {
                            ticket: TicketId::WRITER_BUFFER,
                            old_bytes: b.writer_bytes,
                            new_bytes: b.writer_bytes + delta_bytes,
                        })
                        || a.writer_bytes != b.writer_bytes + delta_bytes
                    {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: ReserveWriterBuffer({delta_bytes}) did not update writer_bytes"
                        )));
                    }
                } else if !matches!(action, SpillAction::TooLarge { .. }) || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: overflowing ReserveWriterBuffer must return TooLarge unchanged"
                    )));
                }
            }
            (SpillEvent::ReleaseWriterBuffer { delta_bytes }, action) => {
                let expected_release = delta_bytes.min(b.writer_bytes);
                if action
                    != (SpillAction::Released {
                        ticket: TicketId::WRITER_BUFFER,
                        bytes: expected_release,
                    })
                    || a.writer_bytes + expected_release != b.writer_bytes
                {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: ReleaseWriterBuffer({delta_bytes}) did not release exact bytes"
                    )));
                }
            }
            (SpillEvent::SetTotalBytes { total_bytes }, action) => {
                let used = b.writer_bytes.saturating_add(b.active_scratch_bytes);
                if total_bytes >= used {
                    if action
                        != (SpillAction::TotalUpdated {
                            old_bytes: b.total_bytes,
                            new_bytes: total_bytes,
                        })
                        || a.total_bytes != total_bytes
                        || a.max_slots != b.max_slots
                        || a.writer_bytes != b.writer_bytes
                        || a.active_scratch_bytes != b.active_scratch_bytes
                        || a.active_permits != b.active_permits
                        || a.waiters != b.waiters
                    {
                        return Err(TraceViolation::new(format!(
                            "frame {idx}: SetTotalBytes({total_bytes}) did not update total_bytes cleanly"
                        )));
                    }
                } else if !matches!(action, SpillAction::TooLarge { .. }) || a != b {
                    return Err(TraceViolation::new(format!(
                        "frame {idx}: SetTotalBytes({total_bytes}) below used({used}) must return TooLarge unchanged"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Exports recorded [`TraceFrame`] transitions as canonical JSONL matching
/// `formal/memory-protocol/LeanMemoryProtocol/TraceVerifier.lean`.
#[cfg(feature = "test-utils")]
pub fn export_trace_jsonl(
    frames: &[TraceFrame],
    data_limit: usize,
) -> Result<String, TraceViolation> {
    export_trace_jsonl_inner(frames, data_limit, false)
}

/// Exports recorded [`TraceFrame`] transitions as canonical JSONL, bracketing non-zero
/// `data_pool_active_bytes` with `dataPoolDelta` open/close steps so traces captured under a
/// saturated data pool satisfy the verifier's quiescent zero-leak check.
#[cfg(feature = "test-utils")]
pub fn export_trace_jsonl_with_data_pool_brackets(
    frames: &[TraceFrame],
    data_limit: usize,
) -> Result<String, TraceViolation> {
    export_trace_jsonl_inner(frames, data_limit, true)
}

#[cfg(feature = "test-utils")]
fn export_trace_jsonl_inner(
    frames: &[TraceFrame],
    data_limit: usize,
    bracket_data_pool: bool,
) -> Result<String, TraceViolation> {
    use std::fmt::Write as _;

    fn write_pairs(out: &mut String, pairs: impl Iterator<Item = (u64, usize)>) {
        out.push('[');
        for (i, (ticket, bytes)) in pairs.enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "[{ticket},{bytes}]");
        }
        out.push(']');
    }

    fn write_snapshot(
        out: &mut String,
        s: &SpillWorkspaceSnapshot,
        data_limit: usize,
        data_active_override: Option<usize>,
    ) {
        let data_active = data_active_override.unwrap_or(s.data_pool_active_bytes);
        let _ = write!(
            out,
            "{{\"cfg\":{{\"totalBytes\":{},\"maxSlots\":{}}},\"dataLimit\":{data_limit},\"dataActive\":{data_active},\"writerBytes\":{},\"active\":",
            s.total_bytes, s.max_slots, s.writer_bytes
        );
        write_pairs(
            out,
            s.active_permits
                .iter()
                .map(|(&ticket, &bytes)| (ticket.0, bytes)),
        );
        out.push_str(",\"waiters\":");
        write_pairs(
            out,
            s.waiters
                .iter()
                .map(|entry| (entry.ticket.0, entry.requested_bytes)),
        );
        out.push('}');
    }

    fn fresh_ticket_id(s: &SpillWorkspaceSnapshot) -> u64 {
        let max_active = s.active_permits.keys().map(|t| t.0).max().unwrap_or(0);
        let max_waiter = s.waiters.iter().map(|w| w.ticket.0).max().unwrap_or(0);
        max_active.max(max_waiter).saturating_add(1)
    }

    let Some(first) = frames.first() else {
        return Err(TraceViolation::new("cannot export empty spill trace"));
    };
    let max_data = frames
        .iter()
        .flat_map(|f| {
            [
                f.before.data_pool_active_bytes,
                f.after.data_pool_active_bytes,
            ]
        })
        .max()
        .unwrap_or(0);
    if data_limit < max_data {
        return Err(TraceViolation::new(format!(
            "data_limit ({data_limit}) is smaller than observed data_pool_active_bytes ({max_data})"
        )));
    }

    let mut out = String::new();
    let initial_data = first.before.data_pool_active_bytes;
    let open_bracket = bracket_data_pool && initial_data > 0;

    out.push_str("{\"protocol\":\"spill\",\"initial\":");
    write_snapshot(
        &mut out,
        &first.before,
        data_limit,
        open_bracket.then_some(0),
    );
    out.push_str("}\n");

    if open_bracket {
        let _ = write!(
            out,
            "{{\"event\":{{\"dataPoolDelta\":{{\"delta\":{initial_data}}}}},\"action\":\"dataUpdated\",\"post\":"
        );
        write_snapshot(&mut out, &first.before, data_limit, Some(initial_data));
        out.push_str("}\n");
    }

    for frame in frames {
        out.push_str("{\"event\":");
        match frame.event {
            SpillEvent::RequestPermit { bytes } => {
                let ticket = match frame.action {
                    SpillAction::Granted { ticket, .. } | SpillAction::Enqueued { ticket, .. } => {
                        ticket.0
                    }
                    _ => fresh_ticket_id(&frame.before),
                };
                let _ = write!(
                    out,
                    "{{\"requestPermit\":{{\"ticket\":{ticket},\"bytes\":{bytes}}}}}"
                );
            }
            SpillEvent::GrantHead => out.push_str("\"grantHead\""),
            SpillEvent::ResizePermit { ticket, new_bytes } => {
                let _ = write!(
                    out,
                    "{{\"resizePermit\":{{\"ticket\":{},\"newBytes\":{new_bytes}}}}}",
                    ticket.0
                );
            }
            SpillEvent::ReleasePermit { ticket } => {
                let _ = write!(out, "{{\"releasePermit\":{{\"ticket\":{}}}}}", ticket.0);
            }
            SpillEvent::CancelWaiter { ticket } => {
                let _ = write!(out, "{{\"cancelWaiter\":{{\"ticket\":{}}}}}", ticket.0);
            }
            SpillEvent::ReserveWriterBuffer { delta_bytes } => {
                let _ = write!(
                    out,
                    "{{\"reserveWriterBuffer\":{{\"bytes\":{delta_bytes}}}}}"
                );
            }
            SpillEvent::ReleaseWriterBuffer { delta_bytes } => {
                let _ = write!(
                    out,
                    "{{\"releaseWriterBuffer\":{{\"bytes\":{delta_bytes}}}}}"
                );
            }
            SpillEvent::SetTotalBytes { total_bytes } => {
                let _ = write!(out, "{{\"setTotalBytes\":{{\"newTotal\":{total_bytes}}}}}");
            }
        }

        let action_name = match frame.action {
            SpillAction::Granted { .. } => "granted",
            SpillAction::Enqueued { .. } => "enqueued",
            SpillAction::Resized { .. } => match frame.event {
                SpillEvent::ReserveWriterBuffer { .. } => "writerReserved",
                _ => "resized",
            },
            SpillAction::Released { .. } => match frame.event {
                SpillEvent::ReleaseWriterBuffer { .. } => "writerReleased",
                _ => "released",
            },
            SpillAction::Cancelled { .. } => "cancelled",
            SpillAction::TooLarge { .. } => "tooLarge",
            SpillAction::StillWaiting => "stillWaiting",
            SpillAction::TotalUpdated { .. } => "totalUpdated",
        };
        let _ = write!(out, ",\"action\":\"{action_name}\",\"post\":");
        write_snapshot(&mut out, &frame.after, data_limit, None);
        out.push_str("}\n");
    }

    if let Some(last) = frames.last()
        && bracket_data_pool
        && last.after.data_pool_active_bytes > 0
    {
        let end_data = last.after.data_pool_active_bytes;
        let _ = write!(
            out,
            "{{\"event\":{{\"dataPoolDelta\":{{\"delta\":-{end_data}}}}},\"action\":\"dataUpdated\",\"post\":"
        );
        write_snapshot(&mut out, &last.after, data_limit, Some(0));
        out.push_str("}\n");
    }

    Ok(out)
}

/// Validates `frames` with [`check_trace`] and asserts the final state has zero leaked
/// permits, zero scratch bytes, zero writer bytes, and zero queued waiters.
#[cfg(feature = "test-utils")]
pub fn check_trace_quiescent(frames: &[TraceFrame]) -> Result<(), TraceViolation> {
    check_trace(frames)?;
    if let Some(last) = frames.last() {
        let s = &last.after;
        if !s.active_permits.is_empty()
            || s.active_scratch_bytes != 0
            || s.writer_bytes != 0
            || !s.waiters.is_empty()
        {
            return Err(TraceViolation::new(format!(
                "terminal state not quiescent: active_permits={}, active_scratch_bytes={}, writer_bytes={}, waiters={}",
                s.active_permits.len(),
                s.active_scratch_bytes,
                s.writer_bytes,
                s.waiters.len()
            )));
        }
    }
    Ok(())
}

#[cfg(debug_assertions)]
thread_local! {
    static THREAD_HELD_PERMITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterOutcome {
    Granted {
        ticket: TicketId,
        bytes: usize,
    },
    TooLarge {
        requested_bytes: usize,
        available_capacity: usize,
    },
}

#[derive(Debug)]
struct WorkspaceInner {
    core: SpillWorkspaceCore,
    outcomes: BTreeMap<TicketId, WaiterOutcome>,
}

/// Thread-safe FIFO spill workspace shell issuing RAII [`SpillPermit`] and
/// [`SpillWriterCharge`] leases backed by [`SpillWorkspaceCore`].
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
        Arc::new(Self {
            inner: Mutex::new(WorkspaceInner {
                core: SpillWorkspaceCore::new(total_bytes, max_slots),
                outcomes: BTreeMap::new(),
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
                .step_with_data_pool(SpillEvent::SetTotalBytes { total_bytes }, read_data);
            self.drain_ready_waiters(&mut guard);
            self.cv.notify_all();
        }
    }

    pub fn total_bytes(&self) -> usize {
        self.lock().core.total_bytes()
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
                .step_with_data_pool(SpillEvent::GrantHead, read_data)
            {
                SpillAction::Granted { ticket, bytes } => {
                    guard
                        .outcomes
                        .insert(front.ticket, WaiterOutcome::Granted { ticket, bytes });
                }
                SpillAction::TooLarge {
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
                SpillAction::StillWaiting => break,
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
        #[cfg(debug_assertions)]
        THREAD_HELD_PERMITS.with(|held| {
            debug_assert_eq!(
                held.get(),
                0,
                "re-entrant SpillPermit acquisition on the same thread is forbidden ({owner})"
            );
        });

        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            exn::bail!(VectorError::new(
                ErrorCode::Cancelled,
                format!("{owner} cancelled before acquiring spill workspace permit")
            ));
        }

        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        let waiter_ticket = match guard
            .core
            .step_with_data_pool(SpillEvent::RequestPermit { bytes }, read_data)
        {
            SpillAction::Granted { ticket, bytes } => {
                return Ok(SpillPermit::new(Arc::clone(self), ticket, bytes));
            }
            SpillAction::TooLarge {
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
            SpillAction::Enqueued { ticket, .. } => ticket,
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
                        let permit = SpillPermit::new(Arc::clone(self), ticket, bytes);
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
                    SpillEvent::CancelWaiter {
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
        ticket: TicketId,
        new_bytes: usize,
        owner: &str,
    ) -> exn::Result<(), VectorError> {
        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        match guard
            .core
            .step_with_data_pool(SpillEvent::ResizePermit { ticket, new_bytes }, read_data)
        {
            SpillAction::Resized {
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
            SpillAction::TooLarge {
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

    fn release_permit(&self, ticket: TicketId) {
        let mut guard = self.lock();
        let read_data = || self.data_pool_active_bytes();
        let _ = guard
            .core
            .step_with_data_pool(SpillEvent::ReleasePermit { ticket }, read_data);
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
            match guard
                .core
                .step_with_data_pool(SpillEvent::ReserveWriterBuffer { delta_bytes }, read_data)
            {
                SpillAction::Resized { .. } => {
                    // Growing writer_bytes shrinks available scratch capacity; pop any
                    // now-oversize head waiter immediately so the FIFO queue cannot stall.
                    self.drain_ready_waiters(&mut guard);
                    self.cv.notify_all();
                    return Ok(());
                }
                SpillAction::TooLarge {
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
                    let holds_permit = THREAD_HELD_PERMITS.with(|held| held.get() > 0);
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
        match guard
            .core
            .step_with_data_pool(SpillEvent::ReserveWriterBuffer { delta_bytes }, read_data)
        {
            SpillAction::Resized { .. } => {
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
        let _ = guard
            .core
            .step_with_data_pool(SpillEvent::ReleaseWriterBuffer { delta_bytes }, read_data);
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
    ticket: TicketId,
    bytes: usize,
}

impl SpillPermit {
    fn new(workspace: Arc<SpillWorkspace>, ticket: TicketId, bytes: usize) -> Self {
        #[cfg(debug_assertions)]
        THREAD_HELD_PERMITS.with(|held| held.set(held.get() + 1));
        Self {
            workspace,
            ticket,
            bytes,
        }
    }

    pub fn ticket(&self) -> TicketId {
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
        #[cfg(debug_assertions)]
        THREAD_HELD_PERMITS.with(|held| {
            let current = held.get();
            debug_assert!(current > 0, "SpillPermit thread-local counter underflow");
            held.set(current.saturating_sub(1));
        });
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
