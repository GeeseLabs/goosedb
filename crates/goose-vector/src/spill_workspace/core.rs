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

/// Minimum default number of concurrent scratch permits allowed in a
/// [`crate::spill_workspace::SpillWorkspace`].
pub const DEFAULT_SPILL_SLOTS: usize = 8;

/// Upper bound on host-adaptive concurrent scratch permits for process-global spill workspaces.
pub const MAX_ADAPTIVE_SPILL_SLOTS: usize = 32;

/// Computes host-adaptive concurrent spill scratch slots clamped to `[DEFAULT_SPILL_SLOTS, 32]`.
///
/// Prevents 16–32 driver forced spills from queueing behind a fixed 8-slot semaphore while
/// keeping transient scratch concurrency bounded on very large hosts.
pub fn adaptive_spill_slots() -> usize {
    adaptive_spill_slots_for_host(&goose_ir::GlobalContext::current())
}

/// Computes host-adaptive concurrent spill scratch slots from `host` without ambient TLS lookup.
pub fn adaptive_spill_slots_for_host(host: &goose_ir::GlobalContext) -> usize {
    host.available_parallelism()
        .clamp(DEFAULT_SPILL_SLOTS, MAX_ADAPTIVE_SPILL_SLOTS)
}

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

    #[cfg(feature = "test-utils")]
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
    #[cfg(feature = "test-utils")]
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
    #[cfg(feature = "test-utils")]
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
