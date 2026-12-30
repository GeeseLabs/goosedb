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

use std::fmt::Write as _;

use crate::spill_workspace::core::SpillAction;
use crate::spill_workspace::core::SpillEvent;
use crate::spill_workspace::core::SpillWorkspaceSnapshot;
use crate::spill_workspace::core::TicketId;
use crate::spill_workspace::core::TraceFrame;
use crate::spill_workspace::core::WaiterEntry;

/// Typed error reported by [`check_trace`] and [`check_trace_quiescent`] when a trace
/// violates safety, FIFO fairness, capacity, or data-pool isolation invariants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceViolation {
    pub message: String,
}

impl TraceViolation {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TraceViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for TraceViolation {}

/// Validates a recorded [`crate::spill_workspace::core::SpillWorkspaceCore`] trace against the
/// formal safety, FIFO fairness, and data-pool isolation invariants.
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
pub fn export_trace_jsonl(
    frames: &[TraceFrame],
    data_limit: usize,
) -> Result<String, TraceViolation> {
    export_trace_jsonl_inner(frames, data_limit, false)
}

/// Exports recorded [`TraceFrame`] transitions as canonical JSONL, bracketing non-zero
/// `data_pool_active_bytes` with `dataPoolDelta` open/close steps so traces captured under a
/// saturated data pool satisfy the verifier's quiescent zero-leak check.
pub fn export_trace_jsonl_with_data_pool_brackets(
    frames: &[TraceFrame],
    data_limit: usize,
) -> Result<String, TraceViolation> {
    export_trace_jsonl_inner(frames, data_limit, true)
}

fn export_trace_jsonl_inner(
    frames: &[TraceFrame],
    data_limit: usize,
    bracket_data_pool: bool,
) -> Result<String, TraceViolation> {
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
