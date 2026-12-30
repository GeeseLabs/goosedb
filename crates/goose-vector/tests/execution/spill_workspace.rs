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
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_vector::SpillAction;
use goose_vector::SpillEvent;
use goose_vector::SpillWorkspace;
use goose_vector::SpillWorkspaceCore;
use goose_vector::SpillWorkspaceSnapshot;
use goose_vector::SpillWriterCharge;
use goose_vector::TicketId;
use goose_vector::TraceFrame;
use goose_vector::WaiterEntry;
use goose_vector::check_trace;
use goose_vector::check_trace_quiescent;

fn wait_until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..2000 {
        if predicate() {
            return;
        }
        std::thread::yield_now();
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("timed out waiting for expected spill workspace state");
}

#[test]
fn large_request_is_not_starved_by_continuous_small_request_flood() {
    let ws = SpillWorkspace::new(1000, 8);
    ws.enable_trace();

    // Hold 600 bytes initially so 400 bytes remain free — enough for small 100-byte requests,
    // but not enough for a 700-byte large request.
    let initial = ws.acquire_permit(600, "initial").unwrap();
    let grants = Arc::new(Mutex::new(Vec::<(TicketId, &'static str)>::new()));

    std::thread::scope(|scope| {
        let ws_large = Arc::clone(&ws);
        let grants_large = Arc::clone(&grants);
        let large_handle = scope.spawn(move || {
            let permit = ws_large.acquire_permit(700, "large_encoder").unwrap();
            grants_large
                .lock()
                .unwrap()
                .push((permit.ticket(), "large"));
            drop(permit);
        });

        // Wait until the large waiter is strictly at the head of the FIFO queue.
        wait_until(|| ws.waiter_count() == 1);

        // Flood 8 small 100-byte requests (each running 3 rounds) that would all fit in the
        // free 400 bytes if FIFO were bypassed.
        let mut small_handles = Vec::new();
        for _ in 0..8 {
            let ws_small = Arc::clone(&ws);
            let grants_small = Arc::clone(&grants);
            small_handles.push(scope.spawn(move || {
                for _ in 0..3 {
                    let permit = ws_small.acquire_permit(100, "small_encoder").unwrap();
                    grants_small
                        .lock()
                        .unwrap()
                        .push((permit.ticket(), "small"));
                    drop(permit);
                }
            }));
        }

        // Wait until all 8 small waiters are enqueued behind the large waiter.
        wait_until(|| ws.waiter_count() == 9);

        // Release the initial permit; strict FIFO must promote the large waiter's TicketId
        // strictly before every queued small request.
        drop(initial);

        large_handle.join().unwrap();
        for h in small_handles {
            h.join().unwrap();
        }
    });

    let mut recorded = grants.lock().unwrap().clone();
    recorded.sort_by_key(|(ticket, _)| *ticket);
    assert_eq!(recorded.len(), 25);
    assert_eq!(
        recorded[0].1, "large",
        "large waiter must hold the earliest TicketId strictly before later small requests: {recorded:?}"
    );
    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
}

#[test]
fn cancelled_waiter_and_panicking_permit_holder_leak_zero_bytes() {
    let ws = SpillWorkspace::new(1000, 4);
    ws.enable_trace();

    // Part 1: cancelling a blocked head waiter unblocks the waiter behind it with zero leak.
    let holder = ws.acquire_permit(600, "holder").unwrap();
    let cancel = Arc::new(AtomicBool::new(false));

    std::thread::scope(|scope| {
        let ws_c = Arc::clone(&ws);
        let cancel_c = Arc::clone(&cancel);
        let cancelled_thread = scope.spawn(move || {
            let err = ws_c
                .acquire_permit_cancellable(700, "cancelled_large", Some(&cancel_c))
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::Cancelled);
        });

        wait_until(|| ws.waiter_count() == 1);

        // Second waiter asks for 300 bytes (fits alongside the 600-byte holder once the
        // 700-byte head waiter cancels!).
        let ws_next = Arc::clone(&ws);
        let next_thread = scope.spawn(move || {
            let permit = ws_next.acquire_permit(300, "next_small").unwrap();
            assert_eq!(permit.bytes(), 300);
            drop(permit);
        });

        wait_until(|| ws.waiter_count() == 2);

        cancel.store(true, Ordering::Release);
        ws.notify_waiters();

        cancelled_thread.join().unwrap();
        // next_thread must complete even while `holder` is still alive!
        next_thread.join().unwrap();
    });

    drop(holder);
    assert_eq!(ws.active_scratch_bytes(), 0);
    assert_eq!(ws.waiter_count(), 0);

    // Part 2: panicking while holding a SpillPermit must release bytes and wake the next waiter.
    let ws_panic = Arc::clone(&ws);
    let ws_after = Arc::clone(&ws);
    let acquired = Arc::new(AtomicBool::new(false));
    let acquired_p = Arc::clone(&acquired);
    let trigger_panic = Arc::new(AtomicBool::new(false));
    let trigger_p = Arc::clone(&trigger_panic);

    let panicker = std::thread::spawn(move || {
        let _permit = ws_panic.acquire_permit(900, "panicking_encoder").unwrap();
        acquired_p.store(true, Ordering::Release);
        wait_until(|| trigger_p.load(Ordering::Acquire));
        panic!("simulated encoder panic while holding SpillPermit");
    });

    wait_until(|| acquired.load(Ordering::Acquire));

    let waiter = std::thread::spawn(move || {
        let permit = ws_after.acquire_permit(900, "after_panic").unwrap();
        assert_eq!(permit.bytes(), 900);
        drop(permit);
    });

    wait_until(|| ws.waiter_count() == 1);
    trigger_panic.store(true, Ordering::Release);

    assert!(panicker.join().is_err());
    waiter.join().unwrap();

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
}

#[test]
fn oversize_request_rejects_immediately_and_writer_growth_unblocks_head_of_line() {
    let ws = SpillWorkspace::new(1000, 4);
    ws.enable_trace();

    let mut writer = SpillWriterCharge::new(Some(Arc::clone(&ws)));
    writer.grow_to(200, "compact_writer").unwrap();

    // Available scratch is 800 bytes; requesting 801 fails immediately without enqueueing.
    let err = ws.acquire_permit(801, "oversize").unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(ws.waiter_count(), 0);

    // Hold 500 bytes, enqueue an 800-byte waiter, then grow writer by 100 (leaving only 700
    // available scratch). The queued 800-byte head waiter must immediately wake with TooLarge
    // instead of deadlocking the FIFO queue.
    let holder = ws.acquire_permit(500, "holder").unwrap();
    std::thread::scope(|scope| {
        let ws_w = Arc::clone(&ws);
        let h_oversize = scope.spawn(move || {
            let err = ws_w.acquire_permit(800, "becomes_oversize").unwrap_err();
            assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        });

        wait_until(|| ws.waiter_count() == 1);

        let ws_small = Arc::clone(&ws);
        let h_small = scope.spawn(move || {
            let permit = ws_small.acquire_permit(200, "fits_after_pop").unwrap();
            drop(permit);
        });

        wait_until(|| ws.waiter_count() == 2);

        writer.grow_to(300, "compact_writer_grow").unwrap();
        // Both waiters must finish even while `holder` (500 bytes) is still held:
        // 300 writer + 500 holder + 200 small == 1000!
        h_oversize.join().unwrap();
        h_small.join().unwrap();
    });

    drop(holder);
    drop(writer);

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
}

#[test]
fn deterministic_seeded_random_interleavings_pass_trace_refinement() {
    struct XorShift64(u64);
    impl XorShift64 {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn range(&mut self, upper: usize) -> usize {
            (self.next() as usize) % upper.max(1)
        }
    }

    for seed in 1u64..=256 {
        let mut rng = XorShift64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let total_bytes = (rng.range(16) + 4) * 256;
        let max_slots = rng.range(6) + 1;

        let mut core = SpillWorkspaceCore::new(total_bytes, max_slots);
        core.enable_trace();

        let mut active_permits: Vec<TicketId> = Vec::new();
        let mut active_waiters: Vec<TicketId> = Vec::new();
        let mut writer_chunks: Vec<usize> = Vec::new();

        for _step in 0..120 {
            match rng.range(7) {
                0 => {
                    let bytes = rng.range(total_bytes + total_bytes / 4) + 1;
                    match core.step(SpillEvent::RequestPermit { bytes }) {
                        SpillAction::Granted { ticket, .. } => active_permits.push(ticket),
                        SpillAction::Enqueued { ticket, .. } => active_waiters.push(ticket),
                        SpillAction::TooLarge { .. } => {}
                        other => panic!("unexpected action: {other:?}"),
                    }
                }
                1 => {
                    let head = core.front_waiter().map(|w| w.ticket);
                    match core.step(SpillEvent::GrantHead) {
                        SpillAction::Granted { ticket, .. } => {
                            assert_eq!(Some(ticket), head);
                            active_waiters.retain(|&id| id != ticket);
                            active_permits.push(ticket);
                        }
                        SpillAction::TooLarge { .. } => {
                            if let Some(w) = head {
                                active_waiters.retain(|&id| id != w);
                            }
                        }
                        SpillAction::StillWaiting => {}
                        other => panic!("unexpected GrantHead action: {other:?}"),
                    }
                }
                2 if !active_permits.is_empty() => {
                    let ticket = active_permits[rng.range(active_permits.len())];
                    let new_bytes = rng.range(total_bytes + 128);
                    let _ = core.step(SpillEvent::ResizePermit { ticket, new_bytes });
                }
                3 if !active_permits.is_empty() => {
                    let idx = rng.range(active_permits.len());
                    let ticket = active_permits.swap_remove(idx);
                    let _ = core.step(SpillEvent::ReleasePermit { ticket });
                }
                4 if !active_waiters.is_empty() => {
                    let idx = rng.range(active_waiters.len());
                    let ticket = active_waiters.swap_remove(idx);
                    let _ = core.step(SpillEvent::CancelWaiter { ticket });
                }
                5 => {
                    let delta = rng.range(total_bytes / 2 + 64) + 1;
                    if matches!(
                        core.step(SpillEvent::ReserveWriterBuffer { delta_bytes: delta }),
                        SpillAction::Resized { .. }
                    ) {
                        writer_chunks.push(delta);
                    }
                }
                6 if !writer_chunks.is_empty() => {
                    let idx = rng.range(writer_chunks.len());
                    let delta = writer_chunks.swap_remove(idx);
                    let _ = core.step(SpillEvent::ReleaseWriterBuffer { delta_bytes: delta });
                }
                _ => {
                    let head = core.front_waiter().map(|w| w.ticket);
                    match core.step(SpillEvent::GrantHead) {
                        SpillAction::Granted { ticket, .. } => {
                            assert_eq!(Some(ticket), head);
                            active_waiters.retain(|&id| id != ticket);
                            active_permits.push(ticket);
                        }
                        SpillAction::TooLarge { .. } => {
                            if let Some(w) = head {
                                active_waiters.retain(|&id| id != w);
                            }
                        }
                        SpillAction::StillWaiting => {}
                        other => panic!("unexpected GrantHead action: {other:?}"),
                    }
                }
            }
        }

        // Quiesce cleanly to verify zero leaks at terminal state.
        for ticket in active_waiters.drain(..) {
            let _ = core.step(SpillEvent::CancelWaiter { ticket });
        }
        for ticket in active_permits.drain(..) {
            let _ = core.step(SpillEvent::ReleasePermit { ticket });
        }
        for delta in writer_chunks.drain(..) {
            let _ = core.step(SpillEvent::ReleaseWriterBuffer { delta_bytes: delta });
        }

        let trace = core.take_trace();
        if let Err(err) = check_trace_quiescent(&trace) {
            panic!("seed {seed} failed trace refinement: {err}");
        }
    }
}

#[test]
fn negative_control_trace_checker_rejects_fifo_bypass_capacity_overflow_and_data_pool_leak() {
    // 1. Deliberate FIFO bypass: a small request is granted while a large waiter is queued.
    let before_fifo = SpillWorkspaceSnapshot {
        total_bytes: 1000,
        max_slots: 4,
        writer_bytes: 0,
        active_scratch_bytes: 600,
        active_permits: BTreeMap::from([(TicketId(1), 600)]),
        waiters: vec![WaiterEntry {
            ticket: TicketId(2),
            requested_bytes: 700,
        }],
        data_pool_active_bytes: 5000,
    };
    let mut after_fifo = before_fifo.clone();
    after_fifo.active_permits.insert(TicketId(3), 100);
    after_fifo.active_scratch_bytes = 700;
    let fifo_violation = vec![TraceFrame {
        before: before_fifo,
        event: SpillEvent::RequestPermit { bytes: 100 },
        action: SpillAction::Granted {
            ticket: TicketId(3),
            bytes: 100,
        },
        after: after_fifo,
    }];
    let err = check_trace(&fifo_violation).unwrap_err();
    assert!(
        err.message.contains("FIFO violation"),
        "expected FIFO violation error, got: {err}"
    );

    // 2. Deliberate capacity overflow: writer_bytes + active_scratch_bytes > total_bytes.
    let before_cap = SpillWorkspaceSnapshot {
        total_bytes: 1000,
        max_slots: 4,
        writer_bytes: 400,
        active_scratch_bytes: 500,
        active_permits: BTreeMap::from([(TicketId(1), 500)]),
        waiters: Vec::new(),
        data_pool_active_bytes: 5000,
    };
    let mut after_cap = before_cap.clone();
    after_cap.active_permits.insert(TicketId(2), 200);
    after_cap.active_scratch_bytes = 700;
    let cap_violation = vec![TraceFrame {
        before: before_cap,
        event: SpillEvent::RequestPermit { bytes: 200 },
        action: SpillAction::Granted {
            ticket: TicketId(2),
            bytes: 200,
        },
        after: after_cap,
    }];
    let err = check_trace(&cap_violation).unwrap_err();
    assert!(
        err.message.contains("capacity violated"),
        "expected capacity violation error, got: {err}"
    );

    // 3. Deliberate data-pool contamination during a spill transition.
    let before_iso = SpillWorkspaceSnapshot {
        total_bytes: 1000,
        max_slots: 4,
        writer_bytes: 0,
        active_scratch_bytes: 0,
        active_permits: BTreeMap::new(),
        waiters: Vec::new(),
        data_pool_active_bytes: 5000,
    };
    let after_iso = SpillWorkspaceSnapshot {
        total_bytes: 1000,
        max_slots: 4,
        writer_bytes: 0,
        active_scratch_bytes: 200,
        active_permits: BTreeMap::from([(TicketId(1), 200)]),
        waiters: Vec::new(),
        data_pool_active_bytes: 5200,
    };
    let iso_violation = vec![TraceFrame {
        before: before_iso,
        event: SpillEvent::RequestPermit { bytes: 200 },
        action: SpillAction::Granted {
            ticket: TicketId(1),
            bytes: 200,
        },
        after: after_iso,
    }];
    let err = check_trace(&iso_violation).unwrap_err();
    assert!(
        err.message.contains("data pool active bytes changed"),
        "expected data pool isolation error, got: {err}"
    );

    // 4. Non-quiescent terminal trace (leaked permit).
    let mut core = SpillWorkspaceCore::new(1000, 4);
    core.enable_trace();
    let _ = core.step(SpillEvent::RequestPermit { bytes: 200 });
    let leaked_trace = core.take_trace();
    assert!(check_trace(&leaked_trace).is_ok());
    let err = check_trace_quiescent(&leaked_trace).unwrap_err();
    assert!(
        err.message.contains("terminal state not quiescent"),
        "expected non-quiescent error, got: {err}"
    );
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "re-entrant SpillPermit acquisition")]
fn debug_asserts_against_reentrant_spill_permit_on_same_thread() {
    let ws = SpillWorkspace::new(1000, 4);
    let _first = ws.acquire_permit(100, "outer").unwrap();
    let _second = ws.acquire_permit(100, "inner_reentrant");
}

#[test]
fn permit_ownership_follows_the_workspace_and_survives_thread_handoff() {
    let a = SpillWorkspace::new(128, 1);
    let b = SpillWorkspace::new(128, 1);
    let first = a.acquire_permit(128, "first").unwrap();
    let _second = b.acquire_permit(128, "independent").unwrap();
    std::thread::spawn(move || drop(first)).join().unwrap();
    let _again = a.acquire_permit(128, "reused").unwrap();
}

#[test]
fn adaptive_spill_slots_clamped_and_explicit_slots_preserved() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let slots = SpillWorkspace::adaptive_slots_for_host(&host);
    assert!(
        (goose_vector::DEFAULT_SPILL_SLOTS..=32).contains(&slots),
        "adaptive spill slots {slots} out of [8, 32]"
    );
    let explicit = SpillWorkspace::new(1000, goose_vector::DEFAULT_SPILL_SLOTS);
    assert_eq!(explicit.max_slots(), goose_vector::DEFAULT_SPILL_SLOTS);
    let custom = SpillWorkspace::new(1000, 16);
    assert_eq!(custom.max_slots(), 16);
}
