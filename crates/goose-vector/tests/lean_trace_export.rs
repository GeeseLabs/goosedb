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

//! Generates real Rust `SpillWorkspace` / `SpillWorkspaceCore` execution traces in the
//! canonical JSONL schema consumed by `formal/memory-protocol` (`lake exe trace-verifier`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::ContainerMemory;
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
use goose_vector::export_trace_jsonl;
use goose_vector::export_trace_jsonl_with_data_pool_brackets;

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

fn scenario_fifo_no_starvation() -> (Vec<TraceFrame>, String) {
    let ws = SpillWorkspace::new(1000, 8);
    ws.enable_trace();

    let initial = ws.acquire_permit(600, "initial").unwrap();
    std::thread::scope(|scope| {
        let ws_large = Arc::clone(&ws);
        let large_handle = scope.spawn(move || {
            let permit = ws_large.acquire_permit(700, "large_encoder").unwrap();
            drop(permit);
        });

        wait_until(|| ws.waiter_count() == 1);

        let mut small_handles = Vec::new();
        for _ in 0..8 {
            let ws_small = Arc::clone(&ws);
            small_handles.push(scope.spawn(move || {
                for _ in 0..2 {
                    let permit = ws_small.acquire_permit(100, "small_encoder").unwrap();
                    drop(permit);
                }
            }));
        }

        wait_until(|| ws.waiter_count() == 9);
        drop(initial);

        large_handle.join().unwrap();
        for handle in small_handles {
            handle.join().unwrap();
        }
    });

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
    let jsonl = export_trace_jsonl(&trace, 0).unwrap();
    (trace, jsonl)
}

fn scenario_writer_growth_and_oversize_pop() -> (Vec<TraceFrame>, String) {
    let ws = SpillWorkspace::new(1000, 4);
    ws.enable_trace();

    let mut writer = SpillWriterCharge::new(Some(Arc::clone(&ws)));
    writer.grow_to(200, "compact_writer").unwrap();

    let err = ws.acquire_permit(801, "oversize").unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);

    let holder = ws.acquire_permit(500, "holder").unwrap();
    std::thread::scope(|scope| {
        let ws_oversize = Arc::clone(&ws);
        let h_oversize = scope.spawn(move || {
            let err = ws_oversize
                .acquire_permit(800, "becomes_oversize")
                .unwrap_err();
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

        h_oversize.join().unwrap();
        h_small.join().unwrap();
    });

    drop(holder);
    drop(writer);

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
    let jsonl = export_trace_jsonl(&trace, 0).unwrap();
    (trace, jsonl)
}

fn scenario_cancel_and_panic_zero_leak() -> (Vec<TraceFrame>, String) {
    let ws = SpillWorkspace::new(1000, 4);
    ws.enable_trace();

    let holder = ws.acquire_permit(600, "holder").unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let ws_c = Arc::clone(&ws);
        let cancel_c = Arc::clone(&cancel);
        let cancelled = scope.spawn(move || {
            let err = ws_c
                .acquire_permit_cancellable(700, "cancelled_head", Some(&cancel_c))
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::Cancelled);
        });

        wait_until(|| ws.waiter_count() == 1);

        let ws_next = Arc::clone(&ws);
        let next = scope.spawn(move || {
            let permit = ws_next.acquire_permit(300, "next_waiter").unwrap();
            drop(permit);
        });

        wait_until(|| ws.waiter_count() == 2);
        cancel.store(true, Ordering::Release);
        ws.notify_waiters();

        cancelled.join().unwrap();
        next.join().unwrap();
    });
    drop(holder);

    // Panicking while holding a permit must still unwind and wake the next waiter.
    let ws_panic = Arc::clone(&ws);
    let ws_after = Arc::clone(&ws);
    let acquired = Arc::new(AtomicBool::new(false));
    let acquired_p = Arc::clone(&acquired);
    let trigger = Arc::new(AtomicBool::new(false));
    let trigger_p = Arc::clone(&trigger);

    let panicker = std::thread::spawn(move || {
        let _permit = ws_panic.acquire_permit(900, "panicking_encoder").unwrap();
        acquired_p.store(true, Ordering::Release);
        wait_until(|| trigger_p.load(Ordering::Acquire));
        panic!("simulated encoder panic");
    });
    wait_until(|| acquired.load(Ordering::Acquire));

    let waiter = std::thread::spawn(move || {
        let permit = ws_after.acquire_permit(900, "after_panic").unwrap();
        drop(permit);
    });
    wait_until(|| ws.waiter_count() == 1);
    trigger.store(true, Ordering::Release);

    assert!(panicker.join().is_err());
    waiter.join().unwrap();

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
    let jsonl = export_trace_jsonl(&trace, 0).unwrap();
    (trace, jsonl)
}

fn scenario_core_full_event_coverage() -> (Vec<TraceFrame>, String) {
    let mut core = SpillWorkspaceCore::new(100, 2);
    core.enable_trace();

    // Writer reservations (including overflow rejection).
    assert!(matches!(
        core.step(SpillEvent::ReserveWriterBuffer { delta_bytes: 8 }),
        SpillAction::Resized { .. }
    ));
    assert!(matches!(
        core.step(SpillEvent::ReserveWriterBuffer { delta_bytes: 12 }),
        SpillAction::Resized { .. }
    ));
    assert!(matches!(
        core.step(SpillEvent::ReserveWriterBuffer { delta_bytes: 90 }),
        SpillAction::TooLarge { .. }
    ));

    // RequestPermit granted, enqueued, and strict FIFO queue ordering.
    let t1 = match core.step(SpillEvent::RequestPermit { bytes: 48 }) {
        SpillAction::Granted { ticket, .. } => ticket,
        other => panic!("expected Granted, got {other:?}"),
    };
    let t2 = match core.step(SpillEvent::RequestPermit { bytes: 70 }) {
        SpillAction::Enqueued { ticket, .. } => ticket,
        other => panic!("expected Enqueued, got {other:?}"),
    };
    let t3 = match core.step(SpillEvent::RequestPermit { bytes: 12 }) {
        SpillAction::Enqueued { ticket, .. } => ticket,
        other => panic!("expected Enqueued, got {other:?}"),
    };

    // GrantHead while blocked -> StillWaiting; writer growth makes t2 oversize -> GrantHead pops
    // TooLarge.
    assert_eq!(core.step(SpillEvent::GrantHead), SpillAction::StillWaiting);
    assert!(matches!(
        core.step(SpillEvent::ReserveWriterBuffer { delta_bytes: 11 }),
        SpillAction::Resized { .. }
    ));
    assert!(matches!(
        core.step(SpillEvent::GrantHead),
        SpillAction::TooLarge { .. }
    ));

    // ResizePermit overflow, unknown ticket StillWaiting on resize/release/cancel.
    assert!(matches!(
        core.step(SpillEvent::ResizePermit {
            ticket: t1,
            new_bytes: 70,
        }),
        SpillAction::TooLarge { .. }
    ));
    assert_eq!(
        core.step(SpillEvent::ResizePermit {
            ticket: TicketId(999),
            new_bytes: 5,
        }),
        SpillAction::StillWaiting
    );
    assert_eq!(
        core.step(SpillEvent::ReleasePermit {
            ticket: TicketId(77),
        }),
        SpillAction::StillWaiting
    );
    assert_eq!(
        core.step(SpillEvent::CancelWaiter { ticket: t2 }),
        SpillAction::StillWaiting
    );

    // SetTotalBytes below active usage -> TooLarge; feasible shrink & grow -> TotalUpdated.
    assert!(matches!(
        core.step(SpillEvent::SetTotalBytes { total_bytes: 78 }),
        SpillAction::TooLarge { .. }
    ));
    assert_eq!(
        core.step(SpillEvent::SetTotalBytes { total_bytes: 80 }),
        SpillAction::TotalUpdated {
            old_bytes: 100,
            new_bytes: 80,
        }
    );

    // Shrink t1, promote t3, enqueue & cancel t4, grow envelope, reject oversize request, quiesce.
    assert!(matches!(
        core.step(SpillEvent::ResizePermit {
            ticket: t1,
            new_bytes: 10,
        }),
        SpillAction::Resized { .. }
    ));
    assert_eq!(
        core.step(SpillEvent::GrantHead),
        SpillAction::Granted {
            ticket: t3,
            bytes: 12,
        }
    );
    let t4 = match core.step(SpillEvent::RequestPermit { bytes: 40 }) {
        SpillAction::Enqueued { ticket, .. } => ticket,
        other => panic!("expected Enqueued, got {other:?}"),
    };
    assert_eq!(
        core.step(SpillEvent::CancelWaiter { ticket: t4 }),
        SpillAction::Cancelled {
            ticket: t4,
            bytes: 40,
        }
    );
    assert_eq!(
        core.step(SpillEvent::SetTotalBytes { total_bytes: 96 }),
        SpillAction::TotalUpdated {
            old_bytes: 80,
            new_bytes: 96,
        }
    );
    assert!(matches!(
        core.step(SpillEvent::RequestPermit { bytes: 66 }),
        SpillAction::TooLarge { .. }
    ));
    assert_eq!(
        core.step(SpillEvent::ReleasePermit { ticket: t1 }),
        SpillAction::Released {
            ticket: t1,
            bytes: 10,
        }
    );
    assert_eq!(
        core.step(SpillEvent::ReleasePermit { ticket: t3 }),
        SpillAction::Released {
            ticket: t3,
            bytes: 12,
        }
    );
    assert_eq!(
        core.step(SpillEvent::ReleaseWriterBuffer { delta_bytes: 31 }),
        SpillAction::Released {
            ticket: TicketId::WRITER_BUFFER,
            bytes: 31,
        }
    );

    let trace = core.take_trace();
    check_trace_quiescent(&trace).unwrap();
    let jsonl = export_trace_jsonl(&trace, 0).unwrap();
    (trace, jsonl)
}

fn scenario_saturated_data_pool_isolation() -> (Vec<TraceFrame>, String) {
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(1280 << 10))
        .build();
    let _guard = host.enter();
    let budget = ContainerMemory::current().unwrap();
    let data_limit = budget.data_limit();
    let spill_limit = budget.spill_limit();

    // Saturate the operator data pool to 100% before running spill transitions.
    budget
        .try_reserve(data_limit, "saturate operator data pool")
        .unwrap();

    let ws = budget.spill_workspace();
    ws.enable_trace();
    let mut writer = SpillWriterCharge::new(Some(Arc::clone(&ws)));
    writer.grow_to(16 << 10, "compact_writer").unwrap();
    let mut permit = ws.acquire_permit(32 << 10, "spill_codec").unwrap();
    permit.shrink_to(8 << 10);
    assert_eq!(budget.data_active(), data_limit);
    drop(permit);
    ws.sync_total_bytes(spill_limit + (16 << 10));
    drop(writer);

    let trace = ws.take_trace();
    check_trace_quiescent(&trace).unwrap();
    budget.release(data_limit);
    assert_eq!(budget.data_active(), 0);

    let jsonl = export_trace_jsonl_with_data_pool_brackets(&trace, data_limit).unwrap();
    (trace, jsonl)
}

fn scenario_seeded_random(seed: u64) -> (Vec<TraceFrame>, String) {
    let mut rng = XorShift64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let initial_total = (rng.range(16) + 4) * 256;
    let max_slots = rng.range(6) + 1;

    let mut core = SpillWorkspaceCore::new(initial_total, max_slots);
    core.enable_trace();

    let mut active_permits: Vec<TicketId> = Vec::new();
    let mut active_waiters: Vec<TicketId> = Vec::new();
    let mut writer_chunks: Vec<usize> = Vec::new();

    for _step in 0..120 {
        let current_total = core.total_bytes();
        match rng.range(10) {
            0 => {
                let bytes = rng.range(current_total + current_total / 4) + 1;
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
                let new_bytes = rng.range(current_total + 128);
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
                let delta = rng.range(current_total / 2 + 64) + 1;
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
            7 => {
                let target_total = (rng.range(20) + 2) * 256;
                let _ = core.step(SpillEvent::SetTotalBytes {
                    total_bytes: target_total,
                });
            }
            8 => {
                // Unknown ticket ID must cleanly return StillWaiting without mutating state.
                let bogus = TicketId(99_000 + rng.range(100) as u64);
                let action = match rng.range(3) {
                    0 => core.step(SpillEvent::ReleasePermit { ticket: bogus }),
                    1 => core.step(SpillEvent::CancelWaiter { ticket: bogus }),
                    _ => core.step(SpillEvent::ResizePermit {
                        ticket: bogus,
                        new_bytes: 16,
                    }),
                };
                assert_eq!(action, SpillAction::StillWaiting);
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
    check_trace_quiescent(&trace).unwrap();
    let jsonl = export_trace_jsonl(&trace, 0).unwrap();
    (trace, jsonl)
}

fn negative_control_fifo_bypass_jsonl() -> String {
    let before = SpillWorkspaceSnapshot {
        total_bytes: 1000,
        max_slots: 4,
        writer_bytes: 0,
        active_scratch_bytes: 600,
        active_permits: BTreeMap::from([(TicketId(1), 600)]),
        waiters: vec![WaiterEntry {
            ticket: TicketId(2),
            requested_bytes: 700,
        }],
        data_pool_active_bytes: 0,
    };
    let mut after = before.clone();
    after.active_permits.insert(TicketId(3), 100);
    after.active_scratch_bytes = 700;
    let frames = vec![TraceFrame {
        before,
        event: SpillEvent::RequestPermit { bytes: 100 },
        action: SpillAction::Granted {
            ticket: TicketId(3),
            bytes: 100,
        },
        after,
    }];
    assert!(check_trace(&frames).is_err());
    export_trace_jsonl(&frames, 0).unwrap()
}

type TraceBuilder = fn() -> (Vec<TraceFrame>, String);

struct ExportedTraces {
    valid: Vec<(String, String)>,
    invalid: Vec<(String, String)>,
}

fn collect_all_traces() -> ExportedTraces {
    let mut valid = Vec::new();
    let named: [(&str, TraceBuilder); 5] = [
        ("01_fifo_no_starvation.jsonl", scenario_fifo_no_starvation),
        (
            "02_writer_growth_and_oversize_pop.jsonl",
            scenario_writer_growth_and_oversize_pop,
        ),
        (
            "03_cancel_and_panic_zero_leak.jsonl",
            scenario_cancel_and_panic_zero_leak,
        ),
        (
            "04_core_full_event_coverage.jsonl",
            scenario_core_full_event_coverage,
        ),
        (
            "05_saturated_data_pool_isolation.jsonl",
            scenario_saturated_data_pool_isolation,
        ),
    ];
    for (name, builder) in named {
        let (_frames, jsonl) = builder();
        valid.push((name.to_owned(), jsonl));
    }
    for seed in 1u64..=64 {
        let (_frames, jsonl) = scenario_seeded_random(seed);
        valid.push((format!("seed_{seed:02}.jsonl"), jsonl));
    }
    let invalid = vec![(
        "01_fifo_bypass.jsonl".to_owned(),
        negative_control_fifo_bypass_jsonl(),
    )];
    ExportedTraces { valid, invalid }
}

#[test]
fn rust_spill_workspace_traces_export_canonical_lean_jsonl() {
    let ExportedTraces { valid, invalid } = collect_all_traces();
    assert_eq!(valid.len(), 69);
    assert_eq!(invalid.len(), 1);
    for (name, jsonl) in &valid {
        let mut lines = jsonl.lines();
        let header = lines
            .next()
            .unwrap_or_else(|| panic!("{name}: missing header line"));
        assert!(
            header.starts_with("{\"protocol\":\"spill\",\"initial\":{"),
            "{name}: unexpected header: {header}"
        );
        let step_count = lines.count();
        assert!(step_count > 0, "{name}: expected at least one step");
    }
    assert!(invalid[0].1.contains("\"action\":\"granted\""));
}

#[test]
#[ignore = "invoked by formal CI to dump real Rust traces for Lean 4 trace-verifier"]
fn dump_rust_spill_traces_for_lean_verifier() {
    let out_dir = GlobalContext::current()
        .env_var_os("GOOSE_LEAN_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("goose-lean-traces"));
    let valid_dir = out_dir.join("valid");
    let invalid_dir = out_dir.join("invalid");
    std::fs::create_dir_all(&valid_dir).unwrap();
    std::fs::create_dir_all(&invalid_dir).unwrap();

    let ExportedTraces { valid, invalid } = collect_all_traces();
    let mut total_steps = 0usize;
    for (name, jsonl) in &valid {
        total_steps += jsonl.lines().count().saturating_sub(1);
        std::fs::write(valid_dir.join(name), jsonl).unwrap();
    }
    for (name, jsonl) in &invalid {
        std::fs::write(invalid_dir.join(name), jsonl).unwrap();
    }
    println!(
        "Exported {} valid Rust traces ({total_steps} total transitions) and {} negative control trace to {}",
        valid.len(),
        invalid.len(),
        out_dir.display()
    );
}
