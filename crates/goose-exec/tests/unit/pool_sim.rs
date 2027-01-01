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

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::pool::DriverBlock;
use goose_exec::pool::DriverSignal;
use goose_exec::pool::DriverTicket;
use goose_exec::pool::MorselThreadPool;
use goose_exec::pool::QuantumStep;
use goose_exec::test_utils::ext::DriverBlockTestExt;
use goose_exec::test_utils::ext::DriverSignalTestExt;
use goose_exec::test_utils::ext::DriverTicketTestExt;
use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_exec::test_utils::morsel::MorselDispatcher;
use goose_exec::test_utils::morsel::ReadyPop;
use goose_ir::GlobalContext;
use goose_ir::runtime::EventKind;
use goose_ir::runtime::FailureKind;
use goose_ir::runtime::FaultPoint;
use goose_ir::runtime::SimConfig;
use goose_ir::runtime::SimEvent;
use goose_ir::runtime::SimFailure;
use goose_ir::runtime::SimRuntime;
use goose_vector::MorselIoState;
use parking_lot::Mutex;

const MS: u64 = 1_000_000;
const HOUR: u64 = 3_600_000 * MS;

/// A simulated context, entered on the calling thread, and its pool.
struct Sim {
    runtime: Arc<SimRuntime>,
    context: Arc<GlobalContext>,
    pool: MorselThreadPool,
    _driver: goose_exec::pool::DriverHostScope,
    _entered: goose_ir::GlobalContextGuard,
}

fn simulate(config: SimConfig, workers: usize) -> Sim {
    let runtime = SimRuntime::new(config);
    let context = GlobalContext::isolated()
        .simulation(runtime.clone())
        .parallelism(workers)
        .build();
    let _entered = context.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
    Sim {
        pool: MorselThreadPool::simulated(runtime.clone(), workers).with_host(Arc::clone(&context)),
        runtime,
        context,
        _driver,
        _entered,
    }
}

fn failure_of(payload: Box<dyn Any + Send>) -> SimFailure {
    match payload.downcast::<SimFailure>() {
        Ok(failure) => *failure,
        Err(_) => panic!("expected a simulation failure"),
    }
}

fn blocked_on(signal: &Arc<DriverSignal>) -> DriverBlock {
    DriverBlock::exchange_input(Some(DriverTicket::new(signal, signal.generation())))
}

/// Runs `drivers` logical drivers over real morsel queues and returns the trace digest,
/// the consumption order, and the virtual time at which the scope finished.
fn consume(seed: u64, drivers: usize, morsels: u32) -> (u64, Vec<(usize, u32)>, u64) {
    let sim = simulate(SimConfig::new(seed), drivers);
    let dispatcher = MorselDispatcher::new(0..morsels, drivers);
    let seen: Vec<_> = (0..morsels).map(|_| AtomicUsize::new(0)).collect();
    let order = Mutex::new(Vec::new());
    let thread = std::thread::current().id();
    sim.pool.scope_quanta(
        drivers,
        &|d| dispatcher.take_worker(d),
        &|d, local, budget| {
            assert_eq!(std::thread::current().id(), thread);
            loop {
                match dispatcher.pop_ready(&local, d, |_| MorselIoState::Ready) {
                    ReadyPop::Ready(morsel) => {
                        seen[morsel as usize].fetch_add(1, Ordering::Relaxed);
                        order.lock().push((d, morsel));
                        if budget.should_yield() {
                            return QuantumStep::Continue(local);
                        }
                    }
                    ReadyPop::Empty => return QuantumStep::Done,
                    ReadyPop::Blocked(_) => unreachable!("every morsel is resident"),
                }
            }
        },
    );
    assert!(
        seen.iter().all(|count| count.load(Ordering::Relaxed) == 1),
        "every morsel is consumed exactly once"
    );
    assert!(sim.runtime.failure().is_none());
    (
        sim.runtime.trace_digest(),
        order.into_inner(),
        sim.runtime.now_ns(),
    )
}

#[test]
fn one_thread_runs_many_logical_drivers_exactly_once_and_replays_by_seed() {
    for drivers in [1, 2, 4, 16] {
        let first = consume(42, drivers, 200);
        for _ in 0..100 {
            assert_eq!(consume(42, drivers, 200), first, "{drivers} drivers");
        }
        let active: std::collections::BTreeSet<_> = first.1.iter().map(|(d, _)| *d).collect();
        assert!(active.len() * 2 >= drivers, "work spreads across drivers");
        if drivers > 1 {
            let switches = first.1.windows(2).filter(|w| w[0].0 != w[1].0).count();
            assert!(switches >= drivers, "quanta interleave drivers");
            assert_ne!(
                consume(43, drivers, 200).0,
                first.0,
                "seeds choose schedules"
            );
        }
    }
}

#[test]
fn notification_before_park_resumes_without_a_timer() {
    let sim = simulate(SimConfig::new(1), 1);
    let signal = Arc::new(DriverSignal::default());
    let resumed = AtomicUsize::new(0);
    sim.pool.scope_quanta(1, &|_| false, &|_, parked, _| {
        if parked {
            resumed.fetch_add(1, Ordering::Relaxed);
            return QuantumStep::Done;
        }
        let block = blocked_on(&signal);
        // The producer signals after the driver observed the generation but before
        // the scheduler parks it.
        signal.notify();
        QuantumStep::Blocked(true, block)
    });
    assert_eq!(resumed.into_inner(), 1);
    assert!(sim.runtime.now_ns() < MS, "no timer was needed");
}

#[test]
fn a_late_notification_from_a_sibling_resumes_the_blocked_driver() {
    let mut parked = 0;
    for seed in 0..16 {
        let sim = simulate(SimConfig::new(seed), 2);
        let signal = Arc::new(DriverSignal::default());
        let steps = Mutex::new(Vec::new());
        sim.pool
            .scope_quanta(2, &|_| 0_u32, &|driver, step, budget| {
                steps.lock().push((driver, step));
                match (driver, step) {
                    // Wait only if the sibling has not signalled yet.
                    (0, 0) if signal.generation() == 0 => {
                        QuantumStep::Blocked(1, blocked_on(&signal))
                    }
                    (1, n) if n < 3 => {
                        while !budget.should_yield() {}
                        QuantumStep::Continue(n + 1)
                    }
                    (1, _) => {
                        signal.notify();
                        QuantumStep::Done
                    }
                    _ => QuantumStep::Done,
                }
            });
        let steps = steps.into_inner();
        let notified = steps.iter().position(|s| *s == (1, 3)).unwrap();
        if let Some(resumed) = steps.iter().position(|s| *s == (0, 1)) {
            assert!(notified < resumed, "seed {seed}");
            parked += 1;
        }
    }
    assert!(parked > 0, "some schedule parks driver 0 before the signal");
}

#[test]
fn nested_scopes_finish_inside_the_enclosing_quantum() {
    let sim = simulate(SimConfig::new(3), 4);
    let log = Mutex::new(Vec::new());
    let depth = AtomicUsize::new(0);
    let signal = Arc::new(DriverSignal::default());
    {
        let signal = signal.clone();
        sim.runtime.schedule_at(
            5 * MS,
            SimEvent::new(EventKind::Network, "test", 0),
            move |_| signal.notify(),
        );
    }
    sim.pool.scope_quanta(2, &|_| (), &|outer, (), _| {
        depth.fetch_add(1, Ordering::Relaxed);
        let results = sim.pool.map(5, 3, |item| {
            assert_eq!(depth.load(Ordering::Relaxed), 1, "outer drivers wait");
            log.lock().push((outer, item));
            item * 2
        });
        assert_eq!(results, [0, 2, 4, 6, 8]);
        // A nested driver blocked on an external event resumes when it fires.
        sim.pool.scope_quanta(1, &|_| (), &|_, (), _| {
            if signal.generation() == 0 {
                QuantumStep::Blocked((), blocked_on(&signal))
            } else {
                QuantumStep::Done
            }
        });
        depth.fetch_sub(1, Ordering::Relaxed);
        QuantumStep::Done
    });
    let log = log.into_inner();
    assert_eq!(log.len(), 10);
    // Each enclosing driver's nested items are contiguous.
    let first = log[0].0;
    assert!(log[..5].iter().all(|(outer, _)| *outer == first));
    assert!(sim.runtime.now_ns() >= 5 * MS);
}

/// Drivers consume morsels until done or cancelled. Returns morsels consumed and the
/// virtual time of the last quantum.
fn cancellable(
    sim: &Sim,
    drivers: usize,
    cancelled: &AtomicBool,
    block_on: Option<&Arc<DriverSignal>>,
) -> usize {
    let consumed = AtomicUsize::new(0);
    sim.pool
        .scope_quanta(drivers, &|_| 0_u32, &|_, done, budget| {
            if cancelled.load(Ordering::Acquire) {
                return QuantumStep::Done;
            }
            if let Some(signal) = block_on {
                return QuantumStep::Blocked(done, blocked_on(signal));
            }
            let mut done = done;
            while done < 50 {
                consumed.fetch_add(1, Ordering::Relaxed);
                done += 1;
                if budget.should_yield() {
                    return QuantumStep::Continue(done);
                }
            }
            QuantumStep::Done
        });
    consumed.into_inner()
}

#[test]
fn cancellation_before_during_and_while_blocked_retires_every_driver() {
    // Before the first quantum.
    let sim = simulate(SimConfig::new(4), 4);
    assert_eq!(cancellable(&sim, 4, &AtomicBool::new(true), None), 0);

    // Between quanta, from a timer.
    let sim = simulate(SimConfig::new(4).quantum_units(1, 1), 4);
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    sim.runtime.schedule_at(
        20_000,
        SimEvent::new(EventKind::Workload, "cancel", 0),
        move |_| flag.store(true, Ordering::Release),
    );
    let consumed = cancellable(&sim, 4, &cancelled, None);
    assert!(consumed > 0 && consumed < 200, "{consumed}");

    // While every driver waits for a notification that never comes.
    let sim = simulate(SimConfig::new(4), 3);
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    sim.runtime.schedule_at(
        HOUR,
        SimEvent::new(EventKind::Workload, "cancel", 1),
        move |_| flag.store(true, Ordering::Release),
    );
    let signal = Arc::new(DriverSignal::default());
    assert_eq!(cancellable(&sim, 3, &cancelled, Some(&signal)), 0);
    assert!(
        (HOUR..HOUR + MS).contains(&sim.runtime.now_ns()),
        "the clock jumped to the cancellation"
    );
}

#[test]
fn simultaneous_timeout_and_wake_resume_a_driver_once() {
    let sim = simulate(SimConfig::new(5), 2);
    let signal = Arc::new(DriverSignal::default());
    {
        let signal = signal.clone();
        sim.runtime.schedule_at(
            10 * MS,
            SimEvent::new(EventKind::Network, "test", 0),
            move |_| signal.notify(),
        );
    }
    let _deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(10))
        .enter_for_host(Arc::clone(&sim.context));
    let resumed = Mutex::new(Vec::new());
    sim.pool.scope_quanta(2, &|_| false, &|driver, parked, _| {
        // Like a real driver, a blocked one looks at its source again when it resumes:
        // the scheduler may let it recheck before anything it waits for has happened.
        let woken = match driver {
            0 => {
                signal.generation() != 0
                    || goose_vector::QueryDeadline::current().remaining_ns() == Some(0)
            }
            _ => true,
        };
        if parked && woken {
            resumed.lock().push((driver, sim.runtime.now_ns()));
            return QuantumStep::Done;
        }
        match driver {
            0 => QuantumStep::Blocked(true, blocked_on(&signal)),
            _ => QuantumStep::Wait(true, Duration::from_millis(10)),
        }
    });
    let mut resumed = resumed.into_inner();
    resumed.sort_unstable();
    assert_eq!(resumed.len(), 2);
    assert!(
        resumed
            .iter()
            .all(|(_, at)| (10 * MS..11 * MS).contains(at))
    );
}

#[test]
fn deadlock_reports_every_unfinished_driver() {
    let sim = simulate(SimConfig::new(6), 2);
    let signal = Arc::new(DriverSignal::default());
    let payload = catch_unwind(AssertUnwindSafe(|| {
        sim.pool
            .scope_quanta(3, &|_| (), &|driver, (), _| match driver {
                2 => QuantumStep::Done,
                _ => QuantumStep::Blocked((), blocked_on(&signal)),
            });
    }))
    .unwrap_err();
    let failure = failure_of(payload);
    assert_eq!(failure.kind, FailureKind::Deadlock);
    assert_eq!(failure.seed, 6);
    assert_eq!(failure.diagnostics.len(), 2);
    assert!(
        failure
            .diagnostics
            .iter()
            .all(|line| line.contains("blocked on exchange input (notified, recheck none)"))
    );
    assert_eq!(sim.runtime.failure(), Some(failure));
}

#[test]
fn polling_without_progress_exhausts_the_event_budget() {
    let sim = simulate(SimConfig::new(7).max_events(200), 1);
    let payload = catch_unwind(AssertUnwindSafe(|| {
        sim.pool.scope_quanta(1, &|_| (), &|_, (), _| {
            QuantumStep::Blocked((), DriverBlock::scan_io(None))
        });
    }))
    .unwrap_err();
    let failure = failure_of(payload);
    assert_eq!(failure.kind, FailureKind::Livelock);
    assert!(failure.virtual_ns >= 100 * MS, "{}", failure.virtual_ns);

    // The same budget bounds a blocking wait outside a scope.
    let sim = simulate(SimConfig::new(7).max_events(10), 1);
    let payload = catch_unwind(AssertUnwindSafe(|| {
        loop {
            DriverBlock::output_credit(None).wait_local();
        }
    }))
    .unwrap_err();
    assert_eq!(failure_of(payload).kind, FailureKind::Livelock);
    assert_eq!(sim.runtime.now_ns(), 10 * 2 * MS);
}

#[test]
fn a_day_of_timers_runs_in_virtual_time_and_in_order() {
    let sim = simulate(SimConfig::new(8), 3);
    let fired = Mutex::new(Vec::new());
    sim.pool.scope_quanta(3, &|_| 0_u64, &|driver, hours, _| {
        if hours == 8 {
            return QuantumStep::Done;
        }
        fired.lock().push((sim.runtime.now_ns() / HOUR, driver));
        QuantumStep::Wait(hours + 1, Duration::from_secs(3 * 3600))
    });
    assert!(sim.runtime.now_ns() >= 24 * HOUR);
    let fired = fired.into_inner();
    assert_eq!(fired.len(), 24);
    assert!(fired.windows(2).all(|w| w[0].0 <= w[1].0));
}

/// Every driver reserves memory in steps, holding it across quanta, and releases it
/// when it finishes, fails, or is cancelled.
fn reserve(sim: &Sim, pool: &Arc<MemoryPool>, cancelled: &AtomicBool) -> (usize, usize) {
    let failures = AtomicUsize::new(0);
    let finished = AtomicUsize::new(0);
    sim.pool.scope_quanta(
        4,
        &|_| (MemoryReservation::new(Some(pool.clone()), "simulated"), 0),
        &|_, (mut held, steps), budget| {
            if cancelled.load(Ordering::Acquire) {
                return QuantumStep::Done;
            }
            for step in steps..16 {
                if held.try_grow(4096).is_err() {
                    failures.fetch_add(1, Ordering::Relaxed);
                    return QuantumStep::Done;
                }
                if budget.should_yield() {
                    return QuantumStep::Continue((held, step + 1));
                }
            }
            finished.fetch_add(1, Ordering::Relaxed);
            QuantumStep::Done
        },
    );
    (finished.into_inner(), failures.into_inner())
}

#[test]
fn memory_pressure_leaves_no_reservation_behind() {
    // Success.
    let sim = simulate(SimConfig::new(9), 4);
    let pool = MemoryPool::new(1 << 20);
    assert_eq!(reserve(&sim, &pool, &AtomicBool::new(false)), (4, 0));
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() >= 16 * 4096);

    // Injected memory pressure.
    let sim = simulate(
        SimConfig::new(9).fault(FaultPoint::MemoryReserve, 100_000),
        4,
    );
    let pool = MemoryPool::new(1 << 20);
    let (finished, failures) = reserve(&sim, &pool, &AtomicBool::new(false));
    assert!(failures > 0 && finished + failures == 4);
    assert!(sim.runtime.faults_fired() > 0);
    assert_eq!(pool.reserved_bytes(), 0);

    // A real limit below one driver's demand refuses every driver.
    let sim = simulate(SimConfig::new(9), 4);
    let pool = MemoryPool::new(16 * 4096 - 1);
    assert_eq!(reserve(&sim, &pool, &AtomicBool::new(false)), (0, 4));
    assert_eq!(pool.reserved_bytes(), 0);

    // Cancellation while every driver holds memory.
    let sim = simulate(SimConfig::new(9).quantum_units(1, 1), 4);
    let pool = MemoryPool::new(1 << 20);
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    sim.runtime.schedule_at(
        8_000,
        SimEvent::new(EventKind::Workload, "cancel", 0),
        move |_| flag.store(true, Ordering::Release),
    );
    assert_eq!(reserve(&sim, &pool, &cancelled), (0, 0));
    assert!(pool.peak_bytes() > 0);
    assert_eq!(pool.reserved_bytes(), 0);

    // A driver that panics while holding memory.
    let sim = simulate(SimConfig::new(9), 2);
    let pool = MemoryPool::new(1 << 20);
    let payload = catch_unwind(AssertUnwindSafe(|| {
        sim.pool.scope_quanta(2, &|_| (), &|driver, (), _| {
            let mut held = MemoryReservation::new(Some(pool.clone()), "panics");
            held.try_grow(1024).unwrap();
            assert_ne!(driver, 1, "driver failure");
            QuantumStep::Done
        });
    }))
    .unwrap_err();
    assert!(payload.downcast_ref::<SimFailure>().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn host_pools_are_unaffected_by_a_simulation_elsewhere() {
    let _sim = simulate(SimConfig::new(10), 2);
    let host = MorselThreadPool::new(2);
    assert!(!host.is_simulated());
    let threads = Mutex::new(std::collections::HashSet::new());
    host.scope(4, &|_| {
        threads.lock().insert(std::thread::current().id());
    });
    assert!(!threads.into_inner().is_empty());
}

#[test]
fn an_event_due_mid_quantum_runs_before_the_driver_continues() {
    // An eight-unit quantum, a cancellation due after one unit, and four units of work.
    let sim = simulate(SimConfig::new(11).quantum_units(8, 8), 1);
    let unit = sim.runtime.unit_ns();
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    sim.runtime.schedule_at(
        sim.runtime.now_ns() + unit,
        SimEvent::new(EventKind::Workload, "cancel", 0),
        move |_| flag.store(true, Ordering::Release),
    );
    let work = AtomicUsize::new(0);
    sim.pool.scope_quanta(1, &|_| 0_u32, &|_, done, budget| {
        let mut done = done;
        while done < 4 {
            if cancelled.load(Ordering::Acquire) {
                return QuantumStep::Done;
            }
            work.fetch_add(1, Ordering::Relaxed);
            done += 1;
            if budget.should_yield() {
                return QuantumStep::Continue(done);
            }
        }
        QuantumStep::Done
    });
    assert_eq!(
        work.into_inner(),
        1,
        "the cancellation ran after the first unit"
    );

    // A driver that finishes without checking its budget leaves no due event behind.
    let sim = simulate(SimConfig::new(11), 1);
    let fired = Arc::new(AtomicBool::new(false));
    let flag = fired.clone();
    sim.runtime.schedule_at(
        sim.runtime.unit_ns(),
        SimEvent::new(EventKind::Workload, "due", 0),
        move |_| flag.store(true, Ordering::Release),
    );
    sim.pool
        .scope_quanta(1, &|_| (), &|_, (), _| QuantumStep::Done);
    assert!(fired.load(Ordering::Acquire));
}

#[test]
fn blocked_drivers_see_a_cancellation_before_time_jumps_to_a_later_timer() {
    let sim = simulate(SimConfig::new(12), 2);
    let pool = MemoryPool::new(1 << 20);
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    sim.runtime.schedule_at(
        MS,
        SimEvent::new(EventKind::Workload, "cancel", 0),
        move |_| flag.store(true, Ordering::Release),
    );
    sim.runtime.schedule_at(
        HOUR,
        SimEvent::new(EventKind::Workload, "unrelated", 0),
        |_| {},
    );
    let signal = Arc::new(DriverSignal::default());
    let observed = Mutex::new(Vec::new());
    sim.pool.scope_quanta(
        2,
        &|_| {
            let mut held = MemoryReservation::new(Some(pool.clone()), "blocked");
            held.try_grow(4096).unwrap();
            held
        },
        &|_, held, _| {
            if cancelled.load(Ordering::Acquire) {
                observed.lock().push(sim.runtime.now_ns());
                drop(held);
                return QuantumStep::Done;
            }
            // The signal never fires; only the cancellation can end the wait.
            QuantumStep::Blocked(held, blocked_on(&signal))
        },
    );
    let observed = observed.into_inner();
    assert_eq!(observed.len(), 2);
    assert!(
        observed.iter().all(|at| (MS..MS + MS / 10).contains(at)),
        "{observed:?}"
    );
    assert!(sim.runtime.now_ns() < 2 * MS);
    assert_eq!(sim.runtime.pending_events(), 1, "the unrelated timer waits");
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_driver_panic_ends_the_scope_before_a_polling_sibling_exhausts_the_budget() {
    let sim = simulate(SimConfig::new(13).max_events(40), 2);
    let pool = MemoryPool::new(1 << 20);
    let payload = catch_unwind(AssertUnwindSafe(|| {
        sim.pool.scope_quanta(
            2,
            &|_| {
                let mut held = MemoryReservation::new(Some(pool.clone()), "sibling");
                held.try_grow(1024).unwrap();
                (held, 0_u32)
            },
            &|driver, (held, polls), _| {
                if driver == 0 && polls == 3 {
                    panic!("driver failure");
                }
                QuantumStep::Blocked((held, polls + 1), DriverBlock::scan_io(None))
            },
        );
    }))
    .unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"driver failure"));
    assert!(sim.runtime.failure().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn deadlines_are_exact_virtual_instants_and_cap_every_wait() {
    // A deadline that is not a whole number of milliseconds from the clock's origin.
    let sim = simulate(SimConfig::new(14), 1);
    sim.runtime.advance_to(1_234_567);
    let deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(3));
    let _deadline = deadline.enter_for_host(Arc::clone(&sim.context));
    let signal = Arc::new(DriverSignal::default());
    let expired_at = Mutex::new(None);
    sim.pool.scope_quanta(1, &|_| (), &|_, (), _| {
        if deadline.remaining_ns() == Some(0) {
            *expired_at.lock() = Some(sim.runtime.now_ns());
            return QuantumStep::Done;
        }
        QuantumStep::Blocked((), blocked_on(&signal))
    });
    assert_eq!(expired_at.into_inner(), Some(1_234_567 + 3 * MS));

    // A polled source and a blocking wait never sleep past the deadline.
    let sim = simulate(SimConfig::new(15), 1);
    sim.runtime.advance_to(250_000);
    let deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(1));
    let _deadline = deadline.enter_for_host(Arc::clone(&sim.context));
    DriverBlock::output_credit(None).wait_local();
    assert_eq!(sim.runtime.now_ns(), 250_000 + MS);
    let sim = simulate(SimConfig::new(16), 1);
    let deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(1));
    let _deadline = deadline.enter_for_host(Arc::clone(&sim.context));
    let polls = Mutex::new(Vec::new());
    sim.pool.scope_quanta(1, &|_| (), &|_, (), _| {
        polls.lock().push(sim.runtime.now_ns());
        if deadline.remaining_ns() == Some(0) {
            return QuantumStep::Done;
        }
        QuantumStep::Blocked((), DriverBlock::scan_io(None))
    });
    assert_eq!(polls.into_inner().last(), Some(&MS));
}

/// A one-credit output window, as a local exchange grants it to its producer.
struct Window {
    credits: AtomicUsize,
    signal: Arc<DriverSignal>,
}

impl Window {
    fn new(credits: usize) -> Self {
        Self {
            credits: AtomicUsize::new(credits),
            signal: Arc::new(DriverSignal::default()),
        }
    }

    /// Takes one credit, suspending the producer's callback stack while none is left.
    fn send(&self) -> exn::Result<(), goose_exec::error::ExecError> {
        use goose_exec::test_utils::pool::credit::CreditWait;
        loop {
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(goose_exec::error::ExecError::cancelled(
                    "Query deadline expired"
                ));
            }
            let observed = self.signal.generation();
            let mut credits = self.credits.load(Ordering::Acquire);
            while credits > 0 {
                match self.credits.compare_exchange(
                    credits,
                    credits - 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return Ok(()),
                    Err(actual) => credits = actual,
                }
            }
            let ticket = DriverTicket::new(&self.signal, observed);
            match goose_exec::test_utils::pool::credit::wait_for_credit(Some(ticket)) {
                CreditWait::Resumed => {}
                CreditWait::Blocking => panic!("a simulated producer must suspend, never block"),
                CreditWait::Stopped => {
                    exn::bail!(goose_exec::error::ExecError::cancelled("Producer stopped"))
                }
            }
        }
    }

    fn grant(&self) {
        self.credits.fetch_add(1, Ordering::AcqRel);
        self.signal.notify();
    }
}

#[test]
fn credit_exhaustion_suspends_a_producer_until_the_simulated_consumer_grants_credit() {
    let sim = simulate(SimConfig::new(17), 2);
    let runtime = sim.runtime.clone();
    let window = Arc::new(Window::new(1));
    let consumer = window.clone();
    sim.runtime.schedule_at(
        MS,
        SimEvent::new(EventKind::Workload, "consumer", 0),
        move |_| consumer.grant(),
    );
    let _deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(5_000))
        .enter_for_host(Arc::clone(&sim.context));
    let sent_at = Mutex::new(Vec::new());
    let results = goose_exec::test_utils::pool::credit::run(1, |_| {
        for _ in 0..2 {
            window.send()?;
            sent_at.lock().push(runtime.now_ns());
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(results.len(), 1);
    let sent_at = sent_at.into_inner();
    assert!(sent_at[0] < MS, "{sent_at:?}");
    assert!((MS..MS + MS / 10).contains(&sent_at[1]), "{sent_at:?}");
    assert!(sim.runtime.failure().is_none());

    // Without a consumer the suspended producer stops at the deadline instead of hanging.
    let sim = simulate(SimConfig::new(18), 1);
    let window = Window::new(1);
    let _deadline = goose_vector::QueryDeadline::after_ms_for_host(&sim.context, Some(5))
        .enter_for_host(Arc::clone(&sim.context));
    let error = goose_exec::test_utils::pool::credit::run(1, |_| {
        window.send()?;
        window.send()
    })
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(
        (5 * MS..5 * MS + MS / 10).contains(&sim.runtime.now_ns()),
        "{}",
        sim.runtime.now_ns()
    );
}

#[test]
fn simulated_contexts_never_take_a_host_or_worker_node_pool() {
    let runtime = SimRuntime::from_seed(19);
    let context = GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    // A host pool configured before the simulation was attached.
    context.set_extension(Arc::new(
        goose_exec::ExecGlobalContext::with_morsel_threads_for_host(&context, 2),
    ));
    let _entered = context.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
    let _node = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::new(1))));
    let pool = MorselThreadPool::try_current().unwrap();
    assert!(pool.simulates(&runtime));
    let thread = std::thread::current().id();
    pool.scope(4, &|_| assert_eq!(std::thread::current().id(), thread));
}

#[test]
fn a_credit_checkpoint_costs_one_unit_of_its_drivers_quantum() {
    let sim = simulate(SimConfig::new(20).quantum_units(1, 1), 1);
    let runtime = sim.runtime.clone();
    let unit = runtime.unit_ns();
    // The checkpoint spends the one-unit quantum and suspends; resuming it charges
    // nothing more, so the driver sees exactly one unit pass.
    let elapsed = goose_exec::test_utils::pool::credit::run(1, |_| {
        let before = runtime.now_ns();
        goose_exec::test_utils::pool::credit::checkpoint(None)?;
        Ok(runtime.now_ns() - before)
    })
    .unwrap();
    assert_eq!(elapsed, vec![unit]);

    // Checkpoints inside a longer quantum draw on the same units without suspending.
    let sim = simulate(SimConfig::new(20).quantum_units(4, 4), 1);
    let runtime = sim.runtime.clone();
    let elapsed = goose_exec::test_utils::pool::credit::run(1, |_| {
        let before = runtime.now_ns();
        for _ in 0..8 {
            goose_exec::test_utils::pool::credit::checkpoint(None)?;
        }
        Ok(runtime.now_ns() - before)
    })
    .unwrap();
    assert_eq!(elapsed, vec![8 * unit]);
}

#[test]
fn a_blocked_driver_sees_an_unsignalled_cancellation_while_a_sibling_spins() {
    for seed in 0..8 {
        let sim = simulate(SimConfig::new(30 + seed).max_events(10_000), 2);
        let held = AtomicBool::new(true);
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        // The cancellation sets a flag the blocked driver's source never signals.
        sim.runtime.schedule_at(
            MS,
            SimEvent::new(EventKind::Workload, "cancel", 0),
            move |_| flag.store(true, Ordering::Release),
        );
        let silent = Arc::new(DriverSignal::default());
        sim.pool.scope_quanta(2, &|_| (), &|driver, (), budget| {
            if driver == 0 {
                // Holds a reservation until it observes the cancellation.
                if cancelled.load(Ordering::Acquire) {
                    held.store(false, Ordering::Release);
                    return QuantumStep::Done;
                }
                return QuantumStep::Blocked((), blocked_on(&silent));
            }
            // Runnable the whole time: it waits for the reservation to drop.
            if !held.load(Ordering::Acquire) {
                return QuantumStep::Done;
            }
            while !budget.should_yield() {}
            QuantumStep::Continue(())
        });
        assert!(sim.runtime.failure().is_none(), "seed {seed}");
        assert!(!held.load(Ordering::Acquire));
        // The blocked driver looked again as soon as the event ran.
        assert!(
            sim.runtime.now_ns() < MS + MS / 10,
            "seed {seed}: {}",
            sim.runtime.now_ns()
        );
    }
}

#[test]
fn the_first_credit_error_retires_a_sibling_waiting_for_credit() {
    for seed in 0..8 {
        let sim = simulate(SimConfig::new(40 + seed), 2);
        // No consumer ever grants credit, and no deadline bounds the wait.
        let window = Window::new(0);
        let started = AtomicUsize::new(0);
        let error = goose_exec::test_utils::pool::credit::run(2, |driver| {
            started.fetch_add(1, Ordering::Relaxed);
            if driver == 0 {
                exn::bail!(goose_exec::error::ExecError::internal("producer failed"));
            }
            window.send()
        })
        .unwrap_err();
        assert!(
            error.message.contains("producer failed"),
            "seed {seed}: {error:?}"
        );
        assert!(sim.runtime.failure().is_none(), "seed {seed}");
        assert!(started.load(Ordering::Relaxed) >= 1);
    }
}

#[test]
fn unwinding_retires_suspended_credit_stacks_one_at_a_time() {
    /// Records how many stacks run their teardown at once.
    struct Teardown<'a> {
        running: &'a AtomicUsize,
        widest: &'a AtomicUsize,
    }
    impl Drop for Teardown<'_> {
        fn drop(&mut self) {
            let now = self.running.fetch_add(1, Ordering::AcqRel) + 1;
            self.widest.fetch_max(now, Ordering::AcqRel);
            // Widen the window a concurrent teardown would need to overlap this one.
            std::thread::sleep(std::time::Duration::from_millis(20));
            self.running.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let _sim = simulate(SimConfig::new(50), 4);
    // No consumer and no deadline: every producer suspends for good, and the scope
    // fails as a deadlock while all of them hold a frame.
    let window = Window::new(0);
    let (running, widest) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let payload = catch_unwind(AssertUnwindSafe(|| {
        goose_exec::test_utils::pool::credit::run(4, |_| {
            let _teardown = Teardown {
                running: &running,
                widest: &widest,
            };
            window.send()
        })
    }))
    .expect_err("every producer is blocked with nothing to wake it");
    assert_eq!(failure_of(payload).kind, FailureKind::Deadlock);
    assert_eq!(widest.load(Ordering::Acquire), 1);
    assert_eq!(running.load(Ordering::Acquire), 0);
}

#[test]
fn a_nested_scope_delivering_a_cancellation_wakes_the_enclosing_blocked_driver() {
    for seed in 0..8 {
        let sim = simulate(SimConfig::new(60 + seed).max_events(20_000), 2);
        let held = AtomicBool::new(true);
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        sim.runtime.schedule_at(
            MS,
            SimEvent::new(EventKind::Workload, "cancel", 0),
            move |_| flag.store(true, Ordering::Release),
        );
        let silent = Arc::new(DriverSignal::default());
        let pool = &sim.pool;
        pool.scope_quanta(2, &|_| (), &|driver, (), _| {
            if driver == 0 {
                if cancelled.load(Ordering::Acquire) {
                    held.store(false, Ordering::Release);
                    return QuantumStep::Done;
                }
                return QuantumStep::Blocked((), blocked_on(&silent));
            }
            if !held.load(Ordering::Acquire) {
                return QuantumStep::Done;
            }
            // Every quantum of this driver runs a nested scope, which delivers the
            // cancellation itself when it falls due.
            pool.scope_quanta(1, &|_| (), &|_, (), budget| {
                while !budget.should_yield() {}
                QuantumStep::Done
            });
            QuantumStep::Continue(())
        });
        assert!(sim.runtime.failure().is_none(), "seed {seed}");
        assert!(!held.load(Ordering::Acquire));
        assert!(
            sim.runtime.now_ns() < MS + MS / 10,
            "seed {seed}: {}",
            sim.runtime.now_ns()
        );
    }
}
