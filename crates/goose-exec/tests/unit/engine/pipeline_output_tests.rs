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

use std::sync::atomic::AtomicUsize;

use goose_exec::test_utils::ext::*;

use super::*;

fn parallel() -> Admission {
    Admission {
        requested: 4,
        units: 1024,
        finish_only: false,
        ordered: false,
        concurrent: true,
        capacity: 4,
    }
}

#[test]
fn constraints_are_independent_and_explain_serial_output() {
    let ordered = Admission {
        ordered: true,
        ..parallel()
    }
    .schedule();
    assert_eq!((ordered.admitted, ordered.ordered_runs), (1, 1));
    assert!(ordered.to_string().contains("cpu_ms=unavailable"));
    let live = Admission {
        concurrent: false,
        ..parallel()
    }
    .schedule();
    assert_eq!((live.admitted, live.exchange_limited_runs), (1, 1));
    let tight = Admission {
        capacity: 0,
        ..parallel()
    }
    .schedule();
    assert_eq!((tight.admitted, tight.memory_limited_runs), (1, 1));
    let tiny = Admission {
        units: 2,
        ..parallel()
    }
    .schedule();
    assert_eq!((tiny.admitted, tiny.memory_limited_runs), (2, 0));
    let mut combined = ordered;
    for s in [live, tight, tiny] {
        combined.merge(&s);
    }
    assert_eq!(
        (combined.runs, combined.admitted, combined.requested),
        (4, 5, 16)
    );
    assert_eq!(
        (
            combined.ordered_runs,
            combined.exchange_limited_runs,
            combined.memory_limited_runs
        ),
        (1, 1, 1)
    );
}

#[test]
fn each_batch_and_each_driver_finish_are_owned_once() {
    for units in [0, 1, 1024] {
        let pending = Mutex::new(0..units);
        let received = Mutex::new(Vec::new());
        let stats = schedule(
            Admission {
                units,
                ..parallel()
            },
            Vec::new,
            || Ok(pending.lock().next()),
            |items, v| {
                items.push(v);
                Ok(())
            },
            |items| {
                received.lock().extend(items);
                Ok(())
            },
        )
        .unwrap();
        let mut items = received.into_inner();
        items.sort_unstable();
        assert_eq!(items, (0..units).collect::<Vec<_>>());
        assert_eq!(stats.batches, units as u64);
        assert_eq!(stats.admitted, units.clamp(1, 4) as u64);
        assert_eq!(stats.finishes, stats.admitted);
        assert!(stats.active <= stats.admitted);
        assert_eq!(stats.active == 0, units == 0);
        assert!(stats.finish_cpu_ns <= stats.cpu_ns);
    }
}

#[test]
fn simulated_single_lane_output_suspends_on_credit_instead_of_waiting() {
    use std::sync::Arc;

    use goose_exec::pool::DriverSignal;
    use goose_exec::pool::DriverTicket;
    use goose_exec::test_utils::pool::credit::CreditWait;
    use goose_ir::runtime::EventKind;
    use goose_ir::runtime::SimConfig;
    use goose_ir::runtime::SimEvent;
    use goose_ir::runtime::SimRuntime;

    const MS: u64 = 1_000_000;
    /// One credit, returned by the simulated consumer every millisecond.
    #[derive(Default)]
    struct Credit {
        available: AtomicBool,
        signal: Arc<DriverSignal>,
    }
    fn consume(runtime: &SimRuntime, credit: Arc<Credit>, left: usize) {
        credit.available.store(true, Ordering::Release);
        credit.signal.notify();
        if left > 1 {
            runtime.schedule_after(
                MS,
                SimEvent::new(EventKind::Workload, "consumer", 0),
                move |runtime| consume(runtime, credit, left - 1),
            );
        }
    }

    let runtime = SimRuntime::new(SimConfig::new(32));
    let context = GlobalContext::isolated()
        .simulation(runtime.clone())
        .parallelism(2)
        .build();
    let _entered = context.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
    let credit = Arc::new(Credit::default());
    let units = 6;
    runtime.schedule_at(MS, SimEvent::new(EventKind::Workload, "consumer", 0), {
        let credit = credit.clone();
        move |runtime| consume(runtime, credit, units)
    });
    let pending = Mutex::new(0..units);
    let sent_at = Mutex::new(Vec::new());
    // An ordered output runs on one lane, as a blocking root's does.
    let stats = schedule(
        Admission {
            units,
            ordered: true,
            ..parallel()
        },
        || (),
        || Ok(pending.lock().next()),
        |(), _| loop {
            let observed = credit.signal.generation();
            if credit.available.swap(false, Ordering::AcqRel) {
                sent_at.lock().push(runtime.now_ns());
                return Ok(());
            }
            let ticket = DriverTicket::new(&credit.signal, observed);
            match credit::wait_for_credit(Some(ticket)) {
                CreditWait::Resumed => {}
                CreditWait::Blocking => panic!("simulated output waited on the host"),
                CreditWait::Stopped => {
                    exn::bail!(ExecError::cancelled("output stopped"))
                }
            }
        },
        |()| Ok(()),
    )
    .unwrap();
    assert_eq!((stats.admitted, stats.batches), (1, units as u64));
    let sent_at = sent_at.into_inner();
    for (i, at) in sent_at.iter().enumerate() {
        let due = (i as u64 + 1) * MS;
        assert!((due..due + MS / 10).contains(at), "{sent_at:?}");
    }
    assert!(runtime.failure().is_none());
}

#[test]
fn exhausted_or_failed_work_does_not_run_more_steps() {
    let next = AtomicUsize::new(0);
    let error = schedule(
        parallel(),
        || (),
        || Ok(Some(next.fetch_add(1, Ordering::Relaxed))),
        |(), i| {
            if i == 0 {
                Err(ExecError::internal("output failure").into())
            } else {
                Ok(())
            }
        },
        |()| panic!("failed output must not be closed"),
    )
    .unwrap_err();
    assert!(format!("{error:?}").contains("output failure"));
    let pending = Mutex::new(0..12);
    let seen = Mutex::new(Vec::new());
    let stats = schedule(
        Admission {
            ordered: true,
            finish_only: true,
            ..parallel()
        },
        || (),
        || Ok(pending.lock().next()),
        |(), i| {
            seen.lock().push(i);
            Ok(())
        },
        |()| panic!("already closed"),
    )
    .unwrap();
    assert_eq!(seen.into_inner(), (0..12).collect::<Vec<_>>());
    assert_eq!((stats.finishes, stats.active, stats.admitted), (12, 1, 1));
}
