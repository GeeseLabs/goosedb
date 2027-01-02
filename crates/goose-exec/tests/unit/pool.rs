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

#[test]
fn parked_driver_and_running_peer_have_separate_intervals() {
    use std::sync::atomic::AtomicU64;

    use goose_ir::timeline::Activity;
    use goose_ir::timeline::DriverInterval;
    use goose_ir::timeline::Event;
    use goose_ir::timeline::Observer;
    use goose_ir::timeline::{self};

    // Installing the query observer affects the process. Keep parallel tests
    // and their scheduler scopes outside this fixture.
    const CHILD: &str = "GOOSE_TEST_DRIVER_PROFILE";
    if goose_ir::GlobalContext::current()
        .env_var_os(CHILD)
        .is_none()
    {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unit::pool::parked_driver_and_running_peer_have_separate_intervals",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    static WAITS: Mutex<Vec<DriverInterval>> = Mutex::new(Vec::new());
    static BEGUN: AtomicU64 = AtomicU64::new(0);
    static MIDDLE: AtomicU64 = AtomicU64::new(0);
    static END: AtomicU64 = AtomicU64::new(0);
    fn now() -> u64 {
        // Advance the observer clock at each transition so OS scheduling
        // delays cannot turn a signal wake into a profiler timer wake.
        static TICK_NS: AtomicU64 = AtomicU64::new(1);
        TICK_NS.fetch_add(1, Ordering::Relaxed)
    }
    assert!(
        timeline::install(Observer {
            current_operator: || None,
            timestamp: now,
            operator_cost: |_| None,
            event: |e| {
                if let Event::DriverInterval(span) = e {
                    WAITS.lock().push(span);
                }
            },
        })
        .is_ok(),
        "independent process"
    );
    let pool = MorselThreadPool::for_worker(1);
    let signal = Arc::new(DriverSignal::default());
    pool.scope_quanta(2, &|_| false, &|driver, resumed, _| {
        if driver == 0 && !resumed {
            return QuantumStep::Blocked(
                true,
                DriverBlock::exchange_input(Some(DriverTicket::new(&signal, signal.generation()))),
            );
        }
        if driver == 1 {
            let _compute = timeline::enter(|| Activity::Compute {
                operator: "peer",
                instance: None,
                rows: 1,
            });
            BEGUN.store(now(), Ordering::Relaxed);
            MIDDLE.store(now(), Ordering::Relaxed);
            signal.notify();
            END.store(now(), Ordering::Relaxed);
        }
        QuantumStep::Done
    });
    let waits = WAITS.lock();
    let wait = waits
        .iter()
        .find(|s| s.driver == 0 && s.state == "exchange input")
        .unwrap();
    let queued = waits
        .iter()
        .find(|s| s.driver == 0 && s.state == "queued" && s.from_ns == wait.to_ns)
        .unwrap();
    assert!(wait.from_ns <= BEGUN.load(Ordering::Relaxed));
    assert!(MIDDLE.load(Ordering::Relaxed) <= wait.to_ns);
    assert!(wait.to_ns <= END.load(Ordering::Relaxed));
    assert!(END.load(Ordering::Relaxed) <= queued.to_ns);
    println!(
        "A exchange [{}..{}], A queued [{}..{}], B compute [{}..{}] ns",
        wait.from_ns,
        wait.to_ns,
        queued.from_ns,
        queued.to_ns,
        BEGUN.load(Ordering::Relaxed),
        END.load(Ordering::Relaxed)
    );
}

#[test]
fn suspended_parent_driver_drops_out_of_runnable_demand() {
    let pool = Arc::new(MorselThreadPool::for_worker(1));
    // Directly submitted worker scopes also own a slot, without a thread-local override.
    let parent = goose_ir::TenantTag::new("parent", 1).unwrap();
    let child = goose_ir::TenantTag::new("child", 1).unwrap();
    pool.for_tenant(&parent).scope(1, &|_| {
        pool.for_tenant(&child).scope(1, &|_| {
            let usage = pool.worker_usage();
            assert_eq!(
                usage
                    .iter()
                    .find(|d| d.tenant == "parent")
                    .unwrap()
                    .runnable,
                0
            );
            assert_eq!(
                usage.iter().find(|d| d.tenant == "child").unwrap().runnable,
                1
            );
        });
        assert_eq!(
            pool.worker_usage()
                .iter()
                .find(|d| d.tenant == "parent")
                .unwrap()
                .runnable,
            1
        );
    });
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn worker_drivers_share_the_node_pool_and_charge_thread_cpu() {
    let tag = goose_ir::TenantTag::new("stage", 4).unwrap();
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let pool = Arc::new(MorselThreadPool::for_worker(2).with_host(host)).for_tenant(&tag);
    let _node = MorselThreadPool::enter_worker(Some(pool.clone()));
    let gate = std::sync::Barrier::new(2);
    pool.scope(2, &|_| {
        assert!(Arc::ptr_eq(
            &MorselThreadPool::try_current().unwrap(),
            &pool
        ));
        assert!(
            std::thread::current()
                .name()
                .unwrap()
                .starts_with("goose-worker-")
        );
        gate.wait();
        std::thread::sleep(Duration::from_millis(40));
    });
    let usage = pool.worker_usage();
    assert_eq!(usage[0].tenant, "stage");
    assert_eq!(usage[0].runnable, 0);
    assert!(usage[0].service_ns > 0 && usage[0].service_ns < 60_000_000);
}

#[test]
fn scoped_workers_inherit_the_host_scan_budget_and_deadline() {
    let host = goose_ir::GlobalContext::isolated()
        .env("WORKER_INPUT", "worker")
        .build();
    let _context = host.enter();
    let deadline = goose_vector::QueryDeadline::after_ms(Some(30_000));
    let budget = goose_vector::ScanByteBudget::new(Some(64));
    let _deadline = deadline.enter();
    let _scope = budget.enter();
    let check = || {
        assert!(Arc::ptr_eq(&goose_ir::GlobalContext::current(), &host));
        assert_eq!(goose_vector::QueryDeadline::current(), deadline);
        goose_vector::ScanByteBudget::current().charge(1).unwrap();
    };
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let pool = MorselThreadPool::for_host(&host);
    pool.scope(8, &|_| check());
    let _pool_scope = MorselThreadPool::enter_worker(Some(pool));
    credit::run(2, |_| {
        check();
        Ok(())
    })
    .unwrap();
    assert_eq!(budget.remaining(), Some(54));
}

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use goose_exec::test_utils::ext::DriverSignalTestExt;
use goose_exec::test_utils::ext::DriverTicketTestExt;
use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_exec::test_utils::pool::*;
use parking_lot::Mutex;

#[test]
fn explicit_host_and_tenant_survive_nested_submissions() {
    let ambient = goose_ir::GlobalContext::isolated().parallelism(1).build();
    let _host = ambient.enter();
    let tenant = goose_ir::TenantTag::new("query", 275).unwrap();
    for simulated in [false, true] {
        let host = goose_ir::GlobalContext::isolated()
            .independent_runtime()
            .parallelism(2);
        let host = if simulated {
            host.simulation(goose_ir::runtime::SimRuntime::from_seed(72))
        } else {
            host
        }
        .build();
        let pool = MorselThreadPool::for_host(&host);
        assert_eq!(pool.num_workers(), 2);
        assert_eq!(pool.is_simulated(), simulated);
        let _host = host.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
        pool.for_tenant(&tenant).scope(2, &|_| {
            assert_eq!(MorselThreadPool::try_current().unwrap().tenant(), &tenant);
            MorselThreadPool::try_current().unwrap().scope(2, &|_| {});
        });
        let usage = pool.snapshot();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].tenant_id, tenant.id());
        assert_eq!(usage[0].weight, tenant.weight());
        assert_eq!(usage[0].completed_ops, 6);
    }

    // Also verify `with_host` propagates the explicit host across worker threads without
    // requiring `host.enter()` on the submitting caller thread.
    let explicit = goose_ir::GlobalContext::isolated()
        .env("POOL_EXPLICIT_HOST", "isolated-pool")
        .build();
    let bound_pool = Arc::new(MorselThreadPool::for_worker(2).with_host(explicit.clone()));
    bound_pool.for_tenant(&tenant).scope(2, &|_| {
        assert!(Arc::ptr_eq(&goose_ir::GlobalContext::current(), &explicit));
        assert_eq!(
            MorselThreadPool::current_or_for_host(&explicit).tenant(),
            &tenant
        );
    });
}

#[test]
fn single_item_maps_only_reuse_a_matching_grant() {
    let pool = Arc::new(MorselThreadPool::new(1));
    let other = MorselThreadPool::new(1);
    let a = goose_ir::TenantTag::new("a", 100).unwrap();
    let b = goose_ir::TenantTag::new("b", 300).unwrap();
    let pool = pool.for_tenant(&a);
    assert!(pool.map(0, 4, |_| 1).is_empty());
    assert!(pool.snapshot().is_empty());
    assert_eq!(pool.map(1, 4, |_| 10), [10]);
    pool.scope(1, &|_| {
        assert_eq!(pool.map(1, 4, |_| 11), [11]);
        assert_eq!(other.map(1, 4, |_| 12), [12]);
        assert_eq!(pool.for_tenant(&b).map(1, 4, |_| 13), [13]);
    });
    let usage = pool.snapshot();
    assert_eq!(
        usage
            .iter()
            .find(|r| r.tenant_id == "a")
            .unwrap()
            .completed_ops,
        2
    );
    assert_eq!(
        usage
            .iter()
            .find(|r| r.tenant_id == "b")
            .unwrap()
            .completed_ops,
        1
    );
    assert_eq!(other.snapshot()[0].completed_ops, 1);
}

#[test]
fn blocked_driver_releases_its_only_cpu_and_observes_early_or_late_notification() {
    for early in [false, true] {
        let pool = MorselThreadPool::for_worker(1);
        let signal = Arc::new(DriverSignal::default());
        let (observed, ready) = mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                pool.scope_quanta(1, &|_| None, &|_, prior, _| {
                    if let Some(prior) = prior {
                        assert_ne!(signal.generation(), prior);
                        return QuantumStep::Done;
                    }
                    let stamp = signal.generation();
                    if early {
                        signal.notify();
                    }
                    observed.send(()).unwrap();
                    QuantumStep::Blocked(
                        Some(stamp),
                        DriverBlock::exchange_input(Some(DriverTicket::new(&signal, stamp))),
                    )
                });
            });
            ready.recv_timeout(Duration::from_secs(2)).unwrap();
            // This work uses the same single CPU, so it can supply the input
            // only after the consumer has relinquished its quantum.
            pool.scope(1, &|_| {
                if !early {
                    signal.notify()
                }
            });
        });
    }
}

#[test]
fn competing_tenant_preempts_busy_drivers_and_uses_a_pool_worker() {
    use std::sync::atomic::AtomicBool;
    let pool = Arc::new(MorselThreadPool::new(1));
    let (begun, rx) = mpsc::channel();
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let pool = pool.for_tenant(&goose_ir::TenantTag::new("batch", 100).unwrap());
            pool.scope_quanta(
                2,
                &|_| {
                    begun.send(()).unwrap();
                    0usize
                },
                &|_, mut rounds, budget| {
                    while !stop.load(Ordering::Acquire) {
                        rounds += 1;
                        std::hint::spin_loop();
                        if budget.should_yield() {
                            return QuantumStep::Continue(rounds);
                        }
                    }
                    QuantumStep::Done
                },
            );
        });
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        let (tx, done) = mpsc::channel();
        let pool = pool.for_tenant(&goose_ir::TenantTag::new("interactive", 300).unwrap());
        s.spawn(move || {
            pool.scope(1, &|_| {
                assert_eq!(
                    MorselThreadPool::try_current().unwrap().tenant().weight(),
                    300
                );
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("goose-worker")
                );
            });
            tx.send(()).unwrap();
        });
        let result = done.recv_timeout(Duration::from_secs(2));
        stop.store(true, Ordering::Release);
        result.unwrap();
    });
    assert!(
        pool.snapshot()
            .iter()
            .all(|s| s.active_refs == 0 && s.total_cost > 0)
    );
}

#[test]
fn cpu_service_converges_with_many_connections_for_one_tenant() {
    use std::sync::atomic::AtomicBool;
    let pool = Arc::new(MorselThreadPool::for_worker(1));
    let (gate_tx, gate_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let finished = AtomicBool::new(false);
    // Hold the sole worker until every connection has registered. No tenant
    // can accrue service while the host is still spawning its competitors.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let pool = pool.for_tenant(&goose_ir::TenantTag::new("gate", 100).unwrap());
            let release = Mutex::new(release_rx);
            pool.scope(1, &|_| {
                gate_tx.send(()).unwrap();
                release.lock().recv().unwrap();
            });
        });
        gate_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        for i in 0..11 {
            let pool = &pool;
            let finished = &finished;
            scope.spawn(move || {
                let (id, weight) = if i == 10 {
                    ("heavy", 300)
                } else {
                    ("light", 100)
                };
                let pool = pool.for_tenant(&goose_ir::TenantTag::new(id, weight).unwrap());
                pool.scope_quanta(1, &|_| (), &|_, (), budget| {
                    while !finished.load(Ordering::Acquire) {
                        if budget.should_yield() {
                            return QuantumStep::Continue(());
                        }
                        std::hint::spin_loop();
                    }
                    QuantumStep::Done
                });
            });
        }
        let deadline = fastant::Instant::now() + Duration::from_secs(10);
        let service = || {
            let rows = pool.snapshot();
            let light = rows
                .iter()
                .find(|s| s.tenant_id == "light" && s.active_refs == 10)?;
            let heavy = rows
                .iter()
                .find(|s| s.tenant_id == "heavy" && s.active_refs == 1)?;
            Some((light.total_cost, heavy.total_cost))
        };
        while service().is_none() && fastant::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let initial = service();
        release_tx.send(()).unwrap();
        let (light, heavy) = loop {
            let amounts = service().unwrap_or_default();
            if amounts.0 >= 60_000_000 || fastant::Instant::now() >= deadline {
                break amounts;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        finished.store(true, Ordering::Release);
        assert_eq!(initial, Some((0, 0)));
        assert!(
            light >= 60_000_000 && heavy >= light * 2 && heavy <= light * 4,
            "light={light}, heavy={heavy}"
        );
    });
}

#[test]
fn effective_workers_scales_smoothly_with_work_and_caps_at_drivers() {
    assert_eq!(MorselThreadPool::effective_workers(0, 8, 16), 1);
    assert_eq!(MorselThreadPool::effective_workers(10_000, 8, 16), 1);
    assert_eq!(MorselThreadPool::effective_workers(65_536, 8, 16), 2);
    assert_eq!(MorselThreadPool::effective_workers(131_072, 8, 16), 4);
    assert_eq!(MorselThreadPool::effective_workers(1_000_000, 8, 16), 16);
    assert_eq!(MorselThreadPool::effective_workers(1_000_000, 8, 1), 1);
    // Heavier per-row work (e.g. strings/comparisons) scales up earlier.
    assert!(
        MorselThreadPool::effective_workers(32_768, 32, 16)
            > MorselThreadPool::effective_workers(32_768, 8, 16)
    );
}

#[test]
fn nested_scope_waits_for_all_tasks_before_propagating_panic() {
    let (tx, rx) = mpsc::channel();
    let caller = std::thread::spawn(move || {
        let pool = MorselThreadPool::new(2);
        let completed = AtomicUsize::new(0);
        let result = catch_unwind(AssertUnwindSafe(|| {
            pool.scope(3, &|outer| {
                pool.scope(6, &|inner| {
                    if outer == 0 && inner == 0 {
                        panic!("nested task panic");
                    }
                    completed.fetch_add(1, Ordering::Relaxed);
                });
            });
        }));
        assert!(result.is_err());
        assert_eq!(completed.load(Ordering::Relaxed), 17);
        pool.scope(7, &|_| {
            completed.fetch_add(1, Ordering::Relaxed);
        });
        tx.send(completed.load(Ordering::Relaxed)).unwrap();
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 24);
    caller.join().unwrap();
}

#[test]
fn unwinding_scope_retires_queued_drivers_and_waits_for_claims() {
    let fixture = DetachedScopeFixture::new(3, 1);
    fixture.push_ready(&[1, 2]);
    let (tx, rx) = mpsc::channel();
    let caller = {
        let fixture = fixture.clone();
        std::thread::spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(|| {
                fixture.unwind_scope_completion();
            }));
            tx.send(result.is_err()).unwrap();
        })
    };
    // Observe the scope parked on its condition variable, with only our claim left.
    let deadline = fastant::Instant::now() + Duration::from_secs(5);
    while !fixture.notify_done_cv() {
        assert!(
            fastant::Instant::now() < deadline,
            "scope never waited for its claim"
        );
        std::thread::yield_now();
    }
    assert_eq!(fixture.completion_state(), (true, 1, 1));
    assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert!(fixture.queue_state().0);
    // The in-flight claim asks to continue, but an abandoned scope retires it.
    fixture.run_claim(0, false);
    assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
    caller.join().unwrap();
    assert_eq!(fixture.completion_state(), (true, 0, 0));
    let (ready_empty, waiting_empty, active_tenants) = fixture.queue_state();
    assert!(ready_empty && waiting_empty);
    assert_eq!(active_tenants, 0);
}

#[test]
fn unwinding_claim_retires_its_driver() {
    let fixture = DetachedScopeFixture::new(2, 1);
    let result = catch_unwind(AssertUnwindSafe(|| {
        fixture.unwind_claim_settlement();
    }));
    assert!(result.is_err());
    let (_, remaining, in_flight) = fixture.completion_state();
    assert_eq!((remaining, in_flight), (1, 0));
}

#[test]
fn worker_pool_contention_attributes_driver_zero_queue_wait() {
    let pool = Arc::new(MorselThreadPool::for_worker(1));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker_pool = Arc::clone(&pool);
    let blocker = std::thread::spawn(move || {
        let release_rx = Mutex::new(release_rx);
        blocker_pool.scope(1, &|_| {
            started_tx.send(()).unwrap();
            let _ = release_rx.lock().recv();
        });
    });
    started_rx.recv().unwrap();

    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        let _ = release_tx.send(());
    });

    let attempt =
        goose_ir::task_path::Attempt::begin_for_host(goose_ir::GlobalContext::current(), || {
            static ORIGIN: std::sync::OnceLock<fastant::Instant> = std::sync::OnceLock::new();
            ORIGIN
                .get_or_init(fastant::Instant::now)
                .elapsed()
                .as_nanos() as u64
        });
    pool.scope(1, &|_| {});
    let sample = attempt.finish();
    blocker.join().unwrap();
    releaser.join().unwrap();

    assert!(
        sample.breakdown.pool_queue_wait_ns >= 10_000_000,
        "expected driver-0 pool_queue_wait_ns >= 10ms, got {}ns",
        sample.breakdown.pool_queue_wait_ns
    );
}

#[test]
fn credit_run_driver_panic_retires_credit_blocked_sibling_without_hanging() {
    use std::sync::atomic::AtomicBool;

    for ticketed in [false, true] {
        let (done_tx, done_rx) = mpsc::channel();
        let runner = std::thread::spawn(move || {
            let pool = Arc::new(MorselThreadPool::for_worker(2));
            let _node = MorselThreadPool::enter_worker(Some(Arc::clone(&pool)));
            let signal = Arc::new(DriverSignal::default());
            let (sibling_blocked_tx, sibling_blocked_rx) = mpsc::channel();
            let sibling_blocked_rx = Mutex::new(sibling_blocked_rx);
            let sibling_retired = AtomicBool::new(false);

            let outcome = catch_unwind(AssertUnwindSafe(|| {
                goose_exec::test_utils::pool::credit::run::<()>(2, |driver| {
                    if driver == 1 {
                        let mut announced = false;
                        loop {
                            let ticket =
                                ticketed.then(|| DriverTicket::new(&signal, signal.generation()));
                            if !announced {
                                announced = true;
                                sibling_blocked_tx.send(()).unwrap();
                            }
                            if let Err(err) = goose_exec::test_utils::pool::credit::checkpoint(
                                Some(DriverBlock::output_credit(ticket)),
                            ) {
                                sibling_retired.store(
                                    goose_exec::test_utils::pool::credit::retired(),
                                    Ordering::Release,
                                );
                                return Err(err);
                            }
                        }
                    }
                    sibling_blocked_rx
                        .lock()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    panic!("credit driver 0 panic");
                })
            }));
            let panic_msg = match outcome {
                Err(payload) => payload
                    .downcast_ref::<&'static str>()
                    .copied()
                    .unwrap_or("non-str panic"),
                Ok(_) => panic!("expected panic from driver 0"),
            };
            done_tx
                .send((panic_msg, sibling_retired.load(Ordering::Acquire)))
                .unwrap();
        });

        let (panic_msg, was_retired) = done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("pool::credit::run hung when driver 0 panicked while sibling waited on credit");
        runner.join().unwrap();
        assert_eq!(panic_msg, "credit driver 0 panic");
        assert!(was_retired, "credit-blocked sibling must observe retired()");
    }
}

#[test]
fn default_config_probes_host_hardware_and_local_exec_runs_on_thread_pool() {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;

    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::ScanPlanRequest;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    let expected = goose_ir::GlobalContext::builder_from_host().build();
    let config = ExecutionConfig::default();
    assert_eq!(config.num_drivers, expected.available_parallelism());
    assert_eq!(config.host_memory_bytes, expected.memory_capacity_bytes());
    assert!(
        config.host.is_none(),
        "default config should stay unbound so explicit hosts can override it"
    );

    struct PoolProbeSource {
        inner: MemoryTableSource,
        saw_pool: Arc<AtomicBool>,
        saw_pool_workers: Arc<AtomicUsize>,
    }

    impl TableSource for PoolProbeSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            self.inner.name()
        }

        fn schema(&self) -> &Schema {
            self.inner.schema()
        }

        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }

        fn plan_morsels(
            &self,
            req: ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.inner.plan_morsels(req)
        }

        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            if let Some(pool) = MorselThreadPool::try_current() {
                self.saw_pool.store(true, Ordering::Release);
                self.saw_pool_workers
                    .store(pool.num_workers(), Ordering::Release);
            }
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let schema_arc = Arc::new(schema.clone());
    let batches: Vec<RowVector> = (0..4i64)
        .map(|i| {
            let col = Vector::from_scalars(
                &DataType::Int64,
                &[
                    goose_ir::ScalarValue::Int64(i),
                    goose_ir::ScalarValue::Int64(i + 1),
                    goose_ir::ScalarValue::Int64(i + 2),
                ],
            )
            .unwrap();
            RowVector::new(Arc::clone(&schema_arc), vec![col]).unwrap()
        })
        .collect();
    let inner = MemoryTableSource::new("probe", schema.clone(), batches);
    let saw_pool = Arc::new(AtomicBool::new(false));
    let saw_pool_workers = Arc::new(AtomicUsize::new(0));
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "probe".to_owned(),
        Arc::new(PoolProbeSource {
            inner,
            saw_pool: Arc::clone(&saw_pool),
            saw_pool_workers: Arc::clone(&saw_pool_workers),
        }),
    );

    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("probe", schema),
    };
    let ctx = ExecutionContext::local(&config, &catalog);
    let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 12);
    assert!(
        saw_pool.load(Ordering::Acquire),
        "direct execute_physical_plan with ExecutionConfig::default() must bind a MorselThreadPool"
    );
    assert_eq!(
        saw_pool_workers.load(Ordering::Acquire),
        expected.available_parallelism().max(1)
    );
}

#[test]
fn dropping_morsel_thread_pools_reaps_workers_and_survives_worker_owned_drop() {
    #[cfg(target_os = "linux")]
    fn live_threads() -> usize {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|line| line.strip_prefix("Threads:"))
                    .and_then(|v| v.trim().parse().ok())
            })
            .expect("read /proc/self/status Threads")
    }

    #[cfg(target_os = "linux")]
    let before = live_threads();

    // Repeatedly create, exercise with a self-referencing node-pool scope, and drop worker pools.
    // Every worker thread must be joined on drop, and when a worker releases the last Arc<Pool>
    // via ScopeTask teardown it must neither self-deadlock on the queue mutex nor panic on join.
    for _ in 0..48 {
        let pool = Arc::new(MorselThreadPool::for_worker(2));
        let weak = Arc::downgrade(&pool);
        {
            let _scope = MorselThreadPool::enter_worker(Some(Arc::clone(&pool)));
            let hits = AtomicUsize::new(0);
            pool.scope(2, &|_| {
                hits.fetch_add(1, Ordering::Relaxed);
            });
            assert_eq!(hits.load(Ordering::Relaxed), 2);
        }
        drop(pool);
        // If a worker still held `task` briefly after `scope` returned, wait until it drops it.
        let deadline = fastant::Instant::now() + std::time::Duration::from_secs(5);
        while weak.upgrade().is_some() {
            assert!(
                fastant::Instant::now() < deadline,
                "MorselThreadPool was not released after drop"
            );
            std::thread::yield_now();
        }
    }

    #[cfg(target_os = "linux")]
    {
        // 48 pools * 2 workers = 96 spawned OS threads; without joining, dozens remain live.
        let after = live_threads();
        assert!(
            after <= before + 16,
            "expected worker threads to be reaped on drop (before={before}, after={after})"
        );
    }
}
