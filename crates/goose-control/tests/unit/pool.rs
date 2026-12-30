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

use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;
use goose_control::ClusterState;
use goose_control::PoolConfig;
use goose_control::pool::*;
use goose_control::routing::WorkerDemand;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
#[test]
fn capacity_bounds_and_retry_guardrails() {
    let c = PoolConfig::default();
    assert_eq!(c.needed(true, (64 << 20) - 1, None), 0);
    assert_eq!(c.needed(true, 64 << 20, None), 1);
    assert_eq!(c.needed(false, u64::MAX, None), 0);
    assert_eq!(c.needed(true, (256 << 20) + 1, None), 2);
    assert_eq!(c.needed(true, u64::MAX, Some(3)), 3);
    {
        let code = ErrorCode::MemoryLimitExceeded;
        assert_eq!(c.retry(true, 3, 8, code), Some(6));
        assert_eq!(c.retry(true, 7, 8, code), Some(8));
        assert_eq!(c.retry(false, 3, 8, code), None);
        assert_eq!(c.retry(true, 8, 8, code), None);
        assert_eq!(c.retry(true, 0, 8, code), None);
    }
    for code in [
        ErrorCode::Transport,
        ErrorCode::InvalidSql,
        ErrorCode::DataCorruption,
        ErrorCode::Cancelled,
        ErrorCode::Timeout,
        ErrorCode::Internal,
    ] {
        assert_eq!(c.retry(true, 1, 4, code), None);
    }
    assert_eq!(
        PoolConfig {
            oom_retry_enabled: false,
            ..c
        }
        .retry(true, 1, 4, ErrorCode::MemoryLimitExceeded),
        None
    );
}
pub(super) fn register(c: &ClusterState, id: &str, addr: &str) {
    let w = c
        .start_worker_registration_for_test(
            id.into(),
            addr.into(),
            None,
            (1, 1),
            1,
            c.registration_snapshot_for_test(id)
                .map(|entry| entry.generation),
        )
        .unwrap();
    c.finish_worker_registration_for_test(&w).unwrap();
}

#[test]
fn saturated_queue_admits_shortest_first_and_aged_jobs_take_priority() {
    let c = Arc::new(ClusterState::new(0));
    register(&c, "worker", "addr");
    let cfg = PoolConfig {
        slots_per_worker: 1,
        ..Default::default()
    };
    let guard = c.start_pool(cfg).unwrap();
    let p = guard.pool_for_test();
    let held = p.acquire(&c, "job_1", 1, 1, None, |_| Ok(())).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for (id, bytes) in [(2, 900), (3, 10)] {
            let tx = tx.clone();
            let cluster = &*c;
            scope.spawn(move || {
                let _lease = p
                    .acquire(cluster, &id.to_string(), 1, bytes, None, |_| Ok(()))
                    .unwrap();
                tx.send(id).unwrap();
            });
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while p.metrics().queued != 2 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        drop(held);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 3);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
    });
    let t0 = goose_control::cluster::monotonic_now_ns_for_test();
    let t1 = t0 + 31_000_000_000;
    let aged = Waiting {
        tenant: Default::default(),
        bytes: 900,
        since_ns: t0,
    };
    let fresh = Waiting {
        tenant: Default::default(),
        bytes: 10,
        since_ns: t1,
    };
    assert!(aged.priority_at(t1) < fresh.priority_at(t1));
}
#[test]
fn pending_requests_age_across_tenant_weights() {
    let cluster = Arc::new(ClusterState::new(0));
    let guard = cluster.start_pool(PoolConfig::default()).unwrap();
    let pool = guard.pool_for_test();
    let a = goose_ir::TenantTag::new("bulk", 100).unwrap();
    let b = goose_ir::TenantTag::new("priority", 300).unwrap();
    let mut state = pool.state.lock();
    let now = goose_control::cluster::monotonic_now_ns_for_test();
    for (id, tag, bytes) in [
        (21, a.clone(), 1),
        (22, b.clone(), 500),
        (23, b.clone(), 50),
    ] {
        state.clock.activate(&tag);
        state.pending.insert(
            id.to_string(),
            Waiting {
                tenant: tag,
                bytes,
                since_ns: now,
            },
        );
    }
    state.clock.charge(&a, 1000);
    let later = now + 31_000_000_000;
    assert_eq!(state.head_at(now), Some("23"));
    for id in [22, 23] {
        state.pending.get_mut(&id.to_string()).unwrap().since_ns = later;
    }
    assert_eq!(state.head_at(later), Some("21"));
    for id in [21, 22, 23] {
        let w = state.pending.remove(&id.to_string()).unwrap();
        state.clock.deactivate(&w.tenant);
    }
    drop(state);
}

#[test]
fn panicking_admission_callback_releases_queue_and_tenant_reference() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w1", "addr");
    let cfg = PoolConfig {
        slots_per_worker: 1,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    let held = pool
        .acquire(&cluster, "job_hold", 1, 20, None, |_| Ok(()))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = pool.acquire(&cluster, "job_101", 1, 20, None, |_| {
            panic!("status failed")
        });
    }));
    assert!(result.is_err());
    let s = pool.state.lock();
    assert!(s.pending.is_empty());
    drop(s);
    drop(held);
    let s = pool.state.lock();
    assert_eq!(s.clock.active_tenants(), 0);
    drop(s);
    assert_eq!(
        pool.acquire(&cluster, "job_102", 1, 20, None, |_| Ok(()))
            .unwrap()
            .addrs,
        ["addr"]
    );
}

#[test]
fn warm_publication_uses_idle_splits_across_static_workers() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        scale_out_threshold_bytes: 0,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    for i in 0..4 {
        register(&cluster, &format!("w{i}"), &format!("addr{i}"));
    }
    let demand = WorkerDemand::new(1, 40 << 20, Some(3), 1, 1);
    let WarmAdmission::Published(first) =
        pool.try_publish_warm(&cluster, "job_1", &demand, 1, false)
    else {
        panic!("expected warm workers");
    };
    assert_eq!(first.addrs.len(), 3);
    let WarmAdmission::Published(second) =
        pool.try_publish_warm(&cluster, "job_2", &demand, 1, false)
    else {
        panic!("expected remaining worker");
    };
    assert_eq!(second.addrs.len(), 1);
    assert!(!first.addrs.contains(&second.addrs[0]));
    drop((first, second));
    assert!(
        pool.tenant_slots()
            .iter()
            .all(|(row, queued, leased)| row.active_refs == 0 && *queued == 0 && *leased == 0)
    );
    assert_eq!(
        pool.preview_width(&cluster, &WorkerDemand::new(1, 40 << 20, None, 1, 1)),
        1
    );
    assert_eq!(
        pool.preview_width(&cluster, &WorkerDemand::new(1, 15 << 20, Some(10), 1, 1)),
        1
    );
}

#[test]
fn static_pool_caps_grant_to_registered_healthy_workers() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        scale_out_threshold_bytes: 0,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    register(&cluster, "w1", "addr1");
    let demand = WorkerDemand::new(3, 160 << 20, Some(8), 8, 1);
    assert_eq!(pool.preview_width(&cluster, &demand), 1);
    let WarmAdmission::Published(lease) =
        pool.try_publish_warm(&cluster, "job_1", &demand, 3, false)
    else {
        panic!("one healthy worker should be leased immediately");
    };
    assert_eq!(lease.addrs, ["addr1"]);
    drop(lease);
    assert!(matches!(
        pool.try_publish_warm(&cluster, "job_2", &demand, 3, true),
        WarmAdmission::Unavailable
    ));
}

#[test]
fn auto_warm_routing_prices_barriers_at_the_admitted_capacity() {
    let cluster = Arc::new(ClusterState::new(0));
    let mut cfg = PoolConfig::default();
    for i in 0..4 {
        register(&cluster, &format!("w{i}"), &format!("addr{i}"));
    }
    let mut workers = cluster.healthy_workers();
    for w in &mut workers {
        w.cpu_cores = 2;
    }
    for local in [4, 8] {
        let width = |bytes, barriers| {
            WorkerDemand::new(1, bytes, Some(8), local, barriers).warm_width(&cfg, &workers, 4, 1)
        };
        assert_eq!(width(96 << 20, 1), 4);
        assert_eq!(width(96 << 20, 4), 0);
        assert_eq!(width(8 << 20, 0), 0);
    }
    // At a forced threshold, an order requiring the whole scan to be
    // gathered still pays inter-worker transfer. A plain scan does not.
    struct ScanStats;
    impl goose_ir::StatisticsProvider for ScanStats {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            Some(goose_ir::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: 8 << 20,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }
        fn column_stats(&self, _: &str, _: &str) -> Option<goose_ir::ColumnStatistics> {
            None
        }
    }
    let field = goose_ir::Field::new("v", goose_ir::DataType::Int64, false);
    let scan = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
        "t",
        goose_ir::Schema::new(vec![field.clone()]),
    ));
    let sorted = LogicalPlan::Sort {
        input: Box::new(scan.clone()),
        exprs: vec![goose_ir::SortExpr::new(
            goose_ir::col_ref(&field),
            true,
            false,
        )],
    };
    cfg.scale_out_threshold_bytes = 0;
    for (plan, width) in [(&scan, 4), (&sorted, 1)] {
        let mut demand = WorkerDemand::new(1, 64 << 20, Some(8), 4, 1);
        demand.fanout = goose_exec::planner::FanoutEstimate::new(
            plan,
            &Default::default(),
            Some(&ScanStats),
            &goose_exec::ExecutionConfig::default(),
        );
        assert_eq!(demand.warm_width(&cfg, &workers, 4, 1), width);
    }
    // The pool's forced threshold is inclusive, also for a weaker warm worker.
    cfg.scale_out_threshold_bytes = 1;
    assert_eq!(cfg.needed(true, 1, Some(1)), 1);
    assert_eq!(
        WorkerDemand::new(1, 1, Some(1), 8, 4).warm_width(&cfg, &workers, 1, 1),
        1
    );
}

#[test]
fn optional_fanout_prices_sql_join_spellings_equally() {
    struct Rows;
    impl goose_ir::StatisticsProvider for Rows {
        fn table_stats(&self, name: &str) -> Option<goose_ir::TableStatistics> {
            let n = match name {
                "a" => 1000,
                "b" => 100,
                "f" => 1_000_000,
                _ => return None,
            };
            Some(goose_ir::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: n,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }
    }
    let mut ctx = goose_dataframe::SessionContext::new();
    for (name, cols) in [
        ("a", vec!["ak"]),
        ("b", vec!["bk"]),
        ("f", vec!["af", "bf"]),
    ] {
        ctx.register_memory(
            name,
            goose_ir::Schema::new(
                cols.iter()
                    .map(|k| goose_ir::Field::new(*k, goose_ir::DataType::Int64, false))
                    .collect(),
            ),
            vec![],
        );
    }
    let normalized = |sql| {
        let bound = ctx.query_logical_plan(sql).unwrap();
        bound
            .try_map_plan(|plan| {
                ctx.optimizer()
                    .optimize_pre_routing(plan, Some(&Rows), false)
                    .map(|result| result.plan)
            })
            .unwrap()
    };
    let price = |plan: &LogicalPlan| {
        goose_exec::planner::FanoutEstimate::new(
            plan,
            &Default::default(),
            Some(&Rows),
            ctx.config(),
        )
    };
    let movement = |sql| {
        let plan = normalized(sql);
        let witness = goose_optimizer::rules::JoinReorder::admission_shape(&plan, &Rows);
        price(witness.as_ref().unwrap_or(&plan))
    };
    let crossed = "SELECT af FROM a, b, f WHERE af = ak AND bf = bk";
    let connected = "SELECT af FROM f JOIN b ON bf = bk JOIN a ON af = ak";
    for workers in [2, 4] {
        let cost =
            |f: goose_exec::planner::FanoutEstimate| f.transfer_cost(workers, 2, 2 * workers);
        assert_eq!(cost(movement(crossed)), cost(movement(connected)));
        assert!(cost(movement(crossed)) < cost(price(&normalized(crossed))));
    }
    let outer = normalized("SELECT af FROM f LEFT JOIN b ON bf = bk JOIN a ON af = ak");
    assert!(goose_optimizer::rules::JoinReorder::admission_shape(&outer, &Rows).is_none());
}

#[test]
fn spare_slot_is_available_when_lower_runtime_lease_already_holds_worker() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        slots_per_worker: 2,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    register(&cluster, "w1", "addr1");
    let heavy = goose_ir::TenantTag::new("heavy", 300).unwrap();
    let light = goose_ir::TenantTag::new("light", 100).unwrap();
    let acquire = |tenant, id| {
        let outcome = guard
            .pool_for_test()
            .acquire_outcome_with_demand(
                tenant,
                &cluster,
                id,
                goose_control::pool::PoolAcquireRequest {
                    need: 1,
                    bytes: 1,
                    affinity_keys: &[],
                    estimated_memory_bytes: 0,
                },
                None,
                |_| Ok(()),
            )
            .unwrap();
        let goose_control::pool::AcquireOutcome::Leased(lease) = outcome else {
            panic!("expected a lease")
        };
        lease
    };
    // Historical service puts light ahead of heavy on the fair clock.
    drop(acquire(light.clone(), "job_1"));
    let lease_heavy = acquire(heavy, "job_2");
    let lease_light = acquire(light, "job_3");
    assert_eq!(lease_heavy.addrs, ["addr1"]);
    assert_eq!(lease_light.addrs, ["addr1"]);
    let slots = guard.pool_for_test().tenant_slots();
    for id in ["heavy", "light"] {
        assert!(
            slots
                .iter()
                .any(|(row, _, leased)| row.tenant_id == id && *leased == 1)
        );
    }
}

#[test]
fn slot_multiplexed_static_pool_queues_when_saturated_and_wakes_on_release() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w1", "127.0.0.1:9001");
    let cfg = PoolConfig {
        slots_per_worker: 4,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let p = guard.pool_for_test();

    // 4 concurrent queries needing 1 worker share 1 healthy worker.
    let l1 = p
        .acquire(&cluster, "job_1", 1, 10, None, |_| Ok(()))
        .unwrap();
    let l2 = p
        .acquire(&cluster, "job_2", 1, 10, None, |_| Ok(()))
        .unwrap();
    let l3 = p
        .acquire(&cluster, "job_3", 1, 10, None, |_| Ok(()))
        .unwrap();
    let l4 = p
        .acquire(&cluster, "job_4", 1, 10, None, |_| Ok(()))
        .unwrap();
    assert_eq!(l1.addrs, vec!["127.0.0.1:9001"]);
    assert_eq!(l4.addrs, vec!["127.0.0.1:9001"]);
    assert_eq!(cluster.cluster_metrics().queued_jobs, 0);

    // 5th concurrent query queues until a slot frees, then acquires immediately.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let c_ref = &*cluster;
        scope.spawn(move || {
            let outcome = p
                .acquire_outcome(c_ref, "job_5", 1, 10, None, |_| Ok(()))
                .unwrap();
            tx.send(matches!(outcome, AcquireOutcome::Leased(_)))
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while cluster.cluster_metrics().queued_jobs != 1 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(l4);
        assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
    });
    drop((l1, l2, l3));
}

#[test]
fn auto_slots_per_worker_scales_from_hardware_resources() {
    // 1-vCPU / 512 MiB container -> 1 slot.
    assert_eq!(PoolConfig::derive_worker_slots(1, Some(512 << 20), 0), 1);
    // 4-vCPU / 4 GiB worker -> 2 slots (4 / 2 = 2).
    assert_eq!(PoolConfig::derive_worker_slots(4, Some(4 << 30), 0), 2);
    // 8-vCPU / 16 GiB worker -> 4 slots.
    assert_eq!(PoolConfig::derive_worker_slots(8, Some(16 << 30), 0), 4);
    // 32-vCPU / 64 GiB worker -> 16 slots.
    assert_eq!(PoolConfig::derive_worker_slots(32, Some(64 << 30), 0), 16);
    // 64-vCPU / 128 GiB worker -> 32 slots.
    assert_eq!(PoolConfig::derive_worker_slots(64, Some(128 << 30), 0), 32);
    // 192-vCPU / 512 GiB worker -> capped at 64 slots.
    assert_eq!(PoolConfig::derive_worker_slots(192, Some(512 << 30), 0), 64);
    // Tight memory caps CPU-derived slots: 32-vCPU with only 512 MiB -> 2 slots.
    assert_eq!(PoolConfig::derive_worker_slots(32, Some(512 << 20), 0), 2);
    // Explicit worker advertisement overrides hardware derivation.
    assert_eq!(PoolConfig::derive_worker_slots(32, Some(64 << 30), 6), 6);
}

#[test]
fn static_pool_zero_wait_local_partial_queue_and_drain() {
    use goose_control::JobState;

    // 1. 0-worker static pool returns NoWorkers immediately (0ms).
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        slots_per_worker: 1,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let p = guard.pool_for_test();

    let t0 = Instant::now();
    let mut states = Vec::new();
    let outcome = p
        .acquire_outcome(&cluster, "cold_big", 32, 100 << 30, None, |st| {
            states.push(st);
            Ok(())
        })
        .unwrap();
    assert!(matches!(outcome, AcquireOutcome::NoWorkers));
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "0-worker static pool must return immediately, waited {:?}",
        t0.elapsed()
    );
    assert!(states.is_empty());

    // 2. With 4 idle workers and need=32, immediately leases all 4 (0ms).
    for i in 1..=4 {
        register(&cluster, &format!("w{i}"), &format!("127.0.0.1:910{i}"));
    }
    let t1 = Instant::now();
    let partial_lease = match p
        .acquire_outcome(&cluster, "static_4w", 32, 100 << 30, None, |_| Ok(()))
        .unwrap()
    {
        AcquireOutcome::Leased(l) => l,
        AcquireOutcome::NoWorkers => panic!("expected immediate lease of 4 idle workers"),
    };
    assert_eq!(partial_lease.addrs.len(), 4);
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "static pool must lease immediately, waited {:?}",
        t1.elapsed()
    );

    // 3. While all 4 workers are busy, a waiting query stays Queued and acquires once released.
    let (tx, rx) = std::sync::mpsc::channel();
    let (q_tx, q_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let c_ref = &*cluster;
        scope.spawn(move || {
            let mut saw_queued = false;
            let res = p
                .acquire_outcome(c_ref, "queued_5th", 1, 100 << 30, None, |st| {
                    if st == JobState::Queued && !saw_queued {
                        saw_queued = true;
                        let _ = q_tx.send(());
                    }
                    Ok(())
                })
                .unwrap();
            tx.send(matches!(res, AcquireOutcome::Leased(_))).unwrap();
        });
        q_rx.recv_timeout(Duration::from_secs(2))
            .expect("busy static pool must transition waiter to Queued");
        assert!(rx.recv_timeout(Duration::from_millis(250)).is_err());
        drop(partial_lease);
        assert!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            "queued job must acquire freed worker once active lease drops"
        );
    });

    // 4. Boundary: when all workers drain down to healthy==0, admission exits immediately (0ms).
    for i in 1..=4 {
        cluster.drain_worker(&format!("w{i}")).unwrap();
    }
    assert_eq!(cluster.healthy_workers().len(), 0);
    let t2 = Instant::now();
    let drained_outcome = p
        .acquire_outcome(&cluster, "after_drain", 4, 100 << 30, None, |_| Ok(()))
        .unwrap();
    assert!(matches!(drained_outcome, AcquireOutcome::NoWorkers));
    assert!(
        t2.elapsed() < Duration::from_secs(1),
        "drained static pool must return immediately, waited {:?}",
        t2.elapsed()
    );
}

#[test]
fn wfq_targeted_wakeup_orders_many_waiters_deterministically() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w1", "127.0.0.1:9101");
    let cfg = PoolConfig {
        slots_per_worker: 1,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    let blocker = pool
        .acquire(&cluster, "blocker", 1, 1, None, |_| Ok(()))
        .unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    let sizes = [500u64, 100, 400, 50, 300, 200, 25, 600];
    std::thread::scope(|scope| {
        for (idx, &bytes) in sizes.iter().enumerate() {
            let tx = tx.clone();
            let c_ref = &*cluster;
            scope.spawn(move || {
                let id = format!("q_{idx:02}");
                let _lease = pool
                    .acquire(c_ref, &id, 1, bytes, None, |_| Ok(()))
                    .unwrap();
                tx.send(bytes).unwrap();
            });
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while pool.metrics().queued != sizes.len() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        drop(blocker);
        let mut admitted = Vec::with_capacity(sizes.len());
        for _ in 0..sizes.len() {
            admitted.push(rx.recv_timeout(Duration::from_secs(5)).unwrap());
        }
        let mut expected = sizes.to_vec();
        expected.sort_unstable();
        assert_eq!(admitted, expected);
    });
}

#[test]
fn draining_worker_leases_do_not_reduce_healthy_worker_slot_room() {
    let cluster = Arc::new(ClusterState::new(0));
    let w1 = cluster
        .start_worker_registration_for_test(
            "w1".into(),
            "127.0.0.1:9201".into(),
            None,
            (2, 2),
            1,
            None,
        )
        .unwrap();
    let w1 = cluster.finish_worker_registration_for_test(&w1).unwrap();
    let cfg = PoolConfig {
        slots_per_worker: 2,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();

    // Hold both slots on w1 before w2 joins.
    let lease_a = pool
        .acquire(&cluster, "job_a", 1, 1, None, |_| Ok(()))
        .unwrap();
    let lease_b = pool
        .acquire(&cluster, "job_b", 1, 1, None, |_| Ok(()))
        .unwrap();
    assert_eq!(lease_a.addrs, ["127.0.0.1:9201"]);
    assert_eq!(lease_b.addrs, ["127.0.0.1:9201"]);

    // Register healthy w2 (2 slots) and drain w1 (which still holds 2 active leases).
    register(&cluster, "w2", "127.0.0.1:9202");
    cluster
        .drain_worker_generation_for_test("w1", Some(w1.generation))
        .unwrap();

    // try_publish_warm must compute room strictly across healthy workers (w2 = 2),
    // not subtract draining w1's 2 leased slots.
    let demand = WorkerDemand::new(1, 256 << 20, Some(4), 1, 1);
    let warm = pool.try_publish_warm(&cluster, "job_warm", &demand, 1, false);
    let warm_lease = match warm {
        WarmAdmission::Published(lease) => lease,
        WarmAdmission::Unavailable => {
            panic!("draining worker leases must not block warm admission on healthy worker w2")
        }
        WarmAdmission::Local => panic!("expected warm distributed lease on healthy worker w2"),
    };
    assert_eq!(warm_lease.addrs, ["127.0.0.1:9202"]);
    drop(warm_lease);

    // acquire_outcome_with_demand must likewise admit immediately onto healthy w2.
    let outcome = pool
        .acquire_outcome(&cluster, "job_c", 1, 1, None, |_| Ok(()))
        .unwrap();
    let lease_c = match outcome {
        AcquireOutcome::Leased(lease) => lease,
        AcquireOutcome::NoWorkers => panic!("expected lease on healthy worker w2"),
    };
    assert_eq!(lease_c.addrs, ["127.0.0.1:9202"]);
    drop((lease_c, lease_b, lease_a));
}
