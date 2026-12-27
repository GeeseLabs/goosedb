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

use std::collections::HashMap;
use std::sync::Arc;

use fastant::Instant;
use goose_control::cluster::*;
use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::LogicalPlan;

#[test]
fn worker_liveness_follows_virtual_time_under_a_simulation() {
    let runtime = goose_ir::runtime::SimRuntime::from_seed(3);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let state = ClusterState::new(0);
    let worker = state
        .start_worker_registration_for_test("w".into(), "addr".into(), None, (2, 2), 7, None)
        .unwrap();
    state.finish_worker_registration_for_test(&worker).unwrap();
    assert_eq!(state.evict_stale_workers(), 0);
    assert_eq!(state.healthy_workers().len(), 1);
    runtime.advance_by(duration_ns_for_test(state.stale_timeout_for_test()) + 1);
    assert!(state.healthy_workers().is_empty());
    assert_eq!(state.evict_stale_workers(), 1);
}

#[test]
fn worker_churn_keeps_only_live_members_and_recent_retirements() {
    let runtime = goose_ir::runtime::SimRuntime::from_seed(39);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let state = ClusterState::new(0);
    let timeout = duration_ns_for_test(state.stale_timeout_for_test());
    super::pool::register(&state, "live", "stable");

    const COUNT: usize = 10_001;
    for i in 1..=COUNT {
        super::pool::register(&state, &format!("w{i:05}"), "reused-addr");
        let lease = state.lease_warm_workers_for_test();
        runtime.advance_by(timeout / 2 + 1);
        state.heartbeat("live", 0, None).unwrap();
        runtime.advance_by(timeout / 2);
        assert_eq!(state.evict_stale_workers(), 1);
        assert_eq!(
            state.list_workers().len(),
            2 + (i - 1).min(DEFAULT_MAX_RETIRED_WORKERS)
        );
        drop(lease);
        assert_eq!(state.evict_stale_workers(), 0);
        assert_eq!(
            state.list_workers().len(),
            1 + i.min(DEFAULT_MAX_RETIRED_WORKERS)
        );
        let healthy = state.healthy_workers();
        assert_eq!(healthy.len(), 1);
        assert_eq!(healthy[0].worker_id, "live");
        state.heartbeat("live", 0, None).unwrap();
    }

    let snapshot = state.snapshot("coordinator");
    assert_eq!(snapshot.metrics.healthy_workers, 1);
    assert_eq!(snapshot.workers.len(), 1 + DEFAULT_MAX_RETIRED_WORKERS);
    assert_eq!(snapshot.workers[0].worker_id, "live");
    for (i, worker) in snapshot.workers[1..].iter().enumerate() {
        let expected = COUNT - DEFAULT_MAX_RETIRED_WORKERS + 1 + i;
        assert_eq!(worker.worker_id, format!("w{expected:05}"));
        assert_eq!(worker.state, WorkerLifecycleState::Offline);
    }
}

#[test]
fn offline_workers_wait_for_both_tasks_and_maintenance_leases() {
    let state = ClusterState::new(0);
    super::pool::register(&state, "w", "addr");
    let lease = state.lease_warm_workers_for_test();
    let worker = state.heartbeat("w", 1, None).unwrap();
    assert!(state.invalidate_worker_for_test(&worker));
    assert!(state.drain_worker("w").is_err());
    drop(lease);
    let report_idle = |generation| state.heartbeat_generation_for_test("w", generation, 0, None);
    for stale in [None, Some(worker.generation.wrapping_sub(1))] {
        assert!(report_idle(stale).is_err());
        state.evict_stale_workers();
        assert_eq!(state.list_workers().len(), 1);
        assert_eq!(state.list_workers()[0].active_tasks, 1);
    }
    assert!(report_idle(Some(worker.generation)).is_err());
    state.evict_stale_workers();
    assert_eq!(state.list_workers().len(), 1);
    assert_eq!(state.list_workers()[0].state, WorkerLifecycleState::Offline);
    assert_eq!(state.list_workers()[0].active_tasks, 0);
    assert!(state.healthy_workers().is_empty());
}

#[test]
fn retired_generations_cannot_change_a_reused_worker_id() {
    let state = ClusterState::new(0);
    super::pool::register(&state, "w", "old");
    let old = state.healthy_workers().pop().unwrap();
    assert_eq!(state.evict_stale_workers_at_for_test(u64::MAX), 1);
    assert!(state.registration_snapshot_for_test("w").is_none());
    let check_fenced = || {
        assert!(
            state
                .heartbeat_generation_for_test("w", Some(old.generation), 0, None)
                .is_err()
        );
        assert!(state.finish_worker_registration_for_test(&old).is_err());
        assert!(
            state
                .drain_worker_generation_for_test("w", Some(old.generation))
                .is_err()
        );
        assert!(!state.invalidate_worker_for_test(&old));
    };
    check_fenced();
    let next = state
        .start_worker_registration_for_test("w".into(), "new".into(), None, (1, 1), 2, None)
        .unwrap();
    assert!(next.generation > old.generation);
    check_fenced();
    state.finish_worker_registration_for_test(&next).unwrap();
    assert_eq!(state.list_workers().len(), 1);
    assert_eq!(state.healthy_workers()[0].generation, next.generation);

    // Expiring the original FIFO slot must leave the newer retirement intact.
    for i in 1..DEFAULT_MAX_RETIRED_WORKERS {
        state.evict_stale_workers_at_for_test(u64::MAX);
        super::pool::register(&state, &format!("other-{i}"), "old");
    }
    state.evict_stale_workers_at_for_test(u64::MAX);
    assert_eq!(state.list_workers().len(), DEFAULT_MAX_RETIRED_WORKERS);
    assert!(state.healthy_workers().is_empty());
    assert_eq!(
        state.list_workers().last().unwrap().generation,
        next.generation
    );
}

#[test]
fn same_id_churn_with_retired_anchor_keeps_history_bounded_and_fences_old_generations() {
    let runtime = goose_ir::runtime::SimRuntime::from_seed(3901);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let state = ClusterState::new(0);
    let timeout = duration_ns_for_test(state.stale_timeout_for_test());

    // Pin one ancient retirement at the head of retirement history, then churn one reused
    // worker ID across 1,024 cycles and verify public snapshots stay bounded & fenced.
    super::pool::register(&state, "anchor-retired", "addr-anchor");
    runtime.advance_by(timeout + 1);
    assert_eq!(state.evict_stale_workers(), 1);

    let mut prev_gen = 0u64;
    for cycle in 0..(DEFAULT_MAX_RETIRED_WORKERS * 4) {
        super::pool::register(&state, "churn-id", &format!("addr-{cycle}"));
        let current = state.healthy_workers();
        assert_eq!(current.len(), 1);
        assert!(current[0].generation > prev_gen);
        if prev_gen != 0 {
            assert!(
                state
                    .heartbeat_generation_for_test("churn-id", Some(prev_gen), 0, None)
                    .is_err()
            );
        }
        prev_gen = current[0].generation;
        runtime.advance_by(timeout + 1);
        assert_eq!(state.evict_stale_workers(), 1);
        let snapshot = state.snapshot("coordinator");
        assert_eq!(snapshot.metrics.healthy_workers, 0);
        assert_eq!(snapshot.workers.len(), 2);
    }
}

#[test]
fn drain_samples_never_order_against_heartbeats_by_host_time_under_a_simulation() {
    use goose_exec::distributed::cluster::WorkerActivityObserver;
    let runtime = goose_ir::runtime::SimRuntime::from_seed(11);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let state = ClusterState::new(0);
    let worker = state
        .start_worker_registration_for_test("w".into(), "addr".into(), None, (2, 2), 7, None)
        .unwrap();
    let worker = state.finish_worker_registration_for_test(&worker).unwrap();
    let load = || state.healthy_workers()[0].active_tasks;
    state
        .heartbeat_generation_for_test("w", Some(worker.generation), 2, None)
        .unwrap();
    // However late on the host clock the sample started, it does not replace the
    // heartbeat's load.
    let late = Instant::now() + std::time::Duration::from_secs(3600);
    state.observe("addr", 7, late, 0);
    assert_eq!(load(), 2);
    runtime.advance_by(1_000);
    state
        .heartbeat_generation_for_test("w", Some(worker.generation), 0, None)
        .unwrap();
    assert_eq!(load(), 0);
    state.observe("addr", 7, late, 5);
    assert_eq!(load(), 0);
}

#[test]
fn routing_estimate_charges_projected_and_filter_columns_once_per_cte() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let schema = Schema::new(
        ["k", "v", "unused"]
            .map(|n| Field::new(n, DataType::Int64, false))
            .to_vec(),
    );
    let col_vec = Vector::from_scalars(
        &DataType::Int64,
        &(0..500).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![col_vec; 3]).unwrap();
    let source = goose_io::MemoryTableSource::new("t", schema.clone(), vec![batch]);
    let catalog = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
    // Repeated aggregates become one materialized scan before admission.
    let control = goose_control::ControlPlane::new(Default::default());
    control
        .catalog
        .register_custom_table("t", Arc::clone(&catalog["t"]));
    let aggregate = "SELECT k, SUM(v) FROM t GROUP BY k";
    let cap = control.explain_sql(aggregate).unwrap().estimated_scan_bytes;
    assert!(cap > 0);
    let repeated = format!("{aggregate} UNION ALL {aggregate}");
    let (admitted, _) = control
        .admission_plan_for_test(&repeated, &Default::default(), Some(cap), None)
        .unwrap();
    assert_eq!(admitted.prepared.bytes(), cap);
    assert!(
        control
            .admission_plan_for_test(&repeated, &Default::default(), Some(cap - 1), None)
            .is_err()
    );
    let mut spec = TableScanSpec::new("t", schema.clone());
    let size = |spec: &TableScanSpec| {
        estimate_logical_scan_bytes(&LogicalPlan::TableScan(spec.clone()), &catalog)
    };
    let full = size(&spec);
    spec.projection = Some(vec![1]);
    let projected = size(&spec);
    assert!(projected < full);
    spec.filters = vec![col("k").eq(lit(5i64))];
    let pruned = size(&spec);
    assert!(0 < pruned && pruned < projected);
    spec.projection = Some(vec![0, 1]);
    assert_eq!(size(&spec), pruned);
    let cte_ref = LogicalPlan::CteRef {
        id: 1,
        schema: spec.projected_schema(),
    };
    let dup = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            materialized: false,
            id: 1,
            plan: LogicalPlan::TableScan(spec.clone()),
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![cte_ref.clone(), cte_ref],
            schema: schema.clone(),
        }),
    };
    assert_eq!(estimate_logical_scan_bytes(&dup, &catalog), pruned);
    let independent_scopes = LogicalPlan::Union {
        inputs: vec![dup.clone(), dup],
        schema: schema.clone(),
    };
    assert_eq!(
        estimate_logical_scan_bytes(&independent_scopes, &catalog),
        2 * pruned
    );
    assert_eq!(
        goose_control::pool::split_count(&independent_scopes, &catalog, 1024),
        Some(2)
    );
    let phys_ref = PhysicalPlan::CteRef {
        id: 1,
        schema: spec.projected_schema(),
        partitioning: None,
    };
    assert_eq!(
        estimate_physical_scan_bytes(
            &PhysicalPlan::WithCtes {
                ctes: vec![goose_exec::planner::PhysicalCteDef {
                    id: 1,
                    plan: PhysicalPlan::Scan { spec },
                }],
                body: Box::new(PhysicalPlan::Union {
                    inputs: vec![phys_ref.clone(), phys_ref],
                    schema,
                }),
            },
            &catalog
        ),
        pruned
    );
}

#[test]
fn failover_counts_missing_and_previously_evicted_workers() {
    let state = ClusterState::new(1);
    let worker = goose_exec::distributed::WorkerNode::start(
        "127.0.0.1:0",
        goose_exec::ExecutionConfig::default(),
    )
    .unwrap();
    let healthy = worker.addr();
    let offline = "127.0.0.1:9000".to_owned();
    for (name, addr) in [("healthy", &healthy), ("offline", &offline)] {
        let entry = state
            .start_worker_registration_for_test(name.into(), addr.clone(), None, (1, 1), 1, None)
            .unwrap();
        let entry = state.finish_worker_registration_for_test(&entry).unwrap();
        if name == "offline" {
            assert!(state.invalidate_worker_for_test(&entry));
        }
    }

    assert_eq!(
        state.evict_unreachable_workers_for_test(std::slice::from_ref(&healthy)),
        0
    );
    assert_eq!(
        state.evict_unreachable_workers_for_test(&[
            healthy,
            "127.0.0.1:0".into(),
            offline.clone(),
            offline,
        ]),
        2
    );
    assert_eq!(state.healthy_workers()[0].worker_id, "healthy");
}

#[test]
fn heartbeats_use_the_same_liveness_rule_as_worker_listing() {
    let state = ClusterState::new(1);
    let entry = state
        .start_worker_registration_for_test(
            "worker".into(),
            "127.0.0.1:9001".into(),
            None,
            (1, 1),
            1,
            None,
        )
        .unwrap();
    state.finish_worker_registration_for_test(&entry).unwrap();
    state.drain_worker("worker").unwrap();
    let expired =
        Instant::now() + state.stale_timeout_for_test() + std::time::Duration::from_secs(1);
    let expired_ns = monotonic_now_ns_for_test()
        + duration_ns_for_test(state.stale_timeout_for_test())
        + 1_000_000_000;
    assert!(
        state
            .heartbeat_with_cache_at_for_test(
                "worker",
                Some(entry.generation),
                0,
                None,
                None,
                (expired, expired_ns),
            )
            .is_err()
    );
}

#[test]
fn replacement_of_a_draining_instance_fences_delayed_messages() {
    let state = ClusterState::new(1);
    // Two adjacent registrations share the same JavaScript Number at this magnitude.
    state.set_worker_generation_for_test(1 << 53);
    let join = |instance_id, generation| {
        state.start_worker_registration_for_test(
            "reused".into(),
            "127.0.0.1:9000".into(),
            None,
            (4, 4),
            instance_id,
            generation,
        )
    };
    let first = state
        .finish_worker_registration_for_test(&join(81, None).unwrap())
        .unwrap();
    state
        .drain_worker_generation_for_test("reused", Some(first.generation))
        .unwrap();
    assert!(join(81, Some(first.generation)).is_err());
    let next = state
        .finish_worker_registration_for_test(&join(u64::MAX, Some(first.generation)).unwrap())
        .unwrap();
    assert!(join(81, Some(first.generation)).is_err());
    assert!(
        state
            .heartbeat_generation_for_test("reused", Some(first.generation), 1, None)
            .is_err()
    );
    assert!(
        state
            .drain_worker_generation_for_test("reused", Some(first.generation))
            .is_err()
    );
    assert!(!state.invalidate_worker_for_test(&first));
    assert_eq!(state.healthy_workers()[0].generation, next.generation);
    let mut response = serde_json::to_value(state.snapshot("coordinator")).unwrap();
    let current = &response["workers"][0];
    assert_eq!(current["generation"], "9007199254740993");
    assert_eq!(current["instance_id"], u64::MAX.to_string());
    let decoded: ClusterSnapshot = serde_json::from_value(response.clone()).unwrap();
    assert_eq!(decoded.workers[0].generation, next.generation);
    assert_eq!(decoded.workers[0].instance_id, u64::MAX);
    response["workers"][0]["instance_id"] = u64::MAX.into();
    let legacy: ClusterSnapshot = serde_json::from_value(response).unwrap();
    assert_eq!(legacy.workers[0].instance_id, u64::MAX);
}

#[test]
fn drain_activity_cannot_replace_a_newer_heartbeat_or_another_instance() {
    use goose_exec::distributed::cluster::WorkerActivityObserver;
    let state = ClusterState::new(0);
    let worker = state
        .start_worker_registration_for_test("w".into(), "addr".into(), None, (2, 2), 7, None)
        .unwrap();
    state.finish_worker_registration_for_test(&worker).unwrap();
    let old = Instant::now();
    let hb_at = old + std::time::Duration::from_secs(1);
    let after_hb = hb_at + std::time::Duration::from_millis(10);
    state
        .heartbeat_with_cache_at_for_test(
            "w",
            Some(worker.generation),
            2,
            None,
            None,
            (hb_at, monotonic_now_ns_for_test() + 1_000_000_000),
        )
        .unwrap();
    let load = || state.healthy_workers()[0].active_tasks;
    state.observe("addr", 7, old, 0);
    state.observe("addr", 8, after_hb, 0);
    assert_eq!(load(), 2);
    state.observe("addr", 7, after_hb, 1);
    assert_eq!(load(), 1);
    let after_drain = Instant::now() + std::time::Duration::from_secs(2);
    state.observe("addr", 7, after_drain, 0);
    assert_eq!(load(), 0);
}

#[test]
fn a_worker_must_finish_sync_and_heartbeat_its_current_registration() {
    let state = ClusterState::new(1);
    let start = || {
        state
            .start_worker_registration_for_test(
                "w1".into(),
                "127.0.0.1:9000".into(),
                None,
                (4, 4),
                1,
                state
                    .registration_snapshot_for_test("w1")
                    .map(|entry| entry.generation),
            )
            .unwrap()
    };
    let first = start();
    assert!(state.healthy_workers().is_empty());
    state
        .heartbeat_generation_for_test("w1", Some(first.generation), 0, None)
        .unwrap();
    assert!(state.healthy_workers().is_empty());
    assert!(
        state
            .start_worker_registration_for_test(
                "w2".into(),
                first.rpc_addr.clone(),
                None,
                (1, 1),
                2,
                None
            )
            .is_err()
    );

    let first = state.finish_worker_registration_for_test(&first).unwrap();
    assert_eq!(state.healthy_workers().len(), 1);
    state.invalidate_worker_for_test(&first);
    assert!(
        state
            .heartbeat_generation_for_test("w1", Some(first.generation), 0, None)
            .is_err()
    );
    assert!(state.healthy_workers().is_empty());

    let second = start();
    assert_ne!(first.generation, second.generation);
    assert!(state.finish_worker_registration_for_test(&first).is_err());
    assert!(
        state
            .drain_worker_generation_for_test("w1", Some(first.generation))
            .is_err()
    );
    assert!(
        state
            .heartbeat_generation_for_test("w1", Some(first.generation), 0, None)
            .is_err()
    );
    state.finish_worker_registration_for_test(&second).unwrap();

    state
        .drain_worker_generation_for_test("w1", Some(second.generation))
        .unwrap();
    assert!(
        state
            .start_worker_registration_for_test(
                "w1".into(),
                second.rpc_addr.clone(),
                None,
                (1, 1),
                1,
                Some(second.generation)
            )
            .is_err()
    );
    let entry = state
        .heartbeat_generation_for_test("w1", Some(second.generation), 2, None)
        .unwrap();
    assert_eq!(entry.state, WorkerLifecycleState::Draining);
    assert_eq!(entry.active_tasks, 2);
    assert!(state.healthy_workers().is_empty());

    assert_eq!(
        state.evict_stale_workers_at_for_test(monotonic_now_ns_for_test() + 60_000_000_000),
        1
    );
    assert!(
        state
            .heartbeat_generation_for_test("w1", Some(second.generation), 0, None)
            .is_err()
    );
    assert_eq!(state.list_workers()[0].state, WorkerLifecycleState::Offline);
}

#[test]
fn drain_worker_rejects_offline_and_stale_workers_without_resurrection() {
    let runtime = goose_ir::runtime::SimRuntime::from_seed(42);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let state = ClusterState::new(0);
    let timeout_ns = duration_ns_for_test(state.stale_timeout_for_test());

    // 1. Explicitly Offline worker cannot be resurrected to Draining.
    let w1 = state
        .start_worker_registration_for_test(
            "w1".into(),
            "127.0.0.1:4101".into(),
            None,
            (2, 2),
            1,
            None,
        )
        .unwrap();
    let w1 = state.finish_worker_registration_for_test(&w1).unwrap();
    runtime.advance_by(timeout_ns + 1);
    assert_eq!(state.evict_stale_workers(), 1);
    let err = state
        .drain_worker_generation_for_test("w1", Some(w1.generation))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Conflict);
    let listed_w1 = state
        .list_workers()
        .into_iter()
        .find(|w| w.worker_id == "w1")
        .unwrap();
    assert_eq!(listed_w1.state, WorkerLifecycleState::Offline);

    // 2. Stale (timed-out, not yet evicted) worker transitions to Offline and rejects drain.
    let w2 = state
        .start_worker_registration_for_test(
            "w2".into(),
            "127.0.0.1:4102".into(),
            None,
            (2, 2),
            2,
            None,
        )
        .unwrap();
    let w2 = state.finish_worker_registration_for_test(&w2).unwrap();
    runtime.advance_by(timeout_ns + 1);
    let err = state
        .drain_worker_generation_for_test("w2", Some(w2.generation))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Conflict);
    let listed_w2 = state
        .list_workers()
        .into_iter()
        .find(|w| w.worker_id == "w2")
        .unwrap();
    assert_eq!(listed_w2.state, WorkerLifecycleState::Offline);
    assert!(state.healthy_workers().is_empty());

    // 3. Joining -> Draining and idempotent Draining -> Draining remain permitted.
    let w3 = state
        .start_worker_registration_for_test(
            "w3".into(),
            "127.0.0.1:4103".into(),
            None,
            (2, 2),
            3,
            None,
        )
        .unwrap();
    assert_eq!(w3.state, WorkerLifecycleState::Joining);
    let drained = state
        .drain_worker_generation_for_test("w3", Some(w3.generation))
        .unwrap();
    assert_eq!(drained.state, WorkerLifecycleState::Draining);
    let drained_again = state
        .drain_worker_generation_for_test("w3", Some(w3.generation))
        .unwrap();
    assert_eq!(drained_again.state, WorkerLifecycleState::Draining);
}

#[test]
fn evict_stale_workers_wakes_blocked_pool_waiters() {
    let runtime = goose_ir::runtime::SimRuntime::from_seed(19);
    let context = goose_ir::GlobalContext::isolated()
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    let cluster = Arc::new(ClusterState::new(0));
    let w1 = cluster
        .start_worker_registration_for_test(
            "w1".into(),
            "127.0.0.1:4201".into(),
            None,
            (2, 2),
            1,
            None,
        )
        .unwrap();
    cluster.finish_worker_registration_for_test(&w1).unwrap();
    let guard = cluster
        .start_pool(goose_control::PoolConfig {
            slots_per_worker: 1,
            ..Default::default()
        })
        .unwrap();
    let pool = guard.pool_for_test();
    let held = pool
        .acquire(&cluster, "holder", 1, 1, None, |_| Ok(()))
        .unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let cluster_ref = &*cluster;
        let ctx_child = context.clone();
        scope.spawn(move || {
            let _child_entered = ctx_child.enter();
            let outcome = pool
                .acquire_outcome(cluster_ref, "waiter", 1, 1, None, |_| Ok(()))
                .unwrap();
            tx.send(matches!(
                outcome,
                goose_control::pool::AcquireOutcome::NoWorkers
            ))
            .unwrap();
        });
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while pool.metrics().queued != 1 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        runtime.advance_by(duration_ns_for_test(cluster.stale_timeout_for_test()) + 1);
        assert_eq!(cluster.evict_stale_workers(), 1);
        assert!(
            rx.recv_timeout(std::time::Duration::from_secs(2))
                .expect("evict_stale_workers must wake blocked pool waiter")
        );
    });
    drop(held);
}
