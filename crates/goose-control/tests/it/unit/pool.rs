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
use goose_control::ManualProvisioner;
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
    assert_eq!(
        c.needed(true, u64::MAX, None),
        goose_control::cluster::DEFAULT_MAX_WORKERS
    );
    assert_eq!(c.needed(true, u64::MAX, Some(3)), 3);
    {
        let code = ErrorCode::MemoryLimitExceeded;
        assert_eq!(c.retry(true, 3, code), Some(6));
        assert_eq!(
            c.retry(true, goose_control::cluster::DEFAULT_MAX_WORKERS - 1, code),
            Some(goose_control::cluster::DEFAULT_MAX_WORKERS)
        );
        assert_eq!(c.retry(false, 3, code), None);
        assert_eq!(
            c.retry(true, goose_control::cluster::DEFAULT_MAX_WORKERS, code),
            None
        );
        assert_eq!(c.retry(true, 0, code), None);
    }
    for code in [
        ErrorCode::Transport,
        ErrorCode::InvalidSql,
        ErrorCode::DataCorruption,
        ErrorCode::Cancelled,
        ErrorCode::Timeout,
        ErrorCode::Internal,
    ] {
        assert_eq!(c.retry(true, 1, code), None);
    }
    assert_eq!(
        PoolConfig {
            oom_retry_enabled: false,
            ..c
        }
        .retry(true, 1, ErrorCode::MemoryLimitExceeded),
        None
    );
}
fn register(c: &ClusterState, id: &str, addr: &str) {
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
fn provisioning_plan_retains_draining_workers_until_all_leases_and_tasks_finish() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w", "addr");
    let guard = cluster
        .start_pool(
            PoolConfig::default(),
            "local".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();
    let pool = guard.pool_for_test();
    let plan = || pool.provisioning_plan(&cluster, "site").unwrap();
    let initial = plan();
    assert_eq!(initial.desired_workers, 1);
    assert!(!initial.workers[0].releasable);
    let maintenance = cluster.lease_warm_workers_for_test();
    let lease = pool
        .acquire(&cluster, "job_1", 1, 1, None, |_| Ok(()))
        .unwrap();
    cluster.drain_worker("w").unwrap();
    assert!(!plan().workers[0].releasable);
    drop(maintenance);
    assert!(!plan().workers[0].releasable);
    cluster.heartbeat("w", 1, None).unwrap();
    drop(lease);
    assert!(!plan().workers[0].releasable);
    cluster.heartbeat("w", 0, None).unwrap();
    let drained = plan();
    assert_eq!(drained.desired_workers, 0);
    assert!(drained.workers[0].releasable);
    assert_eq!(drained.workers[0].generation, initial.workers[0].generation);
    cluster.set_reconcile_enabled(false);
    assert!(pool.provisioning_plan(&cluster, "site").is_none());
}

#[test]
fn provisioning_plan_protects_maintenance_without_a_query_lease() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "worker", "addr");
    let guard = cluster
        .start_pool(
            PoolConfig::default(),
            "local".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();
    let lease = cluster.lease_warm_workers_for_test();
    cluster.drain_worker("worker").unwrap();
    let plan = || {
        guard
            .pool_for_test()
            .provisioning_plan(&cluster, "site")
            .unwrap()
    };
    assert!(!plan().workers[0].releasable);
    drop(lease);
    assert!(plan().workers[0].releasable);
}
#[test]
fn saturated_queue_admits_shortest_first_and_aged_jobs_take_priority() {
    let c = Arc::new(ClusterState::new(0));
    register(&c, "worker", "addr");
    let cfg = PoolConfig {
        max_workers: 1,
        slots_per_worker: 1,
        ..Default::default()
    };
    let guard = c
        .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
        .unwrap();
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
        while p.metrics_for(&c, &c.list_workers()).queued != 2 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        drop(held);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 3);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
    });
    let t0 = Instant::now();
    let t1 = t0 + Duration::from_secs(31);
    let aged = Waiting {
        tenant: Default::default(),
        need: 1,
        bytes: 900,
        since: t0,
    };
    let fresh = Waiting {
        tenant: Default::default(),
        need: 1,
        bytes: 10,
        since: t1,
    };
    assert!(aged.priority_at(t1) < fresh.priority_at(t1));
}
#[test]
fn pending_requests_age_across_tenant_weights() {
    let cluster = Arc::new(ClusterState::new(0));
    let guard = cluster
        .start_pool(
            PoolConfig::default(),
            "local".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();
    let pool = guard.pool_for_test();
    let a = goose_ir::TenantTag::new("bulk", 100).unwrap();
    let b = goose_ir::TenantTag::new("priority", 300).unwrap();
    let mut state = pool.state.lock();
    let now = Instant::now();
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
                need: 1,
                bytes,
                since: now,
            },
        );
    }
    state.clock.charge(&a, 1000);
    let later = now + Duration::from_secs(31);
    assert_eq!(state.head_at(now), Some("23"));
    for id in [22, 23] {
        state.pending.get_mut(&id.to_string()).unwrap().since = later;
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
    let guard = cluster
        .start_pool(
            PoolConfig::default(),
            "local".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();
    let pool = guard.pool_for_test();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = pool.acquire(&cluster, "job_101", 1, 20, None, |_| {
            panic!("status failed")
        });
    }));
    assert!(result.is_err());
    let s = pool.state.lock();
    assert!(s.pending.is_empty() && s.provisioning.is_empty());
    assert_eq!(s.clock.active_tenants(), 0);
    drop(s);
    register(&cluster, "w1", "addr");
    assert_eq!(
        pool.acquire(&cluster, "job_102", 1, 20, None, |_| Ok(()))
            .unwrap()
            .addrs,
        ["addr"]
    );
}

#[test]
fn warm_publication_uses_idle_splits_without_raising_provisioning_demand() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        max_workers: 4,
        scale_out_threshold_bytes: 0,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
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
    assert_eq!(pool.state.lock().demand(&pool.cfg), 1);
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
    assert_eq!(pool.state.lock().demand(&pool.cfg), 0);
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
fn warm_first_attempt_can_start_while_the_provisioner_fills_the_pool() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        max_workers: 4,
        scale_out_threshold_bytes: 0,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    let pool = guard.pool_for_test();
    register(&cluster, "w1", "addr1");
    let demand = WorkerDemand::new(3, 160 << 20, Some(8), 8, 1);
    assert_eq!(pool.preview_width(&cluster, &demand), 1);
    let WarmAdmission::Published(lease) =
        pool.try_publish_warm(&cluster, "job_1", &demand, 3, false)
    else {
        panic!("one warm worker should start the first attempt");
    };
    assert_eq!(lease.addrs, ["addr1"]);
    assert_eq!(pool.state.lock().demand(&pool.cfg), 3);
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
        max_workers: 2,
        slots_per_worker: 2,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    register(&cluster, "w1", "addr1");
    let heavy = goose_ir::TenantTag::new("heavy", 300).unwrap();
    let light = goose_ir::TenantTag::new("light", 100).unwrap();
    {
        let _tag = light.enter();
        // Historical service puts light ahead of heavy on the fair clock.
        drop(
            guard
                .pool_for_test()
                .acquire(&cluster, "job_1", 1, 1, None, |_| Ok(()))
                .unwrap(),
        );
    }
    let lease_heavy = {
        let _tag = heavy.enter();
        guard
            .pool_for_test()
            .acquire(&cluster, "job_2", 1, 1, None, |_| Ok(()))
            .unwrap()
    };
    let _tag = light.enter();
    let lease_light = guard
        .pool_for_test()
        .acquire(&cluster, "job_3", 1, 1, None, |_| Ok(()))
        .unwrap();
    assert_eq!(lease_heavy.addrs, ["addr1"]);
    assert_eq!(lease_light.addrs, ["addr1"]);
}

#[test]
fn grace_allows_partial_capacity_and_timeout_cleans_up_demand() {
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        max_workers: 2,
        provision_grace_secs: 0,
        provision_timeout_secs: 0,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
        .unwrap();
    assert_eq!(
        guard
            .pool_for_test()
            .acquire(&cluster, "job_1", 2, 10, None, |_| Ok(()))
            .err()
            .unwrap()
            .message,
        "Worker provisioning timed out"
    );
    assert_eq!(cluster.autoscaler_metrics().desired_workers, 0);
    register(&cluster, "only", "addr");
    let lease = guard
        .pool_for_test()
        .acquire(&cluster, "job_2", 2, 10, None, |_| Ok(()))
        .unwrap();
    assert_eq!(lease.addrs, vec!["addr"]);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_retries_and_sends_exact_lifo_ids_and_warm_minimum() {
    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/pool", listener.local_addr().unwrap());
    let c = Arc::new(ClusterState::new(0));
    for (id, addr) in [("old", "a"), ("middle", "b"), ("new", "c")] {
        register(&c, id, addr);
    }
    let cfg = PoolConfig {
        min_workers: 1,
        max_workers: 3,
        idle_ttl_secs: 0,
        ..Default::default()
    };
    let _guard = c
        .start_pool(
            cfg,
            "http://coordinator".into(),
            Box::new(goose_control::WebhookProvisioner::new(url)),
        )
        .unwrap();
    for code in [503, 200] {
        let (mut sock, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut r = BufReader::new(&mut sock);
        let mut line = String::new();
        r.read_line(&mut line).await.unwrap();
        assert_eq!(line, "POST /pool HTTP/1.1\r\n");
        let mut len = 0;
        loop {
            line.clear();
            r.read_line(&mut line).await.unwrap();
            if line == "\r\n" {
                break;
            }
            if let Some((_, v)) = line.to_ascii_lowercase().split_once("content-length:") {
                len = v.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; len];
        r.read_exact(&mut body).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["desired_workers"], serde_json::json!(1));
        assert_eq!(payload["min_workers"], serde_json::json!(1));
        assert_eq!(payload["max_workers"], serde_json::json!(3));
        assert_eq!(
            payload["coordinator_http_url"],
            serde_json::json!("http://coordinator")
        );
        let workers = payload["workers"].as_array().unwrap();
        let releasable: Vec<&str> = workers
            .iter()
            .filter(|w| w["releasable"] == serde_json::json!(true))
            .map(|w| w["worker_id"].as_str().unwrap())
            .collect();
        assert_eq!(releasable, vec!["middle", "new"]);
        let healthy: Vec<&str> = workers
            .iter()
            .filter(|w| w["state"] == serde_json::json!("Healthy"))
            .map(|w| w["worker_id"].as_str().unwrap())
            .collect();
        assert_eq!(healthy, vec!["old"]);
        sock.write_all(
            format!("HTTP/1.1 {code} Response\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    }
    // Converged idle pool must not spam repeated webhook POSTs.
    assert!(
        tokio::time::timeout(Duration::from_millis(1200), listener.accept())
            .await
            .is_err()
    );
    assert_eq!(c.healthy_workers()[0].worker_id, "old");
    let metrics = c.prometheus_metrics();
    assert!(metrics.contains("goose_drain_worker{worker_id=\"new\"} 1"));
}

#[test]
fn slot_multiplexed_demand_and_prewarm_behavior() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w1", "127.0.0.1:9001");
    let cfg = PoolConfig {
        max_workers: 4,
        slots_per_worker: 4,
        provision_timeout_secs: 5,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
        .unwrap();
    let p = guard.pool_for_test();

    // 4 concurrent queries needing 1 worker share 1 warm worker (desired_workers == 1).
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
    assert_eq!(cluster.autoscaler_metrics().desired_workers, 1);

    // 5th concurrent query bumps desired_workers to 2 (`ceil(5 / 4) = 2`) and returns TimedOut
    // when no second worker joins.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let c_ref = &*cluster;
        scope.spawn(move || {
            let outcome = p
                .acquire_outcome(c_ref, "job_5", 1, 10, None, |_| Ok(()))
                .unwrap();
            tx.send(matches!(outcome, AcquireOutcome::TimedOut))
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while cluster.autoscaler_metrics().desired_workers != 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(l4);
        // Releasing l4 allows query 5 to acquire the freed slot rather than timing out!
        assert!(!rx.recv_timeout(Duration::from_secs(2)).unwrap());
    });
    drop((l1, l2, l3));

    // Async pre-warm bumps desired_workers immediately.
    p.record_prewarm(3);
    assert_eq!(cluster.autoscaler_metrics().desired_workers, 3);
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

    // 1. auto_provision=false with 0 workers returns immediately (0ms) despite 60s timeout.
    let cluster = Arc::new(ClusterState::new(0));
    let cfg = PoolConfig {
        max_workers: 32,
        slots_per_worker: 1,
        auto_provision: false,
        prewarm_enabled: false,
        provision_grace_secs: 10,
        provision_timeout_secs: 60,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
        .unwrap();
    let p = guard.pool_for_test();

    let t0 = Instant::now();
    let mut states = Vec::new();
    let outcome = p
        .acquire_outcome(&cluster, "cold_big", 32, 100 << 30, None, |st| {
            states.push(st);
            Ok(())
        })
        .unwrap();
    assert!(matches!(outcome, AcquireOutcome::TimedOut));
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "0-worker static pool must not wait for provision_timeout_secs, waited {:?}",
        t0.elapsed()
    );
    assert!(!states.contains(&JobState::Provisioning));

    // 2. auto_provision=false with 4 idle workers and need=32 immediately leases all 4 (0ms grace).
    for i in 1..=4 {
        register(&cluster, &format!("w{i}"), &format!("127.0.0.1:910{i}"));
    }
    let t1 = Instant::now();
    let partial_lease = match p
        .acquire_outcome(&cluster, "static_4w", 32, 100 << 30, None, |_| Ok(()))
        .unwrap()
    {
        AcquireOutcome::Leased(l) => l,
        AcquireOutcome::TimedOut => panic!("expected immediate lease of 4 idle workers"),
    };
    assert_eq!(partial_lease.addrs.len(), 4);
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "static pool must not wait provision_grace_secs=10s, waited {:?}",
        t1.elapsed()
    );

    // 3. While all 4 workers are busy, a waiting query stays Queued (never falls back locally), and
    //    acquires immediately once the active lease releases.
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
                    assert_ne!(st, JobState::Provisioning);
                    Ok(())
                })
                .unwrap();
            tx.send(matches!(res, AcquireOutcome::Leased(_))).unwrap();
        });
        q_rx.recv_timeout(Duration::from_secs(2))
            .expect("busy static pool must transition waiter to Queued");
        // Must still be queued (not timed out) while lease is held.
        assert!(rx.recv_timeout(Duration::from_millis(250)).is_err());
        drop(partial_lease);
        assert!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            "queued job must acquire freed worker once active lease drops"
        );
    });

    // 4. Boundary: when all workers drain/disconnect down to healthy==0, admission exits
    //    immediately (0ms) rather than hanging in Queued or Provisioning.
    for i in 1..=4 {
        cluster.drain_worker(&format!("w{i}")).unwrap();
    }
    assert_eq!(cluster.healthy_workers().len(), 0);
    let t2 = Instant::now();
    let drained_outcome = p
        .acquire_outcome(&cluster, "after_drain", 4, 100 << 30, None, |_| Ok(()))
        .unwrap();
    assert!(matches!(drained_outcome, AcquireOutcome::TimedOut));
    assert!(
        t2.elapsed() < Duration::from_secs(1),
        "drained static pool must return immediately, waited {:?}",
        t2.elapsed()
    );
}

#[test]
fn auto_provision_true_still_waits_grace_before_partial_grant() {
    let cluster = Arc::new(ClusterState::new(0));
    register(&cluster, "w1", "127.0.0.1:9201");
    let cfg = PoolConfig {
        max_workers: 4,
        slots_per_worker: 1,
        auto_provision: true,
        provision_grace_secs: 1,
        provision_timeout_secs: 5,
        ..Default::default()
    };
    let guard = cluster
        .start_pool(cfg, "http://localhost".into(), Box::new(ManualProvisioner))
        .unwrap();
    let p = guard.pool_for_test();
    let t0 = Instant::now();
    let lease = match p
        .acquire_outcome(&cluster, "grace_job", 2, 100 << 30, None, |_| Ok(()))
        .unwrap()
    {
        AcquireOutcome::Leased(l) => l,
        AcquireOutcome::TimedOut => panic!("expected partial grant after grace period"),
    };
    assert_eq!(lease.addrs.len(), 1);
    assert!(
        t0.elapsed() >= Duration::from_millis(900),
        "auto_provision=true must honor provision_grace_secs, elapsed {:?}",
        t0.elapsed()
    );
}
