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

//! Static worker pool admission, warm routing, slot multiplexing, and local execution fallback.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use fastant::Instant;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::PoolConfig;
use goose_control::RoutingMode;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::rows_from_columns;

const BUCKET: &str = "static-pool-bucket";
const AK: &str = "static-pool-ak";
const SK: &str = "static-pool-sk";

async fn start_paced_s3(
    state: Arc<MockS3Server>,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    common::mock_s3::start(state, BUCKET, None).await
}

fn s3_creds(endpoint: &str) -> StorageCredentials {
    StorageCredentials::from_properties(
        format!("s3://{BUCKET}"),
        HashMap::from([
            ("s3.access-key-id".into(), AK.into()),
            ("s3.secret-access-key".into(), SK.into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.endpoint".into(), endpoint.to_owned()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap()
}

#[test]
fn zero_worker_static_pool_runs_locally_without_waiting() {
    let control = ControlPlane::new(Default::default());
    let cfg = PoolConfig {
        scale_out_threshold_bytes: 1024,
        ..Default::default()
    };
    let sql = "SELECT SUM(x) FROM range(0, 10000) t(x)";
    assert_eq!(control.estimate_needed_workers(sql, &cfg).unwrap(), 0);
    let _pool = control.cluster.start_pool(cfg).unwrap();
    assert_eq!(
        control.explain_sql(sql).unwrap().recommended_routing,
        RoutingMode::LocalScaleUp
    );
    let t0 = Instant::now();
    assert_eq!(
        control.execute_sql(sql, None).unwrap().routing_mode,
        RoutingMode::LocalScaleUp
    );
    assert!(t0.elapsed() < Duration::from_secs(1));
}

#[test]
fn retained_inputs_use_a_worker_lease_under_a_local_scan_limit() {
    let control = ControlPlane::new(ControlPlaneConfig {
        num_threads: 4,
        ..Default::default()
    });
    let cfg = PoolConfig {
        max_local_scan_bytes: Some(1024),
        target_bytes_per_worker: 1024,
        ..Default::default()
    };
    let _pool = control.cluster.start_pool(cfg).unwrap();
    let small = control
        .jobs
        .execute(
            &control,
            "SELECT k FROM (VALUES (1), (1), (2), (CAST(NULL AS INT))) t(k)",
            None,
        )
        .unwrap();
    assert_eq!(small.routing_mode, RoutingMode::LocalScaleUp);
    let scan = "SELECT SUM(x) FROM range(0, 10000) t(x)";
    // EXPLAIN still works even when 0 workers are registered.
    control
        .execute_sql(&format!("EXPLAIN {scan}"), None)
        .unwrap();
    let error = control.execute_sql(scan, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::Transport);
    assert!(error.message.contains("no healthy workers"));

    let mut workers = [common::start_local_worker(1), common::start_local_worker(1)];
    for (i, worker) in workers.iter().enumerate() {
        control
            .register_worker(format!("w{i}"), worker.addr(), None, 1)
            .unwrap();
    }
    let run = |sql: &str| {
        let mut req = JobRequest::sql(sql);
        req.inputs.insert("prior".into(), small.query_id.clone());
        let job = control.jobs.submit(control.clone(), req).unwrap();
        goose_io::io_runtime()
            .block_on(control.jobs.wait(&job.job_id, Duration::from_secs(10)))
            .unwrap()
    };
    for (sql, expected) in [
        (
            "SELECT SUM(x) FROM range(0, 10000) t(x) JOIN prior p ON x % 100 = p.k",
            1_485_400,
        ),
        (
            "SELECT COUNT(*) FROM range(0, 10000) t(x) JOIN prior a ON x % 100 = a.k JOIN prior b ON a.k = b.k",
            500,
        ),
    ] {
        let record = run(sql);
        assert_eq!(record.state, JobState::Succeeded, "{:?}", record.error);
        assert_eq!(record.routing_mode, Some(RoutingMode::DistributedCluster));
        assert_eq!(
            record.progress.routing_reason.as_deref(),
            Some("warm_lease")
        );
        assert_eq!(record.needed_workers, 2);
        assert_eq!(
            control.jobs.page(&record, 0, 1).unwrap(),
            vec![vec![json!(expected)]]
        );
    }
    for worker in &mut workers {
        worker.stop();
    }
}

#[test]
fn warm_scan_plans_and_runs_with_the_granted_worker_count() {
    let dir = TestDir::new("warm_scan_width");
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values = (0..4096).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = rows_from_columns(&schema, &[&values]);
    let mut workers = (0..4)
        .map(|_| common::start_local_worker(2))
        .collect::<Vec<_>>();
    let fixtures = [("small", 512usize), ("big", 1024)];
    for (table, batches) in fixtures {
        write_parquet_file(
            &dir.join(format!("{table}.parquet")),
            &schema,
            &vec![batch.clone(); batches],
            32_768,
        )
        .unwrap();
    }
    for local_threads in [4, 8] {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            num_threads: local_threads,
            scale_out_threshold_bytes: 8 << 20,
            ..Default::default()
        });
        let cfg = PoolConfig {
            scale_out_threshold_bytes: 8 << 20,
            ..Default::default()
        };
        let _pool = control.cluster.start_pool(cfg.clone()).unwrap();
        for (id, worker) in workers.iter().enumerate() {
            control
                .register_worker(format!("w{id}"), worker.addr(), None, 2)
                .unwrap();
        }
        for (table, batches) in fixtures {
            control
                .catalog
                .register_parquet(table, vec![dir.join(format!("{table}.parquet"))])
                .unwrap();
            let sql = format!("SELECT SUM(v) FROM {table}");
            assert_eq!(control.estimate_needed_workers(&sql, &cfg).unwrap(), 1);
            let explain = control.explain_sql(&sql).unwrap();
            assert_eq!(explain.estimated_scan_bytes, (batches * 4096 * 8) as u64);
            // Each worker has two cores and receives at least 8 MiB of input.
            let width = batches / 256;
            let distribute = width * 2 >= local_threads;
            assert_eq!(
                explain.physical_plan.contains("ShuffleExchangeExec"),
                distribute
            );
            let result = control.execute_sql(&sql, Some(1)).unwrap();
            assert_eq!(
                result.rows,
                vec![vec![json!(4095_i64 * 4096 / 2 * batches as i64)]]
            );
            assert_eq!(result.routing_mode, explain.recommended_routing);
        }
    }
    for worker in &mut workers {
        worker.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn slot_multiplexed_static_pool_concurrent_queries_and_queue_wakeup_e2e() {
    let dir = TestDir::new("slot_multiplex");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let batch = rows_from_columns(
        &schema,
        &[
            &(1..=100i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            &(1..=100i64)
                .map(|v| ScalarValue::Int64(v * 10))
                .collect::<Vec<_>>(),
        ],
    );
    let local_pq = dir.join("m.parquet");
    write_parquet_file(&local_pq, &schema, &[batch], 1024).unwrap();
    let mut s3_objects = HashMap::new();
    s3_objects.insert("mux/m.parquet".into(), std::fs::read(&local_pq).unwrap());

    let s3_state = Arc::new(MockS3Server::new(s3_objects));
    let (s3_addr, s3_shutdown, s3_handle) = start_paced_s3(Arc::clone(&s3_state)).await;
    let endpoint = format!("http://{s3_addr}");
    let creds = s3_creds(&endpoint);

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        default_storage_credentials: creds.clone(),
        ..Default::default()
    });

    let ctrl_reg = control.clone();
    let uri = format!("s3://{BUCKET}/mux/m.parquet");
    tokio::task::spawn_blocking(move || {
        ctrl_reg
            .catalog
            .register_parquet_locations("mux_t", vec![uri], creds)
            .unwrap();
    })
    .await
    .unwrap();

    let _pool_guard = control
        .cluster
        .start_pool(PoolConfig {
            slots_per_worker: 4,
            scale_out_threshold_bytes: 1,
            target_bytes_per_worker: 256 << 20, // need = 1 worker per query
            ..Default::default()
        })
        .unwrap();

    let mut w1 = crate::common::start_local_worker(2);
    let ctrl_j = control.clone();
    let a1 = w1.addr();
    tokio::task::spawn_blocking(move || {
        ctrl_j.register_worker("w1".into(), a1, None, 2).unwrap();
    })
    .await
    .unwrap();

    // 1. Submit 4 concurrent queries (need = 1 each) sharing 1 worker (slots_per_worker = 4).
    s3_state.set_data_get_delay(Duration::from_millis(200));
    let barrier = Arc::new(Barrier::new(4));
    let max_queued_during_4 = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let ctrl = control.clone();
        let b = Arc::clone(&barrier);
        let max_q = Arc::clone(&max_queued_during_4);
        handles.push(tokio::task::spawn_blocking(move || {
            b.wait();
            let resp = ctrl
                .execute_sql("SELECT COUNT(*), SUM(val) FROM mux_t", Some(10))
                .unwrap();
            let m = ctrl.cluster.cluster_metrics();
            max_q.fetch_max(m.queued_jobs, Ordering::SeqCst);
            resp
        }));
    }
    for h in handles {
        let resp = h.await.unwrap();
        assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(resp.rows, vec![vec![json!(100), json!(50500)]]);
    }
    assert_eq!(
        max_queued_during_4.load(Ordering::SeqCst),
        0,
        "4 concurrent queries on slots_per_worker=4 must experience 0 queuing"
    );

    // 2. Submit 5 concurrent queries while 1 worker is registered -> 5th query queues and completes
    //    cleanly once a slot frees.
    s3_state.set_data_get_delay(Duration::from_millis(300));
    let barrier5 = Arc::new(Barrier::new(5));
    let saw_queued = Arc::new(AtomicBool::new(false));
    let saw_bg = Arc::clone(&saw_queued);
    let ctrl_obs = control.clone();
    let stop_obs = Arc::new(AtomicBool::new(false));
    let stop_obs_bg = Arc::clone(&stop_obs);
    let observer = std::thread::spawn(move || {
        while !stop_obs_bg.load(Ordering::Acquire) {
            if ctrl_obs.cluster.cluster_metrics().queued_jobs >= 1 {
                saw_bg.store(true, Ordering::SeqCst);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let mut handles5 = Vec::new();
    for _ in 0..5 {
        let ctrl = control.clone();
        let b = Arc::clone(&barrier5);
        handles5.push(tokio::task::spawn_blocking(move || {
            b.wait();
            ctrl.execute_sql("SELECT COUNT(*), SUM(val) FROM mux_t", Some(10))
                .unwrap()
        }));
    }
    for h in handles5 {
        let resp = h.await.unwrap();
        assert_eq!(resp.rows, vec![vec![json!(100), json!(50500)]]);
    }
    stop_obs.store(true, Ordering::Release);
    observer.join().unwrap();
    assert!(
        saw_queued.load(Ordering::SeqCst),
        "5 concurrent queries with slots_per_worker=4 must queue the 5th"
    );

    w1.stop();
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[test]
fn fixed_ring_hash_join_zero_workers_runs_locally_and_respects_local_scan_limit() {
    let dir = TestDir::new("hash_join_static_pool");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let mk = |ids: &[i64], vals: &[i64]| {
        rows_from_columns(
            &schema,
            &[
                &ids.iter()
                    .copied()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
                &vals
                    .iter()
                    .copied()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            ],
        )
    };
    let left_pq = dir.join("left_t.parquet");
    let right_pq = dir.join("right_t.parquet");
    write_parquet_file(&left_pq, &schema, &[mk(&[1, 2, 3], &[10, 20, 30])], 1024).unwrap();
    write_parquet_file(
        &right_pq,
        &schema,
        &[mk(&[2, 3, 4], &[200, 300, 400])],
        1024,
    )
    .unwrap();

    let join_sql = "SELECT COALESCE(a.id, b.id) AS k, a.v AS lv, b.v AS rv \
                    FROM left_t a FULL OUTER JOIN right_t b ON a.id = b.id \
                    ORDER BY k";

    // 1. With 0 workers and no max_local_scan_bytes, executes immediately locally (0ms wait).
    let control_fb = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    control_fb
        .catalog
        .register_parquet("left_t", vec![left_pq.clone()])
        .unwrap();
    control_fb
        .catalog
        .register_parquet("right_t", vec![right_pq.clone()])
        .unwrap();
    let _g1 = control_fb
        .cluster
        .start_pool(PoolConfig {
            scale_out_threshold_bytes: 1,
            target_bytes_per_worker: 1,
            ..Default::default()
        })
        .unwrap();

    let t0 = Instant::now();
    let resp = control_fb.execute_sql(join_sql, Some(20)).unwrap();
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(resp.routing_mode, RoutingMode::LocalScaleUp);
    assert_eq!(
        resp.rows,
        vec![
            vec![json!(1), json!(10), json!(null)],
            vec![json!(2), json!(20), json!(200)],
            vec![json!(3), json!(30), json!(300)],
            vec![json!(4), json!(null), json!(400)],
        ]
    );

    // 2. With max_local_scan_bytes exceeded and 0 workers, fails immediately with Transport.
    let control_strict = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    control_strict
        .catalog
        .register_parquet("left_t", vec![left_pq])
        .unwrap();
    control_strict
        .catalog
        .register_parquet("right_t", vec![right_pq])
        .unwrap();
    let _g2 = control_strict
        .cluster
        .start_pool(PoolConfig {
            scale_out_threshold_bytes: 1,
            max_local_scan_bytes: Some(1),
            target_bytes_per_worker: 1,
            ..Default::default()
        })
        .unwrap();

    let t1 = Instant::now();
    let err = control_strict.execute_sql(join_sql, Some(20)).unwrap_err();
    assert!(t1.elapsed() < Duration::from_secs(1));
    assert_eq!(err.code, ErrorCode::Transport);
}
