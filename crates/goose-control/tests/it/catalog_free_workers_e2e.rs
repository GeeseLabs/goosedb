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

//! End-to-end verification suite for Catalog-Free `<5ms` Sandbox Workers &
//! Self-Contained Stage Splits:
//! 1. **1,000-Table O(1) Worker Join**: Register 1,000 tables on `ControlPlane`, join a fresh
//!    stateless `WorkerNode` via `register_worker`, assert O(1) registration (`<250ms` debug /
//!    `<5ms` release) with exactly 1 `Ping` RPC and 0 per-table RPCs, and immediately execute a
//!    distributed query.
//! 2. **Zero-Manifest-GET Worker Iceberg v3 + Vended STS + Hive CSV/JSONL E2E**: Against a SigV4
//!    mock S3 server and mock Iceberg REST catalog, run 2-worker distributed queries on a remote S3
//!    Iceberg v3 table (with Puffin Roaring64 Deletion Vectors + vended STS credentials) AND
//!    Hive-partitioned CSV and JSONL tables — asserting **0 GETs to `metadata/*.json` or
//!    `metadata/*.avro`**, **0 REST catalog calls from workers**, **0 GETs to pruned partitions**,
//!    and exact parity with local execution.
//! 3. **Distributed Self-Join (Distinct Partitions) & Broadcast `Exact-RF Semi-Join Elision`**:
//!    Verify 2-worker distributed self-join on two distinct partitions of the same Iceberg v3
//!    table, same-stage `UNION ALL` self-scan, and broadcast `LEFT SEMI JOIN` triggering `Exact-RF
//!    Semi-Join Elision` on catalog-free workers with full parity.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::RoutingMode;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::PartitionConfig;
use goose_lakehouse::iceberg::writer::PartitionTransform;
use goose_vector::TableSource;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::rows_from_columns;

const EXPECTED_AK: &str = "catalog-free-ak";
const EXPECTED_SK: &str = "catalog-free-sk";
const EXPECTED_TOKEN: &str = "catalog-free-vended-sts-token";
const BUCKET: &str = "catalog-free-bucket";

fn build_remote_s3_iceberg_v3_with_dv(prefix: &str) -> (String, HashMap<String, Vec<u8>>) {
    common::iceberg_v3::build_s3_iceberg_v3(
        BUCKET,
        prefix,
        &[
            (1, "us", 100),
            (2, "us", 200),
            (3, "us", 300),
            (4, "eu", 50),
            (5, "eu", 75),
            (6, "eu", 125),
        ],
    )
}

#[test]
fn thousand_table_sub_5ms_catalog_free_worker_join() {
    let dir = TestDir::new("thousand_tables");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let batch = common::row_batch(
        &schema,
        &[
            [1, 2, 3].into_iter().map(ScalarValue::Int64).collect(),
            [10, 20, 30].into_iter().map(ScalarValue::Int64).collect(),
        ],
    );
    let pq_path = dir.join("shared.parquet");
    write_parquet_file(&pq_path, &schema, &[batch], 1024).unwrap();

    let control = common::local_coordinator(2, 0);

    // Register 1,000 Parquet tables on the Coordinator.
    for i in 0..1000 {
        control
            .catalog
            .register_parquet(format!("t_{i:04}"), vec![pq_path.clone()])
            .unwrap();
    }
    assert_eq!(control.catalog.list_tables().len(), 1000);

    // Start a real catalog-free WorkerNode behind a lightweight counting RPC forwarder so we can
    // assert the EXACT RPC count sent during `register_worker` (1 Ping, 0 per-table RPCs).
    let mut worker = common::start_local_worker(2);
    let worker_addr = worker.addr();

    let proxy = common::worker_proxy::start_counting_worker_proxy(worker_addr);

    let t0 = Instant::now();
    let entry = control
        .register_worker("sandbox-w1".into(), proxy.addr.clone(), None, 2)
        .unwrap();
    let join_elapsed = t0.elapsed();

    assert_eq!(entry.worker_id, "sandbox-w1");
    assert_eq!(
        proxy.counts.ping.load(Ordering::Relaxed),
        1,
        "Worker registration must perform exactly 1 Ping probe"
    );
    assert_eq!(
        proxy.counts.total.load(Ordering::Relaxed),
        1,
        "Worker registration must send 0 per-table RPCs regardless of 1,000 registered tables"
    );
    let budget = if cfg!(debug_assertions) {
        Duration::from_millis(250)
    } else {
        Duration::from_millis(5)
    };
    assert!(
        join_elapsed < budget,
        "1,000-table worker join took {join_elapsed:?}, exceeding budget {budget:?}"
    );

    // Immediately query table #999 across the freshly joined catalog-free worker.
    let resp = control
        .execute_sql("SELECT COUNT(*), SUM(val) FROM t_0999", Some(10))
        .unwrap();
    assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(resp.rows, vec![vec![json!(3), json!(60)]]);

    worker.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_manifest_get_worker_iceberg_v3_vended_sts_and_hive_csv_jsonl_e2e() {
    let prefix = "lake/orders_v3";
    let (meta_uri, mut s3_objects) = build_remote_s3_iceberg_v3_with_dv(prefix);

    // Upload Hive-partitioned CSV and JSONL tables to Mock S3.
    s3_objects.insert(
        "lake/events_csv/dt=2026-11-24/part.csv".into(),
        b"id,val\n1,10\n2,20\n".to_vec(),
    );
    s3_objects.insert(
        "lake/events_csv/dt=2026-11-25/part.csv".into(),
        b"id,val\n3,30\n4,40\n".to_vec(),
    );
    s3_objects.insert(
        "lake/events_jsonl/dt=2026-11-24/part.jsonl".into(),
        b"{\"id\":1,\"val\":100}\n{\"id\":2,\"val\":200}\n".to_vec(),
    );
    s3_objects.insert(
        "lake/events_jsonl/dt=2026-11-25/part.jsonl".into(),
        b"{\"id\":3,\"val\":300}\n{\"id\":4,\"val\":400}\n".to_vec(),
    );

    let s3_state = Arc::new(MockS3Server::new(s3_objects));
    let (s3_addr, s3_shutdown, s3_handle) = common::mock_s3::start(
        Arc::clone(&s3_state),
        BUCKET,
        Some((EXPECTED_AK, EXPECTED_TOKEN)),
    )
    .await;
    let s3_endpoint = format!("http://{s3_addr}");

    // Mock Iceberg REST catalog vending STS S3 credentials & counting load_table calls.
    let rest_table_loads = Arc::new(AtomicUsize::new(0));
    let rest_loads_bg = Arc::clone(&rest_table_loads);
    let meta_uri_bg = meta_uri.clone();
    let s3_ep_bg = s3_endpoint.clone();
    let rest = common::mock_rest::MockIcebergRestServer::start(move |_, method, path, _| {
        match (method, path) {
            ("GET", "/v1/config") => (200, json!({"defaults": {}, "overrides": {}}).to_string()),
            ("GET", "/v1/namespaces") => (200, json!({"namespaces": [["lake"]]}).to_string()),
            ("GET", "/v1/namespaces/lake/tables") => (
                200,
                json!({"identifiers": [{"namespace": ["lake"], "name": "orders_v3"}]}).to_string(),
            ),
            ("GET", "/v1/namespaces/lake/tables/orders_v3") => {
                rest_loads_bg.fetch_add(1, Ordering::SeqCst);
                (
                    200,
                    json!({
                        "metadata-location": meta_uri_bg,
                        "storage-credentials": [{
                            "prefix": format!("s3://{BUCKET}/{prefix}"),
                            "config": {
                                "s3.access-key-id": EXPECTED_AK,
                                "s3.secret-access-key": EXPECTED_SK,
                                "s3.session-token": EXPECTED_TOKEN,
                                "s3.region": "us-east-1",
                                "s3.endpoint": s3_ep_bg,
                                "s3.path-style-access": "true"
                            }
                        }]
                    })
                    .to_string(),
                )
            }
            _ => (404, json!({"error": "not found"}).to_string()),
        }
    })
    .await;
    let rest_addr = rest.addr;

    let s3_creds = StorageCredentials::from_properties(
        format!("s3://{BUCKET}/lake"),
        HashMap::from([
            ("s3.access-key-id".into(), EXPECTED_AK.into()),
            ("s3.secret-access-key".into(), EXPECTED_SK.into()),
            ("s3.session-token".into(), EXPECTED_TOKEN.into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.endpoint".into(), s3_endpoint.clone()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        default_storage_credentials: s3_creds.clone(),
        ..Default::default()
    });

    // 1. Register remote Iceberg v3 (via REST vended STS) + Hive CSV + Hive JSONL on Coordinator.
    let rest_url = format!("http://{rest_addr}");
    control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(&format!(
                r#"[defaults]
catalog="remote.lake"
[catalogs.remote]
type="iceberg_rest"
uri="{rest_url}"
read_only=false"#
            ))),
        )
        .unwrap();
    let control = control.session_overlay();
    let ctrl_reg = control.clone();
    let csv_uri = format!("s3://{BUCKET}/lake/events_csv");
    let jsonl_uri = format!("s3://{BUCKET}/lake/events_jsonl");
    let creds_bg = s3_creds.clone();
    tokio::task::spawn_blocking(move || {
        ctrl_reg
            .catalog
            .register_text_locations("events_csv", vec![csv_uri], creds_bg.clone())
            .unwrap();
        ctrl_reg
            .catalog
            .register_text_locations("events_jsonl", vec![jsonl_uri], creds_bg)
            .unwrap();
    })
    .await
    .unwrap();

    // 2. Run local single-node baseline queries first (also populates Coordinator's manifest
    //    cache).
    let ctrl_local = control.clone();
    let (local_ice_full, local_ice_us, local_csv, local_jsonl) =
        tokio::task::spawn_blocking(move || {
            let r1 = ctrl_local
                .execute_sql(
                    "SELECT region, COUNT(*), SUM(amount) FROM orders_v3 GROUP BY region ORDER BY region",
                    Some(10),
                )
                .unwrap();
            let r2 = ctrl_local
                .execute_sql(
                    "SELECT region, COUNT(*), SUM(amount) FROM orders_v3 WHERE region = 'us' GROUP BY region",
                    Some(10),
                )
                .unwrap();
            let r3 = ctrl_local
                .execute_sql(
                    "SELECT COUNT(*), SUM(val) FROM events_csv WHERE dt = DATE '2026-11-25'",
                    Some(10),
                )
                .unwrap();
            let r4 = ctrl_local
                .execute_sql(
                    "SELECT COUNT(*), SUM(val) FROM events_jsonl WHERE dt = DATE '2026-11-24'",
                    Some(10),
                )
                .unwrap();
            (r1, r2, r3, r4)
        })
        .await
        .unwrap();
    assert_eq!(local_ice_full.routing_mode, RoutingMode::LocalScaleUp);
    assert_eq!(
        local_ice_full.rows,
        vec![
            vec![json!("eu"), json!(3), json!(250)],
            vec![json!("us"), json!(2), json!(400)], // id=2 (200) deleted by Puffin v3 DV!
        ]
    );
    assert_eq!(
        local_ice_us.rows,
        vec![vec![json!("us"), json!(2), json!(400)]]
    );
    assert_eq!(local_csv.rows, vec![vec![json!(2), json!(70)]]);
    assert_eq!(local_jsonl.rows, vec![vec![json!(2), json!(300)]]);

    // 3. Join TWO completely stateless, catalog-free WorkerNodes (zero REST client, zero creds).
    let [mut w1, mut w2] = std::array::from_fn(|_| crate::common::start_local_worker(2));
    let (a1, a2) = (w1.addr(), w2.addr());
    let ctrl_join = control.clone();
    tokio::task::spawn_blocking(move || {
        ctrl_join.register_worker("w1".into(), a1, None, 2).unwrap();
        ctrl_join.register_worker("w2".into(), a2, None, 2).unwrap();
    })
    .await
    .unwrap();

    // 4. Reset S3 GET counters and REST load counters, then run 2-worker distributed Iceberg v3
    //    query filtered to `region = 'us'`.
    s3_state.clear_counts();
    let rest_before = rest_table_loads.load(Ordering::SeqCst);
    let ctrl_d1 = control.clone();
    let dist_ice_us = tokio::task::spawn_blocking(move || {
        ctrl_d1
            .execute_sql(
                "SELECT region, COUNT(*), SUM(amount) FROM orders_v3 WHERE region = 'us' GROUP BY region",
                Some(10),
            )
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(dist_ice_us.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_ice_us.rows, local_ice_us.rows);

    let gets_ice_us = s3_state.snapshot_get_counts();
    assert!(
        gets_ice_us
            .keys()
            .all(|k| !k.contains("/metadata/") && !k.ends_with(".json") && !k.ends_with(".avro")),
        "Catalog-free workers must issue 0 GETs to metadata/*.json or metadata/*.avro; got: {gets_ice_us:?}"
    );
    assert!(
        gets_ice_us
            .keys()
            .all(|k| !k.contains("part-00000.parquet")),
        "Pruned 'eu' partition (part-00000.parquet) must incur 0 worker GETs; got: {gets_ice_us:?}"
    );
    assert!(
        gets_ice_us.keys().any(|k| k.contains("part-00001.parquet")),
        "Surviving 'us' data file (part-00001.parquet) must be read by workers; got: {gets_ice_us:?}"
    );
    assert!(
        gets_ice_us.keys().any(|k| k.ends_with(".puffin")),
        "Applicable Puffin DV must be fetched by workers using vended STS; got: {gets_ice_us:?}"
    );
    // Coordinator `query_key` checks REST metadata once per read-only query; workers issue 0 REST
    // calls (total REST loads increases by at most 1 for the Coordinator, never 1+2=3).
    assert!(
        rest_table_loads.load(Ordering::SeqCst) - rest_before <= 1,
        "Workers must issue 0 Iceberg REST calls"
    );

    // 5. Full distributed Iceberg v3 scan across both partitions -> exact parity, 0 manifest GETs.
    s3_state.clear_counts();
    let ctrl_d2 = control.clone();
    let dist_ice_full = tokio::task::spawn_blocking(move || {
        ctrl_d2
            .execute_sql(
                "SELECT region, COUNT(*), SUM(amount) FROM orders_v3 GROUP BY region ORDER BY region",
                Some(10),
            )
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(dist_ice_full.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_ice_full.rows, local_ice_full.rows);
    let gets_ice_full = s3_state.snapshot_get_counts();
    assert!(
        gets_ice_full
            .keys()
            .all(|k| !k.contains("/metadata/") && !k.ends_with(".json") && !k.ends_with(".avro")),
        "Full Iceberg v3 distributed scan must issue 0 metadata GETs; got: {gets_ice_full:?}"
    );

    // 6. Distributed 2-worker Hive-partitioned CSV query -> exact parity, 0 GETs to pruned dt!
    s3_state.clear_counts();
    let ctrl_d3 = control.clone();
    let dist_csv = tokio::task::spawn_blocking(move || {
        ctrl_d3
            .execute_sql(
                "SELECT COUNT(*), SUM(val) FROM events_csv WHERE dt = DATE '2026-11-25'",
                Some(10),
            )
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(dist_csv.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_csv.rows, local_csv.rows);
    let gets_csv = s3_state.snapshot_get_counts();
    assert!(
        gets_csv.keys().all(|k| !k.contains("dt=2026-11-24")),
        "Pruned CSV partition dt=2026-11-24 must incur 0 worker GETs; got: {gets_csv:?}"
    );
    assert!(
        gets_csv
            .keys()
            .any(|k| k.contains("dt=2026-11-25/part.csv")),
        "Surviving CSV partition must be scanned on workers; got: {gets_csv:?}"
    );

    // 7. Distributed 2-worker Hive-partitioned JSONL query -> exact parity, 0 GETs to pruned dt!
    s3_state.clear_counts();
    let ctrl_d4 = control.clone();
    let dist_jsonl = tokio::task::spawn_blocking(move || {
        ctrl_d4
            .execute_sql(
                "SELECT COUNT(*), SUM(val) FROM events_jsonl WHERE dt = DATE '2026-11-24'",
                Some(10),
            )
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(dist_jsonl.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_jsonl.rows, local_jsonl.rows);
    let gets_jsonl = s3_state.snapshot_get_counts();
    assert!(
        gets_jsonl.keys().all(|k| !k.contains("dt=2026-11-25")),
        "Pruned JSONL partition dt=2026-11-25 must incur 0 worker GETs; got: {gets_jsonl:?}"
    );
    assert!(
        gets_jsonl
            .keys()
            .any(|k| k.contains("dt=2026-11-24/part.jsonl")),
        "Surviving JSONL partition must be scanned on workers; got: {gets_jsonl:?}"
    );

    w1.stop();
    w2.stop();
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[test]
fn distributed_self_join_distinct_partitions_and_broadcast_exact_rf_elision() {
    let dir = TestDir::new("self_join_and_rf");

    // 1. Partitioned Iceberg v3 table for distributed self-join across two distinct partitions.
    let ice_dir = dir.join("daily_metrics");
    let metric_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dt", DataType::Date32, false),
        Field::new("val", DataType::Int64, false),
    ]);
    // 2026-11-24 = 20781 days since epoch; 2026-11-25 = 20782.
    let d1 = 20781i32;
    let d2 = 20782i32;
    let metric_batch = rows_from_columns(
        &metric_schema,
        &[
            &[1, 2, 3, 2, 3, 4].map(ScalarValue::Int64),
            &[d1, d1, d1, d2, d2, d2].map(ScalarValue::Date32),
            &[10, 20, 30, 200, 300, 400].map(ScalarValue::Int64),
        ],
    );
    IcebergTableWriter::write_table_v3(
        &ice_dir,
        &metric_schema,
        &[metric_batch],
        Some(PartitionConfig {
            source_col: "dt".into(),
            partition_field_name: "dt".into(),
            transform: PartitionTransform::Identity,
        }),
        1024,
        &[],
    )
    .unwrap();

    // 2. Multi-row-group Parquet fact/dim pair to exercise Broadcast HashJoin + Exact-RF Semi-Join
    //    Elision on catalog-free workers.
    let fact_path = dir.join("fact_rf.parquet");
    let dim_path = dir.join("dim_rf.parquet");
    let fact_schema = Schema::new(vec![Field::new("fk", DataType::Int64, false)]);
    let dim_schema = Schema::new(vec![Field::new("dk", DataType::Int64, false)]);
    let fact_batch = rows_from_columns(
        &fact_schema,
        &[&(0..512i64).map(ScalarValue::Int64).collect::<Vec<_>>()],
    );
    let dim_batch = rows_from_columns(
        &dim_schema,
        &[&(0..16i64).map(ScalarValue::Int64).collect::<Vec<_>>()],
    );
    // Small row_group_size=16 creates 32 row groups in fact_rf so broadcast RF prunes most RGs!
    write_parquet_file(&fact_path, &fact_schema, &[fact_batch], 16).unwrap();
    write_parquet_file(&dim_path, &dim_schema, &[dim_batch], 16).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    });
    control
        .catalog
        .register_iceberg("daily_metrics", &ice_dir, None)
        .unwrap();
    control
        .catalog
        .register_parquet("fact_rf", vec![fact_path])
        .unwrap();
    control
        .catalog
        .register_parquet("dim_rf", vec![dim_path])
        .unwrap();

    let self_join_sql = "SELECT a.id, a.val AS v1, b.val AS v2 \
                         FROM daily_metrics a \
                         JOIN daily_metrics b ON a.id = b.id \
                         WHERE a.dt = DATE '2026-11-24' AND b.dt = DATE '2026-11-25' \
                         ORDER BY a.id";
    let union_self_scan_sql = "SELECT dt, SUM(val) AS s FROM (\
                               SELECT dt, val FROM daily_metrics WHERE dt = DATE '2026-11-24' \
                               UNION ALL \
                               SELECT dt, val FROM daily_metrics WHERE dt = DATE '2026-11-25'\
                               ) u GROUP BY dt ORDER BY dt";
    let semi_rf_sql = "SELECT f.fk FROM fact_rf f \
                       WHERE EXISTS (SELECT 1 FROM dim_rf d WHERE d.dk = f.fk AND d.dk < 4)";

    // Local single-node baselines.
    let local_sj = control.execute_sql(self_join_sql, Some(20)).unwrap();
    let local_union = control.execute_sql(union_self_scan_sql, Some(20)).unwrap();
    let local_semi = control.execute_sql(semi_rf_sql, Some(20)).unwrap();
    assert_eq!(
        local_sj.rows,
        vec![
            vec![json!(2), json!(20), json!(200)],
            vec![json!(3), json!(30), json!(300)],
        ]
    );
    assert_eq!(local_union.rows.len(), 2);
    let mut local_semi_rows = local_semi.rows.clone();
    local_semi_rows.sort_by_key(|r| r[0].as_i64().unwrap());
    assert_eq!(
        local_semi_rows,
        vec![
            vec![json!(0)],
            vec![json!(1)],
            vec![json!(2)],
            vec![json!(3)]
        ]
    );

    // Join 2 catalog-free WorkerNodes.
    let [mut w1, mut w2] = std::array::from_fn(|_| crate::common::start_local_worker(2));
    control
        .register_worker("w1".into(), w1.addr(), None, 2)
        .unwrap();
    control
        .register_worker("w2".into(), w2.addr(), None, 2)
        .unwrap();

    // Distributed self-join on two distinct partitions of the same Iceberg v3 table.
    let dist_sj = control.execute_sql(self_join_sql, Some(20)).unwrap();
    assert_eq!(dist_sj.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_sj.rows, local_sj.rows);

    // Distributed UNION ALL self-scan of two distinct partitions in the same query.
    let dist_union = control.execute_sql(union_self_scan_sql, Some(20)).unwrap();
    assert_eq!(dist_union.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(dist_union.rows, local_union.rows);

    // Distributed broadcast LEFT SEMI JOIN triggering Exact-RF Semi-Join Elision on catalog-free
    // workers.
    let dist_semi = control.execute_sql(semi_rf_sql, Some(20)).unwrap();
    assert_eq!(dist_semi.routing_mode, RoutingMode::DistributedCluster);
    let mut dist_semi_rows = dist_semi.rows.clone();
    dist_semi_rows.sort_by_key(|r| r[0].as_i64().unwrap());
    assert_eq!(dist_semi_rows, local_semi_rows);
    assert!(
        dist_semi.pruned_row_groups > 0,
        "Broadcast RuntimeFilter must prune row groups on catalog-free workers"
    );

    let explain_analyze = control
        .execute_sql(&format!("EXPLAIN ANALYZE {semi_rf_sql}"), None)
        .unwrap();
    let tree = explain_analyze.explain_text.as_deref().unwrap_or("");
    assert!(
        explain_analyze
            .physical_plan
            .contains("ShuffleExchangeExec: Broadcast")
            && tree.contains("ExchangeSourceExec"),
        "Expected Broadcast exchange in distributed semi-join:\n{tree}"
    );
    assert!(
        tree.contains("elided-exact-rf"),
        "Expected Exact-RF Semi-Join Elision on catalog-free workers:\n{tree}"
    );

    w1.stop();
    w2.stop();
}

fn snapshot_dir_entries(dir: &Path) -> BTreeSet<PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return BTreeSet::new();
    };
    rd.filter_map(|e| e.ok().map(|ent| ent.path())).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multihost_remote_s3_sinks_and_compaction_per_table_creds() {
    let dir = TestDir::new("multihost_s3_sinks_compact");
    let sink_prefix = "lake/orders_sink";
    let compact_prefix = "lake/orders_compact";
    let (_, mut s3_objects) = build_remote_s3_iceberg_v3_with_dv(sink_prefix);
    let (_, compact_objects) = build_remote_s3_iceberg_v3_with_dv(compact_prefix);
    s3_objects.extend(compact_objects);

    let s3_state = Arc::new(MockS3Server::new(s3_objects));
    let (s3_addr, s3_shutdown, s3_handle) = common::mock_s3::start(
        Arc::clone(&s3_state),
        BUCKET,
        Some((EXPECTED_AK, EXPECTED_TOKEN)),
    )
    .await;
    let s3_endpoint = format!("http://{s3_addr}");

    let per_table_creds = |prefix: &str| {
        StorageCredentials::from_properties(
            format!("s3://{BUCKET}/{prefix}"),
            HashMap::from([
                ("s3.access-key-id".into(), EXPECTED_AK.into()),
                ("s3.secret-access-key".into(), EXPECTED_SK.into()),
                ("s3.session-token".into(), EXPECTED_TOKEN.into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.endpoint".into(), s3_endpoint.clone()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap()
    };

    // Build a 2-file local Parquet source so both stateless workers process splits.
    let src_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    let make_batch = |ids: &[i64], regs: &[&str], amts: &[i64]| {
        common::row_batch(
            &src_schema,
            &[
                ids.iter().copied().map(ScalarValue::Int64).collect(),
                regs.iter()
                    .map(|s| ScalarValue::Utf8((*s).to_owned()))
                    .collect(),
                amts.iter().copied().map(ScalarValue::Int64).collect(),
            ],
        )
    };
    let src_p1 = dir.join("src_1.parquet");
    let src_p2 = dir.join("src_2.parquet");
    write_parquet_file(
        &src_p1,
        &src_schema,
        &[make_batch(&[10, 11], &["us", "eu"], &[1000, 500])],
        1024,
    )
    .unwrap();
    write_parquet_file(
        &src_p2,
        &src_schema,
        &[make_batch(&[12, 13], &["us", "eu"], &[2000, 750])],
        1024,
    )
    .unwrap();

    // Coordinator with EMPTY default_storage_credentials + 2 completely stateless WorkerNodes with
    // ZERO credentials.
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        default_storage_credentials: StorageCredentials::default(),
        ..Default::default()
    });

    let [mut w1, mut w2] = std::array::from_fn(|_| crate::common::start_local_worker(2));
    let (a1, a2) = (w1.addr(), w2.addr());

    let sink_uri = format!("s3://{BUCKET}/{sink_prefix}");
    let compact_uri = format!("s3://{BUCKET}/{compact_prefix}");
    // Each write inspects ancestor metadata without granting access to sibling tables.
    let write_credentials = |tables: &[&str]| {
        let grants = tables
            .iter()
            .copied()
            .chain(["lake/metadata", "metadata"])
            .flat_map(|prefix| per_table_creds(prefix).to_wire_entries())
            .collect();
        StorageCredentials::from_wire_entries(grants).unwrap()
    };
    let sink_creds = write_credentials(&[sink_prefix]);
    let compact_creds = write_credentials(&[compact_prefix]);

    let ctrl_setup = control.clone();
    let sink_uri_bg = sink_uri.clone();
    let compact_uri_bg = compact_uri.clone();
    let a1_bg = a1.clone();
    let a2_bg = a2.clone();
    tokio::task::spawn_blocking(move || {
        ctrl_setup
            .catalog
            .register_parquet("src_rows", vec![src_p1, src_p2])
            .unwrap();
        ctrl_setup
            .catalog
            .register_iceberg_location("orders_sink", &sink_uri_bg, None, sink_creds)
            .unwrap();
        ctrl_setup
            .catalog
            .register_iceberg_location("orders_compact", &compact_uri_bg, None, compact_creds)
            .unwrap();
        ctrl_setup
            .register_worker("w1".into(), a1_bg, None, 2)
            .unwrap();
        ctrl_setup
            .register_worker("w2".into(), a2_bg, None, 2)
            .unwrap();
    })
    .await
    .unwrap();

    let remote_stage_root = std::env::temp_dir().join("goose-remote-staging");
    let remote_compact_root = std::env::temp_dir().join("goose-remote-compaction");

    // 1. Distributed INSERT INTO orders_sink across 2 zero-credential workers (per-table creds
    //    only).
    let stage_before_ins = snapshot_dir_entries(&remote_stage_root);
    s3_state.clear_counts();
    let ctrl_ins = control.clone();
    let (ins_resp, after_ins_rows) = tokio::task::spawn_blocking(move || {
        let ins = ctrl_ins
            .execute_sql(
                "INSERT INTO orders_sink SELECT id, region, amount FROM src_rows",
                Some(10),
            )
            .unwrap();
        let verify = ctrl_ins
            .execute_sql(
                "SELECT region, COUNT(*), SUM(amount) FROM orders_sink GROUP BY region ORDER BY region",
                Some(10),
            )
            .unwrap();
        (ins, verify)
    })
    .await
    .unwrap();
    assert_eq!(ins_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(after_ins_rows.routing_mode, RoutingMode::DistributedCluster);
    // Original table had eu=(3, 250) and us=(2, 400) after Puffin DV; src_rows adds eu=(2, 1250)
    // and us=(2, 3000).
    assert_eq!(
        after_ins_rows.rows,
        vec![
            vec![json!("eu"), json!(5), json!(1500)],
            vec![json!("us"), json!(4), json!(3400)],
        ]
    );
    let ins_puts = s3_state.snapshot_put_counts();
    assert!(
        ins_puts
            .keys()
            .any(|k| k.starts_with(&format!("{sink_prefix}/data/staged-"))
                && k.ends_with(".parquet")),
        "Workers must upload staged Iceberg Parquet files directly to S3 under data/staged-<run>/; got PUTs: {ins_puts:?}"
    );
    assert!(
        ins_puts.keys().all(|k| !k.contains("/data/commit-")),
        "Coordinator must not re-upload staged Iceberg Parquet files under data/commit-/; got PUTs: {ins_puts:?}"
    );
    assert_eq!(
        snapshot_dir_entries(&remote_stage_root),
        stage_before_ins,
        "Zero local .goose-tmp-* staging entries may remain after remote INSERT"
    );

    // 2. Distributed CREATE OR REPLACE TABLE orders_sink ... AS SELECT across 2 zero-credential
    //    workers with empty default_storage_credentials (per-table credentials only).
    let stage_before_ctas = snapshot_dir_entries(&remote_stage_root);
    s3_state.clear_counts();
    let ctrl_ctas = control.clone();
    let sink_uri_ctas = sink_uri.clone();
    let (ctas_resp, after_ctas_rows) = tokio::task::spawn_blocking(move || {
        let ctas = ctrl_ctas
            .execute_sql(
                &format!(
                    "CREATE OR REPLACE TABLE orders_sink LOCATION '{sink_uri_ctas}' USING ICEBERG \
                     AS SELECT id, region, amount FROM src_rows"
                ),
                Some(10),
            )
            .unwrap();
        let verify = ctrl_ctas
            .execute_sql(
                "SELECT region, COUNT(*), SUM(amount) FROM orders_sink GROUP BY region ORDER BY region",
                Some(10),
            )
            .unwrap();
        (ctas, verify)
    })
    .await
    .unwrap();
    assert_eq!(ctas_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        after_ctas_rows.rows,
        vec![
            vec![json!("eu"), json!(2), json!(1250)],
            vec![json!("us"), json!(2), json!(3000)],
        ]
    );
    let ctas_puts = s3_state.snapshot_put_counts();
    assert!(
        ctas_puts
            .keys()
            .any(|k| k.starts_with(&format!("{sink_prefix}/data/staged-"))
                && k.ends_with(".parquet")),
        "Workers must upload CTAS Parquet files directly to S3; got PUTs: {ctas_puts:?}"
    );
    assert!(
        ctas_puts.keys().all(|k| !k.contains("/data/commit-")),
        "Coordinator must not re-upload CTAS Parquet files; got PUTs: {ctas_puts:?}"
    );
    assert_eq!(
        snapshot_dir_entries(&remote_stage_root),
        stage_before_ctas,
        "Zero local .goose-tmp-* staging entries may remain after remote CTAS"
    );

    // 3. Distributed fresh-location CTAS (Iceberg + Parquet) with Coordinator default credentials
    //    shipped on the wire to the SAME 2 zero-credential stateless workers.
    let fresh_creds = write_credentials(&["lake/fresh_ice", "lake/fresh_pq"]);
    let ctrl_fresh = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        default_storage_credentials: fresh_creds,
        ..Default::default()
    });
    let fresh_ice_uri = format!("s3://{BUCKET}/lake/fresh_ice");
    let fresh_pq_uri = format!("s3://{BUCKET}/lake/fresh_pq");
    let src_p1_b = dir.join("src_1.parquet");
    let src_p2_b = dir.join("src_2.parquet");
    let a1_b = a1.clone();
    let a2_b = a2.clone();
    s3_state.clear_counts();
    let (fresh_ice_resp, fresh_ice_rows, fresh_pq_resp, fresh_pq_rows) =
        tokio::task::spawn_blocking(move || {
            ctrl_fresh
                .catalog
                .register_parquet("src_rows", vec![src_p1_b, src_p2_b])
                .unwrap();
            ctrl_fresh
                .register_worker("w1".into(), a1_b, None, 2)
                .unwrap();
            ctrl_fresh
                .register_worker("w2".into(), a2_b, None, 2)
                .unwrap();
            let r_ice = ctrl_fresh
                .execute_sql(
                    &format!(
                        "CREATE TABLE fresh_ice LOCATION '{fresh_ice_uri}' USING ICEBERG \
                         AS SELECT id, region, amount FROM src_rows"
                    ),
                    Some(10),
                )
                .unwrap();
            let q_ice = ctrl_fresh
                .execute_sql("SELECT COUNT(*), SUM(amount) FROM fresh_ice", Some(10))
                .unwrap();
            let r_pq = ctrl_fresh
                .execute_sql(
                    &format!(
                        "CREATE TABLE fresh_pq LOCATION '{fresh_pq_uri}' USING PARQUET \
                         AS SELECT id, region, amount FROM src_rows"
                    ),
                    Some(10),
                )
                .unwrap();
            let q_pq = ctrl_fresh
                .execute_sql("SELECT COUNT(*), SUM(amount) FROM fresh_pq", Some(10))
                .unwrap();
            (r_ice, q_ice, r_pq, q_pq)
        })
        .await
        .unwrap();
    assert_eq!(fresh_ice_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(fresh_ice_rows.rows, vec![vec![json!(4), json!(4250)]]);
    assert_eq!(fresh_pq_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(fresh_pq_rows.rows, vec![vec![json!(4), json!(4250)]]);
    let fresh_puts = s3_state.snapshot_put_counts();
    assert!(
        fresh_puts
            .keys()
            .any(|k| k.starts_with("lake/fresh_ice/data/staged-") && k.ends_with(".parquet")),
        "Fresh remote Iceberg CTAS must upload directly from workers; got: {fresh_puts:?}"
    );
    assert!(
        fresh_puts
            .keys()
            .any(|k| k.starts_with("lake/fresh_pq/part-") && k.ends_with(".parquet")),
        "Fresh remote Parquet CTAS must upload directly from workers; got: {fresh_puts:?}"
    );

    // 4. Distributed remote s3:// Iceberg compaction across 2 stateless zero-credential workers
    //    (with empty default_storage_credentials on Coordinator — per-table creds only!). Insert
    //    twice into `orders_compact` (which also carries a Puffin v3 DV) so each partition has
    //    multiple small files + a deletion vector to absorb.
    let compact_before_staging = snapshot_dir_entries(&remote_compact_root);
    let ctrl_cmp = control.clone();
    let (rows_before_compact, compact_report, rows_after_compact) = {
        let s3_state_ref = Arc::clone(&s3_state);
        tokio::task::spawn_blocking(move || {
            ctrl_cmp
                .execute_sql(
                    "INSERT INTO orders_compact SELECT id, region, amount FROM src_rows",
                    Some(10),
                )
                .unwrap();
            ctrl_cmp
                .execute_sql(
                    "INSERT INTO orders_compact SELECT id + 100, region, amount FROM src_rows",
                    Some(10),
                )
                .unwrap();
            let before = ctrl_cmp
                .execute_sql(
                    "SELECT region, COUNT(*), SUM(amount) FROM orders_compact GROUP BY region ORDER BY region",
                    Some(10),
                )
                .unwrap();
            s3_state_ref.clear_counts();
            let rep = ctrl_cmp
                .execute_sql(
                    "OPTIMIZE TABLE orders_compact WITH (MIN_FILE_SIZE '1MiB', TARGET_FILE_SIZE '16MiB')",
                    Some(1),
                )
                .unwrap();
            let after = ctrl_cmp
                .execute_sql(
                    "SELECT region, COUNT(*), SUM(amount) FROM orders_compact GROUP BY region ORDER BY region",
                    Some(10),
                )
                .unwrap();
            (before, rep, after)
        })
        .await
        .unwrap()
    };
    assert_eq!(compact_report.routing_mode, RoutingMode::DistributedCluster);
    assert!(compact_report.rows[0][2].as_u64().unwrap() >= 5);
    assert!(
        compact_report.rows[0][3].as_u64().unwrap() < compact_report.rows[0][2].as_u64().unwrap()
    );
    assert_eq!(rows_after_compact.rows, rows_before_compact.rows);
    let compact_puts = s3_state.snapshot_put_counts();
    assert!(
        compact_puts.keys().any(
            |k| k.starts_with(&format!("{compact_prefix}/data/compact-"))
                && k.ends_with(".parquet")
        ),
        "Remote compaction workers must upload compacted Parquet files directly to S3; got PUTs: {compact_puts:?}"
    );
    assert_eq!(
        snapshot_dir_entries(&remote_compact_root),
        compact_before_staging,
        "Zero local /tmp remote compaction staging entries may remain"
    );

    w1.stop();
    w2.stop();
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[test]
fn goose_file_sink_and_scan_with_two_catalog_free_workers() {
    let work = TestDir::new("goose_db");
    let dir = work.join("rows_dataset");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    });
    control
        .execute_sql(
            &format!(
                "CREATE TABLE rows_t USING GOOSE LOCATION '{}' AS SELECT 41::BIGINT AS id",
                dir.display()
            ),
            None,
        )
        .unwrap();
    control
        .execute_sql("INSERT INTO rows_t VALUES (1::BIGINT)", None)
        .unwrap();
    let sql = format!("SELECT SUM(id) FROM '{}'", dir.display());
    let local = control.execute_sql(&sql, Some(10)).unwrap();
    assert_eq!(local.rows, vec![vec![json!(42)]]);
    let mut workers = Vec::new();
    for i in 0..2 {
        let worker = crate::common::start_local_worker(2);
        control
            .register_worker(format!("goose-{i}"), worker.addr(), None, 2)
            .unwrap();
        workers.push(worker);
    }
    let distributed = control.execute_sql(&sql, Some(10)).unwrap();
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(distributed.rows, local.rows);
    for worker in &mut workers {
        worker.stop();
    }
    std::fs::remove_dir_all(work).unwrap();
}

#[test]
fn generated_ranges_and_temp_tables_run_with_two_workers() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    });
    let sql = "SELECT COUNT(*), SUM(id) FROM range(200000) AS r(id)";
    let local = control.execute_sql(sql, Some(2)).unwrap();
    assert_eq!(local.rows, vec![vec![json!(200000), json!(19999900000i64)]]);
    let mut workers = Vec::new();
    for i in 0..2 {
        let worker = crate::common::start_local_worker(2);
        control
            .register_worker(format!("range-{i}"), worker.addr(), None, 2)
            .unwrap();
        workers.push(worker);
    }
    let distributed = control.execute_sql(sql, Some(2)).unwrap();
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(distributed.rows, local.rows);
    let ctas = control
        .execute_sql(
            "CREATE TEMP TABLE t AS SELECT id FROM range(100000) AS r(id)",
            Some(2),
        )
        .unwrap();
    assert_eq!(ctas.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(ctas.rows[0][0], json!(100000));
    assert_eq!(
        control.catalog.get_table("t").unwrap().kind.as_str(),
        "temp"
    );
    control
        .execute_sql("INSERT OVERWRITE t VALUES (40 + 2), (1::BIGINT)", None)
        .unwrap();
    control
        .execute_sql("INSERT INTO t VALUES (3 + 4)", None)
        .unwrap();
    let found = control
        .execute_sql("SELECT id FROM t ORDER BY id", Some(10))
        .unwrap();
    assert_eq!(
        found.rows,
        vec![vec![json!(1)], vec![json!(7)], vec![json!(42)]]
    );
    control.execute_sql("DESCRIBE t", Some(5)).unwrap();
    control.execute_sql("DROP TEMP TABLE t", None).unwrap();
    assert!(control.catalog.get_table("t").is_none());
    for worker in &mut workers {
        worker.stop();
    }
}

fn directory_warehouse(
    config: ControlPlaneConfig,
    dir: &std::path::Path,
    create: bool,
) -> ControlPlane {
    if create {
        std::fs::create_dir_all(dir).unwrap();
    }
    let control = ControlPlane::new(config);
    control
        .reload_workspace(Some(&dir.to_string_lossy()), None)
        .unwrap();
    control.session_overlay()
}

#[test]
fn native_warehouse_replacement_preserves_other_physical_tables() {
    let work = TestDir::new("shared_goose_warehouse");
    let dir = work.join("warehouse");
    std::fs::create_dir_all(&dir).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        warehouse_location: Some(dir.to_string_lossy().into_owned()),
        ..Default::default()
    });
    control
        .execute_sql(
            "CREATE TABLE customers USING GOOSE AS SELECT 42 AS id",
            None,
        )
        .unwrap();
    control
        .execute_sql(
            "CREATE OR REPLACE TABLE orders USING GOOSE AS SELECT 7 AS id",
            None,
        )
        .unwrap();
    drop(control);
    let reopened = directory_warehouse(ControlPlaneConfig::default(), &dir, false);
    for (name, id) in [("customers", 42), ("orders", 7)] {
        assert_eq!(
            reopened
                .execute_sql(&format!("SELECT id FROM {name}"), Some(10))
                .unwrap()
                .rows,
            vec![vec![json!(id)]]
        );
    }
}

#[test]
fn attached_directory_warehouse_confines_paths_and_reopens_goose_tables() {
    let work = TestDir::new("goose_warehouse");
    let dir = work.join("warehouse");
    let sibling = work.join("outside.csv");
    std::fs::write(&sibling, "id\n5\n").unwrap();
    let control = directory_warehouse(ControlPlaneConfig::default(), &dir, true);
    for sql in [
        "CREATE TABLE t(id BIGINT NOT NULL) USING GOOSE",
        "INSERT INTO t VALUES (3+4), (9)",
        "CREATE TABLE t_copy USING GOOSE AS SELECT id FROM t",
        "INSERT OVERWRITE t VALUES (10)",
    ] {
        control.execute_sql(sql, Some(10)).unwrap();
    }
    let scan = format!("SELECT * FROM read_csv('{}')", sibling.display());
    assert!(control.execute_sql(&scan, Some(10)).is_err());
    let outside = work.join("outside.goose");
    assert!(
        control
            .execute_sql(&format!("COPY (SELECT 1) TO '{}'", outside.display()), None)
            .is_err()
    );
    assert!(!outside.exists());
    control
        .execute_sql("DROP TABLE t_copy PURGE", None)
        .unwrap();
    assert!(
        !control
            .catalog_view()
            .tables
            .iter()
            .any(|rec| rec.name == "t_copy" || rec.name == "main.t_copy")
    );
    assert!(control.execute_sql("SELECT * FROM t_copy", None).is_err());
    drop(control);
    let reopened = directory_warehouse(ControlPlaneConfig::default(), &dir, false);
    assert_eq!(
        reopened
            .execute_sql("SELECT id FROM t", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(10)]]
    );
    assert!(
        !reopened
            .catalog_view()
            .tables
            .iter()
            .any(|rec| rec.name == "main.t_copy")
    );
    drop(reopened);
    std::fs::remove_dir_all(work).unwrap();
}

#[test]
fn goose_write_options_survive_local_and_distributed_appends() {
    let work = TestDir::new("goose_write_options");
    let dir = work.join("warehouse");
    let config = ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    };
    let control = directory_warehouse(config.clone(), &dir, true);
    control
        .execute_sql(
            "CREATE TABLE measurements(id BIGINT NOT NULL ENCODING 'delta', label VARCHAR NOT NULL ENCODING 'plain' COMPRESSION 'lz4') USING GOOSE WITH (
                profile = 'compact_archive', compression = 'zstd(1)',
                row_group_size = 65536, target_column_chunk_bytes = 32768, row_group_rows = 4096
            )",
            None,
        )
        .unwrap();
    let local = control
        .execute_sql(
            "INSERT INTO measurements VALUES (-1, 'first'), (-2, 'second')",
            None,
        )
        .unwrap();
    assert_eq!(local.routing_mode, RoutingMode::LocalScaleUp);
    drop(control);

    let assert_stripes = |expected_rows: u64, full_stripes: usize| {
        let table_dir = dir.join("measurements");
        let mut parts: Vec<String> = std::fs::read_dir(&table_dir)
            .unwrap()
            .map(|e| e.unwrap().path().to_string_lossy().into_owned())
            .filter(|p| p.ends_with(".goose"))
            .collect();
        parts.sort();
        assert!(!parts.is_empty());
        let src = goose_lakehouse::GooseTableSource::open_locations(
            "measurements",
            parts.clone(),
            StorageCredentials::default(),
        )
        .unwrap();
        assert_eq!(
            *src.write_options(),
            goose_lakehouse::GooseWriteOptions {
                profile: goose_io::EncoderProfile::CompactArchive,
                column_options: [
                    (
                        "id".into(),
                        goose_lakehouse::GooseColumnWriteOptions {
                            encoding: Some("delta".into()),
                            ..Default::default()
                        }
                    ),
                    (
                        "label".into(),
                        goose_lakehouse::GooseColumnWriteOptions {
                            encoding: Some("plain".into()),
                            compression: Some("lz4".into())
                        }
                    ),
                ]
                .into(),
                compression: Some("zstd(1)".into()),
                target_stripe_bytes: Some(65536),
                target_column_chunk_bytes: Some(32768),
                stripe_rows: Some(4096),
                page_rows: None,
            }
        );
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
            .unwrap();
        let rows: Vec<u64> = morsels.iter().map(|m| m.estimated_rows() as u64).collect();
        assert_eq!(rows.iter().sum::<u64>(), expected_rows);
        assert!(rows.iter().all(|&n| n <= 4096));
        assert!(
            rows.iter().filter(|&&n| n == 4096).count() >= full_stripes,
            "{rows:?}"
        );
        let payload = src.encode_stage_source(&[]).unwrap().unwrap();
        assert!(!payload.is_empty());
    };
    assert_stripes(2, 0);

    let control = directory_warehouse(config, &dir, false);
    let mut workers = Vec::new();
    for i in 0..2 {
        let worker = crate::common::start_local_worker(2);
        control
            .register_worker(format!("goose-encoding-{i}"), worker.addr(), None, 2)
            .unwrap();
        workers.push(worker);
    }
    let distributed = control
        .execute_sql(
            "INSERT INTO measurements SELECT id, 'bulk' FROM range(100000) AS r(id)",
            None,
        )
        .unwrap();
    assert_eq!(distributed.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(distributed.sink_summary.unwrap().rows_written, 100000);
    assert_stripes(100002, 22);

    let sql = format!(
        "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM '{}'",
        dir.join("measurements").display()
    );
    assert_eq!(
        control.execute_sql(&sql, Some(1)).unwrap().rows,
        vec![vec![
            json!(100002),
            json!(4999949997i64),
            json!(-2),
            json!(99999)
        ]]
    );
    for worker in &mut workers {
        worker.stop();
    }
    drop(control);
    std::fs::remove_dir_all(work).unwrap();
}

#[test]
fn goose_ctas_and_copy_validate_write_options_before_publication() {
    let work = TestDir::new("goose_invalid_write_options");
    let dir = work.join("warehouse");
    let output = work.join("copy.goose");
    let control = directory_warehouse(
        ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        },
        &dir,
        true,
    );

    for sql in [
        "CREATE TABLE invalid(id BIGINT) USING GOOSE WITH (encoding = 'unknown')".to_owned(),
        "CREATE TABLE invalid USING GOOSE WITH (row_group_rows = 1048577) AS SELECT 1 AS id"
            .to_owned(),
        "CREATE TABLE invalid USING GOOSE WITH (page_rows = 0) AS SELECT 1 AS id".to_owned(),
        "CREATE TABLE invalid USING GOOSE WITH (page_rows = 1048577) AS SELECT 1 AS id".to_owned(),
        format!(
            "COPY (SELECT 1 AS id) TO '{}' WITH (FORMAT PARQUET, PAGE_ROWS 4096)",
            work.join("invalid.parquet").display()
        ),
        format!(
            "COPY (SELECT 1 AS id) TO '{}' WITH (COMPRESSION 'zstd(23)')",
            output.display()
        ),
    ] {
        let err = control.execute_sql(&sql, None).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql, "{sql}: {err}");
    }
    assert!(control.catalog.get_table("invalid").is_none());
    assert!(!output.exists());

    control
        .execute_sql(
            "CREATE TABLE derived USING GOOSE WITH ('encoding.id' = 'for', compression = 'snappy', row_group_rows = 3, page_rows = 2)
        AS SELECT id FROM range(8) AS r(id)",
            None,
        )
        .unwrap();
    control
        .execute_sql(
            &format!(
                "COPY (SELECT id FROM derived) TO '{}' WITH ('encoding.id' = 'plain', COMPRESSION 'none', ROW_GROUP_ROWS 3, PAGE_ROWS 4)",
                output.display()
            ),
            None,
        )
        .unwrap();

    let derived_parts: Vec<String> = std::fs::read_dir(dir.join("derived"))
        .unwrap()
        .map(|e| e.unwrap().path().to_string_lossy().into_owned())
        .filter(|p| p.ends_with(".goose"))
        .collect();
    let derived = goose_lakehouse::GooseTableSource::open_locations(
        "derived",
        derived_parts,
        StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        derived.write_options().column_options["id"]
            .encoding
            .as_deref(),
        Some("for")
    );
    assert_eq!(derived.write_options().page_rows, Some(2));
    assert_eq!(
        derived.write_options().compression.as_deref(),
        Some("snappy")
    );
    let copied = goose_lakehouse::GooseFile::open_location(
        &output.to_string_lossy(),
        StorageCredentials::default(),
    )
    .unwrap()
    .open_table("copy");
    assert_eq!(copied.write_options().stripe_rows, Some(3));
    assert_eq!(copied.write_options().page_rows, Some(4));
    assert_eq!(
        copied.write_options().column_options["id"]
            .encoding
            .as_deref(),
        Some("plain")
    );
    assert_eq!(copied.write_options().compression.as_deref(), Some("none"));
    assert_eq!(
        copied
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(8)
    );
    std::fs::remove_dir_all(work).unwrap();
}

#[test]
fn iceberg_column_options_reach_workers_and_survive_compaction_and_replace() {
    let dir = TestDir::new("iceberg_column_options");
    let table = dir.join("options");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    });
    control.execute_sql(&format!(
        "CREATE TABLE policies(\"Id.x\" BIGINT ENCODING 'delta' COMPRESSION 'snappy', label VARCHAR ENCODING 'dictionary') USING iceberg LOCATION '{}' WITH (compression='none', profile='compact_archive', row_group_rows=256)",
        table.display()), None).unwrap();
    let mut workers = Vec::new();
    for id in 0..2 {
        let worker = crate::common::start_local_worker(2);
        control
            .register_worker(format!("option-worker-{id}"), worker.addr(), None, 2)
            .unwrap();
        workers.push(worker);
    }
    let inserted = control
        .execute_sql(
            "INSERT INTO policies SELECT id, CAST(id AS VARCHAR) FROM range(4096) AS r(id)",
            None,
        )
        .unwrap();
    assert_eq!(inserted.routing_mode, RoutingMode::DistributedCluster);
    let verify = || {
        let src = goose_lakehouse::IcebergTableSource::open("policies", &table, None).unwrap();
        let options = src.write_options().unwrap();
        assert_eq!(
            options.column_options["Id.x"].encoding.as_deref(),
            Some("delta")
        );
        assert_eq!(options.column_options.len(), 2);
        assert_eq!(
            options.column_options["Id.x"].compression.as_deref(),
            Some("snappy")
        );
        assert_eq!(
            options.column_options["label"].encoding.as_deref(),
            Some("dictionary")
        );
        assert_eq!(options.column_options["label"].compression, None);
        assert_eq!(options.compression.as_deref(), Some("none"));
        assert_eq!(options.row_group_rows, Some(256));
        let files = src.try_data_files().unwrap();
        assert!(!files.is_empty());
        for file in &files {
            let (_, meta) = src.load_cached_parquet_metadata(&file.file_path).unwrap();
            for group in meta.row_groups() {
                assert!(group.num_rows() <= 256);
                let id = group.column(0);
                assert!(
                    id.encodings()
                        .any(|e| e.to_string() == "DELTA_BINARY_PACKED")
                );
                assert_eq!(id.compression().to_string(), "SNAPPY");
                assert!(id.dictionary_page_offset().is_none());
                let label = group.column(1);
                assert!(label.dictionary_page_offset().is_some());
                assert_eq!(label.compression().to_string(), "UNCOMPRESSED");
            }
        }
        src.current_snapshot_id().unwrap()
    };
    let before = verify();
    let compact = control
        .execute_sql(
            "OPTIMIZE TABLE policies WITH (FORCE true, PROFILE balanced)",
            None,
        )
        .unwrap();
    assert_eq!(compact.routing_mode, RoutingMode::DistributedCluster);
    let after = verify();
    assert!(after > 0);
    assert_ne!(after, before);
    assert_eq!(
        control
            .execute_sql("SELECT COUNT(*), SUM(\"Id.x\") FROM policies", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(4096), json!(8386560)]]
    );
    control
        .execute_sql(
            &format!(
                "CREATE OR REPLACE TABLE policies (fresh BIGINT) USING iceberg LOCATION '{}'",
                table.display()
            ),
            None,
        )
        .unwrap();
    let replaced = goose_lakehouse::IcebergTableSource::open("policies", &table, None).unwrap();
    let replaced_options = replaced.write_options().unwrap();
    // Replacement inherits table properties, including old column options; new columns have none.
    assert!(replaced_options.column_options.contains_key("Id.x"));
    assert!(!replaced_options.column_options.contains_key("fresh"));
    for worker in &mut workers {
        worker.stop();
    }
}

#[test]
fn parquet_keeps_ctas_options_on_insert_after_catalog_refresh() {
    use goose_ir::SinkFormat;
    let dir = TestDir::new("catalog_column_options");
    let plane = || {
        ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        })
    };
    let format = SinkFormat::Parquet;
    let control = plane();
    let path = dir.join(format.to_string());
    let location = path.to_str().unwrap();
    control.execute_sql(&format!(
            "CREATE TABLE settings (id BIGINT ENCODING 'delta' COMPRESSION 'snappy') USING {format} LOCATION '{location}' AS SELECT 1"
        ), None).unwrap();

    let external = plane();
    external
        .catalog
        .register_sink_location("other", location, format, vec![], Default::default())
        .unwrap();
    external
        .execute_sql("INSERT INTO other VALUES (2)", None)
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT COUNT(*) FROM settings", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(2)]]
    );
    let before: BTreeSet<_> = goose_lakehouse::discover_parquet_files(&path)
        .unwrap()
        .into_iter()
        .collect();
    control
        .execute_sql("INSERT INTO settings VALUES (3)", None)
        .unwrap();
    let after: BTreeSet<_> = goose_lakehouse::discover_parquet_files(&path)
        .unwrap()
        .into_iter()
        .collect();
    let added: Vec<_> = after.difference(&before).collect();
    assert!(!added.is_empty());
    let store = goose_io::open_store_for_location(location, Default::default()).unwrap();
    for file in added {
        let (_, meta) =
            goose_io::load_parquet_metadata_from_store(&store, file.to_str().unwrap()).unwrap();
        for group in meta.row_groups() {
            let id = group.column(0);
            assert_eq!(id.compression().to_string(), "SNAPPY");
            assert!(
                id.encodings()
                    .any(|e| e.to_string() == "DELTA_BINARY_PACKED")
            );
        }
    }
    assert_eq!(
        control
            .execute_sql("SELECT SUM(id) FROM settings", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(6)]]
    );
}

fn native_directory(work: &Path) -> ControlPlane {
    let control = common::local_coordinator(2, u64::MAX);
    let workspace = common::workspace(&format!(
        r#"[defaults]
catalog="files"
[catalogs.files]
type="directory"
uri='{}'
read_only=false"#,
        work.display()
    ));
    control.reload_workspace(None, Some(&workspace)).unwrap();
    let control = control.session_overlay();
    control
        .execute_sql(
            "CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id",
            None,
        )
        .unwrap();
    control
}

#[test]
fn native_directory_show_tables_lists_qualified_creation_once() {
    let work = TestDir::new("native_show_tables");
    let control = native_directory(&work);
    let tables = control.execute_sql("SHOW TABLES", Some(10)).unwrap();
    assert_eq!(tables.rows.len(), 1);
    assert_eq!(tables.rows[0][0], json!("events"));
}

#[test]
fn native_directory_copy_refreshes_registered_and_discovered_names() {
    let work = TestDir::new("native_copy");
    let control = native_directory(&work);
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT GOOSE, OVERWRITE true)",
                work.join("events").display()
            ),
            None,
        )
        .unwrap();
    for name in ["events", "files.events"] {
        assert_eq!(
            control
                .execute_sql(&format!("SELECT id FROM {name}"), Some(10))
                .unwrap()
                .rows,
            vec![vec![json!(7)]]
        );
    }
}

#[test]
fn native_copy_invalidates_another_sessions_registered_reader() {
    let work = TestDir::new("native_session_copy");
    let control = common::local_coordinator(2, u64::MAX);
    let workspace = common::workspace(&format!(
        r#"[defaults]
catalog="files"
[catalogs.files]
type="directory"
uri='{}'
read_only=false"#,
        work.display()
    ));
    control.reload_workspace(None, Some(&workspace)).unwrap();
    let a = control.session_overlay();
    let b = control.session_overlay();
    a.execute_sql(
        "CREATE TABLE files.events USING GOOSE AS SELECT 42 AS id",
        None,
    )
    .unwrap();
    b.execute_sql(
        &format!(
            "COPY (SELECT 7 AS id) TO '{}' WITH (FORMAT GOOSE, OVERWRITE true)",
            work.join("events").display()
        ),
        None,
    )
    .unwrap();
    for name in ["files.events", "events"] {
        assert_eq!(
            a.execute_sql(&format!("SELECT id FROM {name}"), Some(10))
                .unwrap()
                .rows,
            vec![vec![json!(7)]]
        );
    }
    a.execute_sql(
        "INSERT OVERWRITE files.events SELECT id + 1 FROM files.events",
        None,
    )
    .unwrap();
    assert_eq!(
        b.execute_sql("SELECT id FROM files.events", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(8)]]
    );
}
