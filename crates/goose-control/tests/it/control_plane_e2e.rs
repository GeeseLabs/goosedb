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

use asyncband::shutdown as async_shutdown;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::http_post_json;
use goose_control::http_request;
use goose_exec::ExecutionConfig;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_lakehouse::iceberg::rest_client::IcebergRestClient;
use serde_json::Value;
use serde_json::json;

use crate::common;
use crate::common::orders::write_orders_and_customers;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::rows_from_columns;
use crate::worker_fixture::local_worker;

#[test]
fn failed_catalog_sync_keeps_reachable_worker_out_of_routing() {
    let dir = TestDir::new("failed_sync");
    let (orders, _) = write_orders_and_customers(&dir);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        num_threads: 2,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders])
        .unwrap();

    // Unreachable worker address cannot enter routing.
    assert!(
        control
            .register_worker("unreachable".into(), "127.0.0.1:1".into(), None, 2)
            .is_err()
    );
    assert!(control.cluster.healthy_workers().is_empty());
    assert!(control.cluster.heartbeat("unreachable", 0, None).is_err());

    let worker = crate::common::start_local_worker(2);
    let register = || control.register_worker("worker".into(), worker.addr(), None, 2);
    register().unwrap();
    assert_eq!(control.cluster.healthy_workers().len(), 1);

    worker.begin_drain();
    assert!(register().is_err());
    assert!(control.cluster.healthy_workers().is_empty());
    drop(worker);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_coordinator_workers_adaptive_routing_and_metrics_e2e() {
    let dir = TestDir::new("cluster_routing");
    let (orders_path, cust_path) = write_orders_and_customers(&dir);

    // 16 MiB initially -> LocalScaleUp
    let control = common::local_coordinator(2, 16 * 1024 * 1024);
    control
        .catalog
        .register_parquet("orders", vec![orders_path])
        .unwrap();
    control
        .catalog
        .register_parquet("customers", vec![cust_path])
        .unwrap();

    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let base = http_server.url();

    // Start 2 catalog-free TCP WorkerNodes (zero catalog state; stage splits arrive per query).
    let mut w1 = common::start_local_worker(2);
    let mut w2 = common::start_local_worker(2);

    // Register workers via HTTP API
    for (wid, addr) in [("w1", w1.addr()), ("w2", w2.addr())] {
        let resp = http_post_json(
            &format!("{base}/api/v1/internal/worker/register"),
            &json!({
                "worker_id": wid,
                "rpc_addr": addr,
                "cpu_cores": 2,
                "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
                "engine_version": goose_control::ENGINE_VERSION
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);

        let registered: Value = serde_json::from_slice(&resp.body).unwrap();
        let generation = registered["generation"].as_str().unwrap();
        let hb = http_post_json(
            &format!("{base}/api/v1/internal/worker/heartbeat"),
            &json!({ "worker_id": wid, "generation": generation, "active_tasks": 0, "cpu_cores": 2 }),
        )
        .await
        .unwrap();
        assert_eq!(hb.status, 200);
    }

    let sql = "SELECT o.o_region, COUNT(*) AS cnt, SUM(o.o_amount) AS sum_amt \
               FROM orders o JOIN customers c ON o.o_cust = c.c_id \
               GROUP BY o.o_region ORDER BY o.o_region";

    // A. Below scale-out threshold (16 MiB) -> MUST run LocalScaleUp
    let local_resp = crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": sql }))
        .await
        .unwrap();
    assert_eq!(local_resp.status, 200);
    let local_json: Value = serde_json::from_slice(&local_resp.body).unwrap();
    assert_eq!(local_json["routing_mode"], "LocalScaleUp");

    // B. Lower threshold to 1 byte -> MUST route DistributedCluster across the 2 live workers!
    control.cluster.set_scale_out_threshold_bytes(1);
    let copy_plan = |path: &str| {
        control
            .explain_sql(&format!(
                "COPY (SELECT o_id FROM orders) TO '{path}' WITH (FORMAT GOOSE)"
            ))
            .unwrap()
            .recommended_routing
    };
    assert_eq!(
        copy_plan("./output.goose"),
        goose_control::RoutingMode::DistributedCluster
    );
    assert_eq!(
        copy_plan(dir.join("output.goose").to_str().unwrap()),
        goose_control::RoutingMode::DistributedCluster
    );
    let dist_resp = crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": sql }))
        .await
        .unwrap();
    assert_eq!(dist_resp.status, 200);
    let dist_json: Value = serde_json::from_slice(&dist_resp.body).unwrap();
    assert_eq!(dist_json["routing_mode"], "DistributedCluster");
    assert_eq!(local_json["rows"], dist_json["rows"]);
    assert_eq!(dist_json["total_rows"], 3);

    // This stage scans the same Parquet table twice, with a distinct filter on each scan.
    let union_sql = "SELECT o_id FROM orders WHERE o_id < 350 \
                     UNION ALL SELECT o_id FROM orders WHERE o_id >= 250";
    let request = json!({"sql": union_sql});
    let distributed: Value = serde_json::from_slice(
        &crate::common::run_job(&format!("{base}/api/v1/jobs"), &request)
            .await
            .unwrap()
            .body,
    )
    .unwrap();
    assert_eq!(
        distributed["routing_mode"], "DistributedCluster",
        "{distributed}"
    );
    control.cluster.set_scale_out_threshold_bytes(u64::MAX);
    let local: Value = serde_json::from_slice(
        &crate::common::run_job(&format!("{base}/api/v1/jobs"), &request)
            .await
            .unwrap()
            .body,
    )
    .unwrap();
    control.cluster.set_scale_out_threshold_bytes(1);
    let sorted_rows = |result: &Value| {
        let mut ids: Vec<_> = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row[0].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(distributed["total_rows"], 700, "{distributed}");
    assert_eq!(sorted_rows(&distributed), sorted_rows(&local));

    let memory_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let memory_batch = rows_from_columns(&memory_schema, &[&[ScalarValue::Int64(1)]]);
    control
        .catalog
        .register_memory("local_ids", memory_schema, vec![memory_batch]);
    let response = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT o.o_id FROM orders o JOIN local_ids l ON o.o_id = l.id"
        }),
    )
    .await
    .unwrap();
    let result: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result["routing_mode"], "LocalScaleUp", "{result}");
    assert_eq!(result["rows"], json!([[1]]));

    // Use a live registration so a missing worker cannot explain these 404s.
    let old_slots = http_request(
        "GET",
        &format!("{base}/api/v1/cluster/worker-slots?worker_id=w1"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(old_slots.status, 404);
    let old_drain = http_post_json(&format!("{base}/api/v1/admin/workers/w1/drain"), &json!({}))
        .await
        .unwrap();
    assert_eq!(old_drain.status, 404);

    // A rejected job request names the offending field.
    let unknown = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({"sql": "SELECT 1", "bogus": 1}),
    )
    .await
    .unwrap();
    assert_eq!(unknown.status, 400);
    assert!(String::from_utf8_lossy(&unknown.body).contains("`bogus`"));

    // Inspect the registered instance before draining it.
    let url = format!("{base}/api/v1/workers/w1");
    let slots = http_request("GET", &format!("{url}?after=0"), None, &[])
        .await
        .unwrap();
    assert_eq!(slots.status, 200);
    let slots: Value = serde_json::from_slice(&slots.body).unwrap();
    assert_eq!(slots["worker_id"], "w1");
    assert!(slots["capacity"].as_u64().unwrap() > 0);
    assert!(slots["drivers"].is_array());
    assert!(slots["events"].is_array());
    let bad_cursor = http_request("GET", &format!("{url}?after=bad"), None, &[])
        .await
        .unwrap();
    assert_eq!(bad_cursor.status, 400);

    for body in [
        json!({"state":"offline"}),
        json!({"state":"draining","generation":-1}),
        json!({}),
    ] {
        let bad = http_request("PATCH", &url, Some(body.to_string().as_bytes()), &[])
            .await
            .unwrap();
        assert_eq!(bad.status, 400);
        assert_eq!(
            serde_json::from_slice::<Value>(&bad.body).unwrap()["error"]["code"],
            "invalid_request"
        );
    }
    let drain = http_request("PATCH", &url, Some(br#"{"state":"draining"}"#), &[])
        .await
        .unwrap();
    assert_eq!(drain.status, 200);
    let drained: Value = serde_json::from_slice(&drain.body).unwrap();
    assert_eq!(drained["state"], "Draining");
    assert_eq!(drained["instance_id"], slots["instance_id"]);
    let generation = drained["generation"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    for (value, status) in [
        (json!(generation.wrapping_add(1)), 404),
        (json!(generation), 200),
        (drained["generation"].clone(), 200),
    ] {
        let patch = json!({"state":"draining","generation":value}).to_string();
        let response = http_request("PATCH", &url, Some(patch.as_bytes()), &[])
            .await
            .unwrap();
        assert_eq!(response.status, status);
    }

    let cluster_resp = http_request("GET", &format!("{base}/api/v1/cluster"), None, &[])
        .await
        .unwrap();
    assert_eq!(cluster_resp.status, 200);
    let cluster_json: Value = serde_json::from_slice(&cluster_resp.body).unwrap();
    assert_eq!(cluster_json["metrics"]["healthy_workers"], 1);
    assert_eq!(cluster_json["metrics"]["draining_workers"], 1);

    assert!(cluster_json["cache"].get("coordinator").is_some());
    assert!(cluster_json["cache"]["workers"].is_object());
    let metrics = &cluster_json["metrics"];
    assert_eq!(metrics["active_queries"], 0);
    assert_eq!(metrics["queued_queries"], 0);

    let metrics_prom = http_request("GET", &format!("{base}/metrics"), None, &[])
        .await
        .unwrap();
    assert_eq!(metrics_prom.status, 200);
    let prom_txt = String::from_utf8(metrics_prom.body).unwrap();
    assert!(prom_txt.contains("goose_healthy_workers 1"));
    assert!(prom_txt.contains("goose_draining_workers 1"));
    assert!(!prom_txt.contains("goose_desired_workers"));
    assert!(!prom_txt.contains("goose_scale_to_zero_ready"));

    w1.stop();
    w2.stop();
    http_server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_iceberg_rest_catalog_discovery_query_and_maintenance_e2e() {
    let dir = TestDir::new("iceberg_rest");
    let ice_dir = dir.join("events_iceberg");

    let schema = Schema::new(vec![
        Field::new("ev_id", DataType::Int64, false),
        Field::new("ev_val", DataType::Float64, false),
        Field::new("ev_date", DataType::Date32, false),
    ]);
    let mk_batch = |start: i64, date_str: &str| {
        let day = parse_date32(date_str).unwrap();
        let ids: Vec<ScalarValue> = (start..start + 50).map(ScalarValue::Int64).collect();
        let vals: Vec<ScalarValue> = (0..50)
            .map(|i| ScalarValue::Float64((i + 1) as f64))
            .collect();
        let dates = vec![ScalarValue::Date32(day); 50];
        rows_from_columns(&schema, &[&ids, &vals, &dates])
    };

    // Write 2 partitioned Iceberg v2 data files (2023 & 2024) + 2 positional deletes on file 1
    // (2024)
    IcebergTableWriter::write_table(
        &ice_dir,
        &schema,
        &[mk_batch(0, "2023-06-01"), mk_batch(50, "2024-06-01")],
        Some(PartitionConfig {
            source_col: "ev_date".into(),
            partition_field_name: "ev_year".into(),
            transform: PartitionTransform::Year,
        }),
        256,
        &[(1, vec![0, 1])],
    )
    .unwrap();

    let meta_file = ice_dir.join("metadata").join("v1.metadata.json");
    assert!(meta_file.exists());
    let meta_uri = format!("file://{}", meta_file.to_string_lossy());

    // Launch mock Iceberg REST Catalog server
    let meta_uri_bg = meta_uri.clone();
    let rest = common::mock_rest::MockIcebergRestServer::start(move |_, _, path, req_str| {
    assert_eq!(req_str.to_ascii_lowercase().contains("x-iceberg-access-delegation: vended-credentials"),path.ends_with("/tables/events"));
    match path {
        "/v1/config" => (200, json!({"defaults": {}, "overrides": {}}).to_string()),
        "/v1/namespaces" => (200, json!({"namespaces": [["analytics", "events_db"]]}).to_string()),
        "/v1/namespaces/analytics%1Fevents_db/tables" => (
            200,
            json!({"identifiers": [{"namespace": ["analytics", "events_db"], "name": "events"}]}).to_string(),
        ),
        path if path.contains("/views") => (405, json!({"error":"unsupported"}).to_string()),
        "/v1/namespaces/analytics%1Fevents_db/tables/events" => (
            200,
            json!({"metadata-location":meta_uri_bg,"config":{"s3.access-key-id":"fixture-default-id","s3.secret-access-key":"fixture-default-key"},
            "storage-credentials":[{"prefix":"s3://test-bucket/events","config":{"s3.access-key-id":"fixture-scope-id","s3.secret-access-key":"fixture-scope-key","s3.session-token":"fixture-scope-token","s3.region":"fixture-region","s3.endpoint":"http://localhost","expiration-time":"2000000000000"}}]}).to_string(),
        ),
        _ => (404, json!({"error": "not found"}).to_string()),
    }
    }).await;
    let rest_addr = rest.addr;

    let rest_url = format!("http://{rest_addr}");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "serve".into(),
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(200)),
        goose_control::JobOptions::default(),
    )
    .unwrap();

    let client = IcebergRestClient::new(&rest_url);
    control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(&format!(
                r#"[defaults]
catalog="remote"
[catalogs.remote]
type="iceberg_rest"
uri="{rest_url}"
read_only=false"#
            ))),
        )
        .unwrap();
    let inspector = control.clone();
    let discovered = tokio::task::spawn_blocking(move || inspector.catalog_view())
        .await
        .unwrap();
    assert_eq!(discovered.tables.len(), 1);
    assert_eq!(
        discovered.tables[0].name,
        "remote.analytics.events_db.events"
    );

    let needles = [
        "fixture-scope-id",
        "fixture-default-id",
        "fixture-scope-key",
        "fixture-default-key",
        "fixture-scope-token",
    ];
    let clean = |s: &str| assert!(needles.iter().all(|needle| !s.contains(needle)));
    clean(&format!(
        "{:?}",
        client
            .load_table("analytics\x1fevents_db", "events")
            .await
            .unwrap()
    ));
    let (_, grants) = client
        .load_registration("analytics\x1fevents_db", "events")
        .await
        .unwrap();
    clean(&format!("{grants:?}"));
    let file = "s3://test-bucket/events/part.parquet";
    clean(&format!(
        "{:?}",
        grants.for_location(file, 1).unwrap().config
    ));
    assert_eq!(
        grants.for_location(file, 1).unwrap().config["s3.session-token"],
        "fixture-scope-token"
    );
    assert!(grants.for_location(file, 2_000_000_000_000).is_none());
    assert!(
        grants
            .for_location("s3://test-bucket/events2/file", 1)
            .is_none()
    );
    assert!(
        grants
            .for_location("s3://test-bucket/events/../other", 1)
            .is_none()
    );
    assert_eq!(
        grants
            .for_location(&ice_dir.join("data/a").to_string_lossy(), 1)
            .unwrap()
            .config["s3.access-key-id"],
        "fixture-default-id"
    );

    // Workers are catalog-free and receive pre-pruned stage splits + vended credentials per stage.
    let mut worker = local_worker(ExecutionConfig::default());
    let addr = worker.addr();
    let ctrl = control.clone();
    tokio::task::spawn_blocking(move || ctrl.register_worker("worker".into(), addr, None, 1))
        .await
        .unwrap()
        .unwrap();

    // Start HTTP control server and query + inspect maintenance
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();

    // Query filtering to 2024: must prune 2023 file (pruned_files == 1) and apply 2 pos deletes (50
    // - 2 = 48 rows!)
    let q_resp = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT COUNT(*) AS cnt FROM remote.\"analytics\x1fevents_db\".events WHERE ev_date >= DATE '2024-01-01'"
        }),
    )
    .await
    .unwrap();
    assert_eq!(q_resp.status, 200);
    let q_json: Value = serde_json::from_slice(&q_resp.body).unwrap();
    assert_eq!(q_json["rows"][0][0], 48);
    assert_eq!(q_json["pruned_files"], 1);

    let retired_tables = http_request("GET", &format!("{base}/api/v1/tables"), None, &[])
        .await
        .unwrap();
    assert_eq!(retired_tables.status, 404);

    let sys_tables = http_request(
        "POST",
        &format!("{base}/api/v1/query"),
        Some(br#"{"sql":"SELECT catalog_name, schema_name, table_name, format FROM system.tables","ephemeral":true}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(sys_tables.status, 200);
    clean(std::str::from_utf8(&sys_tables.body).unwrap());
    clean(&format!("{:?}", discovered.tables));
    worker.stop();

    // Check Iceberg files & snapshots via SQL metadata functions (no /api/v1/tables/{name} REST
    // endpoint).
    let files_resp = http_request(
        "POST",
        &format!("{base}/api/v1/query"),
        Some(
            serde_json::to_vec(&json!({
                "sql": "SELECT COUNT(*) FILTER (WHERE content = 0), COUNT(*) FILTER (WHERE content <> 0) FROM iceberg_files('remote.analytics\x1fevents_db.events')",
                "ephemeral": true
            }))
            .unwrap()
            .as_slice(),
        ),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(
        files_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&files_resp.body)
    );
    let f_json: Value = serde_json::from_slice(&files_resp.body).unwrap();
    assert_eq!(f_json["rows"], json!([[2, 1]]));

    let snaps_resp = http_request(
        "POST",
        &format!("{base}/api/v1/query"),
        Some(
            serde_json::to_vec(&json!({
                "sql": "SELECT snapshot_id FROM iceberg_snapshots('remote.analytics\x1fevents_db.events') ORDER BY committed_at DESC",
                "ephemeral": true
            }))
            .unwrap()
            .as_slice(),
        ),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(
        snaps_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&snaps_resp.body)
    );
    let s_json: Value = serde_json::from_slice(&snaps_resp.body).unwrap();
    assert!(!s_json["rows"].as_array().unwrap().is_empty());

    http_server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_etl_copy_ctas_insert_iceberg_v3_http_cluster() {
    let dir = TestDir::new("etl_sink_e2e");
    let (orders_path, cust_path) = write_orders_and_customers(&dir);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 16 * 1024 * 1024,
        num_threads: 2,
        warehouse_dir: Some(dir.join("warehouse")),
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders_path])
        .unwrap();
    control
        .catalog
        .register_parquet("customers", vec![cust_path])
        .unwrap();

    // Start a live catalog-free TCP WorkerNode and register it.
    let mut worker = crate::common::start_local_worker(2);
    control
        .register_worker("w-etl".into(), worker.addr(), None, 2)
        .unwrap();

    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let base = http_server.url();

    // 1. COPY (...) TO '<dir>' WITH (FORMAT PARQUET, PROFILE 'balanced') -> white-box encode_report
    //    in JSON
    let copy_dir = dir.join("copy_out");
    let copy_sql = format!(
        "COPY (SELECT o.o_id, o.o_amount, o.o_region, c.c_tier \
         FROM orders o JOIN customers c ON o.o_cust = c.c_id \
         WHERE o.o_region = 'US') \
         TO '{}' WITH (FORMAT PARQUET, PROFILE 'balanced')",
        copy_dir.to_string_lossy()
    );
    let copy_resp =
        crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": copy_sql }))
            .await
            .unwrap();
    assert_eq!(
        copy_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&copy_resp.body)
    );
    let copy_json: Value = serde_json::from_slice(&copy_resp.body).unwrap();
    assert_eq!(copy_json["rows"][0][0], 200); // 600 / 3 regions = 200 US rows
    assert!(copy_json["sink_summary"]["files_written"].as_u64().unwrap() >= 1);
    assert!(
        copy_json["encode_report"]["chosen_row_group_rows"]
            .as_u64()
            .unwrap()
            >= 32_768
    );
    assert_eq!(
        copy_json["encode_report"]["columns"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert!(
        copy_json["encode_report"]["throughput_mb_s"]
            .as_f64()
            .unwrap()
            > 0.0
    );

    // 2. CTAS Iceberg v3 (default!) + immediate re-query + INSERT INTO append + maintenance v3
    //    check
    let ice_dir = dir.join("enriched_ice");
    let ctas_sql = format!(
        "CREATE TABLE enriched_ice LOCATION '{}' USING ICEBERG AS \
         SELECT o.o_id, o.o_amount, o.o_region, c.c_tier \
         FROM orders o JOIN customers c ON o.o_cust = c.c_id \
         WHERE o.o_region = 'US'",
        ice_dir.to_string_lossy()
    );
    let ctas_resp =
        crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": ctas_sql }))
            .await
            .unwrap();
    assert_eq!(
        ctas_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&ctas_resp.body)
    );
    let ctas_json: Value = serde_json::from_slice(&ctas_resp.body).unwrap();
    assert_eq!(ctas_json["rows"][0][0], 200);
    assert_eq!(ctas_json["sink_summary"]["format_version"], 3);
    assert!(ctas_json["sink_summary"]["snapshot_id"].as_i64().is_some());

    // Publish the durable table through the coordinator catalog for subsequent requests.
    control
        .catalog
        .register_iceberg("enriched_ice", &ice_dir, None)
        .unwrap();
    let q1 = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT COUNT(*) AS cnt FROM enriched_ice" }),
    )
    .await
    .unwrap();
    assert_eq!(q1.status, 200);
    let q1_json: Value = serde_json::from_slice(&q1.body).unwrap();
    assert_eq!(q1_json["rows"][0][0], 200);

    // INSERT INTO appends EU rows (another 200 rows -> 400 total) and refreshes catalog + worker!
    let ins_resp = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "INSERT INTO enriched_ice \
                    SELECT o.o_id, o.o_amount, o.o_region, c.c_tier \
                    FROM orders o JOIN customers c ON o.o_cust = c.c_id \
                    WHERE o.o_region = 'EU'"
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        ins_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&ins_resp.body)
    );
    let ins_json: Value = serde_json::from_slice(&ins_resp.body).unwrap();
    assert_eq!(ins_json["rows"][0][0], 200);
    assert_eq!(ins_json["sink_summary"]["format_version"], 3);

    // Force distributed routing to confirm the new CTAS + INSERT table was synced to healthy worker
    // `w-etl`!
    control.cluster.set_scale_out_threshold_bytes(1);
    let q2 = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT COUNT(*) AS cnt FROM enriched_ice" }),
    )
    .await
    .unwrap();
    assert_eq!(q2.status, 200, "{}", String::from_utf8_lossy(&q2.body));
    let q2_json: Value = serde_json::from_slice(&q2.body).unwrap();
    assert_eq!(q2_json["routing_mode"], "DistributedCluster");
    assert_eq!(q2_json["rows"][0][0], 400);
    control
        .cluster
        .set_scale_out_threshold_bytes(16 * 1024 * 1024);

    // Catalog record & iceberg_snapshots reflect Iceberg format_version = 3 and 2 snapshots!
    assert_eq!(
        control
            .catalog
            .get_table("enriched_ice")
            .unwrap()
            .format_version,
        Some(3)
    );
    let snaps = http_request(
        "POST",
        &format!("{base}/api/v1/query"),
        Some(br#"{"sql":"SELECT snapshot_id FROM iceberg_snapshots('enriched_ice')","ephemeral":true}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(snaps.status, 200);
    let s_json: Value = serde_json::from_slice(&snaps.body).unwrap();
    assert_eq!(s_json["rows"].as_array().unwrap().len(), 2);

    // 3. CTAS Parquet with Hive PARTITION BY + INSERT OVERWRITE
    let part_dir = dir.join("orders_part");
    let part_ctas = format!(
        "CREATE OR REPLACE TABLE orders_part LOCATION '{}' PARTITION BY (o_region) AS \
         SELECT o_id, o_amount, o_region FROM orders",
        part_dir.to_string_lossy()
    );
    let part_resp =
        crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": part_ctas }))
            .await
            .unwrap();
    assert_eq!(
        part_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&part_resp.body)
    );
    assert!(part_dir.join("o_region=US").is_dir());
    control
        .catalog
        .register_location(
            "orders_part",
            part_dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap();
    let q_part = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT COUNT(*) FROM orders_part WHERE o_region = 'APAC'" }),
    )
    .await
    .unwrap();
    assert_eq!(q_part.status, 200);
    let q_part_json: Value = serde_json::from_slice(&q_part.body).unwrap();
    assert_eq!(q_part_json["rows"][0][0], 200);

    // Two writes can arrive together. Both commits must survive, and workers
    // should get the latest snapshot rather than an intermediate catalog publish.
    let url = format!("{base}/api/v1/jobs");
    let append_us = json!({"sql": "INSERT INTO ENRICHED_ICE SELECT o_id, o_amount, o_region, 'GOLD' FROM orders WHERE o_region = 'US'"});
    let append_apac = json!({"sql": "INSERT INTO enriched_ice SELECT o_id, o_amount, o_region, 'GOLD' FROM orders WHERE o_region = 'APAC'"});
    let (first, second) = tokio::join!(
        crate::common::run_job(&url, &append_us),
        crate::common::run_job(&url, &append_apac)
    );
    for response in [first.unwrap(), second.unwrap()] {
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
    }
    assert_eq!(
        control
            .catalog
            .list_tables()
            .iter()
            .filter(|table| table.name.eq_ignore_ascii_case("enriched_ice"))
            .count(),
        1
    );
    control.cluster.set_scale_out_threshold_bytes(1);
    let response =
        crate::common::run_job(&url, &json!({"sql": "SELECT COUNT(*) FROM enriched_ice"}))
            .await
            .unwrap();
    let result: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result["routing_mode"], "DistributedCluster", "{result}");
    assert_eq!(result["rows"][0][0], 800, "{result}");

    worker.stop();
    http_server.stop().await;
}

#[test]
fn sql_optimizer_uses_parquet_row_counts_for_build_orientation() {
    use goose_ir::StatisticsProvider;
    let dir = TestDir::new("stats_orientation");
    let (orders, customers) = write_orders_and_customers(&dir);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders])
        .unwrap();
    control
        .catalog
        .register_parquet("customers", vec![customers])
        .unwrap();
    let session = control.catalog.read_session();
    assert_eq!(
        session
            .table_stats("orders")
            .unwrap()
            .num_rows
            .map(goose_ir::stats::Estimate::costing_value),
        Some(600)
    );
    assert_eq!(
        session
            .table_stats("customers")
            .unwrap()
            .num_rows
            .map(goose_ir::stats::Estimate::costing_value),
        Some(10)
    );
    drop(session);
    let plan = control
        .execute_sql(
            "EXPLAIN SELECT c_id,o_id FROM customers JOIN orders ON c_id=o_cust",
            None,
        )
        .unwrap()
        .optimized_plan;
    assert!(
        plan.find("TableScan: orders").unwrap() < plan.find("TableScan: customers").unwrap(),
        "{plan}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn auto_routing_retries_read_and_evicts_only_the_unreachable_worker() {
    use goose_control::QueryStatus;
    use goose_control::RoutingMode;
    use goose_control::WorkerLifecycleState;
    let dir = TestDir::new("worker_eviction");
    let (orders, _) = write_orders_and_customers(&dir);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 0,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders])
        .unwrap();
    let mut lost = common::start_local_worker(1);
    let live = common::start_local_worker(1);
    for (id, addr) in [("lost", lost.addr()), ("live", live.addr())] {
        control.register_worker(id.into(), addr, None, 1).unwrap();
    }
    lost.stop();
    control
        .execute_sql("SELECT SUM(o_amount) FROM orders", None)
        .unwrap();
    let query = control.history.list(1).pop().unwrap();
    assert_eq!(query.status, QueryStatus::Succeeded);
    assert_eq!(query.routing_mode, RoutingMode::DistributedCluster);
    let roster = control.cluster.list_workers();
    assert_eq!(
        roster.iter().find(|w| w.worker_id == "lost").unwrap().state,
        WorkerLifecycleState::Offline
    );
    assert_eq!(
        roster.iter().find(|w| w.worker_id == "live").unwrap().state,
        WorkerLifecycleState::Healthy
    );
    assert!(
        control
            .execute_sql("SELECT SUM(o_amount) FROM orders", None)
            .is_ok()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pool_retries_evicted_read_at_same_capacity_and_never_replays_sink() {
    use goose_control::JobRequest;
    use goose_control::PoolConfig;
    let dir = TestDir::new("pool_retry");
    let (orders, _) = write_orders_and_customers(&dir);
    for (write, stream) in [(false, false), (false, true), (true, false)] {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        });
        control
            .catalog
            .register_parquet("orders", vec![orders.clone()])
            .unwrap();
        let pool = PoolConfig {
            oom_retry_enabled: false,
            scale_out_threshold_bytes: 1,
            ..Default::default()
        };
        let _guard = control.cluster.start_pool(pool.clone()).unwrap();
        let mut workers = Vec::new();
        for i in 0..3 {
            let worker = crate::common::start_local_worker(1);
            control
                .register_worker(format!("w{i}"), worker.addr(), None, 1)
                .unwrap();
            workers.push(worker);
        }
        let path = dir.join("copy_out");
        let sql = if write {
            format!(
                "COPY (SELECT o_id FROM orders) TO '{}' WITH (FORMAT PARQUET)",
                path.display()
            )
        } else {
            "SELECT COUNT(o_id) AS n FROM orders".into()
        };
        let (_, demand) = control
            .admission_plan_for_test(&sql, &pool, None, None)
            .unwrap();
        let preferred_id = _guard
            .pool_for_test()
            .select_workers_preview(&control.cluster, 1, &demand.affinity_keys, 0)
            .into_iter()
            .next()
            .expect("at least one worker");
        let preferred_idx: usize = preferred_id
            .strip_prefix('w')
            .and_then(|s| s.parse().ok())
            .unwrap();
        workers[preferred_idx].stop();
        let mut req = JobRequest::sql(sql);
        req.idempotency_key = Some("once".into());
        req.result_mode = stream.then(|| "stream_arrow".into());
        let submitted = control.jobs.submit(control.clone(), req).unwrap();
        if stream {
            goose_io::io_runtime().block_on(async {
                let server = common::TestHttpServer::start(control.clone()).await;
                let url = format!(
                    "{}/api/v1/jobs/{}/results?wait_ms=5000",
                    server.url(),
                    submitted.job_id
                );
                let response =
                    http_request("GET", &url, None, &[("Accept", "application/x-ndjson")])
                        .await
                        .unwrap();
                assert_eq!(response.status, 200, "{:?}", response.body);
                assert_eq!(
                    std::str::from_utf8(&response.body).unwrap(),
                    "{\"n\":600}\n"
                );
                server.stop().await;
            });
            assert_eq!(
                control
                    .cluster
                    .list_workers()
                    .iter()
                    .find(|w| w.worker_id == preferred_id)
                    .unwrap()
                    .state,
                goose_control::WorkerLifecycleState::Offline
            );
        }
        let record = goose_io::io_runtime()
            .block_on(
                control
                    .jobs
                    .wait(&submitted.job_id, std::time::Duration::from_secs(5)),
            )
            .unwrap();
        assert_eq!(
            record.routing_mode,
            Some(goose_control::RoutingMode::DistributedCluster)
        );
        if write {
            assert_eq!(record.state, goose_control::JobState::Failed);
            assert!(record.error.unwrap().contains("Worker unreachable"));
            assert_eq!(record.needed_workers, 1);
            assert!(!path.exists());
        } else {
            assert_eq!(
                record.state,
                goose_control::JobState::Succeeded,
                "{:?}",
                record.error
            );
            assert_eq!(record.needed_workers, 1);
            if !stream {
                assert_eq!(
                    control.jobs.page(&record, 0, 1).unwrap(),
                    vec![vec![json!(600)]]
                );
            }
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_worker_heartbeat_drain_register_and_missing_table_status_codes() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        num_threads: 2,
        ..Default::default()
    });
    control.cluster.set_stale_timeout_ms(100);
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let base = http_server.url();

    for invalid in [json!(1), json!("18446744073709551616"), json!("")] {
        let malformed = http_post_json(
            &format!("{base}/api/v1/internal/worker/heartbeat"),
            &json!({ "worker_id": "ghost", "generation": invalid }),
        )
        .await
        .unwrap();
        assert_eq!(malformed.status, 400);
    }

    // Unregistered worker heartbeat and drain must return 404 (triggers worker re-registration).
    let missing_hb = http_post_json(
        &format!("{base}/api/v1/internal/worker/heartbeat"),
        &json!({ "worker_id": "ghost", "generation": "1", "active_tasks": 0 }),
    )
    .await
    .unwrap();
    assert_eq!(missing_hb.status, 404);

    let missing_drain = http_post_json(
        &format!("{base}/api/v1/internal/worker/ghost/drain"),
        &json!({ "generation": "1" }),
    )
    .await
    .unwrap();
    assert_eq!(missing_drain.status, 404);

    // Empty rpc_addr must return 400.
    let bad_reg = http_post_json(
        &format!("{base}/api/v1/internal/worker/register"),
        &json!({
            "worker_id": "w1",
            "rpc_addr": "   ",
            "cpu_cores": 2,
            "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
            "engine_version": goose_control::ENGINE_VERSION
        }),
    )
    .await
    .unwrap();
    assert_eq!(bad_reg.status, 400);

    // Register a live worker, then check duplicate rpc_addr (409), wrong generation (404),
    // and stale eviction -> heartbeat (404).
    let mut w1 = common::start_local_worker(1);
    let reg = http_post_json(
        &format!("{base}/api/v1/internal/worker/register"),
        &json!({
            "worker_id": "w1",
            "rpc_addr": w1.addr(),
            "cpu_cores": 1,
            "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
            "engine_version": goose_control::ENGINE_VERSION
        }),
    )
    .await
    .unwrap();
    assert_eq!(reg.status, 200);
    let generation: u64 = serde_json::from_slice::<Value>(&reg.body).unwrap()["generation"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    let dup_rpc = http_post_json(
        &format!("{base}/api/v1/internal/worker/register"),
        &json!({
            "worker_id": "w2",
            "rpc_addr": w1.addr(),
            "cpu_cores": 1,
            "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
            "engine_version": goose_control::ENGINE_VERSION
        }),
    )
    .await
    .unwrap();
    assert_eq!(dup_rpc.status, 409);

    let wrong_gen_hb = http_post_json(
        &format!("{base}/api/v1/internal/worker/heartbeat"),
        &json!({ "worker_id": "w1", "generation": (generation + 99).to_string(), "active_tasks": 0 }),
    )
    .await
    .unwrap();
    assert_eq!(wrong_gen_hb.status, 404);

    let wrong_gen_drain = http_post_json(
        &format!("{base}/api/v1/internal/worker/w1/drain"),
        &json!({ "generation": (generation + 99).to_string() }),
    )
    .await
    .unwrap();
    assert_eq!(wrong_gen_drain.status, 404);

    // Wait past stale timeout so worker becomes Offline -> heartbeat returns 404 to trigger
    // re-register.
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let evicted_hb = http_post_json(
        &format!("{base}/api/v1/internal/worker/heartbeat"),
        &json!({ "worker_id": "w1", "generation": generation.to_string(), "active_tasks": 0 }),
    )
    .await
    .unwrap();
    assert_eq!(evicted_hb.status, 404);

    // A missing table is a terminal job failure for both execution and explanation.
    let missing_q = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT * FROM missing_tbl" }),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&missing_q.body).unwrap()["error_code"],
        "table_not_found"
    );

    let missing_exp = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "EXPLAIN SELECT * FROM missing_tbl" }),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&missing_exp.body).unwrap()["error_code"],
        "table_not_found"
    );

    w1.stop();
    http_server.stop().await;
}

#[test]
fn unified_catalog_and_prepare_sql_fast_path() {
    let dir = TestDir::new("catalog_fastpath");
    let (orders, _) = write_orders_and_customers(&dir);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders.clone()])
        .unwrap();

    // 1. Unified catalog: ControlCatalog registration exposes Parquet metadata & system.tables
    //    format, and SessionContext::sink_target stays consistent with ControlCatalog.
    let record = control.catalog.get_table("orders").unwrap();
    assert_eq!(record.kind, goose_control::TableKind::Parquet);
    assert_eq!(record.paths.len(), 1);
    assert_eq!(record.estimated_rows, Some(600));
    let sys_fmt = control
        .execute_sql(
            "SELECT format FROM system.tables WHERE table_name = 'orders'",
            Some(1),
        )
        .unwrap();
    assert_eq!(sys_fmt.rows, vec![vec![json!("parquet")]]);
    {
        use goose_sql::SchemaProvider;
        let session = control.catalog.read_session();
        let sink = session
            .sink_target("orders")
            .expect("sink target populated");
        assert_eq!(sink.format, goose_ir::SinkFormat::Parquet);
    }

    // 2. prepare_sql fast path: non-EXPLAIN and plain EXPLAIN skip per-rule RBO tracing while still
    //    populating single-shot plan trees for remote --explain and Console Plans; EXPLAIN VERBOSE
    //    captures full rbo_trace.
    let ordinary = control
        .execute_sql("SELECT COUNT(*) FROM orders", None)
        .unwrap();
    assert!(ordinary.logical_plan.contains("TableScan: orders"));
    assert!(ordinary.optimized_plan.contains("TableScan: orders"));
    assert!(!ordinary.physical_plan.is_empty());
    assert!(ordinary.rbo_trace.is_empty());

    let plain_explain = control
        .execute_sql("EXPLAIN SELECT COUNT(*) FROM orders", None)
        .unwrap();
    assert_eq!(plain_explain.logical_plan, ordinary.logical_plan);
    assert_eq!(plain_explain.optimized_plan, ordinary.optimized_plan);
    // EXPLAIN can append physical alternatives to the same executed tree.
    assert_eq!(
        plain_explain
            .physical_plan
            .split("\n== Physical alternatives ==")
            .next()
            .unwrap(),
        ordinary.physical_plan
    );
    let saved = control.history.get(&ordinary.query_id).unwrap();
    assert_eq!(saved.logical_plan.as_ref(), Some(&ordinary.logical_plan));
    assert_eq!(
        saved.optimized_plan.as_ref(),
        Some(&ordinary.optimized_plan)
    );
    assert_eq!(saved.physical_plan.as_ref(), Some(&ordinary.physical_plan));
    assert!(plain_explain.rbo_trace.is_empty());

    let explained = control
        .execute_sql("EXPLAIN VERBOSE SELECT COUNT(*) FROM orders", None)
        .unwrap();
    assert!(explained.logical_plan.contains("TableScan: orders"));
    assert!(explained.optimized_plan.contains("TableScan: orders"));
    assert!(!explained.physical_plan.is_empty());
    assert!(!explained.rbo_trace.is_empty());

    // 3. Pinned Iceberg time-travel table must not be writable via INSERT INTO in ControlPlane.
    let ice_dir = dir.join("pinned_ice");
    let ice_schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    let ice_batch = rows_from_columns(&ice_schema, &[&[ScalarValue::Int32(1)]]);
    IcebergTableWriter::write_table(&ice_dir, &ice_schema, &[ice_batch], None, 64, &[]).unwrap();
    let snap_id =
        goose_lakehouse::iceberg::metadata::IcebergTableMetadata::load_from_table_dir(&ice_dir)
            .unwrap()
            .current_snapshot_id
            .expect("expected snapshot id");
    control
        .catalog
        .register_iceberg("pinned_ice", &ice_dir, Some(snap_id))
        .unwrap();
    assert!(
        control
            .execute_sql("INSERT INTO pinned_ice SELECT 2", None)
            .is_err()
    );
    assert!(
        control
            .execute_sql("INSERT INTO PINNED_ICE SELECT 2", None)
            .is_err()
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn remote_stage_budget_uses_worker_capacity_and_clamps_explicit_job_limits() {
    const MIB: usize = 1024 * 1024;
    let dir = TestDir::new("remote_stage_budget");
    let (orders, _) = write_orders_and_customers(&dir);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 1,
        memory_limit_bytes: Some(32 * MIB),
        scale_out_threshold_bytes: 1,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("orders", vec![orders])
        .unwrap();
    let worker_config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_memory_limit_bytes(Some(64 * MIB));
    let mut workers = [
        local_worker(worker_config.clone()),
        local_worker(worker_config),
    ];
    for (index, worker) in workers.iter().enumerate() {
        control
            .register_worker(format!("w{index}"), worker.addr(), None, 1)
            .unwrap();
    }
    for (requested, effective) in [(None, 64), (Some(48), 48), (Some(96), 64), (None, 64)] {
        let mut req =
            goose_control::JobRequest::sql("SELECT COUNT(*) FROM orders WHERE o_id % 2 = 0");
        req.limits.memory_limit = requested.map(|mb| mb * MIB as u64);
        let dispatched = req.limits.memory_limit;
        let submitted = control.jobs.submit(control.clone(), req).unwrap();
        let record = goose_io::io_runtime()
            .block_on(
                control
                    .jobs
                    .wait(&submitted.job_id, std::time::Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(
            record.state,
            goose_control::JobState::Succeeded,
            "{:?}",
            record.error
        );
        assert_eq!(
            record.routing_mode,
            Some(goose_control::RoutingMode::DistributedCluster)
        );
        assert_eq!(
            control.jobs.page(&record, 0, 1).unwrap(),
            vec![vec![json!(300)]]
        );
        let stages = &record.profile.unwrap().stage_memory;
        assert!(!stages.is_empty());
        for stage in stages {
            assert_eq!(stage.dispatched_bytes, dispatched);
            assert_eq!(stage.effective_bytes, [Some(effective * MIB as u64)].into());
        }
    }
    for worker in &mut workers {
        worker.stop();
    }
}

#[test]
fn worker_memory_limit_exceeded_triggers_2x_oom_retry() {
    use goose_control::JobRequest;
    use goose_control::PoolConfig;

    let dir = TestDir::new("oom_retry_memory_pool");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let rows_per_file = 20_000_i64;
    let mut paths = Vec::new();
    for file_idx in 0..4_i64 {
        let start = file_idx * rows_per_file;
        let end = start + rows_per_file;
        let batch = rows_from_columns(
            &schema,
            &[
                &(start..end).map(ScalarValue::Int64).collect::<Vec<_>>(),
                &(start..end)
                    .map(|i| ScalarValue::Int64(i * 2))
                    .collect::<Vec<_>>(),
            ],
        );
        let path = dir.join(format!("part_{file_idx}.parquet"));
        write_parquet_file(&path, &schema, &[batch], rows_per_file as usize).unwrap();
        paths.push(path);
    }

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control.catalog.register_parquet("big", paths).unwrap();
    let pool = PoolConfig {
        scale_out_threshold_bytes: 1,
        target_bytes_per_worker: 64 * 1024 * 1024, // initially requests 1 worker
        oom_retry_enabled: true,
        ..Default::default()
    };
    let _guard = control.cluster.start_pool(pool).unwrap();

    // Stage 0 streams statelessly to HashShuffle(k); Stage 1 Sort+Window runs on 1
    // worker with all 80,000 rows (~15 MiB > ~12.5 MiB effective budget at 15 MiB limit,
    // triggering 2x OOM retry), then splits 32/32 across 64 shuffle buckets (~40,000
    // rows/worker, ~9.9 MiB < ~12.5 MiB) on 2 workers.
    let worker_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_memory_limit_bytes(Some(15 * 1024 * 1024));
    let mut w1 = local_worker(worker_cfg.clone());
    let mut w2 = local_worker(worker_cfg);
    control
        .register_worker("w1".into(), w1.addr(), None, 1)
        .unwrap();
    control
        .register_worker("w2".into(), w2.addr(), None, 1)
        .unwrap();

    let req = JobRequest::sql(
        "SELECT COUNT(*) FROM (SELECT k, SUM(v) OVER (PARTITION BY k) AS s FROM big) t WHERE s >= 0",
    );
    let submitted = control.jobs.submit(control.clone(), req).unwrap();
    let record = goose_io::io_runtime()
        .block_on(
            control
                .jobs
                .wait(&submitted.job_id, std::time::Duration::from_secs(10)),
        )
        .unwrap();
    assert_eq!(
        record.state,
        goose_control::JobState::Succeeded,
        "2x OOM retry should succeed across 2 workers: {:?}",
        record.error
    );
    assert_eq!(
        record.routing_mode,
        Some(goose_control::RoutingMode::DistributedCluster)
    );
    assert_eq!(record.needed_workers, 2);
    assert_eq!(record.total_rows, 1);
    assert_eq!(
        control.jobs.page(&record, 0, 10).unwrap(),
        vec![vec![json!(80_000)]]
    );

    w1.stop();
    w2.stop();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn dynamic_pivot_shares_scan_limits_across_discovery_execution_and_inspection() {
    use goose_vector::ScanByteBudget;
    let dir = TestDir::new("pivot_budget");
    let path = dir.join("values.csv");
    std::fs::write(&path, "n\n1\n2\n3\n").unwrap();
    for use_pool in [false, true] {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            num_threads: 2,
            ..Default::default()
        });
        let pool = goose_control::PoolConfig::default();
        let _pool = use_pool.then(|| control.cluster.start_pool(pool.clone()).unwrap());
        let input = format!("read_csv('{}')", path.display());
        for sql in [
            format!("PIVOT {input} ON n USING COUNT(*)"),
            format!("SELECT * FROM {input} PIVOT(COUNT(*) FOR n IN (ANY))"),
        ] {
            // Dry-run physical planning binds the data-dependent columns once.
            let one_pass = {
                let budget = ScanByteBudget::tracked_for_host(
                    goose_ir::GlobalContext::current(),
                    Some(1 << 20),
                );
                let _scope = budget.enter();
                control.explain_sql(&sql).unwrap();
                budget.charged_bytes().unwrap()
            };
            assert!(one_pass > 0, "{sql}");
            {
                let budget = ScanByteBudget::tracked_for_host(
                    goose_ir::GlobalContext::current(),
                    Some(one_pass - 1),
                );
                let _scope = budget.enter();
                let err = control.estimate_needed_workers(&sql, &pool).unwrap_err();
                assert!(err.message.contains("max_scan_bytes"), "{err}");
            }
            {
                // Discovery fits. The final aggregate must debit the same ledger.
                let budget = ScanByteBudget::tracked_for_host(
                    goose_ir::GlobalContext::current(),
                    Some(one_pass),
                );
                let _scope = budget.enter();
                let err = control.execute_sql(&sql, None).unwrap_err();
                assert!(err.message.contains("max_scan_bytes"), "{err}");
                assert_eq!(budget.remaining(), Some(0));
            }
            let budget =
                ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(1 << 20));
            let _scope = budget.enter();
            control.execute_sql(&sql, None).unwrap();
            assert!(budget.charged_bytes().unwrap() > one_pass);
        }
    }
}

#[test]
fn dynamic_pivot_discovery_releases_catalog_writers_and_observes_cancellation() {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::mpsc;
    use std::time::Duration;
    for replace_source in [false, true] {
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
        let control = ControlPlane::new(ControlPlaneConfig {
            num_threads: 1,
            ..Default::default()
        });
        let (started, reading) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let resume = Mutex::new(resume);
        let first = AtomicBool::new(true);
        let source = Arc::new(common::counting_source::PacedCountingSource {
            before_read: Box::new(move || {
                if first.swap(false, Ordering::AcqRel) {
                    started
                        .send(goose_vector::QueryDeadline::current().remaining_ms())
                        .unwrap();
                    resume
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
            }),
            estimated_bytes: None,
            table: goose_io::MemoryTableSource::new("counted", schema.clone(), vec![batch]),
            reads: 0.into(),
        });
        control
            .catalog
            .register_custom_table("counted", source.clone());
        let sql = "SELECT * FROM counted PIVOT(COUNT(*) FOR n IN (ANY))";
        let cancel = Arc::new(AtomicBool::new(false));
        std::thread::scope(|scope| {
            let query = scope.spawn(|| {
                let _deadline = goose_vector::QueryDeadline::after_ms(Some(30000)).enter();
                control.execute_sql_with_cancel(sql, None, cancel.clone())
            });
            let deadline = reading.recv_timeout(Duration::from_secs(10)).unwrap();
            let (done, written) = mpsc::channel();
            let writer = &control;
            scope.spawn(move || {
                writer.unregister_format_driver("unused_fixture_driver");
                if replace_source {
                    writer.catalog.register_custom_table(
                        "counted",
                        Arc::new(goose_io::MemoryTableSource::new(
                            "counted",
                            schema,
                            Vec::new(),
                        )),
                    );
                }
                done.send(()).unwrap();
            });
            let writer_finished = written.recv_timeout(Duration::from_secs(3));
            cancel.store(!replace_source, Ordering::Release);
            release.send(()).unwrap();
            let error = query.join().unwrap().unwrap_err();
            assert!(deadline.is_some());
            writer_finished.unwrap();
            assert_eq!(
                error.code,
                if replace_source {
                    goose_ir::ErrorCode::CasConflict
                } else {
                    goose_ir::ErrorCode::Cancelled
                }
            );
        });
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);
        cancel.store(true, Ordering::Release);
        for sql in [sql, "PIVOT counted ON n USING COUNT(*)"] {
            assert_eq!(
                control
                    .execute_sql_with_cancel(sql, None, cancel.clone())
                    .unwrap_err()
                    .code,
                goose_ir::ErrorCode::Cancelled
            );
        }
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn coordinator_describes_dynamic_pivot_without_materializing_its_input() {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let source = Arc::new(common::counting_source::PacedCountingSource {
        before_read: Box::new(|| {}),
        estimated_bytes: None,
        table: goose_io::MemoryTableSource::new("counted", schema.clone(), vec![batch]),
        reads: 0.into(),
    });
    let control = ControlPlane::new(ControlPlaneConfig {
        num_threads: 1,
        ..Default::default()
    });
    control
        .catalog
        .register_custom_table("counted", source.clone());
    for sql in [
        "EXPLAIN PIVOT counted ON n USING COUNT(*)",
        "EXPLAIN SELECT * FROM counted PIVOT(COUNT(*) FOR n IN (ANY))",
    ] {
        assert!(
            control
                .execute_sql(sql, None)
                .unwrap()
                .explain_text
                .is_some()
        );
        assert_eq!(control.describe_sql_schema(sql).unwrap().unwrap().len(), 1);
    }
    assert!(
        control
            .describe_sql_schema("SELECT * FROM counted PIVOT(COUNT(*) FOR n IN (ANY))")
            .is_err()
    );
    assert_eq!(source.reads.load(std::sync::atomic::Ordering::Relaxed), 0);

    control.catalog.register_custom_table(
        "empty",
        Arc::new(goose_io::MemoryTableSource::new(
            "empty",
            schema,
            Vec::new(),
        )),
    );
    for sql in [
        "PIVOT empty ON n USING COUNT(*)",
        "SELECT * FROM empty PIVOT(COUNT(*) FOR n IN (ANY))",
    ] {
        let out = control.execute_sql(sql, Some(1)).unwrap();
        assert_eq!(out.total_rows, 0);
        assert!(out.schema.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_http_surfaces_redact_locations_without_altering_execution() {
    use common::mock_s3::MockS3Server;

    let objects = [("events.csv".into(), b"id\n1\n2\n".to_vec())].into();
    let (source, source_shutdown, source_task) =
        common::mock_s3::start(Arc::new(MockS3Server::new(objects)), "fixture", None).await;
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "sql".into(),
        allow_local_paths: true,
        ..Default::default()
    });
    let http = HttpControlServer::bind("127.0.0.1:0", control)
        .await
        .unwrap();
    let base = format!("http://{}", http.local_addr());
    let (shutdown, guard) = async_shutdown::new();
    let server = tokio::spawn(http.serve(guard.watch()));
    let uri = format!("http://{source}/fixture/events.csv");
    let sql = format!("SELECT id FROM '{uri}?view=sample-value' WHERE id > 1");
    let assert_response = |response: goose_control::HttpResponse, status| {
        assert_eq!(
            response.status,
            status,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let text = String::from_utf8(response.body).unwrap();
        assert!(!text.contains("sample-value"), "{text}");
        serde_json::from_str::<Value>(&text).unwrap()
    };
    for prefix in ["", "EXPLAIN VERBOSE ", "EXPLAIN ANALYZE "] {
        let response = crate::common::run_job(
            &format!("{base}/api/v1/jobs"),
            &json!({"sql": format!("{prefix}{sql}")}),
        )
        .await
        .unwrap();
        let data = assert_response(response, 200);
        assert!(
            data["logical_plan"].as_str().unwrap().contains(&uri),
            "{data}"
        );
        if prefix.is_empty() {
            assert_eq!(data["rows"], json!([[2]]));
            assert!(data["profile"].is_object());
        } else {
            assert!(data["explain_text"].as_str().unwrap().contains(&uri));
        }
    }
    let response = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({"sql": sql, "wait_ms": 0}),
    )
    .await
    .unwrap();
    let job = assert_response(response, 202);
    let job_id = job["job_id"].as_str().unwrap();
    let response = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}?wait_ms=5000"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(assert_response(response, 200)["state"], "SUCCEEDED");
    let response = http_request("GET", &format!("{base}/api/v1/jobs"), None, &[])
        .await
        .unwrap();
    let history = assert_response(response, 200);
    assert!(history["jobs"].as_array().unwrap().iter().any(|query| {
        query["logical_plan"]
            .as_str()
            .is_some_and(|plan| plan.contains(&uri))
    }));

    let response = http_request("GET", &format!("{base}/api/v1/jobs/unknown"), None, &[])
        .await
        .unwrap();
    let body = assert_response(response, 404);
    assert_eq!(body["error"]["code"], "not_found");
    assert_eq!(body["error"]["message"], "Unknown job");
    assert_eq!(body["error"]["retryable"], false);

    shutdown.request_shutdown();
    source_shutdown.request_shutdown();
    server.await.unwrap().unwrap();
    source_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_uses_fixed_clock_for_http_queries_and_spawned_jobs() {
    let micros = 1_234_000;
    let global = goose_ir::GlobalContext::isolated()
        .unix_micros(micros)
        .build();
    let control = ControlPlane::new(ControlPlaneConfig::default()).with_global_context(global);
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let base = http_server.url();

    let response = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({"sql": "SELECT CAST(NOW() AS BIGINT) AS n"}),
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["rows"], json!([[micros]]));
    let job = control
        .jobs
        .submit(
            control.clone(),
            goose_control::JobRequest::sql("SELECT CAST(CURRENT_TIMESTAMP AS BIGINT) AS n"),
        )
        .unwrap();
    let done = control
        .jobs
        .wait(&job.job_id, std::time::Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(done.submitted_at_ms, 1_234);
    assert_eq!(done.started_at_ms, Some(1_234));
    assert_eq!(done.state, goose_control::JobState::Succeeded);
    assert_eq!(
        control.jobs.page(&done, 0, 10).unwrap(),
        vec![vec![json!(micros)]]
    );
    http_server.stop().await;
}

#[test]
fn readers_finish_during_ctas_and_competing_creates_rebind_after_publication() {
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = TestDir::new("ctas_readers");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 4,
        ..Default::default()
    });
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let (staging_tx, staging_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = parking_lot::Mutex::new(release_rx);
    let source = common::counting_source::PacedCountingSource {
        before_read: Box::new(move || {
            staging_tx.send(()).unwrap();
            release_rx
                .lock()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        }),
        estimated_bytes: None,
        table: goose_io::MemoryTableSource::new("input", schema, vec![batch]),
        reads: 0.into(),
    };
    control
        .catalog
        .register_custom_table("input", Arc::new(source));

    let target = dir.join("published");
    let other = dir.join("competing");
    let sql = format!(
        "CREATE TABLE output USING ICEBERG LOCATION '{}' AS SELECT v FROM input",
        target.display()
    );
    let competing_sql = format!(
        "CREATE TABLE output USING ICEBERG LOCATION '{}' AS SELECT 99 AS v",
        other.display()
    );
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::scope(|s| {
        let creator = s.spawn(|| control.execute_sql(&sql, None));
        staging_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let reader = s.spawn(|| {
            let read = control.execute_sql("SELECT 1", Some(1));
            done_tx.send(read).unwrap();
        });
        let competing = s.spawn(|| control.execute_sql(&competing_sql, None));
        let read = done_rx.recv_timeout(Duration::from_secs(10));
        let visible = control.catalog.get_table("output").is_some() || target.exists();
        release_tx.send(()).unwrap();
        reader.join().unwrap();
        assert!(creator.join().unwrap().unwrap().sink_summary.is_some());
        assert!(competing.join().unwrap().is_err());
        assert!(!visible);
        assert_eq!(read.unwrap().unwrap().rows, vec![vec![json!(1)]]);
    });
    assert!(!other.exists());
    assert_eq!(
        control
            .execute_sql("SELECT v FROM output", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(7)]]
    );
}

#[test]
fn explain_json_survives_inspection_and_execution() {
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let sql = "EXPLAIN FORMAT JSON SELECT 1";
    let plans = control.explain_sql(sql).unwrap();
    for tree in [
        plans.logical_plan,
        plans.optimized_plan,
        plans.physical_plan,
    ] {
        let plan = goose_ir::variant::parse_json(&tree).unwrap();
        assert!(plan.as_ref().get_field("children").is_some());
    }
    for (sql, operator) in [
        (sql, "Explain"),
        (
            "EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT 1",
            "Execution Profile",
        ),
    ] {
        let result = control.execute_sql(sql, None).unwrap();
        assert_eq!(result.total_rows, 1);
        assert_eq!(result.schema.len(), 1);
        assert_eq!(result.schema.field(0).data_type, DataType::Utf8);
        let text = result.explain_text.unwrap();
        let doc = goose_ir::variant::parse_json(&text).unwrap();
        assert_eq!(result.batches[0].get_row(0), vec![ScalarValue::Utf8(text)]);
        assert_eq!(
            doc.as_ref().get_field("operator").unwrap().as_str(),
            Some(operator)
        );
    }
}
