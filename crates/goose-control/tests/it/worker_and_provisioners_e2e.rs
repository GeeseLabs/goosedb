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

//! TCP workers, distributed shuffle, diskless execution, and worker provisioning.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;

use asyncband::shutdown as async_shutdown;
use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::PoolWorker;
use goose_control::ProvisioningPlan;
use goose_control::RoutingMode;
use goose_control::WebhookProvisioner;
use goose_control::WorkerLifecycleState;
use goose_control::WorkerProvisioner;
use goose_exec::ShuffleMode;
use goose_io::StreamingParquetWriter;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::sales::encode_sales_parquet;
use crate::parquet_fixture::rows_from_columns;

const BUCKET: &str = "worker-bucket";
const AK: &str = "reverse-ak";
const SK: &str = "reverse-sk";

fn s3_creds(endpoint: SocketAddr) -> StorageCredentials {
    let mut m = HashMap::new();
    m.insert("s3.endpoint".into(), format!("http://{endpoint}"));
    m.insert("s3.region".into(), "us-east-1".into());
    m.insert("s3.access-key-id".into(), AK.into());
    m.insert("s3.secret-access-key".into(), SK.into());
    m.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(format!("s3://{BUCKET}"), m).unwrap()
}

fn encode_customers_parquet(ids: &[i64], tiers: &[&str]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tier", DataType::Utf8, false),
    ]));
    let id_scalars: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let tier_scalars: Vec<ScalarValue> = tiers
        .iter()
        .map(|s| ScalarValue::Utf8((*s).to_owned()))
        .collect();
    let batch = rows_from_columns(&schema, &[&id_scalars, &tier_scalars]);
    let mut w = StreamingParquetWriter::new_in_memory(&schema, 1024).unwrap();
    w.write_batch(&batch).unwrap();
    w.finish_to_bytes().unwrap()
}

fn snapshot_goose_temp_entries() -> BTreeSet<String> {
    let Ok(rd) = std::fs::read_dir(std::env::temp_dir()) else {
        return BTreeSet::new();
    };
    rd.flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| {
            name.starts_with("goose-remote-staging")
                || name.starts_with("goose-remote-compaction")
                || name.starts_with("goose-empty-")
                || name.starts_with("goose-results-")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_ctas_and_full_outer_join_use_object_store_shuffle() {
    // 1. Seed mock S3 with multi-file Parquet datasets (no local files!).
    let mut initial_objects = HashMap::new();
    // Sales keys: 1..=6 (keys 1..=4 overlap with customers; 5,6 are left-only)
    initial_objects.insert(
        "datasets/sales/part_0.parquet".into(),
        encode_sales_parquet(&[1, 2, 3], &[100, 200, 300]),
    );
    initial_objects.insert(
        "datasets/sales/part_1.parquet".into(),
        encode_sales_parquet(&[4, 5, 6], &[400, 500, 600]),
    );
    // Customer keys: 1..=4 + 7,8 (7,8 are right-only)
    initial_objects.insert(
        "datasets/customers/part_0.parquet".into(),
        encode_customers_parquet(&[1, 2, 7], &["gold", "silver", "bronze"]),
    );
    initial_objects.insert(
        "datasets/customers/part_1.parquet".into(),
        encode_customers_parquet(&[3, 4, 8], &["gold", "platinum", "silver"]),
    );

    let s3_state = Arc::new(MockS3Server::new(initial_objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let token_str = "test-cluster-token";
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 64,
        warehouse_dir: None,
        warehouse_location: Some(format!("s3://{BUCKET}/warehouse")),
        default_storage_credentials: creds.clone(),
        memory_limit_bytes: None,
        shuffle_mode: ShuffleMode::ObjectStore,
        shuffle_uri: Some(format!("s3://{BUCKET}/_goose_shuffle")),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            cluster_auth: BearerToken::new(token_str.into()).unwrap().into(),
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let http_addr = http_server.addr;

    // 3. Verify `/healthz` bypasses auth for L4/L7 probes while `/api/v1/internal/worker/bootstrap`
    //    enforces bearer authentication.
    let bootstrap = format!("http://{http_addr}/api/v1/internal/worker/bootstrap");
    assert_eq!(
        goose_control::http_request("GET", &format!("http://{http_addr}/healthz"), None, &[])
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        goose_control::http_request("GET", &bootstrap, None, &[])
            .await
            .unwrap()
            .status,
        401
    );
    let response = goose_control::http_request(
        "GET",
        &bootstrap,
        None,
        &[("Authorization", &format!("Bearer {token_str}"))],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    let _w1 = common::registered_worker(&control, "worker-1", Some(token_str));
    let _w2 = common::registered_worker(&control, "worker-2", Some(token_str));

    // Register S3 tables on coordinator only (workers remain catalog-free!).
    control
        .catalog
        .register_parquet_locations(
            "sales",
            vec![
                format!("s3://{BUCKET}/datasets/sales/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/sales/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();
    control
        .catalog
        .register_parquet_locations(
            "customers",
            vec![
                format!("s3://{BUCKET}/datasets/customers/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/customers/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();

    // 6a. Elastic scan + GROUP BY + ORDER BY across workers.
    let agg_ctrl = control.clone();
    let agg_res = tokio::task::spawn_blocking(move || {
        agg_ctrl.execute_sql(
            "SELECT id % 2 AS parity, COUNT(*) AS cnt, SUM(amount) AS total \
             FROM sales GROUP BY id % 2 ORDER BY parity",
            Some(100),
        )
    })
    .await
    .unwrap()
    .expect("distributed aggregate over TCP workers");
    assert_eq!(agg_res.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        agg_res.rows,
        vec![
            vec![json!(0), json!(3), json!(1200)],
            vec![json!(1), json!(3), json!(900)],
        ]
    );

    // 6b. Remote S3 Iceberg CTAS across workers.
    let ctas_ctrl = control.clone();
    let ctas_res = tokio::task::spawn_blocking(move || {
        ctas_ctrl.execute_sql(
            "CREATE TABLE rev_ctas USING ICEBERG AS \
             SELECT id, amount * 2 AS doubled FROM sales WHERE amount >= 200",
            Some(100),
        )
    })
    .await
    .unwrap()
    .expect("distributed remote S3 Iceberg CTAS over TCP workers");
    assert_eq!(ctas_res.routing_mode, RoutingMode::DistributedCluster);
    assert!(
        !s3_state.keys_with_prefix("warehouse/rev_ctas/").is_empty(),
        "remote S3 Iceberg CTAS must write files under warehouse/rev_ctas/"
    );
    let readback_ctrl = control.clone();
    let readback = tokio::task::spawn_blocking(move || {
        readback_ctrl.execute_sql("SELECT id, doubled FROM rev_ctas ORDER BY id", Some(100))
    })
    .await
    .unwrap()
    .expect("query back S3 Iceberg CTAS table");
    assert_eq!(
        readback.rows,
        vec![
            vec![json!(2), json!(400)],
            vec![json!(3), json!(600)],
            vec![json!(4), json!(800)],
            vec![json!(5), json!(1000)],
            vec![json!(6), json!(1200)],
        ]
    );

    // 6c. Multi-stage FULL OUTER JOIN over 2 workers using ObjectStore S3 shuffle
    //     + assert RAII cleanup leaves ZERO objects under `_goose_shuffle/`.
    let full_outer_sql = "\
        SELECT COALESCE(s.id, c.id) AS k, s.amount, c.tier \
        FROM sales s \
        FULL OUTER JOIN customers c ON s.id = c.id \
        ORDER BY k";
    let expected_join_rows = vec![
        vec![json!(1), json!(100), json!("gold")],
        vec![json!(2), json!(200), json!("silver")],
        vec![json!(3), json!(300), json!("gold")],
        vec![json!(4), json!(400), json!("platinum")],
        vec![json!(5), json!(500), Value::Null],
        vec![json!(6), json!(600), Value::Null],
        vec![json!(7), Value::Null, json!("bronze")],
        vec![json!(8), Value::Null, json!("silver")],
    ];

    s3_state.clear_counts();
    let join_ctrl = control.clone();
    let join_res =
        tokio::task::spawn_blocking(move || join_ctrl.execute_sql(full_outer_sql, Some(100)))
            .await
            .unwrap()
            .expect("distributed FULL OUTER JOIN via ObjectStore S3 shuffle");
    assert_eq!(join_res.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(join_res.rows, expected_join_rows);
    let shuffle_puts = s3_state.count_puts_with_prefix("_goose_shuffle/job_");
    assert!(
        shuffle_puts > 0,
        "expected ObjectStore shuffle PUTs under _goose_shuffle/job_, observed {shuffle_puts}"
    );
    let remaining_shuffle = s3_state.keys_with_prefix("_goose_shuffle/");
    assert!(
        remaining_shuffle.is_empty(),
        "RAII ShuffleJobCleanupGuard must remove all shuffle objects after query, left: {remaining_shuffle:?}"
    );

    http_server.stop().await;
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_local_disk_read_only_root_remote_ctas_compact_and_async_spill_e2e() {
    let before_tmp = snapshot_goose_temp_entries();

    let mut initial_objects = HashMap::new();
    initial_objects.insert(
        "ro/input/p0.parquet".into(),
        encode_sales_parquet(&[1, 2, 3, 4], &[10, 20, 30, 40]),
    );
    initial_objects.insert(
        "ro/input/p1.parquet".into(),
        encode_sales_parquet(&[5, 6, 7, 8], &[50, 60, 70, 80]),
    );
    let s3_state = Arc::new(MockS3Server::new(initial_objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 32,
        warehouse_dir: None,
        warehouse_location: Some(format!("s3://{BUCKET}/ro-warehouse")),
        default_storage_credentials: creds.clone(),
        memory_limit_bytes: None,
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: None,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(32)),
        JobOptions {
            job_store_tier: goose_control::JobStoreTier::ObjectStore,
            state_uri: Some(format!("s3://{BUCKET}/state")),
            max_inline_result_bytes: 64,
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let http_addr = http_server.addr;

    let mut w1 = common::registered_worker(&control, "ro-w1", None);
    let mut w2 = common::registered_worker(&control, "ro-w2", None);

    control
        .catalog
        .register_parquet_locations(
            "ro_input",
            vec![
                format!("s3://{BUCKET}/ro/input/p0.parquet"),
                format!("s3://{BUCKET}/ro/input/p1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();

    // 1. Remote S3 Iceberg CTAS + second INSERT to create multiple small data files.
    let c1 = control.clone();
    tokio::task::spawn_blocking(move || {
        c1.execute_sql(
            "CREATE TABLE ro_lake USING ICEBERG AS SELECT id, amount FROM ro_input WHERE id <= 4",
            None,
        )
    })
    .await
    .unwrap()
    .expect("remote CTAS in zero-disk mode");

    let c2 = control.clone();
    tokio::task::spawn_blocking(move || {
        c2.execute_sql(
            "INSERT INTO ro_lake SELECT id, amount FROM ro_input WHERE id > 4",
            None,
        )
    })
    .await
    .unwrap()
    .expect("remote INSERT in zero-disk mode");

    // 2. Remote S3 Iceberg COMPACT (distributed across workers, 100% in-memory).
    let c3 = control.clone();
    let compact_report = tokio::task::spawn_blocking(move || {
        c3.execute_sql(
            "OPTIMIZE TABLE ro_lake (MIN_FILE_SIZE '1MiB', TARGET_FILE_SIZE '4MiB')",
            Some(1),
        )
    })
    .await
    .unwrap()
    .expect("remote Iceberg compaction in zero-disk mode");
    assert_eq!(
        compact_report.routing_mode,
        goose_control::RoutingMode::DistributedCluster
    );
    assert!(compact_report.rows[0][2].as_u64().unwrap() >= 2);
    assert!(
        compact_report.rows[0][3].as_u64().unwrap() < compact_report.rows[0][2].as_u64().unwrap()
    );

    // 3. Persist and paginate Parquet results without local disk.
    let response = goose_control::http_post_json(
        &format!("http://{http_addr}/api/v1/jobs"),
        &json!({
                "sql": "SELECT id, amount FROM ro_lake ORDER BY id",
                "result_mode": "spill_parquet",
                "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    let job_resp: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(job_resp["state"], "SUCCEEDED", "job resp: {job_resp}");
    let result_uri = job_resp["result_uri"]
        .as_str()
        .expect("result_uri must be present on spilled job");
    assert!(result_uri.starts_with(&format!("s3://{BUCKET}/state/results/job_")));
    let job_id = job_resp["job_id"].as_str().unwrap();
    assert_eq!(job_resp["total_rows"].as_u64(), Some(8));
    assert!(job_resp.get("rows").is_none());
    let url = format!("http://{http_addr}/api/v1/jobs/{job_id}/results?chunk=0&limit=3");
    let response =
        goose_control::http_request("GET", &url, None, &[("Accept", "application/json")])
            .await
            .unwrap();
    let preview: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(preview["rows"], json!([[1, 10], [2, 20], [3, 30]]));
    let rows =
        crate::common::job_rows(&format!("http://{http_addr}/api/v1/jobs"), job_id, &[]).await;
    assert_eq!(rows.as_array().unwrap().len(), 8);
    assert_eq!(rows[7], json!([8, 80]));

    // 4. Verify ZERO staging/compaction/result files were created in std::env::temp_dir().
    let after_tmp = snapshot_goose_temp_entries();
    let created_tmp: Vec<_> = after_tmp.difference(&before_tmp).cloned().collect();
    assert!(
        created_tmp.is_empty(),
        "zero-local-disk mode must not create any staging/compaction/results files in temp_dir, found: {created_tmp:?}"
    );

    w1.stop();
    w2.stop();
    http_server.stop().await;
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}
#[derive(Debug, Clone)]
struct CapturedHttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Value,
}

async fn start_capture_http_server(
    captured: Arc<Mutex<Vec<CapturedHttpRequest>>>,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, guard) = async_shutdown::new();
    let rx = guard.watch();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.shutdown_requested() => break,
                Ok((mut sock, _)) = listener.accept() => {
                    let cap = Arc::clone(&captured);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 4096];
                        let header_end = loop {
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break pos;
                            }
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        let hdr = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                        let mut lines = hdr.split("\r\n");
                        let req_line = lines.next().unwrap_or("");
                        let mut parts = req_line.split_whitespace();
                        let method = parts.next().unwrap_or("").to_owned();
                        let path = parts.next().unwrap_or("/").to_owned();
                        let mut headers = HashMap::new();
                        for line in lines {
                            if let Some((k, v)) = line.split_once(':') {
                                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                            }
                        }
                        let len = headers
                            .get("content-length")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(0);
                        let body_start = header_end + 4;
                        while buf.len() < body_start + len {
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                        let body: Value = serde_json::from_slice(&buf[body_start..body_start + len])
                            .unwrap_or(Value::Null);
                        cap.lock().unwrap().push(CapturedHttpRequest {
                            method,
                            path,
                            headers,
                            body,
                        });
                        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            }
        }
    });
    (addr, shutdown, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_and_authenticated_webhook_provisioners() {
    let plan = ProvisioningPlan {
        coordinator_id: "coord-42".into(),
        desired_workers: 2,
        min_workers: 0,
        max_workers: 8,
        workers: vec![PoolWorker {
            worker_id: "goose-worker-7c9f-abc".into(),
            generation: 7,
            state: WorkerLifecycleState::Draining,
            releasable: true,
        }],
        coordinator_http_url: Some("http://goose-coordinator:8080".into()),
        shuffle_uri: Some("s3://worker-bucket/_goose_shuffle".into()),
    };

    goose_control::ManualProvisioner
        .reconcile(&plan)
        .await
        .unwrap();
    let wh_reqs = Arc::new(Mutex::new(Vec::new()));
    let (wh_addr, wh_shutdown, wh_handle) = start_capture_http_server(Arc::clone(&wh_reqs)).await;
    let webhook = WebhookProvisioner::with_token(
        format!("http://{wh_addr}/reconcile"),
        Some("webhook-secret-42".into()),
    );
    assert_eq!(webhook.name(), "webhook");
    webhook.reconcile(&plan).await.expect("webhook reconcile");

    let wh_recorded = wh_reqs.lock().unwrap().clone();
    assert_eq!(wh_recorded.len(), 1);
    assert_eq!(wh_recorded[0].method, "POST");
    assert_eq!(wh_recorded[0].path, "/reconcile");
    assert_eq!(
        wh_recorded[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("Bearer webhook-secret-42")
    );
    assert_eq!(wh_recorded[0].body["coordinator_id"], json!("coord-42"));
    assert_eq!(wh_recorded[0].body["desired_workers"], json!(2));
    assert_eq!(
        wh_recorded[0].body["workers"],
        json!([{
            "worker_id": "goose-worker-7c9f-abc",
            "generation": "7",
            "state": "Draining",
            "releasable": true
        }])
    );
    assert_eq!(
        wh_recorded[0].body["coordinator_http_url"],
        json!("http://goose-coordinator:8080")
    );
    assert_eq!(
        wh_recorded[0].body["shuffle_uri"],
        json!("s3://worker-bucket/_goose_shuffle")
    );

    wh_shutdown.request_shutdown();
    let _ = wh_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tunnel_only_workers_run_distributed_auto_object_store_shuffle_and_scan_budget() {
    let mut initial_objects = HashMap::new();
    initial_objects.insert(
        "datasets/sales/part_0.parquet".into(),
        encode_sales_parquet(&[1, 2, 3], &[100, 200, 300]),
    );
    initial_objects.insert(
        "datasets/sales/part_1.parquet".into(),
        encode_sales_parquet(&[4, 5, 6], &[400, 500, 600]),
    );
    initial_objects.insert(
        "datasets/customers/part_0.parquet".into(),
        encode_customers_parquet(&[1, 2, 7], &["gold", "silver", "bronze"]),
    );
    initial_objects.insert(
        "datasets/customers/part_1.parquet".into(),
        encode_customers_parquet(&[3, 4, 8], &["gold", "platinum", "silver"]),
    );

    let s3_state = Arc::new(MockS3Server::new(initial_objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let token_str = "tunnel-cluster-token";
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 64,
        warehouse_dir: None,
        warehouse_location: Some(format!("s3://{BUCKET}/warehouse")),
        default_storage_credentials: creds.clone(),
        memory_limit_bytes: None,
        // Keep Auto so multi-worker tunnel execution must automatically choose ObjectStore shuffle
        // using the warehouse-derived `<warehouse>/_goose_shuffle` URI.
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: None,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            cluster_auth: BearerToken::new(token_str.into()).unwrap().into(),
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let http_url = format!("http://{}", http_server.addr);

    // 1. Unauthenticated WebSocket upgrade is rejected, and REST register cannot spoof tunnel://.
    let unauth_ws = goose_io::ws::connect_websocket(
        &format!("{http_url}/api/v1/internal/worker/channel"),
        &[],
        std::time::Duration::from_secs(5),
    )
    .await;
    assert!(unauth_ws.is_err(), "unauthenticated WS upgrade must fail");
    let spoof_err = control
        .register_worker("spoof".into(), "tunnel://spoof#1".into(), None, 2)
        .unwrap_err();
    assert_eq!(spoof_err.code, goose_ir::ErrorCode::InvalidSql);

    // 2. Start two tunnel-only workers with NO inbound TCP sockets bound (`direct_addr() == None`).
    let storage = goose_io::io_storage_provider_with_spill_dir(None);
    let worker_cfg = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let mut w1 = goose_exec::WorkerNode::start_tunnel_only(
        worker_cfg.clone(),
        Arc::clone(&storage),
        Some(goose_exec::distributed::transport::RpcAuthToken::new(
            token_str,
        )),
        None,
    )
    .unwrap();
    let mut w2 = goose_exec::WorkerNode::start_tunnel_only(
        worker_cfg,
        storage,
        Some(goose_exec::distributed::transport::RpcAuthToken::new(
            token_str,
        )),
        None,
    )
    .unwrap();
    assert!(w1.direct_addr().is_none());
    assert!(w2.direct_addr().is_none());

    let ch1 = goose_control::worker_channel::WorkerChannelClient::connect(
        &w1,
        &goose_control::worker_channel::WorkerChannelConfig {
            coordinator_url: http_url.clone(),
            worker_id: "w-tunnel-1".into(),
            direct_tcp_addr: None,
            http_addr: None,
            auth_token: Some(token_str.into()),
        },
    )
    .await
    .unwrap();
    let ch2 = goose_control::worker_channel::WorkerChannelClient::connect(
        &w2,
        &goose_control::worker_channel::WorkerChannelConfig {
            coordinator_url: http_url.clone(),
            worker_id: "w-tunnel-2".into(),
            direct_tcp_addr: None,
            http_addr: None,
            auth_token: Some(token_str.into()),
        },
    )
    .await
    .unwrap();

    let healthy = control.cluster.healthy_workers();
    assert_eq!(healthy.len(), 2);
    for entry in &healthy {
        assert!(entry.rpc_addr.starts_with("tunnel://"));
        assert!(entry.direct_tcp_addr.is_none());
    }

    // 3. Register remote Parquet tables on coordinator only; execute a multi-stage JOIN + GROUP BY
    //    across both tunnel-only workers under ShuffleMode::Auto (auto-selecting ObjectStore).
    control
        .catalog
        .register_parquet_locations(
            "sales",
            vec![
                format!("s3://{BUCKET}/datasets/sales/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/sales/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();
    control
        .catalog
        .register_parquet_locations(
            "customers",
            vec![
                format!("s3://{BUCKET}/datasets/customers/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/customers/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();

    let ctrl_exec = control.clone();
    let res = tokio::task::spawn_blocking(move || {
        ctrl_exec
            .execute_sql(
                "SELECT c.tier, SUM(s.amount) AS total \
                 FROM sales s JOIN customers c ON s.id = c.id \
                 GROUP BY c.tier ORDER BY c.tier",
                Some(100),
            )
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        res.routing_mode,
        goose_control::history::RoutingMode::DistributedCluster
    );
    assert_eq!(
        res.rows,
        vec![
            vec![json!("gold"), json!(400)],
            vec![json!("platinum"), json!(400)],
            vec![json!("silver"), json!(200)],
        ]
    );

    // 4. Verify bidirectional scan-byte budget accounting (Worker -> Coordinator ChargeScanBytes
    //    over the exact same outbound WebSocket channel, with no coordinator TCP credit listener).
    let budget_body = serde_json::to_vec(&json!({
        "sql": "SELECT COUNT(*), SUM(o_totalprice) FROM sample.tpch.orders",
        "limits": { "max_scan_bytes": 100_000_000 },
        "wait_ms": 10000
    }))
    .unwrap();
    let budget_resp = goose_control::http_request(
        "POST",
        &format!("{http_url}/api/v1/jobs"),
        Some(&budget_body),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    let budget_json: Value = serde_json::from_slice(&budget_resp.body).unwrap();
    assert_eq!(
        budget_json["state"],
        json!("SUCCEEDED"),
        "bounded remote scan over tunnel must succeed and debit scan credit: {budget_json}"
    );
    assert_eq!(budget_json["routing_mode"], json!("DistributedCluster"));
    let charged = budget_json["progress"]["charged_scan_bytes"]
        .as_u64()
        .unwrap_or(0);
    assert!(
        charged > 0,
        "workers must charge scan bytes back to coordinator over the tunnel: {budget_json}"
    );

    // 4b. Verify streaming root stage results (`StageResultBatch` + `ResultCredit`) over the
    //     WebSocket tunnel via `/api/v1/jobs` with `result_mode: "stream_arrow"` + live cursor.
    let stream_body = serde_json::to_vec(&json!({
        "sql": "SELECT c.tier, SUM(s.amount) AS total FROM sales s JOIN customers c ON s.id = c.id GROUP BY c.tier ORDER BY c.tier",
        "result_mode": "stream_arrow",
        "wait_ms": 0
    }))
    .unwrap();
    let stream_resp = goose_control::http_request(
        "POST",
        &format!("{http_url}/api/v1/jobs"),
        Some(&stream_body),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(stream_resp.status, 202);
    let stream_job: Value = serde_json::from_slice(&stream_resp.body).unwrap();
    let stream_job_id = stream_job["job_id"].as_str().unwrap();
    let arrow_resp = goose_control::http_request(
        "GET",
        &format!("{http_url}/api/v1/jobs/{stream_job_id}/results?format=arrow"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(arrow_resp.status, 200);
    assert!(
        !arrow_resp.body.is_empty(),
        "stream_arrow job over tunnel workers must stream Arrow IPC bytes"
    );

    // 5. Closing worker 2's outbound channel immediately marks it Offline (no 30s heartbeat wait),
    //    while single-worker queries continue cleanly on worker 1.
    ch2.close().await;
    let deadline = fastant::Instant::now() + std::time::Duration::from_secs(3);
    while control.cluster.healthy_workers().len() != 1 {
        assert!(
            fastant::Instant::now() < deadline,
            "disconnected tunnel worker must be marked offline immediately"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(control.cluster.healthy_workers()[0].worker_id, "w-tunnel-1");

    let ctrl_single = control.clone();
    let single_res = tokio::task::spawn_blocking(move || {
        ctrl_single
            .execute_sql("SELECT SUM(amount) FROM sales", Some(100))
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(single_res.rows, vec![vec![json!(2100)]]);

    // 6. Local-path shuffle_uri is rejected on ControlPlane (local disk is for scratch_dir only).
    let local_shuffle = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        default_storage_credentials: creds.clone(),
        shuffle_mode: ShuffleMode::ObjectStore,
        shuffle_uri: Some("/tmp/not-a-remote-uri".into()),
        ..Default::default()
    });
    let _local_w = common::registered_worker(&local_shuffle, "w-local", None);
    local_shuffle
        .catalog
        .register_parquet_locations(
            "sales",
            vec![format!("s3://{BUCKET}/datasets/sales/part_0.parquet")],
            creds.clone(),
        )
        .unwrap();
    let local_err = tokio::task::spawn_blocking(move || {
        local_shuffle.execute_sql("SELECT COUNT(*) FROM sales", None)
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(local_err.code, goose_ir::ErrorCode::InvalidSql);
    assert!(local_err.message.contains("remote object-store URI"));

    ch1.close().await;
    tokio::task::spawn_blocking(move || {
        w1.stop();
        w2.stop();
    })
    .await
    .unwrap();
    drop(http_server);
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}
