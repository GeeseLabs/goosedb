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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::JobStore;
use goose_control::MemoryJobStore;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_server::route_request_for_test as route_request;
use goose_control::notebooks::test_support::*;
use goose_control::notebooks::*;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

fn make_req(
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> ParsedHttpRequest {
    let mut h: HashMap<String, String> = headers
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), (*v).to_owned()))
        .collect();
    h.entry("host".into())
        .or_insert_with(|| "127.0.0.1:8080".into());
    ParsedHttpRequest {
        method: method.into(),
        path: path.into(),
        query: Default::default(),
        headers: h,
        body,
        keep_alive: false,
        http_11: true,
    }
}

async fn wait_job(control: &ControlPlane, id: String) -> goose_control::JobRecord {
    for _ in 0..100 {
        if let Some(rec) = control.jobs.wait(&id, Duration::from_millis(200)).await
            && rec.state.terminal()
        {
            return rec;
        }
    }
    panic!("job {id} did not reach terminal state");
}

fn write_parquet_file(path: &Path, ids: &[i64], amounts: &[i64]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let id_vec = Vector::from_scalars(
        &DataType::Int64,
        &ids.iter()
            .map(|&v| ScalarValue::Int64(v))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let amt_vec = Vector::from_scalars(
        &DataType::Int64,
        &amounts
            .iter()
            .map(|&v| ScalarValue::Int64(v))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let batch = RowVector::new(schema.clone(), vec![id_vec, amt_vec]).unwrap();
    let mut writer = goose_io::StreamingParquetWriter::new(path, &schema, 65_536).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
}

#[tokio::test]
async fn cell_inputs_reuse_materialized_inline_and_spilled_results_without_reexecuting_source() {
    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("events.parquet");
    write_parquet_file(&pq_path, &[1, 2, 3, 4], &[10, 50, 100, 200]);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(32)),
        JobOptions {
            job_store_tier: goose_control::JobStoreTier::Scratch,
            scratch_dir: Some(dir.path().join("scratch")),
            ..Default::default()
        },
    )
    .unwrap();

    control
        .catalog
        .register_parquet("events", vec![pq_path.clone()])
        .unwrap();
    let dim_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let dim_batch = RowVector::new(
        Arc::new(dim_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(3), ScalarValue::Int64(4)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("spike".into()),
                    ScalarValue::Utf8("critical".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    control.catalog.register_custom_table(
        "dim_labels",
        Arc::new(goose_io::MemoryTableSource::new(
            "dim_labels",
            dim_schema,
            vec![dim_batch],
        )),
    );

    let j1 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT id, amount FROM events WHERE amount >= 50 ORDER BY id"),
        )
        .unwrap();
    let j1 = wait_job(&control, j1.job_id).await;
    assert_eq!(j1.state, JobState::Succeeded);
    assert_eq!(j1.total_rows, 3);
    assert!(
        j1.source_versions
            .iter()
            .any(|v| v.table == "events" && v.kind == "parquet")
    );

    // Delete backing Parquet file to prove downstream cell reuses materialized output.
    std::fs::remove_file(&pq_path).unwrap();

    let mut req2 =
        JobRequest::sql("SELECT id, amount FROM high_events WHERE amount >= 100 ORDER BY id");
    req2.inputs.insert("high_events".into(), j1.job_id);
    req2.result_mode = Some("spill_parquet".into());
    let j2 = control.jobs.submit(control.clone(), req2).unwrap();
    let j2 = wait_job(&control, j2.job_id).await;
    assert_eq!(j2.state, JobState::Succeeded);
    assert_eq!(j2.total_rows, 2);
    assert!(j2.result_uri.is_some());

    let mut req3 = JobRequest::sql(
        "SELECT a.id, a.amount, d.label FROM cell_2 a JOIN dim_labels d ON a.id = d.id ORDER BY a.id",
    );
    req3.inputs.insert("cell_2".into(), j2.job_id);
    let j3 = control.jobs.submit(control.clone(), req3).unwrap();
    let j3 = wait_job(&control, j3.job_id).await;
    assert_eq!(j3.state, JobState::Succeeded);
    let page = control.jobs.page(&j3, 0, 10).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0][2], json!("spike"));
    assert_eq!(page[1][2], json!("critical"));
}

#[tokio::test]
async fn cell_input_alias_rejects_exact_leaf_and_lazy_directory_mount_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    write_parquet_file(&data_dir.join("lazy_events.parquet"), &[1], &[10]);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();

    // Mount lazy directory `raw` containing `lazy_events.parquet` (never queried yet).
    let raw_dir_literal = serde_json::to_string(&data_dir.to_string_lossy()).unwrap();
    let ws = WorkspaceSpec::parse(&format!(
        "[catalogs.raw]\ntype='directory'\nuri={raw_dir_literal}\nread_only=false"
    ))
    .unwrap();
    control.reload_workspace(None, Some(&ws)).unwrap();

    // Register a qualified table `sales.orders`.
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap()],
    )
    .unwrap();
    control.catalog.register_custom_table(
        "sales.orders",
        Arc::new(goose_io::MemoryTableSource::new(
            "sales.orders",
            schema,
            vec![batch],
        )),
    );

    let j1 = control
        .jobs
        .submit(control.clone(), JobRequest::sql("SELECT 42 AS v"))
        .unwrap();
    let j1 = wait_job(&control, j1.job_id).await;
    assert_eq!(j1.state, JobState::Succeeded);

    // Leaf conflict: `orders` conflicts with `sales.orders`.
    let mut req_leaf = JobRequest::sql("SELECT * FROM orders");
    req_leaf.inputs.insert("orders".into(), j1.job_id.clone());
    let err = control
        .jobs
        .submit(control.clone(), req_leaf)
        .expect_err("leaf alias `orders` must conflict with `sales.orders`");
    assert!(
        err.message
            .contains("conflicts with an existing table or view")
    );

    // Lazy directory mount conflict: `lazy_events` conflicts with undiscovered
    // `raw.lazy_events`.
    let mut req_lazy = JobRequest::sql("SELECT * FROM lazy_events");
    req_lazy.inputs.insert("lazy_events".into(), j1.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_lazy)
        .expect_err("alias `lazy_events` must conflict with lazy mounted `raw.lazy_events`");
    assert!(
        err.message
            .contains("conflicts with an existing table or view")
    );
}

#[tokio::test]
async fn request_workspace_can_only_tighten_never_raise_server_input_limits() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(16)),
            JobOptions {
                max_input_rows: 5,
                max_input_bytes: 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();

    let j_big = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i FROM range(8) AS t(i)"),
        )
        .unwrap();
    let j_big = wait_job(&control, j_big.job_id).await;
    assert_eq!(j_big.total_rows, 8);

    // Untrusted request workspace tries to raise cap to 1000 -> MUST still be rejected at
    // server cap (5)!
    let mut req_raise = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
    req_raise.inputs.insert("cell_1".into(), j_big.job_id);
    req_raise.workspace =
        Some(WorkspaceSpec::parse("[limits]\nmax_cell_input_rows = 1000").unwrap());
    let err = control
        .jobs
        .submit(control.clone(), req_raise)
        .expect_err("untrusted request must NOT be able to raise server max_input_rows");
    assert!(
        err.message
            .contains("exceeds cell input row limit (5 rows)")
    );
    assert!(err.message.contains("--max-cell-input-rows"));

    // Tightening below server cap (e.g. 2 rows on a 4-row job) IS enforced.
    let j_small = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i FROM range(4) AS t(i)"),
        )
        .unwrap();
    let j_small = wait_job(&control, j_small.job_id).await;
    let mut req_tighten = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
    req_tighten
        .inputs
        .insert("cell_1".into(), j_small.job_id.clone());
    req_tighten.workspace =
        Some(WorkspaceSpec::parse("[limits]\nmax_cell_input_rows = 2").unwrap());
    let err = control
        .jobs
        .submit(control.clone(), req_tighten)
        .expect_err("tighter per-request cap (2) must reject 4 rows");
    assert!(
        err.message
            .contains("exceeds cell input row limit (2 rows)")
    );

    // Duplicate aliases pointing to the SAME job_id count rows/bytes only ONCE!
    let mut req_dedup =
        JobRequest::sql("SELECT COUNT(*) FROM cell_1 JOIN my_rows ON cell_1.i = my_rows.i");
    req_dedup
        .inputs
        .insert("cell_1".into(), j_small.job_id.clone());
    req_dedup.inputs.insert("my_rows".into(), j_small.job_id);
    let j_dedup = control.jobs.submit(control.clone(), req_dedup).unwrap();
    let j_dedup = wait_job(&control, j_dedup.job_id).await;
    assert_eq!(j_dedup.state, JobState::Succeeded);
}

#[tokio::test]
async fn byte_limits_unknown_bytes_and_cumulative_multi_input_caps_are_enforced() {
    let store = Arc::new(MemoryJobStore::new(16));
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            store.clone(),
            JobOptions {
                max_input_rows: 10,
                max_input_bytes: 64,
                ..Default::default()
            },
        )
        .unwrap();

    // Produce 2 jobs of 4 rows each (cumulative 8 rows <= 10, but check byte limit & unknown
    // total_bytes).
    let j1 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i, 'payload_0123456789' AS txt FROM range(4) AS t(i)"),
        )
        .unwrap();
    let j1 = wait_job(&control, j1.job_id).await;
    let j2 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i, 'payload_0123456789' AS txt FROM range(4) AS t(i)"),
        )
        .unwrap();
    let j2 = wait_job(&control, j2.job_id).await;

    // Clear recorded `result.total_bytes` on j1 to prove unknown total_bytes does NOT bypass
    // byte cap!
    let mut rec1 = store.get(&j1.job_id).unwrap();
    rec1.result.total_bytes = None;
    store.update(&rec1).unwrap();

    let mut req_unknown_bytes = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
    req_unknown_bytes.inputs.insert("cell_1".into(), j1.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_unknown_bytes)
        .expect_err("unknown total_bytes must inspect actual bytes and enforce 64-byte limit");
    assert!(
        err.message
            .contains("exceeds cell input byte limit (64 bytes)")
    );

    // Cumulative row cap across 2 distinct jobs (6 + 6 = 12 > 10).
    let control_rows = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(16)),
            JobOptions {
                max_input_rows: 10,
                max_input_bytes: 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
    let a = wait_job(
        &control_rows,
        control_rows
            .jobs
            .submit(
                control_rows.clone(),
                JobRequest::sql("SELECT i FROM range(6) AS t(i)"),
            )
            .unwrap()
            .job_id,
    )
    .await;
    let b = wait_job(
        &control_rows,
        control_rows
            .jobs
            .submit(
                control_rows.clone(),
                JobRequest::sql("SELECT i FROM range(6) AS t(i)"),
            )
            .unwrap()
            .job_id,
    )
    .await;
    let mut req_cum = JobRequest::sql("SELECT * FROM c1 UNION ALL SELECT * FROM c2");
    req_cum.inputs.insert("c1".into(), a.job_id);
    req_cum.inputs.insert("c2".into(), b.job_id);
    let err = control_rows
        .jobs
        .submit(control_rows.clone(), req_cum)
        .expect_err("cumulative 12 rows must exceed max_input_rows=10");
    assert!(err.message.contains("cumulative 12 rows"));
    let _ = j2;
}

#[tokio::test]
async fn evicted_non_succeeded_cross_tenant_and_idempotency_inputs_behave_correctly() {
    let store = Arc::new(MemoryJobStore::new(2));
    let control = ControlPlane::new(Default::default())
        .with_job_store(store.clone(), JobOptions::default())
        .unwrap();

    // 1. Evicted upstream job -> HTTP 410 Gone (ErrorCode::Expired).
    let j1 = wait_job(
        &control,
        control
            .jobs
            .submit(control.clone(), JobRequest::sql("SELECT 1 AS a"))
            .unwrap()
            .job_id,
    )
    .await;
    let _j2 = wait_job(
        &control,
        control
            .jobs
            .submit(control.clone(), JobRequest::sql("SELECT 2 AS a"))
            .unwrap()
            .job_id,
    )
    .await;
    let j3 = wait_job(
        &control,
        control
            .jobs
            .submit(control.clone(), JobRequest::sql("SELECT 3 AS a"))
            .unwrap()
            .job_id,
    )
    .await;
    assert!(
        store.get(&j1.job_id).is_none(),
        "j1 should be evicted from store(cap=2)"
    );

    let mut req_evicted = JobRequest::sql("SELECT * FROM cell_1");
    req_evicted.inputs.insert("cell_1".into(), j1.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_evicted)
        .expect_err("evicted upstream job must return Expired");
    assert_eq!(err.code, goose_ir::ErrorCode::Expired);
    assert_eq!(err.code.http_status(), 410);

    // 2. Upstream job in FAILED state -> rejected.
    let mut failed_rec = store.get(&j3.job_id).unwrap();
    failed_rec.state = JobState::Failed;
    store.update(&failed_rec).unwrap();
    let mut req_failed = JobRequest::sql("SELECT * FROM cell_1");
    req_failed.inputs.insert("cell_1".into(), j3.job_id.clone());
    let err = control
        .jobs
        .submit(control.clone(), req_failed)
        .expect_err("FAILED upstream job must be rejected");
    assert!(err.message.contains("expected SUCCEEDED"));

    // 3. Upstream job in RUNNING state -> rejected.
    let mut running_rec = store.get(&j3.job_id).unwrap();
    running_rec.state = JobState::Running;
    store.update(&running_rec).unwrap();
    let mut req_running = JobRequest::sql("SELECT * FROM cell_1");
    req_running.inputs.insert("cell_1".into(), j3.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_running)
        .expect_err("RUNNING upstream job must be rejected");
    assert!(err.message.contains("expected SUCCEEDED"));

    // 4. Cross-tenant isolation & idempotency_key sensitivity to `inputs`.
    let control2 = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();
    let tenant_a = control2
        .clone()
        .with_tenant(goose_control::parse_tenant_for_test(Some("tenant-a")).unwrap());
    let ja = wait_job(
        &control2,
        control2
            .jobs
            .submit(tenant_a.clone(), JobRequest::sql("SELECT 10 AS v"))
            .unwrap()
            .job_id,
    )
    .await;
    let jb = wait_job(
        &control2,
        control2
            .jobs
            .submit(tenant_a.clone(), JobRequest::sql("SELECT 20 AS v"))
            .unwrap()
            .job_id,
    )
    .await;

    let tenant_b = control2
        .clone()
        .with_tenant(goose_control::parse_tenant_for_test(Some("tenant-b")).unwrap());
    let mut req_xtenant = JobRequest::sql("SELECT * FROM cell_1");
    req_xtenant
        .inputs
        .insert("cell_1".into(), ja.job_id.clone());
    let err = control2
        .jobs
        .submit(tenant_b, req_xtenant)
        .expect_err("cross-tenant job input must be rejected");
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);

    // Same idempotency_key with different `inputs` -> Conflict (409, non-retryable).
    let mut req_idem1 = JobRequest::sql("SELECT * FROM cell_1");
    req_idem1.idempotency_key = Some("nb-idem-1".into());
    req_idem1.inputs.insert("cell_1".into(), ja.job_id);
    let _ = wait_job(
        &control2,
        control2
            .jobs
            .submit(tenant_a.clone(), req_idem1)
            .unwrap()
            .job_id,
    )
    .await;
    let mut req_idem2 = JobRequest::sql("SELECT * FROM cell_1");
    req_idem2.idempotency_key = Some("nb-idem-1".into());
    req_idem2.inputs.insert("cell_1".into(), jb.job_id);
    let err = control2
        .jobs
        .submit(tenant_a, req_idem2)
        .expect_err("changing inputs with same idempotency_key must conflict");
    assert_eq!(err.code, goose_ir::ErrorCode::Conflict);
}

#[tokio::test]
async fn source_version_drift_detects_same_size_overwrite_and_ignores_client_location() {
    let dir = tempfile::tempdir().unwrap();
    let pq_path = dir.path().join("metrics.parquet");
    write_parquet_file(&pq_path, &[1, 2], &[10, 20]);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();
    control
        .catalog
        .register_parquet("metrics", vec![pq_path.clone()])
        .unwrap();

    let j1 = wait_job(
        &control,
        control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT SUM(amount) FROM metrics"),
            )
            .unwrap()
            .job_id,
    )
    .await;
    assert_eq!(j1.state, JobState::Succeeded);
    assert!(!j1.source_versions.is_empty());

    let drift_before =
        check_source_versions(&control, None, &j1.source_versions, &AtomicBool::new(false))
            .unwrap();
    assert!(drift_before.is_empty());

    // Overwrite with DIFFERENT values of the SAME row count (content hash detects even
    // same-size/same-ms).
    write_parquet_file(&pq_path, &[1, 2], &[10, 99]);

    let drift_after =
        check_source_versions(&control, None, &j1.source_versions, &AtomicBool::new(false))
            .unwrap();
    assert_eq!(drift_after.len(), 1);
    assert_eq!(drift_after[0].table, "metrics");
    assert_eq!(drift_after[0].status, "changed");

    // Passing an arbitrary client-supplied `location` for a non-existent table MUST NOT probe
    // the host filesystem; it must simply return `status: "unknown"`.
    let secret_file = dir.path().join("secret.txt");
    std::fs::write(&secret_file, "host-secret").unwrap();
    let probe = vec![SourceVersionDto {
        table: "nonexistent_probe".into(),
        kind: "parquet".into(),
        location: Some(secret_file.to_string_lossy().into_owned()),
        snapshot_id: None,
        etag: None,
        mtime_ms: None,
        size_bytes: None,
        fingerprint: "fake".into(),
    }];
    let resp = check_source_versions(&control, None, &probe, &AtomicBool::new(false)).unwrap();
    assert_eq!(resp.len(), 1);
    assert_eq!(resp[0].status, "unknown");
    assert!(resp[0].current_fingerprint.is_none());
}

#[tokio::test]
async fn notebooks_api_blocks_dns_rebinding_missing_or_null_origin_and_bad_names() {
    let dir = tempfile::tempdir().unwrap();
    let nb_dir = dir.path().join("notebooks");
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                notebooks_dir: Some(nb_dir.clone()),
                // Even with insecure_no_auth=true, notebooks MUST enforce loopback Host +
                // Origin!
                insecure_no_auth: true,
                ..Default::default()
            },
        )
        .unwrap();

    let body = serde_json::to_vec(&json!({
        "content": "-- goose:notebook v1\n-- title: Test Chain\n\n-- %% cell: step1\nSELECT 1\n"
    }))
    .unwrap();

    // 1. DNS rebinding: attacker controls Host & Origin matching each other + Sec-Fetch-Site:
    //    same-origin!
    let rebind_put = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "evil.rebind.example:8080"),
            ("origin", "http://evil.rebind.example:8080"),
            ("sec-fetch-site", "same-origin"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(rebind_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    assert!(!nb_dir.join("chain.goose.sql").exists());

    // 2. Missing Origin in local no-auth mode -> 403.
    let no_origin_put = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(no_origin_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );

    // 3. Origin: null -> 403.
    let null_origin_put = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "null"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(null_origin_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );

    // 4. Cross-site Sec-Fetch-Site -> 403.
    let xsite_put = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "http://127.0.0.1:8080"),
            ("sec-fetch-site", "cross-site"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(xsite_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );

    // 4b. Even when local socket is 0.0.0.0 (wildcard bind), arbitrary external Host is
    // rejected (matches_socket only allows exact IP literal match or loopback aliases).
    let wildcard_rebind = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "attacker.example:8080"),
            ("origin", "http://attacker.example:8080"),
            ("sec-fetch-site", "same-origin"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(wildcard_rebind, ([0, 0, 0, 0], 8080).into(), &control)
            .await
            .status,
        403
    );

    // 5. Traversal, backslash, absolute path, and Windows reserved names -> 400.
    for bad in [
        "/api/v1/notebooks/..%2Fescape.goose.sql",
        "/api/v1/notebooks/.hidden.goose.sql",
        "/api/v1/notebooks/plain.sql",
        "/api/v1/notebooks/a\\b.goose.sql",
        "/api/v1/notebooks//etc/passwd.goose.sql",
        "/api/v1/notebooks/CON.goose.sql",
        "/api/v1/notebooks/nul.goose.sql",
        "/api/v1/notebooks/COM1.goose.sql",
    ] {
        let req = make_req(
            "PUT",
            bad,
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        let status = route_request(req, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status;
        assert_eq!(status, 400, "path {bad} should be rejected with 400");
    }

    // 6. Valid same-origin loopback PUT writes atomically with no leftover temp files.
    let ok_put = make_req(
        "PUT",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "http://127.0.0.1:8080"),
            ("sec-fetch-site", "same-origin"),
            ("content-type", "application/json"),
        ],
        body,
    );
    assert_eq!(
        route_request(ok_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        200
    );
    let entries: Vec<String> = std::fs::read_dir(&nb_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["chain.goose.sql"]);

    // 7. Cross-origin DELETE rejected -> file intact; same-origin DELETE succeeds.
    let evil_del = make_req(
        "DELETE",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "https://evil.example"),
        ],
        Vec::new(),
    );
    assert_eq!(
        route_request(evil_del, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    assert!(nb_dir.join("chain.goose.sql").exists());

    let ok_del = make_req(
        "DELETE",
        "/api/v1/notebooks/chain.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "http://127.0.0.1:8080"),
            ("sec-fetch-site", "same-origin"),
        ],
        Vec::new(),
    );
    assert_eq!(
        route_request(ok_del, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        200
    );
    assert!(!nb_dir.join("chain.goose.sql").exists());
}

#[tokio::test]
async fn notebook_read_and_write_scopes_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let nb_dir = dir.path().join("notebooks");
    let mut tokens = goose_io::auth::StaticTokens::default();
    tokens
        .add(
            "reader-tok",
            goose_io::auth::Principal {
                subject: "reader".into(),
                tenant: "default".into(),
                scopes: BTreeSet::from(["notebook:read".into()]),
                roles: Vec::new(),
                quota: Default::default(),
            },
        )
        .unwrap();
    tokens
        .add(
            "writer-tok",
            goose_io::auth::Principal {
                subject: "writer".into(),
                tenant: "default".into(),
                scopes: BTreeSet::from(["notebook:write".into()]),
                roles: Vec::new(),
                quota: Default::default(),
            },
        )
        .unwrap();
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
                notebooks_dir: Some(nb_dir),
                ..Default::default()
            },
        )
        .unwrap();

    let body = serde_json::to_vec(&json!({ "content": "-- goose:notebook v1\n" })).unwrap();

    let list_req = make_req(
        "GET",
        "/api/v1/notebooks",
        &[("authorization", "Bearer reader-tok")],
        Vec::new(),
    );
    assert_eq!(
        route_request(list_req, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        200
    );
    let writer_get = make_req(
        "GET",
        "/api/v1/notebooks",
        &[("authorization", "Bearer writer-tok")],
        Vec::new(),
    );
    assert_eq!(
        route_request(writer_get, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    let reader_put = make_req(
        "PUT",
        "/api/v1/notebooks/auth.goose.sql",
        &[
            ("authorization", "Bearer reader-tok"),
            ("content-type", "application/json"),
        ],
        body.clone(),
    );
    assert_eq!(
        route_request(reader_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    let writer_put = make_req(
        "PUT",
        "/api/v1/notebooks/auth.goose.sql",
        &[
            ("authorization", "Bearer writer-tok"),
            ("content-type", "application/json"),
        ],
        body,
    );
    assert_eq!(
        route_request(writer_put, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        200
    );
}

#[tokio::test]
async fn cell_input_rejects_cross_owner_job_reference() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();

    let mut owner_a = control.clone();
    *owner_a.principal_mut_for_test() = Arc::new(goose_io::auth::Principal {
        subject: "alice".into(),
        tenant: "default".into(),
        scopes: BTreeSet::from(["query:read".into()]),
        roles: Vec::new(),
        quota: Default::default(),
    });
    let j1 = wait_job(
        &control,
        control
            .jobs
            .submit(owner_a, JobRequest::sql("SELECT 7 AS secret_val"))
            .unwrap()
            .job_id,
    )
    .await;
    assert_eq!(j1.state, JobState::Succeeded);

    let mut owner_b = control.clone();
    *owner_b.principal_mut_for_test() = Arc::new(goose_io::auth::Principal {
        subject: "bob".into(),
        tenant: "default".into(),
        scopes: BTreeSet::from(["query:read".into()]),
        roles: Vec::new(),
        quota: Default::default(),
    });
    let mut req = JobRequest::sql("SELECT * FROM cell_1");
    req.inputs.insert("cell_1".into(), j1.job_id);
    let err = control
        .jobs
        .submit(owner_b, req)
        .expect_err("cross-owner job input must be rejected");
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);
}

#[cfg(unix)]
#[tokio::test]
async fn notebooks_api_rejects_symlink_targets_and_symlinked_directory() {
    let dir = tempfile::tempdir().unwrap();
    let nb_dir = dir.path().join("notebooks");
    std::fs::create_dir_all(&nb_dir).unwrap();
    let outside = dir.path().join("outside.txt");
    std::fs::write(&outside, "secret").unwrap();
    std::os::unix::fs::symlink(&outside, nb_dir.join("link.goose.sql")).unwrap();

    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                notebooks_dir: Some(nb_dir),
                ..Default::default()
            },
        )
        .unwrap();

    let get_req = make_req("GET", "/api/v1/notebooks/link.goose.sql", &[], Vec::new());
    assert_eq!(
        route_request(get_req, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    let put_req = make_req(
        "PUT",
        "/api/v1/notebooks/link.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "http://127.0.0.1:8080"),
            ("content-type", "application/json"),
        ],
        serde_json::to_vec(&json!({ "content": "overwritten" })).unwrap(),
    );
    assert_eq!(
        route_request(put_req, ([127, 0, 0, 1], 8080).into(), &control)
            .await
            .status,
        403
    );
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "secret");

    // Directory itself is a symlink -> rejected (403) on GET and PUT.
    let real_dir = dir.path().join("real_nb");
    std::fs::create_dir_all(&real_dir).unwrap();
    let sym_dir = dir.path().join("sym_nb");
    std::os::unix::fs::symlink(&real_dir, &sym_dir).unwrap();
    let control_sym = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                notebooks_dir: Some(sym_dir),
                ..Default::default()
            },
        )
        .unwrap();
    let list_sym = make_req("GET", "/api/v1/notebooks", &[], Vec::new());
    assert_eq!(
        route_request(list_sym, ([127, 0, 0, 1], 8080).into(), &control_sym)
            .await
            .status,
        403
    );
    let put_sym = make_req(
        "PUT",
        "/api/v1/notebooks/x.goose.sql",
        &[
            ("host", "127.0.0.1:8080"),
            ("origin", "http://127.0.0.1:8080"),
            ("content-type", "application/json"),
        ],
        serde_json::to_vec(&json!({ "content": "-- test\n" })).unwrap(),
    );
    assert_eq!(
        route_request(put_sym, ([127, 0, 0, 1], 8080).into(), &control_sym)
            .await
            .status,
        403
    );
    assert!(!real_dir.join("x.goose.sql").exists());
}

async fn post_check_versions(control: &ControlPlane, versions: &[SourceVersionDto]) -> u16 {
    let req = make_req(
        "POST",
        "/api/v1/notebooks/check-versions",
        &[("content-type", "application/json")],
        serde_json::to_vec(&json!({ "versions": versions })).unwrap(),
    );
    assert!(abandons_on_disconnect(&req));
    route_request(req, ([127, 0, 0, 1], 8080).into(), control)
        .await
        .status
}

#[tokio::test]
async fn check_versions_bounds_input_concurrency_and_lifetime() {
    let control = ControlPlane::new(Default::default());
    let version = |table: String| SourceVersionDto {
        table,
        kind: "parquet".into(),
        location: None,
        snapshot_id: None,
        etag: None,
        mtime_ms: None,
        size_bytes: None,
        fingerprint: "fixture".into(),
    };
    let one = vec![version("missing".into())];
    assert_eq!(post_check_versions(&control, &one).await, 200);
    let oversized: Vec<_> = (0..=MAX_CHECK_VERSIONS)
        .map(|i| version(format!("t{i}")))
        .collect();
    assert_eq!(post_check_versions(&control, &oversized).await, 400);
    let duplicate = vec![version("events".into()), version("EVENTS".into())];
    assert_eq!(post_check_versions(&control, &duplicate).await, 400);

    // Every slot is busy: the request is refused instead of queueing on the blocking pool.
    let held: Vec<_> = std::iter::from_fn(acquire_version_check_slot).collect();
    assert_eq!(held.len(), MAX_CONCURRENT_VERSION_CHECKS);
    assert_eq!(post_check_versions(&control, &one).await, 429);
    drop(held);
    assert_eq!(post_check_versions(&control, &one).await, 200);

    // An abandoned request or an expired inspection deadline stops before resolving tables.
    let abandoned = check_source_versions(&control, None, &one, &AtomicBool::new(true));
    assert_eq!(abandoned.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
    let expired = {
        let _limits = control.enter_inspection_limits_for_test(Some(0));
        check_source_versions(&control, None, &one, &AtomicBool::new(false))
    };
    assert_eq!(expired.unwrap_err().code, goose_ir::ErrorCode::Timeout);
}

#[test]
fn notebook_title_survives_a_multibyte_character_at_the_probe_boundary() {
    let title = "雪".repeat(10);
    let mut text = format!("-- goose:notebook v1\n-- title: {title}\n");
    let pad = 2047 - text.len();
    text.push_str("--");
    text.push_str(&"x".repeat(pad - 3));
    text.push('\n');
    text.push_str("雪雪\nSELECT 1\n");
    assert!(!text.is_char_boundary(2048));
    assert_eq!(probe_notebook_title(text.as_bytes()), Some(title.clone()));

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("snow.goose.sql"), &text).unwrap();
    let listed = list_notebooks(dir.path()).unwrap();
    assert_eq!(listed[0].title.as_deref(), Some(title.as_str()));
    let (content, _, size) = read_notebook(dir.path(), "snow.goose.sql").unwrap();
    assert_eq!((content.as_str(), size), (text.as_str(), text.len() as u64));
}

#[test]
fn notebook_reads_stop_at_the_size_limit_even_if_the_file_grows() {
    let limit = vec![b'-'; MAX_NOTEBOOK_BYTES];
    assert_eq!(
        read_notebook_text(limit.as_slice(), "n").unwrap().len(),
        MAX_NOTEBOOK_BYTES
    );
    let grown = vec![b'-'; MAX_NOTEBOOK_BYTES + 1];
    let error = read_notebook_text(grown.as_slice(), "n").unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
}

#[test]
fn portable_list_notebooks_skips_files_exceeding_max_bytes_and_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let content = "-- title: Portable Smoke\nSELECT 1;\n";
    let (_, written_size) =
        portable_write_notebook_atomic(dir.path(), "ok.goose.sql", content).unwrap();
    assert_eq!(written_size, content.len() as u64);

    let oversized_path = dir.path().join("oversized.goose.sql");
    let file = std::fs::File::create(&oversized_path).unwrap();
    file.set_len((MAX_NOTEBOOK_BYTES + 1) as u64).unwrap();
    drop(file);

    let listed = portable_list_notebooks(dir.path()).unwrap();
    assert_eq!(
        listed.len(),
        1,
        "oversized file must be skipped: {listed:?}"
    );
    assert_eq!(listed[0].name, "ok.goose.sql");
    assert_eq!(listed[0].title.as_deref(), Some("Portable Smoke"));

    let (read_back, _, size) = portable_read_notebook(dir.path(), "ok.goose.sql").unwrap();
    assert_eq!((read_back.as_str(), size), (content, content.len() as u64));

    let err = portable_read_notebook(dir.path(), "oversized.goose.sql").unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);

    portable_delete_notebook(dir.path(), "ok.goose.sql").unwrap();
    assert!(portable_list_notebooks(dir.path()).unwrap().is_empty());
}

#[tokio::test]
async fn workspace_reader_grants_stamp_replaced_objects_at_the_same_uri() {
    let store = Arc::new(crate::common::mock_s3::MockS3Server::default());
    let (addr, shutdown, service) =
        crate::common::mock_s3::start(store.clone(), "fixture", Some(("reader", "fixture-token")))
            .await;
    tokio::task::spawn_blocking(move || {
        use goose_io::workspace::{TrustPosture, WorkspaceFormat, parse_str};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.parquet");
        let replace = |id| {
            write_parquet_file(&path, &[id], &[10]);
            store.objects.write().unwrap().insert("events.parquet".into(), std::fs::read(&path).unwrap());
        };
        replace(1);
        let workspace = json!({
            "version":1,
            "auth":{"reader":{
                "type":"s3","endpoint":format!("http://{addr}"),"region":"us-east-1","url_style":"path",
                "scope":"s3://fixture/","access_key_id":{"literal":"reader"},
                "secret_access_key":{"literal":"fixture-secret"},"session_token":{"literal":"fixture-token"}
            }},
            "tables":{"events":{"uri":"s3://fixture/events.parquet","format":"parquet","auth":"reader"}}
        });
        let spec = parse_str(&workspace.to_string(), WorkspaceFormat::Json).unwrap();
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true, mode: "sql".into(), ..Default::default()
        });
        control.catalog.with_session_mut_for_test(|session| session.apply_workspace(&spec, TrustPosture::TrustedHost)).unwrap();
        let record = control.catalog.get_table("events").unwrap();
        assert!(record.is_other_registration_for_test());
        assert!(!serde_json::to_string(&record).unwrap().contains("fixture-secret"));
        let inspect = || {
            let before = store.signed_with_session_token.load(Ordering::Relaxed);
            let versions = collect_source_versions(&control, &["events".into()], &BTreeSet::new());
            assert!(store.signed_with_session_token.load(Ordering::Relaxed) > before);
            assert_eq!(versions.len(), 1);
            assert!(versions[0].etag.is_some());
            versions[0].fingerprint.clone()
        };
        let first = inspect();
        replace(2);
        assert_ne!(first, inspect());
    }).await.unwrap();
    shutdown.request_shutdown();
    service.await.unwrap();
}
