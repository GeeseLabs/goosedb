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

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::JobStore;
use goose_control::MemoryJobStore;
use goose_control::StreamingSha256;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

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
async fn job_inputs_reuse_materialized_inline_and_spilled_results_without_reexecuting_source() {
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

    // Delete backing Parquet file to prove downstream job reuses materialized output.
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
        "SELECT a.id, a.amount, d.label FROM stage_2 a JOIN dim_labels d ON a.id = d.id ORDER BY a.id",
    );
    req3.inputs.insert("stage_2".into(), j2.job_id);
    let j3 = control.jobs.submit(control.clone(), req3).unwrap();
    let j3 = wait_job(&control, j3.job_id).await;
    assert_eq!(j3.state, JobState::Succeeded);
    let page = control.jobs.page(&j3, 0, 10).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0][2], json!("spike"));
    assert_eq!(page[1][2], json!("critical"));
}

#[tokio::test]
async fn job_input_alias_rejects_exact_leaf_and_lazy_directory_mount_conflicts() {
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

    // Untrusted request workspace cannot declare max_input_rows (server-only setting).
    assert!(WorkspaceSpec::parse("[limits]\nmax_input_rows = 1000").is_err());

    // Server cap (5 rows) rejects the 8-row upstream job.
    let mut req_over = JobRequest::sql("SELECT COUNT(*) FROM input_1");
    req_over.inputs.insert("input_1".into(), j_big.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_over)
        .expect_err("upstream exceeding server max_input_rows (5) must be rejected");
    assert!(err.message.contains("exceeds input row limit (5 rows)"));
    assert!(err.message.contains("--max-input-rows"));

    // Upstream within server cap (4 rows <= 5) succeeds.
    let j_small = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i FROM range(4) AS t(i)"),
        )
        .unwrap();
    let j_small = wait_job(&control, j_small.job_id).await;

    // Duplicate aliases pointing to the SAME job_id count rows/bytes only ONCE!
    let mut req_dedup =
        JobRequest::sql("SELECT COUNT(*) FROM input_1 JOIN my_rows ON input_1.i = my_rows.i");
    req_dedup
        .inputs
        .insert("input_1".into(), j_small.job_id.clone());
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

    let j1 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT i, 'payload_0123456789' AS txt FROM range(4) AS t(i)"),
        )
        .unwrap();
    let j1 = wait_job(&control, j1.job_id).await;

    // Clear recorded `result.total_bytes` on j1 to prove unknown total_bytes does NOT bypass
    // byte cap!
    let mut rec1 = store.get(&j1.job_id).unwrap();
    rec1.result.total_bytes = None;
    store.update(&rec1).unwrap();

    let mut req_unknown_bytes = JobRequest::sql("SELECT COUNT(*) FROM input_1");
    req_unknown_bytes.inputs.insert("input_1".into(), j1.job_id);
    let err = control
        .jobs
        .submit(control.clone(), req_unknown_bytes)
        .expect_err("unknown total_bytes must inspect actual bytes and enforce 64-byte limit");
    assert!(err.message.contains("exceeds input byte limit (64 bytes)"));
    assert!(err.message.contains("--max-input-bytes"));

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

    let mut req_evicted = JobRequest::sql("SELECT * FROM input_1");
    req_evicted.inputs.insert("input_1".into(), j1.job_id);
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
    let mut req_failed = JobRequest::sql("SELECT * FROM input_1");
    req_failed
        .inputs
        .insert("input_1".into(), j3.job_id.clone());
    let err = control
        .jobs
        .submit(control.clone(), req_failed)
        .expect_err("FAILED upstream job must be rejected");
    assert!(err.message.contains("expected SUCCEEDED"));

    // 3. Upstream job in RUNNING state -> rejected.
    let mut running_rec = store.get(&j3.job_id).unwrap();
    running_rec.state = JobState::Running;
    store.update(&running_rec).unwrap();
    let mut req_running = JobRequest::sql("SELECT * FROM input_1");
    req_running.inputs.insert("input_1".into(), j3.job_id);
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
    let mut req_xtenant = JobRequest::sql("SELECT * FROM input_1");
    req_xtenant
        .inputs
        .insert("input_1".into(), ja.job_id.clone());
    let err = control2
        .jobs
        .submit(tenant_b, req_xtenant)
        .expect_err("cross-tenant job input must be rejected");
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);

    // Same idempotency_key with different `inputs` -> Conflict (409, non-retryable).
    let mut req_idem1 = JobRequest::sql("SELECT * FROM input_1");
    req_idem1.idempotency_key = Some("input-idem-1".into());
    req_idem1.inputs.insert("input_1".into(), ja.job_id);
    let _ = wait_job(
        &control2,
        control2
            .jobs
            .submit(tenant_a.clone(), req_idem1)
            .unwrap()
            .job_id,
    )
    .await;
    let mut req_idem2 = JobRequest::sql("SELECT * FROM input_1");
    req_idem2.idempotency_key = Some("input-idem-1".into());
    req_idem2.inputs.insert("input_1".into(), jb.job_id);
    let err = control2
        .jobs
        .submit(tenant_a, req_idem2)
        .expect_err("changing inputs with same idempotency_key must conflict");
    assert_eq!(err.code, goose_ir::ErrorCode::Conflict);
}

#[test]
fn streaming_sha256_matches_fips_vectors_and_arbitrary_chunking() {
    let vectors = [
        (
            b"".as_slice(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            b"abc".as_slice(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        (
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq".as_slice(),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
        ),
        (
            b"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu".as_slice(),
            "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1",
        ),
    ];
    for (input, expected) in vectors {
        for chunk_size in [1, 3, 7, 63, 64, 65, 1024] {
            let mut hasher = StreamingSha256::new();
            for chunk in input.chunks(chunk_size) {
                hasher.update(chunk);
            }
            assert_eq!(
                hasher.finalize_hex(),
                expected,
                "chunk_size={chunk_size} len={}",
                input.len()
            );
        }
    }
    // Cross-check multi-block payload against goose_io::auth::token_digest (reference SHA-256).
    let sample = "goosedb-upload-integrity-check-".repeat(257);
    let mut hasher = StreamingSha256::new();
    for chunk in sample.as_bytes().chunks(137) {
        hasher.update(chunk);
    }
    let expected_hex: String = goose_io::auth::token_digest(&sample)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(hasher.finalize_hex(), expected_hex);
}
