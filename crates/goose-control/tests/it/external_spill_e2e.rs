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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::io_storage_provider_with_spill_dir;
use goose_session::SessionContext;
use goose_vector::RowVector;

use crate::common::test_dir::TestDir;
use crate::parquet_fixture::assert_dir_empty_or_missing;
use crate::parquet_fixture::batch_from_columns;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::sorted_canonical_rows;
use crate::parquet_fixture::write_spilled_rows;
use crate::worker_fixture::start_worker;

fn write_parquet_file(path: &Path, schema: &Schema, batches: &[RowVector]) {
    crate::parquet_fixture::write_parquet_file(path, schema, 16_384, batches);
}

fn build_agg_dataset(path: &Path, total_rows: usize, num_groups: usize) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g_str", DataType::Utf8, true),
        Field::new("g_int", DataType::Int64, true),
        Field::new("v_i64", DataType::Int64, true),
        Field::new("v_f64", DataType::Float64, true),
        Field::new("v_dec", DataType::Decimal(24, 2), true),
        Field::new("v_str", DataType::Utf8, true),
    ]));
    let chunk = 16_384usize;
    let mut batches = Vec::new();
    let mut offset = 0usize;
    while offset < total_rows {
        let len = (total_rows - offset).min(chunk);
        let mut g_strs = Vec::with_capacity(len);
        let mut g_ints = Vec::with_capacity(len);
        let mut v_i64s = Vec::with_capacity(len);
        let mut v_f64s = Vec::with_capacity(len);
        let mut v_decs = Vec::with_capacity(len);
        let mut v_strs = Vec::with_capacity(len);
        for i in offset..offset + len {
            let g = i % num_groups;
            g_strs.push(if g == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("group_key_string_{g:06}_out_of_line_pad"))
            });
            g_ints.push(if g.is_multiple_of(17) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(g as i64)
            });
            v_i64s.push(ScalarValue::Int64((i as i64 % 500) - 200));
            v_f64s.push(ScalarValue::Float64(((i % 1_000) as f64) * 0.25 + 1.5));
            v_decs.push(ScalarValue::Decimal128(
                (i as i128 % 9_999) * 100 + 25,
                24,
                2,
            ));
            v_strs.push(ScalarValue::Utf8(format!("val_{:05}", (i * 7) % 10_000)));
        }
        batches.push(batch_from_columns(
            &schema,
            &[&g_strs, &g_ints, &v_i64s, &v_f64s, &v_decs, &v_strs],
            len,
        ));
        offset += len;
    }
    write_parquet_file(path, &schema, &batches);
}

#[test]
fn radix_hash_agg_spill_single_and_distributed_final_matches_oracle() {
    let dir = TestDir::new("agg_spill");
    let parquet_path = dir.path().join("agg_data.parquet");
    let local_spill_dir = dir.path().join("local_spill");
    let dist_coord_spill = dir.path().join("dist_coord_spill");
    let dist_w1_spill = dir.path().join("dist_w1_spill");
    let dist_w2_spill = dir.path().join("dist_w2_spill");
    build_agg_dataset(&parquet_path, 90_000, 30_000);

    let sql = "\
        SELECT g_str, g_int, COUNT(*) AS cnt, SUM(v_i64) AS s_i64, \
               AVG(v_f64) AS a_f64, MIN(v_str) AS mn_s, MAX(v_dec) AS mx_d, \
               SUM(v_dec) AS s_dec, STDDEV_SAMP(v_f64) AS sd_f64 \
        FROM t GROUP BY g_str, g_int";

    // 1. Unlimited-RAM oracle.
    let mut oracle_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: None,
        ..ExecutionConfig::default()
    });
    oracle_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let (oracle_batches, _) = run_sql_with_profile(&oracle_ctx, sql).unwrap();
    let oracle_canonical = sorted_canonical_rows(&oracle_batches);
    assert_eq!(oracle_canonical.len(), 30_000);

    // 2. Local single-node HashAgg spill (2 MiB budget + spill_dir).
    let mut spill_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    })
    .with_spill_dir(local_spill_dir.clone());
    spill_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let (spilled_batches, spilled_prof) =
        write_spilled_rows(&spill_ctx, sql, &dir.path().join("local_results"));
    assert!(
        spilled_prof.spilled_bytes > 0,
        "expected HashAgg Single to spill under 2 MiB budget"
    );
    assert!(spilled_prof.spill_files > 0);
    assert_eq!(sorted_canonical_rows(&spilled_batches), oracle_canonical);
    assert_dir_empty_or_missing(&local_spill_dir);

    // 3. Without spill_dir -> strict MemoryLimitExceeded.
    let mut oom_ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    });
    oom_ctx
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let oom_err = run_sql_with_profile(&oom_ctx, sql).unwrap_err();
    assert_eq!(oom_err.code, ErrorCode::MemoryLimitExceeded);

    // 4. Distributed 2-worker TCP cluster (Partial -> Exchange -> Final) with worker spill dirs.
    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        ..ExecutionConfig::default()
    };
    let mut w1 = start_worker(
        worker_cfg.clone(),
        io_storage_provider_with_spill_dir(Some(dist_w1_spill.clone())),
    );
    let mut w2 = start_worker(
        worker_cfg,
        io_storage_provider_with_spill_dir(Some(dist_w2_spill.clone())),
    );

    // First verify direct DistributedTcp parity via SessionContext with worker spill dirs.
    let mut dist_session = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        },
        ..ExecutionConfig::default()
    })
    .with_spill_dir(dist_coord_spill.clone());
    dist_session
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    let (dist_batches, dist_prof) =
        write_spilled_rows(&dist_session, sql, &dir.path().join("remote_results"));
    assert_eq!(sorted_canonical_rows(&dist_batches), oracle_canonical);
    assert!(
        dist_prof.spilled_bytes > 0 && dist_prof.spill_files > 0,
        "expected distributed HashAgg to spill on workers (spilled_bytes={}, spill_files={})",
        dist_prof.spilled_bytes,
        dist_prof.spill_files
    );

    // Next verify ControlPlane end-to-end: EXPLAIN ANALYZE surface spill stats.
    let cp = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        memory_limit_bytes: Some(2 * 1024 * 1024),
        scale_out_threshold_bytes: 1,
        spill_dir: Some(dist_coord_spill.clone()),
        ..ControlPlaneConfig::default()
    });
    cp.catalog
        .register_parquet("t", vec![parquet_path.clone()])
        .unwrap();
    cp.register_worker("w1".into(), w1.addr(), None, 2).unwrap();
    cp.register_worker("w2".into(), w2.addr(), None, 2).unwrap();

    let cp = cp.with_tenant(goose_ir::TenantTag::new("spill_test", 1).unwrap());
    let dir_copy = dir.path().join("control_results");
    let copy = format!(
        "COPY ({sql}) TO '{}' WITH (FORMAT PARQUET)",
        dir_copy.display()
    );
    let cp_res = cp.execute_sql(&copy, Some(10)).unwrap();
    assert_eq!(cp_res.sink_summary.unwrap().rows_written, 30_000);
    let metrics = cp.prometheus_metrics();
    let cpu = metrics
        .lines()
        .find_map(|line| {
            line.strip_prefix(r#"goose_tenant_cpu_seconds_total{tenant="spill_test"} "#)
        })
        .unwrap()
        .parse::<f64>()
        .unwrap();
    assert!(cpu > 0.0, "{cpu}");

    let explain = cp
        .execute_sql(&format!("EXPLAIN ANALYZE {copy}"), None)
        .unwrap();
    let explain_txt = explain.explain_text.as_deref().unwrap_or("");
    assert!(
        explain_txt.contains("spilled=") && explain_txt.contains("files="),
        "expected EXPLAIN ANALYZE output to include spilled= and files=, got:\n{explain_txt}"
    );

    w1.stop();
    w2.stop();
    assert_dir_empty_or_missing(&dist_coord_spill);
    assert_dir_empty_or_missing(&dist_w1_spill);
    assert_dir_empty_or_missing(&dist_w2_spill);
}

#[cfg(unix)]
#[tokio::test]
async fn read_only_spill_is_a_sanitized_server_error() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TestDir::new("readonly_spill");
    let spill = dir.path().join("private-scratch");
    std::fs::create_dir(&spill).unwrap();
    std::fs::set_permissions(&spill, std::fs::Permissions::from_mode(0o500)).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        memory_limit_bytes: Some(2 << 20),
        spill_dir: Some(spill.clone()),
        num_threads: 1,
        ..Default::default()
    });
    let server = crate::common::TestHttpServer::start(control).await;
    let payload = serde_json::json!({"sql":"SELECT i FROM generate_series(1,500000) AS t(i) ORDER BY i DESC"});
    let response =
        goose_control::http_post_json(&format!("{}/api/v1/query", server.url()), &payload)
            .await
            .unwrap();
    let job_response =
        goose_control::http_post_json(&format!("{}/api/v1/jobs", server.url()), &payload)
            .await
            .unwrap();
    server.stop().await;
    std::fs::set_permissions(&spill, std::fs::Permissions::from_mode(0o700)).unwrap();
    let body = String::from_utf8(response.body).unwrap();
    assert_eq!(response.status, 500, "{body}");
    assert!(body.contains("permission denied"), "{body}");
    assert!(
        !body.contains("private-scratch") && !body.contains("bearer"),
        "{body}"
    );
    let job_body = String::from_utf8(job_response.body).unwrap();
    assert!(job_body.contains("permission denied"), "{job_body}");
    assert!(
        !job_body.contains("private-scratch") && !job_body.contains("bearer"),
        "{job_body}"
    );
}

#[tokio::test]
async fn failed_aggregate_retains_spill_charges() {
    let dir = TestDir::new("failed_spill");
    let path = dir.path().join("input.parquet");
    build_agg_dataset(&path, 90_000, 30_000);
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        memory_limit_bytes: Some(2 << 20),
        spill_dir: Some(dir.path().join("spill")),
        ..Default::default()
    });
    control.catalog.register_parquet("t", vec![path]).unwrap();
    let request =
        goose_control::JobRequest::sql("SELECT g_str, 1 / (COUNT(*) - 3) FROM t GROUP BY g_str");
    let job = control.jobs.submit(control.clone(), request).unwrap();
    let job = control
        .jobs
        .wait(&job.job_id, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(
        job.error_code.as_deref(),
        Some("division_by_zero"),
        "{:?}",
        job.error
    );
    let bytes = job.progress.spilled_bytes;
    assert!(bytes > 0);
    assert!(
        control
            .prometheus_metrics()
            .lines()
            .any(|line| line == format!("goose_spill_bytes_total {bytes}"))
    );
}

#[test]
fn bounded_parquet_copy_streams_many_batches_and_rejects_an_oversize_value() {
    let dir = TestDir::new("bounded-parquet-copy");
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 1,
        memory_limit_bytes: Some(2 << 20),
        ..Default::default()
    });
    let good = dir.path().join("good.parquet");
    let sql = format!(
        "COPY (SELECT i, repeat(CAST(i AS VARCHAR), 60) AS s FROM generate_series(100000,159999) AS t(i)) TO '{}' WITH (FORMAT PARQUET)",
        good.display()
    );
    let written = control.execute_sql(&sql, None).unwrap();
    assert_eq!(written.sink_summary.unwrap().rows_written, 60_000);
    assert_eq!(
        control
            .execute_sql(
                &format!("SELECT SUM(length(s)) FROM '{}'", good.display()),
                Some(1)
            )
            .unwrap()
            .rows[0][0],
        21_600_000
    );

    let bad = dir.path().join("bad.parquet");
    let sql = format!(
        "COPY (SELECT repeat('x',600000) AS s) TO '{}' WITH (FORMAT PARQUET)",
        bad.display()
    );
    assert_eq!(
        control.execute_sql(&sql, None).unwrap_err().code,
        ErrorCode::MemoryLimitExceeded
    );
    assert!(!bad.exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}
