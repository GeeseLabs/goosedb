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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::jobs::*;
use serde_json::Value;
use serde_json::json;

#[test]
fn progress_ids_accept_legacy_integers_and_round_trip_as_decimal_strings() {
    let mut legacy = json!(JobProgressDto::default());
    legacy["distributed_execution_id"] = json!(u64::MAX);
    legacy["fragment_attempts"] = json!([{
        "stage":1, "shard":0, "width":1, "attempt":9007199254740993_u64,
        "worker":"w", "replay":false, "committed":false, "scanned_splits":1, "output_chunks":1
    }]);
    let progress: JobProgressDto = serde_json::from_value(legacy).unwrap();
    let wire = json!(progress);
    assert_eq!(wire["distributed_execution_id"], u64::MAX.to_string());
    assert_eq!(wire["fragment_attempts"][0]["attempt"], "9007199254740993");
    let decoded: JobProgressDto = serde_json::from_value(wire).unwrap();
    assert_eq!(decoded.distributed_execution_id, Some(u64::MAX));
    assert_eq!(decoded.fragment_attempts[0].attempt, (1 << 53) + 1);
}

#[test]
fn job_ids_are_monotonic_crockford_ulids() {
    let mut previous = String::new();
    for _ in 0..200 {
        let id = new_job_id();
        assert!(is_valid_job_id(&id));
        assert_eq!(id.len(), 30);
        let ulid = id.strip_prefix("job_").unwrap();
        assert!(ulid.bytes().all(|b| CROCKFORD_FOR_TEST.contains(&b)));
        assert!(id.as_bytes()[4] <= b'7');
        assert!(id > previous);
        previous = id;
    }
}

#[test]
fn script_statements_have_distinct_history_cursors() {
    let control = ControlPlane::new(Default::default());
    let result = control
        .jobs
        .execute(&control, "SELECT 1; SELECT 2", None)
        .unwrap();
    let history = &control.history;
    let newest = history.list(1).pop().unwrap();
    let older = history.page_for_test(2, None, Some(&newest.query_id));
    assert_eq!(older.len(), 1);
    assert!(older[0].query_id < newest.query_id);
    assert_eq!(
        history.get(&result.query_id).unwrap().sql.trim(),
        "SELECT 2"
    );
}

#[test]
fn retained_input_stage_budget_counts_aliases_and_keeps_spill_local() {
    let c = ControlPlane::new(Default::default());
    let id = c.jobs.execute(&c, "SELECT 17 AS k", None).unwrap().query_id;
    let record = c.jobs.store.get(&id).unwrap();
    let source = |budget: &mut usize| {
        c.jobs
            .results_for_test()
            .open(&record)
            .unwrap()
            .into_table_source("prior".into(), budget)
    };
    let mut budget = 1 << 20;
    let first = source(&mut budget);
    assert!(first.supports_distributed_scan());
    let charge = (1 << 20) - budget;
    assert!(charge >= first.encode_stage_source(&[]).unwrap().unwrap().len());
    let mut budget = charge;
    assert!(source(&mut budget).supports_distributed_scan());
    assert_eq!(budget, 0);
    assert!(!source(&mut budget).supports_distributed_scan());

    let dir = tempfile::tempdir().unwrap();
    let disk = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(4)),
            JobOptions {
                job_store_tier: JobStoreTier::Scratch,
                scratch_dir: Some(dir.path().into()),
                max_inline_result_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
    let id = disk
        .jobs
        .execute(&disk, "SELECT 17 AS k", None)
        .unwrap()
        .query_id;
    let record = disk.jobs.store.get(&id).unwrap();
    assert!(record.result_uri.is_some());
    let mut unlimited = usize::MAX;
    let source = disk
        .jobs
        .results_for_test()
        .open(&record)
        .unwrap()
        .into_table_source("prior".into(), &mut unlimited);
    assert!(!source.supports_distributed_scan());
}

#[test]
fn history_and_catalog_display_redact_embedded_credentials() {
    let raw = "https://user:sample-password@example.test/objects/secret.parquet?view=sample-value";
    let req = JobRequest::sql(format!("SELECT * FROM '{raw}'"));
    let history = JobRecord::new_for_test(new_job_id(), &req).sql;
    assert!(history.contains("secret.parquet"));
    assert!(!history.contains("sample-password"));
    assert!(!history.contains("sample-value"));
    let control = ControlPlane::new(Default::default());
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]);
    control.catalog.register_memory("display", schema, vec![]);
    let mut record = control.catalog.get_table("display").unwrap();
    record.paths = vec![raw.to_owned()];
    record.location = raw.to_owned();
    let json = serde_json::to_value(&record).unwrap();
    assert_eq!(
        json["location"],
        "https://example.test/objects/secret.parquet"
    );
    assert_eq!(json["paths"][0], json["location"]);
    assert!(!format!("{record:?}").contains("sample-value"));
    assert_eq!(record.location, raw);
}

#[tokio::test]
async fn read_only_server_mode_allows_select_and_blocks_writes_and_workspace_overrides() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(16)),
            JobOptions {
                read_only: true,
                ..Default::default()
            },
        )
        .unwrap();

    // Read-only SELECT succeeds through JobManager::submit.
    let record = control
        .jobs
        .submit(control.clone(), JobRequest::sql("SELECT 42 AS answer"))
        .unwrap();
    let done = control
        .jobs
        .wait(&record.job_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(done.state, JobState::Succeeded);

    // DDL and COPY TO mutations are rejected with AccessDenied.
    for sql in [
        "CREATE TABLE blocked_tbl AS SELECT 1 AS a",
        "COPY (SELECT 1 AS a) TO 's3://bucket/out.parquet'",
        "DROP TABLE IF EXISTS blocked_tbl",
    ] {
        let err = control
            .jobs
            .submit(control.clone(), JobRequest::sql(sql))
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{sql}");
    }

    // Per-job workspace overrides are rejected in read-only mode.
    let spec = goose_io::workspace::WorkspaceSpec::parse(
        r#"[auth.ext]
type="s3"
scope="s3://ext/"
endpoint="https://objects.invalid"
access_key_id.literal="fixture"
secret_access_key.literal="fixture""#,
    )
    .unwrap();
    let mut req = JobRequest::sql("SELECT 1");
    req.workspace = Some(spec);
    let err = control.jobs.submit(control.clone(), req).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);
}

#[test]
fn failed_jobs_publish_the_original_error_code() {
    let control = ControlPlane::new(Default::default());
    let mut request = JobRequest::sql("SELECT CAST('invalid' AS INT)");
    request.idempotency_key = Some("typed-failure-fixture".into());
    let (record, new) = control
        .jobs
        .reserve_for_test(&control, &request, |_| Ok(()))
        .unwrap();
    assert!(new.is_some());
    control
        .jobs
        .run_for_test(&control, &record.job_id, request.clone(), None, true)
        .unwrap_err();
    let record = control.jobs.store.get(&record.job_id).unwrap();
    assert_eq!(record.state, JobState::Failed);
    assert_eq!(record.error_code.as_deref(), Some("type_mismatch"));
    let (retry, new) = control
        .jobs
        .reserve_for_test(&control, &request, |_| Ok(()))
        .unwrap();
    assert!(new.is_some());
    assert_ne!(retry.job_id, record.job_id);
    control
        .jobs
        .run_for_test(&control, &retry.job_id, request.clone(), None, true)
        .unwrap_err();
    let retry = control.jobs.store.get(&retry.job_id).unwrap();
    assert_eq!(retry.state, JobState::Failed);
    assert_eq!(retry.error_code, record.error_code);
    let original = control.jobs.store.get(&record.job_id).unwrap();
    assert_eq!(original.state, JobState::Failed);
    assert_eq!(original.error_code, record.error_code);
}

#[test]
fn failed_job_locations_refer_to_the_original_parameterized_script() {
    let control = ControlPlane::new(Default::default());
    let sql = "SELECT $long;\n SELECT CASE WHEN TRUE THEN 1 ELSE $bad END";
    let mut request = JobRequest::sql(sql);
    request
        .params
        .insert("long".into(), json!("a much longer literal 雪"));
    request.params.insert("bad".into(), json!("wrong type 错"));
    let (record, _reservation) = control
        .jobs
        .reserve_for_test(&control, &request, |_| Ok(()))
        .unwrap();
    control
        .jobs
        .run_for_test(&control, &record.job_id, request, None, false)
        .unwrap_err();
    let site = control
        .jobs
        .store
        .get(&record.job_id)
        .unwrap()
        .sql_location
        .unwrap();
    assert_eq!(&sql[site.primary], "$bad");
    assert_eq!(&sql[site.related.unwrap()], "1");
}

#[test]
fn binds_only_parameter_tokens_and_keeps_strings_as_one_value() {
    let c = ControlPlane::new(Default::default());
    let params = BTreeMap::from([
        ("s".into(), json!("O'Brien; :other -- notes")),
        ("n".into(), json!(-17)),
        ("ok".into(), json!(true)),
        ("z".into(), Value::Null),
    ]);
    let sql = "SELECT 'Qué $s' AS \"col:s\", $s AS name,\n $n AS num, $ok AS ok, $z AS z /* :s */ -- $n\n";
    let bound = bind_params(sql, &params).unwrap();
    assert!(bound.contains("'Qué $s' AS \"col:s\""));
    assert!(bound.contains("/* :s */ -- $n"));
    let q = c.execute_sql(&bound, Some(2)).unwrap();
    assert_eq!(
        q.rows,
        vec![vec![
            json!("Qué $s"),
            params["s"].clone(),
            json!(-17),
            json!(true),
            Value::Null
        ]]
    );
    for word in [
        "'",
        "''",
        "a\\b",
        "line\nend",
        "read /* notes */:χ",
        "😀",
        "",
    ] {
        let bound = bind_params("SELECT $x", &BTreeMap::from([("x".into(), json!(word))])).unwrap();
        assert_eq!(c.execute_sql(&bound, Some(1)).unwrap().rows[0][0], word);
    }
    assert!(bind_params("select $missing", &params).is_err());
    assert!(bind_params("select $x", &BTreeMap::from([("x".into(), json!([1]))])).is_err());
}

#[test]
fn typed_params_preserve_float32_variant_binary_aliases_and_decimal38_38() {
    let c = ControlPlane::new(Default::default());
    for (ty, expected) in [
        ("FLOAT32", goose_ir::DataType::Float32),
        ("FLOAT4", goose_ir::DataType::Float32),
        ("FLOAT(24)", goose_ir::DataType::Float32),
        ("REAL", goose_ir::DataType::Float32),
        ("FLOAT", goose_ir::DataType::Float64),
        ("INT8", goose_ir::DataType::Int64),
        ("INT4", goose_ir::DataType::Int32),
        ("INT2", goose_ir::DataType::Int16),
    ] {
        for val in [json!(1.5), Value::Null] {
            let val = if expected.is_integer() && !val.is_null() {
                json!(42)
            } else {
                val
            };
            let bound = bind_params(
                "SELECT $v AS f",
                &BTreeMap::from([("v".into(), json!({"type": ty, "value": val}))]),
            )
            .unwrap();
            let q = c.execute_sql(&bound, Some(1)).unwrap();
            assert_eq!(
                q.schema.field(0).data_type,
                expected,
                "typed param {ty} ({val}) must bind to {expected}"
            );
        }
    }

    // FLOAT(24) preserves raw JSON digits so it rounds once to f32 (matching REAL), DEC(5,2)
    // routes through the shared SQL type parser, and TIMESTAMP(6)WITH TIME ZONE keeps its zone.
    let f24_req: JobRequest = serde_json::from_str(
        r#"{"sql":"SELECT $v AS f","params":{"v":{"type":"FLOAT(24)","value":1.000000059604644775390624}}}"#,
    )
    .unwrap();
    let f24_sql = bind_params(&f24_req.sql, &f24_req.params).unwrap();
    let f24_res = c.execute_sql(&f24_sql, Some(1)).unwrap();
    assert_eq!(
        f24_res.batches[0].column(0).get_scalar(0),
        goose_ir::ScalarValue::Float32(1.0_f32)
    );

    let dec_sql = bind_params(
        "SELECT $v AS d",
        &BTreeMap::from([("v".into(), json!({"type": "DEC(5, 2)", "value": "1.23"}))]),
    )
    .unwrap();
    let dec_res = c.execute_sql(&dec_sql, Some(1)).unwrap();
    assert_eq!(
        dec_res.schema.field(0).data_type,
        goose_ir::DataType::Decimal(5, 2)
    );

    assert!(
        bind_params(
            "SELECT $v",
            &BTreeMap::from([(
                "v".into(),
                json!({"type": "TIMESTAMP(6)WITH TIME ZONE", "value": "2026-01-01T00:00:00Z"}),
            )]),
        )
        .is_ok()
    );
    assert!(
        bind_params(
            "SELECT $v",
            &BTreeMap::from([(
                "v".into(),
                json!({"type": "TIMESTAMP(6)WITH TIME ZONE", "value": "2026-01-01T00:00:00"}),
            )]),
        )
        .is_err()
    );

    for (ty, val, expected_typeof) in [
        ("VARIANT", json!({"a": 1, "k": "it's ok"}), "object"),
        ("JSON", json!([1, true, null]), "array"),
        ("JSONB", json!(r#""hello""#), "varchar"),
        ("JSON", json!(r#"{"a":1}"#), "object"),
        ("VARIANT", json!(r#"{"a":1}"#), "varchar"),
        ("VARIANT", json!(42), "integer"),
        ("VARIANT", Value::Null, "null"),
    ] {
        let bound = bind_params(
            "SELECT $v AS v, COALESCE(VARIANT_TYPEOF($v), 'null') AS t",
            &BTreeMap::from([("v".into(), json!({"type": ty, "value": val}))]),
        )
        .unwrap();
        let q = c.execute_sql(&bound, Some(1)).unwrap();
        assert_eq!(q.schema.field(0).data_type, goose_ir::DataType::Variant);
        assert_eq!(q.rows[0][1], json!(expected_typeof));
    }

    for ty in ["BYTEA", "BLOB", "BINARY", "VARBINARY"] {
        let bound = bind_params(
            "SELECT $b AS b",
            &BTreeMap::from([("b".into(), json!({"type": ty, "value": "0x01ff"}))]),
        )
        .unwrap();
        let q = c.execute_sql(&bound, Some(1)).unwrap();
        assert_eq!(q.schema.field(0).data_type, goose_ir::DataType::Binary);
    }

    let frac38 = "0.12345678901234567890123456789012345678";
    let bound = bind_params(
        "SELECT $d AS d",
        &BTreeMap::from([("d".into(), json!({"type": "DECIMAL", "value": frac38}))]),
    )
    .unwrap();
    let q = c.execute_sql(&bound, Some(1)).unwrap();
    assert_eq!(
        q.schema.field(0).data_type,
        goose_ir::DataType::Decimal(38, 38)
    );
    assert_eq!(q.rows[0][0], json!(frac38));
    assert!(
        bind_params(
            "SELECT $d",
            &BTreeMap::from([(
                "d".into(),
                json!({"type": "DECIMAL", "value": "1.12345678901234567890123456789012345678"})
            )]),
        )
        .is_err()
    );

    let bound = bind_params(
        "SELECT $ts AS ts",
        &BTreeMap::from([(
            "ts".into(),
            json!({"type": "TIMESTAMPTZ", "value": "2024-01-15t12:34:56.123456789+0800"}),
        )]),
    )
    .unwrap();
    let q = c.execute_sql(&bound, Some(1)).unwrap();
    assert_eq!(q.rows[0][0], json!("2024-01-15 04:34:56.123456"));
}

#[test]
fn expired_deadline_skips_preflight_and_returns_timeout() {
    let control = ControlPlane::new(Default::default());
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let error = control.execute_sql("select 1", None).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Timeout);
    let error = control
        .jobs
        .execute(&control, "select 1", None)
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Timeout);
    assert_eq!(control.jobs.active_job_count(), 0);
}

#[test]
fn timeouts_during_admission_survive_cancellation_and_cleanup() {
    let control = ControlPlane::new(Default::default());
    let jobs = &control.jobs;
    let req = JobRequest::sql("select 1");
    let (job, reservation) = jobs.reserve_for_test(&control, &req, |_| Ok(())).unwrap();
    let id = &job.job_id;
    jobs.waiting_for_test(id, 1, JobState::Queued).unwrap();
    jobs.stop_timeout_for_test(id).unwrap();
    // Without removing a queued task from `exec_pool`, `stop()` records the reason
    // and leaves terminal publication to the runner / reservation drop.
    let stopped = jobs.cancel_job(id).unwrap();
    assert_eq!(stopped.state, JobState::Queued);
    let error = jobs
        .run_for_test(&control, id, req, None, false)
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Timeout);
    drop(reservation);
    assert_eq!(jobs.active_job_count(), 0);
    let published = jobs.store.get(id).unwrap();
    assert_eq!(published.state, JobState::Failed);
    assert_eq!(published.error_code.as_deref(), Some("timeout"));
}

#[test]
fn cancelling_queued_work_prevents_execution() {
    let c = ControlPlane::new(Default::default());
    let req = JobRequest::sql("select 1");
    let (mut j, new) = c.jobs.reserve_for_test(&c, &req, |_| Ok(())).unwrap();
    assert!(new.is_some());
    j.state = JobState::Queued;
    c.jobs.store.update(&j).unwrap();
    assert_eq!(
        c.jobs.cancel_job(&j.job_id).unwrap().state,
        JobState::Queued
    );
    assert_eq!(
        c.jobs
            .run_for_test(&c, &j.job_id, req, None, true)
            .unwrap_err()
            .message,
        CANCELLED_FOR_TEST
    );
    assert!(c.history.list(1).is_empty());
    drop(new);
    assert_eq!(
        c.jobs.cancel_job(&j.job_id).unwrap().state,
        JobState::Cancelled
    );
}

#[test]
fn inline_lru_and_spill_page_boundaries() {
    use goose_vector::RowVector;
    let probe = ControlPlane::new(Default::default());
    let response = probe
        .jobs
        .execute(&probe, "select 'aaaaaaaaaa'", None)
        .unwrap();
    let batch_bytes: usize = response
        .batches
        .iter()
        .map(RowVector::approx_memory_bytes)
        .sum();
    let opts = JobOptions {
        max_inline_result_bytes: batch_bytes,
        max_cached_result_bytes: 2 * batch_bytes,
        ..Default::default()
    };
    let c = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(20)), opts)
        .unwrap();
    let execute = |sql| c.jobs.execute(&c, sql, None).unwrap().query_id;
    let first = execute("select 'aaaaaaaaaa'");
    let second = execute("select 'bbbbbbbbbb'");
    let r = c.jobs.store.get(&first).unwrap();
    assert_eq!(c.jobs.page(&r, 0, 1).unwrap()[0][0], "aaaaaaaaaa");
    execute("select 'cccccccccc'");
    assert!(
        c.jobs
            .page(&c.jobs.store.get(&second).unwrap(), 0, 1)
            .is_err()
    );
    register_int_table(&c, "nums", 0..9000, 9000);
    let sql = "select i, i as i, NULL as z from nums order by i";
    let error = c.jobs.execute(&c, sql, None).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(error.message.contains("result_mode='stream'"));
    let failed = c.jobs.store.list(None, 1).pop().unwrap();
    assert_eq!(failed.state, JobState::Failed);
    assert!(failed.result_uri.is_none());
    let response = c.execute_sql(sql, None).unwrap();
    let returned = goose_control::batches_to_json_rows(&response.schema, &response.batches, 9000).1;
    drop(c);

    // When `scratch_dir` is explicitly configured, spills write `.parquet` files to
    // `<dir>/results`.
    let scratch_dir =
        std::env::temp_dir().join(format!("goose_results_disk_{}", goose_io::new_run_id()));
    let disk_opts = JobOptions {
        job_store_tier: JobStoreTier::Scratch,
        scratch_dir: Some(scratch_dir.clone()),
        max_inline_result_bytes: 128,
        max_cached_result_bytes: 70,
        ..Default::default()
    };
    let c_disk = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(1)), disk_opts)
        .unwrap();
    register_int_table(&c_disk, "nums", 0..9000, 9000);
    let disk_resp = c_disk
        .jobs
        .execute(
            &c_disk,
            "select i, i as i, NULL as z from nums order by i",
            None,
        )
        .unwrap();
    let disk_rec = c_disk.jobs.store.get(&disk_resp.query_id).unwrap();
    let disk_path = disk_rec.result_uri.as_ref().unwrap();
    let disk_file = std::path::Path::new(disk_path);
    assert_eq!(
        disk_file.parent(),
        Some(scratch_dir.join("results").as_path())
    );
    let file_name = disk_file.file_name().unwrap().to_str().unwrap();
    assert!(
        file_name.starts_with(&format!("{}_", disk_rec.job_id)) && file_name.ends_with(".parquet"),
        "unexpected scratch result filename: {file_name}"
    );
    assert!(disk_file.is_file());
    for (offset, n) in [(0, 2), (4095, 3), (8191, 3), (8999, 10), (9000, 1)] {
        assert_eq!(
            c_disk.jobs.page(&disk_rec, offset, n).unwrap(),
            &returned[offset..(offset + n).min(9000)]
        );
    }
    // The job can be evicted while an HTTP reader still owns the file.
    let reader = c_disk.jobs.results_for_test().open(&disk_rec).unwrap();
    c_disk.jobs.execute(&c_disk, "select 1", None).unwrap();
    assert!(c_disk.jobs.store.get(&disk_rec.job_id).is_none());
    assert!(std::path::Path::new(disk_path).exists());
    drop(reader);
    assert!(!std::path::Path::new(disk_path).exists());

    // Independent attempts can coexist until one publishes. Dropping the other
    // writer must remove only its own partial file, even for the same job id.
    let mut abandoned = c_disk
        .jobs
        .results_for_test()
        .writer("job_42", &disk_resp.schema, true);
    abandoned.push(disk_resp.batches[0].clone()).unwrap();
    let empty =
        disk_resp.batches[0]
            .clone()
            .with_selection(goose_vector::SelectivityVector::empty(
                disk_resp.batches[0].num_rows,
            ));
    let mut no_rows = c_disk
        .jobs
        .results_for_test()
        .writer("job_43", &disk_resp.schema, false);
    no_rows.push(empty.clone()).unwrap();
    assert!(
        no_rows
            .finish(c_disk.jobs.results_for_test())
            .unwrap()
            .is_none()
    );
    c_disk.jobs.results_for_test().discard("job_43");
    abandoned.push(empty).unwrap();
    assert_eq!(abandoned.rows(), disk_resp.batches[0].active_rows());
    let partials = || {
        std::fs::read_dir(scratch_dir.join("results"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "tmp"))
            .count()
    };
    assert_eq!(partials(), 1);

    // Saved data that loses publication to a timeout or cancellation is discarded.
    let uri = c_disk
        .jobs
        .results_for_test()
        .save("job_42", &disk_resp, true, &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    drop(abandoned);
    assert_eq!(partials(), 0);
    assert!(std::path::Path::new(&uri).is_file());
    c_disk.jobs.results_for_test().discard("job_42");
    assert!(!std::path::Path::new(&uri).exists());
    let outstanding = c_disk
        .jobs
        .results_for_test()
        .save("job_43", &disk_resp, true, &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    drop(c_disk);
    assert!(!std::path::Path::new(&outstanding).exists());
    std::fs::remove_dir_all(&scratch_dir).unwrap();
}

fn register_int_table(
    control: &ControlPlane,
    name: &str,
    values: impl IntoIterator<Item = i64>,
    chunk_size: usize,
) {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let scalars: Vec<_> = values.into_iter().map(ScalarValue::Int64).collect();
    let batches = scalars
        .chunks(chunk_size.max(1))
        .map(|chunk| {
            RowVector::new(
                Arc::new(schema.clone()),
                vec![Vector::from_scalars(&DataType::Int64, chunk).unwrap()],
            )
            .unwrap()
        })
        .collect();
    control.catalog.register_memory(name, schema, batches);
}

#[test]
fn ordered_parallel_project_with_duplicate_labels_keeps_all_9000_rows_in_order() {
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 16,
        ..Default::default()
    });
    register_int_table(&control, "nums", (0..9000).rev(), 512);
    for _ in 0..12 {
        let result = control
            .execute_sql(
                "select i, i as i, NULL as z from nums order by i",
                Some(9000),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 9000);
        for (i, row) in result.rows.iter().enumerate() {
            assert_eq!(row, &vec![json!(i), json!(i), Value::Null]);
        }
    }
}

#[cfg(unix)]
#[test]
fn scratch_directory_has_one_owner_and_rejects_linked_entries() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::fs::symlink;

    let root = std::env::temp_dir().join(format!("goose_scratch_{}", goose_io::new_run_id()));
    let results = root.join("results");
    std::fs::create_dir(&root).unwrap();
    symlink(root.join("missing"), &results).unwrap();
    let open = || goose_control::jobs::results::Results::new(Some(&root), 128, 1024);
    assert!(open().is_err());
    std::fs::remove_file(&results).unwrap();
    std::fs::create_dir(&results).unwrap();
    let lock = results.join(".owner.lock");
    symlink(root.join("missing"), &lock).unwrap();
    assert!(open().is_err());
    assert!(!root.join("missing").exists());
    std::fs::remove_file(&lock).unwrap();
    let owner = open().unwrap();
    assert_eq!(lock.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let marker = results.join("active");
    std::fs::write(&marker, b"active").unwrap();
    assert!(open().is_err());
    assert!(marker.exists());
    drop(owner);
    drop(open().unwrap());
    assert!(!marker.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn preflight_counts_toward_quota_and_failed_binding_releases_the_key() {
    let mut control = ControlPlane::new(Default::default());
    Arc::make_mut(control.principal_mut_for_test())
        .quota
        .max_concurrency = Some(1);
    let mut request = JobRequest::sql("select 1");
    request.idempotency_key = Some("preflight".into());
    let jobs = &control.jobs;
    let failure = jobs.reserve_for_test(&control, &request, |_| {
        assert_eq!(jobs.active_job_count(), 1);
        assert!(jobs.store.list(None, 1).is_empty());
        let other = JobRequest::sql("select 2");
        let rejected =
            jobs.reserve_for_test(&control, &other, |_| -> exn::Result<(), ControlError> {
                panic!("bound a second query while the first held the only slot");
            });
        assert!(matches!(rejected, Err(error) if error.code == goose_ir::ErrorCode::QuotaExceeded));
        Err::<(), _>(ControlError::invalid_sql("preflight failed").into())
    });
    assert!(matches!(failure, Err(error) if error.code == goose_ir::ErrorCode::InvalidSql));
    assert_eq!(jobs.active_job_count(), 0);
    assert!(jobs.store.list(None, 1).is_empty());
    let (record, running) = jobs
        .reserve_for_test(&control, &request, |_| Ok(()))
        .unwrap();
    assert!(running.is_some());
    let replay = jobs.submit(control.clone(), request).unwrap();
    assert_eq!(replay.job_id, record.job_id);
}

#[test]
fn abandoned_reservation_finishes_job_and_releases_its_slot() {
    let control = ControlPlane::new(Default::default());
    let req = JobRequest::sql("select 1");
    let (record, reservation) = control
        .jobs
        .reserve_for_test(&control, &req, |_| Ok(()))
        .unwrap();
    assert_eq!(control.jobs.active_job_count(), 1);
    drop(reservation);
    assert_eq!(control.jobs.active_job_count(), 0);
    assert_eq!(
        control.jobs.store.get(&record.job_id).unwrap().state,
        JobState::Failed
    );
}

#[tokio::test]
async fn live_waiter_wakes_when_queued_work_is_cancelled_or_dropped() {
    use goose_control::jobs::format::Format;
    use goose_control::jobs::live::Attachment;

    let control = ControlPlane::new(Default::default());
    for cancel in [true, false] {
        let mut req = JobRequest::sql("select 1");
        req.result_mode = Some("stream_arrow".into());
        let (record, reservation) = control
            .jobs
            .reserve_for_test(&control, &req, |_| Ok(()))
            .unwrap();
        let cursor = control.jobs.live_output_for_test(&record.job_id).unwrap();
        if cancel {
            control.jobs.cancel_job(&record.job_id).unwrap();
        }
        drop(reservation);
        tokio::time::timeout(Duration::from_secs(1), cursor.wait(Duration::from_secs(5)))
            .await
            .unwrap();
        assert!(matches!(cursor.attach(Format::Arrow), Attachment::Closed));
        assert!(
            control
                .jobs
                .store
                .get(&record.job_id)
                .unwrap()
                .state
                .terminal()
        );
    }
}

#[test]
fn job_caps_respect_the_submission_read_limits_during_preflight() {
    let control = ControlPlane::new(Default::default());
    let pinned = control.session_overlay();
    for (session, submission) in [(&pinned, 64), (&pinned, 24), (&control, 16)] {
        let mut req = JobRequest::sql("SELECT 1");
        req.limits.max_inflight_reads = std::num::NonZeroU32::new(submission);
        let (_, reservation) = control
            .jobs
            .reserve_for_test(session, &req, |_| {
                let _scope = session.enter_inspection_limits_for_test(None);
                let budget = goose_vector::ScanByteBudget::current();
                let limits = budget.read_limits().unwrap();
                assert_eq!(limits.max_inflight.unwrap().get(), submission);
                Ok(())
            })
            .unwrap();
        drop(reservation);
    }
}

#[test]
fn cancelled_queued_job_keeps_its_concurrency_slot_until_cleanup() {
    let mut control = ControlPlane::new(Default::default());
    Arc::make_mut(control.principal_mut_for_test())
        .quota
        .max_concurrency = Some(1);
    let jobs = &control.jobs;
    let req = JobRequest::sql("select 1");
    let (record, reservation) = jobs.reserve_for_test(&control, &req, |_| Ok(())).unwrap();
    assert_eq!(
        jobs.cancel_job(&record.job_id).unwrap().state,
        JobState::Queued
    );
    // The worker that owns the reservation has not released it yet.
    assert_eq!(jobs.active_job_count(), 1);
    let rejected = jobs.reserve_for_test(&control, &JobRequest::sql("select 2"), |_| Ok(()));
    assert!(matches!(rejected, Err(error) if error.code == goose_ir::ErrorCode::QuotaExceeded));
    assert_eq!(
        jobs.run_for_test(&control, &record.job_id, req, None, true)
            .unwrap_err()
            .message,
        CANCELLED_FOR_TEST
    );
    drop(reservation);
    assert_eq!(jobs.active_job_count(), 0);
    let published = jobs.store.get(&record.job_id).unwrap();
    assert_eq!(published.state, JobState::Cancelled);
    assert!(published.started_at_ms.is_none());
    let (_, admitted) = jobs
        .reserve_for_test(&control, &JobRequest::sql("select 3"), |_| Ok(()))
        .unwrap();
    assert!(admitted.is_some());
}

#[test]
fn pre_body_credential_check_mirrors_route_authorization() {
    let token = |secret: &str| Some(BearerToken::new(secret.into()).unwrap());
    let bearer = |secret: &str| format!("Bearer {secret}");
    let cluster = bearer("cluster-secret");
    let client = bearer("client-secret");

    // Cluster token only: internal routes need exactly that token; public routes are open.
    let cluster_only = AuthState {
        cluster_auth: token("cluster-secret").unwrap().into(),
        ..Default::default()
    };
    assert!(cluster_only.may_authenticate_for_test(true, Some(&cluster)));
    assert!(!cluster_only.may_authenticate_for_test(true, Some(&client)));
    assert!(!cluster_only.may_authenticate_for_test(true, Some("Bearer guessed")));
    assert!(!cluster_only.may_authenticate_for_test(true, None));
    assert!(cluster_only.may_authenticate_for_test(false, None));

    // Client token and cluster token never stand in for each other.
    let both = AuthState {
        auth: token("client-secret"),
        cluster_auth: token("cluster-secret").unwrap().into(),
        ..Default::default()
    };
    assert!(both.may_authenticate_for_test(false, Some(&client)));
    assert!(!both.may_authenticate_for_test(false, Some(&cluster)));
    assert!(!both.may_authenticate_for_test(false, Some("Bearer ")));
    assert!(both.may_authenticate_for_test(true, Some(&cluster)));
    assert!(!both.may_authenticate_for_test(true, Some(&client)));

    // Without a cluster token, internal routes follow whether client auth is configured.
    let client_only = AuthState {
        auth: token("client-secret"),
        ..Default::default()
    };
    assert!(!client_only.may_authenticate_for_test(true, Some(&client)));
    assert!(AuthState::default().may_authenticate_for_test(true, None));

    // A signed token is verified after the body arrives, but internal routes still need the
    // cluster token and the cluster token is not a client credential.
    let policy = goose_io::auth::JwtClaimsPolicy {
        issuer: "urn:goose:test".into(),
        audience: "goose".into(),
        tenant_claim: "tenant".into(),
    };
    let jwt = AuthState {
        authenticator: Some(Authenticator::Jwt(
            goose_io::auth::JwtVerifier::hmac(policy, &[23; 32]).unwrap(),
        )),
        cluster_auth: token("cluster-secret").unwrap().into(),
        ..Default::default()
    };
    assert!(jwt.may_authenticate_for_test(false, Some("Bearer header.payload.signature")));
    assert!(!jwt.may_authenticate_for_test(false, None));
    assert!(!jwt.may_authenticate_for_test(true, Some("Bearer header.payload.signature")));
    assert!(jwt.may_authenticate_for_test(true, Some(&cluster)));
    let jwt_without_cluster = AuthState {
        cluster_auth: Default::default(),
        ..jwt
    };
    assert!(!jwt_without_cluster.may_authenticate_for_test(true, Some(&cluster)));

    let mut table = goose_io::auth::StaticTokens::default();
    table
        .add("client-secret", goose_io::auth::Principal::operator())
        .unwrap();
    let table = AuthState {
        authenticator: Some(Authenticator::Static(table)),
        cluster_auth: token("cluster-secret").unwrap().into(),
        ..Default::default()
    };
    assert!(table.may_authenticate_for_test(false, Some(&client)));
    assert!(!table.may_authenticate_for_test(false, Some(&cluster)));
}

#[tokio::test]
async fn unattached_stream_releases_its_slot() {
    let c = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(1)),
            JobOptions {
                stream_attach_timeout: Duration::from_millis(150),
                ..Default::default()
            },
        )
        .unwrap();
    let mut request = JobRequest::sql("select 1");
    request.result_mode = Some("stream_arrow".into());
    let job = c.jobs.submit(c.clone(), request).unwrap();
    let done = c
        .jobs
        .wait(&job.job_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(done.state, JobState::Cancelled);
    assert_eq!(done.error.as_deref(), Some(UNATTACHED_FOR_TEST));
    assert_eq!(done.error_code.as_deref(), Some("cancelled"));
    assert_eq!(c.jobs.active_job_count(), 0);
    c.jobs.execute(&c, "select 2", None).unwrap();
}

#[test]
fn reload_pins_request_policy_and_updates_outbound_rpc_keys() {
    use goose_exec::distributed::transport::RpcAuthToken;
    use goose_io::workspace::WorkspaceSpec;

    let control = ControlPlane::new(Default::default());
    let reload = |client: &str, keys: &[&str], alias: &str| {
        let spec = WorkspaceSpec::parse(&format!(
            r#"[catalogs.{alias}]
type="sample"
dataset="market""#
        ))
        .unwrap();
        let auth = AuthState {
            auth: Some(BearerToken::new(client.into()).unwrap()),
            cluster_auth: ClusterTokens::new(
                keys.iter()
                    .map(|k| BearerToken::new(k.to_string()).unwrap())
                    .collect(),
            ),
            ..Default::default()
        };
        control.reload_server(None, &spec, auth, None).unwrap();
    };
    reload("first-client", &["first-worker"], "original");
    let request = control.request_snapshot_for_test();
    reload("next-client", &["next-worker", "first-worker"], "updated");
    assert!(
        request
            .auth_state_for_test()
            .may_authenticate_for_test(false, Some("Bearer first-client"))
    );
    assert!(
        !control
            .auth_state_for_test()
            .may_authenticate_for_test(false, Some("Bearer first-client"))
    );
    assert!(
        request
            .session_overlay()
            .operator_runtime_for_test()
            .mounts()
            .get("original")
            .is_some()
    );
    assert!(
        control
            .session_overlay()
            .operator_runtime_for_test()
            .mounts()
            .get("updated")
            .is_some()
    );
    assert_eq!(
        control.cluster.rpc_auth_for_test(),
        Some(RpcAuthToken::new("next-worker").with_additional(["first-worker"]))
    );
}

#[test]
fn workspace_limits_only_tighten_host_and_submission() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(10)),
            JobOptions {
                default_max_scan_bytes: Some(200),
                default_timeout_ms: Some(20000),
                ..Default::default()
            },
        )
        .unwrap();
    for (workspace, submission, expected) in [(9, 8, 4), (2, 7, 2), (6, 3, 3)] {
        let job_limits = |value: u64| {
            json!({
                "timeout_ms": value * 5000,
                "max_scan_bytes": value * 50,
                "max_inflight_reads": value
            })
        };
        let ws_limits = |value: u64| {
            json!({
                "timeout": format!("{}ms", value * 5000),
                "max_scan": value * 50
            })
        };
        let mut req: JobRequest = serde_json::from_value(json!({
            "sql": "select 1",
            "limits": job_limits(submission),
            "workspace": {"version": 1, "limits": ws_limits(workspace)}
        }))
        .unwrap();
        let session = JobManager::session_for_request_for_test(&control, &mut req);
        let (_, reservation) = control
            .jobs
            .reserve_for_test(&session, &req, |_| {
                let budget = goose_vector::ScanByteBudget::current();
                assert_eq!(budget.remaining(), Some(expected * 50));
                assert_eq!(
                    u64::from(budget.read_limits().unwrap().max_inflight.unwrap().get()),
                    submission
                );
                let remaining = goose_vector::QueryDeadline::current()
                    .remaining_ms()
                    .unwrap();
                assert!(remaining <= expected * 5000 && remaining > 0);
                Ok(())
            })
            .unwrap();
        drop(reservation);
    }
}

#[test]
fn workspace_preserves_json_for_strict_decoding() {
    let duplicate = r#"{"sql":"select 1","workspace":{"version":1,"limits":{"timeout":"1ms","timeout":"2ms"}}}"#;
    assert!(serde_json::from_str::<JobRequest>(duplicate).is_err());
    let request: JobRequest = serde_json::from_value(serde_json::json!({
        "sql": "select 1", "workspace": {"version": 1, "limits": {"timeout": "1ms"}}
    }))
    .unwrap();
    assert_eq!(request.workspace.unwrap().limits.timeout_ms, Some(1));
}

#[test]
fn default_input_limit_scales_with_memory_capacity() {
    for (capacity, limit) in [
        (Some(64 << 20), 16 << 20),
        (Some(256 << 20), 32 << 20),
        (Some(512 << 20), 64 << 20),
        (Some(2 << 30), DEFAULT_MAX_INPUT_BYTES),
        (None, DEFAULT_MAX_INPUT_BYTES),
    ] {
        let _guard = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(capacity)
            .build()
            .enter();
        assert_eq!(JobOptions::default().max_input_bytes, limit);
    }
}

mod simulated_ids {
    use goose_ir::GlobalContext;
    use goose_ir::runtime::SimRuntime;

    #[test]
    fn simulated_job_ids_replay_by_seed_and_sort_by_creation() {
        let ids = |seed| {
            let context = GlobalContext::isolated()
                .simulation(SimRuntime::from_seed(seed))
                .build();
            let _entered = context.enter();
            (0..4)
                .map(|_| goose_control::jobs::new_job_id())
                .collect::<Vec<_>>()
        };
        let first = ids(5);
        assert_eq!(first, ids(5));
        assert_ne!(first, ids(6));
        assert!(first.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(
            first
                .iter()
                .all(|id| goose_control::jobs::is_valid_job_id(id))
        );
    }
}

#[test]
fn cancel_all_marks_reserved_job_cancelled_and_rejects_preflight_and_wakes_sync_waiters() {
    // 1. Reserved job cancelled via cancel_all transitions to Cancelled (never Failed/Internal).
    let control = ControlPlane::new(Default::default());
    let req = JobRequest::sql("SELECT 1");
    let (record, reservation) = control
        .jobs
        .reserve_for_test(&control, &req, |_| Ok(()))
        .unwrap();
    let (guard, ()) = reservation.unwrap();
    control.jobs.cancel_all();
    let err = control
        .jobs
        .run_for_test(&control, &record.job_id, req, None, false)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    drop(guard);
    let finished = control.jobs.store.get(&record.job_id).unwrap();
    assert_eq!(finished.state, JobState::Cancelled);
    assert_eq!(finished.error_code.as_deref(), Some("cancelled"));

    // 2. cancel_all during preflight stops reserve() from publishing the job.
    let req2 = JobRequest::sql("SELECT 2");
    let err = control
        .jobs
        .reserve_for_test(&control, &req2, |_| {
            control.jobs.cancel_all();
            Ok(())
        })
        .err()
        .expect("preflight cancellation must fail reservation");
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    assert_eq!(control.jobs.active_job_count(), 0);

    // 3. cancel_all wakes a sync execute() blocked on exec_pool without waiting for slot release.
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            max_concurrent_jobs: Some(1),
            max_queued_jobs: Some(4),
            ..Default::default()
        },
    )
    .unwrap();
    control
        .execute_sql(
            &format!(
                "CREATE TABLE blocker (id BIGINT) USING ICEBERG LOCATION '{}'",
                dir.path().join("blocker").display()
            ),
            None,
        )
        .unwrap();

    struct HoldOnce {
        held: AtomicBool,
        entered: Arc<std::sync::Barrier>,
        release: Arc<std::sync::Barrier>,
    }
    impl goose_control::TableAuthorizer for HoldOnce {
        fn authorize(
            &self,
            _principal: &goose_io::auth::Principal,
            _access: goose_control::TableAccess,
            resource: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            if resource.table_name == "blocker" && !self.held.swap(true, Ordering::AcqRel) {
                self.entered.wait();
                self.release.wait();
            }
            Ok(())
        }
    }

    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let held_control = control.clone().with_table_authorizer(Arc::new(HoldOnce {
        held: AtomicBool::new(false),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    }));

    let t1 = {
        let c = held_control.clone();
        std::thread::spawn(move || c.jobs.execute(&c, "SELECT id FROM blocker", None))
    };
    entered.wait();

    let t2 = {
        let c = control.clone();
        std::thread::spawn(move || c.jobs.execute(&c, "SELECT 1", None))
    };
    while control.jobs.queued_job_count() == 0 {
        std::thread::yield_now();
    }
    control.jobs.cancel_all();
    // t2 MUST wake and exit BEFORE release.wait() unblocks t1.
    let waiter_err = t2.join().unwrap().unwrap_err();
    assert_eq!(waiter_err.code, goose_ir::ErrorCode::Cancelled);
    release.wait();
    let _ = t1.join().unwrap();
}

#[test]
fn multi_statement_script_preserves_prelude_committed_flag() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .execute_sql(
            &format!(
                "CREATE TABLE t (id BIGINT) USING ICEBERG LOCATION '{}'",
                dir.path().join("t").display()
            ),
            None,
        )
        .unwrap();
    let resp = control
        .jobs
        .execute(
            &control,
            "INSERT INTO t VALUES (1); SELECT id FROM t",
            Some(10),
        )
        .unwrap();
    assert!(resp.committed_for_test());
    assert_eq!(resp.rows.len(), 1);

    // Exercise the runner below the public single-mutation submission guard.
    for (tenant, subject, sum) in [("a", "x", 6), ("a", "y", 11), ("b", "x", 16)] {
        let mut scoped = control.clone();
        Arc::make_mut(scoped.principal_mut_for_test()).subject = subject.into();
        let mut request =
            JobRequest::sql("INSERT INTO t VALUES (2); INSERT INTO t VALUES (3); SELECT 1/0");
        request.tenant = goose_ir::TenantTag::new(tenant, 1).unwrap();
        request.idempotency_key = Some("partial".into());
        let jobs = &scoped.jobs;
        let (job, _reservation) = jobs
            .reserve_for_test(&scoped, &request, |_| Ok(()))
            .unwrap();
        jobs.run_for_test(&scoped, &job.job_id, request.clone(), None, true)
            .unwrap_err();
        let failed = jobs.store.get(&job.job_id).unwrap();
        assert_eq!(failed.state, JobState::Failed);
        assert!(failed.committed);
        assert!(!failed.error_envelope.unwrap().retryable);
        assert_eq!(failed.sink_summary.unwrap().rows_written, 1);
        let (retry, new) = jobs
            .reserve_for_test(&scoped, &request, |_| Ok(()))
            .unwrap();
        assert!(new.is_none());
        assert_eq!(retry.job_id, failed.job_id);
        assert_eq!(
            scoped
                .execute_sql("SELECT SUM(id) FROM t", Some(1))
                .unwrap()
                .rows,
            vec![vec![json!(sum)]]
        );
    }
}

#[test]
fn script_dry_run_honors_use_statement_across_subsequent_statements() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    let workspace = format!(
        "[catalogs.lake]\ntype = \"iceberg\"\nuri = '{}'\nread_only = false\n",
        dir.path().display()
    );
    control
        .reload_workspace(None, Some(&crate::common::workspace(&workspace)))
        .unwrap();
    let control = control.session_overlay();
    control
        .execute_sql("CREATE SCHEMA lake.analytics", None)
        .unwrap();
    control
        .execute_sql(
            "CREATE TABLE lake.analytics.orders (id BIGINT) USING ICEBERG",
            None,
        )
        .unwrap();

    // Without executing ContextStatement::Use during check_job_script, `SELECT id FROM
    // analytics.orders` fails to resolve against the default `memory` catalog.
    let read_only = control
        .jobs
        .dry_run_read_only_for_test(
            &control,
            JobRequest::sql("USE lake; SELECT id FROM analytics.orders"),
        )
        .unwrap();
    assert!(read_only);
}

#[test]
fn stop_does_not_prematurely_publish_executing_queued_job_or_allow_eviction() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(1)), Default::default())
        .unwrap();
    let jobs = &control.jobs;
    let req = JobRequest::sql("SELECT 1");
    let (record, reservation) = jobs.reserve_for_test(&control, &req, |_| Ok(())).unwrap();
    let id = record.job_id.clone();

    // Job is already running on a worker thread (not in `exec_pool` queue) while
    // `job.state == JobState::Queued` (e.g., during Pool preflight or between statements).
    jobs.waiting_for_test(&id, 1, JobState::Queued).unwrap();
    let after_stop = jobs.cancel_job(&id).unwrap();
    assert_eq!(
        after_stop.state,
        JobState::Queued,
        "stop() must not prematurely persist terminal state when job is not queued in exec_pool"
    );
    assert_eq!(jobs.store.get(&id).unwrap().state, JobState::Queued);

    // Because `id` is still non-terminal in MemoryJobStore (max_terminal_history = 1),
    // completing a concurrent job must not evict `id` before `Active.done` fires.
    let other_req = JobRequest::sql("SELECT 2");
    let (other, other_reservation) = jobs
        .reserve_for_test(&control, &other_req, |_| Ok(()))
        .unwrap();
    jobs.run_for_test(&control, &other.job_id, other_req, None, false)
        .unwrap();
    drop(other_reservation);
    assert_eq!(
        jobs.store
            .get(&id)
            .expect("non-terminal active job must not be evicted before runner publishes")
            .state,
        JobState::Queued,
    );
    assert_eq!(
        jobs.store.get(&other.job_id).unwrap().state,
        JobState::Succeeded,
    );

    let err = jobs
        .run_for_test(&control, &id, req, None, false)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    drop(reservation);
    assert_eq!(jobs.active_job_count(), 0);
    assert_eq!(jobs.store.get(&id).unwrap().state, JobState::Cancelled);
}

#[tokio::test]
async fn workload_class_weights_reserved_interactive_slots_and_wfq_dequeue_order() {
    use goose_control::WorkloadClass;
    use goose_ir::StageExecutionMode;
    use goose_ir::TenantTag;
    use parking_lot::Mutex;

    // 1. WorkloadClass WFQ weights (32 / 8 / 1), distinct lane IDs, and proportional scaling.
    let default_tenant = TenantTag::default();
    let interactive_lane = WorkloadClass::Interactive.scheduling_tenant(&default_tenant);
    let batch_lane = WorkloadClass::Batch.scheduling_tenant(&default_tenant);
    let maintain_lane = WorkloadClass::Maintain.scheduling_tenant(&default_tenant);
    assert_eq!(interactive_lane.id(), "default:interactive");
    assert_eq!(interactive_lane.weight(), 32);
    assert_eq!(batch_lane.id(), "default:batch");
    assert_eq!(batch_lane.weight(), 8);
    assert_eq!(maintain_lane.id(), "default:maintain");
    assert_eq!(maintain_lane.weight(), 1);
    // Re-scoping a lane must never double-suffix.
    assert_eq!(
        WorkloadClass::Maintain
            .scheduling_tenant(&interactive_lane)
            .id(),
        "default:maintain"
    );
    // Explicit custom tenants also get isolated `<tenant>:<class>` WFQ lanes while scaling WFQ
    // weights proportionally (3x default -> 96 / 24 / 3), and `strip_lane_suffix` folds every
    // lane back to its external tenant identifier for telemetry aggregation.
    let priority_tenant = TenantTag::new("acme", 300).unwrap();
    let acme_interactive = WorkloadClass::Interactive.scheduling_tenant(&priority_tenant);
    let acme_batch = WorkloadClass::Batch.scheduling_tenant(&priority_tenant);
    let acme_maintain = WorkloadClass::Maintain.scheduling_tenant(&priority_tenant);
    assert_eq!(acme_interactive.id(), "acme:interactive");
    assert_eq!(acme_interactive.weight(), 96);
    assert_eq!(acme_batch.id(), "acme:batch");
    assert_eq!(acme_batch.weight(), 24);
    assert_eq!(acme_maintain.id(), "acme:maintain");
    assert_eq!(acme_maintain.weight(), 3);
    assert_eq!(
        WorkloadClass::strip_lane_suffix(acme_interactive.id()),
        ("acme", Some(WorkloadClass::Interactive))
    );
    assert_eq!(
        WorkloadClass::strip_lane_suffix(acme_batch.id()),
        ("acme", Some(WorkloadClass::Batch))
    );
    assert_eq!(
        WorkloadClass::strip_lane_suffix(acme_maintain.id()),
        ("acme", Some(WorkloadClass::Maintain))
    );
    assert_eq!(WorkloadClass::strip_lane_suffix("acme"), ("acme", None));

    assert_eq!(
        WorkloadClass::for_sql_script("SELECT 1", None, false),
        WorkloadClass::Interactive
    );
    assert_eq!(
        WorkloadClass::for_sql_script("SELECT 1", Some(StageExecutionMode::Batch), false),
        WorkloadClass::Batch
    );
    assert_eq!(
        WorkloadClass::for_sql_script("SELECT 1", Some(StageExecutionMode::Batch), true),
        WorkloadClass::Interactive
    );
    assert_eq!(
        WorkloadClass::for_sql_script("DELETE FROM items WHERE id = 1", None, false),
        WorkloadClass::Batch
    );
    assert_eq!(
        WorkloadClass::for_sql_script("OPTIMIZE TABLE items WITH (DATA)", None, false),
        WorkloadClass::Maintain
    );

    // 2. Interactive reserved slots (max_concurrent_jobs = 2 => 1 non-interactive cap + 1
    //    interactive reserved slot): two heavy batch jobs must never head-of-line block either
    //    async or sync interactive short queries.
    struct PoolExecAuthorizer {
        block_table: &'static str,
        entered: Arc<std::sync::Barrier>,
        release: Arc<std::sync::Barrier>,
        gate_once: AtomicBool,
        record_tables: &'static [&'static str],
        order: Option<Arc<Mutex<Vec<String>>>>,
    }
    impl goose_control::TableAuthorizer for PoolExecAuthorizer {
        fn authorize(
            &self,
            _principal: &goose_io::auth::Principal,
            _access: goose_control::TableAccess,
            resource: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            // Only intercept inside `QueryExecutionPool` worker threads (not preflight on the
            // submitting thread).
            if std::thread::current().name() != Some("goose-query-exec") {
                return Ok(());
            }
            if let Some(order) = &self.order
                && self.record_tables.contains(&resource.table_name)
            {
                let mut log = order.lock();
                if log.last().map(String::as_str) != Some(resource.table_name) {
                    log.push(resource.table_name.to_owned());
                }
            }
            if resource.table_name == self.block_table
                && !self.gate_once.swap(true, Ordering::AcqRel)
            {
                self.entered.wait();
                self.release.wait();
            }
            Ok(())
        }
    }

    let register_row_table = |ctrl: &ControlPlane, name: &str| {
        let rows = ctrl.execute_sql("SELECT 1 AS id", None).unwrap();
        ctrl.catalog
            .register_memory(name, rows.schema, rows.batches);
    };

    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            max_concurrent_jobs: Some(2),
            max_queued_jobs: Some(8),
            ..Default::default()
        },
    )
    .unwrap()
    .with_table_authorizer(Arc::new(PoolExecAuthorizer {
        block_table: "slow_batch",
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        gate_once: AtomicBool::new(false),
        record_tables: &[],
        order: None,
    }));
    register_row_table(&control, "slow_batch");

    let mut batch1 = JobRequest::sql("SELECT id FROM slow_batch");
    batch1.stage_execution_mode = Some(StageExecutionMode::Batch);
    let j1 = control.jobs.submit(control.clone(), batch1).unwrap();
    entered.wait();

    // Submit a second batch job: it must remain queued behind the non-interactive cap (1),
    // leaving the reserved interactive slot open.
    let mut batch2 = JobRequest::sql("SELECT id FROM slow_batch");
    batch2.stage_execution_mode = Some(StageExecutionMode::Batch);
    let j2 = control.jobs.submit(control.clone(), batch2).unwrap();

    // Wait until interactive async job AND sync query both finish immediately while j1 is still
    // held on the barrier and j2 remains queued.
    let interactive_job = control
        .jobs
        .submit(control.clone(), JobRequest::sql("SELECT 42 AS v"))
        .unwrap();
    let done = control
        .jobs
        .wait(&interactive_job.job_id, std::time::Duration::from_secs(5))
        .await
        .expect("interactive job must complete on reserved slot while batch jobs occupy cap");
    assert_eq!(done.state, JobState::Succeeded);
    assert_eq!(
        control.jobs.store.get(&j2.job_id).unwrap().state,
        JobState::Queued,
        "second batch job must stay queued and never consume the reserved interactive slot"
    );

    let sync_res = control
        .jobs
        .execute(&control, "SELECT 7 AS v", Some(1))
        .unwrap();
    assert_eq!(sync_res.rows, vec![vec![serde_json::json!(7)]]);

    // Caller tenant_id/weight in QueryHistory and aggregated Prometheus tenant_utilizations must
    // stay on the external `"default"` tenant (never fragmented into `default:<class>`).
    let latest = control.history.list(1);
    assert_eq!(latest[0].tenant_id, "default");
    assert_eq!(
        latest[0].tenant_weight,
        goose_ir::tenant::DEFAULT_TENANT_WEIGHT
    );
    let utilizations = goose_control::metrics::tenant_utilizations(&control.cluster);
    let summary: Vec<(String, u64)> = utilizations
        .iter()
        .map(|row| (row.tenant_id.clone(), row.weight))
        .collect();
    assert!(
        utilizations.iter().all(|row| !row.tenant_id.contains(':')),
        "internal WFQ lane suffixes must be folded back onto external tenant IDs: {summary:?}"
    );
    assert!(
        utilizations.iter().any(|row| row.tenant_id == "default"
            && row.weight == u64::from(goose_ir::tenant::DEFAULT_TENANT_WEIGHT)),
        "external default tenant must keep its base weight in telemetry: {summary:?}"
    );

    release.wait();
    assert_eq!(
        control
            .jobs
            .wait(&j1.job_id, std::time::Duration::from_secs(5))
            .await
            .unwrap()
            .state,
        JobState::Succeeded
    );
    assert_eq!(
        control
            .jobs
            .wait(&j2.job_id, std::time::Duration::from_secs(5))
            .await
            .unwrap()
            .state,
        JobState::Succeeded
    );

    // 3. WFQ dequeue ordering on a single-slot pool: when a batch job arrives BEFORE an interactive
    //    job while the single slot is occupied, WFQ dequeues Interactive first.
    let entered2 = Arc::new(std::sync::Barrier::new(2));
    let release2 = Arc::new(std::sync::Barrier::new(2));
    let order = Arc::new(Mutex::new(Vec::new()));
    let single = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            max_concurrent_jobs: Some(1),
            max_queued_jobs: Some(8),
            ..Default::default()
        },
    )
    .unwrap()
    .with_table_authorizer(Arc::new(PoolExecAuthorizer {
        block_table: "holder",
        entered: Arc::clone(&entered2),
        release: Arc::clone(&release2),
        gate_once: AtomicBool::new(false),
        record_tables: &["queued_batch", "queued_interactive"],
        order: Some(Arc::clone(&order)),
    }));
    register_row_table(&single, "holder");
    register_row_table(&single, "queued_batch");
    register_row_table(&single, "queued_interactive");

    // Hold the sole slot with a Batch job so `default:batch` accrues WFQ vruntime, then
    // enqueue another Batch job FIRST and an Interactive job SECOND while blocked.
    let mut holder_req = JobRequest::sql("SELECT id FROM holder");
    holder_req.stage_execution_mode = Some(StageExecutionMode::Batch);
    let holder = single.jobs.submit(single.clone(), holder_req).unwrap();
    entered2.wait();

    // Enqueue Batch FIRST, then Interactive SECOND while the sole worker is blocked.
    let mut queued_batch = JobRequest::sql("SELECT id FROM queued_batch");
    queued_batch.stage_execution_mode = Some(StageExecutionMode::Batch);
    let qb = single.jobs.submit(single.clone(), queued_batch).unwrap();
    let qi = single
        .jobs
        .submit(
            single.clone(),
            JobRequest::sql("SELECT id FROM queued_interactive"),
        )
        .unwrap();
    while single.jobs.queued_job_count() < 2 {
        std::thread::yield_now();
    }

    release2.wait();
    for id in [&holder.job_id, &qb.job_id, &qi.job_id] {
        assert_eq!(
            single
                .jobs
                .wait(id, std::time::Duration::from_secs(5))
                .await
                .unwrap()
                .state,
            JobState::Succeeded
        );
    }
    assert_eq!(
        *order.lock(),
        vec!["queued_interactive".to_owned(), "queued_batch".to_owned()],
        "WFQ queue must dispatch higher-weight Interactive before lower-weight Batch"
    );
}
