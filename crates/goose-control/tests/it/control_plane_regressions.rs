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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::JobStoreTier;
use goose_control::MemoryJobStore;
use goose_control::ResultCacheConfig;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_server::route_request_for_test;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::TenantTag;
use goose_ir::VariantValue;
use serde_json::json;

use crate::common::mock_s3;

fn cached_control() -> ControlPlane {
    ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    })
}

#[test]
fn forced_spill_rejects_writes_before_submission() {
    let control = ControlPlane::new(Default::default());
    let mut request = JobRequest::sql("CREATE VIEW pending AS SELECT 1 AS n");
    request.result_mode = Some("spill_parquet".into());
    let error = control.jobs.submit(control.clone(), request).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(control.jobs.store.list(None, 1).is_empty());
}

#[test]
fn direct_catalog_changes_report_commit() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "test".into(),
        ..Default::default()
    });
    for sql in [
        "CREATE TEMP TABLE items (id INT)",
        "CREATE TEMP VIEW listed AS SELECT id FROM items",
        "DROP TEMP VIEW listed",
        "DROP TEMP TABLE items",
    ] {
        assert!(
            control.execute_sql(sql, None).unwrap().committed_for_test(),
            "{sql}"
        );
    }
    assert!(
        !control
            .execute_sql("SHOW TABLES", None)
            .unwrap()
            .committed_for_test()
    );
}

#[tokio::test]
async fn pending_stream_survives_attachment_window() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(1)),
            JobOptions {
                stream_attach_timeout: Duration::from_millis(20),
                ..Default::default()
            },
        )
        .unwrap();
    let mut request = JobRequest::sql("SELECT 1");
    request.result_mode = Some("stream_arrow".into());
    let (job, _reservation) = control
        .jobs
        .reserve_for_test(&control, &request, |_| Ok(()))
        .unwrap();
    let status = control
        .jobs
        .wait(&job.job_id, Duration::from_millis(200))
        .await
        .unwrap();
    assert_eq!(status.state, JobState::Queued);
}

#[tokio::test]
async fn decimal_view_preserves_subcent_thresholds() {
    let control = ControlPlane::new(Default::default());
    let result = control
        .jobs
        .execute(&control, "SELECT CAST(0 AS DECIMAL(9,2)) AS x", None)
        .unwrap();
    for value in ["0.001", "0.0001", "0.0012"] {
        let request = ParsedHttpRequest {
            method: "POST".into(),
            path: "/api/v1/jobs".into(),
            query: Default::default(),
            headers: [
                ("host".into(), "localhost".into()),
                ("content-type".into(), "application/json".into()),
            ]
            .into(),
            body: serde_json::to_vec(&json!({
                "sql": "FROM _result WHERE \"x\" < $p0",
                "inputs": { "_result": result.query_id },
                "params": { "p0": { "type": "DECIMAL", "value": value } },
                "wait_ms": 5000,
            }))
            .unwrap(),
            keep_alive: false,
            http_11: true,
        };
        let response = route_request_for_test(request, ([127, 0, 0, 1], 80).into(), &control).await;
        assert_eq!(response.status, 200);
        let job: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(job["state"], "SUCCEEDED", "{value}: {job}");
        assert_eq!(job["total_rows"], 1, "{value}: {job}");
    }
}

#[test]
fn cache_accepts_multibyte_table_names() {
    let control = cached_control();
    let rows = control.execute_sql("SELECT 1 AS id", None).unwrap();
    let name = "abcdefghijklmnopqr界";
    control
        .catalog
        .register_memory(name, rows.schema, rows.batches);
    let sql = format!("SELECT id FROM \"{name}\"");
    for _ in 0..2 {
        assert_eq!(
            control.execute_sql(&sql, Some(1)).unwrap().rows,
            vec![vec![json!(1)]]
        );
    }
    assert_eq!(control.result_cache_stats().hits, 1);
}

#[test]
fn replaced_file_cannot_inherit_pinned_reader_results() {
    let control = cached_control();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items.goose");
    let replacement = dir.path().join("next.goose");
    for (file, id) in [(&path, 1), (&replacement, 2)] {
        control
            .execute_sql(
                &format!(
                    "COPY (SELECT {id} AS id) TO '{}' WITH (FORMAT GOOSE)",
                    file.display()
                ),
                None,
            )
            .unwrap();
    }
    let register = || {
        control
            .catalog
            .register_location("items", path.to_str().unwrap(), Default::default())
            .unwrap()
    };
    register();
    let sql = "SELECT id FROM items";
    for _ in 0..2 {
        assert_eq!(
            control.execute_sql(sql, Some(1)).unwrap().rows,
            vec![vec![json!(1)]]
        );
    }
    let before = control.result_cache_stats();
    assert_eq!(before.hits, 1);
    std::fs::rename(replacement, &path).unwrap();
    control.execute_sql(sql, Some(1)).unwrap();
    let after = control.result_cache_stats();
    assert_eq!((after.hits, after.entries), (before.hits, before.entries));
    register();
    assert_eq!(
        control.execute_sql(sql, Some(1)).unwrap().rows,
        vec![vec![json!(2)]]
    );
}

#[cfg(unix)]
#[test]
fn replaced_file_through_symlinked_dir_caches_and_invalidates() {
    let control = cached_control();
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    let link = dir.path().join("link");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let path = link.join("items.goose");
    let replacement = link.join("next.goose");
    for (file, id) in [(&path, 1), (&replacement, 2)] {
        control
            .execute_sql(
                &format!(
                    "COPY (SELECT {id} AS id) TO '{}' WITH (FORMAT GOOSE)",
                    file.display()
                ),
                None,
            )
            .unwrap();
    }
    let register = || {
        control
            .catalog
            .register_location("items", path.to_str().unwrap(), Default::default())
            .unwrap()
    };
    register();
    let sql = "SELECT id FROM items";
    for _ in 0..2 {
        assert_eq!(
            control.execute_sql(sql, Some(1)).unwrap().rows,
            vec![vec![json!(1)]]
        );
    }
    let before = control.result_cache_stats();
    assert_eq!(before.hits, 1);
    std::fs::rename(replacement, &path).unwrap();
    control.execute_sql(sql, Some(1)).unwrap();
    let after = control.result_cache_stats();
    assert_eq!((after.hits, after.entries), (before.hits, before.entries));
    register();
    assert_eq!(
        control.execute_sql(sql, Some(1)).unwrap().rows,
        vec![vec![json!(2)]]
    );
}

#[test]
fn cached_variants_preserve_their_binary_type() {
    let control = cached_control();
    for (literal, value) in [
        (
            "CAST(DATE '1970-01-01' AS VARIANT)",
            VariantValue::date32(0),
        ),
        (
            "PARSE_JSON('\"1970-01-01\"')",
            VariantValue::string("1970-01-01").unwrap(),
        ),
    ] {
        let result = control
            .execute_sql(&format!("SELECT {literal} AS v"), None)
            .unwrap();
        assert_eq!(
            result.batches[0].column(0).get_scalar(0),
            ScalarValue::Variant(value)
        );
    }
    assert_eq!(control.result_cache_stats().misses, 2);
}

#[test]
fn cache_bounds_include_large_metadata_for_small_results() {
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::bounded(8192, 4096),
        ..Default::default()
    });
    let sql = format!("SELECT 1 AS \"{}\"", "long_name".repeat(600));
    control.execute_sql(&sql, None).unwrap();
    let stats = control.result_cache_stats();
    assert_eq!(stats.entries, 0);
    assert_eq!(stats.oversized_skips, 1);
}

#[test]
fn job_authorization_uses_resolved_tenant() {
    struct CheckTenant;
    impl goose_control::TableAuthorizer for CheckTenant {
        fn authorize(
            &self,
            _: &goose_io::auth::Principal,
            _: goose_control::TableAccess,
            _: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), goose_control::ControlError> {
            Err(goose_control::ControlError::access_denied("denied during preflight").into())
        }
    }
    let control = ControlPlane::new(Default::default());
    let rows = control.execute_sql("SELECT 1 AS id", None).unwrap();
    control
        .catalog
        .register_memory("items", rows.schema, rows.batches);
    let control = control.with_table_authorizer(Arc::new(CheckTenant));
    let mut request = JobRequest::sql("SELECT * FROM items");
    request.tenant = TenantTag::new("research", 2).unwrap();
    let resolved = goose_control::JobManager::session_for_request_for_test(&control, &mut request);
    assert_eq!(resolved.tenant().id(), "research");
    assert_eq!(request.tenant.id(), "research");
    let error = control.jobs.submit(control.clone(), request).unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied);
}

#[tokio::test]
async fn iceberg_registration_discovers_metadata_once() {
    let store = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(store.clone(), "bucket", None).await;
    tokio::task::spawn_blocking(move || {
        let credentials = goose_io::credentials::StorageCredentials::from_properties(
            "s3://bucket",
            [
                ("s3.endpoint".into(), format!("http://{addr}")),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "fixture".into()),
                ("s3.secret-access-key".into(), "fixture".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]
            .into(),
        )
        .unwrap();
        let location = "s3://bucket/items";
        goose_session::SessionContext::new()
            .with_storage_credentials(credentials.clone())
            .execute_etl_sql(&format!(
                "CREATE TABLE items USING ICEBERG LOCATION '{location}' AS SELECT 1 AS id"
            ))
            .unwrap();
        store.clear_counts();
        cached_control()
            .catalog
            .register_iceberg_location("items", location, None, credentials)
            .unwrap();
        let reads = store.snapshot_get_counts();
        let metadata_reads: usize = reads
            .iter()
            .filter(|(key, _)| key.ends_with(".metadata.json"))
            .map(|(_, count)| count)
            .sum();
        assert_eq!(metadata_reads, 1, "{reads:?}");
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[test]
fn eviction_charges_retained_plans_and_profiles() {
    let sql = |id| format!("SELECT {id} AS value");
    let probe = cached_control();
    let result = probe.execute_sql(&sql(1), None).unwrap();
    let bytes = probe.result_cache_stats().bytes;
    let plans =
        result.logical_plan.len() + result.optimized_plan.len() + result.physical_plan.len();
    assert!(bytes >= plans + serde_json::to_vec(&result.profile).unwrap().len());

    // Leave room for variations in profile timings without fitting a second result.
    let budget = bytes + bytes / 2;
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::bounded(budget, budget),
        ..Default::default()
    });
    for id in [1, 2, 2] {
        control.execute_sql(&sql(id), None).unwrap();
    }
    let stats = control.result_cache_stats();
    assert_eq!((stats.entries, stats.evictions, stats.hits), (1, 1, 1));
    assert!(stats.bytes <= budget);
    let oversized = format!("SELECT 1 AS \"{}\"", "x".repeat(budget));
    control.execute_sql(&oversized, None).unwrap();
    let after = control.result_cache_stats();
    assert_eq!(after.oversized_skips, stats.oversized_skips + 1);
    assert_eq!(
        (after.bytes, after.evictions),
        (stats.bytes, stats.evictions)
    );
    control.clear_result_cache();
    assert_eq!(control.result_cache_stats().bytes, 0);
}

#[tokio::test]
async fn retry_cache_hit_discards_partial_writer() {
    partial_result(None, false).await;
    partial_result(Some("spill_parquet"), false).await;
}

#[tokio::test]
async fn concurrent_cancellation_discards_partial_spill() {
    partial_result(Some("spill_parquet"), true).await;
}

async fn partial_result(mode: Option<&str>, cancel: bool) {
    use goose_distributed::protocol::WireMessage;
    use goose_distributed::transport::read_frame;
    use goose_distributed::transport::write_frame;
    use tokio::net::TcpListener;

    async fn accept(listener: &TcpListener) -> std::net::TcpStream {
        let (socket, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let socket = socket.into_std().unwrap();
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
    }

    let dir = tempfile::tempdir().unwrap();
    let control = cached_control()
        .with_job_store(
            Arc::new(MemoryJobStore::new(4)),
            JobOptions {
                job_store_tier: JobStoreTier::Scratch,
                scratch_dir: Some(dir.path().join("scratch")),
                ..Default::default()
            },
        )
        .unwrap();
    let path = dir.path().join("items.parquet");
    let row = control.execute_sql("SELECT 1 AS id", None).unwrap();
    let batch = &row.batches[0];
    goose_io::write_parquet_file(&path, &row.schema, &[batch.clone(), batch.clone()], 10).unwrap();
    control
        .catalog
        .register_parquet("items", vec![path])
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let worker = control
        .cluster
        .start_worker_registration_for_test("worker".into(), addr, None, (1, 1), 1, None)
        .unwrap();
    control
        .cluster
        .finish_worker_registration_for_test(&worker)
        .unwrap();
    control.cluster.set_scale_out_threshold_bytes(0);
    let mut request = JobRequest::sql("SELECT id FROM items");
    request.stage_execution_mode = Some(goose_ir::StageExecutionMode::Interactive);
    request.result_mode = mode.map(str::to_owned);
    let job = control
        .jobs
        .submit(control.clone(), request.clone())
        .unwrap();

    // Acknowledge setup and send only the first row. Credit proves the writer accepted it.
    let mut setup = accept(&listener).await;
    assert!(matches!(
        read_frame(&mut setup).unwrap(),
        WireMessage::OpenJob { .. }
    ));
    write_frame(&mut setup, &WireMessage::Ack).unwrap();
    let mut stage = accept(&listener).await;
    assert!(matches!(
        read_frame(&mut stage).unwrap(),
        WireMessage::RunStage {
            stream_results: true,
            ..
        }
    ));
    write_frame(
        &mut stage,
        &WireMessage::StageResultBatch {
            bytes: goose_vector::encode_row_vector_chunk(&row.batches).into(),
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame(&mut stage).unwrap(),
        WireMessage::ResultCredit
    ));

    let files = || {
        std::fs::read_dir(dir.path().join("scratch/results"))
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_name().to_string_lossy().starts_with(&job.job_id))
            .map(|entry| entry.path())
            .collect::<Vec<_>>()
    };
    assert_eq!(files().len(), usize::from(mode.is_some()));
    if cancel {
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    control.jobs.cancel_job(&job.job_id).unwrap();
                });
            }
        });
        drop((listener, setup, stage));
        let done = control
            .jobs
            .wait(&job.job_id, Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(done.state, JobState::Cancelled);
        assert!(done.result_uri.is_none());
        assert!(files().is_empty());
        assert_eq!(control.jobs.active_job_count(), 0);
        return;
    }

    // Populate the cache locally before the transport failure triggers a retry.
    control.cluster.set_scale_out_threshold_bytes(u64::MAX);
    let local = control.jobs.submit(control.clone(), request).unwrap();
    let local = control
        .jobs
        .wait(&local.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(local.state, JobState::Succeeded, "{:?}", local.error);
    drop(listener);
    drop(setup);
    drop(stage);

    let done = control
        .jobs
        .wait(&job.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(done.state, JobState::Succeeded, "{:?}", done.error);
    assert_eq!(
        done.progress.routing_reason.as_deref(),
        Some("result_cache")
    );
    assert_eq!(done.total_rows, 2);
    let recovered = control.history.get(&done.job_id).unwrap();
    let cause = recovered.error.as_deref().unwrap();
    assert!(cause.contains("Worker unreachable"), "{cause}");
    assert!(done.progress.fragment_attempts.iter().any(|a| {
        !a.committed
            && a.error
                .as_deref()
                .is_some_and(|error| cause.contains(error))
    }));
    if mode.is_some() {
        assert_eq!(
            files(),
            [std::path::PathBuf::from(done.result_uri.as_ref().unwrap())]
        );
    }
    assert_eq!(
        control.jobs.page(&done, 0, 10).unwrap(),
        control.jobs.page(&local, 0, 10).unwrap()
    );
}

#[test]
fn restricted_control_plane_rejects_temp_view_local_paths_at_bind_time() {
    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("secret.parquet");
    let path_str = parquet_path.to_str().unwrap();

    let restricted = ControlPlane::new(ControlPlaneConfig {
        mode: "test".into(),
        allow_local_paths: false,
        ..Default::default()
    });
    let sql = format!("CREATE TEMP VIEW tv AS SELECT * FROM '{path_str}'");
    let describe_err = restricted.describe_sql_schema(&sql).unwrap_err();
    assert_eq!(describe_err.code, ErrorCode::AccessDenied);
    assert!(
        describe_err
            .message
            .contains("CREATE TEMP VIEW cannot access local paths"),
        "{describe_err}"
    );
    let exec_err = restricted.execute_sql(&sql, None).unwrap_err();
    assert_eq!(exec_err.code, ErrorCode::AccessDenied);

    let local = ControlPlane::new(ControlPlaneConfig {
        mode: "test".into(),
        allow_local_paths: true,
        ..Default::default()
    });
    local
        .execute_sql(&format!("COPY (SELECT 42 AS id) TO '{path_str}'"), None)
        .unwrap();
    local.describe_sql_schema(&sql).unwrap();
    local.execute_sql(&sql, None).unwrap();
    assert_eq!(
        local
            .execute_sql("SELECT id FROM tv", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(42)]]
    );
}

#[tokio::test]
async fn control_plane_executes_delete_explain_cache_invalidation_and_read_scope() {
    let dir = tempfile::tempdir().unwrap();
    let table_loc = dir.path().join("events");
    let control = cached_control();

    control
        .execute_sql(
            &format!(
                "CREATE TABLE events (id BIGINT, grp BIGINT) USING ICEBERG LOCATION '{}'",
                table_loc.display()
            ),
            None,
        )
        .unwrap();
    control
        .execute_sql("INSERT INTO events VALUES (1, 10), (2, 20), (3, 30)", None)
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT id FROM events ORDER BY id", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(1)], vec![json!(2)], vec![json!(3)]]
    );

    // EXPLAIN DELETE returns explain_text cleanly without mutating or panicking.
    let explain = control
        .execute_sql("EXPLAIN DELETE FROM events WHERE id = 2", None)
        .unwrap();
    assert!(explain.explain_text.is_some());
    assert!(!explain.committed_for_test());

    // DELETE with adhoc table-function subquery (`range`) works on ControlPlane, bumps
    // memory_epoch (invalidating result cache), and refreshes catalog without dropping
    // registrations.
    let del = control
        .execute_sql(
            "DELETE FROM events WHERE id IN (SELECT range FROM range(2, 3))",
            None,
        )
        .unwrap();
    assert!(del.committed_for_test());
    assert_eq!(
        control
            .execute_sql("SELECT id FROM events ORDER BY id", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(1)], vec![json!(3)]]
    );

    // Post-DELETE external INSERT is still picked up by refresh_query_sources (registrations kept).
    let mut external = goose_session::SessionContext::new();
    external
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS events (id BIGINT, grp BIGINT) USING ICEBERG LOCATION '{}'",
            table_loc.display()
        ))
        .unwrap();
    external
        .execute_etl_sql("INSERT INTO events VALUES (99, 990)")
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT id FROM events ORDER BY id", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(1)], vec![json!(3)], vec![json!(99)]]
    );

    // EXPLAIN FORMAT JSON DELETE returns materialized plan row cleanly.
    let json_explain = control
        .execute_sql(
            "EXPLAIN FORMAT JSON DELETE FROM events WHERE id = 1",
            Some(10),
        )
        .unwrap();
    assert!(json_explain.explain_text.is_some());
    assert_eq!(json_explain.rows.len(), 1);

    // Write-only principal without query:read is denied BEFORE column binding (no schema leak).
    let mut write_only = control.clone();
    let mut principal = goose_io::auth::Principal::operator();
    principal.scopes = ["query:write".to_owned()].into();
    *write_only.principal_mut_for_test() = Arc::new(principal);
    let err = write_only
        .execute_sql("DELETE FROM events WHERE __probe__ = 1", None)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(!err.message.contains("grp"), "{err}");

    // Read-only workspace (`defaults.read_only = true`) rejects DELETE with AccessDenied.
    let ro_control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    ro_control
        .execute_sql(
            &format!(
                "CREATE TABLE IF NOT EXISTS ro_events (id BIGINT, grp BIGINT) \
                 USING ICEBERG LOCATION '{}'",
                table_loc.display()
            ),
            None,
        )
        .unwrap();
    let ro_spec: goose_lakehouse::workspace::WorkspaceSpec =
        serde_json::from_value(json!({"version": 1, "defaults": {"read_only": true}})).unwrap();
    ro_control
        .apply_workspace(
            &ro_spec,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    let ro_err = ro_control
        .execute_sql("DELETE FROM ro_events WHERE id = 1", None)
        .unwrap_err();
    assert_eq!(ro_err.code, ErrorCode::AccessDenied);

    // Multi-mutation script is rejected by the Single-DML Script Guard; sequential single-mutation
    // jobs execute CREATE -> INSERT -> DELETE cleanly against a mounted Iceberg catalog.
    let script_wh = dir.path().join("script_wh");
    std::fs::create_dir_all(&script_wh).unwrap();
    let script_control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    let ws = format!(
        "[defaults]\ncatalog = \"lake\"\n[catalogs.lake]\ntype = \"iceberg\"\nuri = '{}'\nread_only = false\n",
        script_wh.display()
    );
    script_control
        .reload_workspace(None, Some(&crate::common::workspace(&ws)))
        .unwrap();
    let multi_script = "CREATE TABLE script_events (id BIGINT) USING ICEBERG; \
         INSERT INTO script_events VALUES (1), (2); \
         DELETE FROM script_events WHERE id = 1";
    let multi_err = script_control
        .jobs
        .submit(script_control.clone(), JobRequest::sql(multi_script))
        .expect_err("multi-mutation script must be rejected");
    assert_eq!(multi_err.code, ErrorCode::InvalidSql);

    for step in [
        "CREATE TABLE script_events (id BIGINT) USING ICEBERG",
        "INSERT INTO script_events VALUES (1), (2)",
        "DELETE FROM script_events WHERE id = 1",
    ] {
        let submitted = script_control
            .jobs
            .submit(script_control.clone(), JobRequest::sql(step))
            .unwrap();
        let finished = script_control
            .jobs
            .wait(&submitted.job_id, Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(finished.state, JobState::Succeeded, "{finished:?}");
    }
    assert_eq!(
        script_control
            .session_overlay()
            .execute_sql("SELECT id FROM script_events ORDER BY id", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(2)]]
    );
}
