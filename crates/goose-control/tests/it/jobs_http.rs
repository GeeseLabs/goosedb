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
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobState;
use goose_control::JobStoreTier;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_io::MemoryTableSource;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;
use serde_json::json;

use crate::common::TestHttpServer;
use crate::common::counting_source::PacedCountingSource;
use crate::common::mock_s3;
use crate::open_data_lakehouse_e2e::s3_credentials;
use crate::parquet_fixture::rows_from_columns;
use crate::worker_fixture::local_worker;

fn plane(dir: &Path) -> (ControlPlane, Arc<PacedCountingSource>) {
    std::fs::create_dir_all(dir).unwrap();
    let opts = JobOptions {
        job_store_tier: JobStoreTier::Scratch,
        scratch_dir: Some(dir.to_path_buf()),
        auth: Some(BearerToken::new("test-only".into()).unwrap()),
        ..Default::default()
    };
    let c = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        allowed_local_roots: vec![dir.to_owned()],
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(200)), opts)
    .unwrap();
    let source = register_paced_source(&c);
    (c, source)
}

pub(super) fn register_paced_source(c: &ControlPlane) -> Arc<PacedCountingSource> {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let b = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let source = Arc::new(PacedCountingSource {
        before_read: Box::new(|| std::thread::sleep(Duration::from_millis(10))),
        estimated_bytes: Some(1 << 20),
        table: MemoryTableSource::new("paced", schema, vec![b; 512]),
        reads: 0.into(),
    });
    c.catalog.register_custom_table("paced", source.clone());
    source
}
async fn call(base: &str, method: &str, path: &str, v: Option<Value>) -> (u16, Value) {
    let bytes = v.map(|b| serde_json::to_vec(&b).unwrap());
    let r = http_request(
        method,
        &format!("{base}{path}"),
        bytes.as_deref(),
        &[
            ("Authorization", "Bearer test-only"),
            ("Accept", "application/json"),
        ],
    )
    .await
    .unwrap();
    (r.status, serde_json::from_slice(&r.body).unwrap())
}
async fn terminal(base: &str, id: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let (_, r) = call(base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
            if ["SUCCEEDED", "FAILED", "CANCELLED"].contains(&r["state"].as_str().unwrap()) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(5)).await
        }
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_http_restart_auth_guards_and_cancellation() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let mut previous: Option<(String, Value)> = None;
    for restart in [false, true] {
        let results = dir.join("results");
        std::fs::create_dir_all(results.join("old")).unwrap();
        std::fs::write(results.join("old/job.parquet"), b"stale").unwrap();
        std::fs::write(dir.join("keep"), b"other scratch user").unwrap();
        let (control, source) = plane(&dir);
        assert!(!results.join("old").exists());
        assert!(dir.join("keep").is_file());
        let http_server = crate::common::TestHttpServer::start(control.clone()).await;
        let base = http_server.url();
        let mut coordinator = None;
        for path in ["/", "/healthz", "/api/v1/jobs", "/api/v1/cluster"] {
            let r = http_request("GET", &format!("{base}{path}"), None, &[])
                .await
                .unwrap();
            if path == "/api/v1/jobs" {
                coordinator = r.headers.get("x-goose-coordinator-id").cloned();
                assert!(coordinator.is_some());
            }
            assert_eq!(r.status, if path.starts_with("/api") { 401 } else { 200 });
        }
        if let Some((id, _)) = &previous {
            assert!(control.history.get(id.as_str()).is_some());
            assert_eq!(
                call(&base, "GET", &format!("/api/v1/jobs/{id}"), None)
                    .await
                    .0,
                404
            );
        }
        let query = json!({"sql":"select $n as n union all select 13","params":{"n":12},"idempotency_key":"shared","result_mode":"spill_parquet"});
        let post = || call(&base, "POST", "/api/v1/jobs", Some(query.clone()));
        let ((code, a), (_, b)) = tokio::join!(post(), post());
        assert_eq!(code, 200, "{a}");
        assert_eq!(a["job_id"], b["job_id"]);
        assert_eq!(a["stage_execution_mode"], "auto");
        assert_eq!(a["coordinator_id"].as_str(), coordinator.as_deref());
        let id = a["job_id"].as_str().unwrap();
        assert!(a.get("rows").is_none());
        assert_eq!(a["result"]["total_rows"], 2);
        let (_, page) = call(
            &base,
            "GET",
            &format!("/api/v1/jobs/{id}/results?chunk=0&limit=1"),
            None,
        )
        .await;
        assert_eq!(page["rows"], json!([[12]]));
        assert_eq!(page["row_count"], 1);
        assert_eq!(page["chunk_count"], 1);
        for (query, status, rows) in [
            ("offset=1&limit=1", 200, json!([[13]])),
            ("offset=3", 200, json!([])),
            ("offset=invalid", 400, Value::Null),
            ("chunk=0&offset=0", 400, Value::Null),
        ] {
            let (code, page) = call(
                &base,
                "GET",
                &format!("/api/v1/jobs/{id}/results?{query}"),
                None,
            )
            .await;
            assert_eq!(code, status);
            assert_eq!(page["rows"], rows);
        }
        assert!(
            control
                .prometheus_metrics()
                .contains("goose_queries_total 1\n")
        );
        assert_eq!(
            call(
                &base,
                "GET",
                &format!("/api/v1/jobs/{id}/results?chunk=1"),
                None
            )
            .await
            .0,
            404
        );
        let (conflict, error) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"select 13","idempotency_key":"shared"})),
        )
        .await;
        assert_eq!(conflict, 409);
        assert_eq!(error["error"]["code"], "conflict");
        assert_eq!(error["error"]["reason"], "idempotency_mismatch");
        assert_eq!(error["error"]["retryable"], false);
        // Verify Idempotency-Key header deduplication, conflict (409), and header/body mismatch
        // (400).
        let hdr_body = serde_json::to_vec(&json!({"sql": "select 17"})).unwrap();
        let hdr_first = http_request(
            "POST",
            &format!("{base}/api/v1/jobs"),
            Some(&hdr_body),
            &[
                ("Authorization", "Bearer test-only"),
                ("Content-Type", "application/json"),
                ("Idempotency-Key", "hdr-key-1"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(hdr_first.status, 200);
        let hdr_first_json: Value = serde_json::from_slice(&hdr_first.body).unwrap();
        let hdr_replay = http_request(
            "POST",
            &format!("{base}/api/v1/jobs"),
            Some(&hdr_body),
            &[
                ("Authorization", "Bearer test-only"),
                ("Content-Type", "application/json"),
                ("Idempotency-Key", "hdr-key-1"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(hdr_replay.status, 200);
        let hdr_replay_json: Value = serde_json::from_slice(&hdr_replay.body).unwrap();
        assert_eq!(hdr_replay_json["job_id"], hdr_first_json["job_id"]);
        let hdr_conflict = http_request(
            "POST",
            &format!("{base}/api/v1/jobs"),
            Some(br#"{"sql":"select 18"}"#),
            &[
                ("Authorization", "Bearer test-only"),
                ("Content-Type", "application/json"),
                ("Idempotency-Key", "hdr-key-1"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(hdr_conflict.status, 409);
        let hdr_mismatch = http_request(
            "POST",
            &format!("{base}/api/v1/jobs"),
            Some(br#"{"sql":"select 17","idempotency_key":"other"}"#),
            &[
                ("Authorization", "Bearer test-only"),
                ("Content-Type", "application/json"),
                ("Idempotency-Key", "hdr-key-1"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(hdr_mismatch.status, 400);
        let mut changed_mode = query.clone();
        changed_mode["stage_execution_mode"] = json!("batch");
        assert_eq!(
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone()))
                .await
                .0,
            409
        );
        changed_mode["idempotency_key"] = json!("job-override");
        changed_mode["workspace"] = json!(
            r#"[defaults]
stage_execution_mode = "interactive""#
        );
        let (code, batch) = call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone())).await;
        assert_eq!(code, 200, "{batch}");
        assert_eq!(batch["stage_execution_mode"], "batch");
        changed_mode["idempotency_key"] = json!("workspace-mode");
        changed_mode
            .as_object_mut()
            .unwrap()
            .remove("stage_execution_mode");
        let (code, inherited) =
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone())).await;
        assert_eq!(code, 200, "{inherited}");
        assert_eq!(inherited["stage_execution_mode"], "interactive");
        changed_mode["stage_execution_mode"] = json!("invalid");
        assert_eq!(
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode))
                .await
                .0,
            400
        );
        if let Some((_, prev)) = previous {
            assert_ne!(a["coordinator_id"], prev)
        }
        previous = Some((id.to_owned(), a["coordinator_id"].clone()));
        let (status, small) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"select 9","idempotency_key":"durable-inline"})),
        )
        .await;
        assert_eq!(status, 200);
        assert!(small.get("rows").is_none());
        assert_eq!(small["result"]["total_rows"], 1);
        if !restart {
            let (_, bad) = call(
                &base,
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"select n from paced","limits":{"max_scan_bytes":1}})),
            )
            .await;
            assert_eq!(bad["state"], "FAILED", "{bad}");
            assert!(bad["error"].as_str().unwrap().contains("max_scan_bytes"));
            assert_eq!(source.reads.load(Ordering::Relaxed), 0);
            for cancel in [true, false] {
                let before = source.reads.load(Ordering::Relaxed);
                let timeout_ms = if cancel { 10_000 } else { 300 };
                let (status, created) = call(
                    &base,
                    "POST",
                    "/api/v1/jobs",
                    Some(json!({
                        "sql":"select n from paced", "limits":{"timeout_ms":timeout_ms}, "wait_ms":0
                    })),
                )
                .await;
                if cancel {
                    assert_eq!(status, 202);
                } else {
                    assert!(matches!(status, 200 | 202));
                }
                let id = created["job_id"].as_str().unwrap();
                if cancel {
                    tokio::time::timeout(Duration::from_secs(2), async {
                        loop {
                            let (_, job) =
                                call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                            let progress = &job["progress"];
                            if progress["rows_scanned"].as_u64().unwrap() > 0 {
                                assert_eq!(job["state"], "RUNNING");
                                assert!(progress["current_stage"].as_u64().unwrap() > 0);
                                assert!(progress["bytes_scanned"].as_u64().unwrap() > 0);
                                assert!(progress["splits_total"].as_u64().unwrap() > 0);
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(
                        call(&base, "DELETE", &format!("/api/v1/jobs/{id}"), None)
                            .await
                            .0,
                        200
                    );
                }
                let r = terminal(&base, id).await;
                assert_eq!(r["state"], if cancel { "CANCELLED" } else { "FAILED" });
                assert_eq!(
                    r["error_code"],
                    if cancel { "cancelled" } else { "timeout" }
                );
                assert_eq!(
                    r["error_detail"]["category"],
                    if cancel { "transient" } else { "resource" }
                );
                assert_eq!(r["error_detail"]["retryable"], false);
                assert_eq!(
                    r["error"],
                    if cancel {
                        "Job cancelled"
                    } else {
                        "Job timed out"
                    }
                );
                assert!(source.reads.load(Ordering::Relaxed) - before < 256);
            }
            let (status, query) = call(
                &base,
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"select 77"})),
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(query["result"]["total_rows"], 1);
            let (_, jobs) = call(&base, "GET", "/api/v1/jobs?state=SUCCEEDED&limit=10", None).await;
            let (_, limited) =
                call(&base, "GET", "/api/v1/jobs?state=SUCCEEDED&limit=1", None).await;
            assert_eq!(limited["returned_count"], 1);
            assert_eq!(limited["total_count"], jobs["total_count"]);
            assert!(limited["total_count"].as_u64().unwrap() > 1);
            assert_eq!(limited["truncated"], true);
            assert!(
                jobs["jobs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["sql"] == "select 77")
            );
        }
        http_server.stop().await;
        drop(control);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submitted_job_survives_disconnect_and_pipeline_is_preserved() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let (control, source) = plane(&dir);
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let address = http_server.addr;
    let base = format!("http://{address}");
    let mut peer = TcpStream::connect(address).await.unwrap();
    let body = r#"{"sql":"SELECT n FROM paced","limits":{"timeout_ms":10000},"wait_ms":0}"#;
    peer.write_all(
        format!("POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes(),
    ).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while source.reads.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let (_, jobs) = call(&base, "GET", "/api/v1/jobs", None).await;
    let active = jobs["jobs"][0]["job_id"].as_str().unwrap();
    drop(peer);
    let (code, state) = call(&base, "GET", &format!("/api/v1/jobs/{active}"), None).await;
    assert_eq!(code, 200);
    assert_ne!(state["state"], "CANCELLED");
    assert_eq!(
        call(
            &base,
            "GET",
            &format!("/api/v1/jobs/{active}/results"),
            None
        )
        .await
        .0,
        409
    );
    let live = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let (_, state) = call(&base, "GET", &format!("/api/v1/jobs/{active}"), None).await;
            if state["progress"]["rows_scanned"].as_u64().unwrap() > 0 {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(live["state"], "RUNNING");
    assert!(live["progress"]["bytes_scanned"].as_u64().unwrap() > 0);
    assert_eq!(live["bytes_scanned"], live["progress"]["bytes_scanned"]);
    assert_eq!(live["next"]["url"], format!("/api/v1/jobs/{active}"));
    assert_eq!(
        call(&base, "DELETE", &format!("/api/v1/jobs/{active}"), None)
            .await
            .0,
        200
    );
    assert_eq!(terminal(&base, active).await["state"], "CANCELLED");

    let mut peer = TcpStream::connect(address).await.unwrap();
    let body = r#"{"sql":"SELECT 42"}"#;
    peer.write_all(format!(
        "POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        body.len()
    ).as_bytes()).await.unwrap();
    let mut replies = String::new();
    tokio::time::timeout(Duration::from_secs(2), peer.read_to_string(&mut replies))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replies.matches("HTTP/1.1 200").count(), 2);
    assert!(replies.contains("\"state\":\"SUCCEEDED\""));
    assert!(replies.contains("\"status\":\"ok\""));

    let result = control
        .execute_sql_with_cancel("SELECT 1", None, Arc::new(false.into()))
        .unwrap();
    assert_eq!(result.total_rows, 1);

    http_server.stop().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_formats_and_workspace_bound_retries() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let output_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    let opts = JobOptions {
        job_store_tier: JobStoreTier::Scratch,
        scratch_dir: Some(dir.clone()),
        auth: Some(BearerToken::new("test-only".into()).unwrap()),
        ..Default::default()
    };
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        allowed_local_roots: vec![dir.clone(), output_dir.path().to_path_buf()],
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(200)), opts)
    .unwrap();
    let _ = register_paced_source(&control);
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();
    for sql in ["", "select 1; seleTC fixture"] {
        let (status, error) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql": sql}))).await;
        assert_eq!(status, 400);
        assert_eq!(error["error"]["code"], "invalid_sql");
    }
    let (status, error) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELETC 'secret-token-value'", "wait_ms":0})),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        error,
        json!({
            "error": {
                "code": "invalid_sql",
                "message": "Invalid SQL statement at Line: 1, Column: 1",
                "span": {"start": 0, "end": 6},
                "hint": "Check the request and SQL before resubmitting.",
                "retryable": false,
                "next_action": "Check the request and SQL before resubmitting.",
                "detail": {
                    "category": "user",
                    "retryable": false,
                    "truncated": false
                },
                "location": {"start": 0, "end": 6},
                "sql_location": {"primary": {"start": 0, "end": 6}}
            }
        })
    );
    let marker = output_dir.path().join("script-preflight");
    let query = format!(
        "COPY (SELECT 1 AS id) TO '{}' (FORMAT PARQUET); SELECT * FROM missing_preflight_input",
        marker.with_extension("parquet").display()
    );
    let (_, rejected) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql":query}))).await;
    assert!(rejected.get("job_id").is_none(), "{rejected}");
    assert!(!marker.with_extension("parquet").exists());
    let output = marker.with_extension("goose");
    let sql = format!(
        "COPY (SELECT 1 AS id) TO '{}' (FORMAT GOOSE); CREATE TEMP TABLE scratch AS SELECT 1 AS id",
        output.display()
    );
    let (_, rejected) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql":sql}))).await;
    assert!(
        !output.exists(),
        "the first statement wrote a durable file: {rejected}"
    );
    assert!(
        rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Stateless serve"),
        "{rejected}"
    );
    assert!(rejected.get("job_id").is_none(), "{rejected}");
    for ddl in ["CREATE TABLE t (a INT)", "CREATE TABLE t AS SELECT 1"] {
        let (_, failed_ddl) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql": ddl, "wait_ms": 5000})),
        )
        .await;
        assert_eq!(failed_ddl["state"], "FAILED", "{ddl}: {failed_ddl}");
        let failed_json = failed_ddl.to_string();
        assert!(
            failed_ddl["error"]
                .as_str()
                .unwrap()
                .contains("Configure --catalog <dir> or specify LOCATION '<path>'"),
            "{ddl}: {failed_ddl}"
        );
        assert!(
            !failed_json.contains("CREATE TEMP TABLE"),
            "{ddl}: {failed_ddl}"
        );
        let (dry_status, dry_err) = call(
            &base,
            "POST",
            "/api/v1/query",
            Some(json!({"sql": ddl, "dry_run": true})),
        )
        .await;
        assert_eq!(dry_status, 400, "{ddl}: {dry_err}");
        let dry_json = dry_err.to_string();
        assert!(
            dry_err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Configure --catalog <dir> or specify LOCATION '<path>'"),
            "{ddl}: {dry_err}"
        );
        assert!(!dry_json.contains("CREATE TEMP TABLE"), "{ddl}: {dry_err}");
    }
    let (_, rejected) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1","workspace":"unrecognized statement"})),
    )
    .await;
    assert!(
        rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Invalid Goosefile"),
        "{rejected}"
    );
    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1; select $value as last_value","params":{"value":u64::MAX}})),
    )
    .await;
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    assert_eq!(job["schema"][0]["name"], "last_value");
    let job_id = job["job_id"].as_str().unwrap();
    let bytes = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    let (script_schema, _) =
        goose_io::arrow_ipc::decode_batches_from_arrow_ipc(&bytes.body[..]).unwrap();
    assert_eq!(script_schema.fields[0].data_type, DataType::UInt64);
    let (_, failed) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select * from nonexistent_relation; select 1"})),
    )
    .await;
    assert_eq!(failed["state"], "FAILED");
    let (status, e) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"CALL 'private-fixture'("})),
    )
    .await;
    assert_eq!(status, 400);
    assert!(e["error"]["message"].as_str().unwrap().contains("CALL"));
    assert!(!e.to_string().contains("private-fixture"));
    let (status, validated) = call(
        &base,
        "POST",
        "/api/v1/workspaces/validate",
        Some(json!("")),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(validated["declarations"], 0);
    assert_eq!(
        call(
            &base,
            "POST",
            "/api/v1/workspaces/validate",
            Some(json!("unrecognized syntax"))
        )
        .await
        .0,
        400
    );
    for (key, value) in [
        ("threads", json!(8)),
        ("max_inflight_reads", json!(0)),
        ("stage_execution_mode", json!("invalid")),
        ("stage_execution_mod", json!("batch")),
    ] {
        let dsl = json!(format!("[defaults]\n{key} = {value}"));
        let envelope = json!({"defaults":{(key):value}});
        for workspace in [dsl, envelope] {
            for (path, body) in [
                ("/api/v1/workspaces/validate", workspace.clone()),
                (
                    "/api/v1/jobs",
                    json!({"sql":"SELECT 1","workspace":workspace}),
                ),
            ] {
                let (status, error) = call(&base, "POST", path, Some(body)).await;
                assert_eq!(status, 400, "{error}");
                assert!(
                    error["error"]["message"].as_str().unwrap().contains(key),
                    "{error}"
                );
            }
        }
    }
    let sql = "select ';,' as label, cast('9007199254740992' as bigint) as n, cast('18446744073709551615' as uint64) as u, cast(12.34 as decimal(8,2)) as d, unhex('00AB') as b, parse_json('[1]') as v";
    let mut payload = json!({"sql":sql, "result_mode": "spill_parquet", "idempotency_key":"workspace-retry","workspace":{"auth":{"demo":{"type":"bearer","token":{"literal":"fixture-only-first"}}}}});
    let (status, job) = call(&base, "POST", "/api/v1/jobs", Some(payload.clone())).await;
    assert_eq!(status, 200, "{job}");
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    let id = job["job_id"].as_str().unwrap();
    assert!(job.get("rows").is_none() && job.get("payload_hash").is_none());
    assert_eq!(job["schema"].as_array().unwrap().len(), 6);
    assert_eq!(job["result"]["preferred_chunk_rows"], 65536);
    assert_eq!(job["result"]["binary_encoding"], "hex");
    assert_eq!(job["progress"]["phase"], "succeeded");
    let (_, retry) = call(&base, "POST", "/api/v1/jobs", Some(payload.clone())).await;
    assert_eq!(retry["job_id"], id);
    payload["workspace"]["auth"]["demo"]["token"]["literal"] = json!("fixture-only-second");
    assert_eq!(
        call(&base, "POST", "/api/v1/jobs", Some(payload)).await.0,
        409
    );
    let url = format!("{base}/api/v1/jobs/{id}/results");
    let auth = ("Authorization", "Bearer test-only");
    let arrow = http_request("GET", &url, None, &[auth]).await.unwrap();
    assert_eq!(
        arrow.headers["x-goose-coordinator-id"],
        job["coordinator_id"].as_str().unwrap()
    );
    assert_eq!(
        arrow.headers["content-type"],
        "application/vnd.apache.arrow.stream"
    );
    let (schema, batches) =
        goose_io::arrow_ipc::decode_batches_from_arrow_ipc(&arrow.body[..]).unwrap();
    assert_eq!(schema.fields[5].data_type, DataType::Variant);
    assert_eq!(batches[0].get_row(0)[2], ScalarValue::UInt64(u64::MAX));
    let expected = json!([
        ";,",
        "9007199254740992",
        "18446744073709551615",
        "12.34",
        "00ab",
        [1]
    ]);
    for mime in [
        "application/json",
        "application/x-ndjson",
        "text/csv",
        "text/tab-separated-values",
        "image/png",
    ] {
        let response = http_request("GET", &url, None, &[auth, ("Accept", mime)])
            .await
            .unwrap();
        if mime == "image/png" {
            assert_eq!(response.status, 406);
            continue;
        }
        assert_eq!(response.status, 200);
        match mime {
            "application/json" => assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap()["rows"][0],
                expected
            ),
            "application/x-ndjson" => {
                let row: Value = serde_json::from_slice(&response.body).unwrap();
                for (i, k) in ["label", "n", "u", "d", "b", "v"].iter().enumerate() {
                    assert_eq!(row[k], expected[i]);
                }
            }
            "text/csv" => assert_eq!(
                String::from_utf8(response.body).unwrap(),
                "label,n,u,d,b,v\r\n\";,\",9007199254740992,18446744073709551615,12.34,00ab,[1]\r\n"
            ),
            _ => assert_eq!(
                String::from_utf8(response.body).unwrap(),
                "label\tn\tu\td\tb\tv\r\n;,\t9007199254740992\t18446744073709551615\t12.34\t00ab\t[1]\r\n"
            ),
        }
    }
    let duplicates = json!({"sql": "select 1 as a, 2 as a, 3 as a_2, 4 as a, 5 as a_2"});
    let (status, job_with_duplicates) = call(&base, "POST", "/api/v1/jobs", Some(duplicates)).await;
    assert_eq!(status, 200, "{job_with_duplicates}");
    let duplicate_id = job_with_duplicates["job_id"].as_str().unwrap();
    let duplicate_url = format!("{base}/api/v1/jobs/{duplicate_id}/results");
    let response = http_request(
        "GET",
        &duplicate_url,
        None,
        &[auth, ("Accept", "application/x-ndjson")],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body).unwrap(),
        json!({"a": 1, "a_3": 2, "a_2": 3, "a_4": 4, "a_2_2": 5})
    );
    assert!(std::fs::read_dir(&dir).unwrap().all(|p| matches!(
        p.unwrap().file_name().to_str(),
        Some("results" | "uploads" | "history")
    )));
    let (_, history) = call(&base, "GET", "/api/v1/jobs", None).await;
    assert!(!history.to_string().contains("fixture-only"));
    std::fs::remove_file(job["result_uri"].as_str().unwrap()).unwrap();
    assert_eq!(
        http_request("GET", &url, None, &[auth])
            .await
            .unwrap()
            .status,
        410
    );
    http_server.stop().await;
    let log = std::fs::read_to_string(dir.join("history/queries.jsonl")).unwrap();
    assert!(log.contains(id) && !log.contains("fixture-only"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn bounded_cluster_job_uses_one_scan_ledger_for_both_statements() {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    let mut workers = Vec::new();
    for id in 0..2 {
        let worker = local_worker(goose_exec::ExecutionConfig::default());
        control
            .register_worker(format!("budget-{id}"), worker.addr(), None, 1)
            .unwrap();
        workers.push(worker);
    }
    let dir = crate::common::test_dir::TestDir::new("scan-budget");
    let data = "{\"v\":1,\"s\":\"abcdefghijklmnopqr\"}\n".repeat(6000);
    for id in 0..4 {
        std::fs::write(dir.path().join(format!("{id}.jsonl")), &data).unwrap();
    }
    let query = format!(
        "SELECT SUM(v) FROM read_json('{}/*.jsonl')",
        dir.path().display()
    );
    let run = async |sql: String, max_scan_bytes| {
        let record = control
            .jobs
            .submit(
                control.clone(),
                goose_control::JobRequest {
                    sql,
                    limits: goose_control::JobLimits {
                        max_scan_bytes,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        control
            .jobs
            .wait(&record.job_id, std::time::Duration::from_secs(20))
            .await
            .unwrap()
    };
    let unlimited = run(query.clone(), None).await;
    assert_eq!(
        unlimited.state,
        goose_control::JobState::Succeeded,
        "{:?}",
        unlimited.error
    );
    assert_eq!(
        unlimited.routing_mode,
        Some(goose_control::RoutingMode::DistributedCluster)
    );
    assert_eq!(unlimited.progress.charged_scan_bytes, None);
    let total = 4 * data.len() as u64;
    assert_eq!(unlimited.progress.planned_scan_bytes, Some(total));
    assert_eq!(unlimited.progress.completed_scan_bytes, total);

    // Three separately aggregated inputs feed a distributed join. Sample the same job
    // snapshots that the remote terminal uses and follow its denominator through completion.
    let input = dir.path().display();
    let branch =
        |id| format!("(SELECT v, COUNT(*) AS n FROM read_json('{input}/{id}.jsonl') GROUP BY v)");
    let sql = format!(
        "SELECT SUM(a.n + b.n + c.n) FROM {} a JOIN {} b ON a.v = b.v JOIN {} c ON c.v = b.v",
        branch(0),
        branch(1),
        branch(2)
    );
    let job = control
        .jobs
        .submit(
            control.clone(),
            goose_control::JobRequest {
                sql,
                ..Default::default()
            },
        )
        .unwrap();
    let total = 3 * data.len() as u64;
    let mut running_total = false;
    let mut previous = 0;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let sample = control
                .jobs
                .wait(&job.job_id, std::time::Duration::from_millis(1))
                .await
                .unwrap();
            if sample.progress.planned_scan_bytes.is_some() || running_total {
                assert_eq!(sample.progress.planned_scan_bytes, Some(total));
                assert!(sample.progress.completed_scan_bytes >= previous);
                previous = sample.progress.completed_scan_bytes;
                running_total |= !sample.state.terminal();
            }
            if sample.state.terminal() {
                assert_eq!(
                    sample.state,
                    goose_control::JobState::Succeeded,
                    "{:?}",
                    sample.error
                );
                assert_eq!(
                    sample.routing_mode,
                    Some(goose_control::RoutingMode::DistributedCluster)
                );
                assert!(
                    sample
                        .physical_plan
                        .as_deref()
                        .unwrap()
                        .matches("ShuffleExchangeExec")
                        .count()
                        >= 3
                );
                assert!(running_total, "missing a running percentage");
                assert_eq!(previous, total);
                break;
            }
        }
    })
    .await
    .unwrap();

    let cap = (data.len() * 6) as u64;
    let one = run(query.clone(), Some(cap)).await;
    assert_eq!(
        one.state,
        goose_control::JobState::Succeeded,
        "{:?}",
        one.error
    );
    assert_eq!(
        one.routing_mode,
        Some(goose_control::RoutingMode::DistributedCluster)
    );
    let accepted = one.progress.charged_scan_bytes.unwrap();
    assert!((data.len() as u64 * 4..=cap).contains(&accepted));
    let twice = run(format!("{query}; {query}"), Some(cap)).await;
    assert_eq!(twice.state, goose_control::JobState::Failed);
    assert!(twice.error.unwrap().contains("max_scan_bytes"));
    assert_eq!(twice.progress.planned_scan_bytes, None);
    assert!((accepted..=cap).contains(&twice.progress.charged_scan_bytes.unwrap()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_delivers_rows_while_running_and_cancels_on_disconnect() {
    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;
    use tokio::net::TcpStream;

    let dir = crate::common::test_dir::TestDir::new("live-results");
    let (control, source) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let (status, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT n FROM paced","result_mode":"stream_arrow","wait_ms":0})),
    )
    .await;
    assert_eq!(status, 202, "{job}");
    let id = job["job_id"].as_str().unwrap();
    let path = format!("/api/v1/jobs/{id}/results?wait_ms=1000");
    let mut peer = BufReader::new(TcpStream::connect(server.addr).await.unwrap());
    peer.get_mut().write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nAccept: application/x-ndjson\r\n\r\n").as_bytes()).await.unwrap();
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(peer.read_line(&mut headers).await.unwrap(), 0);
    }
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    let mut size = String::new();
    peer.read_line(&mut size).await.unwrap();
    assert!(usize::from_str_radix(size.trim(), 16).unwrap() > 0);
    let mut first = String::new();
    peer.read_line(&mut first).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&first).unwrap(),
        json!({"n":7})
    );
    assert!(source.reads.load(Ordering::Relaxed) < 512);
    assert_eq!(
        call(&base, "GET", &format!("/api/v1/jobs/{id}"), None)
            .await
            .1["state"],
        "RUNNING"
    );
    let other = http_request(
        "GET",
        &format!("{base}{path}"),
        None,
        &[
            ("Authorization", "Bearer test-only"),
            ("Accept", "text/csv"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(other.status, 409);
    drop(peer);
    let state = terminal(&base, id).await;
    assert_eq!(state["state"], "CANCELLED", "{state}");
    assert_eq!(state["error_code"], "cancelled");
    assert!(source.reads.load(Ordering::Relaxed) < 512);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_result_errors_distinguish_deadline_and_delete() {
    let dir = crate::common::test_dir::TestDir::new("live-stop");
    let (control, _) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    for (timeout, state, code, expected) in [
        (0, "FAILED", "timeout", 504),
        (60_000, "CANCELLED", "cancelled", 409),
    ] {
        let payload = json!({
            "sql": "SELECT n FROM paced",
            "result_mode": "stream_arrow",
            "limits": { "timeout_ms": timeout },
        });
        let (status, job) = call(&base, "POST", "/api/v1/jobs", Some(payload)).await;
        let id = job["job_id"].as_str().unwrap();
        if timeout == 0 {
            assert_eq!(status, 200);
            assert_eq!(job["error_code"], code);
        } else {
            assert_eq!(status, 202);
            assert_eq!(
                call(&base, "DELETE", &format!("/api/v1/jobs/{id}"), None)
                    .await
                    .0,
                200
            );
        }
        let record = terminal(&base, id).await;
        assert_eq!(record["state"], state);
        assert_eq!(record["error_code"], code);
        let (status, error) = call(&base, "GET", &format!("/api/v1/jobs/{id}/results"), None).await;
        assert_eq!(status, expected, "{error}");
        assert_eq!(error["error"]["code"], code);
    }
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_formats_empty_results_and_preflight_errors() {
    let dir = crate::common::test_dir::TestDir::new("live-formats");
    let (control, _) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    for (accept, expected) in [
        ("text/csv", "v\r\n7\r\n"),
        ("text/tab-separated-values", "v\r\n7\r\n"),
        ("application/x-ndjson", "{\"v\":7}\n"),
    ] {
        let (_, job) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 7 AS v","result_mode":"stream_arrow"})),
        )
        .await;
        let id = job["job_id"].as_str().unwrap();
        let url = format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000");
        let denied = http_request("GET", &url, None, &[]).await.unwrap();
        assert_eq!(denied.status, 401);
        let out = http_request(
            "GET",
            &url,
            None,
            &[("Authorization", "Bearer test-only"), ("Accept", accept)],
        )
        .await
        .unwrap();
        assert_eq!(out.status, 200);
        assert_eq!(out.body, expected.as_bytes());
        let done = terminal(&base, id).await;
        assert_eq!(done["total_rows"], 1);
        assert_eq!(done["state"], "SUCCEEDED");
        assert_eq!(done["result_uri"], "stream://consumed");
        assert!(done.get("next").is_none());
        assert_eq!(
            http_request("GET", &url, None, &[("Authorization", "Bearer test-only")])
                .await
                .unwrap()
                .status,
            410
        );
    }
    let (_,job)=call(&base,"POST","/api/v1/jobs",Some(json!({"sql":"SELECT CAST(NULL AS INTEGER) AS v WHERE false","result_mode":"stream_arrow"}))).await;
    let id = job["job_id"].as_str().unwrap();
    let empty = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    assert_eq!(empty.status, 200);
    let ipc = goose_io::arrow_ipc::ArrowIpcStreamReader::new(empty.body.as_slice()).unwrap();
    assert_eq!(ipc.schema().fields[0].name, "v");
    assert_eq!(terminal(&base, id).await["total_rows"], 0);
    let (status, err) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1;select 2","result_mode":"stream_arrow"})),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        err["error"]["message"],
        "stream_arrow requires a single read-only statement"
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_preserves_errors_before_and_after_first_rows() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    let dir = crate::common::test_dir::TestDir::new("live-errors");
    let (control, _) = plane(dir.path());
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let values =
        ["7", "bad"].map(|s| rows_from_columns(&schema, &[&[ScalarValue::Utf8(s.into())]]));
    control.catalog.register_custom_table(
        "text_rows",
        Arc::new(MemoryTableSource::new("text_rows", schema, values.to_vec())),
    );
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT CAST('bad' AS INT) AS n","result_mode":"stream_arrow"})),
    )
    .await;
    let id = job["job_id"].as_str().unwrap();
    let response = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body).unwrap()["error"]["code"],
        "type_mismatch"
    );

    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(
            json!({"sql":"SELECT CAST(s AS INT) AS n FROM text_rows","result_mode":"stream_arrow"}),
        ),
    )
    .await;
    let id = job["job_id"].as_str().unwrap();
    let mut peer = TcpStream::connect(server.addr).await.unwrap();
    peer.write_all(format!("GET /api/v1/jobs/{id}/results?wait_ms=2000 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nAccept: application/x-ndjson\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(3), peer.read_to_string(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(reply.contains("{\"n\":7}"), "{reply}");
    assert!(!reply.ends_with("0\r\n\r\n"), "{reply}");
    let failed = terminal(&base, id).await;
    assert_eq!(failed["state"], "FAILED");
    assert_eq!(failed["error_code"], "type_mismatch");
    server.stop().await;
}

#[tokio::test]
async fn job_and_query_cursors_walk_newest_first() {
    let dir = tempfile::tempdir().unwrap();
    let (control, _) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let mut ids = Vec::new();
    for n in 0..5 {
        let body = json!({"sql": format!("SELECT {n}"), "wait_ms": 5000});
        let (status, job) = call(&base, "POST", "/api/v1/jobs", Some(body)).await;
        assert_eq!(status, 200, "{job}");
        ids.push(job["job_id"].as_str().unwrap().to_owned());
    }
    ids.reverse();
    let path = "/api/v1/jobs?limit=2";
    let mut url = path.to_owned();
    for (page, expected) in ids.chunks(2).enumerate() {
        let (status, body) = call(&base, "GET", &url, None).await;
        assert_eq!(status, 200, "{body}");
        let rows = body["jobs"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len());
        for (row, id) in rows.iter().zip(expected) {
            assert_eq!(row["job_id"], id.as_str());
        }
        let more = page < 2;
        assert_eq!(body["listing_scope"], "memory");
        assert_eq!(body["total_count"], ids.len());
        assert_eq!(body["returned_count"], rows.len());
        assert_eq!(body["truncated"], more);
        if more {
            let cursor = body["next_cursor"].as_str().unwrap();
            assert_eq!(cursor, expected.last().unwrap());
            url = format!("{path}&cursor={cursor}");
        } else {
            assert_eq!(body.get("next_cursor"), Some(&Value::Null));
        }
    }
    let (status, error) = call(&base, "GET", &format!("{path}&cursor=a%2Fb"), None).await;
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "invalid_request");
    let (status, not_found) = call(&base, "GET", "/api/v1/queries?limit=2", None).await;
    assert_eq!(status, 404);
    assert_eq!(not_found["error"]["code"], "not_found");
    server.stop().await;
}

#[tokio::test]
async fn notebook_edits_require_the_supplied_version() {
    let dir = tempfile::tempdir().unwrap();
    let options = JobOptions {
        auth: Some(BearerToken::new("test-only".into()).unwrap()),
        notebooks_dir: Some(dir.path().to_owned()),
        ..Default::default()
    };
    let control = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(8)), options)
        .unwrap();
    let server = crate::common::TestHttpServer::start(control).await;
    let url = format!("{}/api/v1/notebooks/a.goose.sql", server.url());
    let auth = ("Authorization", "Bearer test-only");
    let first = br#"{"content":"SELECT 1"}"#;
    let second = br#"{"content":"SELECT 2"}"#;
    let put = http_request("PUT", &url, Some(first), &[auth])
        .await
        .unwrap();
    assert_eq!(put.status, 200);
    let old = &put.headers["etag"];
    assert!(old.starts_with("\"blake3:") && old.ends_with('"'));
    assert_eq!(
        serde_json::from_slice::<Value>(&put.body).unwrap()["etag"],
        old.as_str()
    );
    let get = http_request("GET", &url, None, &[auth]).await.unwrap();
    assert_eq!(get.status, 200);
    assert_eq!(&get.headers["etag"], old);
    assert_eq!(
        serde_json::from_slice::<Value>(&get.body).unwrap()["etag"],
        old.as_str()
    );

    let headers = [auth, ("If-Match", old.as_str())];
    let update = http_request("PUT", &url, Some(second), &headers)
        .await
        .unwrap();
    assert_eq!(update.status, 200);
    let new = &update.headers["etag"];
    assert_ne!(new, old);
    assert_eq!(
        serde_json::from_slice::<Value>(&update.body).unwrap()["etag"],
        new.as_str()
    );
    for exists in [true, false] {
        for (method, body) in [("PUT", Some(first.as_slice())), ("DELETE", None)] {
            let stale = http_request(method, &url, body, &headers).await.unwrap();
            assert_eq!(stale.status, 412);
        }
        if exists {
            let get = http_request("GET", &url, None, &[auth]).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&get.body).unwrap()["content"],
                "SELECT 2"
            );
            let tags = format!("{old}, W/{new}");
            let delete = http_request("DELETE", &url, None, &[auth, ("If-Match", &tags)])
                .await
                .unwrap();
            assert_eq!(delete.status, 200);
        }
    }
    assert!(!dir.path().join("a.goose.sql").exists());
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_limit_applies_only_to_materialized_results() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                scratch_dir: Some(dir.path().into()),
                max_inline_result_bytes: 1024,
                ..Default::default()
            },
        )
        .unwrap();
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let post = |body| call(&base, "POST", "/api/v1/jobs", Some(body));
    assert_eq!(
        post(json!({"sql":"SELECT 1"})).await.1["state"],
        "SUCCEEDED"
    );
    let sql = "SELECT i FROM range(0, 4096) t(i)";
    let (_, failed) = post(json!({"sql":sql})).await;
    assert_eq!(failed["error_code"], "memory_limit_exceeded", "{failed}");
    assert!(failed["result_uri"].is_null());
    assert!(!dir.path().join("results").exists());
    let (_, job) = post(json!({"sql":sql, "result_mode":"stream_arrow"})).await;
    let id = job["job_id"].as_str().unwrap();
    let response = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=5000"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    let (_, batches) =
        goose_io::arrow_ipc::decode_batches_from_arrow_ipc(&response.body[..]).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 4096);
    server.stop().await;
}

const JOB_BUCKET: &str = "jobs";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_exchange_write_failures_survive_replay_and_cleanup() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let root = format!("s3://{JOB_BUCKET}");
    let credentials = s3_credentials(addr, &root);
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        default_storage_credentials: credentials.clone(),
        shuffle_mode: goose_exec::ShuffleMode::ObjectStore,
        shuffle_uri: Some(format!("{root}/shuffle")),
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(8)), JobOptions::default())
    .unwrap();
    let paths = (0..4)
        .map(|i| {
            let key = format!("sales/{i}.parquet");
            data.insert(&key, crate::common::sales::encode_sales_parquet(&[i], &[1]));
            format!("{root}/{key}")
        })
        .collect();
    control
        .catalog
        .register_parquet_locations("sales", paths, credentials)
        .unwrap();
    let workers = ["left", "right"].map(|id| crate::common::registered_worker(&control, id, None));
    let server = TestHttpServer::start(control).await;
    let url = server.url();
    let transient = "500 Internal Server Error";
    let manifest = "-00000000.idx";
    for (suffix, status, count, stall, expected) in [
        (".seg", transient, 1, None, "SUCCEEDED"),
        (manifest, transient, 3, None, "FAILED"),
        (manifest, "503 Service Unavailable", 1, None, "FAILED"),
        // Stall the replacement, then a sibling, with the full job deadline still available.
        (manifest, transient, 1, Some(manifest), "FAILED"),
        (
            manifest,
            "507 Insufficient Storage",
            1,
            Some("-00000001.idx"),
            "FAILED",
        ),
    ] {
        let mut faults = vec![(suffix, Some(status)); count];
        if let Some(key) = stall {
            faults.push((key, None));
        }
        let sibling = stall
            .filter(|key| *key != manifest)
            .map(|_| Arc::new(mock_s3::StalledPut::default()));
        *data.sibling.lock() = sibling.clone();
        *data.put_errors.lock() = faults;
        let request = json!({
            "sql": "SELECT id % 2, SUM(amount) FROM sales GROUP BY id % 2 ORDER BY 1",
            "stage_execution_mode": "batch", "wait_ms": 0, "limits": {"timeout_ms": 600000}
        });
        let (_, job) = call(&url, "POST", "/api/v1/jobs", Some(request)).await;
        if let Some(stall) = sibling {
            tokio::time::timeout(Duration::from_secs(15), stall.rejected.wait())
                .await
                .expect("expected rejection after the sibling PUT started");
            tokio::time::timeout(Duration::from_secs(2), stall.cancelled.wait())
                .await
                .expect("terminal rejection must close the sibling PUT");
            assert!(
                !stall
                    .closed_before_rejection
                    .load(std::sync::atomic::Ordering::Acquire),
                "sibling PUT must stay active until rejection begins"
            );
        }
        let job = terminal(&url, job["job_id"].as_str().expect("submitted job")).await;
        assert_eq!(job["state"], expected, "{job}");
        let attempts = job["progress"]["fragment_attempts"].as_array().unwrap();
        let failed: Vec<_> = attempts
            .iter()
            .filter(|a| a["error"].as_str().is_some_and(|s| s.contains(status)))
            .collect();
        assert_eq!(failed.len(), count, "{attempts:?}");
        if expected == "FAILED" {
            let writes = attempts.iter().filter(|a| a["shard"] == 0).count();
            assert_eq!(writes, count + usize::from(stall == Some(manifest)));
        }
        for (i, attempt) in failed.iter().enumerate() {
            let error = attempt["error"].as_str().unwrap();
            assert_eq!(attempt["committed"], false);
            assert!(error.contains(&format!("exchange write rejected {}", count - i - 1)));
            assert_eq!(attempt["replay"], i > 0);
            let time = attempt["failed_at_ms"].as_u64().unwrap();
            assert!(time >= job["submitted_at_ms"].as_u64().unwrap());
            assert!(time <= job["finished_at_ms"].as_u64().unwrap());
        }
        if expected == "SUCCEEDED" {
            let path = format!("/api/v1/jobs/{}/results", job["job_id"].as_str().unwrap());
            let (status, page) = call(&url, "GET", &path, None).await;
            assert_eq!(status, 200, "{page}");
            assert_eq!(job["result"]["total_rows"], 2);
            assert_eq!(page["rows"], json!([[0, 2], [1, 2]]));
            assert!(attempts.iter().any(|a| a["committed"] == true
                && a["replay"] == true
                && a["worker"] != failed[0]["worker"]
                && a["shard"] == failed[0]["shard"]
                && a["stage"] == failed[0]["stage"]));
        } else {
            let error = job["error"].as_str().unwrap();
            assert!(error.contains(&failed.last().unwrap()["failed_at_ms"].to_string()));
            assert!(
                error.contains(status) && error.contains("exchange write rejected 0"),
                "{error}"
            );
        }
        assert!(workers.iter().all(|worker| worker.active_tasks() == 0));
        assert!(data.keys_with_prefix("shuffle/").is_empty());
    }
    server.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

async fn durable_server(addr: std::net::SocketAddr) -> TestHttpServer {
    let root = format!("s3://{JOB_BUCKET}/state");
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                job_store_tier: JobStoreTier::ObjectStore,
                state_credentials: Some(s3_credentials(addr, &root)),
                state_uri: Some(root),
                ..Default::default()
            },
        )
        .unwrap();
    TestHttpServer::start(control).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_results_and_idempotency_survive_restart() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let root = format!("s3://{JOB_BUCKET}/state");
    let first = durable_server(addr).await;
    let body = json!({"sql":"SELECT 42 AS n","idempotency_key":"restart","wait_ms":5000});
    let (_, job) = call(&first.url(), "POST", "/api/v1/jobs", Some(body.clone())).await;
    let id = job["job_id"].as_str().unwrap();
    assert_eq!(job["result_uri"], format!("{root}/results/{id}.parquet"));
    first.stop().await;

    let second = durable_server(addr).await;
    let path = format!("{}/api/v1/jobs/{id}", second.url());
    let old = job["coordinator_id"].as_str().unwrap();
    let headers = [
        ("X-Goose-Coordinator-Id", old),
        ("Accept", "application/json"),
    ];
    let status = http_request("GET", &path, None, &headers).await.unwrap();
    assert_eq!(status.status, 200);
    assert_ne!(status.headers["x-goose-coordinator-id"], old);
    let recovered: Value = serde_json::from_slice(&status.body).unwrap();
    assert_eq!(recovered["job_id"], id);
    assert_eq!(recovered["state"], "SUCCEEDED");
    assert_eq!(recovered["result_uri"], job["result_uri"]);
    let page = http_request("GET", &format!("{path}/results"), None, &headers)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&page.body).unwrap()["rows"],
        json!([[42]])
    );
    assert_eq!(
        http_request("DELETE", &path, None, &headers)
            .await
            .unwrap()
            .status,
        409
    );
    second.stop().await;
    // Retry against an empty cache to exercise the durable key lookup.
    let restarted = durable_server(addr).await;
    let (_, retry) = call(&restarted.url(), "POST", "/api/v1/jobs", Some(body)).await;
    assert_eq!(retry["job_id"], id);
    assert_eq!(data.count_puts_with_prefix("state/jobs/"), 2);
    restarted.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn takeover_recovers_running_jobs_with_and_without_a_key() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    for key in [None, Some("takeover")] {
        let first = TestHttpServer::start(durable_plane(addr, Duration::from_secs(3600))).await;
        let spill = data.pause_next("PUT", "state/results/");
        let body = json!({"sql":"SELECT 42", "idempotency_key":key, "wait_ms":0});
        let (_, job) = call(&first.url(), "POST", "/api/v1/jobs", Some(body.clone())).await;
        let id = job["job_id"].as_str().unwrap();
        let path = format!("/api/v1/jobs/{id}");
        spill.wait().await;
        let (_, running) = call(&first.url(), "GET", &path, None).await;
        assert_eq!(running["state"], "RUNNING");

        let second = durable_server(addr).await;
        let (_, list) = call(&second.url(), "GET", "/api/v1/jobs", None).await;
        assert_eq!(list["listing_scope"], "hot_cache");
        assert_eq!(list["total_count"], 0);
        let (status, failed) = call(&second.url(), "GET", &path, None).await;
        assert_eq!(status, 200, "{failed}");
        assert_eq!(failed["state"], "FAILED");
        assert_eq!(failed["error_code"], "transport");
        assert_eq!(failed["recovered_interrupted"], true);
        assert_eq!(failed["error_detail"]["retryable"], false);
        spill.release.set();
        first.stop().await;
        second.stop().await;

        if key.is_some() {
            let third = durable_server(addr).await;
            let (status, replay) = call(&third.url(), "POST", "/api/v1/jobs", Some(body)).await;
            assert_eq!(status, 200);
            assert_eq!(replay["job_id"], id);
            assert_eq!(replay["state"], "FAILED");
            third.stop().await;
        }
    }
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_failure_allows_a_new_attempt_after_takeover() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data, JOB_BUCKET, None).await;
    let body = json!({"sql":"SELECT 1/0", "idempotency_key":"retry", "wait_ms":5000});
    let first = durable_server(addr).await;
    let (_, failed) = call(&first.url(), "POST", "/api/v1/jobs", Some(body.clone())).await;
    assert_eq!(failed["state"], "FAILED");
    first.stop().await;

    let second = durable_server(addr).await;
    let (_, retry) = call(&second.url(), "POST", "/api/v1/jobs", Some(body)).await;
    assert_eq!(retry["state"], "FAILED");
    assert_ne!(retry["job_id"], failed["job_id"]);
    second.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_initial_put_rejects_keyless_job_before_dispatch() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let server = durable_server(addr).await;
    *data.put_errors.lock() = vec![(".json", Some("403 Forbidden"))];
    let body = json!({"sql":"SELECT 42", "wait_ms":5000});
    let (status, error) = call(&server.url(), "POST", "/api/v1/jobs", Some(body)).await;
    assert!(status >= 400, "{error}");
    let (_, list) = call(&server.url(), "GET", "/api/v1/jobs", None).await;
    assert_eq!(list["total_count"], 0);
    assert!(data.keys_with_prefix("state/jobs/").is_empty());
    assert!(data.keys_with_prefix("state/results/").is_empty());
    server.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_lease_check_io_error_rolls_back_so_same_key_retry_succeeds() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let server = TestHttpServer::start(durable_plane(addr, Duration::from_secs(3600))).await;
    let body = json!({"sql":"SELECT 42", "idempotency_key":"transient-lease", "wait_ms":5000});

    // Fail the post-claim lease verification with a transient storage error (lease not lost).
    let claim = data.pause_next("PUT", "state/idempotency/");
    let submit = tokio::spawn({
        let url = server.url();
        let body = body.clone();
        async move { call(&url, "POST", "/api/v1/jobs", Some(body)).await }
    });
    claim.wait().await;
    *data.head_errors.lock() = vec![("lease.json", "403 Forbidden")];
    claim.release.set();

    let (status, error) = submit.await.unwrap();
    assert!(status >= 400 && status != 409, "{status} {error}");
    assert!(data.keys_with_prefix("state/jobs/").is_empty());
    assert!(data.keys_with_prefix("state/idempotency/").is_empty());
    assert!(data.keys_with_prefix("state/results/").is_empty());

    // Immediate retry with the same idempotency key on the same coordinator must succeed cleanly.
    let (status, job) = call(&server.url(), "POST", "/api/v1/jobs", Some(body)).await;
    assert_eq!(status, 200, "{job}");
    assert_eq!(job["state"], "SUCCEEDED", "{job}");

    // Contrast: if a newer coordinator takes the lease during the slow claim PUT,
    // the superseded coordinator must fence without deleting the persisted objects.
    let takeover_body =
        json!({"sql":"SELECT 99", "idempotency_key":"takeover-mid-claim", "wait_ms":5000});
    let deletes_before = data.delete_requests.load(Ordering::Relaxed);
    let claim = data.pause_next("PUT", "state/idempotency/");
    let submit = tokio::spawn({
        let url = server.url();
        let body = takeover_body.clone();
        async move { call(&url, "POST", "/api/v1/jobs", Some(body)).await }
    });
    claim.wait().await;
    let second = durable_server(addr).await;
    claim.release.set();

    let (status, conflict) = submit.await.unwrap();
    assert_eq!(status, 409, "{conflict}");
    assert_eq!(conflict["error"]["reason"], "cas_conflict", "{conflict}");
    assert_eq!(
        data.delete_requests.load(Ordering::Relaxed),
        deletes_before,
        "lost lease must not delete persisted objects"
    );

    let (status, recovered) =
        call(&second.url(), "POST", "/api/v1/jobs", Some(takeover_body)).await;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(recovered["state"], "FAILED", "{recovered}");
    assert_eq!(recovered["recovered_interrupted"], true, "{recovered}");

    server.stop().await;
    second.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_endpoint_idempotency_conflict_reason_and_interrupted_non_retryable() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let first = TestHttpServer::start(durable_plane(addr, Duration::from_secs(3600))).await;

    // 1. Mismatched payload with the same Idempotency-Key returns 409 with error.reason.
    let body_a = serde_json::to_vec(&json!({"sql":"SELECT 42"})).unwrap();
    let ok = http_request(
        "POST",
        &format!("{}/api/v1/query", first.url()),
        Some(body_a.as_slice()),
        &[
            ("Content-Type", "application/json"),
            ("Idempotency-Key", "query-idem"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));

    let body_b = serde_json::to_vec(&json!({"sql":"SELECT 43"})).unwrap();
    let conflict = http_request(
        "POST",
        &format!("{}/api/v1/query", first.url()),
        Some(body_b.as_slice()),
        &[
            ("Content-Type", "application/json"),
            ("Idempotency-Key", "query-idem"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(conflict.status, 409);
    let conflict_json: Value = serde_json::from_slice(&conflict.body).unwrap();
    assert_eq!(conflict_json["error"]["code"], "conflict");
    assert_eq!(conflict_json["error"]["reason"], "idempotency_mismatch");
    assert_eq!(conflict_json["error"]["retryable"], false);

    // 2. Replaying a recovered_interrupted job via POST /api/v1/query preserves retryable: false.
    let spill = data.pause_next("PUT", "state/results/");
    let initial_body = serde_json::to_vec(&json!({"sql":"SELECT 42", "wait_ms": 0})).unwrap();
    let accepted = http_request(
        "POST",
        &format!("{}/api/v1/query", first.url()),
        Some(initial_body.as_slice()),
        &[
            ("Content-Type", "application/json"),
            ("Idempotency-Key", "query-interrupted"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        accepted.status,
        202,
        "{}",
        String::from_utf8_lossy(&accepted.body)
    );
    spill.wait().await;

    let second = durable_server(addr).await;
    spill.release.set();
    first.stop().await;

    let replay_body = serde_json::to_vec(&json!({"sql":"SELECT 42"})).unwrap();
    let replay = http_request(
        "POST",
        &format!("{}/api/v1/query", second.url()),
        Some(replay_body.as_slice()),
        &[
            ("Content-Type", "application/json"),
            ("Idempotency-Key", "query-interrupted"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        replay.status,
        503,
        "{}",
        String::from_utf8_lossy(&replay.body)
    );
    let replay_json: Value = serde_json::from_slice(&replay.body).unwrap();
    assert_eq!(replay_json["error"]["code"], "transport");
    assert_eq!(replay_json["error"]["retryable"], false);
    assert_ne!(
        replay_json["error"]["next_action"], "Retry after a delay.",
        "{replay_json}"
    );

    second.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_and_dangling_claims_replay_the_original_failure() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let first = durable_server(addr).await;
    let body = json!({"sql":"SELECT 42", "idempotency_key":"interrupted", "wait_ms":5000});
    // Snapshot the actual initial record before the conditional claim lands.
    let claim = data.pause_next("PUT", "state/idempotency/");
    let submit = tokio::spawn({
        let url = first.url();
        let body = body.clone();
        async move { call(&url, "POST", "/api/v1/jobs", Some(body)).await }
    });
    claim.wait().await;
    let path = data.keys_with_prefix("state/jobs/").pop().unwrap();
    let mut queued: Value = serde_json::from_slice(&data.objects.read().unwrap()[&path]).unwrap();
    assert_eq!(queued["state"], "QUEUED");
    assert!(queued["payload_hash"].is_string());
    claim.release.set();
    let (status, job) = submit.await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(job["job_id"], queued["job_id"]);
    first.stop().await;

    let key = data.keys_with_prefix("state/idempotency/").pop().unwrap();
    let binding = data.objects.write().unwrap().remove(&key).unwrap();
    // A competing claimant wins between the lookup and conditional write.
    *data.cas_inject_once.write().unwrap() = Some((key.clone(), binding.clone()));
    let loser = durable_server(addr).await;
    assert_eq!(
        call(&loser.url(), "POST", "/api/v1/jobs", Some(body.clone()))
            .await
            .0,
        409
    );
    assert_eq!(
        data.keys_with_prefix("state/jobs/"),
        std::slice::from_ref(&path)
    );
    loser.stop().await;

    queued["coordinator_id"] = json!("coord-dead");
    data.insert(&path, serde_json::to_vec(&queued).unwrap());
    for missing in [false, true] {
        if missing {
            data.objects.write().unwrap().remove(&path);
            data.insert(&key, binding.clone());
        }
        let replacement = durable_server(addr).await;
        let url = replacement.url();
        let mut changed = body.clone();
        changed["sql"] = json!("SELECT 43");
        // A hash mismatch must also release the temporary pending key.
        assert_eq!(
            call(&url, "POST", "/api/v1/jobs", Some(changed)).await.0,
            409
        );
        let (status, retry) = call(&url, "POST", "/api/v1/jobs", Some(body.clone())).await;
        assert_eq!(status, 200, "{retry}");
        assert_eq!(retry["job_id"], queued["job_id"]);
        assert_eq!(retry["state"], "FAILED", "{retry}");
        assert_eq!(retry["recovered_interrupted"], true);
        assert_eq!(
            call(&url, "POST", "/api/v1/jobs", Some(body.clone()))
                .await
                .1["job_id"],
            retry["job_id"]
        );
        let saved: Value = serde_json::from_slice(&data.objects.read().unwrap()[&path]).unwrap();
        assert_eq!(saved["state"], "FAILED");
        assert_eq!(saved["payload_hash"], queued["payload_hash"]);
        assert_eq!(saved["error_code"], "transport");
        if !missing {
            assert_eq!(saved["coordinator_id"], "coord-dead");
        }
        replacement.stop().await;
    }
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_state_requests_do_not_serialize_unrelated_jobs() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let server = durable_server(addr).await;
    let url = server.url();
    let lookup = data.pause_next("GET", "state/idempotency/");
    let submit = tokio::spawn({
        let url = url.clone();
        async move {
            let body = json!({"sql":"SELECT 1", "idempotency_key":"slow", "wait_ms":5000});
            call(&url, "POST", "/api/v1/jobs", Some(body)).await
        }
    });
    lookup.wait().await;
    // Catch the terminal PUT after admission has persisted the initial record.
    let spill = data.pause_next("PUT", "state/results/");
    let (_, running) = tokio::time::timeout(
        Duration::from_secs(5),
        call(
            &url,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 2","wait_ms":0})),
        ),
    )
    .await
    .expect("unrelated submission blocked on key lookup");
    spill.wait().await;
    let publish = data.pause_next("PUT", "state/jobs/");
    spill.release.set();
    publish.wait().await;
    let id = running["job_id"].as_str().unwrap();
    let (_, waiting) = call(&url, "GET", &format!("/api/v1/jobs/{id}?wait_ms=1"), None).await;
    assert_eq!(waiting["state"], "RUNNING");
    let (status, other) = tokio::time::timeout(
        Duration::from_secs(5),
        call(
            &url,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 3","wait_ms":5000})),
        ),
    )
    .await
    .expect("independent job blocked on state I/O");
    assert_eq!(status, 200);
    assert_eq!(other["state"], "SUCCEEDED");
    publish.release.set();
    assert_eq!(terminal(&url, id).await["state"], "SUCCEEDED");
    lookup.release.set();
    assert_eq!(submit.await.unwrap().1["state"], "SUCCEEDED");
    server.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

fn durable_plane(addr: std::net::SocketAddr, lease_check: Duration) -> ControlPlane {
    let root = format!("s3://{JOB_BUCKET}/state");
    ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                job_store_tier: JobStoreTier::ObjectStore,
                state_credentials: Some(s3_credentials(addr, &root)),
                state_uri: Some(root),
                lease_check_interval: lease_check,
                ..Default::default()
            },
        )
        .unwrap()
}

fn lease(data: &mock_s3::MockS3Server) -> Value {
    serde_json::from_slice(&data.objects.read().unwrap()["state/lease.json"]).unwrap()
}

async fn scoped(
    url: &str,
    method: &str,
    path: &str,
    scope: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let body = body.map(|b| serde_json::to_vec(&b).unwrap());
    let r = http_request(
        method,
        &format!("{url}{path}"),
        body.as_deref(),
        &[
            ("X-Goose-Coordinator-Id", scope),
            ("Accept", "application/json"),
        ],
    )
    .await
    .unwrap();
    (r.status, serde_json::from_slice(&r.body).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_root_lease_advances_epochs_and_scopes_references() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let first = durable_server(addr).await;
    let created = lease(&data);
    assert_eq!(created["epoch"], 1);
    let state = created["state_id"].as_str().unwrap().to_owned();
    let (_, job) = call(
        &first.url(),
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 42 AS n","wait_ms":5000})),
    )
    .await;
    let old = job["job_id"].as_str().unwrap().to_owned();
    assert_eq!(job["state"], "SUCCEEDED");
    assert_eq!(job["state_id"], state.as_str());
    // Epoch 1, sequence 0: the value is 1 << 40 in the usual 26-digit form.
    assert_eq!(old, format!("job_{:0>26}", "100000000"));
    let listed = http_request(
        "GET",
        &format!("{}/api/v1/jobs", first.url()),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(listed.headers["x-goose-state-id"], state);
    first.stop().await;

    let second = durable_server(addr).await;
    let restarted = lease(&data);
    assert_eq!(restarted["epoch"], 2);
    assert_eq!(restarted["state_id"], state.as_str());
    assert_ne!(restarted["holder"], created["holder"]);
    // The state ID stays a valid scope after the coordinator that issued the job is gone.
    let (status, recovered) = scoped(
        &second.url(),
        "GET",
        &format!("/api/v1/jobs/{old}"),
        &state,
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(recovered["state"], "SUCCEEDED");
    let (status, derived) = scoped(
        &second.url(),
        "POST",
        "/api/v1/jobs",
        &state,
        Some(json!({"sql":"SELECT n + 1 AS n FROM prior","inputs":{"prior":old},"wait_ms":5000})),
    )
    .await;
    assert_eq!(status, 200, "{derived}");
    assert_eq!(derived["state"], "SUCCEEDED");
    let new = derived["job_id"].as_str().unwrap();
    assert!(new > old.as_str(), "{new} must sort after {old}");
    let (status, error) = scoped(
        &second.url(),
        "POST",
        "/api/v1/jobs",
        "other-state",
        Some(json!({"sql":"SELECT 1 FROM prior","inputs":{"prior":old}})),
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(error["error"]["code"], "conflict");
    assert_eq!(error["error"]["reason"], "state_id_mismatch");
    second.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn earlier_epoch_unfinished_jobs_fail_on_first_read() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let first = durable_server(addr).await;
    let (_, job) = call(
        &first.url(),
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 1","idempotency_key":"stale","wait_ms":5000})),
    )
    .await;
    let id = job["job_id"].as_str().unwrap().to_owned();
    first.stop().await;

    let second = durable_server(addr).await;
    let listed = http_request(
        "GET",
        &format!("{}/api/v1/jobs", second.url()),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    // Attribute the stale record to the live coordinator: only the epoch in the
    // job ID can show that an earlier coordinator left it unfinished.
    let path = format!("state/jobs/{id}.json");
    let mut running: Value = serde_json::from_slice(&data.objects.read().unwrap()[&path]).unwrap();
    running["state"] = json!("RUNNING");
    running["finished_at_ms"] = Value::Null;
    running["result_uri"] = Value::Null;
    running["coordinator_id"] = json!(listed.headers["x-goose-coordinator-id"]);
    data.insert(&path, serde_json::to_vec(&running).unwrap());
    let (status, failed) = call(&second.url(), "GET", &format!("/api/v1/jobs/{id}"), None).await;
    assert_eq!(status, 200);
    assert_eq!(failed["state"], "FAILED");
    assert_eq!(failed["error_code"], "transport");
    let mut saved: Value = serde_json::from_slice(&data.objects.read().unwrap()[&path]).unwrap();
    assert_eq!(saved["state"], "FAILED");
    assert_eq!(saved["recovered_interrupted"], true);
    second.stop().await;

    // A replacement must also recognize recoveries persisted before the flag existed.
    saved
        .as_object_mut()
        .unwrap()
        .remove("recovered_interrupted");
    data.insert(&path, serde_json::to_vec(&saved).unwrap());
    let third = durable_server(addr).await;
    let body = json!({"sql":"SELECT 1","idempotency_key":"stale","wait_ms":5000});
    let (_, retry) = call(&third.url(), "POST", "/api/v1/jobs", Some(body)).await;
    assert_eq!(retry["job_id"], id);
    assert_eq!(retry["recovered_interrupted"], true);
    third.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_coordinator_stops_state_writes() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    // A long poll interval leaves detection to the check before each write.
    let old = durable_plane(addr, Duration::from_secs(3600));
    let old_jobs = old.jobs.clone();
    let old = TestHttpServer::start(old).await;
    let new = durable_server(addr).await;
    assert_eq!(lease(&data)["epoch"], 2);
    let puts = data.count_puts_with_prefix("state/");
    let (status, _) = call(
        &old.url(),
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 1","idempotency_key":"fenced","wait_ms":5000})),
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(data.count_puts_with_prefix("state/"), puts);
    tokio::time::timeout(Duration::from_secs(5), old_jobs.lease_lost())
        .await
        .expect("replaced coordinator did not report the lost lease");
    // Once lost, submissions are refused before any work starts.
    assert_eq!(
        call(
            &old.url(),
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 2"}))
        )
        .await
        .0,
        409
    );
    let (status, job) = call(
        &new.url(),
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 1","idempotency_key":"fenced","wait_ms":5000})),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(job["state"], "SUCCEEDED");
    old.stop().await;
    new.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_coordinator_rejects_keyless_submission_before_dispatch() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let old = durable_plane(addr, Duration::from_secs(3600));
    let old_http = TestHttpServer::start(old).await;
    let new = durable_server(addr).await;
    assert_eq!(lease(&data)["epoch"], 2);
    let writes = data.count_puts_with_prefix("state/");
    // A keyless submission has no persisted claim, so the lease check in create()
    // is what stops the replaced coordinator before any query work or result write.
    let (status, body) = call(
        &old_http.url(),
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 42 AS n","result_mode":"spill_parquet"})),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["reason"], "cas_conflict");
    assert_eq!(data.count_puts_with_prefix("state/"), writes);
    assert!(data.keys_with_prefix("state/results/").is_empty());
    assert!(data.keys_with_prefix("state/jobs/").is_empty());
    old_http.stop().await;
    new.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_lease_blocks_result_spill_and_remote_cleanup() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let old = durable_plane(addr, Duration::from_secs(3600));
    let new = durable_server(addr).await;
    let results = old.jobs.results_for_test();
    let id = "job_00000000000000000000000000";
    let object = format!("state/results/{id}.parquet");
    // The replacement owns this object now; the lost coordinator must neither
    // overwrite it with a spill nor delete it during publication rollback.
    data.insert(&object, b"owned-by-replacement".to_vec());
    let err = results
        .writer(id, &Schema::new(Vec::new()), true)
        .finish(results)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::CasConflict, "{err}");
    assert_eq!(
        data.objects.read().unwrap()[&object],
        b"owned-by-replacement"
    );
    results.discard(id);
    assert_eq!(
        data.objects.read().unwrap()[&object],
        b"owned-by-replacement"
    );
    drop(old);
    new.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_coordinator_notices_replacement() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let old = durable_plane(addr, Duration::from_millis(20));
    let old_jobs = old.jobs.clone();
    let new = durable_server(addr).await;
    tokio::time::timeout(Duration::from_secs(5), old_jobs.lease_lost())
        .await
        .expect("idle coordinator did not notice its replacement");
    drop(old);
    new.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lease_start_retries_races_and_refuses_exhausted_epochs() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    // Another coordinator creates the lease between our read and conditional create.
    let competing = json!({"state_id":"s-race","epoch":5,"holder":"other","updated_at_ms":0});
    *data.cas_inject_once.write().unwrap() = Some((
        "state/lease.json".into(),
        serde_json::to_vec(&competing).unwrap(),
    ));
    let plane = durable_plane(addr, Duration::from_secs(3600));
    assert_eq!(plane.jobs.state_id(), Some("s-race"));
    assert_eq!(lease(&data)["epoch"], 6);
    drop(plane);

    let last =
        json!({"state_id":"s-race","epoch":(1u64 << 24) - 1,"holder":"other","updated_at_ms":0});
    data.insert("state/lease.json", serde_json::to_vec(&last).unwrap());
    let root = format!("s3://{JOB_BUCKET}/state");
    let refused = ControlPlane::new(Default::default()).with_job_store(
        Arc::new(MemoryJobStore::new(8)),
        JobOptions {
            job_store_tier: JobStoreTier::ObjectStore,
            state_credentials: Some(s3_credentials(addr, &root)),
            state_uri: Some(root),
            ..Default::default()
        },
    );
    let Err(error) = refused else {
        panic!("an exhausted lease must refuse to start");
    };
    assert!(error.to_string().contains("no successor"), "{error}");
    assert_eq!(lease(&data), last);
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test]
async fn sql_cannot_access_internal_storage_or_write_to_read_only_prefixes() {
    let dir = tempfile::tempdir().unwrap();
    let scratch = dir.path().join("scratch");
    let notes = dir.path().join("notes");
    let history = dir.path().join("history");
    let c = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        allow_local_paths: true,
        shuffle_uri: Some("s3://bucket/shuffle/".into()),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(8)),
        JobOptions {
            scratch_dir: Some(scratch.clone()),
            history_dir: Some(history.clone()),
            notebooks_dir: Some(notes.clone()),
            state_uri: Some("s3://bucket/state".into()),
            ..Default::default()
        },
    )
    .unwrap();
    c.reload_workspace(
        None,
        Some(&crate::common::workspace(
            r#"[catalogs.locked]
type="directory"
uri="s3://bucket/ro/"
read_only=true"#,
        )),
    )
    .unwrap();
    let server = crate::common::TestHttpServer::start(c).await;
    for root in [
        "s3://bucket/ro/sub".to_string(),
        "s3://bucket/shuffle".into(),
        "s3://bucket/state".into(),
        format!("file://{}", scratch.display()),
        history.display().to_string(),
        notes.display().to_string(),
    ] {
        let mut statements = vec![
            format!("COPY (SELECT 1 AS id) TO '{root}/out.parquet'"),
            format!("CREATE TABLE t USING ICEBERG LOCATION '{root}/t' AS SELECT 1 AS id"),
        ];
        if !root.contains("/ro/") {
            statements.push(format!("SELECT * FROM '{root}/secret.parquet'"));
            statements.push(format!(
                "SELECT * FROM read_parquet('{root}/secret.parquet')"
            ));
        }
        for sql in statements {
            let (status, response) = call(
                &server.url(),
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":sql})),
            )
            .await;
            assert_eq!(status, 403, "{sql} {response}");
            assert_eq!(response["error"]["code"], "access_denied");
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn query_returns_compact_rows_and_optional_diagnostics() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let post = |body| call(&base, "POST", "/api/v1/query", Some(body));
    let sql = "SELECT CAST(42 AS BIGINT) AS answer";
    let (status, result) =
        post(json!({"sql":"SELECT CAST($n AS BIGINT) AS answer", "params":{"n":42}})).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["state"], "SUCCEEDED");
    assert_eq!(result["columns"], json!(["answer"]));
    assert_eq!(result["types"], json!(["BIGINT"]));
    assert_eq!(result["rows"], json!([[42]]));
    assert_eq!(result["stats"]["total_rows"], 1);
    for key in ["elapsed_ms", "rows_scanned", "bytes_scanned"] {
        assert!(result["stats"][key].is_number());
    }
    assert_eq!(result["truncated"], false);
    for key in ["plan", "profile", "next", "sql", "physical_plan"] {
        assert!(result.get(key).is_none());
    }
    let (status, full) = post(json!({"sql":sql,"include":["plan","profile"]})).await;
    assert_eq!(status, 200, "{full}");
    assert!(full["plan"].is_string());
    assert!(full["profile"].is_object());
    server.stop().await;
}

#[tokio::test]
async fn dry_run_binds_parameters_without_reading_rows_or_submitting_a_job() {
    let control = ControlPlane::new(Default::default());
    let source = register_paced_source(&control);
    let server = TestHttpServer::start(control.clone()).await;
    let base = server.url();
    let body = json!({
        "sql": "SELECT n AS answer FROM paced WHERE n = $value",
        "params": {"value": 7}, "dry_run": true, "wait_ms": 0
    });
    let (status, page) = call(&base, "POST", "/api/v1/query", Some(body)).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["dry_run"], true);
    assert_eq!(page["read_only"], true);
    assert_eq!(page["schema"], json!([{"name":"answer","type":"BIGINT"}]));
    assert!(page["plan_summary"].as_str().unwrap().contains("paced"));
    assert!(page["estimated_scan_bytes"].as_u64().unwrap() > 0);
    assert!(page.get("job_id").is_none() && page.get("rows").is_none());
    let limited = json!({"sql":"SELECT n FROM paced","dry_run":true,"limits":{"max_scan_bytes":0}});
    let (status, error) = call(&base, "POST", "/api/v1/query", Some(limited)).await;
    assert_eq!(status, 429, "{error}");
    assert_eq!(error["error"]["code"], "quota_exceeded", "{error}");
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);
    assert!(control.jobs.store.list(None, 1).is_empty());
    server.stop().await;
}

#[tokio::test]
async fn dry_run_reports_compact_errors_without_executing_discovery() {
    let control = ControlPlane::new(Default::default());
    let server = TestHttpServer::start(control.clone()).await;
    let long_multibyte = format!("SELECT \"{}\" FROM (SELECT 1 AS n) t", "鹅\"\\".repeat(400));
    for sql in [
        "SELETC 1",
        "SELECT missing FROM (SELECT 1 AS n) t",
        "SELECT $missing",
        "PIVOT (VALUES ('blue', 1)) t(k,v) ON k USING SUM(v)",
        long_multibyte.as_str(),
    ] {
        let body = serde_json::to_vec(&json!({"sql":sql,"dry_run":true})).unwrap();
        let raw = http_request(
            "POST",
            &format!("{}/api/v1/query", server.url()),
            Some(body.as_slice()),
            &[("Content-Type", "application/json")],
        )
        .await
        .unwrap();
        assert_eq!(raw.status, 400, "{sql}");
        assert!(
            raw.body.len() < 1024,
            "raw error body {} bytes >= 1024",
            raw.body.len()
        );
        let text = std::str::from_utf8(&raw.body).expect("valid UTF-8 error body");
        let page: Value = serde_json::from_str(text).expect("valid JSON error body");
        assert_eq!(page["error"]["code"], "invalid_sql");
    }
    assert!(control.jobs.store.list(None, 1).is_empty());
    server.stop().await;
}

#[tokio::test]
async fn dry_run_plans_dependent_writes_in_a_private_catalog() {
    let root = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        warehouse_dir: Some(root.path().to_owned()),
        allowed_local_roots: vec![root.path().to_owned()],
        ..Default::default()
    });
    let server = TestHttpServer::start(control.clone()).await;
    let sql = "CREATE TABLE pending (n BIGINT); INSERT INTO pending VALUES (1), (2), (3)";
    for (suffix, expected) in [("", 200), ("; SELECT missing FROM pending", 400)] {
        let body = json!({"sql":format!("{sql}{suffix}"),"dry_run":true});
        let (status, page) = call(&server.url(), "POST", "/api/v1/query", Some(body)).await;
        assert_eq!(status, expected, "{page}");
        if status == 200 {
            assert_eq!(page["read_only"], false);
            assert_eq!(page["schema"][0]["name"], "rows_written");
            assert_eq!(page["estimated_rows"], 1);
        }
        assert!(control.catalog.get_table("pending").is_none());
        assert!(root.path().read_dir().unwrap().next().is_none());
        assert!(control.jobs.store.list(None, 1).is_empty());
    }
    // Dependent CTAS -> SELECT and DROP -> SELECT dry-runs leave catalog & filesystem untouched.
    let (status, ctas_page) = call(
        &server.url(),
        "POST",
        "/api/v1/query",
        Some(json!({"sql":"CREATE TABLE ctas_t AS SELECT 42 AS n; SELECT n FROM ctas_t","dry_run":true})),
    )
    .await;
    assert_eq!(status, 200, "{ctas_page}");
    assert_eq!(ctas_page["read_only"], false);
    assert_eq!(ctas_page["schema"][0]["name"], "n");
    assert!(control.catalog.get_table("ctas_t").is_none());
    assert!(root.path().read_dir().unwrap().next().is_none());

    let (status, drop_page) = call(
        &server.url(),
        "POST",
        "/api/v1/query",
        Some(json!({"sql":"CREATE TABLE tmp_drop (n BIGINT); DROP TABLE tmp_drop; SELECT * FROM tmp_drop","dry_run":true})),
    )
    .await;
    assert_eq!(status, 404, "{drop_page}");
    assert_eq!(drop_page["error"]["code"], "table_not_found");
    assert!(control.catalog.get_table("tmp_drop").is_none());
    assert!(root.path().read_dir().unwrap().next().is_none());
    assert!(control.jobs.store.list(None, 1).is_empty());
    server.stop().await;
}

#[tokio::test]
async fn blind_agent_completes_discovery_and_query_in_three_requests() {
    let dir = tempfile::tempdir().unwrap();
    let (control, _) = plane(dir.path());
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = rows_from_columns(
        &schema,
        &[&[ScalarValue::Int64(10), ScalarValue::Int64(32)]],
    );
    control.catalog.register_custom_table(
        "fast_items",
        Arc::new(MemoryTableSource::new("fast_items", schema, vec![batch])),
    );
    let server = TestHttpServer::start(control.clone()).await;
    let base = server.url();

    // Request 1: discover manifest from root /api/v1 without any prior endpoint knowledge.
    let (status, manifest) = call(&base, "GET", "/api/v1", None).await;
    assert_eq!(status, 200, "{manifest}");
    assert_eq!(manifest["service"], "GooseDB");
    assert_eq!(manifest["dry_run"], true);
    let tables_ep = manifest["endpoints"]["tables"].as_str().unwrap();
    let query_ep = manifest["endpoints"]["query"].as_str().unwrap();
    let (tables_method, tables_path) = tables_ep.split_once(' ').unwrap();
    let (query_method, query_path) = query_ep.split_once(' ').unwrap();

    // Request 2: discover available tables via the advertised endpoint.
    let (status, tables) = call(&base, tables_method, tables_path, None).await;
    assert_eq!(status, 200, "{tables}");
    let listed = tables["tables"].as_array().unwrap();
    assert!(
        listed.iter().any(|t| t["name"] == "fast_items"),
        "expected 'fast_items' in discovery response: {tables}"
    );

    // Request 3: query the discovered table directly via the advertised query endpoint.
    let (status, result) = call(
        &base,
        query_method,
        query_path,
        Some(json!({"sql":"SELECT SUM(n) AS total FROM fast_items","max_rows":10})),
    )
    .await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["columns"], json!(["total"]));
    assert_eq!(result["rows"], json!([[42]]));
    server.stop().await;
}

#[tokio::test]
async fn dry_run_checks_server_and_caller_permissions() {
    for read_only in [true, false] {
        let mut principal = Principal::operator();
        if !read_only {
            principal.scopes = ["query:read".to_string()].into();
        }
        let mut tokens = StaticTokens::default();
        tokens.add("test-only", principal).unwrap();
        let options = JobOptions {
            read_only,
            authenticator: Some(Authenticator::Static(tokens)),
            ..Default::default()
        };
        let control = ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(8)), options)
            .unwrap();
        let server = TestHttpServer::start(control.clone()).await;
        for body in [
            json!({"sql":"SELECT 1; CREATE TABLE blocked (n BIGINT)","dry_run":true}),
            json!({"sql":"SELECT 1","workspace":{"defaults":{"stage_execution_mode":"batch"}},"dry_run":true}),
        ] {
            let (status, page) = call(&server.url(), "POST", "/api/v1/query", Some(body)).await;
            assert_eq!(status, 403, "{page}");
            assert_eq!(page["error"]["code"], "access_denied");
            assert!(page.to_string().len() < 1024);
        }
        assert!(control.jobs.store.list(None, 1).is_empty());
        server.stop().await;
    }
}

#[tokio::test]
async fn query_links_walk_every_row_and_stop() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let body = json!({"sql":"SELECT i FROM range(0, 7) t(i) ORDER BY i","max_rows":2});
    let (status, mut page) = call(&base, "POST", "/api/v1/query", Some(body)).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["rows"], json!([[0], [1]]));
    assert_eq!(page["truncated"], true);
    let id = page["job_id"].as_str().unwrap().to_owned();
    for offset in [2, 4, 6] {
        let next = &page["next"];
        assert_eq!(next["method"], "GET");
        let path = format!("/api/v1/jobs/{id}/results?offset={offset}&limit=2");
        assert_eq!(next["url"], path);
        let headers = next["headers"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str().unwrap()))
            .collect::<Vec<_>>();
        let response = http_request("GET", &format!("{base}{path}"), None, &headers)
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(
            next["headers"]["X-Goose-Coordinator-Id"],
            response.headers["x-goose-coordinator-id"]
        );
        page = serde_json::from_slice(&response.body).unwrap();
        let expected: Vec<_> = (offset..(offset + 2).min(7)).map(|n| [n]).collect();
        assert_eq!(page["rows"], json!(expected));
        assert_eq!(page["chunk_count"], 1);
        assert_eq!(page["has_more"], offset < 6);
        assert_eq!(
            page["next_offset"],
            json!((offset < 6).then_some(offset + 2))
        );
    }
    assert!(page.get("next").is_none());
    server.stop().await;
}

#[tokio::test]
async fn query_reports_submission_and_execution_errors() {
    let control = ControlPlane::new(Default::default());
    let server = TestHttpServer::start(control.clone()).await;
    let base = server.url();
    let post = |body| call(&base, "POST", "/api/v1/query", Some(body));
    let sql = "SELECT latncy_ms FROM (SELECT 1 AS latency_ms) t";
    let (status, body) = post(json!({"sql":sql})).await;
    assert_eq!(status, 400, "{body}");
    let error = &body["error"];
    assert_eq!(error["code"], "invalid_sql");
    assert!(error["message"].as_str().unwrap().contains("latncy_ms"));
    assert!(
        error["suggestions"][0]
            .as_str()
            .unwrap()
            .ends_with("latency_ms")
    );
    assert_eq!(error["retryable"], false);
    assert!(error["next_action"].is_string());
    assert!(!body.to_string().contains(".rs:"));
    assert!(body.to_string().len() < 1024);
    let (status, body) = post(json!({"sql":"SELETC 1"})).await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["location"], json!({"start":0,"end":6}));
    let (status, body) = post(json!({"sql":"SELECT 1","include":["other"]})).await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["code"], "invalid_request");
    control.begin_drain();
    let (status, body) = post(json!({"sql":"SELECT 1"})).await;
    assert_eq!(status, 503);
    assert_eq!(body["error"]["retryable"], true);
    server.stop().await;
}

#[tokio::test]
async fn query_poll_links_lead_to_results() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let body = json!({"sql":"SELECT i FROM range(0, 3) t(i) ORDER BY i","wait_ms":0,"max_rows":2});
    let (status, reply) = call(&base, "POST", "/api/v1/query", Some(body)).await;
    assert_eq!(status, 202);
    assert_eq!(reply["state"], "QUEUED");
    let id = reply["job_id"].as_str().unwrap();
    let poll = reply["next"]["url"].as_str().unwrap();
    assert_eq!(poll, format!("/api/v1/jobs/{id}?limit=2"));
    assert_eq!(reply["next"]["wait_ms"], 1000);
    terminal(&base, id).await;
    let (_, job) = call(&base, "GET", poll, None).await;
    let url = job["next"]["url"].as_str().unwrap();
    assert_eq!(url, format!("/api/v1/jobs/{id}/results?offset=0&limit=2"));
    let (status, results) = call(&base, "GET", url, None).await;
    assert_eq!(status, 200);
    assert_eq!(results["rows"], json!([[0], [1]]));
    assert_eq!(results["next_offset"], 2);
    server.stop().await;
}

#[tokio::test]
async fn query_manifest_negotiates_with_the_console() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let (status, manifest) = call(&base, "GET", "/api/v1", None).await;
    assert_eq!(status, 200);
    assert_eq!(manifest["service"], "GooseDB");
    assert_eq!(manifest["dry_run"], true);
    assert_eq!(manifest["endpoints"]["query"], "POST /api/v1/query");
    assert_eq!(manifest["limits"]["default_max_rows"], 1000);
    for (accept, json) in [
        ("application/json", true),
        ("text/html;q=0.5, application/json", true),
        ("text/html", false),
        ("application/json, text/html", false),
        ("text/*;q=1, application/json;q=0.5", false),
        ("application/*, text/html;q=0.5", true),
        ("*/*, application/json;q=0.2", false),
        ("text/*, text/html;q=0, application/json;q=0.2", true),
        ("application/*, application/json;q=0, text/*;q=0.5", false),
        ("*/*", false),
    ] {
        let reply = http_request("GET", &format!("{base}/"), None, &[("Accept", accept)])
            .await
            .unwrap();
        assert_eq!(reply.status, 200);
        if json {
            assert_eq!(
                serde_json::from_slice::<Value>(&reply.body).unwrap(),
                manifest
            );
        } else {
            assert!(reply.body == goose_control::http_server::CONSOLE_HTML.as_bytes());
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn query_enforces_job_headers() {
    let dir = tempfile::tempdir().unwrap();
    let (control, _) = plane(dir.path());
    let server = TestHttpServer::start(control).await;
    let base = server.url();
    let url = format!("{base}/api/v1/query");
    let auth = ("Authorization", "Bearer test-only");
    for (headers, expected, code) in [
        (vec![], 401, "auth_required"),
        (
            vec![auth, ("Content-Type", "text/plain")],
            415,
            "invalid_request",
        ),
        (vec![auth, ("X-Goose-Timeout-Ms", "0")], 504, "timeout"),
    ] {
        let reply = http_request("POST", &url, Some(br#"{"sql":"SELECT 1"}"#), &headers)
            .await
            .unwrap();
        assert_eq!(reply.status, expected);
        assert_eq!(
            serde_json::from_slice::<Value>(&reply.body).unwrap()["error"]["code"],
            code
        );
    }
    let reply = http_request(
        "POST",
        &url,
        Some(br#"{"sql":"SELECT 1"}"#),
        &[auth, ("X-Goose-Tenant", "blue")],
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 200);
    let result: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        terminal(&base, result["job_id"].as_str().unwrap()).await["tenant_id"],
        "blue"
    );
    server.stop().await;
}

#[tokio::test]
async fn query_and_discovery_report_allowed_methods() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    for (method, path, allow) in [
        ("GET", "/api/v1/query", "POST"),
        ("POST", "/api/v1", "GET"),
        ("POST", "/", "GET"),
    ] {
        let reply = http_request(method, &format!("{}{path}", server.url()), None, &[])
            .await
            .unwrap();
        assert_eq!(reply.status, 405);
        assert_eq!(reply.headers["allow"], allow);
    }
    server.stop().await;
}

#[tokio::test]
async fn query_wide_rows_resume_at_the_first_omitted_row() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let body =
        json!({"sql":"SELECT i, repeat('界', 200000) AS s FROM range(0, 2) t(i) ORDER BY i"});
    let (status, page) = call(&base, "POST", "/api/v1/query", Some(body)).await;
    assert_eq!(status, 200);
    assert!(page.to_string().len() <= 1 << 20);
    assert_eq!(page["truncated"], true);
    assert_eq!(page["rows"].as_array().unwrap().len(), 1);
    assert_eq!(page["rows"][0][0], 0);
    let (_, rest) = call(&base, "GET", page["next"]["url"].as_str().unwrap(), None).await;
    assert_eq!(rest["rows"][0][0], 1);
    assert_eq!(rest["has_more"], false);
    server.stop().await;
}

#[tokio::test]
async fn filtered_view_query_paginates_via_get_results_and_stops_at_filtered_total() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let body = json!({"sql":"SELECT i FROM range(0, 7) t(i)"});
    let (_, job) = call(&base, "POST", "/api/v1/query", Some(body)).await;
    let upstream_id = job["job_id"].as_str().unwrap();

    // POST /api/v1/jobs/{id}/results is retired.
    let (retired_status, retired_err) = call(
        &base,
        "POST",
        &format!("/api/v1/jobs/{upstream_id}/results"),
        Some(json!({})),
    )
    .await;
    assert_eq!(retired_status, 404, "{retired_err}");

    // Filter + sort over retained `_result` via unified SQL/ScopeQL + GET /results pagination.
    let (status, page) = call(
        &base,
        "POST",
        "/api/v1/query",
        Some(json!({
            "sql": "FROM _result WHERE \"i\" < 3 ORDER BY \"i\" DESC NULLS LAST",
            "inputs": { "_result": upstream_id },
            "max_rows": 2,
        })),
    )
    .await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["stats"]["total_rows"], 3);
    assert_eq!(page["rows"], json!([[2], [1]]));
    assert_eq!(page["truncated"], true);
    let next = &page["next"];
    assert_eq!(next["method"], "GET");
    let next_url = next["url"].as_str().unwrap();
    let (last_status, last) = call(&base, "GET", next_url, None).await;
    assert_eq!(last_status, 200, "{last}");
    assert_eq!(last["rows"], json!([[0]]));
    assert_eq!(last["has_more"], false);
    assert_eq!(last.get("next_offset"), Some(&Value::Null));
    assert!(last.get("next").is_none());
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_timeout_bounds_wait_even_while_a_reader_is_blocked() {
    let control = ControlPlane::new(Default::default());
    let gate = Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
    let reader = gate.clone();
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let source = Arc::new(PacedCountingSource {
        table: MemoryTableSource::new("blocked", schema, vec![batch]),
        reads: 0.into(),
        estimated_bytes: None,
        before_read: Box::new(move || {
            reader
                .1
                .wait_while_for(&mut reader.0.lock(), |open| !*open, Duration::from_secs(10));
        }),
    });
    control
        .catalog
        .register_custom_table("blocked", source.clone());
    let server = TestHttpServer::start(control).await;
    let url = format!("{}/api/v1/query", server.url());
    let body = br#"{"sql":"SELECT n FROM blocked","wait_ms":30000}"#;
    let reply = tokio::time::timeout(
        Duration::from_secs(3),
        http_request("POST", &url, Some(body), &[("X-Goose-Timeout-Ms", "500")]),
    )
    .await;
    *gate.0.lock() = true;
    gate.1.notify_all();
    assert_eq!(reply.unwrap().unwrap().status, 202);
    assert!(source.reads.load(Ordering::Relaxed) > 0);
    server.stop().await;
}

/// A host-installed reader keeps remote workspace tests independent of public services.
#[derive(Debug)]
struct FixtureReader;

impl goose_io::FormatDriver for FixtureReader {
    fn name(&self) -> &str {
        "fixture"
    }
    fn extensions(&self) -> &[&str] {
        &["fixture"]
    }
    fn open_table(
        &self,
        ctx: &goose_io::FormatOpenContext<'_>,
    ) -> exn::Result<Arc<dyn goose_io::TableSource>, goose_io::IoError> {
        assert_eq!(
            ctx.location_policy().local,
            goose_io::LocalPathPolicy::Confined { roots: vec![] }
        );
        assert_eq!(
            ctx.location_policy().http,
            goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
        );
        assert_eq!(ctx.location, "https://data.example/events.fixture");
        assert!(ctx.storage_credentials_wire().is_empty());
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(42)]]);
        Ok(Arc::new(MemoryTableSource::new(
            ctx.name,
            schema,
            vec![batch],
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_query_discovery_and_isolation() {
    let dir = crate::common::test_dir::TestDir::new("workspace-query");
    let (control, _) = plane(dir.path());
    control
        .register_format_driver(Arc::new(FixtureReader))
        .unwrap();
    let server = TestHttpServer::start(control).await;
    let base = server.url();
    let workspace = json!({"version":1,"catalogs":{"demo":{"type":"sample","dataset":"tpch","sf":0.01}},
        "tables":{"events":{"uri":"https://data.example/events.fixture"}},
        "views":{"summary":{"sql":"select * from visible"},"visible":{"sql":"select id from events where id>0"}}
    });
    let envelope = json!({"workspace":workspace});
    for dry in [false, true] {
        let (status, body) = call(
            &base,
            "POST",
            "/api/v1/query",
            Some(json!({"sql":"select id from summary","dry_run":dry,"workspace":workspace})),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        if dry {
            assert_eq!(body["schema"][0]["name"], "id");
            assert_eq!(body["read_only"], true);
        } else {
            assert_eq!(body["rows"], json!([[42]]));
        }
    }
    let encoded_ws: String = workspace
        .to_string()
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    // Non-standard GET body is rejected on discovery endpoints; workspace must be in query params.
    let (body_status, body_err) = call(
        &base,
        "GET",
        "/api/v1/tables/summary",
        Some(envelope.clone()),
    )
    .await;
    assert_eq!(body_status, 400, "{body_err}");
    assert_eq!(body_err["error"]["code"], "invalid_request");
    let (status, listing) = call(
        &base,
        "GET",
        &format!("/api/v1/tables?workspace={encoded_ws}"),
        None,
    )
    .await;
    assert_eq!(status, 200, "{listing}");
    for (name, kind) in [
        ("summary", "view"),
        ("visible", "view"),
        ("events", "custom"),
        ("demo.region", "sample"),
    ] {
        let row = listing["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        assert_eq!(row["kind"], kind);
    }
    let (status, desc) = call(
        &base,
        "GET",
        &format!("/api/v1/tables/summary?workspace={encoded_ws}"),
        None,
    )
    .await;
    assert_eq!(status, 200, "{desc}");
    assert_eq!(desc["kind"], "view");
    assert_eq!(desc["columns"][0]["name"], "id");
    assert_eq!(
        call(&base, "GET", "/api/v1/tables/summary", None).await.0,
        404
    );
    let (status, validated) = call(
        &base,
        "POST",
        "/api/v1/workspaces/validate",
        Some(workspace.clone()),
    )
    .await;
    assert_eq!(status, 200, "{validated}");
    assert_eq!(validated["declarations"], 4);
    assert_eq!(validated["digest"].as_str().unwrap().len(), 64);
    let mut payload =
        json!({"sql":"select id from summary","workspace":workspace,"idempotency_key":"workspace"});
    let (status, job) = call(&base, "POST", "/api/v1/jobs", Some(payload.clone())).await;
    assert_eq!(status, 200, "{job}");
    assert_eq!(job["state"], "SUCCEEDED");
    payload["workspace"]["views"]["summary"]["sql"] = json!("select 2 as id");
    assert_eq!(
        call(&base, "POST", "/api/v1/jobs", Some(payload)).await.0,
        409
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_http_denies_host_authority_and_writes() {
    let dir = crate::common::test_dir::TestDir::new("workspace-denied");
    let (control, _) = plane(dir.path());
    let server = TestHttpServer::start(control).await;
    let base = server.url();
    for workspace in [
        json!({"version":1,"auth":{"a":{"type":"aws_chain"}}}),
        json!({"version":1,"auth":{"a":{"type":"bearer","token":{"file":"private"}}}}),
        json!({"version":1,"auth":{"a":{"type":"bearer","token":{"env":"TOKEN"}}}}),
        json!({"version":1,"tables":{"t":{"uri":"file:///private"}}}),
        json!({"version":1,"tables":{"t":{"uri":"https://127.0.0.1/file.csv"}}}),
        json!({"version":1,"catalogs":{"c":{"type":"directory","uri":dir.path()}}}),
        json!({"version":1,"views":{"v":{"sql":"select * from '/private.csv'"}}}),
        json!({"version":1,"views":{"v":{"sql":r#"select * from "/private.csv""#}}}),
        json!({"version":1,"include":["private"]}),
    ] {
        let (status, body) = call(
            &base,
            "POST",
            "/api/v1/query",
            Some(json!({"workspace":workspace,"sql":"select 1"})),
        )
        .await;
        assert_eq!(status, 403, "{body}");
        assert_eq!(body["error"]["code"], "access_denied");
        let encoded_ws: String = workspace
            .to_string()
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                _ => format!("%{b:02X}"),
            })
            .collect();
        let (status, body) = call(
            &base,
            "GET",
            &format!("/api/v1/tables?workspace={encoded_ws}"),
            None,
        )
        .await;
        assert_eq!(status, 403, "{body}");
        assert_eq!(body["error"]["code"], "access_denied");
    }
    for views in [
        json!({"v": {"sql": "drop table t"}}),
        json!({"v": {"sql": "select * from v"}}),
        json!({"v": {"sql": "SHOW TABLES"}}),
        json!({"v": {"sql": "EXPLAIN SELECT 1"}}),
        json!({"v": {"sql": "DESCRIBE paced"}}),
        json!({"bad.name": {"sql": "SELECT 1"}}),
        json!({"paced": {"sql": "SELECT 1"}}),
        json!({"Base": {"sql": "SELECT 1"}, "base": {"sql": "SELECT 2"}}),
    ] {
        let workspace = json!({"version": 1, "views": views});
        let (status, body) = call(
            &base,
            "POST",
            "/api/v1/query",
            Some(json!({"workspace": workspace, "sql": "select 1", "dry_run": true})),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        let (status, body) = call(
            &base,
            "POST",
            "/api/v1/workspaces/validate",
            Some(workspace),
        )
        .await;
        assert_eq!(status, 400, "{body}");
    }
    let (status, body) = call(
        &base,
        "POST",
        "/api/v1/query",
        Some(json!({
            "workspace": {"version": 1, "defaults": {"read_only": true}},
            "sql": "drop table paced"
        })),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    server.stop().await;
}

#[tokio::test]
async fn workspace_dry_run_rejects_pivot_discovery_without_reads_or_jobs() {
    let control = ControlPlane::new(Default::default());
    let source = register_paced_source(&control);
    let server = TestHttpServer::start(control.clone()).await;
    let base = server.url();
    for sql in [
        "SELECT * FROM paced PIVOT(COUNT(*) FOR n IN (ANY))",
        "WITH p AS (SELECT * FROM paced PIVOT(COUNT(*) FOR n IN (ANY))) SELECT * FROM p",
        "PIVOT paced ON n USING COUNT(*) LIMIT 1",
    ] {
        let workspace = json!({"version":1, "views":{"wide":{"sql":sql}}});
        for (path, body) in [
            ("/api/v1/workspaces/validate", workspace.clone()),
            (
                "/api/v1/query",
                json!({"workspace":workspace,"sql":"SELECT * FROM wide","dry_run":true}),
            ),
        ] {
            let (status, error) = call(&base, "POST", path, Some(body)).await;
            assert_eq!(status, 400, "{sql}: {error}");
            assert!(
                error.to_string().contains("views.wide.sql")
                    && error.to_string().contains("literal PIVOT"),
                "{error}"
            );
        }
    }
    let (status, body) = call(&base, "POST", "/api/v1/query", Some(json!({
        "workspace":{"version":1,"views":{"wide":{"sql":"SELECT * FROM paced PIVOT(COUNT(*) FOR n IN (7))"}}},
        "sql":"SELECT * FROM wide","dry_run":true
    }))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);
    assert!(control.jobs.store.list(None, 1).is_empty());
    server.stop().await;
}

#[tokio::test]
async fn workspace_settings_match_validation_and_query() {
    let control = ControlPlane::new(Default::default());
    let server = TestHttpServer::start(control).await;
    let base = server.url();
    for defaults in [
        json!({"timezone":" \t "}),
        json!({"stage_execution_mode":"invalid"}),
    ] {
        let workspace = json!({"version":1,"defaults":defaults});
        for (path, body) in [
            ("/api/v1/workspaces/validate", workspace.clone()),
            (
                "/api/v1/query",
                json!({"workspace":workspace,"sql":"SELECT 1","dry_run":true}),
            ),
        ] {
            let (status, error) = call(&base, "POST", path, Some(body)).await;
            assert_eq!(status, 400, "{error}");
        }
    }
    let missing = json!({"version":1,"defaults":{"catalog":"missing"}});
    let (status, validation) = call(
        &base,
        "POST",
        "/api/v1/workspaces/validate",
        Some(missing.clone()),
    )
    .await;
    let (dry_status, preview) = call(
        &base,
        "POST",
        "/api/v1/query",
        Some(json!({"workspace":missing,"sql":"SELECT 1","dry_run":true})),
    )
    .await;
    assert_eq!(status, 404, "{validation}");
    assert_eq!(dry_status, status, "{preview}");
    assert_eq!(validation["error"]["code"], "table_not_found");
    assert_eq!(validation["error"]["message"], "Catalog is not mounted");
    assert_eq!(preview["error"]["code"], validation["error"]["code"]);
    assert_eq!(preview["error"]["message"], validation["error"]["message"]);
    for mode in ["batch", "interactive", "auto"] {
        let workspace = json!({"version":1, "defaults":{"stage_execution_mode":mode}});
        let (status, checked) = call(
            &base,
            "POST",
            "/api/v1/workspaces/validate",
            Some(workspace.clone()),
        )
        .await;
        assert_eq!(status, 200, "{checked}");
        assert_eq!(checked["default_stage_execution_mode"], mode);
        let (status, job) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"workspace":workspace,"sql":"SELECT 1"})),
        )
        .await;
        assert_eq!(status, 200, "{job}");
        assert_eq!(job["stage_execution_mode"], mode);
    }
    server.stop().await;
}

#[tokio::test]
async fn notebook_job_tracks_workspace_source_through_two_views() {
    let control = ControlPlane::new(Default::default());
    assert!(control.catalog.list_tables().is_empty());
    control
        .register_format_driver(Arc::new(FixtureReader))
        .unwrap();
    let server = TestHttpServer::start(control).await;
    let workspace = json!({"version":1,
        "tables":{"events":{"uri":"https://data.example/events.fixture"}},
        "views":{"detail":{"sql":"SELECT id FROM events"},"report":{"sql":"SELECT id FROM detail"}}
    });
    for (sql, params) in [
        ("SELECT id FROM report", json!({})),
        ("SELECT id FROM report WHERE id = $id", json!({"id":42})),
    ] {
        let (status, job) = call(
            &server.url(),
            "POST",
            "/api/v1/jobs",
            Some(json!({"workspace":workspace,"sql":sql, "params":params})),
        )
        .await;
        assert_eq!(status, 200, "{job}");
        assert_eq!(job["state"], "SUCCEEDED");
        assert_eq!(job["total_rows"], 1);
        let versions = job["source_versions"].as_array().unwrap();
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0]["table"], "events");
        assert_eq!(
            versions[0]["location"],
            "https://data.example/events.fixture"
        );
        assert_ne!(versions[0]["fingerprint"], "unknown");
    }
    server.stop().await;
}

#[tokio::test]
async fn notebook_tracks_parameterized_prelude_and_ignores_unicode_substrings() {
    let control = ControlPlane::new(Default::default());
    control
        .register_format_driver(Arc::new(FixtureReader))
        .unwrap();
    let server = TestHttpServer::start(control).await;
    let workspace = json!({"version":1,
        "tables":{"数":{"uri":"https://data.example/events.fixture"}},
        "views":{"report":{"sql":"SELECT id FROM \"数\""},
                 "regions":{"sql":"SELECT * FROM sample.tpch.region"}}
    });
    for (sql, params, expected) in [
        ("SELECT 'a数'", json!({}), None),
        ("SELECT '数'", json!({}), None),
        ("SELECT 'region'", json!({}), None),
        (
            "SELECT id FROM report WHERE id = $id; SELECT 1",
            json!({"id":1}),
            Some("数"),
        ),
        ("SHOW TABLES", json!({}), None),
        ("SHOW TABLES -- region", json!({}), None),
        (
            "DESCRIBE sample.tpch.region",
            json!({}),
            Some("sample.tpch.region"),
        ),
        (
            "DESCRIBE sample.tpch.region; SELECT 1",
            json!({}),
            Some("sample.tpch.region"),
        ),
        (
            "SELECT 1; DESCRIBE sample.tpch.region",
            json!({}),
            Some("sample.tpch.region"),
        ),
    ] {
        let (status, job) = call(
            &server.url(),
            "POST",
            "/api/v1/jobs",
            Some(json!({"workspace":workspace,"sql":sql,"params":params})),
        )
        .await;
        assert_eq!(status, 200, "{job}");
        assert_eq!(job["state"], "SUCCEEDED", "{job}");
        let versions = job["source_versions"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        assert_eq!(versions.len(), usize::from(expected.is_some()), "{job}");
        if let Some(name) = expected {
            assert_eq!(versions[0]["table"], name);
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn notebook_describe_records_the_views_physical_sources() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let workspace = json!({"version":1,"views":{
        "report":{"sql":"SELECT * FROM sample.tpch.region"},
        "nested":{"sql":"SELECT * FROM report"}
    }});
    for sql in [
        "DESCRIBE report",
        "DESCRIBE report; SELECT 1",
        "DESCRIBE nested",
    ] {
        let (status, job) = call(
            &server.url(),
            "POST",
            "/api/v1/jobs",
            Some(json!({"workspace":workspace,"sql":sql})),
        )
        .await;
        assert_eq!(status, 200, "{job}");
        assert_eq!(job["state"], "SUCCEEDED", "{job}");
        let versions = job["source_versions"].as_array().unwrap();
        assert_eq!(versions.len(), 1, "{job}");
        assert_eq!(versions[0]["table"], "sample.tpch.region");
        assert!(
            versions[0]["fingerprint"]
                .as_str()
                .unwrap()
                .starts_with("sample:sample.tpch.region:"),
            "{job}"
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn sql_views_managed_origin() {
    let anonymous = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    for path in ["/api/v1/query", "/api/v1/jobs"] {
        for origin in [json!({"managed":"team"}), json!("override")] {
            let (status, page) = call(
                &anonymous.url(),
                "POST",
                path,
                Some(json!({"sql":"SELECT 1","write_origin":origin})),
            )
            .await;
            assert_eq!(status, 403, "{page}");
        }
    }
    assert_eq!(
        call(
            &anonymous.url(),
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 1","write_originn":"override"}))
        )
        .await
        .0,
        400
    );
    anonymous.stop().await;
    for (admin, grant, write) in [
        (false, false, true),
        (false, true, false),
        (false, true, true),
        (true, false, true),
    ] {
        let mut principal = Principal::operator();
        if !admin {
            principal.scopes.remove("cluster:admin");
        }
        if !write {
            principal.scopes.remove("query:write");
        }
        if grant {
            principal.roles.push("managed-writer:team".into());
        }
        let mut tokens = StaticTokens::default();
        tokens.add("test-only", principal).unwrap();
        let options = JobOptions {
            authenticator: Some(Authenticator::Static(tokens)),
            ..Default::default()
        };
        let control = ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(8)), options)
            .unwrap();
        let server = TestHttpServer::start(control).await;
        for (origin, ok) in [
            (json!({"managed":"team"}), admin || grant && write),
            (json!({"managed":"other"}), admin),
            (json!("override"), admin),
        ] {
            let (status, page) = call(
                &server.url(),
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"SELECT 1","write_origin":origin})),
            )
            .await;
            assert_eq!(status, if ok { 200 } else { 403 }, "{page}");
        }
        for owner in [" ".to_string(), "bad\n".to_string(), "x".repeat(129)] {
            let (status, page) = call(
                &server.url(),
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"SELECT 1","write_origin":{"managed":owner}})),
            )
            .await;
            assert_eq!(status, 400, "{page}");
        }
        server.stop().await;
    }
}

#[tokio::test]
async fn failed_key_can_be_rebound_without_losing_history() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let url = server.url();
    let submit = |sql: &str| {
        call(
            &url,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":sql,"idempotency_key":"retry"})),
        )
    };
    let sql = "SELECT 1; SELECT * FROM nonexistent_relation";
    let (_, first) = submit(sql).await;
    let (_, second) = submit(sql).await;
    assert_eq!(first["state"], "FAILED", "{first}");
    assert_eq!(second["state"], "FAILED", "{second}");
    assert_ne!(first["job_id"], second["job_id"]);
    assert_eq!(submit("SELECT 2").await.0, 409);
    let (_, old) = call(
        &url,
        "GET",
        &format!("/api/v1/jobs/{}", first["job_id"].as_str().unwrap()),
        None,
    )
    .await;
    assert_eq!(old["state"], "FAILED", "{old}");
    server.stop().await;
}

#[tokio::test]
async fn stale_insert_guard_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let plane = ControlPlane::new(goose_control::ControlPlaneConfig {
        allowed_local_roots: vec![dir.path().to_owned()],
        ..Default::default()
    });
    let spec = goose_io::workspace::WorkspaceSpec::parse(&format!(
        r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri={}
read_only=false
"#,
        json!(dir.path().join("lake"))
    ))
    .unwrap();
    plane.reload_workspace(None, Some(&spec)).unwrap();
    let server = TestHttpServer::start(plane).await;
    let insert = "INSERT INTO items WITH ('expected_snapshot_id'='0') VALUES (1)";
    for (sql, expected) in [
        ("CREATE TABLE items (id BIGINT) USING ICEBERG", 200),
        (insert, 200),
        (insert, 409),
    ] {
        let (status, page) = call(
            &server.url(),
            "POST",
            "/api/v1/query",
            Some(json!({"sql":sql})),
        )
        .await;
        assert_eq!(status, expected, "{page}");
    }
    server.stop().await;
}

#[tokio::test]
async fn uploads_are_private_and_independent_of_cell_limits() {
    let mut tokens = StaticTokens::default();
    for (key, tenant, subject) in [
        ("test-only", "team", "a"),
        ("other", "team", "b"),
        ("tenant", "other", "a"),
    ] {
        let mut p = Principal::operator();
        p.tenant = tenant.into();
        p.subject = subject.into();
        p.scopes = ["query:read".into(), "query:write".into()].into();
        tokens.add(key, p).unwrap();
    }
    let reader = goose_io::auth::generate_dev_token().unwrap();
    tokens
        .add(
            &reader,
            Principal {
                subject: "a".into(),
                tenant: "team".into(),
                scopes: ["query:read".into()].into(),
                ..Principal::operator()
            },
        )
        .unwrap();
    let opts = JobOptions {
        authenticator: Some(Authenticator::Static(tokens)),
        max_upload_bytes: Some(8),
        max_input_rows: 1,
        max_input_bytes: 1,
        ..Default::default()
    };
    let server = TestHttpServer::start(
        ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(8)), opts)
            .unwrap(),
    )
    .await;
    let base = server.url();
    let post = format!("{base}/api/v1/uploads?format=csv");
    let headers = [("Authorization", "Bearer test-only")];
    assert_eq!(
        http_request("POST", &post, Some(b"id\n1\n2\n3\n"), &headers)
            .await
            .unwrap()
            .status,
        413
    );
    let r = http_request("POST", &post, Some(b"id\n1\n2\n"), &headers)
        .await
        .unwrap();
    assert_eq!(r.status, 201);
    let data: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(data["bytes"], 7);
    let id = data["upload_id"].as_str().unwrap();
    let delete = format!("{base}/api/v1/uploads/{id}");
    let body =
        |sql: &str| json!({"sql":sql,"wait_ms":5000,"inputs":{"raw":format!("upload:{id}")}});
    let query = body("SELECT * FROM raw");
    let path = "/api/v1/jobs";
    for key in ["Bearer other", "Bearer tenant"] {
        let headers = [("Authorization", key)];
        assert_eq!(
            http_request(
                "POST",
                &format!("{base}{path}"),
                Some(query.to_string().as_bytes()),
                &headers
            )
            .await
            .unwrap()
            .status,
            404
        );
        assert_eq!(
            http_request("DELETE", &delete, None, &headers)
                .await
                .unwrap()
                .status,
            404
        );
    }
    // A reader with the same subject can use the input but cannot delete it or write SQL.
    let auth = format!("Bearer {reader}");
    let read_headers = [("Authorization", auth.as_str())];
    assert_eq!(
        http_request("DELETE", &delete, None, &read_headers)
            .await
            .unwrap()
            .status,
        403
    );
    for (request, status) in [
        (body("CREATE TABLE denied AS SELECT * FROM raw"), 403),
        (query.clone(), 200),
    ] {
        assert_eq!(
            http_request(
                "POST",
                &format!("{base}{path}"),
                Some(request.to_string().as_bytes()),
                &read_headers
            )
            .await
            .unwrap()
            .status,
            status
        );
    }
    let (_, job) = call(&base, "POST", path, Some(query.clone())).await;
    assert_eq!(job["total_rows"], 2, "{job}");
    assert_eq!(
        http_request("DELETE", &delete, None, &headers)
            .await
            .unwrap()
            .status,
        204
    );
    assert_eq!(call(&base, "POST", path, Some(query)).await.0, 404);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_uploads_scan_on_workers() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let root = format!("s3://{JOB_BUCKET}/state");
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(8)),
        JobOptions {
            job_store_tier: JobStoreTier::ObjectStore,
            state_credentials: Some(s3_credentials(addr, &root)),
            state_uri: Some(root),
            ..Default::default()
        },
    )
    .unwrap();
    let _workers = ["left", "right"].map(|id| crate::common::registered_worker(&control, id, None));
    let server = TestHttpServer::start(control).await;
    let file = crate::common::sales::encode_sales_parquet(&[1, 2], &[10, 20]);
    let r = http_request(
        "POST",
        &format!("{}/api/v1/uploads?format=parquet", server.url()),
        Some(&file),
        &[],
    )
    .await
    .unwrap();
    let handle: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(r.status, 201, "{handle}");
    let id = handle["upload_id"].as_str().unwrap();
    assert_eq!(
        data.objects.read().unwrap()[&format!("state/uploads/{id}.parquet")],
        file
    );
    let query = json!({"sql":"SELECT sum(amount) FROM raw","inputs":{"raw":format!("upload:{id}")},"wait_ms":5000});
    let (_, job) = call(&server.url(), "POST", "/api/v1/jobs", Some(query)).await;
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    assert_eq!(job["routing_mode"], "DistributedCluster", "{job}");
    server.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_early_validation_stage_error_propagation_and_memory_scratch_sweep() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let scratch = dir.path().join("scratch");
    let uploads_dir = scratch.join("uploads");
    std::fs::create_dir_all(uploads_dir.join("stale_dir")).unwrap();
    std::fs::write(uploads_dir.join("upl_orphan.csv"), b"stale").unwrap();
    std::fs::write(uploads_dir.join("stale_dir/nested.csv"), b"stale").unwrap();
    std::fs::write(scratch.join("keep"), b"keep").unwrap();

    // --scratch-dir combined with --job-store-tier memory must initialize <scratch>/uploads
    // and sweep orphaned files on startup while leaving sibling files untouched.
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                job_store_tier: JobStoreTier::Memory,
                scratch_dir: Some(scratch.clone()),
                max_upload_bytes: Some(512 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(uploads_dir.is_dir());
    assert!(!uploads_dir.join("upl_orphan.csv").exists());
    assert!(!uploads_dir.join("stale_dir").exists());
    assert!(scratch.join("keep").is_file());
    assert!(!scratch.join("results").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&uploads_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }

    let server = TestHttpServer::start(control).await;
    let base = server.url();
    let only_lock_in_uploads = || {
        let mut names: Vec<String> = std::fs::read_dir(&uploads_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names == vec![".owner.lock".to_string()]
    };

    // 1. Oversized Content-Length (413) rejects before touching storage.
    let addr = base.trim_start_matches("http://");
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(
        b"POST /api/v1/uploads?format=csv HTTP/1.1\r\nHost: localhost\r\nContent-Length: 999999\r\n\r\n",
    )
    .await
    .unwrap();
    let mut raw_resp = Vec::new();
    tcp.read_to_end(&mut raw_resp).await.unwrap();
    let resp_text = String::from_utf8_lossy(&raw_resp);
    assert!(resp_text.starts_with("HTTP/1.1 413 "), "{resp_text}");
    assert!(only_lock_in_uploads());

    // 2. Headerless POST (neither Content-Length nor Transfer-Encoding) rejects with 400
    // before touching storage.
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(b"POST /api/v1/uploads?format=csv HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut raw_resp = Vec::new();
    tcp.read_to_end(&mut raw_resp).await.unwrap();
    let resp_text = String::from_utf8_lossy(&raw_resp);
    assert!(resp_text.starts_with("HTTP/1.1 400 "), "{resp_text}");
    assert!(only_lock_in_uploads());

    // 3. Large invalid Arrow IPC payload (> bounded channel capacity) propagates the actual
    // Arrow error from stage_upload instead of masking it as "Incomplete or invalid upload body".
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut bad_arrow_req =
        b"POST /api/v1/uploads?format=arrow HTTP/1.1\r\nHost: localhost\r\nContent-Length: 262144\r\n\r\n"
            .to_vec();
    bad_arrow_req.extend(std::iter::repeat_n(0x11u8, 262_144));
    let _ = tcp.write_all(&bad_arrow_req).await;
    let mut raw_resp = Vec::new();
    let _ = tcp.read_to_end(&mut raw_resp).await;
    let resp_text = String::from_utf8_lossy(&raw_resp);
    let (head, body_str) = resp_text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("expected HTTP response, got: {resp_text}"));
    assert!(head.starts_with("HTTP/1.1 500 "), "{resp_text}");
    let body: Value = serde_json::from_str(body_str).unwrap();
    let msg = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("Invalid Arrow IPC stream"),
        "expected real Arrow IPC error, got: {body}"
    );
    assert!(
        !msg.contains("Incomplete or invalid upload body"),
        "must not mask stage_upload error: {body}"
    );
    assert!(only_lock_in_uploads());

    // 4. Coordinator mismatch on upload returns 409 with reason == "state_id_mismatch".
    let r = http_request(
        "POST",
        &format!("{base}/api/v1/uploads?format=csv"),
        Some(b"id\n1\n"),
        &[("X-Goose-Coordinator-Id", "other-coordinator")],
    )
    .await
    .unwrap();
    let body: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(r.status, 409, "{body}");
    assert_eq!(body["error"]["reason"], "state_id_mismatch", "{body}");

    // 5. Valid upload with --scratch-dir + --job-store-tier memory stages into <scratch>/uploads,
    // is queryable, and cleans up on DELETE.
    let r = http_request(
        "POST",
        &format!("{base}/api/v1/uploads?format=csv"),
        Some(b"id\n10\n20\n"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(r.status, 201);
    let handle: Value = serde_json::from_slice(&r.body).unwrap();
    let id = handle["upload_id"].as_str().unwrap();
    assert!(uploads_dir.join(format!("{id}.csv")).is_file());
    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT sum(id) AS s FROM raw","inputs":{"raw":format!("upload:{id}")},"wait_ms":5000})),
    )
    .await;
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    assert_eq!(job["total_rows"], 1);
    let del = http_request("DELETE", &format!("{base}/api/v1/uploads/{id}"), None, &[])
        .await
        .unwrap();
    assert_eq!(del.status, 204);
    assert!(only_lock_in_uploads());
    server.stop().await;

    // 6. On object-store tier, 413 rejects before issuing any S3 PUT/DELETE requests.
    let s3_data = Arc::new(mock_s3::MockS3Server::default());
    let (s3_addr, s3_shutdown, s3_task) = mock_s3::start(s3_data.clone(), JOB_BUCKET, None).await;
    let root = format!("s3://{JOB_BUCKET}/state");
    let s3_control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(8)),
            JobOptions {
                job_store_tier: JobStoreTier::ObjectStore,
                state_credentials: Some(s3_credentials(s3_addr, &root)),
                state_uri: Some(root),
                max_upload_bytes: Some(8),
                ..Default::default()
            },
        )
        .unwrap();
    let s3_server = TestHttpServer::start(s3_control).await;
    let puts_before = s3_data.put_requests.load(Ordering::Relaxed);
    let deletes_before = s3_data.delete_requests.load(Ordering::Relaxed);
    let r = http_request(
        "POST",
        &format!("{}/api/v1/uploads?format=csv", s3_server.url()),
        Some(b"0123456789"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(r.status, 413);
    assert_eq!(s3_data.put_requests.load(Ordering::Relaxed), puts_before);
    assert_eq!(
        s3_data.delete_requests.load(Ordering::Relaxed),
        deletes_before
    );
    s3_server.stop().await;
    s3_shutdown.request_shutdown();
    s3_task.await.unwrap();
}

async fn pause_terminal_put(
    data: &mock_s3::MockS3Server,
    url: &str,
    body: Value,
) -> (String, Arc<mock_s3::RequestGate>) {
    let spill = data.pause_next("PUT", "state/results/");
    let (_, job) = call(url, "POST", "/api/v1/jobs", Some(body)).await;
    spill.wait().await;
    let publish = data.pause_next("PUT", "state/jobs/");
    spill.release.set();
    publish.wait().await;
    (job["job_id"].as_str().unwrap().into(), publish)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_put_reconciles_result_publication() {
    use Fault::*;
    #[derive(Clone, Copy)]
    enum Fault {
        MissingEtag,
        Unreadable,
        DoubleTransientViaGet,
        DoubleTransientViaRetry,
        PutRejected,
        Winner(JobState),
    }

    for fault in [
        MissingEtag,
        Unreadable,
        DoubleTransientViaGet,
        DoubleTransientViaRetry,
        PutRejected,
        Winner(JobState::Cancelled),
        Winner(JobState::Succeeded),
    ] {
        let data = Arc::new(mock_s3::MockS3Server::default());
        let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
        let control = durable_plane(addr, Duration::from_secs(3600));
        let server = TestHttpServer::start(control.clone()).await;
        let base = server.url();
        let submit_body = json!({
            "sql": "SELECT 42",
            "result_mode": "spill_parquet",
            "idempotency_key": "idem-terminal-cas",
            "wait_ms": 0,
        });
        let (id, put) = pause_terminal_put(&data, &base, submit_body).await;
        let key = format!("state/jobs/{id}.json");
        let result = format!("state/results/{id}.parquet");
        assert!(data.objects.read().unwrap().contains_key(&result));
        match fault {
            Winner(state) => {
                let raw = data.objects.read().unwrap()[&key].clone();
                let mut record: Value = serde_json::from_slice(&raw).unwrap();
                record["state"] = serde_json::to_value(state).unwrap();
                if state == JobState::Succeeded {
                    record["result_uri"] = json!("stream://consumed");
                }
                data.insert(&key, serde_json::to_vec(&record).unwrap());
            }
            PutRejected => {
                data.put_errors
                    .lock()
                    .push((".json", Some("403 Forbidden")));
            }
            DoubleTransientViaGet | DoubleTransientViaRetry => {
                data.put_errors
                    .lock()
                    .push((".json", Some("403 Forbidden")));
                data.head_errors.lock().push((".json", "403 Forbidden"));
            }
            MissingEtag | Unreadable => {
                *data.omit_put_etag.lock() = Some(key.clone());
                if matches!(fault, Unreadable) {
                    data.head_errors.lock().push((".json", "403 Forbidden"));
                }
            }
        }
        put.release.set();
        tokio::time::timeout(Duration::from_secs(10), async {
            while control.jobs.active_job_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("background job did not finish");
        let retry_body = json!({
            "sql": "SELECT 42",
            "result_mode": "spill_parquet",
            "idempotency_key": "idem-terminal-cas",
            "wait_ms": 5000,
        });
        let auth = [("Authorization", "Bearer test-only")];
        match fault {
            Winner(state) => {
                let expected = serde_json::to_value(state).unwrap();
                let (_, job) = call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                assert_eq!(job["state"], expected, "{job}");
                assert_eq!(
                    data.objects.read().unwrap().contains_key(&result),
                    state == JobState::Succeeded
                );
            }
            PutRejected => {
                assert!(data.put_errors.lock().is_empty());
                let (_, job) = call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                assert_eq!(job["state"], "FAILED", "{job}");
                assert!(!data.objects.read().unwrap().contains_key(&result));
            }
            DoubleTransientViaGet | DoubleTransientViaRetry => {
                assert!(data.put_errors.lock().is_empty());
                assert!(data.head_errors.lock().is_empty());
                // While reconciliation failed, the orphan parquet stayed protected.
                assert!(data.objects.read().unwrap().contains_key(&result));
                if matches!(fault, DoubleTransientViaGet) {
                    // Recovery via GET /api/v1/jobs/{id} CAS-fences S3 to Failed and deletes the
                    // orphan parquet.
                    let (status, healed) =
                        call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                    assert_eq!(status, 200, "{healed}");
                    assert_eq!(healed["state"], "FAILED", "{healed}");
                    assert!(!data.objects.read().unwrap().contains_key(&result));
                    // Subsequent GET reads from hot cache without hammering S3 again.
                    data.head_errors.lock().push((".json", "403 Forbidden"));
                    let (status, cached) =
                        call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                    assert_eq!(status, 200, "{cached}");
                    assert_eq!(cached["state"], "FAILED", "{cached}");
                    data.head_errors.lock().clear();
                }
                // Retrying the same idempotency key over HTTP reconciles (if not yet healed),
                // deletes any orphan parquet, and cleanly rebinds to a fresh job.
                let (status, rebound) = call(&base, "POST", "/api/v1/jobs", Some(retry_body)).await;
                assert_eq!(status, 200, "{rebound}");
                let id2 = rebound["job_id"].as_str().unwrap();
                assert_ne!(id2, id);
                assert_eq!(rebound["state"], "SUCCEEDED", "{rebound}");
                assert!(!data.objects.read().unwrap().contains_key(&result));
                let rows =
                    crate::common::job_rows(&format!("{base}/api/v1/jobs"), id2, &auth).await;
                assert_eq!(rows, json!([[42]]));
            }
            MissingEtag | Unreadable => {
                if matches!(fault, Unreadable) {
                    assert!(data.head_errors.lock().is_empty());
                    // Retrying the same idempotency key after S3 recovers replays the
                    // durable Succeeded job instead of re-executing or failing with 409.
                    let (status, replayed) =
                        call(&base, "POST", "/api/v1/jobs", Some(retry_body)).await;
                    assert_eq!(status, 200, "{replayed}");
                    assert_eq!(replayed["job_id"], id, "{replayed}");
                    assert_eq!(replayed["state"], "SUCCEEDED", "{replayed}");
                    let rows =
                        crate::common::job_rows(&format!("{base}/api/v1/jobs"), &id, &auth).await;
                    assert_eq!(rows, json!([[42]]));
                }
                assert!(!data.delete_counts.read().unwrap().contains_key(&result));
                let (_, cancelled) =
                    call(&base, "DELETE", &format!("/api/v1/jobs/{id}"), None).await;
                assert_eq!(cancelled["state"], "SUCCEEDED", "{cancelled}");
                let cold = durable_server(addr).await;
                let (_, saved) =
                    call(&cold.url(), "GET", &format!("/api/v1/jobs/{id}"), None).await;
                assert_eq!(saved["state"], "SUCCEEDED", "{saved}");
                let rows =
                    crate::common::job_rows(&format!("{}/api/v1/jobs", cold.url()), &id, &auth)
                        .await;
                assert_eq!(rows, json!([[42]]));
                cold.stop().await;
            }
        }
        server.stop().await;
        shutdown.request_shutdown();
        task.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn takeover_fences_delayed_terminal_put() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let first = TestHttpServer::start(durable_plane(addr, Duration::from_secs(3600))).await;
    let (id, put) =
        pause_terminal_put(&data, &first.url(), json!({"sql":"SELECT 42","wait_ms":0})).await;
    let second = durable_server(addr).await;
    assert_eq!(
        terminal(&second.url(), &id).await["recovered_interrupted"],
        true
    );
    put.release.set();
    assert_eq!(terminal(&first.url(), &id).await["state"], "FAILED");
    first.stop().await;
    second.stop().await;
    let cold = durable_server(addr).await;
    assert_eq!(
        terminal(&cold.url(), &id).await["recovered_interrupted"],
        true
    );
    cold.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_put_obeys_job_deadline() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let server = durable_server(addr).await;
    let body = json!({"sql":"SELECT 42","wait_ms":0,"limits":{"timeout_ms":1500}});
    let (id, put) = pause_terminal_put(&data, &server.url(), body).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    put.release.set();
    let job = terminal(&server.url(), &id).await;
    assert_eq!(job["error_code"], "timeout", "{job}");
    server.stop().await;
    let cold = durable_server(addr).await;
    assert_eq!(terminal(&cold.url(), &id).await["error_code"], "timeout");
    cold.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_rebind_restores_original_binding() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;
    let hot = TestHttpServer::start(durable_plane(addr, Duration::from_secs(3600))).await;
    let body = json!({"sql":"SELECT 1/0","idempotency_key":"retry","wait_ms":5000});
    let (_, first) = call(&hot.url(), "POST", "/api/v1/jobs", Some(body.clone())).await;
    assert_eq!(first["state"], "FAILED");
    let key = data.keys_with_prefix("state/idempotency/").pop().unwrap();
    let original = data.objects.read().unwrap()[&key].clone();
    let claim = data.pause_next("PUT", "state/idempotency/");
    let url = hot.url();
    let retry = tokio::spawn(async move { call(&url, "POST", "/api/v1/jobs", Some(body)).await });
    claim.wait().await;
    *data.head_errors.lock() = vec![("lease.json", "403 Forbidden")];
    claim.release.set();
    assert!(retry.await.unwrap().0 >= 400);
    assert_eq!(data.objects.read().unwrap()[&key], original);
    let mismatch = json!({"sql":"SELECT 2","idempotency_key":"retry"});
    assert_eq!(
        call(&hot.url(), "POST", "/api/v1/jobs", Some(mismatch.clone()))
            .await
            .0,
        409
    );
    hot.stop().await;
    let cold = durable_server(addr).await;
    assert_eq!(
        call(&cold.url(), "POST", "/api/v1/jobs", Some(mismatch))
            .await
            .0,
        409
    );
    cold.stop().await;
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_coordinator_returns_newer_epoch_live_job_and_marks_lease_lost() {
    let data = Arc::new(mock_s3::MockS3Server::default());
    let (addr, shutdown, task) = mock_s3::start(data.clone(), JOB_BUCKET, None).await;

    // Coordinator A takes epoch 1 with a long lease check interval so it has not
    // yet polled lease.json after Coordinator B takes over.
    let coord_a = durable_plane(addr, Duration::from_secs(3600));
    assert_eq!(lease(&data)["epoch"], 1);

    // Coordinator B takes epoch 2 and creates a live (non-terminal) job with an idempotency key.
    let coord_b = durable_plane(addr, Duration::from_secs(3600));
    assert_eq!(lease(&data)["epoch"], 2);
    let mut req = goose_control::JobRequest::sql("SELECT 42");
    req.idempotency_key = Some("newer-epoch-live-key".into());
    let (live_job, reservation_b) = coord_b
        .jobs
        .reserve_for_test(&coord_b, &req, |_| Ok(()))
        .unwrap();
    assert!(!live_job.state.terminal());

    // Coordinator A must NOT mistake epoch 2 for its own unpublished PUT (returning None/404)
    // and must NOT overwrite Coordinator B's live job with INTERRUPTED.
    let fetched = coord_a
        .jobs
        .store
        .get(&live_job.job_id)
        .expect("stale coordinator must return newer-epoch live job instead of 404");
    assert_eq!(fetched.job_id, live_job.job_id);
    assert!(!fetched.state.terminal());

    let found_by_key = coord_a
        .jobs
        .store
        .find_for_owner(
            &live_job.tenant_id,
            &live_job.owner_subject,
            "newer-epoch-live-key",
        )
        .expect("stale coordinator find_for_owner must return newer-epoch live job");
    assert_eq!(found_by_key.job_id, live_job.job_id);
    assert!(!found_by_key.state.terminal());

    // Seeing an epoch > held.epoch must immediately mark Coordinator A's lease lost.
    tokio::time::timeout(Duration::from_secs(2), coord_a.jobs.lease_lost())
        .await
        .expect("observing a newer-epoch job must mark the old coordinator lease lost");

    // Coordinator B's stored object in S3 must remain untouched (non-terminal).
    let stored: serde_json::Value = {
        let objects = data.objects.read().unwrap();
        serde_json::from_slice(&objects[&format!("state/jobs/{}.json", live_job.job_id)]).unwrap()
    };
    assert_eq!(stored["state"], "QUEUED");

    drop(reservation_b);
    shutdown.request_shutdown();
    task.await.unwrap();
}
