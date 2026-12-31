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

use api::client::*;
use api::repl;
use goose_cli::test_utils as api;
use goose_io::workspace::WorkspaceSpec;
use reqwest::Method;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;

#[tokio::test]
async fn only_successful_job_reads_can_cross_coordinators() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let record = r#"{"job_id":"job_7","state":"SUCCEEDED","coordinator_id":"one"}"#;
        for (prefix, status, body) in [
            ("GET /api/v1/jobs/job_7?", "409 Conflict", "{}"),
            ("GET /api/v1/jobs/job_7?", "200 OK", r#"{"job_id":"job_8"}"#),
            ("GET /api/v1/jobs/job_7?", "200 OK", record),
            ("GET /api/v1/jobs/job_7/results ", "200 OK", "rows"),
            ("GET /api/v1/jobs/job_7/results ", "409 Conflict", "{}"),
            ("DELETE /api/v1/jobs/job_7 ", "200 OK", record),
            ("GET /api/v1/cluster ", "200 OK", "{}"),
            ("POST /api/v1/jobs ", "200 OK", record),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert!(line.starts_with(prefix), "{line}");
            let mut length = 0;
            let mut pinned = false;
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
                pinned |= line
                    .trim()
                    .eq_ignore_ascii_case("x-goose-coordinator-id: one");
            }
            assert!(pinned);
            stream.read_exact(&mut vec![0; length]).await.unwrap();
            let response = format!(
                "HTTP/1.1 {status}\r\nX-Goose-Coordinator-Id: two\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });
    let ctx = goose_ir::GlobalContext::isolated().build();
    let remote = Remote::from_endpoint_and_token(&ctx, &format!("http://{address}"), None).unwrap();
    let reference = JobRef {
        id: "job_7".into(),
        coordinator: Some("one".into()),
    };
    let error = remote.wait(&reference, false).await.unwrap_err();
    assert!(error.to_string().contains("Coordinator changed"));
    let error = remote.wait(&reference, false).await.unwrap_err();
    assert!(error.to_string().contains("Unexpected job ID"));
    assert_eq!(
        remote.wait(&reference, false).await.unwrap()["job_id"],
        "job_7"
    );
    let pin = reference.coordinator.as_deref();
    let rows = remote.fetch_results(&reference, None, pin).await.unwrap();
    assert_eq!(rows.bytes().await.unwrap().as_ref(), b"rows");
    let error = remote
        .fetch_results(&reference, None, pin)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Coordinator changed"));
    for (method, path, body) in [
        (Method::DELETE, "/api/v1/jobs/job_7", None),
        (Method::GET, "/api/v1/cluster", None),
        (
            Method::POST,
            "/api/v1/jobs",
            Some(json!({"inputs":{"prior":"job_7"}})),
        ),
    ] {
        let error = remote
            .call_on(method, path, body.as_ref(), pin)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Coordinator changed"));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn remote_submissions_snapshot_settings_and_rejected_edits_leave_no_trace() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut submissions = Vec::new();
        for _ in 0..6 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut first = String::new();
            stream.read_line(&mut first).await.unwrap();
            let mut size = None;
            loop {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.split_once(':')
                    && key.eq_ignore_ascii_case("content-length")
                {
                    size = Some(value.trim().parse::<usize>().unwrap());
                }
            }
            let mut body = vec![0; size.unwrap()];
            stream.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            let (status, response) =
                if first.starts_with("POST /api/v1/query ") && body["dry_run"] == true {
                    if body["workspace"]["defaults"]["catalog"] == "rejected" {
                        (
                            "400 Bad Request",
                            json!({"error":"catalog rejected by coordinator"}),
                        )
                    } else {
                        (
                            "200 OK",
                            json!({"dry_run":true,"default_stage_execution_mode":"auto"}),
                        )
                    }
                } else {
                    assert!(first.starts_with("POST /api/v1/jobs "));
                    submissions.push(body["workspace"]["defaults"]["catalog"].clone());
                    (
                        "200 OK",
                        json!({"job_id":format!("job_{}", submissions.len())}),
                    )
                };
            let reply = response.to_string();
            let wire = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.get_mut().write_all(wire.as_bytes()).await.unwrap();
        }
        submissions
    });
    let base = WorkspaceSpec::parse(
        r#"
[defaults]
catalog = "first"
[catalogs.first]
type = "sample"
dataset = "tpch"
[catalogs.second]
type = "sample"
dataset = "market"
[catalogs.rejected]
type = "sample"
dataset = "telemetry"
"#,
    )
    .unwrap();
    let ctx = goose_ir::GlobalContext::isolated().build();
    let mut remote = Remote::from_endpoint_and_token(&ctx, &format!("http://{address}"), None)
        .unwrap()
        .with_workspace(base)
        .unwrap();
    let settings =
        repl::ReplSettings::new(&ctx, api::cli::OutputFormat::Table, false, false, false);
    let mut out = Vec::new();
    remote.submit("select 1").await.unwrap();
    assert!(
        remote
            .query_timed("use rejected", &settings, &mut out, None)
            .await
            .is_err()
    );
    remote
        .query_timed(".settings catalog", &settings, &mut out, None)
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8(out.clone()).unwrap(),
        "catalog = \"first\" (Goosefile)\n"
    );
    remote
        .query_timed("use second", &settings, &mut out, None)
        .await
        .unwrap();
    remote.submit("select 2").await.unwrap();
    remote
        .query_timed(".workspace reset", &settings, &mut out, None)
        .await
        .unwrap();
    remote.submit("select 3").await.unwrap();
    assert_eq!(
        server.await.unwrap(),
        vec![json!("first"), json!("second"), json!("first")]
    );
}

#[test]
fn parse_http_error_preserves_long_messages_and_error_detail() {
    let long_msg = format!("Division by zero in expression: {}", "x".repeat(600));
    let payload = serde_json::to_vec(&json!({
        "error": {
            "code": "division_by_zero",
            "message": long_msg,
            "retryable": false,
            "detail": {
                "category": "user",
                "retryable": false,
                "context": {
                    "query_id": "42",
                    "stage_id": 1,
                    "worker_id": "worker-0"
                },
                "causes": [
                    {
                        "code": "division_by_zero",
                        "message": "Division by zero",
                        "location": "crates/goose-vector/src/kernels/arith.rs:445"
                    }
                ],
                "truncated": false
            }
        }
    }))
    .unwrap();

    let err = parse_http_error(
        reqwest::StatusCode::BAD_REQUEST,
        &payload,
        Some("Cannot fetch job results"),
    );
    assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    assert!(
        err.message.len() > 600,
        "error message should not be truncated at 256 chars: len={}",
        err.message.len()
    );
    let detail = err.detail.as_deref().expect("error_detail parsed");
    assert_eq!(detail.category, "user");
    assert!(!detail.retryable);
    assert_eq!(
        detail.context.as_ref().and_then(|c| c.worker_id.as_deref()),
        Some("worker-0")
    );
    let trace = err.format_trace();
    assert!(trace.contains("query=42"));
    assert!(trace.contains("worker=worker-0"));
    assert!(trace.contains("Division by zero"));
    assert!(!trace.contains(".rs:"));

    // Empty body falls back to the caller-supplied fallback message.
    let empty_err = parse_http_error(reqwest::StatusCode::GONE, b"", Some("Job results expired"));
    assert_eq!(empty_err.code, goose_ir::ErrorCode::Expired);
    assert_eq!(empty_err.message, "Job results expired");
}

#[test]
fn catalog_qualified_views_pass_through_and_attach_rejects_regular_files() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("orders.parquet");
    std::fs::write(&parquet, b"PAR1").unwrap();

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let base = WorkspaceSpec::default();
    let mut layers = api::workspace::SessionSettings::default();
    let mut out = Vec::new();

    // Catalog-qualified CREATE VIEW / DROP VIEW and DDL variants must pass through to SQL engine.
    for sql in [
        "CREATE VIEW mart.default.kpi_summary AS SELECT 1 AS n",
        "CREATE VIEW IF NOT EXISTS local_v AS SELECT 1 AS n",
        "CREATE OR REPLACE VIEW local_v AS SELECT 1 AS n",
        "DROP VIEW mart.default.kpi_summary",
        "DROP VIEW IF EXISTS missing_view",
    ] {
        let handled = api::workspace::edit(
            &host,
            sql,
            api::workspace::WorkspaceEditState {
                current: &base,
                baseline: &base,
                layers: &mut layers,
                posture: goose_io::workspace::TrustPosture::TrustedHost,
            },
            &mut out,
            |_| panic!("should not rewrite workspace for '{sql}'"),
        )
        .unwrap();
        assert!(!handled, "expected SQL engine passthrough for '{sql}'");
    }

    // Simple unqualified workspace CREATE VIEW / DROP VIEW still edits workspace.
    let mut updated = None;
    let handled = api::workspace::edit(
        &host,
        "CREATE VIEW v_local AS SELECT 1 AS n",
        api::workspace::WorkspaceEditState {
            current: &base,
            baseline: &base,
            layers: &mut layers,
            posture: goose_io::workspace::TrustPosture::TrustedHost,
        },
        &mut out,
        |spec| {
            updated = Some(spec);
            Ok(())
        },
    )
    .unwrap();
    assert!(handled);
    let with_view = updated.expect("workspace updated with local view");
    assert!(with_view.views.contains_key("v_local"));

    // ATTACH on a single regular file must fail with an actionable hint.
    let attach_sql = format!("ATTACH '{}' AS orders", parquet.display());
    let err = api::workspace::edit(
        &host,
        &attach_sql,
        api::workspace::WorkspaceEditState {
            current: &base,
            baseline: &base,
            layers: &mut layers,
            posture: goose_io::workspace::TrustPosture::TrustedHost,
        },
        &mut out,
        |_| panic!("must not accept single file in ATTACH"),
    )
    .unwrap_err();
    assert!(
        err.message.contains("not a single file") && err.message.contains("CREATE VIEW orders"),
        "unexpected ATTACH error: {}",
        err.message
    );
}

#[test]
fn agent_diagnostic_classifies_workspace_env_and_quota_exceeded() {
    let env_err = api::error::CliError::auth_required(
        "Missing workspace environment variable 'AWS_ACCESS_KEY_ID' for [auth.s3_prod]",
    );
    let env_json: Value =
        serde_json::from_str(&api::diagnostic::format_agent_error(&env_err)).unwrap();
    assert_eq!(env_json["error"]["code"], "auth_required");
    assert!(
        env_json["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("environment variable"),
        "{env_json}"
    );

    let quota_err = api::error::CliError::new(
        goose_ir::ErrorCode::QuotaExceeded,
        "Decompressed scan exceeds max_scan_bytes 4096",
    );
    assert_eq!(
        quota_err.hint().as_deref(),
        Some(
            "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml, adjust SET sandbox_max_scan_bytes, or select a larger --profile."
        )
    );
    let quota_json: Value =
        serde_json::from_str(&api::diagnostic::format_agent_error(&quota_err)).unwrap();
    assert_eq!(quota_json["error"]["code"], "quota_exceeded");
    assert_eq!(
        quota_json["error"]["message"],
        "Decompressed scan exceeds max_scan_bytes 4096"
    );
    assert_eq!(
        quota_json["error"]["hint"],
        "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml, adjust SET sandbox_max_scan_bytes, or select a larger --profile."
    );

    let concurrency_quota = api::error::CliError::new(
        goose_ir::ErrorCode::QuotaExceeded,
        "Tenant concurrency limit exceeded",
    );
    assert!(
        concurrency_quota
            .hint()
            .is_some_and(|h| h.contains("quota"))
    );
}
