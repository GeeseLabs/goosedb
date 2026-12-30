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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::http_protocol::HttpOut;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_protocol::read_http_request;
use goose_control::http_server::HttpControlServer;
use goose_control::http_server::request_timeout_ms_for_test;
use goose_control::http_server::route_request_for_test;
use serde_json::json;
use tokio::net::TcpStream;
fn req(method: &str, path: impl Into<String>) -> ParsedHttpRequest {
    ParsedHttpRequest {
        method: method.into(),
        path: path.into(),
        query: HashMap::new(),
        headers: HashMap::new(),
        body: Vec::new(),
        keep_alive: false,
        http_11: true,
    }
}

async fn test_request(mut req: ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    req.headers.insert("host".into(), "localhost".into());
    req.headers
        .insert("content-type".into(), "application/json".into());
    route_request_for_test(req, ([127, 0, 0, 1], 80).into(), control).await
}

#[tokio::test]
async fn removed_workbench_routes_return_404_for_operators() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(4)),
            goose_control::JobOptions {
                read_only: true,
                auth: Some(goose_control::BearerToken::new("fixture".into()).unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    for (method, path, body) in [
        ("GET", "/api/v1/workspace", json!(null)),
        ("PUT", "/api/v1/workspace", json!({"content": ""})),
        (
            "POST",
            "/api/v1/workspaces/validate",
            json!({"defaults":{"read_only":true}}),
        ),
        ("GET", "/api/v1/local-files", json!(null)),
        ("GET", "/api/v1/notebooks", json!(null)),
        ("POST", "/api/v1/notebooks/check-versions", json!({})),
        (
            "PUT",
            "/api/v1/notebooks/example.goose.sql",
            json!({"content":"SELECT 1"}),
        ),
        ("DELETE", "/api/v1/notebooks/example.goose.sql", json!(null)),
    ] {
        let mut r = req(method, path);
        r.headers
            .insert("authorization".into(), "Bearer fixture".into());
        if !body.is_null() {
            r.body = serde_json::to_vec(&body).unwrap();
        }
        assert_eq!(
            test_request(r, &control).await.status,
            404,
            "{method} {path}"
        );
    }
}

#[tokio::test]
async fn authenticated_requests_check_origin_and_json_media_type() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(4)),
            goose_control::JobOptions {
                auth: Some(goose_control::BearerToken::new("fixture".into()).unwrap()),
                cluster_auth: goose_control::BearerToken::new("worker-fixture".into())
                    .unwrap()
                    .into(),
                ..Default::default()
            },
        )
        .unwrap();
    for (method, path, credential, extra, status) in [
        ("POST", "/api/v1/jobs", "fixture", None, 415),
        ("POST", "/api/v1/cluster/reload", "fixture", None, 409),
        (
            "POST",
            "/api/v1/cluster/reload",
            "fixture",
            Some(("origin", "https://ui.invalid")),
            403,
        ),
        ("PATCH", "/api/v1/workers/test", "fixture", None, 415),
        (
            "PATCH",
            "/api/v1/workers/test",
            "fixture",
            Some(("origin", "https://ui.invalid")),
            403,
        ),
        (
            "DELETE",
            "/api/v1/jobs/1",
            "fixture",
            Some(("origin", "https://ui.invalid")),
            403,
        ),
        (
            "POST",
            "/api/v1/internal/worker/test/drain",
            "worker-fixture",
            Some(("content-type", "text/plain")),
            415,
        ),
        (
            "POST",
            "/api/v1/internal/worker/test/drain",
            "fixture",
            None,
            401,
        ),
    ] {
        let mut headers = HashMap::from([
            ("host".into(), "localhost".into()),
            ("authorization".into(), format!("Bearer {credential}")),
        ]);
        if let Some((key, value)) = extra {
            headers.insert(key.into(), value.into());
        }
        let mut r = req(method, path);
        r.headers = headers;
        assert_eq!(
            route_request_for_test(r, ([127, 0, 0, 1], 80).into(), &control)
                .await
                .status,
            status
        );
    }
}

#[tokio::test]
async fn api_validates_numeric_values() {
    let control = ControlPlane::new(Default::default());
    let mut r = req("POST", "/api/v1/jobs");
    r.headers
        .insert("x-goose-timeout-ms".into(), "invalid".into());
    let reply = test_request(r, &control).await;
    assert_eq!(reply.status, 400);
    let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error["error"]["code"], "invalid_request");
    assert_eq!(error["error"]["retryable"], false);
    assert_eq!(error["error"]["detail"]["category"], "user");
    assert_eq!(error["error"]["detail"]["retryable"], false);

    let mut bad_body = req("POST", "/api/v1/jobs");
    bad_body.body = b"{not-json".to_vec();
    let bad_reply = test_request(bad_body, &control).await;
    assert_eq!(bad_reply.status, 400);
    let bad_json: serde_json::Value = serde_json::from_slice(&bad_reply.body).unwrap();
    assert_eq!(bad_json["error"]["code"], "invalid_request");

    control.begin_drain();
    let mut drain_req = req("POST", "/api/v1/jobs");
    drain_req.body = br#"{"sql":"SELECT 1"}"#.to_vec();
    let drain_reply = test_request(drain_req, &control).await;
    assert_eq!(drain_reply.status, 503);
    let drain_body: serde_json::Value = serde_json::from_slice(&drain_reply.body).unwrap();
    assert_eq!(drain_body["error"]["code"], "transport");
    assert_eq!(drain_body["error"]["retryable"], true);
    assert_eq!(drain_body["error"]["detail"]["retryable"], true);
}

#[tokio::test]
async fn http_error_and_failed_job_emit_redacted_error_detail() {
    let secret_err = ControlError::transport(
        "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
    )
    .with_report(
        goose_ir::ErrorReport::new(
            goose_ir::ErrorCode::Transport,
            "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
        )
        .with_context(goose_ir::ErrorContext {
            query_id: Some("q-7".into()),
            stage_id: Some(2),
            attempt: Some(1),
            worker_id: Some("worker-1".into()),
            operator: Some("ParquetScan".into()),
        }),
    );
    let out = HttpOut::error(&secret_err);
    assert_eq!(out.status, 503);
    let body: serde_json::Value = serde_json::from_slice(&out.body).unwrap();
    assert_eq!(body["error"]["code"], "transport");
    assert_eq!(body["error"]["retryable"], true);
    assert_eq!(body["error"]["detail"]["category"], "transient");
    assert_eq!(body["error"]["detail"]["retryable"], true);
    assert_eq!(body["error"]["detail"]["context"]["worker_id"], "worker-1");
    let serialized = body.to_string();
    assert!(
        !serialized.contains("supersecret") && !serialized.contains("deadbeef"),
        "credentials must be redacted from HTTP error payload: {serialized}"
    );

    let control = ControlPlane::new(Default::default());
    // Async /api/v1/jobs persists error_detail with query_id on the failed JobRecord.
    let mut submit = req("POST", "/api/v1/jobs");
    submit.body = serde_json::to_vec(&json!({ "sql": "SELECT 1 / 0" })).unwrap();
    let reply = test_request(submit, &control).await;
    assert_eq!(reply.status, 200);
    let submitted: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    let job_id = submitted["job_id"].as_str().expect("job_id");
    let mut poll = req("GET", format!("/api/v1/jobs/{job_id}"));
    poll.query.insert("wait_ms".into(), "2000".into());
    let polled = test_request(poll, &control).await;
    assert_eq!(polled.status, 200);
    let record: serde_json::Value = serde_json::from_slice(&polled.body).unwrap();
    assert_eq!(record["state"], "FAILED");
    assert_eq!(record["error_code"], "division_by_zero");
    assert_eq!(record["error_detail"]["category"], "user");
    assert_eq!(record["error_detail"]["retryable"], false);
    assert_eq!(record["error_detail"]["context"]["query_id"], job_id);
}

#[tokio::test]
async fn trusted_headers_bind_job_records_and_live_telemetry() {
    let plain = ControlPlane::new(Default::default());
    let secured = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(64)),
            goose_control::JobOptions {
                auth: Some(goose_control::BearerToken::new("fixture".into()).unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    let request = |path: &str, id: &str, body: serde_json::Value| {
        let mut r = req("POST", path);
        r.headers
            .insert("authorization".into(), "Bearer fixture".into());
        r.headers.insert("x-goose-tenant".into(), id.into());
        r.body = serde_json::to_vec(&body).unwrap();
        r
    };
    let mut retired_tables = request("/api/v1/tables", "acme", json!(null));
    retired_tables.method = "GET".into();
    retired_tables.body.clear();
    assert_eq!(test_request(retired_tables, &secured).await.status, 404);

    let mut timed_out = request(
        "/api/v1/query",
        "acme",
        json!({"sql": "SELECT * FROM system.tables", "ephemeral": true}),
    );
    timed_out
        .headers
        .insert("x-goose-timeout-ms".into(), "0".into());
    let response = test_request(timed_out, &secured).await;
    assert_eq!(response.status, 504);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["error"]["code"],
        "timeout"
    );
    let sql = json!({"sql":"SELECT 1"});
    assert_eq!(
        test_request(request("/api/v1/jobs", "acme", sql.clone()), &plain)
            .await
            .status,
        200
    );
    assert_eq!(
        test_request(request("/api/v1/jobs", "bad name", sql.clone()), &secured)
            .await
            .status,
        400
    );
    let mut weighted = request("/api/v1/jobs", "acme", sql);
    weighted
        .headers
        .insert("x-goose-tenant-weight".into(), "300".into());
    let resp = test_request(weighted, &secured).await;
    assert_eq!(resp.status, 200);
    let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["tenant_id"], "acme");
    assert!(body.get("tenant_weight").is_none());
    let rec = &secured.history.list(1)[0];
    assert_eq!(rec.tenant_id, "acme");
    assert_eq!(rec.tenant_weight, goose_ir::tenant::DEFAULT_TENANT_WEIGHT);
    let metrics = secured.prometheus_metrics();
    assert!(metrics.contains(r#"goose_tenant_queries_total{tenant="acme"} 1"#));
    assert!(metrics.contains(r#"goose_tenant_active_queries{tenant="acme"} 0"#));
    for id in ["acme", "second"] {
        let forged = json!({"sql":"SELECT 19","tenant":{"id":"forged","weight":9900},"tenant_id":"forged","idempotency_key":"same"});
        let resp = test_request(request("/api/v1/jobs", id, forged), &secured).await;
        assert_eq!(resp.status, 400, "{}", String::from_utf8_lossy(&resp.body));
    }
    for id in ["acme", "second"] {
        let body = json!({"sql":"SELECT 19","idempotency_key":"same"});
        let resp = test_request(request("/api/v1/jobs", id, body), &secured).await;
        assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    }
    for id in ["acme", "second"] {
        let record = secured.jobs.store.find_for_tenant(id, "same").unwrap();
        assert_eq!(record.tenant_id.as_str(), id);
        assert_eq!(
            record.tenant_weight,
            goose_ir::tenant::DEFAULT_TENANT_WEIGHT
        );
    }
    let job = secured
        .jobs
        .store
        .find_for_tenant("acme", "same")
        .unwrap()
        .job_id;
    for (method, path) in [
        ("GET", format!("/api/v1/jobs/{job}")),
        ("GET", format!("/api/v1/jobs/{job}/results")),
        ("DELETE", format!("/api/v1/jobs/{job}")),
    ] {
        let mut get = request(&path, "second", json!({}));
        get.method = method.into();
        assert_eq!(test_request(get, &secured).await.status, 404);
    }
    let mut get = request("/api/v1/jobs", "second", json!({}));
    get.method = "GET".into();
    let response = test_request(get, &secured).await;
    assert_eq!(response.status, 200);
    let page: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    let rows = page["jobs"].as_array().unwrap();
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|r| r["tenant_id"] == "second"));
}

#[tokio::test]
async fn duplicate_tenant_headers_are_bad_requests() {
    use tokio::io::AsyncWriteExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut socket, _) = listener.accept().await.unwrap();
    client
        .write_all(
            b"GET /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nX-Goose-Tenant: a\r\nX-Goose-Tenant: b\r\n\r\n",
        )
        .await
        .unwrap();
    let error = read_http_request(&mut socket, &mut Vec::new(), |_, _| false)
        .await
        .err()
        .unwrap();
    assert_eq!(error.http_status(), 400);
    assert!(error.to_string().contains("Duplicate tenant header"));
}

#[test]
fn portal_budget_follows_the_instance_and_its_host() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(64 << 20))
        .build();
    let control = ControlPlane::new(Default::default());
    let original = control.portal_pool_for_test();
    let other = control.clone().with_global_context(host);
    let overlay = other.session_overlay_with_tenant(goose_ir::TenantTag::new("a", 100).unwrap());
    let pool = other.portal_pool_for_test();
    assert!(pool.limit_bytes() <= 64 << 20);
    assert!(Arc::ptr_eq(pool, overlay.portal_pool_for_test()));
    assert!(!Arc::ptr_eq(pool, original));
    let weak = Arc::downgrade(pool);
    drop(other);
    assert!(weak.upgrade().is_some());
    drop(overlay);
    assert!(weak.upgrade().is_none());
}

#[test]
fn utilization_is_live_and_releases_refs_on_errors_and_cancellation() {
    let host = goose_ir::GlobalContext::isolated().build();
    host.set_extension(Arc::new(
        goose_exec::ExecGlobalContext::with_morsel_threads(1),
    ));
    let control = ControlPlane::new(Default::default()).with_global_context(host.clone());
    let _host = host.enter();
    let a = goose_ir::TenantTag::new("a", 100).unwrap();
    let b = goose_ir::TenantTag::new("b", 300).unwrap();
    let active = (
        control.cluster.begin_query_for(a.clone()),
        control.cluster.begin_query_for(b.clone()),
    );
    let rows = goose_control::metrics::tenant_utilizations(&control.cluster);
    assert_eq!(
        rows.iter()
            .map(|r| r.effective_share_pct)
            .collect::<Vec<_>>(),
        [25.0, 75.0]
    );
    drop(active);
    let ctrl = control.clone().with_tenant(a.clone());
    assert!(std::ptr::eq(&*control, &*ctrl));
    assert!(ctrl.execute_sql("SELECT missing_column", None).is_err());
    assert_eq!(
        ctrl.execute_sql_with_cancel(
            "SELECT SUM(generate_series) FROM generate_series(1, 16)",
            None,
            Arc::new(std::sync::atomic::AtomicBool::new(true))
        )
        .unwrap_err()
        .code,
        goose_ir::ErrorCode::Cancelled
    );
    assert!(
        goose_control::metrics::tenant_utilizations(&ctrl.cluster)
            .iter()
            .all(|r| r.active_queries == 0)
    );
    let _ambient = b.enter();
    assert_eq!(control.tenant(), goose_ir::TenantTag::default());
    let default = ctrl.with_tenant(goose_ir::TenantTag::default());
    default.execute_sql("SELECT 1", None).unwrap();
    assert_eq!(default.history.list(1)[0].tenant_id, "default");
}

#[tokio::test]
async fn cors_is_opt_in_and_health_exposes_only_probe_fields() {
    let make_request = |method: &str, origin: &str| {
        let mut r = req(method, "/healthz");
        r.headers.insert("origin".into(), origin.into());
        r
    };
    let default = ControlPlane::new(Default::default());
    let response = test_request(make_request("OPTIONS", "https://ui.example"), &default).await;
    assert_eq!(response.status, 403);
    assert!(response.extra_headers.is_empty());
    let configured = ControlPlane::new(goose_control::ControlPlaneConfig {
        cors_allow_origins: vec!["https://ui.example".into()],
        ..Default::default()
    });
    let response = test_request(
        make_request("OPTIONS", "https://other.example"),
        &configured,
    )
    .await;
    assert_eq!(response.status, 403);
    assert!(response.extra_headers.is_empty());
    let response = test_request(make_request("OPTIONS", "https://ui.example"), &configured).await;
    assert_eq!(response.status, 204);
    assert!(
        response
            .extra_headers
            .contains(&("Vary".into(), "Origin".into()))
    );
    assert!(response.extra_headers.contains(&(
        "Access-Control-Expose-Headers".into(),
        "X-Goose-Coordinator-Id, X-Goose-State-Id, X-Goose-Schema, X-Goose-Schema-Framing, ETag".into()
    )));
    assert!(response.extra_headers.iter().any(|(key, value)| {
        key == "Access-Control-Allow-Methods" && value.split(", ").any(|method| method == "PATCH")
    }));
    assert!(response.extra_headers.iter().any(|(key, value)| {
        key == "Access-Control-Allow-Headers"
            && value.split(", ").any(|name| name == "If-Match")
            && value
                .split(", ")
                .any(|name| name == "X-Goose-Schema-Framing")
    }));
    assert!(response.extra_headers.contains(&(
        "Access-Control-Allow-Origin".into(),
        "https://ui.example".into()
    )));
    let response = test_request(make_request("GET", "https://other.example"), &configured).await;
    let health: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(health, json!({"status":"ok", "draining":false}));
    assert!(response.extra_headers.is_empty());
}

#[tokio::test]
async fn server_ingress_enforces_local_and_http_location_policy() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let csv = dir.join("data.csv");
    std::fs::write(&csv, "x\n1\n").unwrap();
    let path = csv.to_str().unwrap();
    let default = ControlPlane::new(Default::default());
    assert!(default.inspect_source(path).is_err());
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allowed_local_roots: vec![csv.clone()],
        ..Default::default()
    });
    assert!(control.inspect_source(path).is_ok());
    assert!(
        control
            .execute_sql(&format!("SELECT * FROM read_csv('{path}')"), None)
            .is_ok()
    );
    let sql_req = |sql: &str| {
        let mut r = req("POST", "/api/v1/jobs");
        r.body = serde_json::to_vec(&json!({"sql": sql})).unwrap();
        r
    };
    let allowed = test_request(
        sql_req(&format!("SELECT * FROM read_csv('{path}')")),
        &control,
    )
    .await;
    assert_eq!(allowed.status, 200);
    for sql in [
        format!("ATTACH '{}' AS parent", dir.display()),
        "ATTACH 'http://localhost' AS outside".to_owned(),
    ] {
        assert_eq!(test_request(sql_req(&sql), &control).await.status, 400);
    }
    let output = dir.join("out.csv");
    assert!(
        control
            .execute_sql(&format!("COPY (SELECT 1) TO '{}'", output.display()), None)
            .is_err()
    );
    assert!(!output.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn job_rejects_retired_workspace_sql_before_reservation() {
    let control = ControlPlane::new(Default::default());
    for sql in [
        "ATTACH 'example' AS a",
        "DETACH a",
        "CREATE SECRET s (TYPE bearer)",
        "DROP SECRET s",
        "SHOW SECRETS",
        "SET nested=true",
    ] {
        let mut request = req("POST", "/api/v1/jobs");
        request.body = serde_json::to_vec(&json!({"sql": sql})).unwrap();
        let response = test_request(request, &control).await;
        assert_eq!(response.status, 400, "{sql}");
    }
    assert!(control.jobs.store.list(None, 100).is_empty());
}

#[test]
fn header_and_body_share_the_shortest_request_timeout() {
    let mut r = req("POST", "");
    r.headers.insert("x-goose-timeout-ms".into(), "7".into());
    assert_eq!(request_timeout_ms_for_test(&r, Some(2500)), Some(7));
    assert_eq!(request_timeout_ms_for_test(&r, Some(2)), Some(2));
}

#[tokio::test]
async fn worker_drain_waits_for_a_lease_between_stages() {
    let control = ControlPlane::new(Default::default());
    let cluster = &control.cluster;
    let worker = cluster
        .start_worker_registration_for_test("w".into(), "addr".into(), None, (1, 1), 1, None)
        .unwrap();
    cluster
        .finish_worker_registration_for_test(&worker)
        .unwrap();
    let pool = cluster.start_pool(Default::default()).unwrap();
    let lease = pool
        .pool_for_test()
        .acquire(cluster, "job", 1, 1, None, |_| Ok(()))
        .unwrap();
    let poll = async || {
        let mut drain = req("POST", "/api/v1/internal/worker/w/drain");
        drain.body = json!({"generation":worker.generation.to_string(),"active_tasks":0})
            .to_string()
            .into_bytes();
        let response = test_request(drain, &control).await;
        assert_eq!(response.status, 200);
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["releasable"]
            .as_bool()
            .unwrap()
    };
    assert!(!poll().await);
    assert!(cluster.healthy_workers().is_empty());
    drop(lease);
    assert!(poll().await);
}

#[tokio::test]
async fn removed_autoscaler_endpoint_returns_404() {
    let control = ControlPlane::new(Default::default());
    let _pool = control.cluster.start_pool(Default::default()).unwrap();
    let response = test_request(req("GET", "/api/v1/cluster/autoscaler"), &control).await;
    assert_eq!(response.status, 404);
}

#[tokio::test]
async fn coordinator_affinity_is_checked_before_accessing_job_ids() {
    let control = ControlPlane::new(Default::default());
    for (method, path, body) in [
        ("GET", "/api/v1/jobs/1/results", vec![]),
        ("DELETE", "/api/v1/jobs/1", vec![]),
        (
            "POST",
            "/api/v1/jobs",
            br#"{"sql":"select * from prior","inputs":{"prior":"job_1"}}"#.to_vec(),
        ),
    ] {
        let mut r = req(method, path);
        r.headers
            .insert("x-goose-coordinator-id".into(), "other".into());
        r.body = body;
        let resp = test_request(r, &control).await;
        assert_eq!(resp.status, 409);
        let parsed: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(parsed["error"]["code"], "conflict", "{parsed}");
        assert_eq!(parsed["error"]["retryable"], false, "{parsed}");
    }
}

#[tokio::test]
async fn http_409_conflict_404_not_found_and_canonical_sql_types_are_consistent() {
    let control = ControlPlane::new(Default::default());

    // 1. Removed autoscaler route returns 404 not_found.
    let autoscaler = test_request(req("GET", "/api/v1/cluster/autoscaler"), &control).await;
    assert_eq!(autoscaler.status, 404);
    let body: serde_json::Value = serde_json::from_slice(&autoscaler.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");

    // 2. Unknown worker (GET slots, PATCH drain/undrain, internal drain/undrain/heartbeat), unknown
    //    job routes, and disabled notebooks return 404 code="not_found" with accurate control-plane
    //    hints (never table/SQL hints).
    let expected_worker_hint = "Run 'goose worker list' to inspect registered workers.";
    let expected_job_hint = "Run 'goose job list' to inspect retained jobs.";

    let unknown_worker = test_request(req("GET", "/api/v1/workers/missing-w"), &control).await;
    assert_eq!(unknown_worker.status, 404);
    let body: serde_json::Value = serde_json::from_slice(&unknown_worker.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");
    assert_eq!(
        body["error"]["message"], "Worker 'missing-w' is not registered",
        "{body}"
    );
    assert_eq!(body["error"]["hint"], expected_worker_hint, "{body}");
    assert_eq!(body["error"]["next_action"], expected_worker_hint, "{body}");

    // Untrusted/malformed worker IDs in URL path must not reflect raw characters while still
    // carrying the worker list hint.
    let malformed_worker = test_request(req("GET", "/api/v1/workers/bad$id"), &control).await;
    assert_eq!(malformed_worker.status, 404);
    let body: serde_json::Value = serde_json::from_slice(&malformed_worker.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");
    assert_eq!(body["error"]["message"], "Unknown worker", "{body}");
    assert_eq!(body["error"]["hint"], expected_worker_hint, "{body}");

    for state in ["draining", "healthy"] {
        let mut patch_unknown = req("PATCH", "/api/v1/workers/missing-w");
        patch_unknown.body = format!(r#"{{"state":"{state}"}}"#).into_bytes();
        let patch_resp = test_request(patch_unknown, &control).await;
        assert_eq!(patch_resp.status, 404);
        let body: serde_json::Value = serde_json::from_slice(&patch_resp.body).unwrap();
        assert_eq!(body["error"]["code"], "not_found", "{body}");
        assert_eq!(body["error"]["hint"], expected_worker_hint, "{body}");
    }

    for internal_path in [
        "/api/v1/internal/worker/missing-w/drain",
        "/api/v1/internal/worker/missing-w/undrain",
    ] {
        let mut internal_req = req("POST", internal_path);
        internal_req.body = b"{}".to_vec();
        let resp = test_request(internal_req, &control).await;
        assert_eq!(resp.status, 404, "{internal_path}");
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["error"]["code"], "not_found", "{body}");
        assert_eq!(body["error"]["hint"], expected_worker_hint, "{body}");
    }

    let mut hb_unknown = req("POST", "/api/v1/internal/worker/heartbeat");
    hb_unknown.body = br#"{"worker_id":"missing-w","generation":"1","active_tasks":0}"#.to_vec();
    let hb_resp = test_request(hb_unknown, &control).await;
    assert_eq!(hb_resp.status, 404);
    let body: serde_json::Value = serde_json::from_slice(&hb_resp.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");
    assert_eq!(body["error"]["hint"], expected_worker_hint, "{body}");

    for (method, path) in [
        ("GET", "/api/v1/jobs/job_0000000000000000"),
        ("GET", "/api/v1/jobs/not-a-valid-id"),
        ("DELETE", "/api/v1/jobs/job_0000000000000000"),
        ("GET", "/api/v1/jobs/job_0000000000000000/profile"),
        ("GET", "/api/v1/jobs/job_0000000000000000/results"),
    ] {
        let resp = test_request(req(method, path), &control).await;
        assert_eq!(resp.status, 404, "{method} {path}");
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["error"]["code"], "not_found", "{body}");
        assert_eq!(body["error"]["message"], "Unknown job", "{body}");
        assert_eq!(body["error"]["hint"], expected_job_hint, "{body}");
        assert_eq!(body["error"]["next_action"], expected_job_hint, "{body}");
    }

    // Direct `ControlError::not_found` & `cancel_job` carry control-plane hints and serialize as
    // `not_found`, whereas SQL `table_not_found` keeps `table_not_found`.
    let worker_err = goose_control::ControlError::not_found("Worker 'w-9' is not registered");
    assert_eq!(worker_err.hint(), Some(expected_worker_hint));
    let worker_env = goose_control::error::ErrorEnvelope::from_control_error(404, &worker_err);
    assert_eq!(worker_env.code, "not_found");
    assert_eq!(worker_env.hint.as_deref(), Some(expected_worker_hint));

    let cancel_missing = control.jobs.cancel_job("job_0000000000000000").unwrap_err();
    assert_eq!(cancel_missing.hint(), Some(expected_job_hint));
    let job_err = goose_control::ControlError::not_found("Job 'job_123' not found");
    let job_env = goose_control::error::ErrorEnvelope::from_control_error(404, &job_err);
    assert_eq!(job_env.code, "not_found");
    assert_eq!(job_env.hint.as_deref(), Some(expected_job_hint));

    let sql_table_err = goose_control::ControlError::table_not_found("Table 'orders' not found");
    let sql_table_env =
        goose_control::error::ErrorEnvelope::from_control_error(404, &sql_table_err);
    assert_eq!(sql_table_env.code, "table_not_found");

    let disabled_nb = test_request(req("GET", "/api/v1/notebooks/demo.goose.sql"), &control).await;
    assert_eq!(disabled_nb.status, 404);
    let body: serde_json::Value = serde_json::from_slice(&disabled_nb.body).unwrap();
    assert_eq!(body["error"]["code"], "not_found", "{body}");

    // 3. Canonical SQL types across JobRecord.schema and system.columns via POST /api/v1/query.
    let typed_schema = goose_ir::Schema::new(vec![
        goose_ir::Field::new("id", goose_ir::DataType::Int64, false),
        goose_ir::Field::new("name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("score", goose_ir::DataType::Float64, false),
        goose_ir::Field::new("cnt", goose_ir::DataType::Int32, false),
    ]);
    let batch = goose_vector::RowVector::new(
        std::sync::Arc::new(typed_schema.clone()),
        vec![
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int64,
                &[goose_ir::ScalarValue::Int64(1)],
            )
            .unwrap(),
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Utf8,
                &[goose_ir::ScalarValue::Utf8("abc".into())],
            )
            .unwrap(),
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Float64,
                &[goose_ir::ScalarValue::Float64(1.5)],
            )
            .unwrap(),
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int32,
                &[goose_ir::ScalarValue::Int32(2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    control.catalog.register_custom_table(
        "typed_t",
        std::sync::Arc::new(goose_io::MemoryTableSource::new(
            "typed_t",
            typed_schema,
            vec![batch],
        )),
    );

    let mut query_job = req("POST", "/api/v1/jobs");
    query_job.body =
        br#"{"sql":"SELECT id, name, score, cnt FROM typed_t","wait_ms":5000}"#.to_vec();
    let job_resp = test_request(query_job, &control).await;
    assert_eq!(job_resp.status, 200);
    let job_json: serde_json::Value = serde_json::from_slice(&job_resp.body).unwrap();
    assert_eq!(job_json["state"], "SUCCEEDED", "{job_json}");
    let job_types: Vec<&str> = job_json["schema"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["data_type"].as_str().unwrap())
        .collect();
    assert_eq!(job_types, vec!["BIGINT", "VARCHAR", "DOUBLE", "INTEGER"]);

    let retired_desc = test_request(req("GET", "/api/v1/tables/typed_t"), &control).await;
    assert_eq!(retired_desc.status, 404);

    let mut sys_cols = req("POST", "/api/v1/query");
    sys_cols.body = br#"{"sql":"SELECT column_name, data_type FROM system.columns WHERE table_name = 'typed_t' ORDER BY ordinal_position","ephemeral":true}"#.to_vec();
    let desc_resp = test_request(sys_cols, &control).await;
    assert_eq!(desc_resp.status, 200);
    let desc_json: serde_json::Value = serde_json::from_slice(&desc_resp.body).unwrap();
    let desc_types: Vec<&str> = desc_json["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[1].as_str().unwrap())
        .collect();
    assert_eq!(desc_types, vec!["BIGINT", "VARCHAR", "DOUBLE", "INTEGER"]);
}

#[tokio::test]
async fn idle_clients_leave_room_for_worker_bootstrap_and_channel() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    async fn request(socket: &mut TcpStream, path: &str, extra: &str) -> (String, String) {
        let host = socket.peer_addr().unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\n{extra}\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
        }
        let head = String::from_utf8(head).unwrap();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("Content-Length: "))
            .map_or(0, |len| len.parse().unwrap());
        let mut body = vec![0; length];
        socket.read_exact(&mut body).await.unwrap();
        (head, String::from_utf8(body).unwrap())
    }

    let mut server = HttpControlServer::bind("127.0.0.1:0", ControlPlane::new(Default::default()))
        .await
        .unwrap();
    server.set_max_external_connections_for_test(2);
    let addr = server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(server.serve(guard.watch()));
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut clients = Vec::new();
        for _ in 0..2 {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (head, _) = request(&mut client, "/healthz", "").await;
            assert!(head.starts_with("HTTP/1.1 200"));
            assert!(head.contains("Connection: keep-alive"));
            clients.push(client);
        }
        let mut excess = TcpStream::connect(addr).await.unwrap();
        let (head, body) = request(&mut excess, "/healthz", "").await;
        assert!(head.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(head.contains("Connection: close"));
        let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            payload["error"]["message"],
            "Too many concurrent client connections"
        );
        assert_eq!(payload["error"]["code"], "transport");
        assert_eq!(payload["error"]["retryable"], true);
        assert_eq!(payload["error"]["detail"]["category"], "transient");
        assert_eq!(payload["error"]["detail"]["retryable"], true);
        assert_eq!(excess.read(&mut [0]).await.unwrap(), 0);

        let mut worker = TcpStream::connect(addr).await.unwrap();
        let (head, _) = request(&mut worker, "/api/v1/internal/worker/bootstrap", "").await;
        assert!(head.starts_with("HTTP/1.1 200"));
        let mut channel = TcpStream::connect(addr).await.unwrap();
        let upgrade = concat!(
            "Upgrade: websocket\r\nConnection: Upgrade\r\n",
            "Sec-WebSocket-Version: 13\r\n",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
        );
        let (head, _) = request(&mut channel, "/api/v1/internal/worker/channel", upgrade).await;
        assert!(head.starts_with("HTTP/1.1 101 Switching Protocols"));
        let (head, _) = request(&mut worker, "/healthz", "").await;
        assert!(head.starts_with("HTTP/1.1 503"));
        let (head, _) = request(&mut clients[0], "/healthz", "").await;
        assert!(head.starts_with("HTTP/1.1 200"));
    })
    .await
    .expect("workers must connect before the idle timeout");
    shutdown.request_shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn internal_worker_auth_enforces_identical_guards_for_http_and_ws_upgrade() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    async fn raw_get(addr: std::net::SocketAddr, path: &str, host: &str, extra: &str) -> String {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        let conn = if extra.contains("Connection:") {
            ""
        } else {
            "Connection: close\r\n"
        };
        let req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\n{conn}{extra}\r\n");
        sock.write_all(req.as_bytes()).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(sock.read_u8().await.unwrap());
        }
        String::from_utf8(head).unwrap()
    }

    let ws_headers = concat!(
        "Upgrade: websocket\r\nConnection: Upgrade\r\n",
        "Sec-WebSocket-Version: 13\r\n",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
    );

    // 1. Unauthenticated serve mode: both HTTP & WS reject mismatched Host and Origin headers.
    let open_server = HttpControlServer::bind("127.0.0.1:0", ControlPlane::new(Default::default()))
        .await
        .unwrap();
    let open_addr = open_server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(open_server.serve(guard.watch()));
    for (path, extra) in [
        ("/api/v1/internal/worker/bootstrap", ""),
        ("/api/v1/internal/worker/channel", ws_headers),
    ] {
        let bad_host = raw_get(open_addr, path, "evil.example:80", extra).await;
        assert!(bad_host.starts_with("HTTP/1.1 403"), "{path}: {bad_host}");
        let with_origin = raw_get(
            open_addr,
            path,
            &open_addr.to_string(),
            &format!("{extra}Origin: http://{open_addr}\r\n"),
        )
        .await;
        assert!(
            with_origin.starts_with("HTTP/1.1 403"),
            "{path}: {with_origin}"
        );
    }
    shutdown.request_shutdown();
    task.await.unwrap().unwrap();

    // 2. Cluster-auth serve mode: both HTTP & WS require valid cluster bearer token.
    let auth_ctrl = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(4)),
            goose_control::JobOptions {
                cluster_auth: goose_control::BearerToken::new("cluster-secret".into())
                    .unwrap()
                    .into(),
                ..Default::default()
            },
        )
        .unwrap();
    let auth_server = HttpControlServer::bind("127.0.0.1:0", auth_ctrl)
        .await
        .unwrap();
    let auth_addr = auth_server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(auth_server.serve(guard.watch()));
    for (path, extra, ok_prefix) in [
        ("/api/v1/internal/worker/bootstrap", "", "HTTP/1.1 200"),
        (
            "/api/v1/internal/worker/channel",
            ws_headers,
            "HTTP/1.1 101",
        ),
    ] {
        let unauth = raw_get(auth_addr, path, &auth_addr.to_string(), extra).await;
        assert!(unauth.starts_with("HTTP/1.1 401"), "{path}: {unauth}");
        assert!(
            unauth.contains("WWW-Authenticate: Bearer"),
            "{path}: {unauth}"
        );
        let authed = raw_get(
            auth_addr,
            path,
            &auth_addr.to_string(),
            &format!("{extra}Authorization: Bearer cluster-secret\r\n"),
        )
        .await;
        assert!(authed.starts_with(ok_prefix), "{path}: {authed}");
    }
    shutdown.request_shutdown();
    task.await.unwrap().unwrap();
}
