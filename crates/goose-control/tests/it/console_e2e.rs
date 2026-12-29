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

use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_post_json;
use goose_control::http_request;
use goose_io::CacheSettings;
use goose_io::LocalFileStore;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::close_process_cache;
use goose_io::caching::install_process_cache;
use goose_ir::GlobalContext;
use serde_json::Value;
use serde_json::json;

use crate::common::orders::write_orders_and_customers;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::write_parquet_users;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_http_api_and_embedded_console_e2e() {
    let dir = TestDir::new("http_console");
    write_orders_and_customers(&dir);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "serve".into(),
        num_threads: 2,
        ..Default::default()
    });
    let bare = control.catalog_view();
    assert!(bare.tables.is_empty());
    assert_eq!(bare.catalogs["sample"].len(), 14);
    assert!(
        bare.catalogs["sample"]
            .iter()
            .any(|name| name == "sample.tpch.lineitem")
    );
    // The files are exposed through the startup directory mount.
    control
        .reload_workspace(Some(&dir.to_string_lossy()), None)
        .unwrap();
    let http_server = crate::common::TestHttpServer::start(control).await;
    let addr = http_server.addr;
    let base = format!("http://{addr}");

    // 1. Embedded console at GET /
    let home = http_request("GET", &format!("{base}/"), None, &[])
        .await
        .unwrap();
    assert_eq!(home.status, 200);
    let html = String::from_utf8(home.body).unwrap();
    assert!(html.contains("Goose"));
    assert!(html.contains("White-Box"));

    // 2. Healthz
    let health = http_request("GET", &format!("{base}/healthz"), None, &[])
        .await
        .unwrap();
    assert_eq!(health.status, 200);
    let h_json: Value = serde_json::from_slice(&health.body).unwrap();
    assert_eq!(h_json, json!({"status":"ok", "draining":false}));

    // 4. List tables via system.tables (retired /api/v1/tables returns 404)
    let retired_tbls = http_request("GET", &format!("{base}/api/v1/tables"), None, &[])
        .await
        .unwrap();
    assert_eq!(retired_tbls.status, 404);
    let tbls = http_request(
        "POST",
        &format!("{base}/api/v1/query"),
        Some(br#"{"sql":"SELECT catalog_name, schema_name, table_name FROM system.tables ORDER BY 1, 2, 3","ephemeral":true}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(tbls.status, 200);
    let tbls_json: Value = serde_json::from_slice(&tbls.body).unwrap();
    let rows = tbls_json["rows"].as_array().unwrap();
    assert_eq!(
        rows.iter().filter(|r| r[0] == "sample").count(),
        bare.catalogs["sample"].len()
    );
    assert_eq!(rows.iter().filter(|r| r[0] != "sample").count(), 2);

    // 5. Dry-run EXPLAIN
    let sql = "SELECT c.c_tier, COUNT(*) AS cnt, SUM(o.o_amount) AS total_amt \
               FROM orders o JOIN customers c ON o.o_cust = c.c_id \
               WHERE o.o_region = 'US' \
               GROUP BY c.c_tier ORDER BY c.c_tier";
    let exp = crate::common::run_job(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql":format!("EXPLAIN VERBOSE {sql}") }),
    )
    .await
    .unwrap();
    assert_eq!(exp.status, 200);
    let exp_json: Value = serde_json::from_slice(&exp.body).unwrap();
    assert!(exp_json["logical_plan"].as_str().unwrap().contains("Join"));
    assert!(
        exp_json["physical_plan"]
            .as_str()
            .unwrap()
            .contains("HashJoinExec")
    );
    assert!(!exp_json["rbo_trace"].as_array().unwrap().is_empty());
    assert!(
        exp_json["progress"]["estimated_scan_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(exp_json["routing_mode"], "LocalScaleUp");

    // 6. Execute join + agg query as a job
    let q_resp = crate::common::run_job(&format!("{base}/api/v1/jobs"), &json!({ "sql": sql }))
        .await
        .unwrap();
    assert_eq!(q_resp.status, 200);
    let q_json: Value = serde_json::from_slice(&q_resp.body).unwrap();
    assert_eq!(q_json["routing_mode"], "LocalScaleUp");
    assert_eq!(q_json["total_rows"], 2);
    assert_eq!(q_json["result"]["total_rows"], 2);
    let rows = q_json["rows"].as_array().unwrap();
    assert_eq!(rows[0][0], "GOLD");
    assert_eq!(rows[0][1], 100);
    assert_eq!(rows[1][0], "SILVER");
    assert_eq!(rows[1][1], 100);
    assert!(q_json["profile"]["operator"].as_str().is_some());
    assert!(q_json["rbo_trace"].as_array().unwrap().is_empty());
    assert!(!q_json["logical_plan"].as_str().unwrap().is_empty());
    assert!(!q_json["optimized_plan"].as_str().unwrap().is_empty());
    assert!(!q_json["physical_plan"].as_str().unwrap().is_empty());

    // 7. Job history and detail share one profile
    let qid = q_json["job_id"].as_str().unwrap();
    let hist = http_request("GET", &format!("{base}/api/v1/jobs"), None, &[])
        .await
        .unwrap();
    assert_eq!(hist.status, 200);
    let hist_json: Value = serde_json::from_slice(&hist.body).unwrap();
    assert_eq!(hist_json["jobs"].as_array().unwrap().len(), 2);

    let detail = http_request("GET", &format!("{base}/api/v1/jobs/{qid}"), None, &[])
        .await
        .unwrap();
    assert_eq!(detail.status, 200);
    let detail_json: Value = serde_json::from_slice(&detail.body).unwrap();
    assert_eq!(detail_json["job_id"], qid);
    assert_eq!(detail_json["state"], "SUCCEEDED");
    assert_eq!(detail_json["profile"], q_json["profile"]);
    let list_job = hist_json["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| job["job_id"] == qid)
        .unwrap();
    assert_eq!(list_job["profile"], detail_json["profile"]);

    for (method, path) in [
        ("GET", "queries".to_owned()),
        ("GET", format!("queries/{qid}")),
        ("GET", format!("jobs/{qid}/events")),
        ("POST", format!("jobs/{qid}/cancel")),
        ("GET", format!("jobs/{qid}/column-stats")),
        ("POST", format!("jobs/{qid}/column-stats")),
        ("POST", format!("jobs/{qid}/results")),
        ("GET", "tables/orders/sample".to_owned()),
        ("GET", "functions".to_owned()),
        ("GET", "cache".to_owned()),
        ("GET", "cache/stats".to_owned()),
        ("GET", "cluster/autoscaler".to_owned()),
        ("GET", "autoscaler/metrics".to_owned()),
        ("GET", "autoscaler/plan".to_owned()),
        ("GET", "tables/orders/maintenance".to_owned()),
        ("POST", "jobs/validate-workspace".to_owned()),
    ] {
        let body = (method == "POST").then_some(b"{}".as_slice());
        let response = http_request(method, &format!("{base}/api/v1/{path}"), body, &[])
            .await
            .unwrap();
        assert_eq!(response.status, 404, "{method} {path}");
    }

    http_server.stop().await;
}

#[tokio::test]
async fn console_html_includes_three_workspaces_without_external_assets() {
    let dir = std::env::temp_dir().join(format!("goose_console_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pq_path = dir.join("users.parquet");
    write_parquet_users(&pq_path);

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet_locations(
            "users",
            vec![pq_path.to_string_lossy().into_owned()],
            Default::default(),
        )
        .unwrap();
    let _ = control.execute_sql("SELECT COUNT(*) FROM users", Some(10));

    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();

    let resp = http_request("GET", &format!("{base}/"), None, &[])
        .await
        .unwrap();
    assert_eq!(resp.status, 200);
    let html = String::from_utf8(resp.body).unwrap();

    // Air-gapped guarantee: zero external URLs / font CDNs
    assert!(
        !html.contains("fonts.googleapis.com")
            && !html.contains("fonts.gstatic.com")
            && !html.contains("https://")
            && !html.contains("http://"),
        "console.html must be 100% air-gapped with zero external URLs"
    );

    for retired in [
        "/api/v1/tables",
        "/api/v1/functions",
        "/api/v1/notebooks",
        "/api/v1/workspace",
        "/api/v1/workspaces/validate",
        "/api/v1/local-files",
        "workspace-drawer",
        "/column-stats",
        "/api/v1/explain",
        "/api/v1/pgo",
        "/api/v1/telemetry/summary",
        "result_cache",
        "sys.worker_utilization",
        "sys.tenant_utilization",
        "SHOW PGO STATS",
        "reverse://",
        "sessionPrefix",
        "sessionContext",
        "CREATE SECRET",
    ] {
        assert!(!html.contains(retired), "Retired console API: {retired}");
    }

    // Theme tokens (case-insensitive check for CSS minifier normalization)
    let html_lower = html.to_ascii_lowercase();
    for css_token in [
        r#"data-palette="paper""#,
        "#faf9f6",
        "#0e0f12",
        "#ff5c00",
        "#d95326",
        "#e26234",
        r#"[data-palette=slate]"#,
        r#"[data-palette=dark]"#,
        "studio-lcd",
        "studio-playhead",
    ] {
        assert!(
            html_lower.contains(css_token),
            "console.html missing required palette token: {css_token}"
        );
    }

    // Three workspaces, operator hooks, API routes, and security contracts
    for needle in [
        "page-sql",
        "page-jobs",
        "page-cluster",
        "sql-sidebar",
        "cluster-posture-strip",
        "cluster-cache-card",
        "btn-cluster-reload",
        "White-Box",
        "svg-node-bubbles",
        "panel-jobs",
        "toast-stack",
        "cmdk-modal",
        "cmdk-input",
        "cmdk-list",
        "btn-import-sql",
        "btn-export-sql",
        "data-write-origin",
        "auth-dialog",
        "auth-form",
        "auth-token",
        "btn-clear-auth",
        "sessionStorage.setItem",
        "sessionStorage.removeItem",
        "showModal()",
        "/api/v1/cluster",
        "/api/v1/cluster/reload",
        "/api/v1/jobs",
        "/api/v1/query",
        "btn-cancel-sql",
        "export-jsonl",
        "export-csv",
        "EXPLAIN ANALYZE CALL sample_query('tpch', 6)",
        "data-job-prev",
        "data-job-next",
        "goose.connect(\"",
        "OPTIMIZE TABLE",
        "managed_memory_bytes",
        "managed_memory_limit_bytes",
        "l1_hits",
        "l2_hits",
        "l2_misses",
        "read_goose('/data/events.goose')",
        "Read .goose File",
        "FROM system.tables",
        "data-template",
        "fragment_attempts",
        "scan_timing",
        "table-summary-panel",
        "btn-table-query-editor",
    ] {
        assert!(
            html.contains(needle),
            "console.html missing required hook/token: {needle}"
        );
    }
    for removed_page in ["page-overview", "page-sources", "page-cache"] {
        assert!(
            !html.contains(removed_page),
            "console.html must not contain removed page: {removed_page}"
        );
    }
    assert!(
        !html.contains("openMountModal") && !html.contains("closeMountModal"),
        "Quick Jump must not reference removed mount dialog handlers"
    );
    assert!(
        !html.contains("sys.cluster_metrics"),
        "console.html must not reference non-existent sys.cluster_metrics"
    );
    assert!(
        !html.contains("read_goose('/data/app.goose'") && !html.contains("Read Goose DB"),
        "console.html must not contain legacy two-argument read_goose container template"
    );
    assert!(
        !html.contains("/api/v1/internal/worker/"),
        "Console worker actions must use the client-admin API"
    );

    for retired_ep in [
        "/api/v1/tables",
        "/api/v1/tables/orders",
        "/api/v1/pgo",
        "/api/v1/telemetry/summary",
    ] {
        let retired = http_request("GET", &format!("{base}{retired_ep}"), None, &[])
            .await
            .unwrap();
        assert_eq!(
            retired.status, 404,
            "retired endpoint {retired_ep} returned {}",
            retired.status
        );
    }
    // Live console data endpoints.
    for ep in [
        "/healthz",
        "/readyz",
        "/api/v1/cluster",
        "/api/v1/jobs?limit=10",
    ] {
        let r = http_request("GET", &format!("{base}{ep}"), None, &[])
            .await
            .unwrap();
        assert_eq!(r.status, 200, "endpoint {ep} returned {}", r.status);
        if ep == "/api/v1/cluster" {
            let cluster: Value = serde_json::from_slice(&r.body).unwrap();
            assert_eq!(cluster["workers"], json!([]));
            assert_eq!(
                cluster["sandbox"],
                json!({
                    "local_path_confinement": false,
                    "auth_required": false,
                    "read_only": false,
                    "memory_limit_bytes": null,
                    "default_max_scan_bytes": null,
                    "default_timeout_ms": null,
                    "scratch_enabled": false,
                    "job_store_tier": "memory",
                    "object_cache_enabled": false,
                    "max_input_rows": 1_000_000,
                    "max_input_bytes": 134_217_728,
                })
            );
        }
    }

    http_server.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn console_reports_the_coordinators_scoped_sandbox_settings() {
    let dir = TestDir::new("console_sandbox");
    let global = GlobalContext::builder_from_host().build();
    global
        .clone()
        .scope(async {
            let cache = CachingObjectStore::open(
                &dir.join("cache"),
                &CacheSettings {
                    cache_disk_bytes: 32 << 20,
                    cache_l1_bytes: 4 << 20,
                    cache_memory_bytes: 96 << 20,
                    ..Default::default()
                },
                Arc::new(LocalFileStore::default()),
            )
            .await
            .unwrap();
            install_process_cache(Arc::new(cache)).unwrap();
        })
        .await;
    let control = ControlPlane::new(ControlPlaneConfig {
        memory_limit_bytes: Some(64 << 20),
        spill_dir: Some(dir.join("spill")),
        ..Default::default()
    })
    .with_global_context(global.clone())
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            auth: Some(BearerToken::new("test-console-auth".into()).unwrap()),
            default_timeout_ms: Some(1500),
            default_max_scan_bytes: Some(1 << 20),
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control).await;
    let url = format!("http://{}/api/v1/cluster", http_server.addr);

    assert_eq!(
        http_request("GET", &url, None, &[]).await.unwrap().status,
        401
    );
    let response = http_request(
        "GET",
        &url,
        None,
        &[("Authorization", "Bearer test-console-auth")],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    let cluster: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(
        cluster["sandbox"],
        json!({
            "local_path_confinement": true,
            "auth_required": true,
            "read_only": false,
            "memory_limit_bytes": 64 << 20,
            "default_max_scan_bytes": 1 << 20,
            "default_timeout_ms": 1500,
            "scratch_enabled": true,
            "job_store_tier": "memory",
            "object_cache_enabled": true,
            "max_input_rows": 1_000_000,
            "max_input_bytes": 134_217_728,
        })
    );
    http_server.stop().await;
    global.scope(close_process_cache()).await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn console_request_origin_and_local_file_permissions() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let dir = TestDir::new("console-permissions");
    let csv = dir.join("values.csv");
    std::fs::write(&csv, "x\n17\n").unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        cors_allow_origins: vec!["https://ui.example".into()],
        ..Default::default()
    });
    control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(
                r#"[auth.shared]
type="bearer"
token.literal="fixture""#,
            )),
        )
        .unwrap();
    let http_server = crate::common::TestHttpServer::start(control).await;
    let addr = http_server.addr;
    let base = format!("http://{addr}");
    let sql = json!({"sql":format!("SELECT x FROM read_csv('{}')",csv.display())}).to_string();
    let url = format!("{base}/api/v1/jobs");
    for (origin, media, expected) in [
        (base.as_str(), "application/json; charset=utf-8", 200),
        ("https://ui.example", "application/json", 200),
        ("https://other.example", "text/plain", 403),
        ("null", "application/json", 403),
        (base.as_str(), "text/plain", 415),
        (base.as_str(), "application/x-www-form-urlencoded", 415),
    ] {
        let reply = http_request(
            "POST",
            &url,
            Some(sql.as_bytes()),
            &[("Origin", origin), ("Content-Type", media)],
        )
        .await
        .unwrap();
        assert_eq!(
            reply.status,
            expected,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        if expected == 200 {
            assert_eq!(
                crate::common::job_rows(
                    &url,
                    serde_json::from_slice::<Value>(&reply.body).unwrap()["job_id"]
                        .as_str()
                        .unwrap(),
                    &[]
                )
                .await,
                json!([[17]])
            );
        }
    }
    for statement in [
        "SELECT * FROM read_csv('http://127.0.0.1:0/test.csv')",
        "ATTACH 'https://catalog.invalid' AS objects (TYPE iceberg_rest, SECRET shared)",
        "CREATE SECRET creds (TYPE s3, PROVIDER credential_chain)",
        "ATTACH 'http://10.0.0.1/catalog' AS remote (TYPE iceberg_rest)",
    ] {
        let reply = http_post_json(&url, &json!({"sql":statement}))
            .await
            .unwrap();
        assert_eq!(
            reply.status,
            if statement.starts_with("SELECT") {
                assert_eq!(
                    serde_json::from_slice::<Value>(&reply.body).unwrap()["error_code"],
                    "access_denied"
                );
                200
            } else {
                400
            },
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
    }
    for (host_headers, expected) in [
        ("Host: other.example\r\n", 403),
        ("Host: localhost:0\r\n", 403),
        ("Host: 0.0.0.0\r\n", 403),
        ("Host: [::1]\r\n", 200),
        ("Host: localhost\r\nOrigin: null\r\nOrigin: null\r\n", 400),
        (
            "Host: localhost\r\nContent-Type: text/plain\r\nContent-Type: text/plain\r\n",
            400,
        ),
        ("Host: localhost\r\nHost: localhost\r\n", 400),
        ("Host: invalid/path\r\n", 400),
        ("", 400),
    ] {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!("GET /healthz HTTP/1.1\r\n{host_headers}Connection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected} ")),
            "{response}"
        );
    }
    http_server.stop().await;
}

#[tokio::test]
async fn dry_run_query_validates_stateless_workspace_overlay_and_validate_route_is_404() {
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let http_server = crate::common::TestHttpServer::start(control).await;
    let validate_url = format!("{}/api/v1/workspaces/validate", http_server.url());
    let query_url = format!("{}/api/v1/query", http_server.url());

    let gone = http_post_json(&validate_url, &json!({})).await.unwrap();
    assert_eq!(gone.status, 404);

    let dsl = r#"[catalogs.tpch]
type="sample"
dataset="tpch""#;
    let ok = http_post_json(
        &query_url,
        &json!({ "sql": "SELECT 1", "dry_run": true, "workspace": dsl }),
    )
    .await
    .unwrap();
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    let body: Value = serde_json::from_slice(&ok.body).unwrap();
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["default_stage_execution_mode"], "auto");

    let bad = http_post_json(
        &query_url,
        &json!({ "sql": "SELECT 1", "dry_run": true, "workspace": "mount = broken" }),
    )
    .await
    .unwrap();
    assert_eq!(bad.status, 400);

    http_server.stop().await;
}

#[tokio::test]
async fn sql_summarize_over_retained_result_computes_full_result_aggregates() {
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();

    let submit = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT CAST(i AS INT) AS id, CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END AS parity FROM range(0, 2000) AS t(i)",
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        submit.status,
        200,
        "{}",
        String::from_utf8_lossy(&submit.body)
    );
    let job: Value = serde_json::from_slice(&submit.body).unwrap();
    let job_id = job["job_id"].as_str().unwrap();

    // Console column stats query: `SUMMARIZE _result` bound via `inputs: { _result: job_id }`.
    let stats_job = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SUMMARIZE _result",
            "inputs": { "_result": job_id },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        stats_job.status,
        200,
        "{}",
        String::from_utf8_lossy(&stats_job.body)
    );
    let stats_meta: Value = serde_json::from_slice(&stats_job.body).unwrap();
    assert_eq!(stats_meta["state"], "SUCCEEDED", "{stats_meta}");
    let stats_id = stats_meta["job_id"].as_str().unwrap();

    let rows_resp = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{stats_id}/results?offset=0&limit=500"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(rows_resp.status, 200);
    let rows_body: Value = serde_json::from_slice(&rows_resp.body).unwrap();
    let rows = rows_body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    // SUMMARIZE schema: [column_name, column_type, min, max, approx_unique, avg, std, q25, q50,
    // q75, count, null_percentage]
    assert_eq!(rows[0][0], "id");
    assert_eq!(rows[0][2], "0");
    assert_eq!(rows[0][3], "1999");
    assert_eq!(rows[0][5], json!(999.5));
    assert_eq!(rows[0][10], 2000);
    assert_eq!(rows[0][11], json!(0.0));
    assert_eq!(rows[1][0], "parity");
    assert_eq!(rows[1][2], "even");
    assert_eq!(rows[1][3], "odd");
    assert_eq!(rows[1][4], 2);
    assert!(rows[1][5].is_null());
    assert_eq!(rows[1][10], 2000);

    http_server.stop().await;
}

#[tokio::test]
async fn console_scopeql_result_views_sort_filter_export_and_summarize_over_retained_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(64)),
            JobOptions {
                job_store_tier: goose_control::JobStoreTier::Scratch,
                scratch_dir: Some(dir.path().into()),
                ..Default::default()
            },
        )
        .unwrap();
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();

    let run_derived = |sql: &str, upstream_id: &str, params: Value| {
        let url = format!("{base}/api/v1/jobs");
        let body = if params.as_object().is_some_and(|m| !m.is_empty()) {
            json!({
                "sql": sql,
                "inputs": { "_result": upstream_id },
                "params": params,
                "wait_ms": 5000
            })
        } else {
            json!({
                "sql": sql,
                "inputs": { "_result": upstream_id },
                "wait_ms": 5000
            })
        };
        async move {
            let resp = http_post_json(&url, &body).await.unwrap();
            let parsed: Value = serde_json::from_slice(&resp.body).unwrap();
            (resp.status, parsed)
        }
    };

    let fetch_page = |job_id: &str, offset: usize, limit: usize| {
        let url = format!("{base}/api/v1/jobs/{job_id}/results?offset={offset}&limit={limit}");
        async move {
            let resp = http_request("GET", &url, None, &[("Accept", "application/json")])
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
            serde_json::from_slice::<Value>(&resp.body).unwrap()
        }
    };

    // 300-row dataset spanning multiple pages, with NULLs, decimals, strings, and special column
    // name.
    let sql = concat!(
        "SELECT ",
        "  CAST(i AS INT) AS id, ",
        "  CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i * 10 + (i % 7) AS BIGINT) END AS score, ",
        "  CASE WHEN i % 3 = 0 THEN 'Alpha-' || CAST(i AS VARCHAR) ",
        "       WHEN i % 3 = 1 THEN 'beta-' || CAST(i AS VARCHAR) ",
        "       ELSE 'Gamma-' || CAST(i AS VARCHAR) END AS \"tag \"\"name\"\"\", ",
        "  CAST(i AS DECIMAL(10, 2)) / 2 AS amount ",
        "FROM range(1, 301) AS t(i)"
    );
    let submit = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": sql, "wait_ms": 5000 }),
    )
    .await
    .unwrap();
    assert_eq!(submit.status, 200);
    let job: Value = serde_json::from_slice(&submit.body).unwrap();
    let job_id = job["job_id"].as_str().unwrap();
    assert_eq!(job["total_rows"], 300);

    // 1. Sort DESC NULLS LAST across ALL 300 rows and page via GET /results.
    let (status, desc_job) = run_derived(
        "FROM _result ORDER BY \"score\" DESC NULLS LAST",
        job_id,
        json!({}),
    )
    .await;
    assert_eq!(status, 200, "{desc_job}");
    assert_eq!(desc_job["state"], "SUCCEEDED");
    assert_eq!(desc_job["total_rows"], 300);
    let desc_id = desc_job["job_id"].as_str().unwrap();
    let desc_page = fetch_page(desc_id, 0, 50).await;
    assert_eq!(desc_page["row_count"], 50);
    assert_eq!(desc_page["rows"][0][0], 299);
    assert_eq!(desc_page["rows"][0][1], 2995);

    let desc_tail = fetch_page(desc_id, 270, 50).await;
    assert_eq!(desc_tail["row_count"], 30);
    for row in desc_tail["rows"].as_array().unwrap() {
        assert!(row[1].is_null(), "expected NULLS LAST in DESC sort: {row}");
    }

    // 2. Sort ASC NULLS LAST.
    let (status, asc_job) = run_derived(
        "FROM _result ORDER BY \"score\" ASC NULLS LAST",
        job_id,
        json!({}),
    )
    .await;
    assert_eq!(status, 200);
    let asc_page = fetch_page(asc_job["job_id"].as_str().unwrap(), 0, 10).await;
    assert_eq!(asc_page["rows"][0][0], 1);
    assert_eq!(asc_page["rows"][0][1], 11);

    // 3. Compound filters: case-insensitive ILIKE on special-quoted column + numeric gte +
    //    is_not_null + DESC sort.
    let (status, filtered_job) = run_derived(
        "FROM _result WHERE \"tag \"\"name\"\"\" ILIKE $p0 ESCAPE '!' AND \"id\" >= $p1 AND \"score\" IS NOT NULL ORDER BY \"id\" DESC NULLS LAST",
        job_id,
        json!({
            "p0": { "type": "STRING", "value": "%ALPHA-%" },
            "p1": { "type": "INT64", "value": "250" }
        }),
    )
    .await;
    assert_eq!(status, 200, "{filtered_job}");
    assert_eq!(filtered_job["state"], "SUCCEEDED");
    assert_eq!(filtered_job["total_rows"], 15);
    let fpage = fetch_page(filtered_job["job_id"].as_str().unwrap(), 0, 100).await;
    let frows = fpage["rows"].as_array().unwrap();
    assert_eq!(frows[0][0], 297);
    assert_eq!(frows[14][0], 252);

    // 4. `is_null` filter + decimal `gt` filter.
    let (status, null_job) = run_derived(
        "FROM _result WHERE \"score\" IS NULL AND \"amount\" > $p0",
        job_id,
        json!({ "p0": { "type": "DECIMAL", "value": "100.0" } }),
    )
    .await;
    assert_eq!(status, 200, "{null_job}");
    assert_eq!(null_job["total_rows"], 10);

    // 5. Export materialized sorted/filtered view as CSV via standard GET /results.
    let (status, csv_job) = run_derived(
        "FROM _result WHERE \"id\" >= $p0 ORDER BY \"id\" DESC NULLS LAST",
        job_id,
        json!({ "p0": { "type": "INT64", "value": "298" } }),
    )
    .await;
    assert_eq!(status, 200);
    let csv_id = csv_job["job_id"].as_str().unwrap();
    let csv_resp = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{csv_id}/results"),
        None,
        &[("Accept", "text/csv")],
    )
    .await
    .unwrap();
    assert_eq!(csv_resp.status, 200);
    let csv_text = String::from_utf8(csv_resp.body).unwrap();
    let lines: Vec<&str> = csv_text.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(lines[1].starts_with("300,"));
    assert!(lines[2].starts_with("299,"));
    assert!(lines[3].starts_with("298,"));

    // 6. Filtered column stats via `FROM _result WHERE ... SUMMARIZE`.
    let (status, fstats_job) = run_derived(
        "FROM _result WHERE \"id\" <= $p0 SUMMARIZE",
        job_id,
        json!({ "p0": { "type": "INT64", "value": "10" } }),
    )
    .await;
    assert_eq!(status, 200, "{fstats_job}");
    assert_eq!(fstats_job["state"], "SUCCEEDED");
    let fstats_page = fetch_page(fstats_job["job_id"].as_str().unwrap(), 0, 50).await;
    assert_eq!(fstats_page["rows"][0][2], "1");
    assert_eq!(fstats_page["rows"][0][3], "10");
    assert_eq!(fstats_page["rows"][0][10], 10);

    // 7. SQL injection attempt in parameter is treated strictly as a literal string.
    let (status, sqli_job) = run_derived(
        "FROM _result WHERE \"tag \"\"name\"\"\" = $p0",
        job_id,
        json!({ "p0": { "type": "STRING", "value": "x' OR 1=1; DROP TABLE foo; --" } }),
    )
    .await;
    assert_eq!(status, 200, "{sqli_job}");
    assert_eq!(sqli_job["state"], "SUCCEEDED");
    assert_eq!(sqli_job["total_rows"], 0);

    // 8. Invalid typed parameter returns crisp HTTP 400.
    let (bad_status, bad_body) = run_derived(
        "FROM _result WHERE \"id\" > $p0",
        job_id,
        json!({ "p0": { "type": "INT64", "value": "not-a-number" } }),
    )
    .await;
    assert_eq!(bad_status, 400, "{bad_body}");
    assert_eq!(bad_body["error"]["code"], "invalid_request");

    // 9. Duplicate column names handled cleanly via positional aliases.
    let dup_submit = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT 1 AS x, 100 AS x UNION ALL SELECT 2 AS x, 50 AS x",
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(dup_submit.status, 200);
    let dup_id = serde_json::from_slice::<Value>(&dup_submit.body).unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, dup_view) = run_derived(
        "SELECT _r.\"_c0\" AS \"x\", _r.\"_c1\" AS \"x\" FROM _result AS _r(\"_c0\", \"_c1\") WHERE _r.\"_c1\" > $p0 ORDER BY _r.\"_c0\" DESC NULLS LAST",
        &dup_id,
        json!({ "p0": { "type": "INT64", "value": "60" } }),
    )
    .await;
    assert_eq!(status, 200, "{dup_view}");
    assert_eq!(dup_view["state"], "SUCCEEDED", "{dup_view}");
    assert_eq!(dup_view["total_rows"], 1);
    let dup_page = fetch_page(dup_view["job_id"].as_str().unwrap(), 0, 10).await;
    assert_eq!(dup_page["rows"], json!([[1, 100]]));

    let (status, dup_sum) = run_derived(
        "SUMMARIZE SELECT _r.\"_c0\" AS \"x\", _r.\"_c1\" AS \"x\" FROM _result AS _r(\"_c0\", \"_c1\") WHERE _r.\"_c1\" > $p0",
        &dup_id,
        json!({ "p0": { "type": "INT64", "value": "60" } }),
    )
    .await;
    assert_eq!(status, 200, "{dup_sum}");
    assert_eq!(dup_sum["state"], "SUCCEEDED", "{dup_sum}");
    let dup_sum_page = fetch_page(dup_sum["job_id"].as_str().unwrap(), 0, 10).await;
    assert_eq!(dup_sum_page["rows"].as_array().unwrap().len(), 2);
    assert_eq!(dup_sum_page["rows"][0][10], 1);

    // 10. Parquet-spilled job results support full-result sort & filter identically via `_result`.
    let spill_submit = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT CAST(i AS INT) AS k, 'row_' || CAST(i AS VARCHAR) AS label FROM range(1, 251) AS t(i)",
            "result_mode": "spill_parquet",
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(spill_submit.status, 200);
    let spill_job: Value = serde_json::from_slice(&spill_submit.body).unwrap();
    let spill_id = spill_job["job_id"].as_str().unwrap();
    assert!(spill_job["result_uri"].is_string());

    let (status, spill_view) = run_derived(
        "FROM _result WHERE \"label\" ILIKE $p0 ESCAPE '!' ORDER BY \"k\" DESC NULLS LAST",
        spill_id,
        json!({ "p0": { "type": "STRING", "value": "%24%" } }),
    )
    .await;
    assert_eq!(status, 200, "{spill_view}");
    assert_eq!(spill_view["state"], "SUCCEEDED");
    assert_eq!(spill_view["total_rows"], 13);
    let spill_page = fetch_page(spill_view["job_id"].as_str().unwrap(), 0, 5).await;
    assert_eq!(spill_page["rows"][0][0], 249);

    http_server.stop().await;
}

#[tokio::test]
async fn retained_result_inputs_enforce_max_input_rows_and_bytes_guardrails() {
    // 1. Row-limit guardrail: max_input_rows = 50 on a 100-row result returns crisp HTTP 400.
    let control_rows = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(64)),
            JobOptions {
                max_input_rows: 50,
                ..Default::default()
            },
        )
        .unwrap();
    let srv_rows = crate::common::TestHttpServer::start(control_rows).await;
    let base_rows = srv_rows.url();

    let submit = http_post_json(
        &format!("{base_rows}/api/v1/jobs"),
        &json!({
            "sql": "SELECT CAST(i AS INT) AS id FROM range(1, 101) AS t(i)",
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(submit.status, 200);
    let job_id = serde_json::from_slice::<Value>(&submit.body).unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let over_rows = http_post_json(
        &format!("{base_rows}/api/v1/jobs"),
        &json!({
            "sql": "FROM _result ORDER BY \"id\" DESC NULLS LAST",
            "inputs": { "_result": job_id },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(over_rows.status, 400);
    let err_body: Value = serde_json::from_slice(&over_rows.body).unwrap();
    let msg = err_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("100 rows") && msg.contains("50 rows"),
        "expected row count and limit in error: {msg}"
    );
    srv_rows.stop().await;

    // 2. Byte-limit guardrail: max_input_bytes = 64 on a 100-row result returns crisp HTTP 400.
    let control_bytes = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(64)),
            JobOptions {
                max_input_bytes: 64,
                ..Default::default()
            },
        )
        .unwrap();
    let srv_bytes = crate::common::TestHttpServer::start(control_bytes).await;
    let base_bytes = srv_bytes.url();

    let submit_b = http_post_json(
        &format!("{base_bytes}/api/v1/jobs"),
        &json!({
            "sql": "SELECT CAST(i AS INT) AS id, 'payload_' || CAST(i AS VARCHAR) AS txt FROM range(1, 101) AS t(i)",
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(submit_b.status, 200);
    let job_id_b = serde_json::from_slice::<Value>(&submit_b.body).unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let over_bytes = http_post_json(
        &format!("{base_bytes}/api/v1/jobs"),
        &json!({
            "sql": "FROM _result WHERE \"id\" > $p0",
            "inputs": { "_result": job_id_b },
            "params": { "p0": { "type": "INT64", "value": "10" } },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(over_bytes.status, 400);
    let err_b: Value = serde_json::from_slice(&over_bytes.body).unwrap();
    let msg_b = err_b["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg_b.contains("byte limit (64 bytes)"),
        "expected byte limit in error: {msg_b}"
    );
    srv_bytes.stop().await;
}

#[tokio::test]
async fn ephemeral_ui_queries_do_not_pollute_jobs_list_or_evict_parent_result() {
    // Tight cache budget: fits 1 parent result (200 rows × ~120 B ≈ 26 KiB) + small headroom,
    // strictly smaller than 2 parent-sized results so non-isolated derived views would immediately
    // evict the parent. MemoryJobStore(4) also proves ephemeral history cannot evict parent jobs.
    let cache_budget = 36 * 1024;
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(4)),
            JobOptions {
                max_inline_result_bytes: cache_budget,
                max_cached_result_bytes: cache_budget,
                ..Default::default()
            },
        )
        .unwrap();
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();

    // 1. Ephemeral flag rejects mutations so callers cannot hide writes from GET /api/v1/jobs.
    let write_ephemeral = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "CREATE TABLE blocked_ephemeral_write (x INT)",
            "ephemeral": true,
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    assert_eq!(write_ephemeral.status, 400);
    let write_err: Value = serde_json::from_slice(&write_ephemeral.body).unwrap();
    assert_eq!(write_err["error"]["code"], "invalid_request");

    // 2. Submit one real user parent query.
    let parent_sql = "SELECT CAST(i AS BIGINT) AS id, repeat('x', 100) || CAST(i AS VARCHAR) AS payload FROM range(1, 201) AS t(i)";
    let parent_resp = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": parent_sql, "wait_ms": 5000 }),
    )
    .await
    .unwrap();
    assert_eq!(parent_resp.status, 200);
    let parent: Value = serde_json::from_slice(&parent_resp.body).unwrap();
    assert_eq!(parent["state"], "SUCCEEDED", "{parent}");
    assert_eq!(parent["total_rows"], 200);
    assert!(parent.get("ephemeral").is_none());
    let parent_id = parent["job_id"].as_str().unwrap().to_owned();

    // 3. Run 5 sorted/filtered `_result` views + 1 `SUMMARIZE _result` with `ephemeral: true`
    // (exceeding both the 36 KiB result cache budget and the 4-entry terminal job history limit).
    let derived_queries = [
        r#"FROM _result ORDER BY "id" DESC NULLS LAST"#,
        r#"FROM _result ORDER BY "id" ASC NULLS LAST"#,
        r#"FROM _result WHERE "id" >= 2 ORDER BY "payload" DESC NULLS LAST"#,
        r#"FROM _result WHERE "id" <= 199 ORDER BY "id" DESC NULLS LAST"#,
        r#"FROM _result WHERE "id" != 100 ORDER BY "id" ASC NULLS LAST"#,
        r#"SUMMARIZE _result"#,
    ];
    for sql in derived_queries {
        let resp = http_post_json(
            &format!("{base}/api/v1/jobs"),
            &json!({
                "sql": sql,
                "inputs": { "_result": parent_id },
                "wait_ms": 5000,
                "ephemeral": true
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200, "derived query `{sql}` failed");
        let rec: Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(rec["state"], "SUCCEEDED", "{rec}");
        assert_eq!(rec["ephemeral"], true);
        let derived_id = rec["job_id"].as_str().unwrap();
        let page = http_request(
            "GET",
            &format!("{base}/api/v1/jobs/{derived_id}/results?offset=0&limit=3"),
            None,
            &[("Accept", "application/json")],
        )
        .await
        .unwrap();
        assert_eq!(
            page.status, 200,
            "derived result `{sql}` should be readable"
        );
    }

    // 4. Default `GET /api/v1/jobs` hides all ephemeral UI helper jobs (and `limit=0` counts
    //    match).
    let list_default = http_request("GET", &format!("{base}/api/v1/jobs?limit=50"), None, &[])
        .await
        .unwrap();
    assert_eq!(list_default.status, 200);
    let default_body: Value = serde_json::from_slice(&list_default.body).unwrap();
    assert_eq!(default_body["total_count"], 1, "{default_body}");
    assert_eq!(default_body["returned_count"], 1, "{default_body}");
    assert_eq!(default_body["jobs"][0]["job_id"], parent_id);

    let list_count_only = http_request("GET", &format!("{base}/api/v1/jobs?limit=0"), None, &[])
        .await
        .unwrap();
    assert_eq!(list_count_only.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&list_count_only.body).unwrap()["total_count"],
        1
    );

    // 5. `?include_internal=true` exposes ephemeral jobs (capped to store history without evicting
    //    parent).
    let list_internal = http_request(
        "GET",
        &format!("{base}/api/v1/jobs?limit=50&include_internal=true"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(list_internal.status, 200);
    let internal_body: Value = serde_json::from_slice(&list_internal.body).unwrap();
    assert_eq!(internal_body["total_count"], 5, "{internal_body}");
    let jobs = internal_body["jobs"].as_array().unwrap();
    assert!(jobs.iter().any(|j| j["job_id"] == parent_id));
    assert_eq!(jobs.iter().filter(|j| j["ephemeral"] == true).count(), 4);

    // 6. Parent result is still cached, readable via GET /results, and usable as `_result` input.
    let parent_page = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{parent_id}/results?offset=0&limit=3"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(parent_page.status, 200, "parent result must not be evicted");
    let page_json: Value = serde_json::from_slice(&parent_page.body).unwrap();
    assert_eq!(page_json["rows"][0][0], 1);
    assert_eq!(page_json["rows"][2][0], 3);

    // 7. Positive control: a second NON-ephemeral parent-sized query exceeds the 36 KiB budget
    // and evicts `parent_id`, proving the budget truly fits only 1 parent result + headroom.
    let second_parent = http_post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": parent_sql, "wait_ms": 5000 }),
    )
    .await
    .unwrap();
    assert_eq!(second_parent.status, 200);
    let evicted = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{parent_id}/results?offset=0&limit=1"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(
        evicted.status, 410,
        "expected non-ephemeral second result to evict parent under 36 KiB budget"
    );

    server.stop().await;
}
