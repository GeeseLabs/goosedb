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
use goose_io::caching::CachingObjectStore;
use goose_io::caching::LocalFileStore;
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

    // 4. List tables
    let tbls = http_request("GET", &format!("{base}/api/v1/tables"), None, &[])
        .await
        .unwrap();
    assert_eq!(tbls.status, 200);
    let tbls_json: Value = serde_json::from_slice(&tbls.body).unwrap();
    assert_eq!(tbls_json["tables"].as_array().unwrap().len(), 2);
    assert_eq!(
        tbls_json["catalogs"]["sample"],
        json!(bare.catalogs["sample"])
    );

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
        "/api/v1/query",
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
        "workspace-drawer",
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
        "/api/v1/tables",
        "btn-cancel-sql",
        "export-jsonl",
        "export-csv",
        "EXPLAIN ANALYZE CALL sample_query('tpch', 6)",
        "data-job-prev",
        "data-job-next",
        "goose.connect(\"",
        "Open workspace",
        "OPTIMIZE TABLE",
        "managed_memory_bytes",
        "managed_memory_limit_bytes",
        "l1_hits",
        "l2_hits",
        "l2_misses",
        "read_goose('/data/app.goose', 'events')",
        "information_schema.tables ORDER BY 1, 2, 3",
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
        !html.contains("/api/v1/internal/worker/"),
        "Console worker actions must use the client-admin API"
    );

    for retired_ep in ["/api/v1/pgo", "/api/v1/telemetry/summary"] {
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
        "/api/v1/tables",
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
                    "max_cell_input_rows": 1_000_000,
                    "max_cell_input_bytes": 134_217_728,
                    "notebooks_enabled": false,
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
            "max_cell_input_rows": 1_000_000,
            "max_cell_input_bytes": 134_217_728,
            "notebooks_enabled": false,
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
async fn validate_workspace_returns_goosefile_plan_without_opening_mounts() {
    let control = ControlPlane::new(ControlPlaneConfig::default());
    let http_server = crate::common::TestHttpServer::start(control).await;
    let url = format!("{}/api/v1/workspaces/validate", http_server.url());

    let dsl = r#"[catalogs.lake]
type="directory"
uri="s3://demo-bucket/warehouse"
[catalogs.tpch]
type="sample"
dataset="tpch""#;
    let ok = http_post_json(&url, &json!(dsl)).await.unwrap();
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    let body: Value = serde_json::from_slice(&ok.body).unwrap();
    assert_eq!(body["declarations"], 2);
    assert_eq!(
        body["plan"]["mounts"][0]["uri"],
        "s3://demo-bucket/warehouse"
    );
    assert_eq!(body["plan"]["mounts"][1]["name"], "tpch");
    assert!(
        body["formatted"]
            .as_str()
            .unwrap()
            .contains("[catalogs.lake]")
    );
    let bad = http_post_json(&url, &json!("mount = broken"))
        .await
        .unwrap();
    assert_eq!(bad.status, 400);

    http_server.stop().await;
}

#[tokio::test]
async fn job_column_stats_computes_exact_full_result_aggregates() {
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

    let stats_resp = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/column-stats"),
        &json!({}),
    )
    .await
    .unwrap();
    assert_eq!(
        stats_resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&stats_resp.body)
    );
    let stats: Value = serde_json::from_slice(&stats_resp.body).unwrap();
    assert_eq!(stats["total_rows"], 2000);
    let cols = stats["columns"].as_array().unwrap();
    assert_eq!(cols.len(), 2);
    // Exact full-result numeric aggregates (not just first page)
    assert_eq!(cols[0]["name"], "id");
    assert_eq!(cols[0]["distinct"], 2000);
    assert_eq!(cols[0]["min"], "0");
    assert_eq!(cols[0]["max"], "1999");
    // The average of 0..=1999 is exactly representable and its integer sum is exact.
    assert_eq!(cols[0]["avg"], json!(999.5));
    let hist = cols[0]["histogram"].as_array().unwrap();
    assert_eq!(hist.len(), 12);
    let hist_sum: u64 = hist.iter().map(|b| b["count"].as_u64().unwrap()).sum();
    assert_eq!(hist_sum, 2000);
    // String column has top_values and omits meaningless min/max
    assert_eq!(cols[1]["name"], "parity");
    assert_eq!(cols[1]["distinct"], 2);
    assert!(cols[1].get("min").is_none());
    assert!(cols[1].get("max").is_none());
    assert_eq!(cols[1]["top_values"].as_array().unwrap().len(), 2);

    http_server.stop().await;
}

#[tokio::test]
async fn job_results_server_side_full_result_sort_and_filter_across_pages() {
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
    assert_eq!(
        submit.status,
        200,
        "{}",
        String::from_utf8_lossy(&submit.body)
    );
    let job: Value = serde_json::from_slice(&submit.body).unwrap();
    let job_id = job["job_id"].as_str().unwrap();
    assert_eq!(job["total_rows"], 300);

    // 1. Sort descending by `score` (column_index=1) across ALL 300 rows (page 1 only has 50 rows).
    // Global max is at i=299 (299*10 + 299%7 = 2995); i=300 has score=NULL and MUST sort NULLS
    // LAST!
    let sort_desc = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 0,
            "limit": 50,
            "sort": { "column_index": 1, "direction": "desc" },
            "filters": []
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        sort_desc.status,
        200,
        "{}",
        String::from_utf8_lossy(&sort_desc.body)
    );
    let desc_body: Value = serde_json::from_slice(&sort_desc.body).unwrap();
    assert_eq!(desc_body["total_rows"], 300);
    assert_eq!(desc_body["source_total_rows"], 300);
    assert_eq!(desc_body["row_count"], 50);
    let desc_rows = desc_body["rows"].as_array().unwrap();
    assert_eq!(desc_rows[0][0], 299);
    assert_eq!(desc_rows[0][1], 2995);

    // Verify NULLS LAST at the tail page of DESC sort (offset=270..300 are the 30 NULL rows).
    let desc_tail = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 270,
            "limit": 50,
            "sort": { "column_index": 1, "direction": "desc" },
            "filters": []
        }),
    )
    .await
    .unwrap();
    assert_eq!(desc_tail.status, 200);
    let tail_body: Value = serde_json::from_slice(&desc_tail.body).unwrap();
    assert_eq!(tail_body["row_count"], 30);
    for row in tail_body["rows"].as_array().unwrap() {
        assert!(row[1].is_null(), "expected NULLS LAST in DESC sort: {row}");
    }

    // 2. Verify NULLS LAST in ASC sort too (first row is i=1 -> score=11; tail rows are NULL).
    let sort_asc = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 0,
            "limit": 10,
            "sort": { "column_index": 1, "direction": "asc" },
            "filters": []
        }),
    )
    .await
    .unwrap();
    assert_eq!(sort_asc.status, 200);
    let asc_body: Value = serde_json::from_slice(&sort_asc.body).unwrap();
    assert_eq!(asc_body["rows"][0][0], 1);
    assert_eq!(asc_body["rows"][0][1], 11);

    // 3. Compound filters: case-insensitive `contains` on special-quoted column + numeric `gte` +
    //    `is_not_null` + DESC sort.
    let filtered = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 0,
            "limit": 100,
            "sort": { "column_index": 0, "direction": "desc" },
            "filters": [
                { "column_index": 2, "op": "contains", "value": "ALPHA-" },
                { "column_index": 0, "op": "gte", "value": "250" },
                { "column_index": 1, "op": "is_not_null" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        filtered.status,
        200,
        "{}",
        String::from_utf8_lossy(&filtered.body)
    );
    let filtered_body: Value = serde_json::from_slice(&filtered.body).unwrap();
    // Multiples of 3 in 250..=300 excluding multiples of 10:
    // 252,255,258,261,264,267,273,276,279,282,285,288,291,294,297 -> 15 rows (270 and 300 excluded
    // as NULL).
    assert_eq!(filtered_body["total_rows"], 15);
    assert_eq!(filtered_body["source_total_rows"], 300);
    let frows = filtered_body["rows"].as_array().unwrap();
    assert_eq!(frows[0][0], 297);
    assert_eq!(frows[14][0], 252);

    // 4. `is_null` filter + decimal `gt` filter.
    let null_filtered = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 0,
            "limit": 100,
            "filters": [
                { "column_index": 1, "op": "is_null" },
                { "column_index": 3, "op": "gt", "value": "100.0" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(null_filtered.status, 200);
    let null_body: Value = serde_json::from_slice(&null_filtered.body).unwrap();
    // i in {210, 220, ..., 300} -> 10 rows (amount = i/2 > 100 => i > 200).
    assert_eq!(null_body["total_rows"], 10);

    // 5. Export active sorted/filtered view as CSV via POST /results with Accept: text/csv.
    let csv_body = serde_json::to_vec(&json!({
        "sort": { "column_index": 0, "direction": "desc" },
        "filters": [
            { "column_index": 0, "op": "gte", "value": "298" }
        ]
    }))
    .unwrap();
    let csv_resp = http_request(
        "POST",
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        Some(&csv_body),
        &[("Content-Type", "application/json"), ("Accept", "text/csv")],
    )
    .await
    .unwrap();
    assert_eq!(csv_resp.status, 200);
    let csv_text = String::from_utf8(csv_resp.body).unwrap();
    let lines: Vec<&str> = csv_text.lines().collect();
    assert_eq!(lines.len(), 4); // header + 300, 299, 298
    assert!(lines[1].starts_with("300,"));
    assert!(lines[2].starts_with("299,"));
    assert!(lines[3].starts_with("298,"));

    // 6. Filtered full-result column stats reflect only matching rows.
    let stats_resp = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/column-stats"),
        &json!({
            "sort": { "column_index": 0, "direction": "desc" },
            "filters": [
                { "column_index": 0, "op": "lte", "value": "10" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(stats_resp.status, 200);
    let stats_body: Value = serde_json::from_slice(&stats_resp.body).unwrap();
    assert_eq!(stats_body["total_rows"], 10);
    assert_eq!(stats_body["columns"][0]["min"], "1");
    assert_eq!(stats_body["columns"][0]["max"], "10");

    // 7. Original source job remains untouched and never polluted with extra jobs.
    let orig = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/results?offset=0&limit=5"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(orig.status, 200);
    let orig_body: Value = serde_json::from_slice(&orig.body).unwrap();
    assert_eq!(orig_body["rows"][0][0], 1);

    // 8. SQL injection attempt in filter value is treated safely as a literal and never executed.
    let sqli = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "filters": [
                { "column_index": 2, "op": "eq", "value": "x' OR 1=1; DROP TABLE foo; --" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(sqli.status, 200);
    let sqli_body: Value = serde_json::from_slice(&sqli.body).unwrap();
    assert_eq!(sqli_body["total_rows"], 0);

    // 9. Invalid typed filter value returns crisp 400 error.
    let bad = http_post_json(
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        &json!({
            "filters": [
                { "column_index": 0, "op": "gt", "value": "not-a-number" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(bad.status, 400);

    // 10. Parquet-spilled job results support full-result sort & filter identically.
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

    let spill_view = http_post_json(
        &format!("{base}/api/v1/jobs/{spill_id}/results"),
        &json!({
            "offset": 0,
            "limit": 5,
            "sort": { "column": "k", "direction": "desc" },
            "filters": [
                { "column": "label", "op": "contains", "value": "24" }
            ]
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        spill_view.status,
        200,
        "{}",
        String::from_utf8_lossy(&spill_view.body)
    );
    let spill_body: Value = serde_json::from_slice(&spill_view.body).unwrap();
    // Matches: 24, 124, 224, 240..=249 -> 13 rows; global max in DESC is 249.
    assert_eq!(spill_body["total_rows"], 13);
    assert_eq!(spill_body["rows"][0][0], 249);

    // 11. Run > MAX_VIEW_CACHE_ENTRIES (20) distinct views on the Parquet-spilled job to exercise
    //     LRU eviction cleanly.
    for threshold in 1..=20 {
        let resp = http_post_json(
            &format!("{base}/api/v1/jobs/{spill_id}/results"),
            &json!({
                "offset": 0,
                "limit": 3,
                "sort": { "column": "k", "direction": "asc" },
                "filters": [
                    { "column": "k", "op": "gte", "value": threshold.to_string() }
                ]
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        let body: Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["total_rows"], 251 - threshold);
        assert_eq!(body["rows"][0][0], threshold);
    }

    http_server.stop().await;
}

#[tokio::test]
async fn job_results_server_view_enforces_max_input_rows_and_bytes_guardrails() {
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
        &format!("{base_rows}/api/v1/jobs/{job_id}/results"),
        &json!({
            "offset": 0,
            "limit": 10,
            "sort": { "column": "id", "direction": "desc" },
            "filters": []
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
        &format!("{base_bytes}/api/v1/jobs/{job_id_b}/results"),
        &json!({
            "offset": 0,
            "limit": 10,
            "filters": [{ "column": "id", "op": "gt", "value": "10" }]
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
