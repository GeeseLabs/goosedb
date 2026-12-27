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

//! Coordinator readiness, request isolation, and worker drain.

use std::path::Path;
use std::sync::Arc;

use asyncband::shutdown as async_shutdown;
use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::RoutingMode;
use goose_control::http_request;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::json;

use crate::common;
use crate::parquet_fixture::batch_from_columns;

struct FullCoord {
    control: ControlPlane,
    http_url: String,
    shutdown: Option<async_shutdown::Shutdown>,
    http_handle: Option<tokio::task::JoinHandle<()>>,
}

impl FullCoord {
    async fn start(
        auth_token: Option<&str>,
        scale_out_threshold_bytes: u64,
        allow_local_paths: bool,
    ) -> Self {
        let mut control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths,
            mode: "coordinator".into(),
            scale_out_threshold_bytes,
            num_threads: 2,
            ..Default::default()
        });
        if let Some(tok) = auth_token {
            let opts = JobOptions {
                auth: Some(BearerToken::new(tok.to_owned()).unwrap()),
                cluster_auth: BearerToken::new("worker-fixture".into()).unwrap().into(),
                ..Default::default()
            };
            control = control
                .with_job_store(Arc::new(MemoryJobStore::new(64)), opts)
                .unwrap();
        }

        let http_server = HttpControlServer::bind("127.0.0.1:0", control.clone())
            .await
            .expect("bind http");
        let bound_http = http_server.local_addr();
        let http_url = format!("http://{bound_http}");
        control.set_coordinator_http_url(http_url.clone());

        let (shutdown, guard) = async_shutdown::new();
        let watch_http = guard.watch();
        let http_handle = tokio::spawn(async move {
            let _ = http_server.serve(watch_http).await;
        });
        Self {
            control,
            http_url,
            shutdown: Some(shutdown),
            http_handle: Some(http_handle),
        }
    }

    async fn stop(mut self) {
        if let Some(s) = self.shutdown.take() {
            s.request_shutdown();
        }
        if let Some(h) = self.http_handle.take() {
            let _ = h.await;
        }
    }
}

fn write_sample_parquet(path: &Path, start_id: i64, rows: usize) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("grp", DataType::Utf8, false),
    ]));
    let ids: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Int64(start_id + i as i64))
        .collect();
    let amounts: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Int64((i as i64 % 10) + 1))
        .collect();
    let grps: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("g{}", i % 4)))
        .collect();
    let batch = batch_from_columns(&schema, &[&ids, &amounts, &grps], rows);
    goose_io::write_parquet_file(path, &schema, &[batch], 1024).unwrap();
}

#[tokio::test]
async fn active_coordinators_keep_http_batches_isolated() {
    let a = FullCoord::start(Some("test-password"), 1, false).await;
    let b = FullCoord::start(Some("test-password"), 1, false).await;
    let initial = crate::common::workspace(
        r#"[catalogs.shared]
type="sample"
dataset="market""#,
    );
    let auth = [("Authorization", "Bearer test-password")];
    for coordinator in [&a, &b] {
        coordinator
            .control
            .reload_workspace(None, Some(&initial))
            .unwrap();
        let url = format!("{}/api/v1/jobs", coordinator.http_url);
        for with_workspace in [true, false] {
            let mut request = json!({"sql":"SHOW CATALOGS"});
            if with_workspace {
                request["workspace"] = json!({"auth":{"isolated":{"type":"bearer","token":{"literal":"sample-value"}}},"catalogs":{"private_data":{"type":"sample","dataset":"tpch"}}});
            }
            let response = http_request(
                "POST",
                &url,
                Some(&serde_json::to_vec(&request).unwrap()),
                &auth,
            )
            .await
            .unwrap();
            assert_eq!(
                response.status,
                200,
                "{}",
                String::from_utf8_lossy(&response.body)
            );
            let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            let page = crate::common::job_rows(&url, body["job_id"].as_str().unwrap(), &auth).await;
            let rows = page.as_array().unwrap();
            assert!(rows.iter().any(|r| r[0] == "shared"));
            assert_eq!(rows.iter().any(|r| r[0] == "private_data"), with_workspace);
            assert!(!String::from_utf8_lossy(&response.body).contains("sample-value"));
        }
    }
    a.control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(
                r#"[catalogs.replacement]
type="sample"
dataset="market""#,
            )),
        )
        .unwrap();
    assert!(
        a.control
            .reload_workspace(
                None,
                Some(&crate::common::workspace("[defaults]\ncatalog='missing'"))
            )
            .is_err()
    );
    assert!(
        a.control
            .session_overlay()
            .execute_sql("SHOW CATALOGS", Some(10))
            .unwrap()
            .rows
            .iter()
            .any(|r| r[0] == "replacement")
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn health_probes_show_drain_and_worker_discovery_uses_auth() {
    let c = FullCoord::start(Some("test-password"), 1, false).await;
    let get = |path: &str| format!("{}{path}", c.http_url);
    for path in ["/healthz", "/readyz"] {
        assert_eq!(
            http_request("GET", &get(path), None, &[])
                .await
                .unwrap()
                .status,
            200
        );
    }
    let probe = http_request("GET", &get("/healthz"), None, &[])
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&probe.body).unwrap();
    assert_eq!(body, json!({"status":"ok","draining":false}));
    let path = get("/api/v1/internal/worker/bootstrap");
    assert_eq!(
        http_request("GET", &path, None, &[]).await.unwrap().status,
        401
    );
    let boot = goose_control::discover_worker_bootstrap(
        std::slice::from_ref(&c.http_url),
        Some("worker-fixture"),
    )
    .await
    .unwrap();
    assert_eq!(
        boot.coordinator_http_url.as_deref(),
        Some(c.http_url.as_str())
    );
    c.control.begin_drain();
    assert_eq!(
        http_request("GET", &get("/readyz"), None, &[])
            .await
            .unwrap()
            .status,
        503
    );
    assert_eq!(
        http_request("GET", &get("/healthz"), None, &[])
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        http_request("GET", &get("/healthz/leader"), None, &[])
            .await
            .unwrap()
            .status,
        404
    );
    c.stop().await;
}

#[tokio::test]
async fn inflight_query_finishes_during_coordinator_drain() {
    let tmp = std::env::temp_dir().join(format!(
        "goose_gateway_handoff_drain_{}",
        goose_control::now_epoch_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    // Create 4 Parquet files so distributed queries execute across the worker with
    // non-trivial stage work.
    let mut parts = Vec::new();
    for i in 0..4 {
        let p = tmp.join(format!("part_{i}.parquet"));
        write_sample_parquet(&p, i * 15_000 + 1, 15_000);
        parts.push(p);
    }

    let c_a = FullCoord::start(None, 1, true).await;
    c_a.control
        .catalog
        .register_parquet("roll_sales", parts)
        .unwrap();

    let mut worker = crate::common::registered_worker(&c_a.control, "roll-worker", None);

    // Warm the distributed route.
    let warm = c_a
        .control
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(amount) FROM roll_sales GROUP BY grp",
            Some(10),
        )
        .unwrap();
    assert_eq!(warm.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(warm.total_rows, 4);

    // Start work before marking the coordinator as draining.
    let ctrl_a = c_a.control.clone();
    let inflight = tokio::task::spawn_blocking(move || {
        ctrl_a.execute_sql(
            "SELECT grp, COUNT(*), SUM(amount), MIN(id), MAX(id) FROM roll_sales GROUP BY grp ORDER BY grp",
            Some(10),
        )
    });

    c_a.control.begin_drain();
    let inflight_res = inflight
        .await
        .unwrap()
        .expect("in-flight query must complete");
    assert_eq!(inflight_res.total_rows, 4);

    assert_eq!(
        http_request("GET", &format!("{}/readyz", c_a.http_url), None, &[])
            .await
            .unwrap()
            .status,
        503
    );
    assert_eq!(
        http_request("GET", &format!("{}/healthz", c_a.http_url), None, &[])
            .await
            .unwrap()
            .status,
        200
    );
    worker.begin_drain();
    worker.stop();
    c_a.stop().await;
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn mounted_catalog_is_visible_to_http() {
    use goose_control::http_post_json;

    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let db = root.join("ledger");
    let lake = root.join("warehouse");
    std::fs::create_dir_all(&db).unwrap();
    std::fs::create_dir_all(&lake).unwrap();
    let coordinator = FullCoord::start(None, 1, false).await;
    let dead_rest = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_address = dead_rest.local_addr().unwrap();
    drop(dead_rest);
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = requests.clone();
    let empty_catalog = common::mock_rest::MockIcebergRestServer::start(move |_, _, path, _| {
        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let payload = match path {
            "/v1/namespaces" => r#"{"namespaces":[["empty"]]}"#,
            "/v1/namespaces/empty/tables" => r#"{"identifiers":[]}"#,
            _ => r#"{"defaults":{},"overrides":{}}"#,
        };
        (200, payload.to_owned())
    })
    .await;
    let empty_address = empty_catalog.addr;
    coordinator
        .control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(&format!(
                r#"[defaults]
catalog="ledger"
[catalogs.ledger]
type="directory"
uri='{}'
read_only=false
[catalogs.lake]
type="directory"
uri='{}'
read_only=false
[catalogs.reachable]
type="iceberg_rest"
uri="http://{empty_address}"
read_only=false
[catalogs.unreachable]
type="iceberg_rest"
uri="http://{dead_address}"
read_only=false"#,
                db.display(),
                lake.display()
            ))),
        )
        .unwrap();
    let session = coordinator.control.session_overlay();
    session
        .execute_sql(
            &format!(
                "CREATE TABLE events USING ICEBERG LOCATION '{}' AS SELECT 42 AS id",
                lake.join("events").display()
            ),
            None,
        )
        .unwrap();
    session
        .execute_sql(
            "CREATE TABLE ledger.entries USING GOOSE AS SELECT 7 AS id",
            None,
        )
        .unwrap();
    let base = &coordinator.http_url;
    let get = |path: &str| format!("{base}{path}");
    let retired_tables = http_request("GET", &get("/api/v1/tables"), None, &[])
        .await
        .unwrap();
    assert_eq!(retired_tables.status, 404);
    let catalogs_resp = http_post_json(
        &get("/api/v1/query"),
        &json!({"sql": "SELECT catalog_name FROM system.catalogs", "ephemeral": true}),
    )
    .await
    .unwrap();
    assert_eq!(catalogs_resp.status, 200);
    let catalogs_json: serde_json::Value = serde_json::from_slice(&catalogs_resp.body).unwrap();
    let cat_names: Vec<&str> = catalogs_json["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_str().unwrap())
        .collect();
    for expected_cat in ["ledger", "lake", "reachable", "unreachable"] {
        assert!(
            cat_names.contains(&expected_cat),
            "expected {expected_cat} in system.catalogs: {cat_names:?}"
        );
    }
    let tables_resp = http_post_json(
        &get("/api/v1/query"),
        &json!({"sql": "SELECT catalog_name, table_name FROM system.tables", "ephemeral": true}),
    )
    .await
    .unwrap();
    assert_eq!(tables_resp.status, 200);
    let tables_json: serde_json::Value = serde_json::from_slice(&tables_resp.body).unwrap();
    let tbl_pairs: Vec<(&str, &str)> = tables_json["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r[0].as_str().unwrap(), r[1].as_str().unwrap()))
        .collect();
    assert!(tbl_pairs.contains(&("ledger", "entries")));
    assert!(tbl_pairs.contains(&("lake", "events")));
    let show = crate::common::run_job(
        &get("/api/v1/jobs"),
        &json!({"sql": "SHOW TABLES FROM lake"}),
    )
    .await
    .unwrap();
    let show: serde_json::Value = serde_json::from_slice(&show.body).unwrap();
    assert!(
        show["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row[0] == "events")
    );
    let seen = requests.load(std::sync::atomic::Ordering::Relaxed);
    for (typo, expected, col) in [
        ("ledger.entries2", "ledger.entries", 22),
        ("lake.event", "lake.events", 20),
        ("sample.tpch.lineite", "sample.tpch.lineitem", 27),
    ] {
        let err = session
            .describe_sql_schema(&format!("SELECT * FROM {typo}"))
            .unwrap_err();
        assert_eq!(
            err.message,
            format!("Table '{typo}' not found. Did you mean '{expected}'? at line 1, column {col}"),
            "{err}"
        );
    }
    let query = "SELECT table_name FROM information_schema.tables";
    assert_eq!(
        session.describe_sql_schema(query).unwrap().unwrap().len(),
        1
    );
    session
        .execute_sql(&format!("EXPLAIN {query}"), None)
        .unwrap();
    assert_eq!(
        requests.load(std::sync::atomic::Ordering::Relaxed),
        seen,
        "schema inspection accessed the REST catalog"
    );
    for (sql, col, expected) in [
        ("SHOW CATALOGS", 0, "sample"),
        ("SHOW SCHEMAS IN sample", 1, "tpch"),
        ("SHOW SCHEMAS FROM reachable", 1, "empty"),
        (
            "SELECT * FROM information_schema.tables WHERE table_catalog = 'sample' AND table_name = 'nation'",
            0,
            "sample",
        ),
        (
            "SELECT column_name FROM information_schema.columns WHERE table_catalog = 'ledger' AND table_name = 'entries'",
            0,
            "id",
        ),
    ] {
        let response = crate::common::run_job(&get("/api/v1/jobs"), &json!({"sql": sql}))
            .await
            .unwrap();
        let page: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert!(
            page["rows"]
                .as_array()
                .is_some_and(|rows| rows.iter().any(|r| r[col] == expected)),
            "{sql}: {page}"
        );
    }
    for (cat_name, tbl_name, name, format) in [
        ("ledger", "entries", "ledger.entries", "goose"),
        ("lake", "events", "lake.events", "iceberg"),
    ] {
        let fmt_resp = http_post_json(
            &get("/api/v1/query"),
            &json!({
                "sql": format!(
                    "SELECT format FROM system.tables WHERE catalog_name = '{cat_name}' AND table_name = '{tbl_name}'"
                ),
                "ephemeral": true
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            fmt_resp.status,
            200,
            "{}",
            String::from_utf8_lossy(&fmt_resp.body)
        );
        let fmt_json: serde_json::Value = serde_json::from_slice(&fmt_resp.body).unwrap();
        assert_eq!(fmt_json["rows"], json!([[format]]));

        let desc_resp = http_post_json(
            &get("/api/v1/query"),
            &json!({"sql": format!("DESCRIBE {name}"), "ephemeral": true}),
        )
        .await
        .unwrap();
        assert_eq!(desc_resp.status, 200);
        let desc_json: serde_json::Value = serde_json::from_slice(&desc_resp.body).unwrap();
        assert!(!desc_json["rows"].as_array().unwrap().is_empty());

        if format == "iceberg" {
            let report = crate::common::run_job(
                &get("/api/v1/jobs"),
                &json!({"sql":format!("OPTIMIZE TABLE {name} WITH (DRY_RUN true)")}),
            )
            .await
            .unwrap();
            assert_eq!(
                report.status,
                200,
                "{}",
                String::from_utf8_lossy(&report.body)
            );
            let report: serde_json::Value = serde_json::from_slice(&report.body).unwrap();
            assert_eq!(report["rows"][0][1], format);
            assert_eq!(report["rows"][0][6], true);
        }
    }
    coordinator
        .control
        .reload_workspace(
            None,
            Some(&crate::common::workspace(&format!(
                r#"[catalogs.lake]
type="directory"
uri='{}'
read_only=true"#,
                lake.display()
            ))),
        )
        .unwrap();
    let refused = crate::common::run_job(
        &get("/api/v1/jobs"),
        &json!({"sql":"OPTIMIZE TABLE lake.events"}),
    )
    .await
    .unwrap();
    assert_eq!(refused.status, 403);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&refused.body).unwrap()["error"]["code"],
        "access_denied"
    );
    let retired = http_post_json(&get("/api/v1/tables/lake.events/compact"), &json!({}))
        .await
        .unwrap();
    assert_eq!(retired.status, 404);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&retired.body).unwrap()["error"]["code"],
        "not_found"
    );
    coordinator.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}
