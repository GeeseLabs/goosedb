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

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::ResultCacheConfig;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_dataframe::SessionContext;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use serde_json::Value;
use serde_json::json;

use crate::common::TestHttpServer;
use crate::common::mock_s3;
use crate::common::sales::encode_sales_parquet;

fn cached_control() -> ControlPlane {
    ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 1,
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    })
}

/// Runs `sql` in its own session, as the server does for each request.
fn total(control: &ControlPlane, sql: &str) -> (Value, bool) {
    let result = control
        .session_overlay()
        .execute_sql(sql, Some(10))
        .unwrap();
    assert!(!result.result_cache_hit || result.bytes_scanned == 0);
    (
        json!([result.columns, result.rows]),
        result.result_cache_hit,
    )
}

/// The first run misses, the repeat returns the same schema and rows from the cache.
fn assert_cached(control: &ControlPlane, sql: &str, expected: i64) {
    let (fresh, hit) = total(control, sql);
    assert!(!hit, "stale or shared entry for {sql}");
    assert_eq!(fresh[1], json!([[expected]]), "{sql}");
    assert_eq!(total(control, sql), (fresh, true), "{sql}");
}

fn replace(path: &Path, amounts: &[i64]) {
    let ids: Vec<i64> = (0..amounts.len() as i64).collect();
    let next = path.with_extension("next");
    std::fs::write(&next, encode_sales_parquet(&ids, amounts)).unwrap();
    std::fs::rename(next, path).unwrap();
}

#[test]
fn cache_follows_text_appends_and_workspace_shards() {
    let dir = tempfile::tempdir().unwrap();
    let control = cached_control();
    let csv = dir.path().join("events.csv");
    std::fs::write(&csv, "amount\n1\n").unwrap();
    replace(&dir.path().join("first.parquet"), &[1]);
    let spec = crate::common::workspace(&format!(
        "[tables.shards]\nuri = {}\nformat = 'parquet'\n",
        json!(dir.path().join("*.parquet"))
    ));
    control.reload_workspace(None, Some(&spec)).unwrap();
    let control = control.session_overlay();
    control
        .catalog
        .register_text_locations(
            "events",
            vec![csv.display().to_string()],
            Default::default(),
        )
        .unwrap();
    let mut file = std::fs::OpenOptions::new().append(true).open(&csv).unwrap();
    for (next, expected) in [(1, 1), (2, 3), (3, 6)] {
        if next > 1 {
            writeln!(file, "{next}").unwrap();
            replace(&dir.path().join(format!("{next}.parquet")), &[next]);
        }
        for table in ["events", "shards"] {
            let sql = format!("SELECT SUM(amount) FROM {table}");
            for hit in [false, true] {
                let result = control.execute_sql(&sql, Some(10)).unwrap();
                assert_eq!(result.rows, [[json!(expected)]], "{sql}");
                assert_eq!(result.result_cache_hit, hit, "{sql}");
            }
        }
    }
}

#[test]
fn external_changes_invalidate_every_source_kind() {
    let dir = tempfile::tempdir().unwrap();
    let control = cached_control();
    let files = dir.path().join("lake");
    std::fs::create_dir(&files).unwrap();
    let sales = files.join("sales.parquet");
    replace(&sales, &[1, 2]);
    let spec = crate::common::workspace(&format!(
        "[catalogs.lake]\ntype = \"directory\"\nuri = {}\n",
        json!(files)
    ));
    control.reload_workspace(None, Some(&spec)).unwrap();
    control
        .catalog
        .register_parquet("sales", vec![sales.clone()])
        .unwrap();
    let queries = [
        "SELECT SUM(amount) AS s FROM sales".to_owned(),
        "SELECT SUM(amount) AS s FROM lake.sales".to_owned(),
        format!("SELECT SUM(amount) AS s FROM '{}'", sales.display()),
        format!(
            "SELECT SUM(amount) AS s FROM '{}/*.parquet'",
            files.display()
        ),
    ];
    // The second version differs only in its values, so its length may not change.
    for (amounts, expected) in [(&[1, 2][..], 3), (&[1, 4], 5), (&[1, 4, 6], 11)] {
        replace(&sales, amounts);
        for sql in &queries {
            assert_cached(&control, sql, expected);
        }
    }
    replace(&files.join("more.parquet"), &[100]);
    assert_cached(&control, &queries[3], 111);

    // Another writer advances the Iceberg table, so no commit runs on this coordinator.
    let location = dir.path().join("items").to_string_lossy().into_owned();
    let mut writer = SessionContext::new();
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE items USING ICEBERG LOCATION '{location}' AS SELECT 5 AS amount"
        ))
        .unwrap();
    control
        .catalog
        .register_iceberg_location("items", &location, None, Default::default())
        .unwrap();
    let items = "SELECT SUM(amount) AS s FROM items";
    assert_cached(&control, items, 5);
    writer
        .execute_etl_sql("INSERT INTO items SELECT 7 AS amount")
        .unwrap();
    assert_cached(&control, items, 12);

    let stats = control.result_cache_stats();
    let metrics = control.prometheus_metrics();
    for line in [
        format!("goose_result_cache_hits_total {}\n", stats.hits),
        format!("goose_result_cache_misses_total {}\n", stats.misses),
        format!("goose_result_cache_bytes {}\n", stats.bytes),
    ] {
        assert!(metrics.contains(&line), "{line}");
    }
    assert_eq!((stats.hits, stats.misses), (15, 15));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_etags_and_invalidation_fence_running_queries() {
    // Large incompressible columns keep the data out of the footer read.
    let encode = |seed: i64| {
        let ids: Vec<i64> = (0..200_000).collect();
        let amounts: Vec<i64> = ids
            .iter()
            .map(|id| (id + seed).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64) >> 20)
            .collect();
        (amounts.iter().sum(), encode_sales_parquet(&ids, &amounts))
    };
    let store = Arc::new(mock_s3::MockS3Server::default());
    let (first, bytes): (i64, _) = encode(1);
    store.insert("lake/sales.parquet", bytes);
    let (addr, shutdown, task) = mock_s3::start(store.clone(), "bucket", None).await;
    let control = cached_control();
    let sql = "SELECT SUM(amount) AS s FROM sales";
    let plane = control.clone();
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
        plane
            .catalog
            .register_parquet_locations(
                "sales",
                vec!["s3://bucket/lake/sales.parquet".into()],
                credentials,
            )
            .unwrap();
    })
    .await
    .unwrap();

    // Invalidation while the scan is blocked must also discard that scan's result.
    let gate = store.pause_next("GET", "lake/");
    let plane = control.clone();
    let running = tokio::task::spawn_blocking(move || total(&plane, sql));
    gate.wait().await;
    control.clear_result_cache();
    gate.release.set();
    let (value, hit) = running.await.unwrap();
    assert_eq!((&value[1], hit), (&json!([[first]]), false));
    assert_eq!(control.result_cache_stats().entries, 0);

    let (second, bytes) = encode(2);
    let plane = control.clone();
    tokio::task::spawn_blocking(move || {
        assert_cached(&plane, sql, first);
        store.insert("lake/sales.parquet", bytes);
        assert_cached(&plane, sql, second);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    task.await.unwrap();
}

#[test]
fn writes_and_reloads_clear_the_cache_and_volatile_queries_bypass_it() {
    let dir = tempfile::tempdir().unwrap();
    let control = cached_control();
    let entries = || control.result_cache_stats().entries;
    let spec = crate::common::workspace(
        r#"
[views.clock]
sql = "SELECT CAST(NOW() AS VARCHAR) AS t"
[views.nested]
sql = "SELECT t FROM clock"
"#,
    );
    let one = "SELECT 1 AS one";
    let clearing: [(&str, &dyn Fn()); 3] = [
        ("create", &|| {
            control
                .execute_sql(
                    &format!(
                        "CREATE TABLE t USING ICEBERG LOCATION '{}' AS SELECT 1 AS id",
                        dir.path().join("t").display()
                    ),
                    None,
                )
                .unwrap();
        }),
        ("insert", &|| {
            control
                .execute_sql("INSERT INTO t SELECT 2 AS id", None)
                .unwrap();
        }),
        ("reload", &|| {
            control.reload_workspace(None, Some(&spec)).unwrap();
        }),
    ];
    for (name, change) in clearing {
        assert_cached(&control, one, 1);
        assert_eq!(entries(), 1, "{name}");
        change();
        assert_eq!(
            (entries(), control.result_cache_stats().bytes),
            (0, 0),
            "{name}"
        );
    }

    for sql in [
        "SELECT NOW() AS v",
        "SELECT CURRENT_TIMESTAMP AS v",
        "SELECT CURRENT_DATE AS v",
        "SELECT RANDOM() AS v",
        "SELECT UUID() AS v",
        "SELECT t FROM clock",
        "SELECT t FROM nested",
        "SELECT COUNT(*) AS c FROM information_schema.tables",
    ] {
        assert!(!total(&control, sql).1 && !total(&control, sql).1, "{sql}");
        assert_eq!(entries(), 0, "{sql}");
    }

    let lake = crate::common::workspace(&format!(
        "[catalogs.lake]\ntype='iceberg'\nuri='{}'\nread_only=false",
        dir.path().display()
    ));
    control.reload_workspace(None, Some(&lake)).unwrap();
    let mut session = control.session_overlay();
    session.mode = "sql".into();
    for sql in [
        "CREATE VIEW lake.stamp AS SELECT CURRENT_DATE AS d",
        "CREATE TEMP VIEW nested_stamp AS SELECT d FROM lake.stamp",
    ] {
        session.execute_sql(sql, None).unwrap();
    }
    for (sql, cacheable) in [
        ("SELECT d FROM lake.stamp", false),
        ("SELECT d FROM nested_stamp", false),
        (r"SELECT E'a\'' AS s, CURRENT_DATE AS d", false),
        ("SELECT $$ NOW() CURRENT_DATE $$ AS s", true),
    ] {
        session.execute_sql(sql, Some(10)).unwrap();
        let again = session.execute_sql(sql, Some(10)).unwrap();
        assert_eq!(again.result_cache_hit, cacheable, "{sql}");
    }

    let disabled = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::for_server(Some(0), None),
        ..Default::default()
    });
    assert!(!total(&disabled, one).1 && !total(&disabled, one).1);
    assert_eq!(disabled.result_cache_stats(), Default::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_hits_stay_within_one_tenant_and_principal() {
    let dir = tempfile::tempdir().unwrap();
    replace(&dir.path().join("ledger.parquet"), &[40, 2]);
    let mut tokens = StaticTokens::default();
    for (token, subject, tenant, role) in [
        ("blue-key", "ann", "blue", "analyst"),
        ("green-key", "ann", "green", "analyst"),
        ("peer-key", "bob", "blue", "analyst"),
        ("guest-key", "eve", "blue", "guest"),
    ] {
        let mut principal = Principal::operator();
        principal.subject = subject.into();
        principal.tenant = tenant.into();
        principal.roles = vec![role.into()];
        principal.scopes = ["query:read".to_owned()].into();
        tokens.add(token, principal).unwrap();
    }
    let control = cached_control()
        .with_job_store(
            Arc::new(MemoryJobStore::new(100)),
            JobOptions {
                authenticator: Some(Authenticator::Static(tokens)),
                ..Default::default()
            },
        )
        .unwrap();
    let spec = crate::common::workspace(&format!(
        "[catalogs.finance]\ntype = \"directory\"\nuri = {}\n",
        json!(dir.path())
    ));
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        [(
            "finance".to_owned(),
            goose_control::CatalogAccessRule {
                public: false,
                allow_roles: vec!["analyst".into()],
                maintain_roles: Vec::new(),
                write_roles: Vec::new(),
            },
        )]
        .into(),
    )));
    let server = TestHttpServer::start(control.clone()).await;
    let call = async |token: &str, method: &str, path: &str, body: Option<Value>| {
        let auth = format!("Bearer {token}");
        let body = body.map(|b| b.to_string());
        // A live cursor accepts streaming formats only.
        let accept = if path.contains("/results") {
            "application/x-ndjson"
        } else {
            "application/json"
        };
        let response = http_request(
            method,
            &format!("{}{path}", server.url()),
            body.as_deref().map(str::as_bytes),
            &[("Authorization", &auth), ("Accept", accept)],
        )
        .await
        .unwrap();
        (
            response.status,
            serde_json::from_slice::<Value>(&response.body).unwrap_or_default(),
        )
    };
    let sql = "SELECT SUM(amount) AS s FROM finance.ledger WHERE amount > $min";
    let query = async |token: &str, min: i64| {
        let body = json!({"sql": sql, "params": {"min": min}});
        call(token, "POST", "/api/v1/query", Some(body)).await
    };
    // Each principal fills its own entry, and only that principal reads it back.
    for token in ["blue-key", "green-key", "peer-key"] {
        for hit in [false, true] {
            let (status, body) = query(token, 0).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["rows"], json!([[42]]));
            assert_eq!(body["types"], json!(["BIGINT"]));
            assert_eq!(body["stats"]["result_cache_hit"], hit, "{token}");
            let job = format!("/api/v1/jobs/{}", body["job_id"].as_str().unwrap());
            let (_, record) = call(token, "GET", &job, None).await;
            assert_eq!(record["result_cache_hit"], hit, "{token}");
        }
    }
    // Bind values are part of the key.
    let (_, body) = query("blue-key", 10).await;
    assert_eq!(body["rows"], json!([[40]]));
    assert_eq!(body["stats"]["result_cache_hit"], false);
    let (status, body) = query("guest-key", 0).await;
    assert_eq!(status, 403, "{body}");

    // A stream neither reads the entry for the same SQL nor adds one.
    let before = control.result_cache_stats();
    let (_, job) = call(
        "blue-key",
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql": sql, "params": {"min": 0}, "result_mode": "stream_arrow"})),
    )
    .await;
    let job = format!("/api/v1/jobs/{}", job["job_id"].as_str().unwrap());
    let results = format!("{job}/results?wait_ms=5000");
    assert_eq!(call("blue-key", "GET", &results, None).await.0, 200);
    let (_, record) = call("blue-key", "GET", &format!("{job}?wait_ms=5000"), None).await;
    assert_eq!(record["state"], "SUCCEEDED", "{record}");
    assert_eq!(record["total_rows"], 1);
    assert_eq!(record["result_cache_hit"], false);
    let after = control.result_cache_stats();
    assert_eq!((after.hits, after.misses), (before.hits, before.misses));
    assert_eq!(after.entries, before.entries);
    server.stop().await;
}
