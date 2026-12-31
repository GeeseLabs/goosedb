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

#[path = "../../../goose-lakehouse/tests/it/format_spi/bcol.rs"]
mod bcol;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bcol::BcolDriver;
use bcol::dataset;
use bcol::encode_file;
use goose_control::RoutingMode;
use goose_control::catalog::TableKind;
use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use goose_lakehouse::FormatRegistry;
use goose_lakehouse::IoStorageProvider;
use serde_json::json;

use crate::common::local_coordinator;
use crate::common::test_dir::TestDir;
use crate::worker_fixture::start_worker;

#[test]
fn sql_format_spi_publishes_locally_and_on_stateless_workers() {
    let dir = TestDir::new("format-spi-sql");
    let input = dir.path().join("input.bcol");
    let (schema, batches) = dataset(8, 128);
    std::fs::write(&input, encode_file(&schema, &batches).unwrap()).unwrap();
    let input = input.to_str().unwrap();
    let coordinator = Arc::new(BcolDriver::default());
    let control = local_coordinator(2, 1);
    assert!(
        control
            .register_format_driver(coordinator.clone())
            .unwrap()
            .is_none()
    );
    assert!(control.format_driver(" BCOL ").is_some());
    let overlay = control.session_overlay();
    assert!(overlay.unregister_format_driver(" BCOL ").is_some());
    assert!(overlay.format_driver("bcol").is_none());
    assert!(control.format_driver("bcol").is_some());

    let direct = control
        .execute_sql(
            &format!("SELECT COUNT(*) FROM read_bcol('{input}', label = 'scan')"),
            Some(1),
        )
        .unwrap();
    assert_eq!(direct.rows, vec![vec![json!(1024)]]);
    assert_eq!(
        coordinator.last_open_options.lock().unwrap()["label"],
        "scan"
    );

    let local_file = dir.path().join("export.bcol");
    let export_sql = format!(
        "COPY (SELECT * FROM read_bcol('{input}')) TO '{}' WITH (FORMAT bcol, label 'export')",
        local_file.display(),
    );
    assert_eq!(
        control.execute_sql(&export_sql, None).unwrap().routing_mode,
        RoutingMode::LocalScaleUp
    );
    assert!(local_file.is_file());
    assert_eq!(
        coordinator.last_write_options.lock().unwrap()["label"],
        "export"
    );

    let read_export = format!("SELECT COUNT(*) FROM read_bcol('{}')", local_file.display());
    assert_eq!(
        control.execute_sql(&read_export, Some(1)).unwrap().rows,
        vec![vec![json!(1024)]]
    );
    let explain = control.execute_sql(
        &format!("EXPLAIN ANALYZE COPY (SELECT * FROM read_bcol('{input}') WHERE id < 7) TO '{}' WITH (FORMAT bcol, OVERWRITE true)", local_file.display()),
        Some(1),
    ).unwrap();
    assert!(explain.sink_summary.is_some());
    assert_eq!(
        control.execute_sql(&read_export, Some(1)).unwrap().rows,
        vec![vec![json!(7)]]
    );

    let table_dir = dir.path().join("registered");
    let ctas = format!(
        "CREATE TABLE copied USING bcol LOCATION '{}' WITH (label 'catalog') AS SELECT * FROM read_bcol('{input}')",
        table_dir.display(),
    );
    control.execute_sql(&ctas, None).unwrap();
    assert_eq!(
        control.catalog.get_table("copied").unwrap().kind,
        TableKind::Custom
    );
    control
        .execute_sql(
            &format!("COPY copied FROM '{input}' WITH (FORMAT bcol, label 'import')"),
            None,
        )
        .unwrap();
    let registered = control
        .execute_sql("SELECT COUNT(*), SUM(id) FROM copied", Some(1))
        .unwrap();
    assert_eq!(registered.rows, vec![vec![json!(2048), json!(1024 * 1023)]]);
    assert_eq!(
        coordinator.last_commit_options.lock().unwrap()["label"],
        "catalog"
    );

    // The driver writes to the real target but reopens a missing path.
    let published = dir.path().join("published");
    let response = control
        .execute_sql(
            &format!(
                "CREATE TABLE delayed USING bcol LOCATION '{}' WITH (redirect '{}') AS SELECT * FROM read_bcol('{input}')",
                published.display(),
                dir.path().join("missing.bcol").display()
            ),
            None,
        )
        .unwrap();
    assert!(response.committed_for_test());
    assert_eq!(response.sink_summary.unwrap().rows_written, 1024);
    assert!(control.catalog.get_table("delayed").is_none());
    let read = format!("SELECT COUNT(*) FROM read_bcol('{}')", published.display());
    assert_eq!(
        control.execute_sql(&read, Some(1)).unwrap().rows,
        vec![vec![json!(1024)]]
    );

    let empty = dir.path().join("empty.bcol");
    control
        .execute_sql(
            &format!(
                "CREATE TABLE empty_bcol (id BIGINT) USING bcol LOCATION '{}'",
                empty.display()
            ),
            None,
        )
        .unwrap();
    assert_eq!(
        control
            .execute_sql("SELECT COUNT(*) FROM empty_bcol", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(0)]]
    );

    let start = |name: &str| {
        let driver = Arc::new(BcolDriver::default());
        let registry = Arc::new(FormatRegistry::default());
        registry.register(driver.clone()).unwrap();
        let worker = start_worker(
            ExecutionConfig::default()
                .with_num_drivers(2)
                .with_morsel_size(128),
            Arc::new(IoStorageProvider::default().with_format_registry(registry)),
        );
        control
            .register_worker(name.into(), worker.addr(), None, 2)
            .unwrap();
        (worker, driver)
    };
    let (_w1, d1) = start("bcol-1");
    let (_w2, d2) = start("bcol-2");
    coordinator.writes.store(0, Ordering::Relaxed);
    for (name, tag) in [("dist-parts", "directory"), ("dist.bcol", "single")] {
        let location = dir.path().join(name);
        let reply = control
            .execute_sql(
                &format!(
            "COPY (SELECT * FROM read_bcol('{input}')) TO '{}' WITH (FORMAT bcol, label '{tag}')",
            location.display(),
        ),
                None,
            )
            .unwrap();
        assert_eq!(reply.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(
            coordinator.last_commit_options.lock().unwrap()["label"],
            tag
        );
        let round_trip = control
            .execute_sql(
                &format!(
                    "SELECT COUNT(*), SUM(id) FROM read_bcol('{}')",
                    location.display(),
                ),
                Some(1),
            )
            .unwrap();
        assert_eq!(round_trip.rows, vec![vec![json!(1024), json!(512 * 1023)]]);
    }
    assert_eq!(coordinator.writes.load(Ordering::Relaxed), 0);
    assert!(d1.writes.load(Ordering::Relaxed) + d2.writes.load(Ordering::Relaxed) > 0);
}

#[test]
fn inherited_custom_format_table_stays_writable() {
    let dir = TestDir::new("format-spi-bootstrap");
    let destination = format!("{}/", dir.path().join("boot.bcol").display());
    let coordinator = local_coordinator(2, 1);
    coordinator
        .register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    coordinator.execute_sql(&format!("CREATE TABLE boot USING bcol LOCATION '{destination}' AS SELECT CAST(1 AS BIGINT) AS id"),None).unwrap();
    coordinator.reload_workspace(None, None).unwrap();

    let overlay = coordinator.session_overlay();
    let record = overlay.catalog.get_table("boot").unwrap();
    assert_eq!(record.kind, TableKind::Custom);
    assert_eq!(record.location, destination);
    let tables = overlay.execute_sql("SHOW TABLES", Some(10)).unwrap();
    assert!(
        tables
            .rows
            .iter()
            .any(|row| row[..2] == [json!("boot"), json!("default")])
    );
    overlay
        .execute_sql("INSERT INTO boot VALUES (2)", None)
        .unwrap();
    for _ in 0..2 {
        let probe = overlay
            .execute_sql("SELECT COUNT(*), SUM(id) FROM boot", Some(1))
            .unwrap();
        assert_eq!(probe.rows, vec![vec![json!(2), json!(3)]]);
    }

    overlay.execute_sql(&format!(
        "CREATE OR REPLACE TABLE boot USING bcol LOCATION '{destination}' AS SELECT CAST(9 AS BIGINT) AS id"
    ), None).unwrap();
    assert_eq!(
        overlay.catalog.get_table("boot").unwrap().location,
        destination
    );
    overlay
        .execute_sql("INSERT INTO boot VALUES (10)", None)
        .unwrap();
    assert_eq!(
        overlay
            .execute_sql("SELECT COUNT(*), SUM(id) FROM boot", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(2), json!(19)]]
    );
    assert!(overlay.unregister_format_driver(" BCOL ").is_some());
    let error = overlay
        .execute_sql(
            &format!("SELECT COUNT(*) FROM read_bcol('{destination}')"),
            Some(1),
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_enforces_scan_budget_and_cross_overlay_reads_fresh_custom_data() {
    let dir = TestDir::new("format-spi-budget-overlay");
    let target = dir.path().join("shared.bcol");
    let (schema, batches) = dataset(4, 64);
    std::fs::write(&target, encode_file(&schema, &batches).unwrap()).unwrap();

    let control = local_coordinator(1, 0)
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(16)),
            goose_control::JobOptions {
                default_max_scan_bytes: Some(32),
                ..Default::default()
            },
        )
        .unwrap();
    control
        .register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    let explain_err = control
        .explain_sql(&format!(
            "SELECT COUNT(*) FROM read_bcol('{}')",
            target.display()
        ))
        .unwrap_err();
    assert_eq!(explain_err.code, ErrorCode::QuotaExceeded);

    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let addr = http_server.addr;
    let http_err = goose_control::http_request(
        "POST",
        &format!("http://{addr}/api/v1/jobs"),
        Some(
            &serde_json::to_vec(&json!({
                "sql": format!("EXPLAIN SELECT COUNT(*) FROM read_bcol('{}')", target.display())
            }))
            .unwrap(),
        ),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(http_err.status, 200);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&http_err.body).unwrap()["state"],
        "FAILED"
    );
    http_server.stop().await;

    // Persistent overlay 1 runs EXPLAIN and SELECT; overlay 2 overwrites; overlay 1 sees new rows.
    let base = local_coordinator(1, 0);
    base.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    let overlay_a = base.session_overlay();
    let overlay_b = base.session_overlay();
    let path = target.display();
    overlay_a
        .explain_sql(&format!("SELECT id FROM read_bcol('{path}')"))
        .unwrap();
    assert_eq!(
        overlay_a
            .execute_sql(
                &format!("SELECT COUNT(*) FROM read_bcol('{path}')"),
                Some(1)
            )
            .unwrap()
            .rows,
        vec![vec![json!(256)]]
    );
    overlay_b
        .execute_sql(
            &format!(
                "COPY (SELECT CAST(99 AS BIGINT) AS id) TO '{path}' WITH (FORMAT bcol, OVERWRITE true)"
            ),
            None,
        )
        .unwrap();
    assert_eq!(
        overlay_a
            .execute_sql(
                &format!("SELECT COUNT(*), SUM(id) FROM read_bcol('{path}')"),
                Some(1)
            )
            .unwrap()
            .rows,
        vec![vec![json!(1), json!(99)]]
    );
}
