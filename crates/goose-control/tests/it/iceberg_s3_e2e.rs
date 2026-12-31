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
use std::sync::Barrier;
use std::sync::atomic::Ordering;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_lakehouse::workspace::TrustPosture;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_session::context::OptimizeOptions;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;

const BUCKET: &str = "iceberg-s3-e2e";

fn workspace_toml(addr: std::net::SocketAddr, catalog_type: &str, read_only: bool) -> String {
    format!(
        r#"[auth.s3_lake]
type = "s3"
region = "us-east-1"
endpoint = "http://{addr}"
url_style = "path"
access_key_id.literal = "test-ak"
secret_access_key.literal = "test-sk"

[catalogs.lake]
type = "{catalog_type}"
uri = "s3://{BUCKET}/warehouse"
auth = "s3_lake"
read_only = {read_only}
"#
    )
}

fn collect_rows(output: SqlOutput) -> Vec<Vec<ScalarValue>> {
    match output {
        SqlOutput::Rows { batches, .. } => {
            let mut rows = Vec::new();
            for batch in batches {
                for r in 0..batch.num_rows {
                    let row = (0..batch.columns.len())
                        .map(|c| batch.column(c).get_scalar(r))
                        .collect();
                    rows.push(row);
                }
            }
            rows
        }
        other => panic!("expected row output, got {other:?}"),
    }
}

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    collect_rows(ctx.execute_etl_sql(sql).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_s3_sql_end_to_end_lifecycle_time_travel_metadata_diff_optimize() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_check = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        // Verify both `iceberg-s3` and `iceberg_s3` workspace catalog type aliases parse cleanly.
        let mut alias_ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        alias_ctx
            .apply_workspace_text(&workspace_toml(addr, "iceberg_s3", false), TrustPosture::TrustedHost)
            .unwrap();
        let alias_dbs = query_rows(&mut alias_ctx, "SHOW CATALOGS");
        assert!(
            alias_dbs
                .iter()
                .any(|r| r[0] == ScalarValue::Utf8("lake".into())
                    && r[1] == ScalarValue::Utf8("iceberg".into())),
            "{alias_dbs:?}"
        );

        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        ctx.apply_workspace_text(
            &workspace_toml(addr, "iceberg-s3", false),
            TrustPosture::TrustedHost,
        )
        .unwrap();

        // Create table + 2 incremental inserts.
        ctx.execute_etl_sql(
            "CREATE TABLE lake.analytics.orders (id BIGINT, amount BIGINT) WITH (FORMAT_VERSION = 3)",
        )
        .unwrap();

        let schemas = query_rows(&mut ctx, "SHOW SCHEMAS IN lake");
        assert!(
            schemas.iter().any(|r| {
                r[0] == ScalarValue::Utf8("lake".into())
                    && r[1] == ScalarValue::Utf8("analytics".into())
            }),
            "{schemas:?}"
        );
        let tables = query_rows(&mut ctx, "SHOW TABLES IN lake.analytics");
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0][0], ScalarValue::Utf8("orders".into()));

        ctx.execute_etl_sql("INSERT INTO lake.analytics.orders VALUES (1, 100), (2, 200)")
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        ctx.execute_etl_sql("INSERT INTO lake.analytics.orders VALUES (3, 300), (4, 400)")
            .unwrap();

        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*), SUM(amount) FROM lake.analytics.orders"
            ),
            vec![vec![ScalarValue::Int64(4), ScalarValue::Int64(1000)]]
        );

        // COPY query result out to S3 Parquet and verify read-back.
        ctx.execute_etl_sql(&format!(
            "COPY (SELECT id, amount FROM lake.analytics.orders ORDER BY id) \
             TO 's3://{BUCKET}/warehouse/exports/orders.parquet' WITH (FORMAT PARQUET)"
        ))
        .unwrap();
        assert_eq!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT COUNT(*) FROM read_parquet('s3://{BUCKET}/warehouse/exports/orders.parquet')"
                )
            ),
            vec![vec![ScalarValue::Int64(4)]]
        );

        // 5 Iceberg metadata table functions + current-catalog-relative lookup + dot-suffix hint.
        let snaps = query_rows(
            &mut ctx,
            "SELECT snapshot_id, CAST(committed_at AS VARCHAR), operation \
             FROM iceberg_snapshots('lake.analytics.orders') ORDER BY committed_at",
        );
        assert_eq!(snaps.len(), 2, "{snaps:?}");
        let ScalarValue::Int64(snap1) = snaps[0][0] else {
            panic!("expected Int64 snapshot_id");
        };
        let ScalarValue::Utf8(ref snap1_ts) = snaps[0][1] else {
            panic!("expected Utf8 committed_at");
        };
        let ScalarValue::Int64(snap2) = snaps[1][0] else {
            panic!("expected Int64 snapshot_id");
        };
        assert_eq!(snaps[0][2], ScalarValue::Utf8("append".into()));

        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_history('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(2)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_files('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(2)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_manifests('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(2)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT SUM(record_count), SUM(file_count) FROM iceberg_partitions('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(4), ScalarValue::Int64(2)]]
        );
        ctx.execute_etl_sql("USE lake.analytics").unwrap();
        assert_eq!(
            query_rows(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('orders')"),
            vec![vec![ScalarValue::Int64(2)]]
        );
        let desc_err = ctx
            .execute_etl_sql("DESCRIBE lake.analytics.orders.snapshots")
            .unwrap_err();
        assert_eq!(desc_err.code, ErrorCode::TableNotFound);
        assert!(
            desc_err
                .message
                .contains("Use iceberg_snapshots('lake.analytics.orders')"),
            "{desc_err}"
        );

        // Time travel: AT (VERSION => ...) and AT (TIMESTAMP => ...).
        assert_eq!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT COUNT(*), SUM(amount) FROM lake.analytics.orders AT (VERSION => {snap1})"
                )
            ),
            vec![vec![ScalarValue::Int64(2), ScalarValue::Int64(300)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT COUNT(*), SUM(amount) FROM lake.analytics.orders AT (TIMESTAMP => '{snap1_ts}')"
                )
            ),
            vec![vec![ScalarValue::Int64(2), ScalarValue::Int64(300)]]
        );

        // Incremental snapshot diff via named catalog table.
        assert_eq!(
            query_rows(
                &mut ctx,
                &format!(
                    "SELECT _weight, id, amount FROM iceberg_diff('lake.analytics.orders', {snap1}, {snap2}) ORDER BY id"
                )
            ),
            vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(300),
                ],
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(4),
                    ScalarValue::Int64(400),
                ],
            ]
        );

        // OPTIMIZE TABLE compacts 2 small files -> 1 file and commits via S3-CAS pointer.
        let opt_rows = query_rows(
            &mut ctx,
            "OPTIMIZE TABLE lake.analytics.orders WITH (TARGET_FILE_SIZE = '1MiB')",
        );
        assert_eq!(opt_rows.len(), 1);
        assert_eq!(opt_rows[0][2], ScalarValue::Int64(2)); // files_before
        assert_eq!(opt_rows[0][3], ScalarValue::Int64(1)); // files_after

        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*), SUM(amount) FROM lake.analytics.orders"
            ),
            vec![vec![ScalarValue::Int64(4), ScalarValue::Int64(1000)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_files('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(1)]]
        );
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT COUNT(*) FROM iceberg_snapshots('lake.analytics.orders')"
            ),
            vec![vec![ScalarValue::Int64(3)]]
        );

        // CREATE OR REPLACE TABLE atomically advances the existing table pointer.
        ctx.execute_etl_sql(
            "CREATE OR REPLACE TABLE lake.analytics.orders AS SELECT CAST(99 AS BIGINT) AS id, CAST(999 AS BIGINT) AS amount",
        )
        .unwrap();
        assert_eq!(
            query_rows(
                &mut ctx,
                "SELECT id, amount FROM lake.analytics.orders"
            ),
            vec![vec![ScalarValue::Int64(99), ScalarValue::Int64(999)]]
        );

        // DROP TABLE PURGE removes pointer & table files cleanly.
        ctx.execute_etl_sql("DROP TABLE lake.analytics.orders PURGE")
            .unwrap();
        assert!(query_rows(&mut ctx, "SHOW TABLES IN lake.analytics").is_empty());
        ctx.execute_etl_sql("DROP TABLE IF EXISTS lake.analytics.orders")
            .unwrap();
        assert!(
            state_check
                .keys_with_prefix("warehouse/analytics/orders")
                .is_empty()
        );
        assert!(state_check.if_none_match_requests.load(Ordering::Relaxed) > 0);
        assert!(state_check.if_match_requests.load(Ordering::Relaxed) >= 4);
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn iceberg_s3_concurrent_sql_writers_rebase_after_cas_conflicts() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_check = Arc::clone(&state);

    let ws = workspace_toml(addr, "iceberg-s3", false);

    // Phase 1: Deterministic concurrent CAS conflict via RequestGate pausing Writer 1's pointer
    // PUT.
    let mut setup_ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    setup_ctx
        .apply_workspace_text(&ws, TrustPosture::TrustedHost)
        .unwrap();
    setup_ctx
        .execute_etl_sql(
            "CREATE TABLE lake.concurrent.events (worker BIGINT, seq BIGINT) WITH (FORMAT_VERSION = 3)",
        )
        .unwrap();
    drop(setup_ctx);

    let gate = state.pause_next("PUT", "warehouse/_catalog/tables/concurrent/events.json");
    let ws1 = ws.clone();
    let w1 = tokio::task::spawn_blocking(move || {
        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        ctx.apply_workspace_text(&ws1, TrustPosture::TrustedHost)
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO lake.concurrent.events VALUES (1, 1)")
    });

    // Wait until Writer 1 is paused right on its conditional If-Match pointer PUT.
    gate.wait().await;

    // Writer 2 commits while Writer 1 is paused, advancing the pointer ETag.
    let ws2 = ws.clone();
    tokio::task::spawn_blocking(move || {
        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        ctx.apply_workspace_text(&ws2, TrustPosture::TrustedHost)
            .unwrap();
        ctx.execute_etl_sql("INSERT INTO lake.concurrent.events VALUES (2, 1)")
            .unwrap();
    })
    .await
    .unwrap();

    // Release Writer 1: its stale If-Match fails with 412. The append then rebases onto Writer 2's
    // snapshot and commits, and the metadata JSON of its first attempt is deleted.
    gate.release.set();
    w1.await.unwrap().unwrap();
    assert!(state_check.if_match_conflicts.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        state_check
            .keys_with_prefix("warehouse/concurrent/events")
            .into_iter()
            .filter(|key| key.contains("/metadata/v"))
            .count(),
        3 // v1 (create) + v2 (writer 2) + v3 (writer 1)
    );

    // Phase 2: 4 concurrent SQL writers racing with retry on CasConflict -> 0 lost writes.
    let ws_race = ws.clone();
    tokio::task::spawn_blocking(move || {
        const WRITERS: usize = 4;
        const BATCHES: usize = 2;
        let barrier = Barrier::new(WRITERS);

        std::thread::scope(|s| {
            let mut threads = Vec::with_capacity(WRITERS);
            for worker in 0..WRITERS {
                let ws_w = ws_race.clone();
                let barrier = &barrier;
                threads.push(s.spawn(move || {
                    let mut ctx =
                        SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
                    ctx.apply_workspace_text(&ws_w, TrustPosture::TrustedHost)
                        .unwrap();
                    barrier.wait();
                    for batch in 0..BATCHES {
                        let sql = format!(
                            "INSERT INTO lake.concurrent.events VALUES ({}, {})",
                            (worker + 10) as i64,
                            batch as i64
                        );
                        let mut attempts = 0usize;
                        loop {
                            match ctx.execute_etl_sql(&sql) {
                                Ok(_) => break,
                                Err(err) if err.code == ErrorCode::CasConflict => {
                                    attempts += 1;
                                    assert!(attempts < 64, "exceeded SQL CAS retry budget");
                                }
                                Err(err) => panic!("unexpected SQL error: {err}"),
                            }
                        }
                    }
                }));
            }
            for t in threads {
                t.join().unwrap();
            }
        });

        let mut verify =
            SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        verify
            .apply_workspace_text(&ws_race, TrustPosture::TrustedHost)
            .unwrap();
        let expected = [(1, 1), (2, 1)]
            .into_iter()
            .chain(
                (0..WRITERS).flat_map(|w| (0..BATCHES).map(move |b| ((w + 10) as i64, b as i64))),
            )
            .map(|(w, b)| [ScalarValue::Int64(w), ScalarValue::Int64(b)])
            .collect::<Vec<_>>();
        assert_eq!(
            query_rows(
                &mut verify,
                "SELECT worker, seq FROM lake.concurrent.events ORDER BY worker, seq"
            ),
            expected
        );
        // 1 initial + 2 from phase 1 + 8 from phase 2 = 11 metadata files, 0 orphans.
        assert_eq!(
            state_check
                .keys_with_prefix("warehouse/concurrent/events")
                .into_iter()
                .filter(|key| key.contains("/metadata/v"))
                .count(),
            11
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_s3_control_plane_e2e_and_read_only_guard() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(Arc::clone(&state), BUCKET, None).await;

    tokio::task::spawn_blocking(move || {
        let ws = workspace_toml(addr, "iceberg-s3", false);
        let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&ws).unwrap();
        let control = ControlPlane::new(ControlPlaneConfig::default());
        control
            .apply_workspace(&spec, TrustPosture::TrustedHost)
            .unwrap();

        control
            .execute_sql(
                "CREATE TABLE lake.sales.items (id BIGINT, qty BIGINT) WITH (FORMAT_VERSION = 3)",
                None,
            )
            .unwrap();
        control
            .execute_sql("INSERT INTO lake.sales.items VALUES (1, 10)", None)
            .unwrap();
        control
            .execute_sql("INSERT INTO lake.sales.items VALUES (2, 20)", None)
            .unwrap();

        let fmt_resp = control
            .execute_sql(
                "SELECT format FROM system.tables WHERE catalog_name = 'lake' AND schema_name = 'sales' AND table_name = 'items'",
                Some(1),
            )
            .unwrap();
        assert_eq!(fmt_resp.rows, [vec![json!("iceberg")]]);
        let files_resp = control
            .execute_sql(
                "SELECT COUNT(*) FROM iceberg_files('lake.sales.items') WHERE content = 0",
                Some(1),
            )
            .unwrap();
        assert_eq!(files_resp.rows, [vec![json!(2)]]);

        let resp = control
            .execute_sql("SELECT COUNT(*), SUM(qty) FROM lake.sales.items", Some(1))
            .unwrap();
        assert_eq!(resp.rows, [vec![json!(2), json!(30)]]);

        let mut opt = OptimizeOptions::default();
        opt.data_config.min_input_files = 2;
        opt.data_config.target_file_size_bytes = 1024 * 1024;
        let counts = control.optimize_table("lake.sales.items", &opt).unwrap();
        assert_eq!(counts.files_before, 2);
        assert_eq!(counts.files_after, 1);

        // Read-only iceberg-s3 mount rejects writes and OPTIMIZE.
        let ro_ws = workspace_toml(addr, "iceberg-s3", true);
        let ro_spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&ro_ws).unwrap();
        let ro_control = ControlPlane::new(ControlPlaneConfig::default());
        ro_control
            .apply_workspace(&ro_spec, TrustPosture::TrustedHost)
            .unwrap();
        assert_eq!(
            ro_control
                .execute_sql(
                    "SELECT id, qty FROM lake.sales.items ORDER BY id",
                    Some(usize::MAX)
                )
                .unwrap()
                .rows,
            [vec![json!(1), json!(10)], vec![json!(2), json!(20)]]
        );
        assert!(
            ro_control
                .execute_sql("INSERT INTO lake.sales.items VALUES (3, 30)", None)
                .is_err()
        );
        assert!(ro_control.optimize_table("lake.sales.items", &opt).is_err());
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_views_s3() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(state, BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let mut ctx = SessionContext::new();
        ctx.apply_workspace_text(
            &workspace_toml(addr, "iceberg-s3", false),
            TrustPosture::TrustedHost,
        )
        .unwrap();
        ctx.execute_etl_sql("CREATE VIEW lake.analytics.v AS SELECT 3 AS n")
            .unwrap();
        assert_eq!(
            query_rows(&mut ctx, "SHOW VIEWS IN lake.analytics").len(),
            1
        );
        assert_eq!(
            query_rows(&mut ctx, "SELECT n FROM lake.analytics.v")[0][0],
            ScalarValue::Int64(3)
        );
        ctx.execute_etl_sql("DROP VIEW lake.analytics.v").unwrap();
        let squatted = ctx
            .execute_etl_sql(
                "CREATE TABLE lake.analytics.t (n BIGINT) WITH ('goose.managed_by' = 'gooseflow')",
            )
            .unwrap_err();
        assert!(
            format!("{squatted:?}").contains("gooseflow"),
            "{squatted:?}"
        );
        ctx.set_write_origin(goose_ir::WriteOriginWire::Managed("gooseflow".into()));
        ctx.execute_etl_sql(
            "CREATE TABLE lake.analytics.t (n BIGINT) WITH ('goose.managed_by' = 'gooseflow')",
        )
        .unwrap();
        ctx.set_write_origin(goose_ir::WriteOriginWire::Adhoc);
        for sql in [
            "DROP TABLE lake.analytics.t",
            "OPTIMIZE lake.analytics.t",
            "INSERT INTO lake.analytics.t VALUES (2)",
        ] {
            let err = ctx.execute_etl_sql(sql).unwrap_err();
            assert!(format!("{err:?}").contains("gooseflow"), "{sql}: {err:?}");
        }
        ctx.set_write_origin(goose_ir::WriteOriginWire::Managed("gooseflow".into()));
        ctx.execute_etl_sql("INSERT INTO lake.analytics.t VALUES (1)")
            .unwrap();
        ctx.execute_etl_sql("DROP TABLE lake.analytics.t").unwrap();
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

/// A coordinator that already read a table follows another writer's commits to its catalog
/// pointer, on reads and on writes that read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_s3_mounted_tables_follow_external_pointer_commits() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(state, BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let ws = workspace_toml(addr, "iceberg", false);
        let control = ControlPlane::new(ControlPlaneConfig::default());
        control
            .apply_workspace(
                &goose_lakehouse::workspace::WorkspaceSpec::parse(&ws).unwrap(),
                TrustPosture::TrustedHost,
            )
            .unwrap();
        let count = |table: &str| {
            control
                .execute_sql(&format!("SELECT COUNT(*) FROM {table}"), Some(1))
                .unwrap()
                .rows[0][0]
                .clone()
        };
        control
            .execute_sql(
                "CREATE TABLE lake.raw.orders AS SELECT CAST(1 AS BIGINT) AS id",
                None,
            )
            .unwrap();
        assert_eq!(count("lake.raw.orders"), serde_json::json!(1));

        let mut external = SessionContext::new();
        external
            .apply_workspace_text(&ws, TrustPosture::TrustedHost)
            .unwrap();
        external
            .execute_etl_sql("INSERT INTO lake.raw.orders VALUES (2), (3)")
            .unwrap();
        assert_eq!(count("lake.raw.orders"), serde_json::json!(3));
        external
            .execute_etl_sql("INSERT INTO lake.raw.orders VALUES (4)")
            .unwrap();
        control
            .execute_sql(
                "CREATE TABLE lake.curated.copy AS SELECT * FROM lake.raw.orders",
                None,
            )
            .unwrap();
        assert_eq!(count("lake.curated.copy"), serde_json::json!(4));
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

/// A managed writer owns the physical tables it creates through SQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_s3_managed_creates_record_their_owner() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(state, BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let mut ctx = SessionContext::new();
        ctx.apply_workspace_text(
            &workspace_toml(addr, "iceberg", false),
            TrustPosture::TrustedHost,
        )
        .unwrap();
        ctx.set_write_origin(goose_ir::WriteOriginWire::Managed("gooseflow".into()));
        ctx.execute_etl_sql("CREATE TABLE lake.flow.empty (n BIGINT)")
            .unwrap();
        ctx.execute_etl_sql("CREATE TABLE lake.flow.ctas AS SELECT CAST(1 AS BIGINT) AS n")
            .unwrap();
        let err = ctx
            .execute_etl_sql(
                "CREATE TABLE lake.flow.foreign (n BIGINT) WITH ('goose.managed_by' = 'postberg')",
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{err:?}");

        // Other writers now hit the recorded owner.
        ctx.set_write_origin(goose_ir::WriteOriginWire::Adhoc);
        for sql in [
            "INSERT INTO lake.flow.empty VALUES (2)",
            "INSERT INTO lake.flow.ctas VALUES (2)",
        ] {
            let err = ctx.execute_etl_sql(sql).unwrap_err();
            assert!(format!("{err:?}").contains("gooseflow"), "{sql}: {err:?}");
        }
        assert!(
            ctx.execute_etl_sql("SELECT * FROM lake.flow.foreign")
                .is_err()
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

/// Regression test for #1010: `REGISTER TABLE ... USING ICEBERG LOCATION ...` must parse Iceberg
/// schemas containing nested `list`, `struct`, and `map` columns, expose them as `Variant` in
/// `DESCRIBE`, and read identical `Variant` JSON values to `read_iceberg(...)`.
#[test]
fn iceberg_register_table_nested_list_struct_map_e2e() {
    let warehouse = tempfile::tempdir().unwrap();
    let table_dir = warehouse.path().join("default").join("nested");
    goose_lakehouse::test_utils::iceberg::write_nested_iceberg_table_fixture(&table_dir).unwrap();

    let ws = format!(
        r#"[catalogs.ice]
type = "iceberg"
uri = '{}'
read_only = false
"#,
        warehouse.path().display()
    );
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    ctx.apply_workspace_text(&ws, TrustPosture::TrustedHost)
        .unwrap();

    let reg = query_rows(
        &mut ctx,
        &format!(
            "REGISTER TABLE ice.default.nested USING ICEBERG LOCATION '{}'",
            table_dir.display()
        ),
    );
    assert_eq!(reg.len(), 1);
    assert_eq!(reg[0][0], ScalarValue::Utf8("nested".into()));

    let desc = query_rows(&mut ctx, "DESCRIBE ice.default.nested");
    let cols: Vec<(String, String)> = desc
        .iter()
        .map(|row| match (&row[0], &row[1]) {
            (ScalarValue::Utf8(name), ScalarValue::Utf8(ty)) => (name.clone(), ty.clone()),
            other => panic!("unexpected DESCRIBE row: {other:?}"),
        })
        .collect();
    assert_eq!(
        cols,
        vec![
            ("id".to_owned(), "BIGINT".to_owned()),
            ("tags".to_owned(), "VARIANT".to_owned()),
            ("profile".to_owned(), "VARIANT".to_owned()),
            ("attrs".to_owned(), "VARIANT".to_owned()),
        ]
    );

    let registered_rows = query_rows(
        &mut ctx,
        "SELECT id, tags, profile, attrs FROM ice.default.nested ORDER BY id",
    );
    let direct_rows = query_rows(
        &mut ctx,
        &format!(
            "SELECT id, tags, profile, attrs FROM read_iceberg('{}') ORDER BY id",
            table_dir.display()
        ),
    );
    assert_eq!(registered_rows, direct_rows);
    assert_eq!(registered_rows.len(), 2);

    let variant = |json: &str| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap());
    assert_eq!(registered_rows[0][0], ScalarValue::Int64(1));
    assert_eq!(registered_rows[0][1], variant("[1, 2]"));
    assert_eq!(
        registered_rows[0][2],
        variant(r#"{"name": "alice", "score": 42}"#)
    );
    assert_eq!(registered_rows[0][3], variant(r#"{"k1": 10, "k2": 20}"#));

    assert_eq!(registered_rows[1][0], ScalarValue::Int64(2));
    assert_eq!(registered_rows[1][1], variant("[]"));
    assert!(
        matches!(registered_rows[1][2], ScalarValue::Null(_)),
        "expected NULL profile, got {:?}",
        registered_rows[1][2]
    );
    assert_eq!(registered_rows[1][3], variant("{}"));
}

/// Regression test: sequential single-row `INSERT` commits into an S3-CAS Iceberg table must
/// execute Tier-2b `O(M_cur + ΔM)` S3 `GET` requests per commit (validating live path uniqueness
/// across current manifests once, without walking `O(S·M)` historical snapshots).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_s3_cas_sequential_single_row_inserts_o1_s3_gets() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let metrics_state = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
        ctx.apply_workspace_text(
            &workspace_toml(addr, "iceberg", false),
            TrustPosture::TrustedHost,
        )
        .unwrap();
        ctx.execute_etl_sql(
            "CREATE TABLE lake.analytics.o1_events (id BIGINT, v BIGINT) WITH (FORMAT_VERSION = 2)",
        )
        .unwrap();

        let mut gets_per_commit = Vec::with_capacity(15);
        let mut heads_per_commit = Vec::with_capacity(15);
        let mut puts_per_commit = Vec::with_capacity(15);
        for i in 1..=15_i64 {
            if i == 15 {
                metrics_state.clear_get_log();
            }
            let gets_before = metrics_state.get_requests.load(Ordering::Relaxed);
            let heads_before = metrics_state.head_requests.load(Ordering::Relaxed);
            let puts_before = metrics_state.put_requests.load(Ordering::Relaxed);
            ctx.execute_etl_sql(&format!(
                "INSERT INTO lake.analytics.o1_events VALUES ({i}, {})",
                i * 10
            ))
            .unwrap();
            gets_per_commit.push(metrics_state.get_requests.load(Ordering::Relaxed) - gets_before);
            heads_per_commit
                .push(metrics_state.head_requests.load(Ordering::Relaxed) - heads_before);
            puts_per_commit.push(metrics_state.put_requests.load(Ordering::Relaxed) - puts_before);
        }

        let commit_15_gets = *gets_per_commit.last().unwrap();
        let commit_5_gets = gets_per_commit[4];
        let commit_15_log = metrics_state.get_log.read().unwrap().clone();
        let commit_15_manifest_gets: Vec<&String> = commit_15_log
            .iter()
            .filter(|k| k.ends_with("-manifest.avro"))
            .collect();
        let unique_commit_15_manifests: std::collections::HashSet<&String> =
            commit_15_manifest_gets.iter().copied().collect();
        assert_eq!(
            commit_15_manifest_gets.len(),
            15,
            "expected Tier-2b O(M_cur + ΔM) validation reading exactly 15 live manifests on \
             commit #15 (zero historical replays), got {commit_15_manifest_gets:?}; \
             full get_log={commit_15_log:?}"
        );
        assert_eq!(
            unique_commit_15_manifests.len(),
            15,
            "expected each live manifest to be read at most once on commit #15, \
             got {commit_15_manifest_gets:?}"
        );
        let catalog_meta_gets = commit_15_log
            .iter()
            .filter(|k| k.as_str() == "warehouse/_catalog/catalog_meta.json")
            .count();
        assert_eq!(
            catalog_meta_gets, 3,
            "expected O(1) _catalog/catalog_meta.json version guards (3 per SQL INSERT), \
             got {catalog_meta_gets} in {commit_15_log:?}"
        );
        assert!(
            commit_15_gets <= 35,
            "expected Tier-2b O(M_cur + ΔM) (<= 35, including 3 O(1) _catalog/catalog_meta.json guards) \
             total SQL INSERT S3 GETs on commit #15, got {commit_15_gets}; \
             gets={gets_per_commit:?}, heads={heads_per_commit:?}, puts={puts_per_commit:?}"
        );
        assert_eq!(
            commit_15_gets - commit_5_gets,
            10,
            "expected exact +1 manifest GET per live manifest from commit #5 to #15 (Δ=10), \
             not O(S·M) history growth; gets={gets_per_commit:?}, heads={heads_per_commit:?}, \
             puts={puts_per_commit:?}"
        );

        let rows = query_rows(
            &mut ctx,
            "SELECT COUNT(*), SUM(id), SUM(v) FROM lake.analytics.o1_events",
        );
        assert_eq!(
            rows,
            vec![vec![
                ScalarValue::Int64(15),
                ScalarValue::Int64(120),
                ScalarValue::Int64(1200),
            ]]
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cas_s3_control_plane_multi_format_governance_e2e() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = common::mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let ws = workspace_toml(addr, "cas", false);
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&ws).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default());
    let apply_ctrl = control.clone();
    tokio::task::spawn_blocking(move || {
        apply_ctrl.reload_workspace(None, Some(&spec)).unwrap();
        apply_ctrl
            .apply_workspace(&spec, TrustPosture::TrustedHost)
            .unwrap();
    })
    .await
    .unwrap();

    let http_server = common::TestHttpServer::start(control.clone()).await;
    let jobs_url = format!("http://{}/api/v1/jobs", http_server.addr);

    // 1. Managed HTTP jobs create Parquet, Goose, and default Iceberg tables inside
    //    `[catalogs.lake] type = "cas"`, exercising `write_origin` (`goose.managed_by`) and
    //    `idempotency_key` across formats.
    for (idx, sql) in [
        "CREATE TABLE lake.analytics.events_pq (id BIGINT, tag VARCHAR) USING parquet WITH ('team' = 'core')",
        "INSERT INTO lake.analytics.events_pq VALUES (1, 'alpha'), (2, 'beta')",
        "CREATE TABLE lake.analytics.events_goose USING goose AS SELECT id, tag FROM lake.analytics.events_pq",
        "CREATE TABLE lake.analytics.events_ice (id BIGINT, tag VARCHAR)",
        "INSERT INTO lake.analytics.events_ice WITH ('expected_version' = 0, 'commit.pipeline' = 'daily') VALUES (10, 'ice')",
        "CREATE VIEW lake.analytics.v_events AS SELECT id, tag FROM lake.analytics.events_ice",
    ]
    .into_iter()
    .enumerate()
    {
        let resp = goose_control::http_post_json(
            &jobs_url,
            &json!({
                "sql": sql,
                "write_origin": { "managed": "gooseflow" },
                "idempotency_key": format!("cas-gov-step-{idx}"),
                "wait_ms": 5000
            }),
        )
        .await
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["state"], "SUCCEEDED", "sql={sql} body={body}");
    }

    // Verify `_catalog/catalog_meta.json` and generic `_catalog/tables/...` pointers exist on S3.
    assert!(
        state
            .keys_with_prefix("warehouse/_catalog/catalog_meta.json")
            .len()
            == 1,
        "expected _catalog/catalog_meta.json on S3"
    );
    assert_eq!(
        state
            .keys_with_prefix("warehouse/_catalog/tables/analytics/")
            .len(),
        3
    );

    // 2. `system.tables` and `system.table_properties` report format-accurate metadata and
    //    `goose.managed_by`.
    let verify_ctrl = control.clone();
    tokio::task::spawn_blocking(move || {
        let formats = verify_ctrl
            .execute_sql(
                "SELECT table_name, format FROM system.tables \
                 WHERE catalog_name = 'lake' AND schema_name = 'analytics' \
                 ORDER BY table_name",
                Some(10),
            )
            .unwrap();
        assert_eq!(
            formats.rows,
            vec![
                vec![json!("events_goose"), json!("goose")],
                vec![json!("events_ice"), json!("iceberg")],
                vec![json!("events_pq"), json!("parquet")],
                vec![json!("v_events"), json!("view")],
            ]
        );

        let props = verify_ctrl
            .execute_sql(
                "SELECT key, value FROM system.table_properties \
                 WHERE catalog_name = 'lake' AND schema_name = 'analytics' \
                   AND table_name = 'events_pq' AND key IN ('goose.managed_by', 'team') \
                 ORDER BY key",
                Some(10),
            )
            .unwrap();
        assert_eq!(
            props.rows,
            vec![
                vec![json!("goose.managed_by"), json!("gooseflow")],
                vec![json!("team"), json!("core")],
            ]
        );

        // Non-Iceberg `expected_version` fails with the format-neutral capability error.
        let cap_err = verify_ctrl
            .execute_sql(
                "INSERT INTO lake.analytics.events_pq WITH ('expected_version' = 0) VALUES (3, 'gamma')",
                None,
            )
            .unwrap_err();
        assert!(
            cap_err
                .message
                .contains("does not support expected_version commit preconditions"),
            "unexpected error: {}",
            cap_err.message
        );

        // OPTIMIZE on non-compactable CAS tables (`goose`, `parquet`), catalog view, and missing table
        // returns clean format-neutral errors across both `execute_sql` and `optimize_table`.
        for (tbl, fmt) in [
            ("lake.analytics.events_goose", "goose"),
            ("lake.analytics.events_pq", "parquet"),
        ] {
            let expected_msg = format!("Table '{tbl}' (format '{fmt}') does not support OPTIMIZE");
            let sql_err = verify_ctrl
                .execute_sql(&format!("OPTIMIZE TABLE {tbl}"), None)
                .unwrap_err();
            assert_eq!(sql_err.code, ErrorCode::InvalidSql);
            assert_eq!(sql_err.message, expected_msg);

            let api_err = verify_ctrl
                .optimize_table(tbl, &Default::default())
                .unwrap_err();
            assert_eq!(api_err.code, ErrorCode::InvalidSql);
            assert_eq!(api_err.message, expected_msg);
        }

        for view_name in ["lake.analytics.v_events", "system.tables"] {
            let expected_msg = format!("View '{view_name}' does not support OPTIMIZE");
            let sql_err = verify_ctrl
                .execute_sql(&format!("OPTIMIZE TABLE {view_name}"), None)
                .unwrap_err();
            assert_eq!(sql_err.code, ErrorCode::InvalidSql);
            assert_eq!(sql_err.message, expected_msg);

            let api_err = verify_ctrl
                .optimize_table(view_name, &Default::default())
                .unwrap_err();
            assert_eq!(api_err.code, ErrorCode::InvalidSql);
            assert_eq!(api_err.message, expected_msg);
        }

        let missing_sql = verify_ctrl
            .execute_sql("OPTIMIZE TABLE lake.analytics.no_such_table", None)
            .unwrap_err();
        assert_eq!(missing_sql.code, ErrorCode::TableNotFound);
        assert_eq!(missing_sql.message, "Table 'lake.analytics.no_such_table' not found");

        let missing_api = verify_ctrl
            .optimize_table("lake.analytics.no_such_table", &Default::default())
            .unwrap_err();
        assert_eq!(missing_api.code, ErrorCode::TableNotFound);
        assert_eq!(missing_api.message, "Table 'lake.analytics.no_such_table' not found");

        // Unmanaged direct session cannot mutate or drop `gooseflow`-managed generic CAS tables.
        let fence_err = verify_ctrl
            .execute_sql("INSERT INTO lake.analytics.events_pq VALUES (3, 'unmanaged')", None)
            .unwrap_err();
        assert!(
            fence_err.message.contains("goose.managed_by"),
            "expected managed_by ownership error, got: {}",
            fence_err.message
        );
        assert!(
            verify_ctrl
                .execute_sql(
                    "ALTER TABLE lake.analytics.events_pq SET PROPERTIES ('team' = 'hijack')",
                    None,
                )
                .is_err()
        );
        assert!(
            verify_ctrl
                .execute_sql("DROP TABLE lake.analytics.events_pq", None)
                .is_err()
        );
    })
    .await
    .unwrap();

    // Verify HTTP `/api/v1/jobs` surfaces clean human-readable `expected_version = 0` CAS conflict
    // and format-neutral OPTIMIZE capability error on `goose serve`.
    let cas_conflict_resp = goose_control::http_post_json(
        &jobs_url,
        &json!({
            "sql": "INSERT INTO lake.analytics.events_ice WITH ('expected_version' = '0') VALUES (99, 'dup')",
            "write_origin": { "managed": "gooseflow" },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    let cas_conflict_body: serde_json::Value =
        serde_json::from_slice(&cas_conflict_resp.body).unwrap();
    assert_eq!(cas_conflict_body["state"], "FAILED");
    assert_eq!(cas_conflict_body["error_code"], "cas_conflict");
    let cas_err_msg = cas_conflict_body["error"].as_str().unwrap();
    assert!(
        cas_err_msg.starts_with(
            "CAS precondition failed: expected empty table (version 0), found version "
        ),
        "unexpected CAS conflict message: {cas_err_msg}"
    );
    assert!(
        !cas_err_msg.contains("Some(")
            && !cas_err_msg.contains("None")
            && !cas_err_msg.contains("Iceberg"),
        "raw debug output leaked in CAS conflict message: {cas_err_msg}"
    );

    let opt_goose_resp = goose_control::http_post_json(
        &jobs_url,
        &json!({
            "sql": "OPTIMIZE TABLE lake.analytics.events_goose",
            "write_origin": { "managed": "gooseflow" },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    let opt_goose_body: serde_json::Value = serde_json::from_slice(&opt_goose_resp.body).unwrap();
    let (opt_code, opt_msg) = if opt_goose_body["state"] == "FAILED" {
        (
            opt_goose_body["error_code"].as_str().unwrap(),
            opt_goose_body["error"].as_str().unwrap(),
        )
    } else {
        (
            opt_goose_body["error"]["code"].as_str().unwrap(),
            opt_goose_body["error"]["message"].as_str().unwrap(),
        )
    };
    assert_eq!(opt_code, "invalid_sql", "{opt_goose_body}");
    assert_eq!(
        opt_msg,
        "Table 'lake.analytics.events_goose' (format 'goose') does not support OPTIMIZE"
    );

    let opt_ice_resp = goose_control::http_post_json(
        &jobs_url,
        &json!({
            "sql": "OPTIMIZE TABLE lake.analytics.events_ice",
            "write_origin": { "managed": "gooseflow" },
            "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    let opt_ice_body: serde_json::Value = serde_json::from_slice(&opt_ice_resp.body).unwrap();
    assert_eq!(opt_ice_body["state"], "SUCCEEDED", "body={opt_ice_body}");

    // 3. Managed owner (`gooseflow`) can ALTER PROPERTIES, REGISTER TABLE, query, and DROP TABLE.
    let pq_key = state
        .keys_with_prefix("warehouse/analytics/events_pq")
        .into_iter()
        .find(|k| k.ends_with(".parquet"))
        .expect("events_pq parquet data file must exist on S3");
    let pq_dir = pq_key.rsplit_once('/').unwrap().0;
    let register_sql = format!(
        "REGISTER TABLE lake.analytics.ext_pq USING parquet LOCATION 's3://{BUCKET}/{pq_dir}'"
    );
    for (idx, sql) in [
        "ALTER TABLE lake.analytics.events_pq SET PROPERTIES ('retention' = '30d')",
        register_sql.as_str(),
        "DROP TABLE lake.analytics.events_goose PURGE",
    ]
    .into_iter()
    .enumerate()
    {
        let resp = goose_control::http_post_json(
            &jobs_url,
            &json!({
                "sql": sql,
                "write_origin": { "managed": "gooseflow" },
                "idempotency_key": format!("cas-gov-admin-{idx}"),
                "wait_ms": 5000
            }),
        )
        .await
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["state"], "SUCCEEDED", "sql={sql} body={body}");
    }

    let final_ctrl = control.clone();
    tokio::task::spawn_blocking(move || {
        let ext = final_ctrl
            .execute_sql(
                "SELECT id, tag FROM lake.analytics.ext_pq ORDER BY id",
                Some(10),
            )
            .unwrap();
        assert_eq!(
            ext.rows,
            vec![
                vec![json!(1), json!("alpha")],
                vec![json!(2), json!("beta")]
            ]
        );
    })
    .await
    .unwrap();

    http_server.stop().await;
    shutdown.request_shutdown();
    let _ = handle.await;
}
