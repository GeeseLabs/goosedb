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
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::runtime::SimClock;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;

use crate::WorkspaceTestExt;
use crate::prelude::*;
use crate::test_dir::TestDir;

fn query_i64_col(ctx: &mut SessionContext, sql: &str) -> Vec<i64> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows from {sql}");
    };
    let mut values = Vec::new();
    for batch in batches {
        let dense = batch.compact();
        for row in 0..dense.num_rows {
            match dense.column(0).get_scalar(row) {
                ScalarValue::Int64(v) => values.push(v),
                other => panic!("expected Int64, got {other:?}"),
            }
        }
    }
    values.sort_unstable();
    values
}

fn query_utf8_col0(ctx: &mut SessionContext, sql: &str) -> Vec<String> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows from {sql}");
    };
    let mut values = Vec::new();
    for batch in batches {
        let dense = batch.compact();
        for row in 0..dense.num_rows {
            match dense.column(0).get_scalar(row) {
                ScalarValue::Utf8(v) => values.push(v),
                other => panic!("expected Utf8, got {other:?}"),
            }
        }
    }
    values
}

#[test]
fn qualified_temp_view_normalizes_key_for_select_replace_show_and_drop() {
    let mut ctx = SessionContext::new();

    ctx.execute_etl_sql("CREATE TEMP VIEW memory.default.v AS SELECT 1::BIGINT AS x")
        .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT x FROM v"), vec![1]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT x FROM memory.default.v"),
        vec![1]
    );
    assert_eq!(query_utf8_col0(&mut ctx, "SHOW VIEWS"), vec!["v"]);

    ctx.execute_etl_sql(
        "CREATE TEMP VIEW IF NOT EXISTS memory.default.v AS SELECT 99::BIGINT AS x",
    )
    .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT x FROM v"), vec![1]);

    ctx.execute_etl_sql("CREATE OR REPLACE TEMP VIEW memory.default.v AS SELECT 2::BIGINT AS x")
        .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT x FROM v"), vec![2]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT x FROM memory.default.v"),
        vec![2]
    );
    assert_eq!(query_utf8_col0(&mut ctx, "SHOW VIEWS"), vec!["v"]);

    ctx.execute_etl_sql("DROP TEMP VIEW memory.default.v")
        .unwrap();
    assert!(query_utf8_col0(&mut ctx, "SHOW VIEWS").is_empty());
    let err = ctx.execute_etl_sql("SELECT x FROM v").unwrap_err();
    assert_eq!(err.code, ErrorCode::TableNotFound);
    let err = ctx
        .execute_etl_sql("DROP TEMP VIEW memory.default.v")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::TableNotFound);
    ctx.execute_etl_sql("DROP TEMP VIEW IF EXISTS memory.default.v")
        .unwrap();

    // Two-part default.<name> qualification also normalizes cleanly.
    ctx.execute_etl_sql("CREATE TEMP VIEW default.v2 AS SELECT 7::BIGINT AS y")
        .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT y FROM v2"), vec![7]);
    assert_eq!(query_utf8_col0(&mut ctx, "SHOW VIEWS"), vec!["v2"]);
    ctx.execute_etl_sql("DROP TEMP VIEW default.v2").unwrap();
    assert!(query_utf8_col0(&mut ctx, "SHOW VIEWS").is_empty());
}

#[test]
fn dml_optimize_and_clone_respect_registered_shadowing_over_iceberg_mount() {
    let dir = TestDir::new("layer7_iceberg_shadow_precedence");
    let base = dir.path().canonicalize().unwrap();
    let warehouse = base.join("warehouse");
    let shadow_t = base.join("shadow_t");
    std::fs::create_dir_all(&warehouse).unwrap();

    let mut ctx = SessionContext::new();
    ctx.edit_workspace(&format!(
        r#"[defaults]
catalog = "lake.default"
[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false"#,
        warehouse.to_string_lossy().replace('\\', "\\\\")
    ))
    .unwrap();

    // Create two Iceberg catalog tables in `lake.default`: `t` (2 data files) and `mem_t`.
    ctx.execute_etl_sql(
        "CREATE TABLE lake.default.t(id BIGINT);
         INSERT INTO lake.default.t VALUES (1);
         INSERT INTO lake.default.t VALUES (2);
         CREATE TABLE lake.default.mem_t(id BIGINT);
         INSERT INTO lake.default.mem_t VALUES (99)",
    )
    .unwrap();
    let catalog =
        S3CasCatalogAdapter::open(warehouse.to_str().unwrap(), Default::default()).unwrap();
    let lake_t_before = catalog
        .load_table(&["default".into()], "t")
        .unwrap()
        .unwrap()
        .pointer
        .metadata_location;

    // Register an explicit session Iceberg table `t` and a TEMP memory table `mem_t`
    // that shadow `lake.default.t` and `lake.default.mem_t`.
    let shadow_loc = shadow_t.to_string_lossy().replace('\'', "''");
    let mut shadow_setup = SessionContext::new();
    shadow_setup
        .execute_etl_sql(&format!(
            "CREATE TABLE t(id BIGINT) USING ICEBERG LOCATION '{shadow_loc}';
             INSERT INTO t VALUES (10);
             INSERT INTO t VALUES (20)"
        ))
        .unwrap();
    ctx.register_iceberg_location("t", shadow_t.to_str().unwrap(), None, Default::default())
        .unwrap();
    let mem_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mem_batch = RowVector::new(
        Arc::new(mem_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(50)]).unwrap()],
    )
    .unwrap();
    ctx.register_memory("mem_t", mem_schema, vec![mem_batch]);

    assert_eq!(query_i64_col(&mut ctx, "SELECT id FROM t"), vec![10, 20]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM lake.default.t"),
        vec![1, 2]
    );

    // DELETE, UPDATE, OPTIMIZE, and CLONE on unqualified `t` must hit `shadow_t`,
    // never `lake.default.t`.
    ctx.execute_etl_sql("DELETE FROM t WHERE id = 10").unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT id FROM t"), vec![20]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM lake.default.t"),
        vec![1, 2]
    );

    ctx.execute_etl_sql("UPDATE t SET id = 25 WHERE id = 20")
        .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT id FROM t"), vec![25]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM lake.default.t"),
        vec![1, 2]
    );

    ctx.execute_etl_sql(
        "MERGE INTO t USING (SELECT 25::BIGINT AS id UNION ALL SELECT 30::BIGINT AS id) AS src
         ON t.id = src.id
         WHEN MATCHED THEN UPDATE SET id = 26
         WHEN NOT MATCHED THEN INSERT (id) VALUES (src.id)",
    )
    .unwrap();
    assert_eq!(query_i64_col(&mut ctx, "SELECT id FROM t"), vec![26, 30]);
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM lake.default.t"),
        vec![1, 2]
    );

    ctx.execute_etl_sql("OPTIMIZE TABLE t").unwrap();
    let lake_t_after = catalog
        .load_table(&["default".into()], "t")
        .unwrap()
        .unwrap()
        .pointer
        .metadata_location;
    assert_eq!(
        lake_t_after, lake_t_before,
        "OPTIMIZE on shadowing session table must not touch lake.default.t"
    );

    let clone_dst = base.join("cloned");
    let clone_loc = clone_dst.to_string_lossy().replace('\'', "''");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE memory.default.cloned CLONE t LOCATION '{clone_loc}'"
    ))
    .unwrap();
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM memory.default.cloned"),
        vec![26, 30]
    );

    // Non-Iceberg registered shadow `mem_t` must fail DML/OPTIMIZE rather than falling through
    // to `lake.default.mem_t`.
    let del_err = ctx
        .execute_etl_sql("DELETE FROM mem_t WHERE id = 99")
        .unwrap_err();
    assert_eq!(del_err.code, ErrorCode::InvalidSql);
    let opt_err = ctx.execute_etl_sql("OPTIMIZE TABLE mem_t").unwrap_err();
    assert_eq!(opt_err.code, ErrorCode::InvalidSql);
    assert_eq!(
        opt_err.message,
        "Table 'mem_t' (format 'memory') does not support OPTIMIZE"
    );
    assert_eq!(
        query_i64_col(&mut ctx, "SELECT id FROM lake.default.mem_t"),
        vec![99]
    );
}

#[test]
fn optimize_and_dml_enforce_iceberg_mount_boundaries() {
    let dir = TestDir::new("layer7_iceberg_mount_boundaries");
    let warehouse = dir.path().join("warehouse");
    let outside = dir.path().join("outside_table");
    let clone_dst = warehouse.join("cloned");
    std::fs::create_dir_all(&warehouse).unwrap();

    // 1. S3-CAS Iceberg mount boundary: a catalog table whose metadata `location` escapes
    //    `mount.source` must be rejected uniformly by OPTIMIZE, DELETE, and CLONE.
    let mut writer = SessionContext::new();
    let outside_loc = outside.to_string_lossy().replace('\'', "''");
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE out_tbl(id BIGINT) USING ICEBERG LOCATION '{outside_loc}';
             INSERT INTO out_tbl VALUES (1);
             INSERT INTO out_tbl VALUES (2)"
        ))
        .unwrap();
    let in_warehouse = warehouse.join("escaped");
    let in_warehouse_loc = in_warehouse.to_string_lossy().replace('\'', "''");
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE in_tbl(id BIGINT) USING ICEBERG LOCATION '{in_warehouse_loc}';
             INSERT INTO in_tbl VALUES (1)"
        ))
        .unwrap();
    let catalog =
        S3CasCatalogAdapter::open(warehouse.to_str().unwrap(), Default::default()).unwrap();
    let committed = catalog
        .register_table(
            &["default".into()],
            "escaped",
            in_warehouse.to_str().unwrap(),
        )
        .unwrap();
    // Tamper the table metadata's `location` to point outside the warehouse mount root.
    let meta_path =
        goose_io::local_path_from_location(&committed.pointer.metadata_location).unwrap();
    let raw = std::fs::read_to_string(&meta_path).unwrap();
    let old_canon = in_warehouse.canonicalize().unwrap();
    let new_canon = outside.canonicalize().unwrap();
    let old_uri = format!("file://{}", old_canon.to_string_lossy());
    let new_uri = format!("file://{}", new_canon.to_string_lossy());
    let tampered = raw.replacen(
        &format!("\"location\":\"{}\"", old_uri.replace('\\', "\\\\")),
        &format!("\"location\":\"{}\"", new_uri.replace('\\', "\\\\")),
        1,
    );
    assert_ne!(
        tampered, raw,
        "expected metadata location field to be rewritten"
    );
    std::fs::write(&meta_path, tampered).unwrap();

    let mut ctx = SessionContext::new();
    ctx.edit_workspace(&format!(
        r#"[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false"#,
        warehouse.to_string_lossy().replace('\\', "\\\\")
    ))
    .unwrap();

    let opt_err = ctx
        .execute_etl_sql("OPTIMIZE TABLE lake.default.escaped")
        .unwrap_err();
    assert_eq!(opt_err.code, ErrorCode::AccessDenied, "{opt_err}");
    assert!(opt_err.message.contains("outside its Iceberg mount"));

    let dml_err = ctx
        .execute_etl_sql("DELETE FROM lake.default.escaped WHERE id = 1")
        .unwrap_err();
    assert_eq!(dml_err.code, ErrorCode::AccessDenied, "{dml_err}");
    assert!(dml_err.message.contains("outside its Iceberg mount"));

    let clone_loc = clone_dst.to_string_lossy().replace('\'', "''");
    let clone_err = ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE c LOCATION '{clone_loc}' CLONE lake.default.escaped"
        ))
        .unwrap_err();
    assert_eq!(clone_err.code, ErrorCode::AccessDenied, "{clone_err}");
    assert!(clone_err.message.contains("outside its Iceberg mount"));

    // 2. Directory-mounted Iceberg table boundary: OPTIMIZE must enforce `validate_table_boundary`
    //    (rejecting a table directory that is itself a mount root).
    let dir_mount = dir.path().canonicalize().unwrap().join("dir_mount");
    let events_dir = dir_mount.join("events");
    std::fs::create_dir_all(&dir_mount).unwrap();
    let events_loc = events_dir.to_string_lossy().replace('\'', "''");
    let mut dir_ctx = SessionContext::new();
    dir_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE tmp_events(id BIGINT) USING ICEBERG LOCATION '{events_loc}';
             INSERT INTO tmp_events VALUES (1);
             INSERT INTO tmp_events VALUES (2)"
        ))
        .unwrap();
    let mut reader = SessionContext::new();
    reader
        .edit_workspace(&format!(
            r#"[catalogs.d]
type = "directory"
uri = "{}"
read_only = false
[catalogs.sub]
type = "directory"
uri = "{}"
read_only = false"#,
            dir_mount.to_string_lossy().replace('\\', "\\\\"),
            events_dir.to_string_lossy().replace('\\', "\\\\"),
        ))
        .unwrap();
    let boundary_err = reader
        .execute_etl_sql("OPTIMIZE TABLE d.events")
        .unwrap_err();
    assert_eq!(boundary_err.code, ErrorCode::InvalidSql, "{boundary_err}");
    assert!(
        boundary_err
            .message
            .contains("mount or active namespace root"),
        "{boundary_err}"
    );
    let dml_boundary_err = reader
        .execute_etl_sql("DELETE FROM d.events WHERE id = 1")
        .unwrap_err();
    assert_eq!(
        dml_boundary_err.code,
        ErrorCode::InvalidSql,
        "{dml_boundary_err}"
    );
    assert!(
        dml_boundary_err
            .message
            .contains("mount or active namespace root"),
        "{dml_boundary_err}"
    );
}

#[test]
fn script_sandbox_timeout_propagates_to_query_state_deadline() {
    let clock = Arc::new(SimClock::new(1_000_000));
    let global = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .build();
    let db = Database::from_context(SessionContext::new().with_global_context(global));

    // Within deadline: returns row cleanly.
    let ok_session = db.session(Default::default()).unwrap();
    let mut ok_stream = ok_session
        .execute_sql_script("SET sandbox_timeout_ms = 5; SELECT 42::BIGINT AS x")
        .unwrap();
    clock.advance_by(1_000_000); // 1 ms < 5 ms
    let batch = ok_stream.next_batch().unwrap().expect("expected row batch");
    assert_eq!(batch.column(0).get_scalar(0), ScalarValue::Int64(42));
    assert!(ok_stream.next_batch().unwrap().is_none());

    // Expired before first poll: QueryState::check_running catches the sandbox timeout at
    // the QueryStream::next boundary even for a trivial constant SELECT.
    let expired_session = db.session(Default::default()).unwrap();
    let mut expired_stream = expired_session
        .execute_sql_script("SET sandbox_timeout_ms = 5; SELECT 42::BIGINT AS x")
        .unwrap();
    clock.advance_by(10_000_000); // 10 ms > 5 ms
    let err = expired_stream.next_batch().unwrap_err();
    assert_eq!(err.code, ErrorCode::Timeout, "{err}");
    assert_eq!(expired_session.progress().phase, "failed");
}

#[test]
fn cancel_during_planning_transitions_progress_immediately_to_cancelled() {
    let mut ctx = SessionContext::new();
    ctx.edit_workspace(
        r#"[catalogs.s]
type = "sample"
dataset = "tpch""#,
    )
    .unwrap();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let armed = Arc::new(AtomicBool::new(true));
    let entered_cb = entered.clone();
    let release_cb = release.clone();
    let armed_cb = armed.clone();
    ctx.set_catalog_filter(move |_name, _alias, _loc, is_scan| {
        if is_scan && armed_cb.swap(false, Ordering::AcqRel) {
            entered_cb.wait();
            release_cb.wait();
        }
        true
    });

    let db = Database::from_context(ctx);
    let session = Arc::new(db.session(Default::default()).unwrap());
    let worker_session = session.clone();
    let worker = std::thread::spawn(move || worker_session.query("SELECT * FROM s.nation", &[]));

    // Block inside SqlBinder / mount lookup while QueryPhase == Planning.
    entered.wait();
    assert_eq!(session.progress().phase, "planning");

    // Cancel must immediately advance Planning -> Cancelled before binding unwinds.
    session.cancel();
    assert_eq!(session.progress().phase, "cancelled");

    release.wait();
    let err = worker
        .join()
        .unwrap()
        .err()
        .expect("cancelled query must fail");
    assert_eq!(err.code, ErrorCode::Cancelled, "{err}");
    assert_eq!(session.progress().phase, "cancelled");
}
