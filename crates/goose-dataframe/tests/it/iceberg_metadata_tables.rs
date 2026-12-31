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

use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::prelude::*;
use crate::test_dir::TestDir;

const BASE_TS_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00.000Z

fn fixed_ctx(ts_ms: u64) -> SessionContext {
    let global = GlobalContext::builder_from_host()
        .fixed_time(UNIX_EPOCH + Duration::from_millis(ts_ms))
        .build();
    SessionContext::new().with_global_context(global)
}

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("query failed:\nSQL: {sql}\nERR: {e}"))
    else {
        panic!("expected rows from {sql}");
    };
    let mut out = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows {
            out.push(
                (0..batch.columns.len())
                    .map(|c| batch.column(c).get_scalar(r))
                    .collect(),
            );
        }
    }
    out
}

fn single_i64(ctx: &mut SessionContext, sql: &str) -> i64 {
    let rows = query_rows(ctx, sql);
    assert_eq!(rows.len(), 1, "expected 1 row from {sql}, got {rows:?}");
    match &rows[0][0] {
        ScalarValue::Int64(v) => *v,
        ScalarValue::Int32(v) => i64::from(*v),
        ScalarValue::Decimal128(v, _, 0) => *v as i64,
        other => panic!("expected integer from {sql}, got {other:?}"),
    }
}

#[test]
fn local_iceberg_all_five_metadata_tables_and_maintenance_receipts() {
    let dir = TestDir::new("iceberg_metadata_tables_local");
    let tbl_dir = dir.path().join("sales");
    let loc = tbl_dir.to_string_lossy().replace('\'', "''");

    let mut ctx = fixed_ctx(BASE_TS_MS + 10_000);
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE sales (id BIGINT, region VARCHAR, val BIGINT) \
         USING ICEBERG PARTITION BY (region) LOCATION '{loc}'"
    ))
    .unwrap();

    // 1. Empty Iceberg table: all 5 metadata table functions return 0 rows cleanly on both
    //    registered catalog names and direct paths/URIs, with the expected output schemas.
    for meta in ["snapshots", "history", "files", "manifests", "partitions"] {
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM iceberg_{meta}('sales')")
            ),
            0,
            "empty table should have 0 rows in iceberg_{meta}('sales')"
        );
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM iceberg_{meta}('{loc}')")
            ),
            0,
            "empty table should have 0 rows in iceberg_{meta}('{loc}')"
        );
    }
    let SqlOutput::Rows {
        schema: snap_schema,
        ..
    } = ctx
        .execute_etl_sql("SELECT * FROM iceberg_snapshots('sales')")
        .unwrap()
    else {
        panic!("expected rows");
    };
    let snap_cols: Vec<String> = snap_schema.fields.iter().map(|f| f.name.clone()).collect();
    assert_eq!(
        snap_cols,
        vec![
            "committed_at",
            "snapshot_id",
            "parent_id",
            "operation",
            "manifest_list",
            "summary",
        ]
    );

    // Undocumented dot-suffix and $-suffix identifiers fail lookup with explicit migration hints.
    for (bad_sql, expected_hint) in [
        (
            "SELECT * FROM sales.snapshots",
            "Use iceberg_snapshots('sales')",
        ),
        ("DESCRIBE sales.snapshots", "Use iceberg_snapshots('sales')"),
        (
            "SELECT * FROM \"sales$files\"",
            "Use iceberg_files('sales')",
        ),
        (
            "DESCRIBE \"sales$partitions\"",
            "Use iceberg_partitions('sales')",
        ),
    ] {
        let err = ctx.execute_etl_sql(bad_sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{bad_sql}: {err}");
        assert!(
            err.message.contains(expected_hint),
            "{bad_sql}: expected '{expected_hint}' in '{err}'"
        );
    }

    // 2. Commit 3 snapshots across 2 partitions ('us' and 'eu') at distinct UTC timestamps so
    //    compaction has multiple files per partition to merge and committed_at is strictly ordered.
    for (ts, sql) in [
        (
            BASE_TS_MS + 10_000,
            "INSERT INTO sales \
             SELECT 1::BIGINT AS id, 'us' AS region, 10::BIGINT AS val \
             UNION ALL SELECT 2::BIGINT, 'eu', 20::BIGINT",
        ),
        (
            BASE_TS_MS + 20_000,
            "INSERT INTO sales SELECT 3::BIGINT AS id, 'us' AS region, 30::BIGINT AS val",
        ),
        (
            BASE_TS_MS + 30_000,
            "INSERT INTO sales SELECT 4::BIGINT AS id, 'eu' AS region, 40::BIGINT AS val",
        ),
    ] {
        let mut writer = fixed_ctx(ts);
        writer.register_iceberg("sales", &tbl_dir, None).unwrap();
        writer.execute_etl_sql(sql).unwrap();
    }
    ctx = fixed_ctx(BASE_TS_MS + 60_000);
    ctx.register_iceberg("sales", &tbl_dir, None).unwrap();

    // `snapshots`: 3 append snapshots with unbroken parent_id chain and populated summary Variant.
    let snaps = query_rows(
        &mut ctx,
        "SELECT snapshot_id, parent_id, operation, summary['operation'] \
         FROM iceberg_snapshots('sales') ORDER BY committed_at, snapshot_id",
    );
    assert_eq!(snaps.len(), 3);
    let ScalarValue::Int64(s1) = snaps[0][0] else {
        panic!("expected snapshot_id");
    };
    let ScalarValue::Int64(s2) = snaps[1][0] else {
        panic!("expected snapshot_id");
    };
    let ScalarValue::Int64(s3) = snaps[2][0] else {
        panic!("expected snapshot_id");
    };
    assert!(matches!(snaps[0][1], ScalarValue::Null(_)));
    assert_eq!(snaps[1][1], ScalarValue::Int64(s1));
    assert_eq!(snaps[2][1], ScalarValue::Int64(s2));
    for row in &snaps {
        assert_eq!(row[2], ScalarValue::Utf8("append".into()));
    }

    // `history`: 3 entries, all ancestors of current snapshot.
    let hist = query_rows(
        &mut ctx,
        "SELECT snapshot_id, parent_id, is_current_ancestor FROM iceberg_history('sales')",
    );
    assert_eq!(hist.len(), 3);
    assert_eq!(hist[0][0], ScalarValue::Int64(s1));
    assert_eq!(hist[1][0], ScalarValue::Int64(s2));
    assert_eq!(hist[2][0], ScalarValue::Int64(s3));
    for row in &hist {
        assert_eq!(row[2], ScalarValue::Boolean(true));
    }

    // `files`: 4 live data files (2 in 'us', 2 in 'eu'), total 4 records, all content=0.
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('sales')"),
        4
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            &format!("SELECT COUNT(*) FROM iceberg_files('{loc}')")
        ),
        4
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            "SELECT SUM(record_count) FROM iceberg_files('sales')"
        ),
        4
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            "SELECT COUNT(*) FROM iceberg_files('sales') WHERE content = 0 AND file_size_in_bytes > 0"
        ),
        4
    );

    // `manifests`: 3 manifests before rewrite.
    let manifests_before = single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_manifests('sales')");
    assert_eq!(manifests_before, 3);

    // `partitions`: 2 partitions ('eu' and 'us'), each with 2 files and 2 records.
    let parts_before = query_rows(
        &mut ctx,
        "SELECT CAST(partition['region'] AS VARCHAR) AS reg, file_count, record_count, \
                position_delete_file_count, equality_delete_file_count \
         FROM iceberg_partitions('sales') ORDER BY reg",
    );
    assert_eq!(parts_before.len(), 2);
    assert_eq!(parts_before[0][1], ScalarValue::Int32(2));
    assert_eq!(parts_before[0][2], ScalarValue::Int64(2));
    assert_eq!(parts_before[0][3], ScalarValue::Int32(0));
    assert_eq!(parts_before[0][4], ScalarValue::Int32(0));
    assert_eq!(parts_before[1][1], ScalarValue::Int32(2));
    assert_eq!(parts_before[1][2], ScalarValue::Int64(2));

    // 3. Cross-check OPTIMIZE TABLE WITH (compaction) receipt against `snapshots`, `files`,
    //    `partitions`.
    let opt_rows = query_rows(&mut ctx, "OPTIMIZE TABLE sales");
    assert_eq!(opt_rows.len(), 1);
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('sales')"),
        4
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            "SELECT COUNT(*) FROM iceberg_snapshots('sales') WHERE operation = 'replace'"
        ),
        1
    );
    // Compaction merged 2 files/partition -> 1 file/partition (2 files total), preserving 4 rows.
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('sales')"),
        2
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            "SELECT SUM(record_count) FROM iceberg_files('sales')"
        ),
        4
    );
    let parts_after = query_rows(
        &mut ctx,
        "SELECT file_count, record_count FROM iceberg_partitions('sales')",
    );
    assert_eq!(parts_after.len(), 2);
    for row in parts_after {
        assert_eq!(row[0], ScalarValue::Int32(1));
        assert_eq!(row[1], ScalarValue::Int64(2));
    }

    // 4. Cross-check MANIFESTS rewrite receipt against `manifests`.
    let rewrite_rows = query_rows(&mut ctx, "OPTIMIZE TABLE sales WITH (MANIFESTS = TRUE)");
    assert_eq!(rewrite_rows.len(), 1);
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_manifests('sales')"),
        1
    );
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('sales')"),
        2
    );

    // 5. Cross-check EXPIRE_SNAPSHOTS receipt against `snapshots` & `history`.
    let expire_rows = query_rows(
        &mut ctx,
        "OPTIMIZE TABLE sales WITH (EXPIRE_SNAPSHOTS = TRUE, RETAIN_LAST = 1, OLDER_THAN = '0s')",
    );
    assert_eq!(expire_rows.len(), 1);
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('sales')"),
        1
    );
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_history('sales')"),
        1
    );

    // 6. Metadata suffix targets are not writable tables and hint the table function.
    let ins_err = ctx
        .execute_etl_sql("INSERT INTO sales.snapshots SELECT * FROM iceberg_snapshots('sales')")
        .unwrap_err();
    assert_eq!(ins_err.code, ErrorCode::TableNotFound);
    assert!(
        ins_err.message.contains("Use iceberg_snapshots('sales')"),
        "{ins_err}"
    );
}

#[test]
fn iceberg_metadata_resolution_precedence_columns_and_nested_namespaces() {
    let dir = TestDir::new("iceberg_metadata_precedence");
    let mut ctx = fixed_ctx(BASE_TS_MS + 10_000);

    // 1. Columns sharing the exact names of all 5 metadata tables.
    let col_dir = dir.path().join("events");
    let col_loc = col_dir.to_string_lossy().replace('\'', "''");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE events (\
           id BIGINT, snapshots BIGINT, history VARCHAR, files BIGINT, \
           manifests VARCHAR, partitions BIGINT\
         ) USING ICEBERG LOCATION '{col_loc}'; \
         INSERT INTO events VALUES (1, 777, 'h', 888, 'm', 999)"
    ))
    .unwrap();

    // Qualified column references (`events.snapshots`, `events.files`) resolve to columns!
    let col_vals = query_rows(
        &mut ctx,
        "SELECT events.snapshots, events.files, events.partitions FROM events",
    );
    assert_eq!(
        col_vals,
        vec![vec![
            ScalarValue::Int64(777),
            ScalarValue::Int64(888),
            ScalarValue::Int64(999),
        ]]
    );

    // Explicit metadata table function (`FROM iceberg_snapshots('events')`) resolves cleanly.
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_snapshots('events')"),
        1
    );

    // Both column `e.snapshots` and `iceberg_snapshots('events')` coexist in one query!
    let joined = query_rows(
        &mut ctx,
        "SELECT e.snapshots, s.operation \
         FROM events AS e CROSS JOIN iceberg_snapshots('events') AS s",
    );
    assert_eq!(
        joined,
        vec![vec![
            ScalarValue::Int64(777),
            ScalarValue::Utf8("append".into()),
        ]]
    );

    // Unpartitioned non-empty table `iceberg_partitions('events')`: 1 aggregate row with
    // spec_id = 0, `{}` partition, zero delete counts, and non-null last_updated_snapshot_id.
    let unpart_rows = query_rows(
        &mut ctx,
        "SELECT CAST(partition AS VARCHAR), spec_id, record_count, file_count, \
                position_delete_record_count, position_delete_file_count, \
                equality_delete_record_count, equality_delete_file_count, \
                last_updated_snapshot_id \
         FROM iceberg_partitions('events')",
    );
    assert_eq!(unpart_rows.len(), 1);
    assert_eq!(unpart_rows[0][0], ScalarValue::Utf8("{}".into()));
    assert_eq!(unpart_rows[0][1], ScalarValue::Int32(0));
    assert_eq!(unpart_rows[0][2], ScalarValue::Int64(1));
    assert_eq!(unpart_rows[0][3], ScalarValue::Int32(1));
    assert_eq!(unpart_rows[0][4], ScalarValue::Int64(0));
    assert_eq!(unpart_rows[0][5], ScalarValue::Int32(0));
    assert_eq!(unpart_rows[0][6], ScalarValue::Int64(0));
    assert_eq!(unpart_rows[0][7], ScalarValue::Int32(0));
    let ScalarValue::Int64(events_snap_id) = unpart_rows[0][8] else {
        panic!("expected non-null last_updated_snapshot_id");
    };

    // Time travel on Iceberg metadata table functions fails closed with format-neutral InvalidSql.
    for bad_tt_meta in [
        format!("SELECT * FROM iceberg_files('events') AT (VERSION => {events_snap_id})"),
        "SELECT * FROM iceberg_snapshots('events') AT (TIMESTAMP => '2026-01-01T00:00:10Z')"
            .to_owned(),
    ] {
        let err = ctx.execute_etl_sql(&bad_tt_meta).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{bad_tt_meta}: {err}");
        assert!(
            err.message.contains("does not support time travel (AT)"),
            "{bad_tt_meta}: {err}"
        );
    }

    // 2. Nested namespace / real table collision: real table `ns.snapshots` exists alongside `ns`.
    let ns_parent_dir = dir.path().join("ns_parent");
    let ns_parent_loc = ns_parent_dir.to_string_lossy().replace('\'', "''");
    let ns_child_dir = dir.path().join("ns_snapshots");
    let ns_child_loc = ns_child_dir.to_string_lossy().replace('\'', "''");

    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 10::BIGINT AS parent_col) TO '{ns_parent_loc}' WITH (FORMAT ICEBERG, OVERWRITE TRUE); \
         COPY (SELECT 42::BIGINT AS real_col UNION ALL SELECT 43::BIGINT) TO '{ns_child_loc}' WITH (FORMAT ICEBERG, OVERWRITE TRUE)"
    ))
    .unwrap();
    ctx.register_iceberg("ns", &ns_parent_dir, None).unwrap();
    ctx.register_iceberg("ns.snapshots", &ns_child_dir, None)
        .unwrap();

    // Real table `ns.snapshots` reads and describes directly without magic suffix ambiguity.
    assert_eq!(
        single_i64(&mut ctx, "SELECT SUM(real_col) FROM ns.snapshots"),
        85
    );
    let ns_snap_id = single_i64(
        &mut ctx,
        "SELECT snapshot_id FROM iceberg_snapshots('ns.snapshots')",
    );
    assert_eq!(
        single_i64(
            &mut ctx,
            &format!("SELECT SUM(real_col) FROM ns.snapshots AT (VERSION => {ns_snap_id})")
        ),
        85
    );
    let desc_real: Vec<String> = query_rows(&mut ctx, "DESCRIBE ns.snapshots")
        .into_iter()
        .map(|r| r[0].to_string())
        .collect();
    assert_eq!(desc_real, vec!["real_col"]);
    assert_eq!(
        single_i64(&mut ctx, "SELECT COUNT(*) FROM iceberg_files('ns')"),
        1
    );

    // Trailing `.snapshots` on `ns.snapshots` or `ns.files` now fails lookup with a function hint.
    for (bad_sql, hint) in [
        (
            "SELECT COUNT(*) FROM ns.snapshots.snapshots",
            "Use iceberg_snapshots('ns.snapshots')",
        ),
        (
            "DESCRIBE ns.snapshots.snapshots",
            "Use iceberg_snapshots('ns.snapshots')",
        ),
        ("SELECT COUNT(*) FROM ns.files", "Use iceberg_files('ns')"),
    ] {
        let err = ctx.execute_etl_sql(bad_sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{bad_sql}: {err}");
        assert!(err.message.contains(hint), "{bad_sql}: {err}");
    }

    // 3. Non-Iceberg table, CTE, and missing table:
    //    - Dot-suffixes return TableNotFound with `Use iceberg_snapshots('<parent>')`.
    //    - Explicit `iceberg_snapshots('mem_t')` and `mem_t AT (VERSION => 1)` return
    //      format-neutral capability diagnostics.
    let mem_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mem_batch = RowVector::new(
        std::sync::Arc::new(mem_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap()],
    )
    .unwrap();
    ctx.register_memory("mem_t", mem_schema, vec![mem_batch]);

    for (sql, hint) in [
        (
            "SELECT * FROM mem_t.snapshots",
            "Use iceberg_snapshots('mem_t')",
        ),
        ("DESCRIBE mem_t.snapshots", "Use iceberg_snapshots('mem_t')"),
        (
            "WITH c AS (SELECT 1 AS id) SELECT * FROM c.snapshots",
            "Use iceberg_snapshots('c')",
        ),
        (
            "SELECT * FROM no_such_table.snapshots",
            "Use iceberg_snapshots('no_such_table')",
        ),
    ] {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{sql}: {err}");
        assert!(err.message.contains(hint), "{sql}: {err}");
    }

    let cap_err = ctx
        .execute_etl_sql("SELECT * FROM iceberg_snapshots('mem_t')")
        .unwrap_err();
    assert_eq!(cap_err.code, ErrorCode::InvalidSql);
    assert!(
        cap_err
            .message
            .starts_with("Table 'mem_t' (format 'memory') does not support iceberg_snapshots()"),
        "{cap_err}"
    );
    let tt_err = ctx
        .execute_etl_sql("SELECT * FROM mem_t AT (VERSION => 1)")
        .unwrap_err();
    assert_eq!(tt_err.code, ErrorCode::InvalidSql);
    assert!(
        tt_err
            .message
            .starts_with("Table 'mem_t' (format 'memory') does not support time travel (AT)"),
        "{tt_err}"
    );
}

#[test]
fn iceberg_uuid_fixed_and_nanosecond_columns_work_in_sql() {
    let dir = TestDir::new("iceberg_stored_types_sql");
    let table = dir.path().join("events");
    let location = table.to_string_lossy().replace('\'', "''");
    let mut ctx = fixed_ctx(BASE_TS_MS);
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE template (id BIGINT, u VARCHAR, f VARBINARY, n TIMESTAMP, z TIMESTAMP) \
         USING ICEBERG LOCATION '{location}'"
    ))
    .unwrap();
    // SQL cannot declare these types, so give the empty table an external schema.
    let path = table.join("metadata/v1.metadata.json");
    let mut metadata = std::fs::read_to_string(&path).unwrap();
    for (name, ty) in [
        ("u", "uuid"),
        ("f", "fixed[4]"),
        ("n", "timestamp_ns"),
        ("z", "timestamptz_ns"),
    ] {
        let field = metadata.find(&format!("\"{name}\"")).unwrap();
        let key = field + metadata[field..].find("\"type\"").unwrap() + "\"type\"".len();
        let start = key + metadata[key..].find('"').unwrap() + 1;
        let end = start + metadata[start..].find('"').unwrap();
        metadata.replace_range(start..end, ty);
    }
    std::fs::write(&path, metadata).unwrap();

    let mut ctx = fixed_ctx(BASE_TS_MS + 1_000);
    ctx.register_iceberg("events", &table, None).unwrap();
    for (id, digit, micros) in [(1, 'A', "000001"), (2, 'B', "000002")] {
        let u = format!("{digit}79C3E09-677C-4BBD-A479-3F349CB785E7");
        ctx.execute_etl_sql(&format!(
            "INSERT INTO events SELECT {id}::BIGINT, '{u}', X'0{id}0203FF', \
             TIMESTAMP '1969-12-31 23:59:59.{micros}', TIMESTAMP '2026-01-01 00:00:00.{micros}'"
        ))
        .unwrap();
    }
    for filter in [
        "u = 'b79c3e09-677c-4bbd-a479-3f349cb785e7'",
        "f > X'010203FF'",
        "n >= TIMESTAMP '1969-12-31 23:59:59.000002'",
        "z = TIMESTAMP '2026-01-01 00:00:00.000002'",
    ] {
        let rows = query_rows(&mut ctx, &format!("SELECT * FROM events WHERE {filter}"));
        assert_eq!(
            rows,
            [[
                ScalarValue::Int64(2),
                ScalarValue::Utf8("b79c3e09-677c-4bbd-a479-3f349cb785e7".into()),
                ScalarValue::Binary(vec![2, 2, 3, 0xff]),
                ScalarValue::TimestampMicros(-999_998),
                ScalarValue::TimestampMicros(BASE_TS_MS as i64 * 1_000 + 2),
            ]],
            "{filter}"
        );
    }
    let bounds = query_rows(&mut ctx, "SELECT lower_bounds FROM iceberg_files('events')");
    assert_eq!(bounds.len(), 2);
    for row in bounds {
        let bounds = row[0].to_string();
        assert!(
            bounds.contains("79c3e09-677c-4bbd-a479-3f349cb785e7"),
            "{bounds}"
        );
    }
    let error = ctx
        .execute_etl_sql("INSERT INTO events (id, f) SELECT 3::BIGINT, X'01'")
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert_eq!(single_i64(&mut ctx, "SELECT COUNT(*) FROM events"), 2);
}

#[test]
fn optimize_incremental_replaces_preserve_appends_and_completed_batches() {
    let dir = TestDir::new("incremental_compaction");
    let root = dir.path().join("events");
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        ..Default::default()
    });
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE events(id BIGINT) USING iceberg LOCATION '{}'",
        root.display()
    ))
    .unwrap();
    for id in 0..6 {
        ctx.execute_etl_sql(&format!("INSERT INTO events VALUES ({id})"))
            .unwrap();
    }
    let optimize =
        "OPTIMIZE events WITH (FORCE, STRATEGY 'binpack', TARGET_FILE_SIZE '1B', BATCH_GROUPS 2)";
    let replaces = "SELECT count(*) FROM iceberg_snapshots('events') WHERE operation = 'replace'";
    // Force the third LPT input to fail after publishing the first pair.
    let config = goose_lakehouse::DataCompactionConfig {
        target_file_size_bytes: 1,
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = goose_lakehouse::plan_data_compaction(&root, &config).unwrap();
    assert_eq!(plan.groups.len(), 6);
    let path = goose_lakehouse::iceberg::metadata::resolve_iceberg_path(
        &root,
        &plan.groups[2].input_file_paths[0],
    );
    let original = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"truncated").unwrap();
    assert!(ctx.execute_etl_sql(optimize).is_err());
    std::fs::write(&path, original).unwrap();
    assert_eq!(single_i64(&mut ctx, replaces), 1);

    let mut writer = SessionContext::new();
    writer.register_iceberg("events", &root, None).unwrap();
    std::thread::scope(|s| {
        s.spawn(move || {
            writer
                .execute_etl_sql("INSERT INTO events VALUES (6)")
                .unwrap()
        });
        ctx.execute_etl_sql(optimize).unwrap();
    });
    let mut reader = SessionContext::new();
    reader.register_iceberg("events", &root, None).unwrap();
    assert!((4..=5).contains(&single_i64(&mut reader, replaces)));
    assert_eq!(
        single_i64(&mut reader, "SELECT count(DISTINCT id) FROM events"),
        7
    );
    assert_eq!(single_i64(&mut reader, "SELECT count(*) FROM events"), 7);
}

#[test]
fn optimize_cluster_ranges_and_curves() {
    let dir = TestDir::new("optimize_cluster");
    let root = dir.path().join("points");
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: 4,
        ..Default::default()
    });
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE points(x BIGINT, y BIGINT) USING iceberg LOCATION '{}'",
        root.display()
    ))
    .unwrap();
    for offset in 0..2 {
        ctx.execute_etl_sql(&format!(
            "INSERT INTO points SELECT id * 2 + {offset}, id % 11 FROM range(8192) r(id)"
        ))
        .unwrap();
    }
    let snapshots = "SELECT count(*) FROM iceberg_snapshots('points')";
    let before = single_i64(&mut ctx, snapshots);
    ctx.execute_etl_sql("OPTIMIZE points WITH (STRATEGY 'binpack', MIN_FILE_SIZE '1B')")
        .unwrap();
    assert_eq!(single_i64(&mut ctx, snapshots), before);
    let total_input_bytes: u64 = goose_lakehouse::IcebergTableSource::open("points", &root, None)
        .unwrap()
        .try_data_files()
        .unwrap()
        .iter()
        .map(|file| file.file_size_in_bytes.max(0) as u64)
        .sum();
    let split_target = total_input_bytes.div_ceil(2).max(1);
    let cluster = format!(
        "OPTIMIZE points WITH (STRATEGY 'CLUSTER', CLUSTER BY (x), TARGET_FILE_SIZE '{split_target}B')"
    );
    ctx.execute_etl_sql(&cluster).unwrap();
    let table = goose_lakehouse::IcebergTableSource::open("points", &root, None).unwrap();
    let mut ranges: Vec<_> = table
        .try_data_files()
        .unwrap()
        .iter()
        .map(|file| {
            let id = table.field_ids()[0];
            let decode = |bytes: &[u8]| i64::from_le_bytes(bytes.try_into().unwrap());
            (
                decode(&file.lower_bounds[&id]),
                decode(&file.upper_bounds[&id]),
            )
        })
        .collect();
    ranges.sort();
    assert!(
        ranges.len() > 1 && ranges.windows(2).all(|w| w[0].1 < w[1].0),
        "{ranges:?}"
    );
    ctx.execute_etl_sql(&format!(
        "OPTIMIZE points WITH (CLUSTER BY (x), TARGET_FILE_SIZE '{split_target}B')"
    ))
    .unwrap();
    assert_eq!(single_i64(&mut ctx, snapshots), before + 1);
    for strategy in ["zorder", "hilbert"] {
        ctx.execute_etl_sql(&format!("OPTIMIZE points WITH (STRATEGY '{strategy}', CLUSTER_BY (x, y), FORCE, MAX_BATCH_BYTES '1GB')")).unwrap();
        assert_eq!(
            single_i64(&mut ctx, "SELECT count(DISTINCT x) FROM points"),
            16384
        );
    }
    assert!(
        ctx.execute_etl_sql("OPTIMIZE points WITH (STRATEGY 'zorder', CLUSTER BY (x,y,x,y,x))")
            .is_err()
    );
}

#[test]
fn direct_path_and_mounted_iceberg_metadata_sql_reads_zero_avro_files() {
    let dir = TestDir::new("iceberg_metadata_zero_avro");

    // 1. Create a standalone Iceberg table inside a directory mount and an attached CAS Iceberg
    //    catalog table.
    let dir_mount = dir.path().join("dir_mount");
    let direct_dir = dir_mount.join("direct_sales");
    let direct_loc = direct_dir.to_string_lossy().replace('\'', "''");
    let warehouse_dir = dir.path().join("warehouse");
    std::fs::create_dir_all(&dir_mount).unwrap();
    std::fs::create_dir_all(&warehouse_dir).unwrap();
    let ws_toml = format!(
        r#"version = 1
[catalogs.lake]
type = "cas"
uri = "{}"
read_only = false

[catalogs.files]
type = "directory"
uri = "{}"
read_only = false
"#,
        warehouse_dir.to_string_lossy().replace('\\', "/"),
        dir_mount.to_string_lossy().replace('\\', "/"),
    );
    {
        let mut setup = fixed_ctx(BASE_TS_MS);
        setup
            .apply_workspace_text(
                &ws_toml,
                goose_lakehouse::workspace::TrustPosture::TrustedHost,
            )
            .unwrap();
        setup
            .execute_etl_sql(&format!(
                "CREATE TABLE s (id BIGINT, region VARCHAR) USING ICEBERG LOCATION '{direct_loc}' PARTITION BY (region); \
                 INSERT INTO s VALUES (1, 'us'), (2, 'eu'); \
                 INSERT INTO s VALUES (3, 'us')"
            ))
            .unwrap();
        setup
            .execute_etl_sql(
                "CREATE TABLE lake.default.orders (id BIGINT, region VARCHAR) USING ICEBERG PARTITION BY (region); \
                 INSERT INTO lake.default.orders VALUES (10, 'ap'), (20, 'eu')",
            )
            .unwrap();
    }

    // Collect and hide every `.avro` file under both tables.
    let mut hidden = Vec::new();
    let mut stack = vec![direct_dir.clone(), warehouse_dir.clone()];
    while let Some(cur) = stack.pop() {
        for entry in std::fs::read_dir(&cur).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                let off = path.with_extension("avro.off");
                std::fs::rename(&path, &off).unwrap();
                hidden.push((off, path));
            }
        }
    }
    assert!(!hidden.is_empty(), "expected Avro metadata files to hide");

    // 2. Fresh SQL session: direct-path, directory-mount, and CAS-catalog queries on `$snapshots`,
    //    `$history`, and `EXPLAIN` on `$manifests`/`$partitions` must succeed with zero `.avro`.
    let mut ctx = fixed_ctx(BASE_TS_MS + 1000);
    ctx.apply_workspace_text(
        &ws_toml,
        goose_lakehouse::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();

    for (target, expected_snaps) in [
        (direct_loc.as_str(), 2),
        ("files.direct_sales", 2),
        ("lake.default.orders", 1),
    ] {
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM iceberg_snapshots('{target}')")
            ),
            expected_snaps,
            "{target}"
        );
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM iceberg_history('{target}')")
            ),
            expected_snaps,
            "{target}"
        );
        ctx.execute_etl_sql(&format!(
            "EXPLAIN SELECT * FROM iceberg_manifests('{target}')"
        ))
        .unwrap();
        ctx.execute_etl_sql(&format!(
            "EXPLAIN SELECT * FROM iceberg_partitions('{target}')"
        ))
        .unwrap();
        assert!(
            query_rows(
                &mut ctx,
                &format!("SELECT * FROM iceberg_manifests('{target}') LIMIT 0")
            )
            .is_empty(),
            "{target}"
        );
        assert!(
            query_rows(
                &mut ctx,
                &format!("SELECT * FROM iceberg_partitions('{target}') LIMIT 0")
            )
            .is_empty(),
            "{target}"
        );
    }

    // 3. Restore `.avro` files and verify full direct-path, directory-mount & CAS queries.
    for (off, orig) in hidden {
        std::fs::rename(off, orig).unwrap();
    }
    for (target, expected_manifests, expected_rows) in [
        (direct_loc.as_str(), 2, 3),
        ("files.direct_sales", 2, 3),
        ("lake.default.orders", 1, 2),
    ] {
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT COUNT(*) FROM iceberg_manifests('{target}')")
            ),
            expected_manifests,
            "{target}"
        );
        assert_eq!(
            single_i64(
                &mut ctx,
                &format!("SELECT SUM(record_count) FROM iceberg_partitions('{target}')")
            ),
            expected_rows,
            "{target}"
        );
    }
}
