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

use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_session::SessionContext;
use goose_session::SqlOutput;

fn query_ids(ctx: &mut SessionContext, sql: &str) -> Vec<i64> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows from {sql}");
    };
    let mut ids = Vec::new();
    for batch in &batches {
        for r in 0..batch.num_rows {
            let ScalarValue::Int64(v) = batch.columns[0].get_scalar(r) else {
                panic!("expected Int64");
            };
            ids.push(v);
        }
    }
    ids.sort_unstable();
    ids
}

fn ddl_status(ctx: &mut SessionContext, sql: &str) -> String {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected status row from {sql}");
    };
    let ScalarValue::Utf8(msg) = batches[0].columns[0].get_scalar(0) else {
        panic!("expected Utf8 status");
    };
    msg
}

#[test]
fn sql_delete_from_iceberg_sparse_dv_self_subquery_cow_drop_and_explain() {
    let dir = tempfile::tempdir().unwrap();
    let table_loc = dir.path().join("events");
    let mut ctx = SessionContext::new();

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE events (id BIGINT, grp BIGINT, note VARCHAR) \
         USING ICEBERG LOCATION '{}'",
        table_loc.display()
    ))
    .unwrap();

    // Delete and EXPLAIN DELETE on empty table are clean no-ops.
    assert_eq!(
        ddl_status(&mut ctx, "DELETE FROM events WHERE id = 1"),
        "Deleted 0 rows"
    );
    assert!(matches!(
        ctx.execute_etl_sql("EXPLAIN DELETE FROM events WHERE id = 1")
            .unwrap(),
        SqlOutput::Explain(_)
    ));

    // Insert 10 rows into Iceberg v3.
    ctx.execute_etl_sql(
        "INSERT INTO events VALUES \
         (1, 1, 'a'), (2, 1, 'b'), (3, 1, 'c'), (4, 2, 'd'), (5, 2, 'e'), \
         (6, 2, 'f'), (7, 3, 'g'), (8, 3, 'h'), (9, 3, 'i'), (10, 3, 'j')",
    )
    .unwrap();
    assert_eq!(
        query_ids(&mut ctx, "SELECT id FROM events"),
        (1..=10).collect::<Vec<_>>()
    );

    // EXPLAIN DELETE shows the physical scan/filter plan deterministically without mutating.
    let SqlOutput::Explain(plan_text) = ctx
        .execute_etl_sql("EXPLAIN DELETE FROM events AS e WHERE e.id = 2")
        .unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    let SqlOutput::Explain(plan_text_2) = ctx
        .execute_etl_sql("EXPLAIN DELETE FROM events AS e WHERE e.id = 2")
        .unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert_eq!(plan_text, plan_text_2);
    assert!(plan_text.contains("__goose_dml_file"), "{plan_text}");
    assert!(plan_text.contains("__goose_dml_pos"), "{plan_text}");
    assert_eq!(query_ids(&mut ctx, "SELECT id FROM events").len(), 10);

    // Hidden locator columns cannot be referenced in user WHERE predicates.
    assert!(
        ctx.execute_etl_sql("DELETE FROM events WHERE __goose_dml_file = 'x'")
            .is_err()
    );

    // No-op predicates (including SQL NULL equality) delete 0 rows and do not mutate data.
    assert_eq!(
        ddl_status(&mut ctx, "DELETE FROM events WHERE id = 999 OR note = NULL"),
        "Deleted 0 rows"
    );
    assert_eq!(query_ids(&mut ctx, "SELECT id FROM events").len(), 10);

    // EXPLAIN ANALYZE DELETE fails closed.
    assert_eq!(
        ctx.execute_etl_sql("EXPLAIN ANALYZE DELETE FROM events WHERE id = 2")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );

    // 1. Sparse delete (1/10 = 10% < 20% -> Puffin DV).
    assert_eq!(
        ddl_status(&mut ctx, "DELETE FROM events WHERE id = 2"),
        "Deleted 1 rows"
    );
    assert_eq!(
        query_ids(&mut ctx, "SELECT id FROM events"),
        vec![1, 3, 4, 5, 6, 7, 8, 9, 10]
    );

    // 2. Self-referencing subquery + table alias: verify EXPLAIN rebinds subquery to
    //    __goose_dml_self and an external commit before DELETE reads a single consistent snapshot.
    let SqlOutput::Explain(self_plan) = ctx
        .execute_etl_sql(
            "EXPLAIN DELETE FROM events AS e WHERE e.grp IN (SELECT grp FROM events WHERE id = 4)",
        )
        .unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert!(self_plan.contains("__goose_dml_self"), "{self_plan}");

    // Commit an external row (id=12, grp=99) via a separate session so `ctx`'s cached catalog
    // reader is stale while disk is newer; qualified self-referencing `default.events` DELETE must
    // rebind to `__goose_dml_self` and read the single consistent latest snapshot!
    let mut external = SessionContext::new();
    external
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS events (id BIGINT, grp BIGINT, note VARCHAR) \
             USING ICEBERG LOCATION '{}'",
            table_loc.display()
        ))
        .unwrap();
    external
        .execute_etl_sql("INSERT INTO events VALUES (12, 99, 'ext')")
        .unwrap();

    assert_eq!(
        ddl_status(
            &mut ctx,
            "DELETE FROM events AS e WHERE e.grp IN (SELECT grp FROM default.events WHERE id IN (4, 12))"
        ),
        "Deleted 4 rows"
    );
    assert_eq!(
        query_ids(&mut ctx, "SELECT id FROM events"),
        vec![1, 3, 7, 8, 9, 10]
    );

    // 3. Implicit alias + correlated EXISTS subquery + view expansion + NULL predicate.
    ctx.execute_etl_sql("CREATE TEMP VIEW drop_ids AS SELECT id FROM events WHERE id = 10")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO events VALUES (11, 4, NULL)")
        .unwrap();
    assert_eq!(
        ddl_status(
            &mut ctx,
            "DELETE FROM events e WHERE e.note IS NULL OR e.id IN (SELECT id FROM drop_ids)"
        ),
        "Deleted 2 rows"
    );
    assert_eq!(
        query_ids(&mut ctx, "SELECT id FROM events"),
        vec![1, 3, 7, 8, 9]
    );

    // 4. Unfiltered DELETE removes all remaining rows (100% file drop).
    assert_eq!(ddl_status(&mut ctx, "DELETE FROM events"), "Deleted 5 rows");
    assert!(query_ids(&mut ctx, "SELECT id FROM events").is_empty());

    // 5. User table with columns colliding with default locator names works cleanly.
    let collide_loc = dir.path().join("collide");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE collide (id BIGINT, __goose_dml_file VARCHAR, __goose_dml_pos BIGINT) \
         USING ICEBERG LOCATION '{}'",
        collide_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO collide VALUES (1, 'drop', 100), (2, 'keep', 200)")
        .unwrap();
    assert_eq!(
        ddl_status(
            &mut ctx,
            "DELETE FROM collide WHERE __goose_dml_file = 'drop' AND __goose_dml_pos = 100"
        ),
        "Deleted 1 rows"
    );
    assert_eq!(query_ids(&mut ctx, "SELECT id FROM collide"), vec![2]);

    // 6. Non-Iceberg temp table and read-only session reject DELETE cleanly.
    ctx.execute_etl_sql("CREATE TEMP TABLE tmp AS SELECT 1 AS id")
        .unwrap();
    assert_eq!(
        ctx.execute_etl_sql("DELETE FROM tmp WHERE id = 1")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );

    let mut ro = SessionContext::new();
    ro.set_read_only(true);
    ro.register_iceberg("events", &table_loc, None).unwrap();
    assert_eq!(
        ro.execute_etl_sql("DELETE FROM events WHERE id = 1")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // 7. External schema drift (DROP COLUMN + ADD COLUMN) fails closed instead of misprojecting.
    let drift_loc = dir.path().join("drift_events");
    let mut drift_ctx = SessionContext::new();
    drift_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE drift_events (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
            drift_loc.display()
        ))
        .unwrap();
    drift_ctx
        .execute_etl_sql("INSERT INTO drift_events VALUES (1, 100), (2, 1)")
        .unwrap();
    let mut ext_alter = SessionContext::new();
    ext_alter
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS drift_events (id BIGINT, val BIGINT) \
             USING ICEBERG LOCATION '{}'",
            drift_loc.display()
        ))
        .unwrap();
    ext_alter
        .execute_etl_sql("ALTER TABLE drift_events DROP COLUMN id")
        .unwrap();
    ext_alter
        .execute_etl_sql("ALTER TABLE drift_events ADD COLUMN tag BIGINT")
        .unwrap();
    let drift_err = drift_ctx
        .execute_etl_sql("DELETE FROM drift_events WHERE id = 1")
        .unwrap_err();
    assert_eq!(drift_err.code, ErrorCode::InvalidSql);
    assert!(drift_err.message.contains("schema changed"), "{drift_err}");
    // Both original rows remain intact on disk.
    assert_eq!(
        query_ids(&mut ext_alter, "SELECT val FROM drift_events"),
        vec![1, 100]
    );

    // 8. Explicit time-travel subquery (`AT (VERSION => ...)`) must NOT be rebound to latest
    //    snapshot!
    let tt_loc = dir.path().join("tt_events");
    let mut tt_ctx = SessionContext::new();
    tt_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE tt_events (id BIGINT) USING ICEBERG LOCATION '{}'",
            tt_loc.display()
        ))
        .unwrap();
    tt_ctx
        .execute_etl_sql("INSERT INTO tt_events VALUES (1), (2)")
        .unwrap();
    let s1 = goose_lakehouse::IcebergTableSource::open_location(
        "tt_events",
        &tt_loc.to_string_lossy(),
        None,
        Default::default(),
    )
    .unwrap()
    .current_snapshot_id()
    .unwrap();
    tt_ctx
        .execute_etl_sql("INSERT INTO tt_events VALUES (3)")
        .unwrap();
    assert_eq!(
        ddl_status(
            &mut tt_ctx,
            &format!(
                "DELETE FROM tt_events WHERE id IN (SELECT id FROM tt_events AT (VERSION => {s1}))"
            )
        ),
        "Deleted 2 rows"
    );
    assert_eq!(query_ids(&mut tt_ctx, "SELECT id FROM tt_events"), vec![3]);

    // 9. Stale sibling alias pointing to same physical location fails closed on schema drift.
    let sib_loc = dir.path().join("sib_events");
    let mut sib_ctx = SessionContext::new();
    sib_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE sib_a (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
            sib_loc.display()
        ))
        .unwrap();
    sib_ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS sib_b (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
            sib_loc.display()
        ))
        .unwrap();
    sib_ctx
        .execute_etl_sql("INSERT INTO sib_a VALUES (1, 10), (2, 20)")
        .unwrap();
    let mut sib_ext = SessionContext::new();
    sib_ext
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS sib_a (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
            sib_loc.display()
        ))
        .unwrap();
    sib_ext
        .execute_etl_sql("ALTER TABLE sib_a ADD COLUMN extra BIGINT")
        .unwrap();
    // Refresh only `sib_a` while `sib_b` still caches the 2-column schema.
    sib_ctx.register_iceberg("sib_a", &sib_loc, None).unwrap();
    let sib_err = sib_ctx
        .execute_etl_sql("DELETE FROM sib_a WHERE id IN (SELECT id FROM sib_b)")
        .unwrap_err();
    assert_eq!(sib_err.code, ErrorCode::InvalidSql);
    assert!(sib_err.message.contains("schema changed"), "{sib_err}");

    // 10. Directory-mounted table cached in `adhoc_sources`: self-referencing subquery MUST rebind
    // to the live snapshot rather than reading the stale cached S1 snapshot and deleting live rows.
    let mount_root = dir.path().join("lake_mount");
    std::fs::create_dir_all(&mount_root).unwrap();
    let mounted_loc = mount_root.join("m_events");
    let mut mount_writer = SessionContext::new();
    mount_writer
        .execute_etl_sql(&format!(
            "CREATE TABLE m_events (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
            mounted_loc.display()
        ))
        .unwrap();
    mount_writer
        .execute_etl_sql("INSERT INTO m_events VALUES (1, 10), (2, 20)")
        .unwrap();
    let mut mount_ctx = SessionContext::new();
    let mount_ws = goose_lakehouse::workspace::parse_str(
        &format!(
            "version = 1\n[defaults]\ncatalog = \"lake\"\n[catalogs.lake]\ntype = \"directory\"\nuri = '{}'\nread_only = false\n",
            mount_root.display()
        ),
        goose_lakehouse::workspace::WorkspaceFormat::Toml,
    )
    .unwrap();
    mount_ctx
        .apply_workspace(
            &mount_ws,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    // Prime `adhoc_sources` with S1 (`[1, 2]`) under both qualified and default-catalog names.
    assert_eq!(
        query_ids(&mut mount_ctx, "SELECT id FROM lake.m_events"),
        vec![1, 2]
    );
    assert_eq!(
        query_ids(&mut mount_ctx, "SELECT id FROM m_events"),
        vec![1, 2]
    );
    // External writer appends row 3 (S2).
    mount_writer
        .execute_etl_sql("INSERT INTO m_events VALUES (3, 30)")
        .unwrap();
    // Self-referencing DELETE (both same-name and cross-alias) must read S2 for target & subquery.
    assert_eq!(
        ddl_status(
            &mut mount_ctx,
            "DELETE FROM lake.m_events WHERE id NOT IN (SELECT id FROM lake.m_events)"
        ),
        "Deleted 0 rows"
    );
    assert_eq!(
        ddl_status(
            &mut mount_ctx,
            "DELETE FROM lake.m_events WHERE id NOT IN (SELECT id FROM m_events)"
        ),
        "Deleted 0 rows"
    );
    // Verify row 3 survived on disk (neither self-ref DELETE silently deleted it).
    assert_eq!(
        query_ids(&mut mount_writer, "SELECT id FROM m_events"),
        vec![1, 2, 3]
    );
    // A committing DELETE invalidates `adhoc_sources`, so `mount_ctx` sees the post-commit
    // snapshot.
    assert_eq!(
        ddl_status(&mut mount_ctx, "DELETE FROM lake.m_events WHERE id = 2"),
        "Deleted 1 rows"
    );
    assert_eq!(
        query_ids(&mut mount_ctx, "SELECT id FROM lake.m_events"),
        vec![1, 3]
    );
}
