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

use std::collections::BTreeMap;

use goose_dataframe::internal::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::IcebergTableMetadata;
use goose_io::iceberg::IcebergTableSource;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::TableSource;

fn collect_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    match ctx.execute_etl_sql(sql).unwrap() {
        SqlOutput::Rows { batches, .. } => {
            let mut out = Vec::new();
            for b in batches {
                let dense = b.compact();
                for r in 0..dense.num_rows {
                    out.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
                }
            }
            out
        }
        other => panic!("expected Rows for `{sql}`, got {other:?}"),
    }
}

fn status_msg(ctx: &mut SessionContext, sql: &str) -> String {
    let rows = collect_rows(ctx, sql);
    match &rows[0][0] {
        ScalarValue::Utf8(s) => s.clone(),
        other => panic!("expected status string, got {other:?}"),
    }
}

#[test]
fn merge_upsert_delete_partition_move_empty_target_and_explain() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("items");
    let src_loc = dir.path().join("staging");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT NOT NULL, region VARCHAR, val DOUBLE) \
         USING ICEBERG PARTITION BY (region) LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE staging (id BIGINT, region VARCHAR, val DOUBLE, deleted BOOLEAN, active BOOLEAN) \
         USING ICEBERG LOCATION '{}'",
        src_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO staging VALUES \
         (1, 'us', 10.0, false, true), \
         (2, 'us', 20.0, false, true), \
         (3, 'eu', 30.0, false, true)",
    )
    .unwrap();

    // 1. Empty-table MERGE inserts via WHEN NOT MATCHED THEN INSERT.
    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO items AS t USING staging AS s ON t.id = s.id \
             WHEN NOT MATCHED AND s.active THEN INSERT (id, region, val) VALUES (s.id, s.region, s.val)"
        ),
        "Merged 3 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, region, val FROM items ORDER BY id"),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("us".into()),
                ScalarValue::Float64(10.0),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("us".into()),
                ScalarValue::Float64(20.0),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Utf8("eu".into()),
                ScalarValue::Float64(30.0),
            ],
        ]
    );

    // 2. EXPLAIN MERGE does not mutate the table.
    let explain = ctx
        .execute_etl_sql(
            "EXPLAIN MERGE INTO items t USING staging s ON t.id = s.id \
             WHEN MATCHED THEN DELETE",
        )
        .unwrap();
    assert!(matches!(explain, SqlOutput::Explain(ref s) if s.contains("Project")));
    assert_eq!(
        collect_rows(&mut ctx, "SELECT COUNT(*) FROM items"),
        vec![vec![ScalarValue::Int64(3)]]
    );

    // 3. Multi-clause MERGE: DELETE (id=1), UPDATE + partition move (id=2 us->apac), matched no-op
    //    (id=3 val 25 <= 30), INSERT (id=4 active), unmatched no-op (id=5 !active).
    let delta_loc = dir.path().join("delta");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE delta (id BIGINT, region VARCHAR, val DOUBLE, deleted BOOLEAN, active BOOLEAN) \
         USING ICEBERG LOCATION '{}'",
        delta_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO delta VALUES \
         (1, 'us', 999.0, true, true), \
         (2, 'apac', 200.0, false, true), \
         (3, 'eu', 25.0, false, true), \
         (4, 'eu', 40.0, false, true), \
         (5, 'us', 50.0, false, false)",
    )
    .unwrap();

    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO items AS t USING delta AS s ON t.id = s.id \
             WHEN MATCHED AND s.deleted THEN DELETE \
             WHEN MATCHED AND s.val > t.val THEN UPDATE SET region = s.region, val = s.val \
             WHEN NOT MATCHED AND s.active THEN INSERT (id, region, val) VALUES (s.id, s.region, s.val)"
        ),
        "Merged 3 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, region, val FROM items ORDER BY id"),
        vec![
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("apac".into()),
                ScalarValue::Float64(200.0),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Utf8("eu".into()),
                ScalarValue::Float64(30.0),
            ],
            vec![
                ScalarValue::Int64(4),
                ScalarValue::Utf8("eu".into()),
                ScalarValue::Float64(40.0),
            ],
        ]
    );
}

#[test]
fn merge_rejects_duplicate_match_not_null_and_invalid_clauses() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("t");
    let src_loc = dir.path().join("dups");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE t (id BIGINT NOT NULL, val BIGINT) USING ICEBERG LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        .unwrap();

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dups (id BIGINT, new_id BIGINT, new_val BIGINT) USING ICEBERG LOCATION '{}'",
        src_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO dups VALUES (1, 1, 100), (1, 1, 200), (2, NULL, 300), (3, NULL, 400)",
    )
    .unwrap();

    // 1. Multiple source rows matching the same target row fail deterministically.
    let dup_err = ctx
        .execute_etl_sql(
            "MERGE INTO t USING (SELECT * FROM dups WHERE id = 1) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET val = s.new_val",
        )
        .unwrap_err();
    assert_eq!(dup_err.code, ErrorCode::InvalidSql, "{dup_err}");
    assert!(
        dup_err.to_string().contains("multiple source rows"),
        "{dup_err}"
    );

    // 2. Dynamic NULL into NOT NULL column rejected for both UPDATE and INSERT.
    let upd_null = ctx
        .execute_etl_sql(
            "MERGE INTO t USING (SELECT * FROM dups WHERE id = 2) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET id = s.new_id",
        )
        .unwrap_err();
    assert_eq!(upd_null.code, ErrorCode::InvalidSql, "{upd_null}");
    assert!(upd_null.to_string().contains("NOT NULL"), "{upd_null}");

    let ins_null = ctx
        .execute_etl_sql(
            "MERGE INTO t USING (SELECT * FROM dups WHERE id = 3) AS s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.new_id, s.new_val)",
        )
        .unwrap_err();
    assert_eq!(ins_null.code, ErrorCode::InvalidSql, "{ins_null}");
    assert!(ins_null.to_string().contains("NOT NULL"), "{ins_null}");

    // 3. Missing NOT NULL column in INSERT and target column ref in WHEN NOT MATCHED rejected.
    assert_eq!(
        ctx.execute_etl_sql(
            "MERGE INTO t USING dups s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (val) VALUES (s.new_val)"
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql(
            "MERGE INTO t USING dups s ON t.id = s.id \
             WHEN NOT MATCHED AND t.val > 0 THEN INSERT (id, val) VALUES (s.id, s.new_val)"
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
    // P1-1: non-boolean WHEN predicates rejected at bind time (including EXPLAIN).
    assert_eq!(
        ctx.execute_etl_sql(
            "MERGE INTO t USING dups s ON t.id = s.id \
             WHEN MATCHED AND 1 THEN DELETE"
        )
        .unwrap_err()
        .code,
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        ctx.execute_etl_sql(
            "EXPLAIN MERGE INTO t USING dups s ON t.id = s.id \
             WHEN MATCHED AND DATE '2026-01-01' THEN DELETE"
        )
        .unwrap_err()
        .code,
        ErrorCode::TypeMismatch
    );

    // Table must remain untouched after all rejected MERGE statements.
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );

    // P1-2: CASE guard short-circuits scalar subquery on unmatched source rows (no cardinality
    // error when unmatched id=99 has 2 rows in lookup).
    let lkp_loc = dir.path().join("lookup");
    let src_sub_loc = dir.path().join("src_sub");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE lookup (id BIGINT, v BIGINT) USING ICEBERG LOCATION '{}'",
        lkp_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO lookup VALUES (1, 5), (99, 1), (99, 2)")
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src_sub (id BIGINT, val BIGINT) USING ICEBERG LOCATION '{}'",
        src_sub_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO src_sub VALUES (1, 100), (99, 500)")
        .unwrap();
    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO t USING src_sub s ON t.id = s.id \
             WHEN MATCHED AND s.val > (SELECT l.v FROM lookup l WHERE l.id = s.id) \
             THEN UPDATE SET val = s.val"
        ),
        "Merged 1 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );

    // P1-3: parenthesized USING (s1 CROSS JOIN s2) binds cleanly while bare CROSS JOIN cannot
    // greedily steal MERGE's ON clause.
    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO t USING (SELECT s.id, s.val FROM src_sub s CROSS JOIN (SELECT 1 AS k) u WHERE s.id = 1) AS s \
             ON t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val + 1"
        ),
        "Merged 1 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t WHERE id = 1"),
        vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(101)]]
    );
}

#[test]
fn merge_preserves_iceberg_v3_row_id_for_updates_and_allocates_for_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("v3_merge_lineage");
    let src_loc = dir.path().join("v3_merge_src");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE v3_merge_lineage (id BIGINT NOT NULL, val BIGINT NOT NULL) \
         USING ICEBERG LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    // 12 rows so deleting 1 + updating 1 (2/12 = 16.7% < 20% CoW threshold) exercises the MoR
    // Puffin DV path while rewriting updated/inserted rows via staged Parquet.
    ctx.execute_etl_sql(
        "INSERT INTO v3_merge_lineage VALUES \
         (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60), \
         (7, 70), (8, 80), (9, 90), (10, 100), (11, 110), (12, 120)",
    )
    .unwrap();

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE v3_merge_src (id BIGINT NOT NULL, val BIGINT NOT NULL, del BOOLEAN) \
         USING ICEBERG LOCATION '{}'",
        src_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO v3_merge_src VALUES \
         (1, 0, true), \
         (2, 222, false), \
         (13, 130, false)",
    )
    .unwrap();

    let read_row_ids = |loc: &std::path::Path| -> BTreeMap<i64, (i64, String)> {
        let src = IcebergTableSource::open_location(
            "v3_merge_lineage",
            &loc.to_string_lossy(),
            None,
            StorageCredentials::default(),
        )
        .unwrap()
        .with_row_locator_and_lineage_columns("__file", "__pos", "__rid")
        .unwrap();
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        let mut map = BTreeMap::new();
        for m in morsels {
            for batch in src.read_morsel(&m, 1024).unwrap() {
                let b = batch.compact();
                for r in 0..b.num_rows {
                    let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                        panic!("expected id");
                    };
                    let ScalarValue::Utf8(file) = b.columns[2].get_scalar(r) else {
                        panic!("expected file");
                    };
                    let ScalarValue::Int64(rid) = b.columns[4].get_scalar(r) else {
                        panic!("expected non-null v3 _row_id");
                    };
                    map.insert(id, (rid, file));
                }
            }
        }
        map
    };

    let before = read_row_ids(&tbl_loc);
    assert_eq!(before.len(), 12);
    let before_meta = IcebergTableMetadata::load_from_table_dir(&tbl_loc).unwrap();
    assert_eq!(before_meta.format_version, 3);
    let seq_before = before_meta.last_sequence_number;
    let next_row_id_before = before_meta.next_row_id.unwrap();

    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO v3_merge_lineage AS t USING v3_merge_src AS s ON t.id = s.id \
             WHEN MATCHED AND s.del THEN DELETE \
             WHEN MATCHED THEN UPDATE SET val = s.val \
             WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)"
        ),
        "Merged 3 rows"
    );

    let after = read_row_ids(&tbl_loc);
    assert_eq!(after.len(), 12);
    assert!(!after.contains_key(&1), "deleted row id=1 must be absent");
    // Updated row id=2 MUST preserve its exact original _row_id across rewrite into a new file.
    assert_eq!(after[&2].0, before[&2].0);
    assert_ne!(after[&2].1, before[&2].1);
    // Inserted row id=13 MUST receive a fresh _row_id >= next_row_id_before.
    assert!(
        after[&13].0 >= next_row_id_before,
        "inserted row id=13 _row_id {} must be >= {}",
        after[&13].0,
        next_row_id_before
    );
    // All untouched rows MUST keep exact _row_id and original file.
    for id in 3..=12 {
        assert_eq!(after[&id], before[&id]);
    }

    let after_meta = IcebergTableMetadata::load_from_table_dir(&tbl_loc).unwrap();
    assert!(after_meta.last_sequence_number > seq_before);
    assert_eq!(
        collect_rows(
            &mut ctx,
            "SELECT id, val FROM v3_merge_lineage WHERE id IN (1, 2, 13) ORDER BY id"
        ),
        vec![
            vec![ScalarValue::Int64(2), ScalarValue::Int64(222)],
            vec![ScalarValue::Int64(13), ScalarValue::Int64(130)],
        ]
    );
}

#[test]
fn partitioned_update_and_merge_preserve_row_id_across_partition_moves_and_nulls() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("part_dml_lineage");
    let src_loc = dir.path().join("part_dml_src");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE part_dml_lineage (id BIGINT NOT NULL, region VARCHAR, val BIGINT NOT NULL) \
         USING ICEBERG PARTITION BY (region) LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO part_dml_lineage VALUES \
         (1, 'us', 10), (2, 'us', 20), (3, 'us', 30), \
         (4, 'eu', 40), (5, 'eu', 50), (6, NULL, 60)",
    )
    .unwrap();

    let read_row_ids = |loc: &std::path::Path| -> BTreeMap<i64, (i64, ScalarValue, i64)> {
        let src = IcebergTableSource::open_location(
            "part_dml_lineage",
            &loc.to_string_lossy(),
            None,
            StorageCredentials::default(),
        )
        .unwrap()
        .with_row_locator_and_lineage_columns("__file", "__pos", "__rid")
        .unwrap();
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        let mut map = BTreeMap::new();
        for m in morsels {
            for batch in src.read_morsel(&m, 1024).unwrap() {
                let b = batch.compact();
                for r in 0..b.num_rows {
                    let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                        panic!("expected id");
                    };
                    let region = b.columns[1].get_scalar(r);
                    let ScalarValue::Int64(val) = b.columns[2].get_scalar(r) else {
                        panic!("expected val");
                    };
                    let ScalarValue::Int64(rid) = b.columns[5].get_scalar(r) else {
                        panic!("expected non-null _row_id");
                    };
                    map.insert(id, (rid, region, val));
                }
            }
        }
        map
    };

    let before = read_row_ids(&tbl_loc);
    assert_eq!(before.len(), 6);

    // 1. Full-partition UPDATE (all 'us' rows stay in 'us' -> hits full-batch direct write).
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE part_dml_lineage SET val = val + 5 WHERE region = 'us'"
        ),
        "Updated 3 rows"
    );
    let after_same_part = read_row_ids(&tbl_loc);
    for id in 1..=3 {
        assert_eq!(after_same_part[&id].0, before[&id].0);
        assert_eq!(after_same_part[&id].1, ScalarValue::Utf8("us".into()));
        assert_eq!(after_same_part[&id].2, before[&id].2 + 5);
    }

    // 2. Cross-partition UPDATE moving 'eu' -> NULL and NULL -> 'apac'.
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE part_dml_lineage \
             SET region = CASE WHEN id = 4 THEN NULL WHEN id = 6 THEN 'apac' ELSE region END, \
                 val = val + 1 \
             WHERE id IN (4, 6)"
        ),
        "Updated 2 rows"
    );
    let after_cross_part = read_row_ids(&tbl_loc);
    assert_eq!(after_cross_part[&4].0, before[&4].0);
    assert_eq!(
        after_cross_part[&4].1,
        ScalarValue::Null(goose_ir::DataType::Utf8)
    );
    assert_eq!(after_cross_part[&4].2, 41);
    assert_eq!(after_cross_part[&6].0, before[&6].0);
    assert_eq!(after_cross_part[&6].1, ScalarValue::Utf8("apac".into()));
    assert_eq!(after_cross_part[&6].2, 61);

    // 3. Cross-partition MERGE INTO (update moving NULL -> 'us', delete id=5, insert NULL + 'eu').
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE part_dml_src (id BIGINT NOT NULL, region VARCHAR, val BIGINT NOT NULL, del BOOLEAN) \
         USING ICEBERG LOCATION '{}'",
        src_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO part_dml_src VALUES \
         (4, 'us', 400, false), \
         (5, 'eu', 0, true), \
         (7, NULL, 70, false), \
         (8, 'eu', 80, false)",
    )
    .unwrap();
    assert_eq!(
        status_msg(
            &mut ctx,
            "MERGE INTO part_dml_lineage AS t USING part_dml_src AS s ON t.id = s.id \
             WHEN MATCHED AND s.del THEN DELETE \
             WHEN MATCHED THEN UPDATE SET region = s.region, val = s.val \
             WHEN NOT MATCHED THEN INSERT (id, region, val) VALUES (s.id, s.region, s.val)"
        ),
        "Merged 4 rows"
    );

    let after_merge = read_row_ids(&tbl_loc);
    assert_eq!(after_merge.len(), 7);
    assert!(!after_merge.contains_key(&5));
    assert_eq!(after_merge[&4].0, before[&4].0);
    assert_eq!(after_merge[&4].1, ScalarValue::Utf8("us".into()));
    assert_eq!(after_merge[&4].2, 400);
    assert_eq!(
        after_merge[&7].1,
        ScalarValue::Null(goose_ir::DataType::Utf8)
    );
    assert_eq!(after_merge[&7].2, 70);
    assert_eq!(after_merge[&8].1, ScalarValue::Utf8("eu".into()));
    assert_eq!(after_merge[&8].2, 80);
}
