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
use goose_io::IcebergTableMetadata;
use goose_io::IcebergTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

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
fn update_basic_from_join_self_ref_partition_move_and_explain() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("items");
    let src_loc = dir.path().join("delta");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT NOT NULL, region VARCHAR, val DOUBLE) \
         USING ICEBERG PARTITION BY (region) LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO items VALUES (1, 'us', 10.0), (2, 'us', 20.0), (3, 'eu', 30.0)",
    )
    .unwrap();

    // 1. EXPLAIN UPDATE must not mutate the table.
    let explain = ctx
        .execute_etl_sql("EXPLAIN UPDATE items SET val = val + 1 WHERE id = 1")
        .unwrap();
    assert!(matches!(explain, SqlOutput::Explain(ref s) if s.contains("Project")));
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

    // 2. Basic UPDATE moving a row across partitions (`us` -> `apac`) + type coercion (`100` ->
    //    `100.0`).
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE items AS i SET region = 'apac', val = 100 WHERE i.id = 2"
        ),
        "Updated 1 rows"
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
                ScalarValue::Utf8("apac".into()),
                ScalarValue::Float64(100.0),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Utf8("eu".into()),
                ScalarValue::Float64(30.0),
            ],
        ]
    );

    // 3. UPDATE ... FROM join update.
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE delta (id BIGINT, add_val DOUBLE) USING ICEBERG LOCATION '{}'",
        src_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO delta VALUES (1, 5.5), (3, 7.5)")
        .unwrap();
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE items SET val = items.val + delta.add_val FROM delta WHERE items.id = delta.id"
        ),
        "Updated 2 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM items ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Float64(15.5)],
            vec![ScalarValue::Int64(2), ScalarValue::Float64(100.0)],
            vec![ScalarValue::Int64(3), ScalarValue::Float64(37.5)],
        ]
    );

    // 4. Self-referential scalar subquery reads pinned base snapshot.
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE items SET val = val + (SELECT MAX(val) FROM items) WHERE id = 1"
        ),
        "Updated 1 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT val FROM items WHERE id = 1"),
        vec![vec![ScalarValue::Float64(115.5)]]
    );

    // 5. Simultaneous multi-column SET reads pre-update values (swap semantics).
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE items SET id = CAST(val AS BIGINT), val = CAST(id AS DOUBLE) WHERE id = 2"
        ),
        "Updated 1 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM items WHERE id = 100"),
        vec![vec![ScalarValue::Int64(100), ScalarValue::Float64(2.0)]]
    );

    // 6. Zero-match UPDATE commits nothing and reports 0 rows.
    assert_eq!(
        status_msg(&mut ctx, "UPDATE items SET val = 0 WHERE id = 999"),
        "Updated 0 rows"
    );
}

#[test]
fn update_rejects_duplicate_source_match_not_null_and_binder_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("t");
    let dup_loc = dir.path().join("dups");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE t (id BIGINT NOT NULL, val BIGINT) USING ICEBERG LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        .unwrap();

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dups (id BIGINT, new_id BIGINT, new_val BIGINT) USING ICEBERG LOCATION '{}'",
        dup_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO dups VALUES (1, 1, 100), (1, 1, 200), (2, NULL, 300)")
        .unwrap();

    // 1. Multiple source matches for the same target row must fail deterministically without
    //    mutating.
    let err = ctx
        .execute_etl_sql(
            "UPDATE t SET val = dups.new_val FROM dups WHERE t.id = dups.id AND t.id = 1",
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert!(err.to_string().contains("multiple source rows"), "{err}");

    // 2. Dynamic NULL into NOT NULL column must fail without mutating.
    let null_err = ctx
        .execute_etl_sql(
            "UPDATE t SET id = dups.new_id FROM dups WHERE t.id = dups.id AND t.id = 2",
        )
        .unwrap_err();
    assert_eq!(null_err.code, ErrorCode::InvalidSql, "{null_err}");
    assert!(null_err.to_string().contains("NOT NULL"), "{null_err}");

    // 3. Static NULL into NOT NULL and duplicate SET target rejected at bind time.
    assert_eq!(
        ctx.execute_etl_sql("UPDATE t SET id = NULL WHERE id = 1")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql("UPDATE t SET val = 1, val = 2 WHERE id = 1")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql("UPDATE t SET val = SUM(val) WHERE id = 1")
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        ctx.execute_etl_sql(
            "UPDATE t SET val = dups.new_val \
             FROM UNNEST(ARRAY[1]) AS u(x) RIGHT JOIN dups ON u.x = dups.id"
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );

    // Table must remain completely untouched after all rejected updates.
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );

    // UPDATE ... FROM combined with scalar subquery (exercises JoinReorder + subquery lift
    // preserving hidden locator/lineage columns through Join.schema).
    assert_eq!(
        status_msg(
            &mut ctx,
            "UPDATE t SET val = dups.new_val \
             FROM dups \
             WHERE t.id = dups.id AND dups.new_val = 100 AND t.val < (SELECT MAX(val) FROM t)"
        ),
        "Updated 1 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
}

#[test]
fn update_preserves_iceberg_v3_row_id_and_advances_sequence_number() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let tbl_loc = dir.path().join("v3_lineage");

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE v3_lineage (id BIGINT NOT NULL, val BIGINT NOT NULL) \
         USING ICEBERG LOCATION '{}'",
        tbl_loc.display()
    ))
    .unwrap();
    // Insert 10 rows so updating 1 row (10% < 20% CoW threshold) uses a Puffin DV on the
    // untouched rows while rewriting the updated row via staged Parquet.
    ctx.execute_etl_sql(
        "INSERT INTO v3_lineage VALUES \
         (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), \
         (6, 60), (7, 70), (8, 80), (9, 90), (10, 100)",
    )
    .unwrap();

    let read_row_ids = |loc: &std::path::Path| -> BTreeMap<i64, (i64, String)> {
        let src = IcebergTableSource::open_location(
            "v3_lineage",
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
    assert_eq!(before.len(), 10);
    let before_meta = IcebergTableMetadata::load_from_table_dir(&tbl_loc).unwrap();
    assert_eq!(before_meta.format_version, 3);
    let seq_before = before_meta.last_sequence_number;

    assert_eq!(
        status_msg(&mut ctx, "UPDATE v3_lineage SET val = 200 WHERE id = 2"),
        "Updated 1 rows"
    );

    let after = read_row_ids(&tbl_loc);
    assert_eq!(after.len(), 10);
    // Updated row id=2 MUST preserve its exact original _row_id across rewrite,
    // and untouched rows MUST preserve both _row_id and original file.
    for id in 1i64..=10 {
        assert_eq!(
            after[&id].0, before[&id].0,
            "v3 _row_id drifted for id={id}"
        );
    }
    assert_eq!(after[&1].1, before[&1].1);
    assert_eq!(after[&3].1, before[&3].1);
    assert_ne!(after[&2].1, before[&2].1);

    let after_meta = IcebergTableMetadata::load_from_table_dir(&tbl_loc).unwrap();
    assert!(after_meta.last_sequence_number > seq_before);

    // Rewritten Parquet file must store `_row_id` (field_id 2147483540) with DELTA_BINARY_PACKED
    // and omit `_last_updated_sequence_number` (2147483539) so readers inherit the new commit's
    // sequence number.
    let src_after = IcebergTableSource::open_location(
        "v3_lineage",
        &tbl_loc.to_string_lossy(),
        None,
        StorageCredentials::default(),
    )
    .unwrap();
    let (_, pq_meta) = src_after
        .load_cached_parquet_metadata(&after[&2].1)
        .unwrap();
    let rg = pq_meta.row_group(0);
    let mut found_row_id = false;
    for i in 0..rg.num_columns() {
        let col = rg.column(i);
        let info = col.column_descr().self_type().get_basic_info();
        assert_ne!(
            info.id(),
            2_147_483_539,
            "UPDATE must not materialize _last_updated_sequence_number"
        );
        if info.id() == 2_147_483_540 {
            found_row_id = true;
            assert!(
                col.encodings()
                    .any(|e| e.to_string() == "DELTA_BINARY_PACKED"),
                "expected DELTA_BINARY_PACKED on _row_id"
            );
        }
    }
    assert!(
        found_row_id,
        "rewritten v3 Parquet must materialize _row_id"
    );
}

fn lineage(path: &std::path::Path) -> BTreeMap<i64, (i64, i64, i64)> {
    let src = IcebergTableSource::open("items", path, None)
        .unwrap()
        .with_row_locator_and_lineage_columns("file", "pos", "rid")
        .unwrap();
    let mut rows = BTreeMap::new();
    for m in src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 128))
        .unwrap()
        .0
    {
        for batch in src.read_morsel(&m, 128).unwrap() {
            let batch = batch.compact();
            for r in 0..batch.num_rows {
                let get = |i: usize| match batch.columns[i].get_scalar(r) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("expected BIGINT, got {other:?}"),
                };
                assert!(rows.insert(get(0), (get(1), get(2), get(5))).is_none());
            }
        }
    }
    rows
}

#[test]
fn multifile_dml_preserves_rows_and_lineage_across_dvs_and_rewrites() {
    for partition in ["", "PARTITION BY (p)"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("items");
        let mut ctx =
            SessionContext::with_config(goose_exec::ExecutionConfig::default().with_num_drivers(4));
        ctx.execute_etl_sql(&format!("CREATE TABLE items (id BIGINT, p BIGINT, v BIGINT NOT NULL) USING ICEBERG {partition} LOCATION '{}'",path.display())).unwrap();
        for p in 0..8 {
            ctx.execute_etl_sql(&format!(
                "INSERT INTO items SELECT id + {p} * 32, {p}, id FROM range(32) r(id)"
            ))
            .unwrap();
        }
        let mut expected = lineage(&path);
        assert_eq!(expected.len(), 256);
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE changes (id BIGINT) USING ICEBERG LOCATION '{}'",
            dir.path().join("changes").display()
        ))
        .unwrap();
        ctx.execute_etl_sql("INSERT INTO changes SELECT id FROM range(256) r(id)")
            .unwrap();
        for (start, width) in [(0, 1), (3, 8)] {
            for (i, sql) in [
                "DELETE FROM items WHERE id % 32 BETWEEN lo AND hi",
                "UPDATE items SET v = v + 100 WHERE id % 32 BETWEEN lo AND hi",
                "MERGE INTO items t USING changes s ON t.id = s.id WHEN MATCHED AND s.id % 32 BETWEEN lo AND hi THEN UPDATE SET v = t.v + 200",
            ].iter().enumerate() {
                let lo = start + i as i64 * width;
                let hi = lo + width - 1;
                ctx.execute_etl_sql(&sql.replace("lo", &lo.to_string()).replace("hi", &hi.to_string())).unwrap();
                expected.retain(|id, (_, v, _)| {
                    if (lo..=hi).contains(&(id % 32)) {
                        if i == 0 { return false; }
                        *v += i as i64 * 100;
                    }
                    true
                });
                assert_eq!(lineage(&path), expected, "{partition} {sql}");
                let src = IcebergTableSource::open("items", &path, None).unwrap();
                if width == 1 {
                    assert_eq!(src.delete_file_count(), 8);
                } else {
                    assert_eq!(src.delete_file_count(), 0);
                    assert!(src.data_files().iter().filter(|f| f.file_path.contains("dml-cow-")).count() >= 8);
                }
            }
        }
    }
}

fn inventory(path: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(inventory(&path));
        }
        files.push(path);
    }
    files.sort();
    files
}

#[test]
fn streaming_update_rolls_back_late_errors_and_fits_a_bounded_pool() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items");
    let mut ctx =
        SessionContext::with_config(goose_exec::ExecutionConfig::default().with_num_drivers(1));
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT NOT NULL, v BIGINT NOT NULL) USING ICEBERG LOCATION '{}'",
        path.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO items SELECT id, id FROM range(100000) r(id)")
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE changes (id BIGINT) USING ICEBERG LOCATION '{}'",
        dir.path().join("changes").display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO changes SELECT id FROM range(100000) r(id)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO changes VALUES (99999)")
        .unwrap();
    let before = inventory(&path);
    for (sql, msg) in [
        (
            "UPDATE items SET v = CASE WHEN id = 99999 THEN NULL ELSE id END",
            "NOT NULL",
        ),
        (
            "MERGE INTO items t USING changes s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.id",
            "multiple source rows",
        ),
    ] {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
        assert!(err.to_string().contains(msg), "{err}");
        assert_eq!(inventory(&path), before);
    }
    ctx.clamp_memory_limit(8 << 20);
    assert_eq!(
        status_msg(&mut ctx, "UPDATE items SET v = id + 1"),
        "Updated 100000 rows"
    );
    assert_eq!(
        collect_rows(&mut ctx, "SELECT count(*) FROM items WHERE v = id + 1")[0][0],
        ScalarValue::Int64(100000)
    );
    let before = inventory(&path);
    ctx.clamp_memory_limit(1);
    let err = ctx.execute_etl_sql("UPDATE items SET v = id").unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded, "{err}");
    assert_eq!(inventory(&path), before);
}

#[test]
fn replaying_an_update_does_not_increment_twice() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE t (n BIGINT) USING ICEBERG LOCATION '{}'",
        dir.path().join("t").display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO t VALUES (1)").unwrap();
    ctx.set_commit_idempotency_key(Some("increment".into()));
    for _ in 0..2 {
        assert_eq!(
            status_msg(&mut ctx, "UPDATE t SET n = n + 1"),
            "Updated 1 rows"
        );
    }
    assert_eq!(
        collect_rows(&mut ctx, "SELECT n FROM t"),
        vec![vec![ScalarValue::Int64(2)]]
    );

    // Replaying DELETE after the table becomes empty still reports the committed row count.
    ctx.set_commit_idempotency_key(Some("delete-all".into()));
    for _ in 0..2 {
        assert_eq!(status_msg(&mut ctx, "DELETE FROM t"), "Deleted 1 rows");
    }
    assert!(collect_rows(&mut ctx, "SELECT n FROM t").is_empty());

    // Replaying an empty-table MERGE INSERT succeeds without RequireEmpty conflicts or duplicates.
    let empty_dir = tempfile::tempdir().unwrap();
    ctx.set_commit_idempotency_key(None);
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE m (id BIGINT, v BIGINT) USING ICEBERG LOCATION '{}'",
        empty_dir.path().join("m").display()
    ))
    .unwrap();
    ctx.set_commit_idempotency_key(Some("merge-empty".into()));
    for _ in 0..2 {
        assert_eq!(
            status_msg(
                &mut ctx,
                "MERGE INTO m t USING (SELECT 1 AS id, 10 AS v) s ON t.id = s.id \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
            ),
            "Merged 1 rows"
        );
    }
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, v FROM m ORDER BY id"),
        vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(10)]]
    );

    // Replaying MERGE UPDATE + INSERT does not double-increment and preserves total affected rows.
    ctx.set_commit_idempotency_key(Some("merge-upsert".into()));
    for _ in 0..2 {
        assert_eq!(
            status_msg(
                &mut ctx,
                "MERGE INTO m t USING (SELECT 1 AS id, 5 AS d UNION ALL SELECT 2, 20) s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET v = t.v + s.d \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.d)"
            ),
            "Merged 2 rows"
        );
    }
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, v FROM m ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(15)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
}
