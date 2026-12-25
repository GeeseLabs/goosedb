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

use goose_dataframe::internal::SessionContext;
use goose_dataframe::internal::SqlOutput;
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

    // Table must remain completely untouched after all rejected updates.
    assert_eq!(
        collect_rows(&mut ctx, "SELECT id, val FROM t ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
        ]
    );
}
