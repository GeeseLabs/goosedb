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

//! End-to-end execution parity and planner verification for single-node multi-distinct
//! Expand decomposition, FD-pruned GROUP BY, and LEFT/RIGHT JOIN LIMIT/TopN pushdown.

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;

fn collect_rows(config: &ExecutionConfig, sql: &str) -> Vec<Vec<ScalarValue>> {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| {
                    dense
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn single_node_multi_count_distinct_uses_expand_and_matches_oracle() {
    let cases = [
        // Ungrouped multi COUNT(DISTINCT) over high-cardinality series.
        "SELECT COUNT(DISTINCT value % 70000), COUNT(DISTINCT value % 50000)
         FROM generate_series(1, 100000) t(value)",
        // Mixed multi COUNT(DISTINCT) + plain COUNT(*) + SUM.
        "SELECT COUNT(DISTINCT value % 60000), COUNT(DISTINCT value % 40000), COUNT(*), SUM(value)
         FROM generate_series(1, 100000) t(value)",
        // Grouped multi COUNT(DISTINCT) with NULL groups and all-NULL distinct values.
        "SELECT g, COUNT(DISTINCT a), COUNT(DISTINCT b), COUNT(*)
         FROM (
             SELECT CASE WHEN value % 10 = 0 THEN NULL ELSE value % 5 END AS g,
                    CASE WHEN value % 5 = 1 THEN NULL ELSE value % 30000 END AS a,
                    CASE WHEN value % 5 = 1 THEN NULL ELSE value % 20000 END AS b
             FROM generate_series(1, 100000) t(value)
         )
         GROUP BY g
         ORDER BY g NULLS LAST",
        // Empty input with mixed distinct + plain COUNT(*) must return 0 for counts and NULL for
        // SUM.
        "SELECT COUNT(DISTINCT value), COUNT(DISTINCT value + 1), COUNT(*), SUM(value)
         FROM generate_series(1, 300000) t(value)
         WHERE value < 0",
    ];

    for drivers in [1usize, 4usize] {
        let expand_cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(1024);
        let oracle_cfg = expand_cfg.clone().with_disabled_fast_paths(
            FastPathSet::default().with(FastPath::AggDistributedDistinct),
        );

        for sql in cases {
            let before = expand_cfg.fast_paths.selections();
            let actual = collect_rows(&expand_cfg, sql);
            let selected = expand_cfg
                .fast_paths
                .selections()
                .since(&before)
                .contains(FastPath::AggDistributedDistinct);
            assert!(
                selected,
                "single-node multi COUNT(DISTINCT) should select AggDistributedDistinct (drivers={drivers}): {sql}"
            );

            let expected = collect_rows(&oracle_cfg, sql);
            assert_eq!(
                actual, expected,
                "parity mismatch (drivers={drivers}): {sql}"
            );
        }
    }
}

#[test]
fn single_node_multi_count_distinct_spills_under_tight_memory() {
    let dir = tempfile::tempdir().unwrap();
    let opts = goose_dataframe::DatabaseOptions::new()
        .with_scratch_dir(dir.path())
        .with_num_threads(2)
        .with_memory_limit_bytes(4 * 1024 * 1024);
    let db = Database::open(":memory:", opts).unwrap();
    let oracle_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(1024)
        .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggDistributedDistinct));

    let sql = "SELECT COUNT(DISTINCT value % 80000), COUNT(DISTINCT (value * 3) % 70000)
               FROM generate_series(1, 120000) t(value)";
    let (explain_batches, _) = db
        .query(&format!("EXPLAIN {sql}"), &[])
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let plan_text: String = explain_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.columns[0].get_scalar(r).to_string()))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("Expand"),
        "tight-memory multi COUNT(DISTINCT) must use spillable Expand plan:\n{plan_text}"
    );
    let (batches, _) = db.query(sql, &[]).unwrap().collect_with_profile().unwrap();
    let actual: Vec<Vec<ScalarValue>> = batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| {
                    dense
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let expected = collect_rows(&oracle_cfg, sql);
    assert_eq!(actual, expected);
}

#[test]
fn fd_group_by_pruning_and_outer_join_limit_sql_parity() {
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    // 1. FD-driven GROUP BY pruning on unique dimension join with NULL and non-NULL wide cols.
    let fd_sql = "
        WITH dim AS (
            SELECT value AS ck,
                   CONCAT('cust_', CAST(value AS VARCHAR)) AS cname,
                   CASE WHEN value % 3 = 0 THEN NULL ELSE CONCAT('addr_', CAST(value AS VARCHAR)) END AS caddr
            FROM generate_series(1, 20) t(value)
            GROUP BY value
        ),
        fact AS (
            SELECT (value % 20) + 1 AS ok, value AS amt
            FROM generate_series(1, 200) t(value)
        )
        SELECT d.ck, d.cname, d.caddr, SUM(f.amt) AS rev
        FROM fact f
        JOIN dim d ON f.ok = d.ck
        GROUP BY d.ck, d.cname, d.caddr
        ORDER BY d.ck
    ";
    let rows = collect_rows(&cfg, fd_sql);
    assert_eq!(rows.len(), 20);
    // Verify row 0 (ck=1) and row 2 (ck=3, caddr=NULL).
    assert_eq!(rows[0][0], ScalarValue::Int64(1));
    assert_eq!(rows[0][1], ScalarValue::Utf8("cust_1".into()));
    assert_eq!(rows[0][2], ScalarValue::Utf8("addr_1".into()));
    assert_eq!(rows[2][0], ScalarValue::Int64(3));
    assert_eq!(rows[2][2], ScalarValue::Null(goose_ir::DataType::Utf8));

    // Empty input with FD GROUP BY must still return 0 rows.
    let empty_fd_sql = "
        WITH dim AS (
            SELECT value AS ck, CONCAT('cust_', CAST(value AS VARCHAR)) AS cname
            FROM generate_series(1, 10) t(value)
            GROUP BY value
        )
        SELECT d.ck, d.cname, COUNT(*) AS cnt
        FROM generate_series(1, 10) f(ok)
        JOIN dim d ON f.ok = d.ck
        WHERE f.ok < 0
        GROUP BY d.ck, d.cname
    ";
    assert!(collect_rows(&cfg, empty_fd_sql).is_empty());

    // 2. LEFT JOIN TopN pushdown over unique right dimension.
    let topn_sql = "
        WITH dim AS (
            SELECT value AS rk, value * 10 AS rval
            FROM generate_series(1, 50) t(value)
            GROUP BY value
        )
        SELECT l.lk, d.rval
        FROM generate_series(1, 100) l(lk)
        LEFT JOIN dim d ON l.lk = d.rk
        ORDER BY l.lk DESC
        LIMIT 5
    ";
    let topn_rows = collect_rows(&cfg, topn_sql);
    assert_eq!(
        topn_rows,
        vec![
            vec![
                ScalarValue::Int64(100),
                ScalarValue::Null(goose_ir::DataType::Int64)
            ],
            vec![
                ScalarValue::Int64(99),
                ScalarValue::Null(goose_ir::DataType::Int64)
            ],
            vec![
                ScalarValue::Int64(98),
                ScalarValue::Null(goose_ir::DataType::Int64)
            ],
            vec![
                ScalarValue::Int64(97),
                ScalarValue::Null(goose_ir::DataType::Int64)
            ],
            vec![
                ScalarValue::Int64(96),
                ScalarValue::Null(goose_ir::DataType::Int64)
            ],
        ]
    );

    // 3. LEFT/RIGHT JOIN with unique nullable side + extra expression equality (`l.x + 1 = r.y`)
    //    must preserve both matched ('A') and NULL-padded groups without collapsing them.
    let outer_expr_eq_left_sql = "
        WITH r AS (
            SELECT k, MIN(y) AS y, ANY_VALUE(val) AS val
            FROM (VALUES (1, 10, 'A')) t(k, y, val)
            GROUP BY k
        ),
        l AS (
            SELECT * FROM (VALUES (1, 9), (1, 99)) t(k, x)
        )
        SELECT l.k, r.val, COUNT(*) AS cnt
        FROM l
        LEFT JOIN r ON l.k = r.k AND l.x + 1 = r.y
        GROUP BY l.k, r.val
        ORDER BY r.val NULLS LAST
    ";
    assert_eq!(
        collect_rows(&cfg, outer_expr_eq_left_sql),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("A".into()),
                ScalarValue::Int64(1),
            ],
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Null(goose_ir::DataType::Utf8),
                ScalarValue::Int64(1),
            ],
        ]
    );

    let outer_expr_eq_right_sql = "
        WITH l AS (
            SELECT k, MIN(x) AS x, ANY_VALUE(val) AS val
            FROM (VALUES (1, 10, 'A')) t(k, x, val)
            GROUP BY k
        ),
        r AS (
            SELECT * FROM (VALUES (1, 9), (1, 99)) t(k, y)
        )
        SELECT r.k, l.val, COUNT(*) AS cnt
        FROM l
        RIGHT JOIN r ON l.k = r.k AND l.x = r.y + 1
        GROUP BY r.k, l.val
        ORDER BY l.val NULLS LAST
    ";
    assert_eq!(
        collect_rows(&cfg, outer_expr_eq_right_sql),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("A".into()),
                ScalarValue::Int64(1),
            ],
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Null(goose_ir::DataType::Utf8),
                ScalarValue::Int64(1),
            ],
        ]
    );
}
