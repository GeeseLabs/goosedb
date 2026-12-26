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

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn i64_batch(schema: &Schema, cols: Vec<Vec<i64>>) -> RowVector {
    let vectors = cols
        .into_iter()
        .map(|values| {
            let scalars: Vec<ScalarValue> = values.into_iter().map(ScalarValue::Int64).collect();
            Vector::from_scalars(&DataType::Int64, &scalars).unwrap()
        })
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn query_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let session = Database::from_context(ctx.fork())
        .session(Default::default())
        .unwrap();
    let (batches, _) = session
        .query(sql, &[])
        .and_then(|q| q.collect_with_profile())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.compact();
        rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
    }
    rows
}

fn explain_text(ctx: &SessionContext, sql: &str) -> String {
    query_rows(ctx, &format!("EXPLAIN {sql}"))
        .into_iter()
        .filter_map(|row| match row.into_iter().next() {
            Some(ScalarValue::Utf8(line)) => Some(line),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn left_join_fanout_topn_offset_matches_exact_results() {
    let mut ctx = SessionContext::new();

    let l_schema = Schema::new(vec![
        Field::new("l_k", DataType::Int64, false),
        Field::new("l_ts", DataType::Int64, false),
    ]);
    let l_batch = i64_batch(
        &l_schema,
        vec![vec![1, 2, 3, 4, 5], vec![10, 20, 30, 40, 50]],
    );
    ctx.register_memory("l", l_schema, vec![l_batch]);

    // Right table with fan-out:
    // l_k=1 -> 3 matches; l_k=2 -> 0 matches (NULL-padded); l_k=3 -> 2 matches;
    // l_k=4 -> 4 matches; l_k=5 -> 1 match. Total = 11 rows.
    let r_schema = Schema::new(vec![
        Field::new("r_k", DataType::Int64, false),
        Field::new("r_v", DataType::Int64, false),
    ]);
    let r_batch = i64_batch(
        &r_schema,
        vec![
            vec![1, 1, 1, 3, 3, 4, 4, 4, 4, 5],
            vec![101, 102, 103, 301, 302, 401, 402, 403, 404, 501],
        ],
    );
    ctx.register_memory("r", r_schema, vec![r_batch]);

    for (skip, fetch, expected_ts) in [
        (0, 4, vec![10, 10, 10, 20]),
        (2, 4, vec![10, 20, 30, 30]),
        (3, 3, vec![20, 30, 30]),
        (4, 5, vec![30, 30, 40, 40, 40]),
        (0, 1, vec![10]),
        (10, 5, vec![50]),
    ] {
        let sql = format!(
            "SELECT l.l_ts, r.r_v FROM l LEFT JOIN r ON l.l_k = r.r_k ORDER BY l.l_ts LIMIT {fetch} OFFSET {skip}"
        );
        let rows = query_rows(&ctx, &sql);
        let actual_ts: Vec<i64> = rows
            .iter()
            .map(|row| match &row[0] {
                ScalarValue::Int64(v) => *v,
                other => panic!("unexpected l_ts: {other:?}"),
            })
            .collect();
        assert_eq!(actual_ts, expected_ts, "mismatch for {sql}");
        for row in &rows {
            if row[0] == ScalarValue::Int64(20) {
                assert!(row[1].is_null(), "expected NULL r_v for unmatched l_ts=20");
            }
        }
    }

    // Verify TopN was pushed into the left side of the LEFT JOIN.
    let plan = explain_text(
        &ctx,
        "SELECT l.l_ts, r.r_v FROM l LEFT JOIN r ON l.l_k = r.r_k ORDER BY l.l_ts LIMIT 4 OFFSET 2",
    );
    assert!(
        plan.matches("Limit").count() >= 2,
        "expected pushed Limit below LEFT JOIN in plan:\n{plan}"
    );
}

#[test]
fn having_300_literal_in_list_pushes_below_group_by_and_executes_correctly() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let keys: Vec<i64> = (0..500).collect();
    let vals: Vec<i64> = (0..500).map(|x| x * 10).collect();
    let batch = i64_batch(&schema, vec![keys, vals]);
    ctx.register_memory("fact", schema, vec![batch]);

    let in_list = (0..300)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT k, SUM(v) AS s FROM fact GROUP BY k HAVING k IN ({in_list})");
    let rows = query_rows(&ctx, &sql);
    assert_eq!(rows.len(), 300);

    let plan = explain_text(&ctx, &sql);
    let agg_pos = plan.find("Aggregate").expect("expected Aggregate in plan");
    let filter_or_scan_in = plan.find("IN (").expect("expected IN predicate in plan");
    assert!(
        filter_or_scan_in > agg_pos,
        "expected 300-literal IN list pushed below Aggregate in EXPLAIN:\n{plan}"
    );
}

#[test]
fn wide_schema_500_cols_queries_bind_optimize_and_execute() {
    const WIDTH: usize = 500;
    let mut ctx = SessionContext::new();
    let fields: Vec<Field> = (0..WIDTH)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
        .collect();
    let schema = Schema::new(fields);
    let cols: Vec<Vec<i64>> = (0..WIDTH).map(|i| vec![i as i64, (i + 1) as i64]).collect();
    let batch = i64_batch(&schema, cols);
    ctx.register_memory("w", schema, vec![batch]);

    let all_cols = (0..WIDTH)
        .map(|i| format!("c{i}"))
        .collect::<Vec<_>>()
        .join(", ");

    // Wide SELECT + ORDER BY ALL LIMIT 1.
    let rows = query_rows(
        &ctx,
        &format!("SELECT {all_cols} FROM w ORDER BY ALL LIMIT 1"),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), WIDTH);
    assert_eq!(rows[0][0], ScalarValue::Int64(0));
    assert_eq!(rows[0][WIDTH - 1], ScalarValue::Int64((WIDTH - 1) as i64));

    // Wide UNION ALL.
    let union_rows = query_rows(
        &ctx,
        &format!("SELECT {all_cols} FROM w UNION ALL SELECT {all_cols} FROM w"),
    );
    assert_eq!(union_rows.len(), 4);
    assert_eq!(union_rows[0].len(), WIDTH);
}
