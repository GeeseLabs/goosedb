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

//! TPC-DS queries 32 and 92 compare each discount with a correlated average over the same
//! fact rows. Spelling a date bound as a cast must not bring back the second fact scan.

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;

use crate::common::make_batch;

const CAST_BOUND: &str = "CAST('2000-04-26' AS DATE)";
const LITERAL_BOUND: &str = "DATE '2000-04-26'";

fn ds32(outer_bound: &str, inner_bound: &str) -> String {
    format!(
        "SELECT SUM(cs_ext_discount_amt) AS excess
         FROM catalog_sales, item, date_dim
         WHERE i_manufact_id = 977 AND i_item_sk = cs_item_sk
           AND d_date BETWEEN '2000-01-27' AND {outer_bound} AND d_date_sk = cs_sold_date_sk
           AND cs_ext_discount_amt > (
             SELECT 1.3 * AVG(cs_ext_discount_amt) FROM catalog_sales, date_dim
             WHERE cs_item_sk = i_item_sk
               AND d_date BETWEEN '2000-01-27' AND {inner_bound}
               AND d_date_sk = cs_sold_date_sk)
         LIMIT 100"
    )
}

fn ds92(outer_bound: &str, inner_bound: &str) -> String {
    format!(
        "SELECT SUM(ws_ext_discount_amt) AS excess
         FROM web_sales, item, date_dim
         WHERE i_manufact_id = 350 AND i_item_sk = ws_item_sk
           AND d_date BETWEEN '2000-01-27' AND {outer_bound} AND d_date_sk = ws_sold_date_sk
           AND ws_ext_discount_amt > (
             SELECT 1.3 * AVG(ws_ext_discount_amt) FROM web_sales, date_dim
             WHERE ws_item_sk = i_item_sk
               AND d_date BETWEEN '2000-01-27' AND {inner_bound}
               AND d_date_sk = ws_sold_date_sk)
         ORDER BY SUM(ws_ext_discount_amt) LIMIT 100"
    )
}

type Query = fn(&str, &str) -> String;

/// Each query with its fact table and expected sum.
const QUERIES: [(Query, &str, &str); 2] = [
    (ds32, "catalog_sales", "40.00"),
    (ds92, "web_sales", "20.00"),
];

/// Days 1 and 4 fall just outside the date window. Counting their large discounts in an
/// average would drop the only qualifying row of the item.
fn context(config: &ExecutionConfig) -> SessionContext {
    let int = |values: &[i64]| values.iter().copied().map(ScalarValue::Int64).collect();
    let mut ctx = SessionContext::with_config(config.clone());

    let items = Schema::new(vec![
        Field::new("i_item_sk", DataType::Int64, false),
        Field::new("i_manufact_id", DataType::Int64, false),
    ]);
    let batch = make_batch(&items, vec![int(&[1, 2, 3]), int(&[977, 350, 1])]);
    ctx.register_memory("item", items, vec![batch]);

    let days = Schema::new(vec![
        Field::new("d_date_sk", DataType::Int64, false),
        Field::new("d_date", DataType::Date32, false),
    ]);
    let dates = ["2000-01-26", "2000-01-27", "2000-04-26", "2000-04-27"]
        .map(|day| ScalarValue::Date32(parse_date32(day).unwrap()))
        .to_vec();
    let batch = make_batch(&days, vec![int(&[1, 2, 3, 4]), dates]);
    ctx.register_memory("date_dim", days, vec![batch]);

    // (day, item, discount in cents)
    let sales = [
        (2, 1, Some(1_000)),
        (3, 1, Some(1_000)),
        (3, 1, Some(4_000)),
        (2, 1, None),
        (1, 1, Some(10_000)),
        (2, 2, Some(500)),
        (2, 2, Some(500)),
        (3, 2, Some(2_000)),
        (4, 2, Some(9_000)),
        (2, 3, Some(7_000)),
    ];
    let money = DataType::Decimal(7, 2);
    for (table, prefix) in [("catalog_sales", "cs"), ("web_sales", "ws")] {
        let schema = Schema::new(vec![
            Field::new(format!("{prefix}_sold_date_sk"), DataType::Int64, true),
            Field::new(format!("{prefix}_item_sk"), DataType::Int64, false),
            Field::new(format!("{prefix}_ext_discount_amt"), money.clone(), true),
        ]);
        let batch = make_batch(
            &schema,
            vec![
                int(&sales.map(|(day, ..)| day)),
                int(&sales.map(|(_, item, _)| item)),
                sales
                    .iter()
                    .map(|&(.., cents)| {
                        cents.map_or(ScalarValue::Null(money.clone()), |cents| {
                            ScalarValue::Decimal128(cents, 7, 2)
                        })
                    })
                    .collect(),
            ],
        );
        ctx.register_memory(table, schema, vec![batch]);
    }
    ctx
}

fn configs() -> [ExecutionConfig; 2] {
    [
        ExecutionConfig::default().with_num_drivers(1),
        ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(2)
            .with_morsel_size(2),
    ]
}

fn logical_plan(ctx: &SessionContext, sql: &str) -> String {
    let bound = ctx.query_logical_plan(sql).unwrap();
    ctx.optimize_logical(&bound).unwrap().display_tree()
}

fn run(config: &ExecutionConfig, sql: &str) -> Result<Vec<String>, (ErrorCode, String)> {
    let db = Database::from_context(context(config));
    let (batches, _) = db
        .query(sql, &[])
        .and_then(|stream| stream.collect_with_profile())
        .map_err(|e| (e.code, e.message.clone()))?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| dense.columns[0].get_scalar(row).to_string())
                .collect::<Vec<_>>()
        })
        .collect())
}

#[test]
fn ds32_and_ds92_scan_the_fact_table_once_with_cast_dates() {
    let ctx = context(&ExecutionConfig::default());
    for (query, fact, expected) in QUERIES {
        let literal = logical_plan(&ctx, &query(LITERAL_BOUND, LITERAL_BOUND));
        for (outer, inner) in [
            (CAST_BOUND, CAST_BOUND),
            (CAST_BOUND, LITERAL_BOUND),
            (LITERAL_BOUND, CAST_BOUND),
        ] {
            let sql = query(outer, inner);
            let plan = logical_plan(&ctx, &sql);
            assert_eq!(
                plan.matches(&format!("TableScan: {fact}")).count(),
                1,
                "{plan}"
            );
            assert!(plan.contains("Window: [AVG("), "{plan}");
            assert_eq!(plan, literal, "{sql}");
            for config in &configs() {
                assert_eq!(run(config, &sql).unwrap(), [expected], "{sql}");
            }
        }
    }
}

#[test]
fn ds32_and_ds92_report_an_invalid_date_cast() {
    const INVALID: &str = "CAST('invalid-date' AS DATE)";
    for config in &configs() {
        let (code, reason) = run(config, &format!("SELECT {INVALID}")).unwrap_err();
        for (query, ..) in QUERIES {
            for (outer, inner) in [
                (INVALID, INVALID),
                (INVALID, CAST_BOUND),
                (CAST_BOUND, INVALID),
            ] {
                let sql = query(outer, inner);
                assert_eq!(
                    run(config, &sql).unwrap_err(),
                    (code, reason.clone()),
                    "{sql}"
                );
            }
        }
    }
}

#[test]
fn aggregate_filter_and_short_circuit_preserve_semantics() {
    let ctx = context(&ExecutionConfig::default());
    // Valid cast inside aggregate FILTER shares the single fact scan and matches literal results.
    let filter_sql = |bound: &str| {
        format!(
            "SELECT SUM(cs_ext_discount_amt) AS excess
             FROM catalog_sales, item, date_dim
             WHERE i_manufact_id = 977 AND i_item_sk = cs_item_sk
               AND d_date BETWEEN '2000-01-27' AND {CAST_BOUND} AND d_date_sk = cs_sold_date_sk
               AND cs_ext_discount_amt > (
                 SELECT 1.3 * AVG(cs_ext_discount_amt) FILTER (WHERE d_date <= {bound})
                 FROM catalog_sales, date_dim
                 WHERE cs_item_sk = i_item_sk
                   AND d_date BETWEEN '2000-01-27' AND {CAST_BOUND}
                   AND d_date_sk = cs_sold_date_sk)"
        )
    };
    let valid_cast_sql = filter_sql(CAST_BOUND);
    let valid_lit_sql = filter_sql(LITERAL_BOUND);
    let plan = logical_plan(&ctx, &valid_cast_sql);
    assert_eq!(
        plan.matches("TableScan: catalog_sales").count(),
        1,
        "{plan}"
    );
    assert!(plan.contains("Window: [AVG("), "{plan}");
    assert_eq!(plan, logical_plan(&ctx, &valid_lit_sql));
    for config in &configs() {
        assert_eq!(run(config, &valid_cast_sql).unwrap(), ["40.00"]);
    }

    // Aggregate FILTER matching zero rows produces NULL average, so no outer row qualifies.
    let empty_group_sql = filter_sql("CAST('1999-01-01' AS DATE)");
    let empty_plan = logical_plan(&ctx, &empty_group_sql);
    assert_eq!(
        empty_plan.matches("TableScan: catalog_sales").count(),
        1,
        "{empty_plan}"
    );
    for config in &configs() {
        assert_eq!(run(config, &empty_group_sql).unwrap(), ["NULL"]);
    }

    // Invalid cast in aggregate FILTER declines the single-scan rewrite and still fails at runtime.
    const INVALID: &str = "CAST('invalid-date' AS DATE)";
    let invalid_filter_sql = filter_sql(INVALID);
    let invalid_plan = logical_plan(&ctx, &invalid_filter_sql);
    assert_eq!(
        invalid_plan.matches("TableScan: catalog_sales").count(),
        2,
        "{invalid_plan}"
    );
    for config in &configs() {
        let (code, reason) = run(config, &format!("SELECT {INVALID}")).unwrap_err();
        assert_eq!(
            run(config, &invalid_filter_sql).unwrap_err(),
            (code, reason),
            "{invalid_filter_sql}"
        );
    }

    // Guarded fallible predicate in outer WHERE must not fold away or bypass short-circuiting.
    let short_circuit_sql = format!(
        "SELECT SUM(cs_ext_discount_amt) AS excess
         FROM catalog_sales, item, date_dim
         WHERE i_manufact_id = 0 AND {INVALID} > d_date
           AND i_item_sk = cs_item_sk
           AND d_date BETWEEN '2000-01-27' AND {CAST_BOUND} AND d_date_sk = cs_sold_date_sk
           AND cs_ext_discount_amt > (
             SELECT 1.3 * AVG(cs_ext_discount_amt) FROM catalog_sales, date_dim
             WHERE cs_item_sk = i_item_sk
               AND d_date BETWEEN '2000-01-27' AND {CAST_BOUND}
               AND d_date_sk = cs_sold_date_sk)"
    );
    let sc_plan = logical_plan(&ctx, &short_circuit_sql);
    assert!(!sc_plan.contains("Window: [AVG("), "{sc_plan}");
    assert!(sc_plan.contains("invalid-date"), "{sc_plan}");
    for config in &configs() {
        assert_eq!(run(config, &short_circuit_sql).unwrap(), ["NULL"]);
    }
}
