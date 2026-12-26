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

//! Positive and negative SQL+plan snapshot and execution tests for physical
//! `elide_exact_scan_filters` (PHY-3 PR-1).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_io::ParquetTableSource;
use goose_io::write_parquet_file;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use tempfile::TempDir;

use crate::rows::collect_rows;
use crate::sql_fixture::SqlFixture;

fn events_batch(n: i64) -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let ids: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    let vals: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i * 10)).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();
    (schema, batch)
}

#[test]
fn scan_filter_elision_sql_and_physical_plan_snapshots() {
    let dir = TempDir::new().unwrap();
    let parquet_path = dir.path().join("events.parquet");
    let (schema, batch) = events_batch(32);
    write_parquet_file(&parquet_path, &schema, std::slice::from_ref(&batch), 16).unwrap();

    let mut ctx = SessionContext::new();
    ctx.register_parquet("events", vec![parquet_path]).unwrap();
    ctx.register_memory("mem_events", schema, vec![batch]);

    let cases = [
        (
            "positive_parquet_exact_filter_elided",
            "SELECT id, v FROM events WHERE id = 10",
            vec![vec![ScalarValue::Int64(10), ScalarValue::Int64(100)]],
        ),
        (
            "positive_parquet_partial_elision_keeps_residual",
            "SELECT id, v FROM events WHERE id >= 28 AND (id + v) > 320 ORDER BY id",
            vec![
                vec![ScalarValue::Int64(30), ScalarValue::Int64(300)],
                vec![ScalarValue::Int64(31), ScalarValue::Int64(310)],
            ],
        ),
        (
            "negative_memory_source_keeps_filter_exec",
            "SELECT id, v FROM mem_events WHERE id = 10",
            vec![vec![ScalarValue::Int64(10), ScalarValue::Int64(100)]],
        ),
        (
            "negative_filter_above_limited_parquet_scan_preserves_limit_before_filter",
            "SELECT id, v FROM (SELECT id, v FROM events LIMIT 5) t WHERE id = 10",
            Vec::new(),
        ),
    ];

    let mut out = String::new();
    for (name, sql, expected) in cases {
        let query = ctx.fixture_query(sql).unwrap();
        let phys = query.physical_plan().unwrap();
        writeln!(
            out,
            "== {name}\n{sql}\n---- physical plan\n{}\n",
            phys.display_tree()
        )
        .unwrap();
        let batches = query.collect().unwrap();
        assert_eq!(collect_rows(&batches), expected, "{name}");
    }

    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
        omit_expression => true,
    }, {
        insta::assert_snapshot!("scan_filter_elision", out);
    });
}

#[test]
fn physical_planner_never_mutates_scan_filters_or_pushes_past_limit() {
    let dir = TempDir::new().unwrap();
    let parquet_path = dir.path().join("events.parquet");
    let (schema, batch) = events_batch(32);
    write_parquet_file(&parquet_path, &schema, &[batch], 16).unwrap();

    let source: Arc<dyn TableSource> =
        Arc::new(ParquetTableSource::open("events", vec![parquet_path]).unwrap());
    let bound_schema = Schema::new(
        schema
            .fields
            .into_iter()
            .map(|f| f.with_id(goose_ir::next_column_id()))
            .collect(),
    );
    let pred = binary(
        goose_ir::col_ref(bound_schema.field(0)),
        BinaryOp::Eq,
        lit(10_i64),
    );
    assert!(source.supports_exact_filter(&pred));

    let catalog = HashMap::from([("events".to_owned(), source)]);
    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);

    // 1. Unoptimized Filter over TableScan with empty `spec.filters`: physical planner must NOT
    //    push `pred` into `spec.filters`, and must keep `FilterExec`.
    let unpushed_scan = TableScanSpec::new("events", bound_schema.clone());
    let unpushed_logical = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(unpushed_scan)),
        predicate: pred.clone(),
    };
    let unpushed_phys = planner.plan(&unpushed_logical).unwrap();
    match unpushed_phys {
        PhysicalPlan::Filter { input, .. } => match *input {
            PhysicalPlan::Scan { spec } => {
                assert!(
                    spec.filters.is_empty(),
                    "physical planner must not mutate spec.filters"
                );
            }
            other => panic!("expected Scan under Filter, got {other:?}"),
        },
        other => {
            panic!("expected FilterExec to stay when optimizer did not push filter, got {other:?}")
        }
    }

    // 2. Filter over a limited TableScan (even if `spec.filters` already held a predicate): `LIMIT
    //    -> FILTER` must never elide `FilterExec` or push into `spec.filters`.
    let mut limited_scan = TableScanSpec::new("events", bound_schema);
    limited_scan.limit = Some(5);
    let limited_logical = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(limited_scan)),
        predicate: pred,
    };
    let limited_phys = planner.plan(&limited_logical).unwrap();
    match limited_phys {
        PhysicalPlan::Filter { input, .. } => match *input {
            PhysicalPlan::Scan { spec } => {
                assert_eq!(spec.limit, Some(5));
                assert!(
                    spec.filters.is_empty(),
                    "physical planner must not push filter into limited scan"
                );
            }
            other => panic!("expected Scan under Filter, got {other:?}"),
        },
        other => panic!("expected FilterExec above limited scan, got {other:?}"),
    }
}

fn scan_join(predicate: &str) -> (String, String) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("items.csv");
    std::fs::write(&path, "id,v,x,y\n1,10,2,3\n1,20,4,2\n2,30,3,2\n").unwrap();
    let scan = format!("read_csv('{}')", path.display());
    let ctx = SessionContext::new();
    let run = |prefix: &str, source: &str| {
        let sql = format!(
            "{prefix} SELECT a.v, b.v FROM {source} a JOIN {source} b ON a.id = b.id
             WHERE {predicate} ORDER BY a.v, b.v"
        );
        let logical = ctx.query_logical_plan(&sql).unwrap();
        let plan = ctx.physical_query_plan(&logical).unwrap();
        let (batches, _) = ctx.execute_physical(&plan).unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let batch = batch.compact();
            rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
        }
        (plan.display_tree(), rows)
    };
    let (direct, expected) = run("", &scan);
    let (inlined, rows) = run(&format!("WITH src AS (SELECT * FROM {scan})"), "src");
    assert!(!expected.is_empty());
    assert_eq!(rows, expected);
    (inlined, direct)
}

#[test]
fn repeated_scan_cte_matches_direct_scans() {
    for predicate in ["b.v > 12", "b.v > a.v"] {
        let (inlined, direct) = scan_join(predicate);
        assert!(!inlined.contains("ProjectExec"), "{inlined}");
        assert_eq!(inlined, direct);
    }
}

#[test]
fn residual_filter_keeps_predicate_columns_until_projection() {
    let (plan, _) = scan_join("b.x > b.y");
    assert!(
        plan.contains("ProjectExec: [id, v]\n      └─ FilterExec: (x > y)"),
        "{plan}"
    );
}
