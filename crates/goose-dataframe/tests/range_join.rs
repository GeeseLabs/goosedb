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
use std::sync::atomic::AtomicBool;

use fastant::Instant;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::execute_physical_plan;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn rows(ctx: &SessionContext, sql: &str, indexed: bool) -> Vec<String> {
    let logical = ctx.query_logical_plan(sql).unwrap();
    let plan = ctx.physical_query_plan(&logical).unwrap();
    let explain = plan.display_tree();
    assert_eq!(
        explain.contains("RangeJoinExec"),
        indexed,
        "{sql}\n{explain}"
    );
    let pool = MemoryPool::new(32 << 20);
    let exec = ExecutionContext::local(ctx.config(), ctx.catalog()).with_memory_pool(pool.clone());
    let (batches, profile) = execute_physical_plan(&plan, &exec).unwrap();
    assert_eq!(
        profile.format_tree().contains("RangeJoinExec"),
        indexed,
        "{sql}\n{}",
        profile.format_tree()
    );
    assert_eq!(pool.reserved_bytes(), 0);
    let mut out = Vec::new();
    for batch in batches {
        assert!(batch.active_rows() <= ctx.config().batch_size);
        out.extend(
            batch
                .active_indices()
                .map(|i| format!("{:?}", batch.get_row(i))),
        );
    }
    out.sort_unstable();
    out
}

// Hide the predicate inside CASE to force exhaustive candidate evaluation.
fn differential(ctx: &SessionContext, query: &str, predicate: &str) {
    let sql = format!("{query} ON {predicate}");
    let reference = format!("{query} ON CASE WHEN {predicate} THEN 1 ELSE 0 END = 1");
    assert_eq!(rows(ctx, &sql, true), rows(ctx, &reference, false), "{sql}");
}

#[test]
fn range_join_matches_exhaustive_filter() {
    let a = "(VALUES (1,0,2),(2,1,3),(3,2,4),(4,NULL,5),(5,9,NULL),(6,-9223372036854775808,9223372036854775807)) a(i,x,y)";
    let b = "(VALUES (1,0,2),(2,0,2),(3,2,2),(4,4,3),(5,NULL,5),(6,1,NULL),(7,-9223372036854775808,0),(8,7,9223372036854775807)) b(j,lo,hi)";
    for drivers in [1, 4] {
        let mut ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(2),
        );
        for (name, cols) in [
            ("empty_a", &["i", "x"][..]),
            ("empty_b", &["j", "lo", "hi"][..]),
        ] {
            let fields = cols
                .iter()
                .map(|&s| Field::non_null(s, DataType::Int64))
                .collect();
            ctx.register_memory(name, Schema::new(fields), Vec::new());
        }
        for kind in ["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"] {
            let cols = if kind.contains(' ') { "i" } else { "i,j" };
            let query = format!("SELECT {cols} FROM {a} {kind} JOIN {b}");
            for predicate in [
                "x BETWEEN lo AND hi",
                "lo <= x AND x < hi",
                "hi > x AND x > lo",
                "x <= hi AND y >= lo",
                "x < hi",
                "x >= lo",
                "x BETWEEN lo AND hi AND i <> j",
            ] {
                differential(&ctx, &query, predicate);
            }
            for (l, r) in [("empty_a", b), (a, "empty_b")] {
                differential(
                    &ctx,
                    &format!("SELECT {cols} FROM {l} {kind} JOIN {r}"),
                    "x BETWEEN lo AND hi",
                );
            }
        }
    }
}

#[test]
fn range_join_ordered_types() {
    let ctx = SessionContext::default();
    for (ty, values) in [
        ("INTEGER", "(1),(2),(3)"),
        ("DECIMAL(9,2)", "(1.25),(1.26),(2.25)"),
        ("REAL", "('NaN'),('-0'),('0'),('1')"),
        ("DOUBLE", "('NaN'),('-0'),('0'),('1')"),
        ("DATE", "('2025-01-01'),('2025-01-02')"),
        (
            "TIMESTAMP",
            "('2025-01-01 00:00:00'),('2025-01-01 00:00:01')",
        ),
        ("VARCHAR", "('a'),('b'),('a long string value')"),
    ] {
        let query = format!(
            "SELECT x, y FROM (SELECT CAST(v AS {ty}) x FROM (VALUES {values}) t(v)) a FULL JOIN (SELECT CAST(v AS {ty}) y FROM (VALUES {values}) t(v)) b"
        );
        differential(&ctx, &query, "x <= y");
    }
}

#[test]
fn range_join_sparse_scale_and_pool() {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    let n = 50_000;
    let values = |f: fn(i64) -> i64| {
        Vector::from_scalars(
            &DataType::Int64,
            &(0..n).map(|i| ScalarValue::Int64(f(i))).collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let mut register = |name, names: &[&str], cols| {
        let schema = Schema::new(
            names
                .iter()
                .map(|&s| Field::non_null(s, DataType::Int64))
                .collect(),
        );
        let batch = RowVector::new(Arc::new(schema.clone()), cols).unwrap();
        ctx.register_memory(name, schema, vec![batch]);
    };
    register("points", &["x"], vec![values(|i| i)]);
    // One long interval defeats a backwards scan with only a prefix maximum.
    register(
        "bounds",
        &["lo", "hi"],
        vec![values(|i| i), values(|i| if i == 0 { i64::MAX } else { i })],
    );
    let sql = "SELECT count(*) FROM points JOIN bounds ON x BETWEEN lo AND hi";
    let start = Instant::now();
    assert_eq!(rows(&ctx, sql, true), ["[Int64(99999)]"]);
    let elapsed = start.elapsed();
    eprintln!("50k x 50k range join {elapsed:?}");
    assert!(elapsed.as_secs() < 1);
    let plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
        .unwrap();
    for cancelled in [false, true] {
        let pool = MemoryPool::new(if cancelled { 32 << 20 } else { 1024 });
        let flag = AtomicBool::new(cancelled);
        let exec = ExecutionContext::local(ctx.config(), ctx.catalog())
            .with_memory_pool(pool.clone())
            .with_cancelled(&flag);
        let err = execute_physical_plan(&plan, &exec).unwrap_err();
        assert_eq!(
            err.code,
            if cancelled {
                ErrorCode::Cancelled
            } else {
                ErrorCode::MemoryLimitExceeded
            }
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
