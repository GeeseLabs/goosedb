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

//! Cross-layer backpropagation checks verifying that `goose-optimizer`'s smooth
//! byte-width and post-LLC cost model propagates cleanly through SQL binding,
//! `ProjectionPruning`, `JoinReorder`, physical `HashJoinExec` lowering, and execution.

use std::collections::HashMap;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_ir::ColumnStatistics;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_optimizer::rules::join_reorder::JoinCostModel;

struct FixedStats {
    tables: HashMap<&'static str, u64>,
    ndvs: HashMap<(&'static str, &'static str), u64>,
}

impl StatisticsProvider for FixedStats {
    fn table_stats(&self, table_name: &str) -> Option<TableStatistics> {
        let rows = *self.tables.get(table_name)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Point {
                value: rows,
                source: Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        let ndv = *self.ndvs.get(&(table, column))?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Point {
                value: ndv,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }
}

/// Extract the `(probe_table, build_table)` scan names under the first `HashJoinExec`.
fn physical_join_scans(explain: &str) -> (String, String) {
    let lines: Vec<&str> = explain.lines().collect();
    let join_idx = lines
        .iter()
        .position(|line| line.contains("HashJoinExec"))
        .unwrap_or_else(|| panic!("expected HashJoinExec in plan:\n{explain}"));
    let scans: Vec<String> = lines[join_idx + 1..]
        .iter()
        .filter_map(|line| {
            let tail = line.split("MorselScanExec: ").nth(1)?;
            Some(tail.split([' ', ',']).next().unwrap().to_owned())
        })
        .collect();
    assert_eq!(
        scans.len(),
        2,
        "expected exactly 2 scan inputs under HashJoinExec:\n{explain}"
    );
    (scans[0].clone(), scans[1].clone())
}

fn setup_wide_and_narrow_tables(ctx: &mut SessionContext, wide_rows: usize, narrow_rows: usize) {
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE narrow_b (bk BIGINT, bv BIGINT);
         CREATE TEMP TABLE narrow_a (ak BIGINT, av BIGINT);
         CREATE TEMP TABLE wide_a (
             ak BIGINT,
             v0 VARIANT, v1 VARIANT,
             s0 VARCHAR, s1 VARCHAR, s2 VARCHAR, s3 VARCHAR, s4 VARCHAR,
             s5 VARCHAR, s6 VARCHAR, s7 VARCHAR, s8 VARCHAR, s9 VARCHAR,
             s10 VARCHAR, s11 VARCHAR, s12 VARCHAR
         );",
    )
    .unwrap();
    if narrow_rows > 0 {
        ctx.execute_etl_sql(&format!(
            "INSERT INTO narrow_b
             SELECT i AS bk, i * 2 AS bv
             FROM generate_series(1, {narrow_rows}) AS t(i);"
        ))
        .unwrap();
    }
    if wide_rows > 0 {
        ctx.execute_etl_sql(&format!(
            "INSERT INTO narrow_a
             SELECT i AS ak, i * 3 AS av
             FROM generate_series(1, {wide_rows}) AS t(i);"
        ))
        .unwrap();
        ctx.execute_etl_sql(&format!(
            "INSERT INTO wide_a
             SELECT i AS ak,
                    parse_json('1') AS v0, parse_json('2') AS v1,
                    'a' AS s0, 'b' AS s1, 'c' AS s2, 'd' AS s3, 'e' AS s4,
                    'f' AS s5, 'g' AS s6, 'h' AS s7, 'i' AS s8, 'j' AS s9,
                    'k' AS s10, 'l' AS s11, 'm' AS s12
             FROM generate_series(1, {wide_rows}) AS t(i);"
        ))
        .unwrap();
    }
}

#[test]
fn wide_build_flip_and_projection_pruning_propagate_to_physical_hash_join_and_execution() {
    let mut ctx = SessionContext::new();
    // 2,000 wide rows (384 B/row) vs 4,000 narrow rows (16 B/row):
    // byte-width copy slope already prefers building on narrow_b (4,000 × 16 B) over wide_a (2,000
    // × 384 B).
    let model = JoinCostModel::default();
    assert!(
        model.estimate_hash_join_cost(4_000., 16, 2_000., 0., 0)
            < model.estimate_hash_join_cost(2_000., 384, 4_000., 0., 0)
    );
    setup_wide_and_narrow_tables(&mut ctx, 2_000, 4_000);

    // 1. Full wide projection + cross-table residual (bypasses single-scan physical shortcut):
    // optimizer flips build side to narrow_b and physical HashJoinExec preserves it.
    let wide_sql = "SELECT * FROM narrow_b AS b \
                    INNER JOIN wide_a AS a ON b.bk = a.ak AND b.bv + a.ak >= 0";
    let SqlOutput::Explain(wide_explain) =
        ctx.execute_etl_sql(&format!("EXPLAIN {wide_sql}")).unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert_eq!(
        physical_join_scans(&wide_explain),
        ("wide_a".to_owned(), "narrow_b".to_owned()),
        "wide_a must probe and narrow_b must build:\n{wide_explain}"
    );

    // Execution parity after JoinReorder's restoring Project.
    let SqlOutput::Rows {
        batches, schema, ..
    } = ctx.execute_etl_sql(wide_sql).unwrap()
    else {
        panic!("expected query rows");
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, 2_000);
    assert_eq!(schema.fields[0].name, "bk");
    assert_eq!(schema.fields[2].name, "ak");
    assert_eq!(schema.fields.last().unwrap().name, "s12");

    // 2. Narrowed projection: ProjectionPruning shrinks wide_a to 1 BIGINT column (8 B),
    // so both sides are narrow and the smaller-row table wide_a stays the build side.
    let pruned_sql = "SELECT b.bk, a.ak FROM narrow_b AS b \
                      INNER JOIN wide_a AS a ON b.bk = a.ak";
    let SqlOutput::Explain(pruned_explain) = ctx
        .execute_etl_sql(&format!("EXPLAIN {pruned_sql}"))
        .unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert_eq!(
        physical_join_scans(&pruned_explain),
        ("narrow_b".to_owned(), "wide_a".to_owned()),
        "pruned wide_a should stay the build side:\n{pruned_explain}"
    );

    // 3. Equal narrow widths (16 B vs 16 B): smaller-row narrow_a stays build side.
    let narrow_sql = "SELECT * FROM narrow_b AS b \
                      INNER JOIN narrow_a AS a ON b.bk = a.ak";
    let SqlOutput::Explain(narrow_explain) = ctx
        .execute_etl_sql(&format!("EXPLAIN {narrow_sql}"))
        .unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert_eq!(
        physical_join_scans(&narrow_explain),
        ("narrow_b".to_owned(), "narrow_a".to_owned()),
        "equal-width smaller table narrow_a must stay build side:\n{narrow_explain}"
    );
}

#[test]
fn post_llc_cardinality_regime_propagates_from_optimizer_to_physical_plan() {
    let mut ctx = SessionContext::new();
    setup_wide_and_narrow_tables(&mut ctx, 0, 0);

    let stats = FixedStats {
        tables: HashMap::from([
            ("wide_a", 200_000),
            ("narrow_a", 200_000),
            ("narrow_b", 400_000),
        ]),
        ndvs: HashMap::from([
            (("wide_a", "ak"), 200_000),
            (("narrow_a", "ak"), 200_000),
            (("narrow_b", "bk"), 400_000),
        ]),
    };

    // Post-LLC wide build (200k × 384 B ≈ 77 MiB payload + entry overhead > 32 MiB LLC)
    // vs L3-resident narrow build (400k × 16 B ≈ 16 MiB total < 32 MiB LLC).
    let wide_bound = ctx
        .query_logical_plan("SELECT * FROM narrow_b AS b INNER JOIN wide_a AS a ON b.bk = a.ak")
        .unwrap();
    let wide_opt = Optimizer::new()
        .optimize_with_stats((*wide_bound).clone(), Some(&stats))
        .unwrap();
    let wide_phys = ctx
        .physical_plan_display_for_optimized(&wide_opt, 1)
        .unwrap();
    assert_eq!(
        physical_join_scans(&wide_phys),
        ("wide_a".to_owned(), "narrow_b".to_owned()),
        "post-LLC wide build must flip to narrow_b in physical plan:\n{wide_phys}"
    );

    // Narrow 200k vs narrow 400k keeps smaller-row narrow_a as build side.
    let narrow_bound = ctx
        .query_logical_plan("SELECT * FROM narrow_b AS b INNER JOIN narrow_a AS a ON b.bk = a.ak")
        .unwrap();
    let narrow_opt = Optimizer::new()
        .optimize_with_stats((*narrow_bound).clone(), Some(&stats))
        .unwrap();
    let narrow_phys = ctx
        .physical_plan_display_for_optimized(&narrow_opt, 1)
        .unwrap();
    assert_eq!(
        physical_join_scans(&narrow_phys),
        ("narrow_b".to_owned(), "narrow_a".to_owned()),
        "narrow 200k must remain build side in physical plan:\n{narrow_phys}"
    );

    // Outer join safety guard: LEFT JOIN must never swap preserved left side in logical plan.
    let left_bound = ctx
        .query_logical_plan("SELECT * FROM narrow_b AS b LEFT JOIN wide_a AS a ON b.bk = a.ak")
        .unwrap();
    let left_opt = Optimizer::new()
        .optimize_with_stats((*left_bound).clone(), Some(&stats))
        .unwrap();
    let mut root = &left_opt;
    while let LogicalPlan::Project { input, .. } = root {
        root = input;
    }
    let LogicalPlan::Join { left, right, .. } = root else {
        panic!("expected Join node, got:\n{root}");
    };
    assert!(matches!(
        left.as_ref(),
        LogicalPlan::TableScan(s) if s.table_name == "narrow_b"
    ));
    assert!(matches!(
        right.as_ref(),
        LogicalPlan::TableScan(s) if s.table_name == "wide_a"
    ));
}
