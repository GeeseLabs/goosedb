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

use std::collections::HashMap;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::properties::LogicalProperties;
use goose_ir::stats::ColumnStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::TableStatistics;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::stats::cardinality::unary_rows;

struct FixedStats {
    rows: u64,
    ndvs: HashMap<String, u64>,
}

impl StatisticsProvider for FixedStats {
    fn table_stats(&self, _table_name: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: self.rows,
                source: Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, _table_name: &str, col_name: &str) -> Option<ColumnStatistics> {
        let ndv = *self.ndvs.get(col_name)?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Exact {
                value: ndv,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }
}

fn wide_int_schema(width: usize, id_start: u32) -> Schema {
    Schema::new(
        (0..width)
            .map(|i| {
                Field::new(format!("c{i}"), DataType::Int64, true)
                    .with_id(ColumnId(id_start + i as u32))
            })
            .collect(),
    )
}

#[test]
fn union_all_wide_equivalence_intersection_refines_partitions() {
    const WIDTH: usize = 500;
    let s1 = wide_int_schema(WIDTH, 1);
    let s2 = wide_int_schema(WIDTH, 1001);
    let out_schema = wide_int_schema(WIDTH, 2001);

    // Branch 1: one giant equivalence class c0 = c1 = ... = c499.
    let preds1: Vec<Expr> = (1..WIDTH)
        .map(|i| col_ref(s1.field(0)).eq(col_ref(s1.field(i))))
        .collect();
    let b1 = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t1", s1))),
        predicate: combine_conjunction(preds1).unwrap(),
    };

    // Branch 2: two disjoint equivalence classes (evens and odds) plus c499 isolated.
    let mut preds2 = Vec::new();
    for i in (2..WIDTH - 1).step_by(2) {
        preds2.push(col_ref(s2.field(0)).eq(col_ref(s2.field(i))));
    }
    for i in (3..WIDTH - 1).step_by(2) {
        preds2.push(col_ref(s2.field(1)).eq(col_ref(s2.field(i))));
    }
    let b2 = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t2", s2))),
        predicate: combine_conjunction(preds2).unwrap(),
    };

    let union = LogicalPlan::Union {
        inputs: vec![b1, b2],
        schema: out_schema,
    };
    let props = LogicalProperties::derive(&union);

    let expected_evens: Vec<usize> = (0..WIDTH - 1).step_by(2).collect();
    let expected_odds: Vec<usize> = (1..WIDTH - 1).step_by(2).collect();
    assert_eq!(props.equivalence_class(0), Some(expected_evens.as_slice()));
    assert_eq!(props.equivalence_class(1), Some(expected_odds.as_slice()));
    assert_eq!(props.equivalence_class(WIDTH - 1), None);
    assert!(props.is_non_null(0));
    assert!(props.is_non_null(1));
}

#[test]
fn window_partition_limit_caps_cardinality_estimates() {
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("ts", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    let p_col = col_ref(schema.field(0));
    let ts_col = col_ref(schema.field(1));
    let scan = LogicalPlan::TableScan(TableScanSpec::new("events", schema.clone()));

    let stats = FixedStats {
        rows: 330_000,
        ndvs: HashMap::from([("p".to_owned(), 50), ("ts".to_owned(), 330_000)]),
    };

    let make_window = |partition_by: Vec<Expr>, partition_limit: Option<usize>| {
        let win_expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by,
            order_by: vec![SortExpr::new(ts_col.clone(), false, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let win_schema = WindowExpr::stage_schema(
            std::slice::from_ref(&win_expr),
            &["rn"],
            partition_limit,
            &schema,
        )
        .unwrap();
        LogicalPlan::Window {
            input: Box::new(scan.clone()),
            window_exprs: vec![win_expr],
            partition_limit,
            schema: win_schema,
        }
    };

    // Unpartitioned Top-10 over 330,000 rows -> capped at 10 rows.
    let unpart_top10 = make_window(vec![], Some(10));
    assert_eq!(unary_rows(&unpart_top10, 330_000.0, |_| Some(50)), 10.0);
    assert_eq!(
        estimate_cardinality(&unpart_top10, Some(&stats)).est_rows,
        10.0
    );

    // Partitioned Top-10 over 50 distinct partitions -> capped at 50 * 10 = 500 rows.
    let part_top10 = make_window(vec![p_col.clone()], Some(10));
    assert_eq!(unary_rows(&part_top10, 330_000.0, |_| Some(50)), 500.0);
    assert_eq!(
        estimate_cardinality(&part_top10, Some(&stats)).est_rows,
        500.0
    );

    // Without partition_limit -> full input cardinality preserved.
    let unbounded = make_window(vec![p_col.clone()], None);
    assert_eq!(unary_rows(&unbounded, 330_000.0, |_| Some(50)), 330_000.0);
    assert_eq!(
        estimate_cardinality(&unbounded, Some(&stats)).est_rows,
        330_000.0
    );

    // partition_limit larger than input_rows -> capped at input_rows.
    assert_eq!(unary_rows(&unpart_top10, 4.0, |_| Some(50)), 4.0);

    // partition_limit = Some(0) -> 0.0 rows.
    let top0 = make_window(vec![p_col], Some(0));
    assert_eq!(unary_rows(&top0, 330_000.0, |_| Some(50)), 0.0);
    assert_eq!(estimate_cardinality(&top0, Some(&stats)).est_rows, 0.0);
}
