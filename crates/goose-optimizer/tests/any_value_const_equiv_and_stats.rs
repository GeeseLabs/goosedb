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

//! Regression tests for:
//! - Capped FK NDV not erasing filtered PK dimension selectivity in join cardinality estimation
//! - Constant & constraint propagation through `ANY_VALUE`/`MIN`/`MAX` after `PruneGroupByKeys`

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::estimate_join_cardinality_with_ndvs;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;

fn bind(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

fn agg_expr(func: AggFunc, arg: Expr, dt: DataType, filter: Option<Expr>) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![arg],
        order_by: vec![],
        distinct: false,
        filter: filter.map(Box::new),
        data_type: dt,
        ignore_nulls: false,
        limit: None,
    }
}

fn scan_filters_for<'a>(plan: &'a LogicalPlan, table: &str) -> Vec<&'a Expr> {
    let mut out = Vec::new();
    fn walk<'a>(plan: &'a LogicalPlan, table: &str, out: &mut Vec<&'a Expr>) {
        if let LogicalPlan::TableScan(spec) = plan
            && spec.table_name == table
        {
            out.extend(spec.filters.iter());
        }
        for child in plan.children() {
            walk(child, table, out);
        }
    }
    walk(plan, table, &mut out);
    out
}

fn filter_predicates_above<'a>(plan: &'a LogicalPlan, table: &str) -> Vec<&'a Expr> {
    fn contains_table(plan: &LogicalPlan, table: &str) -> bool {
        match plan {
            LogicalPlan::TableScan(spec) => spec.table_name == table,
            _ => plan
                .children()
                .into_iter()
                .any(|c| contains_table(c, table)),
        }
    }
    fn walk<'a>(plan: &'a LogicalPlan, table: &str, out: &mut Vec<&'a Expr>) {
        if let LogicalPlan::Filter { input, predicate } = plan
            && contains_table(input, table)
        {
            out.push(predicate);
        }
        for child in plan.children() {
            walk(child, table, out);
        }
    }
    let mut out = Vec::new();
    walk(plan, table, &mut out);
    out
}

#[test]
fn narrow_fk_clamp_preserves_filtered_pk_selectivity_on_capped_fk() {
    // Capped single-row-group FK NDV (~122K) joining a filtered PK dimension
    // (1,920,800 base rows, 384,160 surviving rows after 0.20 filter):
    // r.est_rows (384,160) >= nl (122,000), so clamping nr to r.est_rows would
    // yield domain = max(122K, 384K) = 384K and erase the 0.20 selectivity.
    let fact = CardinalityEstimate {
        est_rows: 1_440_000_000.,
        base_rows: 1_440_000_000.,
    };
    let cd_filtered = CardinalityEstimate {
        est_rows: 384_160.,
        base_rows: 1_920_800.,
    };

    let forward = estimate_join_cardinality_with_ndvs(
        fact,
        cd_filtered,
        JoinType::Inner,
        1,
        &[(Some(122_000), Some(1_920_800))],
        None,
    );
    let expected = 1_440_000_000. * 384_160. / 1_920_800.;
    assert!(
        (forward.est_rows - expected).abs() < 1.0,
        "capped FK must keep 0.20 filtered PK selectivity: got {}, expected {}",
        forward.est_rows,
        expected
    );

    // Symmetric orientation (filtered PK on the left).
    let reverse = estimate_join_cardinality_with_ndvs(
        cd_filtered,
        fact,
        JoinType::Inner,
        1,
        &[(Some(1_920_800), Some(122_000))],
        None,
    );
    assert!(
        (reverse.est_rows - expected).abs() < 1.0,
        "symmetric capped FK must keep 0.20 filtered PK selectivity: got {}, expected {}",
        reverse.est_rows,
        expected
    );

    // True narrow active FK domain (5-year sales dates = 1,823 vs 200-year calendar = 73,049
    // filtered to 1 year = 365 rows): r.est_rows (365) < nl (1,823) < nr (73,049) still clamps.
    let sales = CardinalityEstimate {
        est_rows: 288_000_000.,
        base_rows: 288_000_000.,
    };
    let date_filtered = CardinalityEstimate {
        est_rows: 365.,
        base_rows: 73_049.,
    };
    let active_range = estimate_join_cardinality_with_ndvs(
        sales,
        date_filtered,
        JoinType::Inner,
        1,
        &[(Some(1_823), Some(73_049))],
        None,
    );
    assert_eq!(active_range.est_rows, 288_000_000. * 365. / 1_823.);
}

#[test]
fn properties_propagate_constants_and_non_null_through_min_max_any_value() {
    let k = bind("k", DataType::Int64, false);
    let yr = bind("d_year", DataType::Int32, true);
    let tag = bind("tag", DataType::Utf8, true);
    let flag = bind("flag", DataType::Int32, true);
    let scan_schema = Schema::new(vec![k.clone(), yr.clone(), tag.clone(), flag.clone()]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", scan_schema));

    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(
            binary(col_ref(&yr), BinaryOp::Eq, lit(2000_i32)),
            BinaryOp::And,
            binary(col_ref(&tag), BinaryOp::Eq, lit("west")),
        ),
    };

    let any_yr = bind("any_yr", DataType::Int32, true);
    let min_tag = bind("min_tag", DataType::Utf8, true);
    let max_lit = bind("max_lit", DataType::Int32, true);
    let filtered_any = bind("filtered_any", DataType::Int32, true);
    let grouped = LogicalPlan::Aggregate {
        input: Box::new(filtered.clone()),
        group_exprs: vec![col_ref(&k)],
        grouping_sets: vec![],
        aggr_exprs: vec![
            agg_expr(AggFunc::AnyValue, col_ref(&yr), DataType::Int32, None),
            agg_expr(AggFunc::Min, col_ref(&tag), DataType::Utf8, None),
            agg_expr(AggFunc::Max, lit(42_i32), DataType::Int32, None),
            agg_expr(
                AggFunc::AnyValue,
                col_ref(&yr),
                DataType::Int32,
                Some(binary(col_ref(&flag), BinaryOp::Eq, lit(1_i32))),
            ),
        ],
        default_groups: vec![],
        schema: Schema::new(vec![k.clone(), any_yr, min_tag, max_lit, filtered_any]),
    };

    let props = LogicalProperties::derive(&grouped);
    assert_eq!(props.constants.get(&1), Some(&ScalarValue::Int32(2000)));
    assert!(props.is_non_null(1));
    assert_eq!(
        props.constants.get(&2),
        Some(&ScalarValue::Utf8("west".into()))
    );
    assert!(props.is_non_null(2));
    assert_eq!(props.constants.get(&3), Some(&ScalarValue::Int32(42)));
    assert!(props.is_non_null(3));
    // Filtered aggregate may evaluate over zero matching rows and yield NULL.
    assert!(!props.constants.contains_key(&4));
    assert!(!props.is_non_null(4));

    // Ungrouped scalar aggregate over a possibly empty filtered input must NOT claim
    // constant/non-null.
    let ungrouped = LogicalPlan::Aggregate {
        input: Box::new(filtered),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![agg_expr(
            AggFunc::AnyValue,
            col_ref(&yr),
            DataType::Int32,
            None,
        )],
        default_groups: vec![],
        schema: Schema::new(vec![bind("any_yr", DataType::Int32, true)]),
    };
    let ungrouped_props = LogicalProperties::derive(&ungrouped);
    assert!(!ungrouped_props.constants.contains_key(&0));
    assert!(!ungrouped_props.is_non_null(0));
}

#[test]
fn pruned_constant_any_value_propagates_across_left_join_including_fallible_target() {
    // Models the DS78 pattern:
    //   ss = (SELECT d_year AS ss_sold_year, ss_item, SUM(ss_qty)
    //         FROM ss_fact WHERE d_year = 2000 GROUP BY d_year, ss_item)
    //   ws = (SELECT ws_year, ws_item, 100 / ws_qty AS ratio FROM ws_fact)
    //   SELECT ... FROM ss LEFT JOIN ws ON ss_sold_year = ws_year AND ss_item = ws_item
    //
    // PruneGroupByKeys moves constant `d_year` into `ANY_VALUE(d_year)`.
    // Even when `ws` contains a fallible division (`target_infallible == false`),
    // `constraints()` must still descend through `ANY_VALUE(d_year)` and push
    // `ws_year = 2000` into `ws_fact`.
    let ss_year = bind("ss_year", DataType::Int32, false);
    let ss_item = bind("ss_item", DataType::Int64, false);
    let ss_qty = bind("ss_qty", DataType::Int64, false);
    let ss_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "ss_fact",
        Schema::new(vec![ss_year.clone(), ss_item.clone(), ss_qty.clone()]),
    ));
    let ss_filtered = LogicalPlan::Filter {
        input: Box::new(ss_scan),
        predicate: binary(col_ref(&ss_year), BinaryOp::Eq, lit(2000_i32)),
    };
    let ss_out_year = bind("ss_sold_year", DataType::Int32, false);
    let ss_out_item = bind("ss_out_item", DataType::Int64, false);
    let ss_sum = bind("ss_sum", DataType::Int64, true);
    let ss_agg = LogicalPlan::Aggregate {
        input: Box::new(ss_filtered),
        group_exprs: vec![col_ref(&ss_year), col_ref(&ss_item)],
        grouping_sets: vec![],
        aggr_exprs: vec![sum(col_ref(&ss_qty))],
        default_groups: vec![],
        schema: Schema::new(vec![
            ss_out_year.clone(),
            ss_out_item.clone(),
            ss_sum.clone(),
        ]),
    };

    let ws_year = bind("ws_year", DataType::Int32, false);
    let ws_item = bind("ws_item", DataType::Int64, false);
    let ws_qty = bind("ws_qty", DataType::Int64, false);
    let ws_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "ws_fact",
        Schema::new(vec![ws_year.clone(), ws_item.clone(), ws_qty.clone()]),
    ));
    // Fallible expression on `ws` forces `target_infallible == false`, exercising
    // `constraints(..., bare_only = true)` directly.
    let ws_ratio = bind("ws_ratio", DataType::Int64, true);
    let ws_proj = LogicalPlan::Project {
        input: Box::new(ws_scan),
        exprs: vec![
            col_ref(&ws_year),
            col_ref(&ws_item),
            binary(lit(100_i64), BinaryOp::IntDiv, col_ref(&ws_qty)),
        ],
        schema: Schema::new(vec![ws_year.clone(), ws_item.clone(), ws_ratio.clone()]),
    };

    let mut ws_year_out = ws_year.clone();
    ws_year_out.nullable = true;
    let mut ws_item_out = ws_item.clone();
    ws_item_out.nullable = true;
    let join_schema = Schema::new(vec![
        ss_out_year.clone(),
        ss_out_item.clone(),
        ss_sum,
        ws_year_out,
        ws_item_out,
        ws_ratio,
    ]);
    let join = LogicalPlan::Join {
        left: Box::new(ss_agg),
        right: Box::new(ws_proj),
        kind: JoinKind::Regular(JoinType::Left),
        condition: join_condition(
            vec![
                (col_ref(&ss_out_year), col_ref(&ws_year)),
                (col_ref(&ss_out_item), col_ref(&ws_item)),
            ],
            None,
        ),
        schema: join_schema,
    };

    let optimized = Optimizer::new().optimize(join).unwrap();
    verify_plan(&optimized, Phase::Bound).unwrap();

    let ws_filters: Vec<String> = scan_filters_for(&optimized, "ws_fact")
        .into_iter()
        .chain(filter_predicates_above(&optimized, "ws_fact"))
        .map(|e| format!("{e}"))
        .collect();
    assert!(
        ws_filters.iter().any(|f| f.contains("2000")),
        "expected `ws_year = 2000` pushed into fallible LEFT JOIN right side ws_fact, got filters: {ws_filters:?}\nplan:\n{optimized:?}"
    );
}
