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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::LimitPushdown;
use goose_optimizer::rules::PredicatePushdown;
use goose_optimizer::test_utils::bindings::TEST_SLOT_FIELDS;
use goose_optimizer::test_utils::bindings::canonical;
use goose_optimizer::test_utils::predicate_pushdown::existing_filter_nodes;

fn wide_schema(width: usize) -> Schema {
    Schema::new(
        (0..width)
            .map(|i| {
                Field::new(format!("c{i}"), DataType::Int64, true).with_id(ColumnId(i as u32 + 1))
            })
            .collect(),
    )
}

#[test]
fn canonical_order_by_all_limit_scales_linearly_on_wide_schema() {
    const WIDTH: usize = 500;
    let schema = wide_schema(WIDTH);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("wide", schema.clone()));
    let sort_exprs: Vec<SortExpr> = schema
        .fields
        .iter()
        .map(|f| SortExpr::new(col_ref(f), true, false))
        .collect();
    let full_limit = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(scan.clone()),
            exprs: sort_exprs.clone(),
        }),
        skip: 0,
        fetch: Some(10),
    };

    TEST_SLOT_FIELDS.set(0);
    let canon = canonical(&full_limit);
    let probes = TEST_SLOT_FIELDS.get();
    assert!(
        canon.is_some(),
        "ORDER BY ALL LIMIT must canonicalize deterministically"
    );
    // O(W) indexing probes O(W) slots (~2*W), orders of magnitude below O(W^3) (~125M).
    assert!(
        probes <= WIDTH * 10,
        "expected O(W) slot probes for W={WIDTH}, got {probes}"
    );

    // Missing even one column from ORDER BY must reject deterministic canonicalization.
    let partial_limit = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(scan),
            exprs: sort_exprs[..WIDTH - 1].to_vec(),
        }),
        skip: 0,
        fetch: Some(10),
    };
    assert!(canonical(&partial_limit).is_none());
}

#[test]
fn predicate_pushdown_allows_large_literal_in_list_below_group_by() {
    let scan_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("v", DataType::Int64, true).with_id(ColumnId(2)),
    ]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("fact", scan_schema.clone()));
    let k_in = col_ref(scan_schema.field(0));
    let v_in = col_ref(scan_schema.field(1));

    let k_out_field = Field::new("k", DataType::Int64, false).with_id(ColumnId(1));
    let cnt_field = Field::new("cnt", DataType::Int64, false).with_id(ColumnId(3));
    let agg = LogicalPlan::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![k_in],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![v_in],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![k_out_field.clone(), cnt_field]),
    };

    // 300 plain literals in HAVING k IN (0..300) must push below GROUP BY.
    let having = Expr::InList {
        expr: Box::new(col_ref(&k_out_field)),
        list: (0..300i64).map(lit).collect(),
        negated: false,
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(agg.clone()),
        predicate: having,
    };
    let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
    assert!(changed, "300-literal IN list must push down below GROUP BY");
    let LogicalPlan::Aggregate { input, .. } = &out else {
        panic!(
            "expected Aggregate at root after pushdown, got:\n{}",
            out.display_tree()
        );
    };
    assert!(
        matches!(input.as_ref(), LogicalPlan::Filter { .. })
            || matches!(input.as_ref(), LogicalPlan::TableScan(s) if !s.filters.is_empty()),
        "expected pushed IN filter below Aggregate, got:\n{}",
        out.display_tree()
    );
    assert!(
        existing_filter_nodes(&out) < 10,
        "literal IN list must count as O(1) existing filter nodes, got {}",
        existing_filter_nodes(&out)
    );

    // Non-literal IN list exceeding 256 nodes must still respect the node budget.
    let non_literal_having = Expr::InList {
        expr: Box::new(col_ref(&k_out_field)),
        list: (0..100i64)
            .map(|i| scalar_fn(ScalarFunc::Coalesce, vec![col_ref(&k_out_field), lit(i)]))
            .collect(),
        negated: false,
    };
    let non_lit_plan = LogicalPlan::Filter {
        input: Box::new(agg),
        predicate: non_literal_having,
    };
    let (non_lit_out, non_lit_changed) = PredicatePushdown.optimize(non_lit_plan).unwrap();
    assert!(
        !non_lit_changed && matches!(non_lit_out, LogicalPlan::Filter { .. }),
        "non-literal IN list exceeding 256 nodes must remain above Aggregate"
    );
}

#[test]
fn limit_pushdown_pushes_topn_through_non_unique_left_and_right_joins() {
    let l_k = Field::new("l_k", DataType::Int64, false).with_id(ColumnId(1));
    let l_ts = Field::new("l_ts", DataType::Int64, false).with_id(ColumnId(2));
    let r_k = Field::new("r_k", DataType::Int64, false).with_id(ColumnId(3));
    let r_v = Field::new("r_v", DataType::Int64, true).with_id(ColumnId(4));
    let left_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "l",
        Schema::new(vec![l_k.clone(), l_ts.clone()]),
    ));
    let right_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "r",
        Schema::new(vec![r_k.clone(), r_v.clone()]),
    ));

    let mut r_k_null = r_k.clone();
    r_k_null.nullable = true;
    let left_join = LogicalPlan::Join {
        left: Box::new(left_scan.clone()),
        right: Box::new(right_scan.clone()),
        kind: JoinKind::Regular(JoinType::Left),
        condition: Some(binary(col_ref(&l_k), BinaryOp::Eq, col_ref(&r_k))),
        schema: Schema::new(vec![l_k.clone(), l_ts.clone(), r_k_null, r_v.clone()]),
    };

    // OFFSET 5 LIMIT 10 pushes Limit { skip: 0, fetch: Some(15) } + Sort into left.
    let plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(left_join),
            exprs: vec![SortExpr::new(col_ref(&l_ts), true, false)],
        }),
        skip: 5,
        fetch: Some(10),
    };
    let (pushed, changed) = LimitPushdown.optimize(plan.clone()).unwrap();
    assert!(changed);
    assert!(!LimitPushdown.optimize(pushed.clone()).unwrap().1);

    // Full optimizer converges cleanly on the plan.
    let opt = Optimizer::new();
    let full = opt.optimize(plan).unwrap();
    assert_eq!(opt.optimize(full.clone()).unwrap(), full);

    // Symmetric RIGHT JOIN also pushes TopN into the preserved right side.
    let mut l_k_null = l_k.clone();
    l_k_null.nullable = true;
    let mut l_ts_null = l_ts.clone();
    l_ts_null.nullable = true;
    let right_join = LogicalPlan::Join {
        left: Box::new(left_scan),
        right: Box::new(right_scan),
        kind: JoinKind::Regular(JoinType::Right),
        condition: Some(binary(col_ref(&l_k), BinaryOp::Eq, col_ref(&r_k))),
        schema: Schema::new(vec![l_k_null, l_ts_null, r_k, r_v.clone()]),
    };
    let r_plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(right_join),
            exprs: vec![SortExpr::new(col_ref(&r_v), false, true)],
        }),
        skip: 2,
        fetch: Some(7),
    };
    let (r_pushed, r_changed) = LimitPushdown.optimize(r_plan).unwrap();
    assert!(r_changed);
    let LogicalPlan::Limit {
        input: r_sort,
        skip: 2,
        fetch: Some(7),
    } = &r_pushed
    else {
        panic!("expected outer Limit(skip=2, fetch=7)");
    };
    let LogicalPlan::Sort { input: r_join, .. } = r_sort.as_ref() else {
        panic!("expected outer Sort");
    };
    let LogicalPlan::Join { right, .. } = r_join.as_ref() else {
        panic!("expected Join");
    };
    assert!(matches!(
        right.as_ref(),
        LogicalPlan::Limit {
            skip: 0,
            fetch: Some(9),
            input,
        } if matches!(input.as_ref(), LogicalPlan::Sort { .. })
    ));
}
