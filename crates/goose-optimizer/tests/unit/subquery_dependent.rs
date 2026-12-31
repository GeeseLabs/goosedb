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
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GroupingSet;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction_ref;
use goose_ir::verify::Phase;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::LimitPushdown;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::scan;
use goose_optimizer::test_utils::subquery::eliminate_dependent_join;

#[test]
fn binding_equalities_guard_the_original_join_condition() {
    let outer_scan = scan("outer", &["o"]);
    let outer = Expr::OuterColumn {
        id: outer_scan.schema().field(0).column_id(),
        qualifier: None,
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: true,
        depth: 1,
    };
    // A row from another binding may have o = 0, so the division must wait
    // until the pair is known to share a binding.
    let condition = binary(goose_ir::col("x"), BinaryOp::Div, outer).gt(lit(1i64));
    let inner = join(
        scan("l", &["x"]),
        scan("r", &["y"]),
        JoinType::Left,
        vec![],
        Some(condition),
    );
    let plan = eliminate_dependent_join(outer_scan, inner).unwrap();
    let mut node = &plan;
    while let LogicalPlan::Project { input, .. } = node {
        node = input;
    }
    let LogicalPlan::Join {
        condition: Some(filter),
        ..
    } = node
    else {
        panic!("{}", plan.display_tree())
    };
    let conjuncts = split_conjunction_ref(filter);
    assert_eq!(conjuncts.len(), 2, "{filter}");
    assert!(matches!(
        conjuncts[0],
        Expr::BinaryExpr {
            op: BinaryOp::IsNotDistinctFrom,
            ..
        }
    ));
    assert!(matches!(
        conjuncts[1],
        Expr::BinaryExpr {
            op: BinaryOp::Gt,
            ..
        }
    ));
}

#[test]
fn dependent_count_restore_preserves_non_null_schema_invariant() {
    let outer_scan = scan("v", &["id"]);
    let outer_id = outer_scan.schema().field(0).clone();
    let outer_ref = Expr::OuterColumn {
        id: outer_id.column_id(),
        qualifier: outer_id.qualifier.clone(),
        name: outer_id.name.clone(),
        data_type: outer_id.data_type.clone(),
        nullable: outer_id.nullable,
        depth: 1,
    };
    let e1 = scan("e", &["s", "t"]);
    let e1_s = col_ref(e1.schema().field(0));
    let e1_t = col_ref(e1.schema().field(1));
    let b1 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(e1),
            predicate: e1_s.eq(outer_ref.clone()),
        }),
        exprs: vec![e1_t],
        schema: Schema::new(vec![
            Field::new("n", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };
    let e2 = scan("e", &["s", "t"]);
    let e2_s = col_ref(e2.schema().field(0));
    let e2_t = col_ref(e2.schema().field(1));
    let b2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(e2),
            predicate: e2_t.eq(outer_ref),
        }),
        exprs: vec![e2_s],
        schema: Schema::new(vec![
            Field::new("n", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };
    let union_schema = Schema::new(vec![
        Field::new("n", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let union_plan = LogicalPlan::Union {
        inputs: vec![b1, b2],
        schema: union_schema,
    };
    let count_field = Field::new("COUNT(*)", DataType::Int64, false).with_id(next_column_id());
    let inner = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(union_plan),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        schema: Schema::new(vec![count_field]),
    };

    let plan = eliminate_dependent_join(outer_scan, inner).unwrap();
    plan.verify(Phase::Bound)
        .expect("decorrelated COUNT(*) must preserve NOT NULL derivation");
    let has_coalesce = plan.any_expr(&mut |expr| {
        matches!(
            expr,
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                ..
            }
        )
    });
    assert!(
        has_coalesce,
        "expected COALESCE in:\n{}",
        plan.display_tree()
    );
}

#[test]
fn nested_with_ctes_keeps_lifted_domain_ctes_in_enclosing_scope() {
    let base_scan = scan("m", &["a", "k", "v"]);
    let base_schema = base_scan.schema();
    let base_id = 10u64;

    let b = LogicalPlan::CteRef {
        id: base_id,
        schema: base_schema.clone(),
    };
    let b_a = base_schema.field(0).clone();
    let b1 = LogicalPlan::CteRef {
        id: base_id,
        schema: base_schema.clone(),
    };
    let b1_a = col_ref(base_schema.field(0));
    let b1_k = base_schema.field(1).clone();
    let b2 = LogicalPlan::CteRef {
        id: base_id,
        schema: base_schema.clone(),
    };
    let b2_a = col_ref(base_schema.field(0));
    let b2_k = col_ref(base_schema.field(1));
    let b2_v = col_ref(base_schema.field(2));

    let outer_b_a_depth2 = Expr::OuterColumn {
        id: b_a.column_id(),
        qualifier: b_a.qualifier.clone(),
        name: b_a.name.clone(),
        data_type: b_a.data_type.clone(),
        nullable: b_a.nullable,
        depth: 2,
    };
    let outer_b1_k_depth1 = Expr::OuterColumn {
        id: b1_k.column_id(),
        qualifier: b1_k.qualifier.clone(),
        name: b1_k.name.clone(),
        data_type: b1_k.data_type.clone(),
        nullable: b1_k.nullable,
        depth: 1,
    };
    let inner_v_field = Field::new("v", DataType::Int64, true).with_id(next_column_id());
    let inner_subquery = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(b2),
                    predicate: b2_a.eq(outer_b_a_depth2).and(b2_k.eq(outer_b1_k_depth1)),
                }),
                exprs: vec![SortExpr::new(b2_v.clone(), true, false)],
            }),
            exprs: vec![b2_v],
            schema: Schema::new(vec![inner_v_field]),
        }),
        skip: 0,
        fetch: Some(1),
    };

    let outer_b_a_depth1 = Expr::OuterColumn {
        id: b_a.column_id(),
        qualifier: b_a.qualifier.clone(),
        name: b_a.name.clone(),
        data_type: b_a.data_type.clone(),
        nullable: b_a.nullable,
        depth: 1,
    };
    let mid_x_field = Field::new("x", DataType::Int64, true).with_id(next_column_id());
    let outer_subquery = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(b1),
                    predicate: b1_a.eq(outer_b_a_depth1),
                }),
                exprs: vec![SortExpr::new(col_ref(&b1_k), true, false)],
            }),
            exprs: vec![Expr::ScalarSubquery(Box::new(inner_subquery))],
            schema: Schema::new(vec![mid_x_field]),
        }),
        skip: 0,
        fetch: Some(1),
    };

    let body_a = Field::new("a", DataType::Int64, true).with_id(next_column_id());
    let body_x = Field::new("x", DataType::Int64, true).with_id(next_column_id());
    let view_body = LogicalPlan::Project {
        input: Box::new(b),
        exprs: vec![
            col_ref(&b_a),
            Expr::ScalarSubquery(Box::new(outer_subquery)),
        ],
        schema: Schema::new(vec![body_a.clone(), body_x.clone()]),
    };
    let with_ctes = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: base_id,
            plan: base_scan,
            materialized: false,
        }],
        body: Box::new(view_body),
    };
    // Simulate expanding a view under an outer Project so WithCtes is nested below root.
    let root_a = Field::new("a", DataType::Int64, true).with_id(next_column_id());
    let root_x = Field::new("x", DataType::Int64, true).with_id(next_column_id());
    let root = LogicalPlan::Project {
        input: Box::new(with_ctes),
        exprs: vec![col_ref(&body_a), col_ref(&body_x)],
        schema: Schema::new(vec![root_a, root_x]),
    };

    root.verify(Phase::Bound).expect("input plan must be valid");
    let (decorrelated, changed) = SubqueryDecorrelation.optimize(root).unwrap();
    assert!(changed);
    decorrelated
        .verify(Phase::Optimized)
        .expect("lifted CTEs must remain inside their enclosing WithCtes in topological order");
}

#[test]
fn dependent_grouping_sets_with_default_groups_rebinds_empty_groups_schema() {
    let outer_scan = scan("t0", &["c0"]);
    let c0 = outer_scan.schema().field(0).clone();
    let outer_c0 = Expr::OuterColumn {
        id: c0.column_id(),
        qualifier: c0.qualifier.clone(),
        name: c0.name.clone(),
        data_type: c0.data_type.clone(),
        nullable: c0.nullable,
        depth: 1,
    };
    let agg_c0 = Field::new("c0", DataType::Int64, true).with_id(next_column_id());
    let gsid = Field::new("grouping_set_id", DataType::Int64, false).with_id(next_column_id());
    let agg = LogicalPlan::Aggregate {
        default_groups: vec![vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(1),
        ]],
        input: Box::new(LogicalPlan::Values {
            schema: Schema::empty(),
            rows: vec![vec![]],
        }),
        group_exprs: vec![outer_c0],
        grouping_sets: vec![
            GroupingSet {
                id: 0,
                keys: vec![0],
            },
            GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        schema: Schema::new(vec![agg_c0.clone(), gsid.clone()]),
    };
    let win_field = Field::new("cnt", DataType::Int64, false).with_id(next_column_id());
    let win = LogicalPlan::Window {
        input: Box::new(agg),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Count,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: Schema::new(vec![agg_c0, gsid, win_field.clone()]),
    };
    let sub_out = Field::new("cnt", DataType::Int64, false).with_id(next_column_id());
    let subquery = LogicalPlan::Project {
        input: Box::new(win),
        exprs: vec![col_ref(&win_field)],
        schema: Schema::new(vec![sub_out]),
    };
    let root_out = Field::new("sub", DataType::Int64, true).with_id(next_column_id());
    let root = LogicalPlan::Project {
        input: Box::new(outer_scan),
        exprs: vec![Expr::ScalarSubquery(Box::new(subquery))],
        schema: Schema::new(vec![root_out]),
    };

    root.verify(Phase::Bound).expect("input plan must be valid");
    let (plan, changed) = SubqueryDecorrelation.optimize(root).unwrap();
    assert!(changed);
    plan.verify(Phase::Optimized)
        .expect("empty_groups under correlated CUBE + Window must resolve rebound domain columns");
}

#[test]
fn limit_pushdown_bounds_uncorrelated_single_join_and_cross_join() {
    let left = scan("outer_t", &["a"]);
    let mut right = scan("t", &["a"]);
    for _ in 0..3 {
        let rhs = scan("t", &["a"]);
        let schema = right.schema().merge(&rhs.schema());
        right = LogicalPlan::Join {
            left: Box::new(right),
            right: Box::new(rhs),
            kind: JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema,
        };
    }
    let proj_field = Field::new("v", DataType::Null, true).with_id(next_column_id());
    let right_proj = LogicalPlan::Project {
        input: Box::new(right),
        exprs: vec![lit(ScalarValue::Null(DataType::Null))],
        schema: Schema::new(vec![proj_field.clone()]),
    };
    let mut out_fields = left.schema().fields;
    out_fields.push(proj_field);
    let plan = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right_proj),
        kind: JoinKind::Regular(JoinType::Single),
        condition: None,
        schema: Schema::new(out_fields.into_vec()),
    };

    let (optimized, changed) = LimitPushdown.optimize(plan).unwrap();
    assert!(changed);
    optimized.verify(Phase::Optimized).unwrap();

    // Every scan on the right side of the uncorrelated Single join must be capped at 2 rows.
    let LogicalPlan::Join { right, .. } = &optimized else {
        panic!("expected Single join");
    };
    assert!(matches!(
        right.as_ref(),
        LogicalPlan::Limit {
            skip: 0,
            fetch: Some(2),
            ..
        }
    ));
    let mut scan_limits = Vec::new();
    fn collect_scan_limits(plan: &LogicalPlan, out: &mut Vec<Option<usize>>) {
        if let LogicalPlan::TableScan(spec) = plan {
            out.push(spec.limit);
        }
        for child in plan.children() {
            collect_scan_limits(child, out);
        }
    }
    collect_scan_limits(right.as_ref(), &mut scan_limits);
    assert_eq!(scan_limits, vec![Some(2); 4]);

    // A second pass must reach fixpoint immediately.
    let (_, changed_again) = LimitPushdown.optimize(optimized).unwrap();
    assert!(!changed_again);

    // Full Optimizer::new() must also invoke LimitPushdown even when the input plan
    // contains no pre-existing Limit node (only an uncorrelated Single join).
    let full_left = scan("outer_t", &["a"]);
    let mut full_right = scan("t", &["a"]);
    for _ in 0..3 {
        let rhs = scan("t", &["a"]);
        let schema = full_right.schema().merge(&rhs.schema());
        full_right = LogicalPlan::Join {
            left: Box::new(full_right),
            right: Box::new(rhs),
            kind: JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema,
        };
    }
    let full_proj_field = Field::new("v", DataType::Null, true).with_id(next_column_id());
    let full_right_proj = LogicalPlan::Project {
        input: Box::new(full_right),
        exprs: vec![lit(ScalarValue::Null(DataType::Null))],
        schema: Schema::new(vec![full_proj_field.clone()]),
    };
    let mut full_out_fields = full_left.schema().fields;
    full_out_fields.push(full_proj_field);
    let full_plan = LogicalPlan::Join {
        left: Box::new(full_left),
        right: Box::new(full_right_proj),
        kind: JoinKind::Regular(JoinType::Single),
        condition: None,
        schema: Schema::new(full_out_fields.into_vec()),
    };
    let full_optimized = goose_optimizer::Optimizer::new()
        .optimize(full_plan)
        .unwrap();
    let LogicalPlan::Join {
        right: full_right_opt,
        ..
    } = &full_optimized
    else {
        panic!("expected Single join");
    };
    let mut full_scan_limits = Vec::new();
    collect_scan_limits(full_right_opt.as_ref(), &mut full_scan_limits);
    assert_eq!(full_scan_limits, vec![Some(2); 4]);
}
