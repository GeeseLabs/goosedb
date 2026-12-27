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

//! Regression tests for FD-driven GROUP BY key pruning, LEFT/RIGHT JOIN
//! LIMIT/TopN pushdown, directed inequality propagation, and cardinality
//! estimation refinements.

use std::collections::HashMap;

use goose_ir::AggFunc;
use goose_ir::AsofJoinSpec;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::ColumnStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::stats::cardinality::key_ndv_expr_with_ctes;
use goose_ir::stats::cardinality::resolved_filter_selectivity;
use goose_ir::stats::estimate_predicate_selectivity;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::EquivalencePropagation;
use goose_optimizer::rules::LimitPushdown;
use goose_optimizer::rules::PruneGroupByKeys;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;

fn bind(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

fn find_first_aggregate(plan: &LogicalPlan) -> Option<(&[Expr], &[Expr])> {
    match plan {
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => Some((group_exprs, aggr_exprs)),
        _ => {
            let mut found = None;
            for child in plan.children() {
                if let Some(agg) = find_first_aggregate(child) {
                    found = Some(agg);
                    break;
                }
            }
            found
        }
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

#[test]
fn fd_group_by_prunes_wide_columns_from_unique_dimension_join() {
    // Pattern: fact JOIN unique customer dimension (grouped by c_custkey)
    // followed by GROUP BY c_custkey, c_name, c_address, c_comment.
    // FD `c_custkey -> {c_name, c_address, c_comment}` moves all three wide
    // strings out of group_exprs into ANY_VALUE(...) while keeping c_custkey.
    let o_cust = bind("o_custkey", DataType::Int64, false);
    let o_amt = bind("o_amt", DataType::Int64, false);
    let orders = LogicalPlan::TableScan(TableScanSpec::new(
        "orders",
        Schema::new(vec![o_cust.clone(), o_amt.clone()]),
    ));

    let c_key = bind("c_custkey", DataType::Int64, false);
    let c_name = bind("c_name", DataType::Utf8, false);
    let c_addr = bind("c_address", DataType::Utf8, true);
    let c_comment = bind("c_comment", DataType::Utf8, true);
    let cust_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "customer",
        Schema::new(vec![
            c_key.clone(),
            c_name.clone(),
            c_addr.clone(),
            c_comment.clone(),
        ]),
    ));
    // Unique dimension subquery keyed on c_custkey (e.g. deduplicated customer table).
    let d_key = bind("c_custkey", DataType::Int64, false);
    let d_name = bind("c_name", DataType::Utf8, false);
    let d_addr = bind("c_address", DataType::Utf8, true);
    let d_comment = bind("c_comment", DataType::Utf8, true);
    let unique_cust = LogicalPlan::Aggregate {
        input: Box::new(cust_scan),
        group_exprs: vec![col_ref(&c_key)],
        grouping_sets: vec![],
        aggr_exprs: vec![
            Expr::Aggregate {
                func: AggFunc::AnyValue,
                args: vec![col_ref(&c_name)],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                order_by: vec![],
                data_type: DataType::Utf8,
            },
            Expr::Aggregate {
                func: AggFunc::AnyValue,
                args: vec![col_ref(&c_addr)],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                order_by: vec![],
                data_type: DataType::Utf8,
            },
            Expr::Aggregate {
                func: AggFunc::AnyValue,
                args: vec![col_ref(&c_comment)],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                order_by: vec![],
                data_type: DataType::Utf8,
            },
        ],
        default_groups: vec![],
        schema: Schema::new(vec![
            d_key.clone(),
            d_name.clone(),
            d_addr.clone(),
            d_comment.clone(),
        ]),
    };

    let joined_schema = orders.schema().merge(&unique_cust.schema());
    let joined = LogicalPlan::Join {
        left: Box::new(orders),
        right: Box::new(unique_cust),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&o_cust), col_ref(&d_key))], None),
        schema: joined_schema,
    };

    let out_key = bind("c_custkey", DataType::Int64, false);
    let out_name = bind("c_name", DataType::Utf8, false);
    let out_addr = bind("c_address", DataType::Utf8, true);
    let out_comment = bind("c_comment", DataType::Utf8, true);
    let out_rev = bind("revenue", DataType::Int64, false);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(joined),
        group_exprs: vec![
            col_ref(&d_key),
            col_ref(&d_name),
            col_ref(&d_addr),
            col_ref(&d_comment),
        ],
        grouping_sets: vec![],
        aggr_exprs: vec![sum(col_ref(&o_amt))],
        default_groups: vec![],
        schema: Schema::new(vec![out_key, out_name, out_addr, out_comment, out_rev]),
    };
    verify_plan(&agg, Phase::Bound).unwrap();

    let (rewritten, changed) = PruneGroupByKeys.optimize(agg).unwrap();
    assert!(changed, "PruneGroupByKeys must prune FD-determined columns");
    verify_plan(&rewritten, Phase::Bound).unwrap();

    let (groups, aggs) = find_first_aggregate(&rewritten).expect("aggregate preserved");
    assert_eq!(
        groups.len(),
        1,
        "only c_custkey should remain in GROUP BY: {groups:?}"
    );
    let any_value_count = aggs
        .iter()
        .filter(|e| {
            matches!(
                e,
                Expr::Aggregate {
                    func: AggFunc::AnyValue,
                    ..
                }
            )
        })
        .count();
    assert_eq!(any_value_count, 3, "three wide strings moved to ANY_VALUE");

    // Second pass must be idempotent.
    let (_, changed_again) = PruneGroupByKeys.optimize(rewritten).unwrap();
    assert!(!changed_again, "PruneGroupByKeys must be idempotent");
}

#[test]
fn fd_group_by_prunes_equivalent_join_key_and_respects_non_unique_guard() {
    let a_k = bind("a_k", DataType::Int64, false);
    let a_v = bind("a_v", DataType::Int64, false);
    let b_k = bind("b_k", DataType::Int64, false);
    let b_s = bind("b_s", DataType::Utf8, true);

    let left = LogicalPlan::TableScan(TableScanSpec::new(
        "a",
        Schema::new(vec![a_k.clone(), a_v.clone()]),
    ));
    let right = LogicalPlan::TableScan(TableScanSpec::new(
        "b",
        Schema::new(vec![b_k.clone(), b_s.clone()]),
    ));
    let joined = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&a_k), col_ref(&b_k))], None),
        schema: Schema::new(vec![a_k.clone(), a_v.clone(), b_k.clone(), b_s.clone()]),
    };

    // Equivalence `a_k = b_k` allows pruning `b_k`, while non-unique `b_s` MUST remain in GROUP BY.
    let agg = LogicalPlan::Aggregate {
        input: Box::new(joined),
        group_exprs: vec![col_ref(&a_k), col_ref(&b_k), col_ref(&b_s)],
        grouping_sets: vec![],
        aggr_exprs: vec![sum(col_ref(&a_v))],
        default_groups: vec![],
        schema: Schema::new(vec![
            bind("a_k", DataType::Int64, false),
            bind("b_k", DataType::Int64, false),
            bind("b_s", DataType::Utf8, true),
            bind("total", DataType::Int64, false),
        ]),
    };
    verify_plan(&agg, Phase::Bound).unwrap();

    let (rewritten, changed) = PruneGroupByKeys.optimize(agg).unwrap();
    assert!(changed, "equivalent key b_k should be pruned");
    verify_plan(&rewritten, Phase::Bound).unwrap();

    let (groups, aggs) = find_first_aggregate(&rewritten).expect("aggregate preserved");
    assert_eq!(groups.len(), 2, "a_k and non-unique b_s must remain");
    assert_eq!(
        aggs.iter()
            .filter(|e| matches!(
                e,
                Expr::Aggregate {
                    func: AggFunc::AnyValue,
                    ..
                }
            ))
            .count(),
        1
    );
}

#[test]
fn fd_group_by_does_not_prune_outer_join_with_extra_expression_equality() {
    // Regression guard: `LEFT JOIN unique_right ON l.k = r.k AND l.x + 1 = r.y` has
    // `lk.len() < on.len()` because `l.x + 1 = r.y` is an expression equality. Two left rows
    // with the same `l.k` can produce one matched row (`r.val = 'A'`) and one NULL-padded row
    // (`r.val = NULL`), so `l.k -> r.val` does NOT hold and `GROUP BY l.k, r.val` must stay intact.
    for join_type in [JoinType::Left, JoinType::Right] {
        let l_k = bind("l_k", DataType::Int64, false);
        let l_x = bind("l_x", DataType::Int64, false);
        let l_val = bind("l_val", DataType::Utf8, true);
        let r_k = bind("r_k", DataType::Int64, false);
        let r_y = bind("r_y", DataType::Int64, false);
        let r_val = bind("r_val", DataType::Utf8, true);

        let left_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "left_t",
            Schema::new(vec![l_k.clone(), l_x.clone(), l_val.clone()]),
        ));
        let right_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "right_t",
            Schema::new(vec![r_k.clone(), r_y.clone(), r_val.clone()]),
        ));

        let (left, right, cond_on, group_k, group_dep, join_schema) = if join_type == JoinType::Left
        {
            let uk = bind("u_rk", DataType::Int64, false);
            let uy = bind("u_ry", DataType::Int64, true);
            let uval = bind("u_rval", DataType::Utf8, true);
            let unique_right = LogicalPlan::Aggregate {
                input: Box::new(right_scan),
                group_exprs: vec![col_ref(&r_k)],
                grouping_sets: vec![],
                aggr_exprs: vec![
                    Expr::Aggregate {
                        func: AggFunc::Min,
                        args: vec![col_ref(&r_y)],
                        distinct: false,
                        ignore_nulls: false,
                        limit: None,
                        filter: None,
                        order_by: vec![],
                        data_type: DataType::Int64,
                    },
                    Expr::Aggregate {
                        func: AggFunc::AnyValue,
                        args: vec![col_ref(&r_val)],
                        distinct: false,
                        ignore_nulls: false,
                        limit: None,
                        filter: None,
                        order_by: vec![],
                        data_type: DataType::Utf8,
                    },
                ],
                default_groups: vec![],
                schema: Schema::new(vec![uk.clone(), uy.clone(), uval.clone()]),
            };
            let mut uk_null = uk.clone();
            uk_null.nullable = true;
            let on = vec![
                (col_ref(&l_k), col_ref(&uk)),
                (
                    binary(col_ref(&l_x), BinaryOp::Add, lit(1_i64)),
                    col_ref(&uy),
                ),
            ];
            let schema = Schema::new(vec![
                l_k.clone(),
                l_x.clone(),
                l_val.clone(),
                uk_null,
                uy,
                uval.clone(),
            ]);
            (left_scan, unique_right, on, l_k, uval, schema)
        } else {
            let uk = bind("u_lk", DataType::Int64, false);
            let ux = bind("u_lx", DataType::Int64, true);
            let uval = bind("u_lval", DataType::Utf8, true);
            let unique_left = LogicalPlan::Aggregate {
                input: Box::new(left_scan),
                group_exprs: vec![col_ref(&l_k)],
                grouping_sets: vec![],
                aggr_exprs: vec![
                    Expr::Aggregate {
                        func: AggFunc::Min,
                        args: vec![col_ref(&l_x)],
                        distinct: false,
                        ignore_nulls: false,
                        limit: None,
                        filter: None,
                        order_by: vec![],
                        data_type: DataType::Int64,
                    },
                    Expr::Aggregate {
                        func: AggFunc::AnyValue,
                        args: vec![col_ref(&l_val)],
                        distinct: false,
                        ignore_nulls: false,
                        limit: None,
                        filter: None,
                        order_by: vec![],
                        data_type: DataType::Utf8,
                    },
                ],
                default_groups: vec![],
                schema: Schema::new(vec![uk.clone(), ux.clone(), uval.clone()]),
            };
            let mut uk_null = uk.clone();
            uk_null.nullable = true;
            let on = vec![
                (col_ref(&uk), col_ref(&r_k)),
                (
                    col_ref(&ux),
                    binary(col_ref(&r_y), BinaryOp::Add, lit(1_i64)),
                ),
            ];
            let schema = Schema::new(vec![
                uk_null,
                ux,
                uval.clone(),
                r_k.clone(),
                r_y.clone(),
                r_val.clone(),
            ]);
            (unique_left, right_scan, on, r_k, uval, schema)
        };

        let joined = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: JoinKind::Regular(join_type),
            condition: join_condition(cond_on, None),
            schema: join_schema,
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(joined),
            group_exprs: vec![col_ref(&group_k), col_ref(&group_dep)],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: Schema::new(vec![
                bind("k", DataType::Int64, false),
                bind("dep", DataType::Utf8, true),
                bind("cnt", DataType::Int64, false),
            ]),
        };
        verify_plan(&agg, Phase::Bound).unwrap();
        let (out, changed) = PruneGroupByKeys.optimize(agg).unwrap();
        assert!(
            !changed,
            "{join_type:?} join with extra expression equality must NOT prune nullable-side key:\n{}",
            out.display_tree()
        );
    }
}

#[test]
fn limit_and_topn_pushdown_through_left_and_right_join_preserved_side() {
    let l_k = bind("l_k", DataType::Int64, false);
    let l_ts = bind("l_ts", DataType::Int64, false);
    let r_k = bind("r_k", DataType::Int64, false);
    let r_v = bind("r_v", DataType::Int64, true);

    let left_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "left_t",
        Schema::new(vec![l_k.clone(), l_ts.clone()]),
    ));
    let right_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "right_t",
        Schema::new(vec![r_k.clone(), r_v.clone()]),
    ));

    let mut r_k_null = r_k.clone();
    r_k_null.nullable = true;
    let mut l_k_null = l_k.clone();
    l_k_null.nullable = true;
    let mut l_ts_null = l_ts.clone();
    l_ts_null.nullable = true;

    // 1. Unordered LIMIT 5 OFFSET 3 pushes LIMIT 8 into LEFT JOIN preserved (left) side.
    let left_join = LogicalPlan::Join {
        left: Box::new(left_scan.clone()),
        right: Box::new(right_scan.clone()),
        kind: JoinKind::Regular(JoinType::Left),
        condition: join_condition(vec![(col_ref(&l_k), col_ref(&r_k))], None),
        schema: Schema::new(vec![
            l_k.clone(),
            l_ts.clone(),
            r_k_null.clone(),
            r_v.clone(),
        ]),
    };
    let lim = LogicalPlan::Limit {
        input: Box::new(left_join.clone()),
        skip: 3,
        fetch: Some(5),
    };
    let (pushed, changed) = LimitPushdown.optimize(lim).unwrap();
    assert!(
        changed,
        "unordered LIMIT must push into LEFT JOIN left side"
    );
    verify_plan(&pushed, Phase::Bound).unwrap();
    let LogicalPlan::Limit { input, .. } = &pushed else {
        panic!("expected outer Limit");
    };
    let LogicalPlan::Join { left, right, .. } = input.as_ref() else {
        panic!("expected Join");
    };
    assert!(
        matches!(
            left.as_ref(),
            LogicalPlan::Limit {
                skip: 0,
                fetch: Some(8),
                input,
            } if matches!(input.as_ref(), LogicalPlan::TableScan(spec) if spec.limit == Some(8))
        ),
        "expected left Limit(8) over TableScan limit=8, got:\n{}",
        left.display_tree()
    );
    assert!(
        matches!(right.as_ref(), LogicalPlan::TableScan(spec) if spec.limit.is_none()),
        "nullable right side must remain unbounded"
    );

    // 2. Fallible nullable side blocks unordered LIMIT pushdown.
    let fallible_right = LogicalPlan::Project {
        input: Box::new(right_scan.clone()),
        exprs: vec![
            col_ref(&r_k),
            binary(lit(1_i64), BinaryOp::Div, col_ref(&r_k)),
        ],
        schema: Schema::new(vec![
            bind("r_k", DataType::Int64, false),
            bind("r_div", DataType::Int64, true),
        ]),
    };
    let fk = fallible_right.schema().field(0).clone();
    let fallible_join = LogicalPlan::Join {
        left: Box::new(left_scan.clone()),
        right: Box::new(fallible_right),
        kind: JoinKind::Regular(JoinType::Left),
        condition: join_condition(vec![(col_ref(&l_k), col_ref(&fk))], None),
        schema: left_scan.schema().merge(&Schema::new(vec![
            fk.clone(),
            bind("r_div", DataType::Int64, true),
        ])),
    };
    let fallible_lim = LogicalPlan::Limit {
        input: Box::new(fallible_join.clone()),
        skip: 0,
        fetch: Some(5),
    };
    let (_, changed_fallible) = LimitPushdown.optimize(fallible_lim).unwrap();
    assert!(
        !changed_fallible,
        "fallible nullable side must block unordered LIMIT pushdown"
    );

    // 3. TopN(10) pushes into LEFT JOIN left side when right side is infallible + unique on join
    //    key and ORDER BY references only left columns.
    let u_rk = bind("u_rk", DataType::Int64, false);
    let u_rv = bind("u_rv", DataType::Int64, true);
    let unique_right = LogicalPlan::Aggregate {
        input: Box::new(right_scan.clone()),
        group_exprs: vec![col_ref(&r_k)],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Min,
            args: vec![col_ref(&r_v)],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![u_rk.clone(), u_rv.clone()]),
    };
    let mut u_rk_null = u_rk.clone();
    u_rk_null.nullable = true;
    let unique_left_join = LogicalPlan::Join {
        left: Box::new(left_scan.clone()),
        right: Box::new(unique_right),
        kind: JoinKind::Regular(JoinType::Left),
        condition: join_condition(vec![(col_ref(&l_k), col_ref(&u_rk))], None),
        schema: Schema::new(vec![l_k.clone(), l_ts.clone(), u_rk_null, u_rv.clone()]),
    };
    let topn = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(unique_left_join.clone()),
            exprs: vec![SortExpr::new(col_ref(&l_ts), false, false)],
        }),
        skip: 0,
        fetch: Some(10),
    };
    let (topn_pushed, topn_changed) = LimitPushdown.optimize(topn).unwrap();
    assert!(
        topn_changed,
        "TopN over unique nullable side must push into preserved left side"
    );
    verify_plan(&topn_pushed, Phase::Bound).unwrap();
    assert!(
        topn_pushed.display_tree().matches("Limit").count() >= 2,
        "expected pushed Limit inside left branch:\n{}",
        topn_pushed.display_tree()
    );
    // Idempotent on second run.
    let (_, topn_again) = LimitPushdown.optimize(topn_pushed).unwrap();
    assert!(!topn_again, "TopN pushdown must be idempotent");

    // 4. Non-unique infallible nullable side STILL pushes TopN into the preserved left side
    //    (keeping the outer Sort + Limit above the join so fan-out duplicates are truncated).
    let non_unique_topn = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(left_join),
            exprs: vec![SortExpr::new(col_ref(&l_ts), false, false)],
        }),
        skip: 3,
        fetch: Some(10),
    };
    let (non_unique_pushed, non_unique_changed) = LimitPushdown.optimize(non_unique_topn).unwrap();
    assert!(
        non_unique_changed,
        "non-unique infallible nullable side must push TopN into preserved left side"
    );
    verify_plan(&non_unique_pushed, Phase::Bound).unwrap();
    let LogicalPlan::Limit {
        input: outer_sort,
        skip: 3,
        fetch: Some(10),
    } = &non_unique_pushed
    else {
        panic!("expected outer Limit(skip=3, fetch=10) above Join");
    };
    let LogicalPlan::Sort {
        input: outer_join, ..
    } = outer_sort.as_ref()
    else {
        panic!("expected outer Sort above Join");
    };
    let LogicalPlan::Join {
        left: pushed_left,
        right: pushed_right,
        ..
    } = outer_join.as_ref()
    else {
        panic!("expected Join");
    };
    assert!(
        matches!(
            pushed_left.as_ref(),
            LogicalPlan::Limit {
                skip: 0,
                fetch: Some(13),
                input,
            } if matches!(input.as_ref(), LogicalPlan::Sort { .. })
        ),
        "expected pushed TopN(skip=0, fetch=13) on preserved left side, got:\n{}",
        pushed_left.display_tree()
    );
    assert!(
        matches!(pushed_right.as_ref(), LogicalPlan::TableScan(spec) if spec.limit.is_none()),
        "nullable right side must remain unbounded"
    );
    assert!(
        !LimitPushdown.optimize(non_unique_pushed).unwrap().1,
        "non-unique TopN pushdown must be idempotent"
    );

    // 4b. Fallible nullable side must NOT push TopN.
    let fallible_topn = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(fallible_join),
            exprs: vec![SortExpr::new(col_ref(&l_ts), false, false)],
        }),
        skip: 0,
        fetch: Some(10),
    };
    assert!(
        !LimitPushdown.optimize(fallible_topn).unwrap().1,
        "fallible nullable side must block TopN pushdown"
    );

    // 5. ORDER BY referencing nullable-side column must NOT push TopN.
    let nullable_order_topn = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(unique_left_join),
            exprs: vec![SortExpr::new(col_ref(&u_rv), true, false)],
        }),
        skip: 0,
        fetch: Some(10),
    };
    let (_, nullable_order_changed) = LimitPushdown.optimize(nullable_order_topn).unwrap();
    assert!(
        !nullable_order_changed,
        "ORDER BY on nullable column must block TopN pushdown"
    );

    // 6. Symmetric RIGHT JOIN: unordered LIMIT pushes into right side.
    let right_join = LogicalPlan::Join {
        left: Box::new(left_scan),
        right: Box::new(right_scan),
        kind: JoinKind::Regular(JoinType::Right),
        condition: join_condition(vec![(col_ref(&l_k), col_ref(&r_k))], None),
        schema: Schema::new(vec![l_k_null, l_ts_null, r_k, r_v]),
    };
    let r_lim = LogicalPlan::Limit {
        input: Box::new(right_join),
        skip: 0,
        fetch: Some(7),
    };
    let (r_pushed, r_changed) = LimitPushdown.optimize(r_lim).unwrap();
    assert!(
        r_changed,
        "unordered LIMIT must push into RIGHT JOIN right side"
    );
    let LogicalPlan::Limit { input, .. } = &r_pushed else {
        panic!("expected outer Limit");
    };
    let LogicalPlan::Join { right, .. } = input.as_ref() else {
        panic!("expected Join");
    };
    assert!(
        matches!(
            right.as_ref(),
            LogicalPlan::Limit {
                skip: 0,
                fetch: Some(7),
                input,
            } if matches!(input.as_ref(), LogicalPlan::TableScan(spec) if spec.limit == Some(7))
        ),
        "expected right Limit(7) over TableScan limit=7, got:\n{}",
        right.display_tree()
    );
}

#[test]
fn directed_inequality_propagates_across_filters_outer_and_asof_joins() {
    // 1. Inner join with enforcing `LogicalPlan::Filter(b.ts < DATE(20000))` and `a.ts <= b.ts` in
    //    join condition -> derives `a.ts < DATE(20000)` on TableScan(a).
    let a_id = bind("a_id", DataType::Int64, false);
    let a_ts = bind("a_ts", DataType::Date32, false);
    let b_id = bind("b_id", DataType::Int64, false);
    let b_ts = bind("b_ts", DataType::Date32, false);

    let a_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "a",
        Schema::new(vec![a_id.clone(), a_ts.clone()]),
    ));
    let b_scan_raw = LogicalPlan::TableScan(TableScanSpec::new(
        "b",
        Schema::new(vec![b_id.clone(), b_ts.clone()]),
    ));
    let b_filtered = LogicalPlan::Filter {
        input: Box::new(b_scan_raw.clone()),
        predicate: binary(
            col_ref(&b_ts),
            BinaryOp::Lt,
            lit(ScalarValue::Date32(20_000)),
        ),
    };

    let inner = LogicalPlan::Join {
        left: Box::new(a_scan.clone()),
        right: Box::new(b_filtered),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(
            vec![(col_ref(&a_id), col_ref(&b_id))],
            Some(binary(col_ref(&a_ts), BinaryOp::LtEq, col_ref(&b_ts))),
        ),
        schema: Schema::new(vec![a_id.clone(), a_ts.clone(), b_id.clone(), b_ts.clone()]),
    };

    let opt = Optimizer::new().optimize(inner).unwrap();
    let a_filters = scan_filters_for(&opt, "a");
    assert!(
        a_filters.iter().any(|f| {
            matches!(
                f,
                Expr::BinaryExpr {
                    op: BinaryOp::Lt,
                    right,
                    ..
                } if matches!(right.as_ref(), Expr::Literal(ScalarValue::Date32(20_000)))
            )
        }),
        "expected `a_ts < DATE(20000)` pushed to scan `a`, got filters={a_filters:?}\n{}",
        opt.display_tree()
    );

    // Negative guard: advisory-only `TableScan.filters` without an enforcing `LogicalPlan::Filter`
    // must NOT be treated as a row-level constraint to derive strong filters on the sibling table.
    let mut b_advisory_spec =
        TableScanSpec::new("b", Schema::new(vec![b_id.clone(), b_ts.clone()]));
    b_advisory_spec.filters.push(binary(
        col_ref(&b_ts),
        BinaryOp::Lt,
        lit(ScalarValue::Date32(20_000)),
    ));
    let advisory_inner = LogicalPlan::Join {
        left: Box::new(a_scan.clone()),
        right: Box::new(LogicalPlan::TableScan(b_advisory_spec)),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(
            vec![(col_ref(&a_id), col_ref(&b_id))],
            Some(binary(col_ref(&a_ts), BinaryOp::LtEq, col_ref(&b_ts))),
        ),
        schema: Schema::new(vec![a_id.clone(), a_ts.clone(), b_id.clone(), b_ts.clone()]),
    };
    let (_, advisory_changed) = EquivalencePropagation.optimize(advisory_inner).unwrap();
    assert!(
        !advisory_changed,
        "advisory TableScan.filters must not synthesize row-level filters on sibling table"
    );

    // 2. LEFT JOIN with enforcing `LogicalPlan::Filter(a.ts >= DATE(19000))` and `ON a.id = b.id
    //    AND a.ts <= b.ts` must derive `b.ts >= DATE(19000)` on right TableScan `b`.
    let a_filtered = LogicalPlan::Filter {
        input: Box::new(a_scan.clone()),
        predicate: binary(
            col_ref(&a_ts),
            BinaryOp::GtEq,
            lit(ScalarValue::Date32(19_000)),
        ),
    };
    let mut b_id_null = b_id.clone();
    b_id_null.nullable = true;
    let mut b_ts_null = b_ts.clone();
    b_ts_null.nullable = true;
    let left_join = LogicalPlan::Join {
        left: Box::new(a_filtered),
        right: Box::new(b_scan_raw.clone()),
        kind: JoinKind::Regular(JoinType::Left),
        condition: join_condition(
            vec![(col_ref(&a_id), col_ref(&b_id))],
            Some(binary(col_ref(&a_ts), BinaryOp::LtEq, col_ref(&b_ts))),
        ),
        schema: Schema::new(vec![
            a_id.clone(),
            a_ts.clone(),
            b_id_null.clone(),
            b_ts_null.clone(),
        ]),
    };
    let lj_opt = Optimizer::new().optimize(left_join).unwrap();
    let b_filters = scan_filters_for(&lj_opt, "b");
    assert!(
        b_filters.iter().any(|f| {
            matches!(
                f,
                Expr::BinaryExpr {
                    op: BinaryOp::GtEq,
                    right,
                    ..
                } if matches!(right.as_ref(), Expr::Literal(ScalarValue::Date32(19_000)))
            )
        }),
        "expected `b_ts >= DATE(19000)` pushed to right scan `b`, got filters={b_filters:?}\n{}",
        lj_opt.display_tree()
    );

    // 3. ASOF JOIN (`a.ts >= b.ts`) with enforcing `LogicalPlan::Filter(a.ts < DATE(20000))`
    //    derives `b.ts < DATE(20000)`.
    let a_upper = LogicalPlan::Filter {
        input: Box::new(a_scan),
        predicate: binary(
            col_ref(&a_ts),
            BinaryOp::Lt,
            lit(ScalarValue::Date32(20_000)),
        ),
    };
    let asof = LogicalPlan::Join {
        left: Box::new(a_upper),
        right: Box::new(b_scan_raw),
        kind: JoinKind::Asof(Box::new(AsofJoinSpec {
            join_type: AsofJoinType::Left,
            left_time: col_ref(&a_ts),
            right_time: col_ref(&b_ts),
            match_op: AsofMatchOp::GtEq,
        })),
        condition: join_condition(vec![(col_ref(&a_id), col_ref(&b_id))], None),
        schema: Schema::new(vec![a_id, a_ts, b_id_null, b_ts_null]),
    };
    let asof_opt = Optimizer::new().optimize(asof).unwrap();
    let asof_b_filters = scan_filters_for(&asof_opt, "b");
    assert!(
        asof_b_filters.iter().any(|f| {
            matches!(
                f,
                Expr::BinaryExpr {
                    op: BinaryOp::Lt,
                    right,
                    ..
                } if matches!(right.as_ref(), Expr::Literal(ScalarValue::Date32(20_000)))
            )
        }),
        "expected `b_ts < DATE(20000)` pushed through ASOF join, got filters={asof_b_filters:?}\n{}",
        asof_opt.display_tree()
    );

    // 4. InList + directed inequality: `a <= b AND b IN (10, 50, 100)` => `a <= 100`.
    let x = bind("x", DataType::Int64, false);
    let y = bind("y", DataType::Int64, false);
    let xy_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "xy",
        Schema::new(vec![x.clone(), y.clone()]),
    ));
    let pred = binary(
        binary(col_ref(&x), BinaryOp::LtEq, col_ref(&y)),
        BinaryOp::And,
        Expr::InList {
            expr: Box::new(col_ref(&y)),
            list: vec![lit(10_i64), lit(50_i64), lit(100_i64)],
            negated: false,
        },
    );
    let filtered = LogicalPlan::Filter {
        input: Box::new(xy_scan),
        predicate: pred,
    };
    let (in_out, in_changed) = EquivalencePropagation.optimize(filtered).unwrap();
    assert!(in_changed, "InList upper bound should propagate via x <= y");
    assert!(
        in_out.display_tree().contains("<= 100"),
        "expected `x <= 100` in:\n{}",
        in_out.display_tree()
    );
}

struct RichStats {
    rows: u64,
    cols: HashMap<&'static str, ColumnStatistics>,
}

impl StatisticsProvider for RichStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        (table == "t").then_some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: self.rows,
                source: Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        (table == "t")
            .then(|| self.cols.get(column).cloned())
            .flatten()
    }
}

#[test]
fn cardinality_four_fixes_backoff_cardenas_date_trunc_and_prefix_like() {
    // 1. Multi-column conjunctive correlation backoff (no naive independent product).
    let a = bind("a", DataType::Int64, false);
    let b = bind("b", DataType::Int64, false);
    let c = bind("c", DataType::Int64, false);
    let conj3 = binary(
        binary(
            binary(col_ref(&a), BinaryOp::Eq, lit(1_i64)),
            BinaryOp::And,
            binary(col_ref(&b), BinaryOp::Eq, lit(2_i64)),
        ),
        BinaryOp::And,
        binary(col_ref(&c), BinaryOp::Eq, lit(3_i64)),
    );
    let sel3 = estimate_predicate_selectivity(&conj3);
    assert!(
        sel3 > 0.05_f64.powi(3) * 10.0 && sel3 < 0.05,
        "3-predicate conjunction should apply exponential backoff: sel3={sel3}"
    );

    // 2. Cardenas/Yao NDV decay after range filter + stacked filter keeps stats.
    let d_col = bind("d", DataType::Int64, false);
    let schema = Schema::new(vec![d_col.clone()]);
    let stats = RichStats {
        rows: 1_000_000,
        cols: HashMap::from([(
            "d",
            ColumnStatistics {
                min_value: Some(ScalarValue::Int64(1)),
                max_value: Some(ScalarValue::Int64(1_000)),
                null_count: Some(0),
                nan_count: None,
                distinct_count: Some(Estimate::Exact {
                    value: 1_000,
                    source: Provenance::Catalog,
                }),
            },
        )]),
    };
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let range_filtered = LogicalPlan::Filter {
        input: Box::new(scan.clone()),
        predicate: binary(
            binary(col_ref(&d_col), BinaryOp::GtEq, lit(1_i64)),
            BinaryOp::And,
            binary(col_ref(&d_col), BinaryOp::LtEq, lit(100_i64)),
        ),
    };
    let decayed_ndv =
        key_ndv_expr_with_ctes(&range_filtered, &col_ref(&d_col), &stats, &HashMap::new())
            .expect("range-filtered column must retain Cardenas/Yao decayed NDV");
    assert!(
        (80..=120).contains(&decayed_ndv),
        "expected ~100 decayed NDV for 10% range of 1000 distinct values, got {decayed_ndv}"
    );
    // Stacked filter above range_filtered still resolves ColumnStatistics instead of returning
    // None.
    let stacked_sel = resolved_filter_selectivity(
        &range_filtered,
        &[binary(col_ref(&d_col), BinaryOp::LtEq, lit(50_i64))],
        &stats,
        &HashMap::new(),
    );
    assert!(
        stacked_sel.is_some(),
        "stacked filter on already-filtered column must still use decayed column stats"
    );

    // 3. Single-column deterministic expression (`DATE_TRUNC` / arithmetic) preserves parent NDV
    //    upper bound in GROUP BY instead of falling back to `0.35 * rows`.
    let dt_field = bind("order_date", DataType::Date32, false);
    let dt_stats = RichStats {
        rows: 1_000_000,
        cols: HashMap::from([(
            "order_date",
            ColumnStatistics {
                min_value: Some(ScalarValue::Date32(10_000)),
                max_value: Some(ScalarValue::Date32(12_400)),
                null_count: Some(0),
                nan_count: None,
                distinct_count: Some(Estimate::Exact {
                    value: 2_400,
                    source: Provenance::Catalog,
                }),
            },
        )]),
    };
    let dt_scan =
        LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(vec![dt_field.clone()])));
    let month_expr = Expr::ScalarFunction {
        func: ScalarFunc::DateTrunc,
        args: vec![lit("month"), col_ref(&dt_field)],
        data_type: DataType::Date32,
    };
    let agg_direct = LogicalPlan::Aggregate {
        input: Box::new(dt_scan.clone()),
        group_exprs: vec![month_expr.clone()],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![bind("m", DataType::Date32, false)]),
    };
    let est_direct = estimate_cardinality(&agg_direct, Some(&dt_stats)).est_rows;
    assert!(
        est_direct <= 2_400.0,
        "GROUP BY DATE_TRUNC must be bounded by parent NDV (2400), not 350000: got {est_direct}"
    );

    // Also works when DATE_TRUNC is projected in a child Project before GROUP BY.
    let m_proj_field = bind("m", DataType::Date32, false);
    let proj = LogicalPlan::Project {
        input: Box::new(dt_scan),
        exprs: vec![month_expr],
        schema: Schema::new(vec![m_proj_field.clone()]),
    };
    let agg_proj = LogicalPlan::Aggregate {
        input: Box::new(proj),
        group_exprs: vec![col_ref(&m_proj_field)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![bind("m_out", DataType::Date32, false)]),
    };
    let est_proj = estimate_cardinality(&agg_proj, Some(&dt_stats)).est_rows;
    assert!(
        est_proj <= 2_400.0,
        "projected DATE_TRUNC GROUP BY must be bounded by parent NDV (2400): got {est_proj}"
    );

    // 4. Prefix LIKE selectivity is strictly tighter than unanchored contains and monotonic.
    let like = |pat: &str| Expr::ScalarFunction {
        func: ScalarFunc::Like,
        args: vec![col_ref(&a), lit(pat)],
        data_type: DataType::Boolean,
    };
    let s_exact = estimate_predicate_selectivity(&like("abc"));
    let s_promo = estimate_predicate_selectivity(&like("PROMO%"));
    let s_abc = estimate_predicate_selectivity(&like("abc%"));
    let s_a = estimate_predicate_selectivity(&like("a%"));
    let s_contains = estimate_predicate_selectivity(&like("%abc%"));
    let s_all = estimate_predicate_selectivity(&like("%"));
    assert!(
        s_exact < s_promo
            && s_promo < s_abc
            && s_abc < s_a
            && s_a < s_contains
            && s_contains < s_all
    );
}
