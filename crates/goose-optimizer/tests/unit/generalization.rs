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

use goose_ir::*;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::*;
use goose_optimizer::test_utils::bindings;
use goose_optimizer::test_utils::count_nodes;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::project_named;
use goose_optimizer::test_utils::scan;

#[test]
fn id_substitution_is_simultaneous_and_local_to_the_query() {
    let field = Field::new("x", DataType::Int64, false).with_id(ColumnId(1));
    let x = col_ref(&field);
    let y = col_with_id(ColumnId(2), Some("t".into()), "y", DataType::Int64);
    let null = lit(ScalarValue::Null(DataType::Int64));
    let map = [
        (ColumnId(1), y.clone()),
        (ColumnId(2), null.clone()),
        (ColumnId::UNBOUND, null.clone()),
    ]
    .into();
    let membership = |operand: Expr| Expr::InSubquery {
        expr: Box::new(operand),
        comparison: BinaryOp::Eq,
        subquery: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::empty(Schema::new(vec![field.clone()]))),
            predicate: x.clone().gt(lit(0_i64)),
        }),
        negated: false,
    };
    for nullable in [false, true] {
        let outer = Expr::OuterColumn {
            id: ColumnId(1),
            qualifier: None,
            name: "x".into(),
            data_type: DataType::Int64,
            nullable,
            depth: 1,
        };
        let input = membership(x.clone()).and(y.clone().eq(outer.clone()));
        let expected = membership(y.clone()).and(null.clone().eq(outer));
        let actual = bindings::substitute_by_id(input, &map);
        assert!(bindings::same_physical_expr(&actual, &expected));
    }
    for unmapped in [
        col("x"),
        col_with_id(ColumnId(3), None, "x", DataType::Int64),
    ] {
        let actual = bindings::substitute_by_id(unmapped.clone(), &map);
        assert!(bindings::same_physical_expr(&actual, &unmapped));
    }
}

fn scalar(p: LogicalPlan, name: &str) -> LogicalPlan {
    let agg = count_star();
    let schema = Schema::new(vec![
        agg.to_field(&p.schema()).unwrap().with_id(next_column_id()),
    ]);
    let agg_ref = col_ref(schema.field(0));
    project_named(
        LogicalPlan::Aggregate {
            input: Box::new(p),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: vec![agg],
            default_groups: vec![],
            schema,
        },
        vec![(agg_ref, name)],
    )
}
#[test]
fn existential_inequalities_preserve_composite_domains_and_observable_pairs() {
    let input = filter(scan("sales", &["k", "n", "v"]), is_not_null(col("v")));
    let side = |prefix: &str| {
        project_named(
            input.clone(),
            ["k", "n", "v"]
                .iter()
                .map(|n| (col(*n), format!("{prefix}{n}")))
                .collect(),
        )
    };
    for op in [BinaryOp::Lt, BinaryOp::Gt, BinaryOp::NotEq] {
        let pairs = join(
            side("l"),
            side("r"),
            JoinType::Inner,
            vec![(col("lk"), col("rk")), (col("ln"), col("rn"))],
            Some(binary(col("lv"), op, col("rv")).and(col("rn").gt(lit(1i64)))),
        );
        let distinct = LogicalPlan::distinct;
        let rule = ExistentialSelfJoin;
        let (keys, changed) = rule
            .optimize(distinct(project(pairs.clone(), vec![col("rk"), col("ln")])))
            .unwrap();
        assert!(changed);
        assert_eq!(
            count_nodes(&keys, |n| matches!(n, LogicalPlan::Join { .. })),
            0
        );
        for expr in [
            is_not_null(col("lk")),
            is_not_null(col("ln")),
            col("ln").gt(lit(1i64)),
        ] {
            let expected = expr.to_string();
            assert!(keys.any_expr(&mut |e| e.to_string() == expected));
        }
        let (direct, changed) = rule.optimize(distinct(pairs.clone())).unwrap();
        assert!(changed && matches!(direct, LogicalPlan::Join { .. }));
        assert_eq!(count_nodes(&direct, LogicalPlan::is_distinct_aggregate), 2);
        let membership = join(
            scan("probes", &["p"]),
            pairs.clone(),
            JoinType::LeftSemi,
            vec![(col("p"), col("rn"))],
            None,
        );
        let (rewritten, changed) = rule.optimize(membership).unwrap();
        assert!(changed);
        assert_eq!(
            count_nodes(&rewritten, |n| matches!(n, LogicalPlan::Aggregate { .. })),
            1
        );
        assert!(!rule.optimize(pairs).unwrap().1);
    }
}
#[test]
fn aggregate_fusion_collects_bushy_joined_sources_across_other_leaves() {
    let source = join(
        scan("facts", &["f"]),
        scan("dimensions", &["d"]),
        JoinType::Inner,
        vec![(col("f"), col("d"))],
        None,
    );
    let a = scalar(
        filter(source.clone(), unary(UnaryOp::Not, col("f").lt(lit(7i64)))),
        "a",
    );
    let b = scalar(filter(source, col("d").lt(lit(3i64))), "b");
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let tree = cross(
        cross(a, scan("middle", &["z"])),
        cross(scan("more", &["w"]), b),
    );
    let original = tree.schema();
    let (result, changed) = MergeSameTableAggregates.optimize(tree).unwrap();
    assert!(changed);
    assert_eq!(original, result.schema());
    assert_eq!(
        count_nodes(
            &result,
            |p| matches!(p,LogicalPlan::TableScan(s) if s.table_name=="facts")
        ),
        1
    );
    assert_eq!(
        count_nodes(&result, |p| matches!(p, LogicalPlan::Aggregate { .. })),
        1
    );
}
#[test]
fn aggregate_fusion_factors_common_conjuncts_and_preserves_partial_overlap() {
    let source = join(
        scan("facts", &["f", "s"]),
        scan("dimensions", &["d", "h"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let shared_join = col("f").eq(col("d"));
    let partial_flag = col("s").eq(lit(1i64));
    let a = scalar(
        filter(
            source.clone(),
            shared_join
                .clone()
                .and(partial_flag.clone())
                .and(col("h").eq(lit(8i64))),
        ),
        "a",
    );
    let b = scalar(
        filter(
            source.clone(),
            shared_join
                .clone()
                .and(partial_flag)
                .and(col("h").eq(lit(9i64))),
        ),
        "b",
    );
    let c = scalar(
        filter(source, shared_join.clone().and(col("h").eq(lit(10i64)))),
        "c",
    );
    let cross = |l, r| join(l, r, JoinType::Cross, vec![], None);
    let tree = cross(cross(a, b), c);
    let (result, changed) = MergeSameTableAggregates.optimize(tree).unwrap();
    assert!(changed);
    assert_eq!(
        count_nodes(
            &result,
            |p| matches!(p, LogicalPlan::TableScan(s) if s.table_name == "facts")
        ),
        1
    );
    // Find the outer Filter above the fused CrossJoin source: it must contain the shared join
    // equality at top level (not buried in an OR), and must NOT lift `s = 1` (absent from branch
    // c).
    let mut filter_preds = Vec::new();
    let _ = goose_ir::transform_plan_down_infallible(result.clone(), &mut |p| {
        if let LogicalPlan::Filter { predicate, .. } = &p {
            filter_preds.push(predicate.clone());
        }
        goose_ir::Transformed::no(p)
    });
    assert_eq!(filter_preds.len(), 1);
    let top_conjuncts = goose_ir::split_conjunction_ref(&filter_preds[0]);
    let partial_flag_str = format!("{}", col("s").eq(lit(1i64)));
    assert_eq!(
        top_conjuncts.len(),
        2,
        "expected [shared_join, OR(residuals)]: {top_conjuncts:?}"
    );
    assert!(
        top_conjuncts
            .iter()
            .any(|e| format!("{e}") == format!("{shared_join}")),
        "expected shared join equality at top level: {top_conjuncts:?}"
    );
    assert!(
        !top_conjuncts
            .iter()
            .any(|e| format!("{e}") == partial_flag_str),
        "partial-overlap conjunct `s = 1` must stay inside branch residuals: {top_conjuncts:?}"
    );
    assert!(
        top_conjuncts.iter().any(|e| matches!(
            e,
            Expr::BinaryExpr {
                op: goose_ir::BinaryOp::Or,
                ..
            }
        )),
        "expected disjunction of branch residuals at top level: {top_conjuncts:?}"
    );

    // Full optimizer pass: constant-foldable arithmetic (4 + 2) in a shared predicate must fold
    // before MergeSameTableAggregates so the 2 branches fuse into 1 scan + 1 HashJoin.
    let arith_pred = |hour: i64| {
        col("f")
            .eq(col("d"))
            .and(col("s").lte(lit(4i64) + lit(2i64)))
            .and(col("h").eq(lit(hour)))
    };
    let s2 = join(
        scan("facts", &["f", "s"]),
        scan("dimensions", &["d", "h"]),
        JoinType::Cross,
        vec![],
        None,
    );
    let tree2 = cross(
        scalar(filter(s2.clone(), arith_pred(8)), "x"),
        scalar(filter(s2, arith_pred(9)), "y"),
    );
    let optimized = goose_optimizer::Optimizer::new().optimize(tree2).unwrap();
    assert_eq!(
        count_nodes(
            &optimized,
            |p| matches!(p, LogicalPlan::TableScan(s) if s.table_name == "facts")
        ),
        1,
        "constant-folded predicate should unlock aggregate fusion:\n{}",
        optimized.display_tree()
    );
    assert_eq!(
        count_nodes(&optimized, |p| matches!(
            p,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                left,
                right,
                condition,
                ..
            } if !goose_optimizer::test_utils::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left.schema_ref(),
                &right.schema_ref(),
            )
            .0
            .is_empty()
        )),
        1,
        "factored join equality should convert CrossJoin to Inner HashJoin:\n{}",
        optimized.display_tree()
    );
}
#[test]
fn shared_windows_and_sets_bind_self_join_columns_by_position() {
    let id = |side: &str| col(format!("{side}.id"));
    let make = |l: &str, r: &str, wrong: bool| {
        let base = scan("items", &["id"]);
        let a = project_named(base.clone(), vec![(col("id"), format!("{l}.id"))]);
        let b = project_named(base, vec![(col("id"), format!("{r}.id"))]);
        let inner = join(
            a,
            b,
            JoinType::Inner,
            vec![(id(l), id(r))],
            Some(id(if wrong { r } else { l }).gt(lit(0i64))),
        );
        let projection = project_named(inner, vec![(id(l), "k")]);
        let win = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(
                col_ref(projection.schema_ref().field(0)),
                true,
                false,
            )],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let mut schema = WindowExpr::stage_schema(
            std::slice::from_ref(&win),
            &["rank"],
            None,
            &projection.schema(),
        )
        .unwrap();
        schema.fields[1].id = next_column_id();
        let w = LogicalPlan::Window {
            input: Box::new(projection),
            window_exprs: vec![win],
            schema,
            partition_limit: None,
        };
        let w_k = col_ref(w.schema_ref().field(0));
        let w_rank = col_ref(w.schema_ref().field(1));
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("rank", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
        ])
        .with_global_ids();
        let expanded = LogicalPlan::Aggregate {
            input: Box::new(w),
            group_exprs: vec![w_k, w_rank],
            grouping_sets: vec![
                goose_ir::GroupingSet {
                    id: 0,
                    keys: vec![0],
                },
                goose_ir::GroupingSet {
                    id: 1,
                    keys: vec![1],
                },
            ],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: schema.clone(),
        };
        LogicalPlan::distinct(LogicalPlan::Union {
            inputs: vec![expanded.clone(), expanded],
            schema,
        })
    };
    let a = make("a", "b", false);
    let b = make("x", "y", false);
    let opposite = make("a", "b", true);
    assert_eq!(bindings::canonical(&a), bindings::canonical(&b));
    assert_ne!(bindings::canonical(&a), bindings::canonical(&opposite));
    let schema = a.schema();
    let (m, changed) = CommonSubplans::new()
        .optimize(LogicalPlan::Union {
            inputs: vec![a, b],
            schema,
        })
        .unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, body } = &m else {
        panic!("with_ctes")
    };
    assert_eq!(ctes.len(), 1);
    let LogicalPlan::Union { inputs, .. } = body.as_ref() else {
        panic!("union")
    };
    assert!(
        matches!((&inputs[0],&inputs[1]),(LogicalPlan::CteRef{id:a,..},LogicalPlan::CteRef{id:b,..}) if *a == *b && *a == ctes[0].id)
    );
    assert!(bindings::slot(&col("id"), &scan("x", &["a.id", "b.id"]).schema()).is_none());
}
#[test]
fn anti_moves_through_computed_projection_to_owning_input_and_stabilizes() {
    let inner = join(
        scan("a", &["a"]),
        scan("d", &["d"]),
        JoinType::Inner,
        vec![(col("a"), col("d"))],
        None,
    );
    let p = project_named(
        inner,
        vec![(col("a"), "k"), (col("d").gt(lit(1i64)), "flag")],
    );
    let tree = join(
        p,
        scan("b", &["b"]),
        JoinType::LeftAnti,
        vec![(col("k"), col("b"))],
        None,
    );
    let rule = JoinReductions;
    let (out, changed) = rule.optimize(tree).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &out else {
        panic!("project")
    };
    assert!(
        matches!(input.as_ref(),LogicalPlan::Join{left,..} if matches!(left.as_ref(),LogicalPlan::Join{kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),..}))
    );
    assert_eq!(rule.optimize(out.clone()).unwrap(), (out, false));
}
#[test]
fn right_outer_equivalence_propagates_only_from_preserved_side() {
    let l = filter(scan("a", &["a"]), col("a").gt(lit(9i64)));
    let r = filter(scan("b", &["b"]), col("b").lt(lit(100i64)));
    let tree = join(
        l.clone(),
        r,
        JoinType::Right,
        vec![(col("a"), col("b"))],
        None,
    );
    let (out, changed) = EquivalencePropagation.optimize(tree).unwrap();
    assert!(changed);
    let LogicalPlan::Join { left, right, .. } = &out else {
        panic!("join")
    };
    assert!(left.any_expr(&mut |e| e.to_string() == "(a <= 99)"));
    assert!(!right.any_expr(&mut |e| e.to_string() == "(b > 9)"));

    // A weaker bound (`b > 5` -> `a >= 6`) propagates onto unfiltered `a`, but is skipped when
    // `a > 9` already proves it; bare `b IS NOT NULL` is not sprayed onto equi-join inputs.
    let r_gt5 = filter(scan("b", &["b"]), col("b").gt(lit(5i64)));
    let (out_unfiltered, changed_unfiltered) = EquivalencePropagation
        .optimize(join(
            scan("a", &["a"]),
            r_gt5.clone(),
            JoinType::Right,
            vec![(col("a"), col("b"))],
            None,
        ))
        .unwrap();
    assert!(changed_unfiltered);
    let LogicalPlan::Join { left, .. } = &out_unfiltered else {
        panic!("join")
    };
    assert!(left.any_expr(&mut |e| e.to_string() == "(a >= 6)"));

    let (_, changed_redundant) = EquivalencePropagation
        .optimize(join(
            l.clone(),
            r_gt5,
            JoinType::Right,
            vec![(col("a"), col("b"))],
            None,
        ))
        .unwrap();
    assert!(!changed_redundant);

    let r_nn = filter(scan("b", &["b"]), is_not_null(col("b")));
    let (_, changed_nn) = EquivalencePropagation
        .optimize(join(
            scan("a", &["a"]),
            r_nn,
            JoinType::Right,
            vec![(col("a"), col("b"))],
            None,
        ))
        .unwrap();
    assert!(!changed_nn);
}
#[test]
fn shared_cte_filters_translate_alias_project_and_stacked_restrictions() {
    let cte_plan = scan("t", &["v"]);
    let cte_ref = LogicalPlan::CteRef {
        id: 7,
        schema: cte_plan.schema().with_qualifier("q"),
    };
    let consumer = |n| {
        let p = project_named(cte_ref.clone(), vec![(qualified_col("q", "v"), "renamed")]);
        filter(
            filter(p, col("renamed").lt(lit(9i64))),
            unary(UnaryOp::Not, col("renamed").eq(lit(n))),
        )
    };
    let a = consumer(1i64);
    let schema = a.schema();
    let root = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 7,
            plan: cte_plan,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![a, consumer(2i64)],
            schema,
        }),
    };
    let (next, changed) = PredicatePushdown.optimize(root).unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, .. } = &next else {
        panic!("with_ctes")
    };
    assert_eq!(ctes.len(), 1);
    fn scan_pred(p: &LogicalPlan) -> bool {
        match p {
            LogicalPlan::TableScan(s) => {
                s.filters.iter().any(|p| p.to_string() == "(v < 9)")
                    && s.filters
                        .iter()
                        .any(|p| p.to_string().contains("NOT") && p.to_string().contains("v"))
            }
            _ => p.children().into_iter().any(scan_pred),
        }
    }
    assert!(scan_pred(&ctes[0].plan), "{}", ctes[0].plan);
}
#[test]
fn bounded_multiwindow_accepts_rank_aliases_and_rejects_future_frames() {
    let base = scan("t", &["k"]);
    let w = WindowExpr {
        func: WindowFunc::Max,
        args: vec![col("k")],
        partition_by: vec![],
        order_by: vec![SortExpr::new(col("k"), true, true)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    for (func, future, expected) in [
        (WindowFunc::Max, false, true),
        (WindowFunc::Max, true, false),
        (WindowFunc::Sum, false, false),
    ] {
        let mut aggregate = WindowExpr { func, ..w.clone() };
        if future {
            aggregate.frame = Some(WindowFrame::Rows {
                start: FrameBound::CurrentRow,
                end: FrameBound::Following(1),
            });
        }
        let windows = vec![
            aggregate,
            WindowExpr {
                func: WindowFunc::DenseRank,
                args: vec![],
                ..w.clone()
            },
        ];
        let schema = WindowExpr::stage_schema(&windows, &["s", "r"], None, &base.schema()).unwrap();
        let window = goose_ir::test_support::bind_test_plan(LogicalPlan::Window {
            input: Box::new(base.clone()),
            window_exprs: windows,
            partition_limit: None,
            schema,
        });
        let p = project_named(window, vec![(col("r"), "alias"), (col("s"), "s")]);
        for predicate in [
            Expr::Between {
                expr: Box::new(col("alias")),
                low: Box::new(lit(1i64)),
                high: Box::new(lit(3i64)),
                negated: false,
            },
            Expr::InList {
                expr: Box::new(col("alias")),
                list: vec![lit(3i64), lit(1i64)],
                negated: false,
            },
        ] {
            let (out, changed) = WindowTopNPushdown
                .optimize(filter(p.clone(), predicate))
                .unwrap();
            assert_eq!(changed, expected);
            assert_eq!(
                count_nodes(&out, |p| matches!(
                    p,
                    LogicalPlan::Window {
                        partition_limit: Some(3),
                        ..
                    }
                )),
                usize::from(expected)
            );
        }
    }
}

#[test]
fn deterministic_truncation_can_be_shared_without_merging_tied_payloads() {
    let base = scan("history", &["day", "value"]);
    let base_schema = base.schema();
    let top = |names: &[&str]| LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(base.clone()),
            exprs: names
                .iter()
                .map(|n| SortExpr::new(col_ref(base_schema.field_by_name(n).unwrap()), true, false))
                .collect(),
        }),
        skip: 0,
        fetch: Some(2),
    };
    assert!(bindings::canonical(&top(&["day"])).is_none());
    assert!(bindings::canonical(&top(&["day", "value"])).is_some());
}

#[test]
fn sparse_unfiltered_anti_build_allows_the_selective_inner_join_first() {
    let rows = |name: &str, n: i64| LogicalPlan::Values {
        schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
        rows: (0..n).map(|i| vec![ScalarValue::Int64(i)]).collect(),
    };
    let member = join(
        rows("probe", 128),
        rows("excluded", 8),
        JoinType::LeftAnti,
        vec![(col("probe"), col("excluded"))],
        None,
    );
    let tree = join(
        member,
        rows("allowed", 3),
        JoinType::Inner,
        vec![(col("probe"), col("allowed"))],
        None,
    );
    let rule = JoinReductions;
    let (next, changed) = rule
        .optimize(goose_ir::test_support::bind_test_plan(tree))
        .unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &next else {
        panic!("restore original output")
    };
    assert!(
        matches!(input.as_ref(),LogicalPlan::Join{left,kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),..} if matches!(left.as_ref(),LogicalPlan::Join{kind: goose_ir::JoinKind::Regular(JoinType::Inner),..}))
    );
    assert_eq!(rule.optimize(next.clone()).unwrap(), (next, false));
}

#[test]
fn speculative_masks_only_evaluate_total_arithmetic() {
    let schema = Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
        Field::new("d", DataType::Decimal(12, 2), true),
    ]);
    for (name, expected) in [("i", false), ("f", true), ("d", true)] {
        let addition = binary(col(name), BinaryOp::Add, col(name));
        assert_eq!(bindings::total(&addition, &schema), expected);
    }
    assert!(bindings::total(
        &goose_ir::cast(col("i"), DataType::Int64),
        &schema
    ));
    assert!(!bindings::total(
        &goose_ir::cast(col("i"), DataType::Int8),
        &schema
    ));
    let outer = Expr::OuterColumn {
        id: goose_ir::ColumnId(1),
        qualifier: None,
        name: "i".into(),
        data_type: DataType::Int64,
        nullable: true,
        depth: 1,
    };
    let correlated = binary(
        outer,
        BinaryOp::Eq,
        Expr::Literal(ScalarValue::Null(DataType::Null)),
    );
    assert!(correlated.is_infallible());
    assert!(!bindings::total(&correlated, &schema));
    let narrowed = Expr::BinaryExpr {
        left: Box::new(col("d")),
        op: BinaryOp::Mul,
        right: Box::new(col("d")),
        data_type: DataType::Decimal(6, 1),
    };
    assert!(!bindings::total(&narrowed, &schema));
    assert!(!bindings::total(
        &binary(col("f"), BinaryOp::Div, col("f")),
        &schema
    ));
}

#[test]
fn inner_below_left_preserves_fields_and_rebinds_only_preserved_columns() {
    let a = scan("a", &["a.k", "a.v"]);
    let b = scan("b", &["b.k"]);
    let c = scan("c", &["c.k"]);
    let ab = join(
        a,
        b,
        JoinType::Left,
        vec![(col("a.k"), col("b.k"))],
        Some(col("a.v").gt(col("b.k"))),
    );
    let make = |key, filter| {
        join(
            ab.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(key, col("c.k"))],
            filter,
        )
    };
    let orig = make(col("a.k"), Some(col("a.v").lt(col("c.k"))));
    let out = goose_optimizer::test_utils::outer::rewrite(orig.clone());
    assert!(out.transformed);
    assert_eq!(out.data.schema(), orig.schema());
    let LogicalPlan::Project { input, exprs, .. } = &out.data else {
        panic!()
    };
    assert_eq!(
        exprs.iter().map(ToString::to_string).collect::<Vec<_>>(),
        vec!["a.k", "a.v", "b.k", "c.k"]
    );
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        left,
        right,
        condition,
        ..
    } = input.as_ref()
    else {
        panic!()
    };
    let (_, filter) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    assert_eq!(
        filter.as_ref().map(ToString::to_string),
        Some("(a.v > b.k)".into())
    );
    assert!(matches!(
        left.as_ref(),
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            left: il,
            right: ir,
            condition: ic,
            ..
        } if {
            let (on, _) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
                ic.as_ref(),
                &il.schema_ref(),
                &ir.schema_ref(),
            );
            on.len() == 1 && on[0].0.to_string() == "a.k" && on[0].1.to_string() == "c.k"
        }
    ));
    // Strengthening may independently make a null-rejecting join inner. Neither
    // the B-dependent key nor residual can be pushed through the outer join.
    for plan in [
        make(col("b.k"), None),
        make(col("a.k"), Some(col("b.k").gt(lit(0i64)))),
    ] {
        assert!(!matches!(
            goose_optimizer::test_utils::outer::rewrite(plan).data,
            LogicalPlan::Project { .. }
        ));
    }
}

#[test]
fn variant_equality_propagates_filters_and_preserves_projected_columns() {
    let table = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![
                Field::new(name, DataType::Variant, false).with_id(goose_ir::next_column_id()),
            ]),
        ))
    };
    let one = lit(ScalarValue::Variant(VariantValue::decimal128(10, 1)));
    let input = join(
        filter(table("a"), col("a").eq(one.clone())),
        table("b"),
        JoinType::Inner,
        vec![(col("a"), col("b"))],
        None,
    );
    let (out, _) = EquivalencePropagation
        .optimize(project(input, vec![col("a"), col("b")]))
        .unwrap();
    let LogicalPlan::Project { input, exprs, .. } = &out else {
        panic!("expected projection")
    };
    assert!(exprs.iter().all(|e| matches!(e, Expr::Column { .. })));
    assert!(input.any_expr(&mut |e| matches!(e, Expr::BinaryExpr { left, op: BinaryOp::Eq, right, .. } if matches!(&**left, Expr::Column { name, .. } if name == "b") && **right == one)));
}

#[test]
fn unused_outer_join_requires_proof_on_every_fanout_path() {
    let distinct = LogicalPlan::distinct;
    for one_build in [true, false] {
        let build = scan("c", &["c"]);
        let inner = join(
            distinct(scan("b", &["b"])),
            if one_build { distinct(build) } else { build },
            JoinType::Inner,
            vec![(col("b"), col("c"))],
            None,
        );
        for output_key in ["b", "c"] {
            let outer = join(
                scan("a", &["a"]),
                inner.clone(),
                JoinType::Left,
                vec![(col("a"), col(output_key))],
                None,
            );
            let query = project(outer, vec![col("a")]);
            let (plan, _) = JoinReductions.optimize(query).unwrap();
            assert_eq!(
                count_nodes(&plan, |p| matches!(p, LogicalPlan::Join { .. })),
                if one_build { 0 } else { 2 },
                "{plan}"
            );
        }
    }
}
