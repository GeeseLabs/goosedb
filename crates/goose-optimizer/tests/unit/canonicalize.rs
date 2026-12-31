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

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::properties::NumericBound;
use goose_ir::transform_expr_up;
use goose_ir::unary;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::canonicalize::Canonicalize;
use goose_optimizer::test_utils::canonicalize::canonicalize_expr;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::scan;
use goose_optimizer::verify::verify_canonical;

fn typed_schema() -> Schema {
    Schema::new(vec![
        Field::new("a", DataType::Int64, true).with_id(next_column_id()),
        Field::new("b", DataType::Int64, true).with_id(next_column_id()),
        Field::new("nn", DataType::Int64, false).with_id(next_column_id()),
        Field::new("f", DataType::Float64, true).with_id(next_column_id()),
        Field::new("s", DataType::Utf8, true).with_id(next_column_id()),
    ])
}

fn canon_and_verify_plan(plan: LogicalPlan) -> LogicalPlan {
    let (out, _) = Canonicalize.optimize(plan).unwrap();
    verify_canonical(&out).unwrap_or_else(|e| {
        panic!(
            "verify_canonical failed after Canonicalize: {e}\n{}",
            out.display_tree()
        )
    });
    let (again, changed) = Canonicalize.optimize(out.clone()).unwrap();
    assert!(
        !changed,
        "Canonicalize must be idempotent:\nfirst:\n{}\nsecond:\n{}",
        out.display_tree(),
        again.display_tree()
    );
    out
}

#[test]
fn constant_on_right_for_comparisons_and_commutative_arithmetic() {
    let schema = typed_schema();
    let a = col_ref(schema.field(0));

    for (op, expected_op) in [
        (BinaryOp::Eq, BinaryOp::Eq),
        (BinaryOp::NotEq, BinaryOp::NotEq),
        (BinaryOp::Lt, BinaryOp::Gt),
        (BinaryOp::LtEq, BinaryOp::GtEq),
        (BinaryOp::Gt, BinaryOp::Lt),
        (BinaryOp::GtEq, BinaryOp::LtEq),
        (BinaryOp::IsDistinctFrom, BinaryOp::IsDistinctFrom),
        (BinaryOp::IsNotDistinctFrom, BinaryOp::IsNotDistinctFrom),
    ] {
        let expr = binary(lit(5i64), op, a.clone());
        let res = canonicalize_expr(expr, &schema, None).unwrap();
        assert!(res.transformed);
        assert_eq!(res.data, binary(a.clone(), expected_op, lit(5i64)));
    }

    // Same-type commutative arithmetic moves literal to RHS.
    let add = binary(lit(7i64), BinaryOp::Add, a.clone());
    let res = canonicalize_expr(add, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(res.data, binary(a.clone(), BinaryOp::Add, lit(7i64)));

    let mul = binary(lit(3i64), BinaryOp::Mul, a.clone());
    let res = canonicalize_expr(mul, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(res.data, binary(a.clone(), BinaryOp::Mul, lit(3i64)));

    // Non-commutative Sub / Div stay untouched.
    let sub = binary(lit(10i64), BinaryOp::Sub, a.clone());
    let res = canonicalize_expr(sub.clone(), &schema, None).unwrap();
    assert!(!res.transformed);
    assert_eq!(res.data, sub);
}

#[test]
fn logical_chains_sort_dedup_and_respect_fallible_short_circuit_barriers() {
    let schema = typed_schema();
    let a = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));

    // Reorder & dedup infallible AND terms deterministically, flattening right-nesting.
    let expr = b
        .clone()
        .eq(lit(2i64))
        .and(a.clone().eq(lit(1i64)).and(b.clone().eq(lit(2i64))));
    let res = canonicalize_expr(expr, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(
        res.data,
        a.clone().eq(lit(1i64)).and(b.clone().eq(lit(2i64)))
    );

    // Fallible guard: `10 / a > 1` must NOT move ahead of `a != 0`, while a trailing
    // duplicate infallible `b = 2` is still deduplicated across the barrier.
    let div_guard = binary(lit(10i64), BinaryOp::Div, a.clone()).gt(lit(1i64));
    let guarded = b
        .clone()
        .eq(lit(2i64))
        .and(a.clone().neq(lit(0i64)))
        .and(div_guard.clone())
        .and(b.clone().eq(lit(2i64)));
    let res = canonicalize_expr(guarded, &schema, None).unwrap();
    assert!(res.transformed);
    // Safe prefix [b = 2, a != 0] sorts to [a != 0, b = 2], barrier stays after,
    // trailing duplicate `b = 2` is dropped.
    let expected = a
        .clone()
        .neq(lit(0i64))
        .and(b.clone().eq(lit(2i64)))
        .and(div_guard);
    assert_eq!(res.data, expected);
}

#[test]
fn in_between_and_or_equality_chains_unify_and_preserve_three_valued_nulls() {
    let schema = typed_schema();
    let a = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));
    let nn = col_ref(schema.field(2));

    // OR equality chain -> sorted, deduplicated IN list.
    let or_chain = a
        .clone()
        .eq(lit(3i64))
        .or(a.clone().eq(lit(1i64)))
        .or(a.clone().eq(lit(2i64)))
        .or(lit(1i64).eq(a.clone()));
    let res = canonicalize_expr(or_chain, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(
        res.data,
        Expr::InList {
            expr: Box::new(a.clone()),
            list: vec![lit(1i64), lit(2i64), lit(3i64)],
            negated: false,
        }
    );

    // Singleton IN / NOT IN collapse to = / !=.
    let single_in = Expr::InList {
        expr: Box::new(a.clone()),
        list: vec![lit(5i64), lit(5i64)],
        negated: false,
    };
    let res = canonicalize_expr(single_in, &schema, None).unwrap();
    assert_eq!(res.data, a.clone().eq(lit(5i64)));

    let single_not_in = Expr::InList {
        expr: Box::new(a.clone()),
        list: vec![lit(5i64)],
        negated: true,
    };
    let res = canonicalize_expr(single_not_in, &schema, None).unwrap();
    assert_eq!(res.data, a.clone().neq(lit(5i64)));

    // NOT IN with NULL keeps non-null items + single trailing NULL (3VL soundness!).
    let not_in_null = Expr::InList {
        expr: Box::new(a.clone()),
        list: vec![
            Expr::Literal(ScalarValue::Null(DataType::Int64)),
            lit(2i64),
            lit(1i64),
            Expr::Literal(ScalarValue::Null(DataType::Int64)),
            lit(2i64),
        ],
        negated: true,
    };
    let res = canonicalize_expr(not_in_null, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(
        res.data,
        Expr::InList {
            expr: Box::new(a.clone()),
            list: vec![
                lit(1i64),
                lit(2i64),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
            ],
            negated: true,
        }
    );

    // All-NULL IN / NOT IN on infallible expr folds to NULL::Boolean.
    let all_null_in = Expr::InList {
        expr: Box::new(a.clone()),
        list: vec![Expr::Literal(ScalarValue::Null(DataType::Int64))],
        negated: true,
    };
    let res = canonicalize_expr(all_null_in, &schema, None).unwrap();
    assert_eq!(
        res.data,
        Expr::Literal(ScalarValue::Null(DataType::Boolean))
    );

    // Degenerate BETWEEN c AND c -> = c; NOT BETWEEN c AND c -> != c.
    let eq_between = Expr::Between {
        expr: Box::new(a.clone()),
        low: Box::new(lit(4i64)),
        high: Box::new(lit(4i64)),
        negated: false,
    };
    assert_eq!(
        canonicalize_expr(eq_between, &schema, None).unwrap().data,
        a.clone().eq(lit(4i64))
    );

    // Inverted BETWEEN on NOT NULL column folds to false; on nullable column stays BETWEEN.
    let inv_nn = Expr::Between {
        expr: Box::new(nn),
        low: Box::new(lit(10i64)),
        high: Box::new(lit(5i64)),
        negated: false,
    };
    assert_eq!(
        canonicalize_expr(inv_nn, &schema, None).unwrap().data,
        lit(false)
    );

    let inv_nullable = Expr::Between {
        expr: Box::new(a.clone()),
        low: Box::new(lit(10i64)),
        high: Box::new(lit(5i64)),
        negated: false,
    };
    assert!(
        !canonicalize_expr(inv_nullable, &schema, None)
            .unwrap()
            .transformed
    );

    // Disjunction factoring + OR-equality folding compose in one pass.
    let factored = a
        .clone()
        .eq(lit(1i64))
        .and(b.clone().eq(lit(3i64)))
        .or(a.clone().eq(lit(1i64)).and(b.clone().eq(lit(2i64))));
    let res = canonicalize_expr(factored, &schema, None).unwrap();
    assert!(res.transformed);
    assert_eq!(
        res.data,
        a.eq(lit(1i64)).and(Expr::InList {
            expr: Box::new(b),
            list: vec![lit(2i64), lit(3i64)],
            negated: false,
        })
    );
}

#[test]
fn bounded_linear_arithmetic_guards_overflow_floats_and_nulls() {
    let schema = typed_schema();
    let a = col_ref(schema.field(0));
    let f = col_ref(schema.field(3));

    // Same-sign integer chains merge unconditionally (overflow-equivalent).
    let add_same = binary(
        binary(a.clone(), BinaryOp::Add, lit(2i64)),
        BinaryOp::Add,
        lit(3i64),
    );
    assert_eq!(
        canonicalize_expr(add_same, &schema, None).unwrap().data,
        binary(a.clone(), BinaryOp::Add, lit(5i64))
    );

    let sub_same = binary(
        binary(a.clone(), BinaryOp::Sub, lit(2i64)),
        BinaryOp::Sub,
        lit(3i64),
    );
    assert_eq!(
        canonicalize_expr(sub_same, &schema, None).unwrap().data,
        binary(a.clone(), BinaryOp::Sub, lit(5i64))
    );

    let mul_pos = binary(
        binary(a.clone(), BinaryOp::Mul, lit(2i64)),
        BinaryOp::Mul,
        lit(3i64),
    );
    assert_eq!(
        canonicalize_expr(mul_pos, &schema, None).unwrap().data,
        binary(a.clone(), BinaryOp::Mul, lit(6i64))
    );

    // Overflowing combined constant stays unmerged.
    let add_overflow = binary(
        binary(a.clone(), BinaryOp::Add, lit(i64::MAX)),
        BinaryOp::Add,
        lit(1i64),
    );
    assert!(
        !canonicalize_expr(add_overflow, &schema, None)
            .unwrap()
            .transformed
    );

    // Opposite-sign on unbounded Int64 MUST NOT merge (protects overflow on i64::MAX - 3).
    let opp_unbounded = binary(
        binary(a.clone(), BinaryOp::Add, lit(10i64)),
        BinaryOp::Sub,
        lit(5i64),
    );
    assert!(
        !canonicalize_expr(opp_unbounded.clone(), &schema, None)
            .unwrap()
            .transformed
    );

    // Opposite-sign WITH proven bound [0, 100] safely merges to `a + 5`.
    let bounded = |slot: usize| (slot == 0).then_some(NumericBound::Integer(0, 100));
    let res = canonicalize_expr(opp_unbounded, &schema, Some(&bounded)).unwrap();
    assert!(res.transformed);
    assert_eq!(res.data, binary(a.clone(), BinaryOp::Add, lit(5i64)));

    // Negative multiplier on unbounded Int64 MUST NOT merge (protects i64::MIN * -1 overflow).
    let neg_mul = binary(
        binary(a.clone(), BinaryOp::Mul, lit(-1i64)),
        BinaryOp::Mul,
        lit(-1i64),
    );
    assert!(
        !canonicalize_expr(neg_mul.clone(), &schema, None)
            .unwrap()
            .transformed
    );
    // Bounded [0, 100] safely simplifies `(a * -1) * -1` -> `a`.
    let res = canonicalize_expr(neg_mul, &schema, Some(&bounded)).unwrap();
    assert!(res.transformed);
    assert_eq!(res.data, a.clone());

    // NULL * 0 = NULL: never fold `a * 0 -> 0`.
    let mul_zero = binary(a, BinaryOp::Mul, lit(0i64));
    assert!(
        !canonicalize_expr(mul_zero, &schema, None)
            .unwrap()
            .transformed
    );

    // Float identities and re-association are strictly forbidden (-0.0 / NaN / non-assoc).
    let float_add_zero = binary(f.clone(), BinaryOp::Add, lit(0.0f64));
    assert!(
        !canonicalize_expr(float_add_zero, &schema, None)
            .unwrap()
            .transformed
    );
    let float_chain = binary(
        binary(f.clone(), BinaryOp::Add, lit(1.0f64)),
        BinaryOp::Add,
        lit(2.0f64),
    );
    assert!(
        !canonicalize_expr(float_chain, &schema, None)
            .unwrap()
            .transformed
    );
    let float_mul_chain = binary(
        binary(f, BinaryOp::Mul, lit(2.0f64)),
        BinaryOp::Mul,
        lit(3.0f64),
    );
    assert!(
        !canonicalize_expr(float_mul_chain, &schema, None)
            .unwrap()
            .transformed
    );
}

#[test]
fn plan_canonicalization_and_verify_canonical_detect_every_violation() {
    let base = scan("t", &["a", "b"]);
    let schema = base.schema();
    let a = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));

    // Stacked Filter + no-op Limit + exact identity Project + lit-on-left comparison.
    let stacked = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(filter(
                filter(base.clone(), lit(10i64).lt(b.clone())),
                lit(5i64).eq(a.clone()),
            )),
            exprs: vec![a.clone(), b.clone()],
            schema: schema.clone(),
        }),
        skip: 0,
        fetch: None,
    };
    assert!(verify_canonical(&stacked).is_err());

    let canonical = canon_and_verify_plan(stacked);
    assert!(matches!(canonical, LogicalPlan::Filter { .. }));
    if let LogicalPlan::Filter {
        input, predicate, ..
    } = &canonical
    {
        assert!(matches!(input.as_ref(), LogicalPlan::TableScan(_)));
        assert_eq!(
            *predicate,
            a.clone().eq(lit(5i64)).and(b.clone().gt(lit(10i64)))
        );
    }

    // Inner Join with literal `true` condition drops redundant condition.
    let r = scan("r", &["k"]);
    let j = join(base.clone(), r, JoinType::Inner, vec![], Some(lit(true)));
    assert!(verify_canonical(&j).is_err());
    let j_canon = canon_and_verify_plan(j);
    assert!(matches!(
        j_canon,
        LogicalPlan::Join {
            condition: None,
            ..
        }
    ));

    // Nullable `a NOT BETWEEN 10 AND 5` in Filter must NOT collapse to `true` (NULL rows drop).
    let not_between = filter(
        base,
        Expr::Between {
            expr: Box::new(a),
            low: Box::new(lit(10i64)),
            high: Box::new(lit(5i64)),
            negated: true,
        },
    );
    let out = canon_and_verify_plan(not_between);
    assert!(matches!(out, LogicalPlan::Filter { .. }));

    // TableScan with non-canonical filters (literal on left, duplicate, literal true).
    let mut scan_spec = TableScanSpec::new("t", schema.clone());
    scan_spec.filters = vec![
        lit(true),
        lit(2i64).eq(b.clone()),
        lit(1i64).eq(col_ref(schema.field(0))),
        b.eq(lit(2i64)),
    ];
    let dirty_scan = LogicalPlan::TableScan(scan_spec);
    assert!(verify_canonical(&dirty_scan).is_err());
    let clean_scan = canon_and_verify_plan(dirty_scan);
    let LogicalPlan::TableScan(spec) = &clean_scan else {
        panic!("expected TableScan");
    };
    assert_eq!(spec.filters.len(), 2);

    // End-to-end bounded opposite-sign arithmetic in Project over Filter(a BETWEEN 0 AND 100).
    let base2 = scan("t", &["a"]);
    let a2 = col_ref(base2.schema().field(0));
    let bounded_filter = filter(
        base2,
        Expr::Between {
            expr: Box::new(a2.clone()),
            low: Box::new(lit(0i64)),
            high: Box::new(lit(100i64)),
            negated: false,
        },
    );
    let expr = binary(
        binary(a2.clone(), BinaryOp::Add, lit(10i64)),
        BinaryOp::Sub,
        lit(5i64),
    );
    let plan = goose_optimizer::test_utils::project_named(bounded_filter, vec![(expr, "v")]);
    let out = canon_and_verify_plan(plan);
    let LogicalPlan::Project { exprs, .. } = &out else {
        panic!("expected Project");
    };
    assert_eq!(exprs[0], binary(a2, BinaryOp::Add, lit(5i64)));
}

#[test]
fn large_and_chain_canonicalizes_and_verifies_in_near_linear_time() {
    let fields: Vec<Field> = (0..1024)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, true).with_id(next_column_id()))
        .collect();
    let schema = Schema::new(fields);
    let base = LogicalPlan::TableScan(TableScanSpec::new("wide", schema.clone()));

    // Build reverse-ordered right-nested AND chain with duplicates.
    let mut pred: Option<Expr> = None;
    for i in 0..1024 {
        let term = lit(i as i64).eq(col_ref(schema.field(i)));
        pred = Some(match pred {
            None => term,
            Some(acc) => term.and(acc),
        });
    }
    let plan = filter(base, pred.unwrap());
    let out = canon_and_verify_plan(plan);
    let LogicalPlan::Filter { predicate, .. } = &out else {
        panic!("expected Filter");
    };
    assert_eq!(goose_ir::split_conjunction_ref(predicate).len(), 1024);
}

#[test]
fn verify_each_mode_catches_invalid_rule_output_even_when_toggled_explicitly() {
    struct BreakTypeRule;

    impl OptimizerRule for BreakTypeRule {
        fn name(&self) -> &'static str {
            "BreakTypeRule"
        }

        fn optimize_with_memo_id(
            &self,
            plan: LogicalPlan,
            _root_id: goose_ir::memo::PlanId,
            _stats: Option<&dyn goose_ir::StatisticsProvider>,
            _memo: &mut goose_ir::memo::PlanMemo,
        ) -> Result<(LogicalPlan, bool, Option<goose_ir::memo::PlanId>), goose_ir::IrError>
        {
            // Produce an invalid non-Boolean Filter predicate on a valid bound plan.
            Ok((filter(plan, lit(42i64)), true, None))
        }
    }

    let bound = goose_ir::test_support::bind_test_plan(scan("t", &["a"]));
    let opt = Optimizer::with_rules(vec![Box::new(BreakTypeRule)], 1).with_verify_each(true);
    let err = opt
        .optimize(bound)
        .expect_err("verify_each must reject invalid rule output");
    let msg = err.to_string();
    assert!(
        msg.contains("BreakTypeRule"),
        "expected failing rule name in error: {msg}"
    );
}

#[test]
fn natural_interval_ordering_places_lower_bounds_before_upper_bounds() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let x = col_ref(schema.field(0));

    let reversed = x.clone().lte(lit(10i64)).and(x.clone().gte(lit(0i64)));
    let res = canonicalize_expr(reversed, &schema, None).unwrap();
    assert!(res.transformed);
    let canon = res.data;
    assert_eq!(canon.to_string(), "((x >= 0) AND (x <= 10))");

    // Already-natural interval form stays unchanged.
    assert!(!canonicalize_expr(canon, &schema, None).unwrap().transformed);
}

#[test]
fn canonicalize_and_predicate_pushdown_converge_without_or_oscillation() {
    // Disjunction pushdown extracts `(b = 2 OR a = 1)` onto the left join input;
    // Canonicalize reorders it to `(a = 1 OR b = 2)`. A second optimize pass must
    // recognize the canonicalized filter as already enforced (fixpoint = 1 pass).
    let left = scan("l", &["a", "b"]);
    let right = scan("r", &["d"]);
    let ls = left.schema();
    let rs = right.schema();
    let a = col_ref(ls.field(0));
    let b = col_ref(ls.field(1));
    let d = col_ref(rs.field(0));

    let pred = b
        .eq(lit(2i64))
        .and(d.clone().eq(lit(1i64)))
        .or(a.eq(lit(1i64)).and(d.eq(lit(2i64))));
    let plan = goose_ir::test_support::bind_test_plan(filter(
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema: ls.merge(&rs),
        },
        pred,
    ));

    let opt = Optimizer::new();
    let pass1 = opt.optimize(plan).unwrap();
    let pass2 = opt.optimize(pass1.clone()).unwrap();
    assert_eq!(pass2, pass1, "second optimize pass must reach fixpoint");
}

#[test]
fn verify_canonical_respects_fallible_or_barrier_for_equality_folding() {
    // `x = 1 OR x = 2 OR (CAST(txt AS Int32) > 0 AND x IN (1, 2))` must NOT fold
    // `(x = 1) OR (x = 2)` across the fallible sibling, and `verify_canonical` must
    // check top-level operator expressions (not isolated OR spine sub-nodes).
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_id(next_column_id()),
        Field::new("txt", DataType::Utf8, true).with_id(next_column_id()),
    ]);
    let x = col_ref(schema.field(0));
    let txt = col_ref(schema.field(1));
    let fallible_branch = Expr::Cast {
        expr: Box::new(txt),
        data_type: DataType::Int32,
    }
    .gt(lit(0i32))
    .and(Expr::InList {
        expr: Box::new(x.clone()),
        list: vec![lit(1i64), lit(2i64)],
        negated: false,
    });
    let pred = x
        .clone()
        .eq(lit(1i64))
        .or(x.eq(lit(2i64)).or(fallible_branch));
    let plan = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
        pred,
    );
    let _ = canon_and_verify_plan(plan);
}

#[test]
fn non_deterministic_scalar_predicates_are_not_deduplicated() {
    use goose_ir::ScalarFunc;

    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let rand_lt_half = Expr::ScalarFunction {
        func: ScalarFunc::Random,
        args: vec![],
        data_type: DataType::Float64,
    }
    .lt(lit(0.5_f64));
    let pred = rand_lt_half.clone().and(rand_lt_half);
    let plan = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        pred,
    );
    let out = canon_and_verify_plan(plan);
    let LogicalPlan::Filter { predicate, .. } = &out else {
        panic!("expected Filter");
    };
    assert_eq!(
        goose_ir::split_conjunction_ref(predicate).len(),
        2,
        "duplicate RANDOM() conjuncts must not be deduplicated: {predicate}"
    );

    let uuid_non_null = Expr::IsNotNull(Box::new(Expr::ScalarFunction {
        func: ScalarFunc::Uuid,
        args: vec![],
        data_type: DataType::Utf8,
    }));
    let pred_uuid = uuid_non_null.clone().and(uuid_non_null);
    let plan_uuid = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        pred_uuid,
    );
    let out_uuid = canon_and_verify_plan(plan_uuid);
    let LogicalPlan::Filter { predicate, .. } = &out_uuid else {
        panic!("expected Filter");
    };
    assert_eq!(
        goose_ir::split_conjunction_ref(predicate).len(),
        2,
        "duplicate UUID() conjuncts must not be deduplicated: {predicate}"
    );

    // OR deduplication and common-factor extraction must also skip non-deterministic calls.
    let rand_a = Expr::ScalarFunction {
        func: ScalarFunc::Random,
        args: vec![],
        data_type: DataType::Float64,
    }
    .lt(lit(0.5_f64));
    let or_dup = filter(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
        rand_a.clone().or(rand_a.clone()),
    );
    let out_or = canon_and_verify_plan(or_dup);
    let LogicalPlan::Filter { predicate, .. } = &out_or else {
        panic!("expected Filter");
    };
    assert!(
        matches!(
            predicate,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        ),
        "duplicate RANDOM() disjuncts must not be deduplicated: {predicate}"
    );

    let ab_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false).with_id(next_column_id()),
        Field::new("b", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let a = col_ref(ab_schema.field(0));
    let b = col_ref(ab_schema.field(1));
    let or_factor = filter(
        LogicalPlan::TableScan(TableScanSpec::new("ab", ab_schema)),
        rand_a
            .clone()
            .and(a.eq(lit(1_i64)))
            .or(rand_a.and(b.eq(lit(1_i64)))),
    );
    let out_factor = canon_and_verify_plan(or_factor);
    let LogicalPlan::Filter { predicate, .. } = &out_factor else {
        panic!("expected Filter");
    };
    assert!(
        matches!(
            predicate,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        ),
        "volatile RANDOM() must not be factored out of OR branches: {predicate}"
    );
}

fn filter_predicate(plan: &LogicalPlan) -> &Expr {
    let LogicalPlan::Filter { predicate, .. } = plan else {
        panic!("expected Filter:\n{}", plan.display_tree());
    };
    predicate
}

#[test]
fn stacked_interval_filters_reduce_to_the_tightest_bound_or_empty() {
    let input = scan("t", &["x"]);
    let x = col_ref(input.schema().field(0));

    let tightest = canon_and_verify_plan(filter(
        filter(input.clone(), x.clone().gt(lit(10i64))),
        x.clone().gt(lit(5i64)),
    ));
    assert_eq!(*filter_predicate(&tightest), x.clone().gt(lit(10i64)));

    let empty = canon_and_verify_plan(filter(
        filter(input, x.clone().lt(lit(5i64))),
        x.gt(lit(10i64)),
    ));
    assert!(empty.is_empty_values(), "{}", empty.display_tree());
}

#[test]
fn singleton_range_keeps_its_qualified_slot() {
    let left = Field::new("x", DataType::Int64, false)
        .with_qualifier("l")
        .with_id(goose_ir::next_column_id());
    let right = Field::new("x", DataType::Int64, false)
        .with_qualifier("r")
        .with_id(goose_ir::next_column_id());
    let x = col_ref(&right);
    let pred = x.clone().gte(lit(3i64)).and(x.clone().lte(lit(3i64)));
    let over = |fields| {
        canon_and_verify_plan(filter(
            LogicalPlan::empty(Schema::new(fields)),
            pred.clone(),
        ))
    };
    assert_eq!(
        *filter_predicate(&over(vec![left, right.clone()])),
        x.eq(lit(3i64))
    );
    assert_eq!(*filter_predicate(&over(vec![right.clone(), right])), pred);
}

#[test]
fn filter_truth_sets_reduce_only_at_the_filter_root() {
    let input = scan("t", &["x"]);
    let x = col_ref(input.schema().field(0));
    let five = lit(5i64);
    let gt = x.clone().gt(five.clone());
    let list = |n| Expr::InList {
        expr: Box::new(x.clone()),
        list: (1i64..=n).map(lit).collect(),
        negated: false,
    };
    let contradiction = gt.clone().and(x.clone().lt(lit(3i64)));
    for pred in [
        contradiction.clone(),
        x.clone().eq(five.clone()).and(x.clone().eq(lit(2i64))),
        is_null(x.clone()).and(gt.clone()),
    ] {
        let out = canon_and_verify_plan(filter(input.clone(), pred));
        assert!(out.is_empty_values(), "{}", out.display_tree());
    }
    let eq = x.clone().eq(five.clone());
    let weaker = x.clone().gt(lit(2i64));
    for (pred, expected) in [
        (
            x.clone().gte(five.clone()).and(x.clone().lte(five)),
            eq.clone(),
        ),
        (x.clone().gt(lit(4i64)).and(x.clone().lt(lit(6i64))), eq),
        (list(3).and(weaker.clone()), x.clone().eq(lit(3i64))),
        (list(2).and(x.clone().lt(lit(10i64))), list(2)),
        (gt.clone().and(weaker.clone()), gt.clone()),
        (
            x.clone().gt(lit(1i64)).and(weaker.clone()).and(gt.clone()),
            gt.clone(),
        ),
        (gt.or(weaker.clone()), weaker),
    ] {
        let out = canon_and_verify_plan(filter(input.clone(), pred));
        assert_eq!(*filter_predicate(&out), expected);
    }

    // UNKNOWN is observable below NOT and in projected values, so those stay intact.
    let neg = unary(UnaryOp::Not, contradiction.clone());
    let out = canon_and_verify_plan(filter(input.clone(), neg.clone()));
    assert_eq!(*filter_predicate(&out), neg);
    let on_null = transform_expr_up(neg.clone(), &mut |e| {
        Ok(if matches!(e, Expr::Column { .. }) {
            Transformed::yes(Expr::Literal(ScalarValue::Null(DataType::Int64)))
        } else {
            Transformed::no(e)
        })
    })
    .unwrap();
    assert_eq!(
        FuncRegistry::get().eval_constant_expr(&on_null.data),
        Some(ScalarValue::Null(DataType::Boolean))
    );
    let case = Expr::Case {
        operand: None,
        when_then: vec![(neg.clone(), lit(true))],
        else_expr: Some(Box::new(lit(false))),
        data_type: DataType::Boolean,
    };
    let plan = project(input, vec![contradiction, neg, case]);
    assert_eq!(canon_and_verify_plan(plan.clone()), plan);
}

#[test]
fn float_filters_keep_signed_zero_ranges_and_nan_matches() {
    let schema = Schema::new(vec![Field::new("x", DataType::Float64, true)]);
    let x = col_ref(schema.field(0));
    let over = |pred| canon_and_verify_plan(filter(LogicalPlan::empty(schema.clone()), pred));
    let zero = x.clone().gte(lit(-0.0f64)).and(x.clone().lte(lit(0.0f64)));
    assert_eq!(*filter_predicate(&over(zero.clone())), zero);
    let nan = x.clone().gt(lit(f64::INFINITY)).and(x.eq(lit(f64::NAN)));
    assert!(matches!(over(nan), LogicalPlan::Filter { .. }));
}
