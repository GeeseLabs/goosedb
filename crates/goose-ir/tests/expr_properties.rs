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
use goose_ir::ExprEffects;
use goose_ir::ExprProperties;
use goose_ir::Fallibility;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Volatility;
use goose_ir::col;

fn lit_i64(v: i64) -> Expr {
    Expr::Literal(ScalarValue::Int64(v))
}

#[test]
fn expr_properties_lattice_laws() {
    let vols = [
        Volatility::Immutable,
        Volatility::Stable,
        Volatility::Volatile,
    ];
    let falls = [Fallibility::Infallible, Fallibility::Fallible];
    let effs = [
        ExprEffects::EMPTY,
        ExprEffects::COLUMN,
        ExprEffects::OUTER_REF,
        ExprEffects::AGGREGATE,
        ExprEffects::SUBQUERY,
        ExprEffects::SET_RETURNING,
        ExprEffects::SAMPLE_PRIORITY,
        ExprEffects::TRY,
        ExprEffects::NON_SCALAR,
    ];

    for &v1 in &vols {
        for &f1 in &falls {
            for &e1 in &effs {
                let a = ExprProperties {
                    volatility: v1,
                    fallibility: f1,
                    effects: e1,
                };
                // Identity and idempotency.
                assert_eq!(a.join(ExprProperties::PURE), a);
                assert_eq!(ExprProperties::PURE.join(a), a);
                assert_eq!(a.join(a), a);

                for &v2 in &vols {
                    for &f2 in &falls {
                        for &e2 in &effs {
                            let b = ExprProperties {
                                volatility: v2,
                                fallibility: f2,
                                effects: e2,
                            };
                            // Commutativity.
                            assert_eq!(a.join(b), b.join(a));
                            // Associativity with a third representative point.
                            let c = ExprProperties {
                                volatility: Volatility::Stable,
                                fallibility: Fallibility::Fallible,
                                effects: ExprEffects::AGGREGATE | ExprEffects::COLUMN,
                            };
                            assert_eq!(a.join(b).join(c), a.join(b.join(c)));
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn scalar_func_classification_and_capability_predicates() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let all_total = |_: ScalarFunc| true;

    // Constant arithmetic: immutable, infallible (with bounds/total), foldable, speculatable.
    let c_expr = Expr::BinaryExpr {
        left: Box::new(lit_i64(1)),
        op: BinaryOp::Eq,
        right: Box::new(lit_i64(2)),
        data_type: DataType::Boolean,
    };
    let c_props = c_expr.properties_with(Some(&schema), false, &all_total, None);
    assert_eq!(c_props, ExprProperties::PURE);
    assert!(c_props.can_constant_fold());
    assert!(c_props.can_speculate());
    assert!(c_props.can_cse());
    assert!(c_props.can_reorder());
    assert!(c_props.can_cache_result());

    // Column comparison: immutable, infallible, speculatable, NOT constant-foldable.
    let col_expr = col("x").eq(lit_i64(5));
    let col_props = col_expr.properties_with(Some(&schema), false, &all_total, None);
    assert_eq!(col_props.volatility, Volatility::Immutable);
    assert_eq!(col_props.fallibility, Fallibility::Infallible);
    assert_eq!(col_props.effects, ExprEffects::COLUMN);
    assert!(!col_props.can_constant_fold());
    assert!(col_props.can_speculate());
    assert!(col_props.can_cse());
    assert!(col_props.can_cache_result());

    // Volatile function (`RANDOM()` / `UUID()` / `UUID_V7()`): even when infallible or wrapped
    // in `TRY(...)`, volatility is preserved so speculation, CSE, folding, and caching stay off.
    for func in [ScalarFunc::Random, ScalarFunc::Uuid, ScalarFunc::UuidV7] {
        assert_eq!(func.volatility(), Volatility::Volatile);
        assert!(!func.is_deterministic());
        let call = Expr::ScalarFunction {
            func,
            args: vec![],
            data_type: DataType::Float64,
        };
        let props = call.properties_with(Some(&schema), false, &all_total, None);
        assert_eq!(props.volatility, Volatility::Volatile);
        assert_eq!(props.fallibility, Fallibility::Infallible);
        assert!(!props.can_speculate());
        assert!(!props.can_cse());
        assert!(!props.can_reorder());
        assert!(!props.can_constant_fold());
        assert!(!props.can_cache_result());

        let try_wrapped = Expr::Try(Box::new(call));
        let try_props = try_wrapped.properties_with(Some(&schema), false, &all_total, None);
        assert_eq!(try_props.volatility, Volatility::Volatile);
        assert_eq!(try_props.fallibility, Fallibility::Infallible);
        assert!(try_props.effects.contains(ExprEffects::TRY));
        assert!(!try_props.can_speculate());
        assert!(!try_props.can_cse());
    }

    // `UNNEST` is Immutable + SET_RETURNING (orthogonal to volatility): cacheable at plan level,
    // never speculatable or CSE-deduplicatable.
    assert_eq!(ScalarFunc::Unnest.volatility(), Volatility::Immutable);
    assert_eq!(ScalarFunc::Unnest.effects(), ExprEffects::SET_RETURNING);
    let unnest = Expr::ScalarFunction {
        func: ScalarFunc::Unnest,
        args: vec![col("x")],
        data_type: DataType::Int64,
    };
    let u_props = unnest.properties_with(Some(&schema), false, &all_total, None);
    assert_eq!(u_props.volatility, Volatility::Immutable);
    assert!(u_props.effects.contains(ExprEffects::SET_RETURNING));
    assert!(!u_props.is_deterministic());
    assert!(!u_props.can_speculate());
    assert!(!u_props.can_cse());
    assert!(u_props.can_cache_result());

    // Deterministic aggregate (`MIN(x)`): CSE-eligible, not scalar/speculatable/foldable.
    let min_x = Expr::Aggregate {
        func: AggFunc::Min,
        args: vec![col("x")],
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type: DataType::Int64,
    };
    let min_x_props = min_x.intrinsic_properties();
    assert!(min_x_props.can_cse());
    assert!(!min_x_props.can_speculate());
    assert!(!min_x_props.can_constant_fold());
    assert!(min_x_props.effects.contains(ExprEffects::AGGREGATE));

    // Volatile inside aggregate (`MIN(UUID())`): NOT CSE-eligible, NOT cacheable.
    let min_uuid = Expr::Aggregate {
        func: AggFunc::Min,
        args: vec![Expr::ScalarFunction {
            func: ScalarFunc::Uuid,
            args: vec![],
            data_type: DataType::Utf8,
        }],
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type: DataType::Utf8,
    };
    let min_uuid_props = min_uuid.intrinsic_properties();
    assert_eq!(min_uuid_props.volatility, Volatility::Volatile);
    assert!(!min_uuid_props.can_cse());
    assert!(!min_uuid_props.can_cache_result());

    // Outer column reference disqualifies speculation and folding, while remaining CSE- and
    // query-result-cache-eligible inside its enclosing deterministic query.
    let outer = Expr::OuterColumn {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: false,
        depth: 1,
    };
    let o_props = outer.properties_with(Some(&schema), false, &all_total, None);
    assert!(o_props.effects.contains(ExprEffects::OUTER_REF));
    assert!(!o_props.is_infallible());
    assert!(!o_props.can_speculate());
    assert!(!o_props.can_constant_fold());
    assert!(o_props.can_cache_result());
    assert!(o_props.can_cse());

    // Exhaustive sanity check across every declared `ScalarFunc`.
    for &func in ScalarFunc::ALL {
        let expect_det = !matches!(
            func,
            ScalarFunc::Unnest
                | ScalarFunc::SamplePriority
                | ScalarFunc::Uuid
                | ScalarFunc::UuidV7
                | ScalarFunc::Random
        );
        assert_eq!(func.is_deterministic(), expect_det, "{func:?}");
    }
}

#[test]
fn subquery_volatility_propagates_through_scalar_exists_in_and_try() {
    use goose_ir::LogicalPlan;

    let empty_values = LogicalPlan::Values {
        rows: vec![],
        schema: Schema::new(vec![]),
    };
    let rand_expr = Expr::ScalarFunction {
        func: ScalarFunc::Random,
        args: vec![],
        data_type: DataType::Float64,
    };
    let volatile_plan = LogicalPlan::Project {
        input: Box::new(empty_values.clone()),
        exprs: vec![rand_expr.clone()],
        schema: Schema::new(vec![Field::new("r", DataType::Float64, false)]),
    };
    let pure_plan = LogicalPlan::Project {
        input: Box::new(empty_values),
        exprs: vec![lit_i64(1)],
        schema: Schema::new(vec![Field::new("c", DataType::Int64, false)]),
    };

    assert_eq!(volatile_plan.volatility(), Volatility::Volatile);
    assert_eq!(pure_plan.volatility(), Volatility::Immutable);

    // `(SELECT RANDOM())` must propagate `Volatility::Volatile`, blocking CSE and result caching.
    let scalar_sub = Expr::ScalarSubquery(Box::new(volatile_plan.clone()));
    let s_props = scalar_sub.intrinsic_properties();
    assert_eq!(s_props.volatility, Volatility::Volatile);
    assert!(s_props.effects.contains(ExprEffects::SUBQUERY));
    assert!(!s_props.is_deterministic());
    assert!(!s_props.can_cse());
    assert!(!s_props.can_cache_result());

    // `TRY((SELECT RANDOM()))` must retain both `Volatility::Volatile` and `Fallibility::Fallible`.
    let try_sub = Expr::Try(Box::new(scalar_sub));
    let try_props = try_sub.properties_with(None, false, &|_| true, None);
    assert_eq!(try_props.volatility, Volatility::Volatile);
    assert_eq!(try_props.fallibility, Fallibility::Fallible);
    assert!(try_props.effects.contains(ExprEffects::SUBQUERY));
    assert!(try_props.effects.contains(ExprEffects::TRY));
    assert!(!try_props.can_cse());
    assert!(!try_props.can_cache_result());

    // `EXISTS (SELECT RANDOM())` and `x IN (SELECT RANDOM())` propagate `Volatility::Volatile`.
    let exists_sub = Expr::Exists {
        subquery: Box::new(volatile_plan.clone()),
        negated: false,
    };
    assert_eq!(
        exists_sub.intrinsic_properties().volatility,
        Volatility::Volatile
    );
    assert!(!exists_sub.intrinsic_properties().can_cse());

    let in_sub = Expr::InSubquery {
        comparison: BinaryOp::Eq,
        expr: Box::new(lit_i64(1)),
        subquery: Box::new(volatile_plan),
        negated: false,
    };
    assert_eq!(
        in_sub.intrinsic_properties().volatility,
        Volatility::Volatile
    );
    assert!(!in_sub.intrinsic_properties().can_cse());

    // Pure `(SELECT 1)` remains `Volatility::Immutable` and cacheable, while `SUBQUERY` blocks
    // CSE and speculation through `can_cse()` / `can_speculate()`.
    let pure_sub = Expr::ScalarSubquery(Box::new(pure_plan.clone()));
    let p_props = pure_sub.intrinsic_properties();
    assert_eq!(p_props.volatility, Volatility::Immutable);
    assert!(p_props.effects.contains(ExprEffects::SUBQUERY));
    assert!(p_props.can_cache_result());
    assert!(!p_props.can_cse());
    assert!(!p_props.can_speculate());

    // Volatile expressions inside `JoinKind::Asof` / `JoinKind::MarkIn` must propagate through
    // `LogicalPlan::volatility()` (preventing stale result-cache hits).
    let asof_plan = LogicalPlan::Join {
        left: Box::new(pure_plan.clone()),
        right: Box::new(pure_plan.clone()),
        kind: goose_ir::JoinKind::Asof(Box::new(goose_ir::AsofJoinSpec {
            join_type: goose_ir::AsofJoinType::Inner,
            left_time: rand_expr.clone(),
            right_time: lit_i64(1),
            match_op: goose_ir::AsofMatchOp::GtEq,
        })),
        condition: None,
        schema: Schema::new(vec![]),
    };
    assert_eq!(asof_plan.volatility(), Volatility::Volatile);

    let mark_in_plan = LogicalPlan::Join {
        left: Box::new(pure_plan.clone()),
        right: Box::new(pure_plan),
        kind: goose_ir::JoinKind::MarkIn(Box::new(goose_ir::MarkInSpec {
            left_expr: rand_expr,
            right_expr: lit_i64(1),
        })),
        condition: None,
        schema: Schema::new(vec![]),
    };
    assert_eq!(mark_in_plan.volatility(), Volatility::Volatile);
}

#[test]
fn scalar_func_null_behavior_table_covers_all_variants() {
    use goose_ir::ScalarNullBehavior;

    let mut strict_count = 0usize;
    let mut all_null_count = 0usize;
    let mut non_strict_count = 0usize;
    for &func in ScalarFunc::ALL {
        match func.null_behavior() {
            ScalarNullBehavior::Strict => strict_count += 1,
            ScalarNullBehavior::AllNull => all_null_count += 1,
            ScalarNullBehavior::NonStrict => non_strict_count += 1,
        }
    }
    assert_eq!(
        strict_count + all_null_count + non_strict_count,
        ScalarFunc::ALL.len()
    );
    assert_eq!(all_null_count, 3);
    assert_eq!(
        ScalarFunc::Coalesce.null_behavior(),
        ScalarNullBehavior::AllNull
    );
    assert_eq!(
        ScalarFunc::Greatest.null_behavior(),
        ScalarNullBehavior::AllNull
    );
    assert_eq!(
        ScalarFunc::Least.null_behavior(),
        ScalarNullBehavior::AllNull
    );
    for non_strict in [
        ScalarFunc::Concat,
        ScalarFunc::ConcatWs,
        ScalarFunc::NullIf,
        ScalarFunc::ZeroIfNull,
        ScalarFunc::TypeOf,
        ScalarFunc::Xxhash64,
        ScalarFunc::MakeArray,
        ScalarFunc::JsonObject,
        ScalarFunc::JsonSet,
        ScalarFunc::QuantifiedArray,
        ScalarFunc::SamplePriority,
        ScalarFunc::Unnest,
        ScalarFunc::Uuid,
        ScalarFunc::UuidV7,
        ScalarFunc::Random,
        ScalarFunc::Pi,
    ] {
        assert_eq!(
            non_strict.null_behavior(),
            ScalarNullBehavior::NonStrict,
            "{non_strict:?} must be NonStrict"
        );
    }
    for strict_fn in [
        ScalarFunc::ConcatStrict,
        ScalarFunc::Upper,
        ScalarFunc::OctetLength,
        ScalarFunc::Div0,
        ScalarFunc::NullIfZero,
        ScalarFunc::ArrayContains,
        ScalarFunc::JsonRemove,
        ScalarFunc::IsNan,
        ScalarFunc::CurrentSetting,
    ] {
        assert_eq!(
            strict_fn.null_behavior(),
            ScalarNullBehavior::Strict,
            "{strict_fn:?} must be Strict"
        );
    }
}
