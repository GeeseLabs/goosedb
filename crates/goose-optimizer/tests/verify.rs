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

//! Registry-typed plan verification and the per-rule checks of debug builds.

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::col_ref;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::VerifyErrorKind;
use goose_optimizer::verify::verify_canonical;
use goose_optimizer::verify::verify_plan;

fn fields() -> [Field; 3] {
    [
        Field::new("a", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("b", DataType::Int32, true).with_id(ColumnId(2)),
        Field::new("d", DataType::Decimal(10, 2), true).with_id(ColumnId(3)),
    ]
}

fn scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(fields().to_vec())))
}

fn binary(left: &Field, op: BinaryOp, right: &Field, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(col_ref(left)),
        op,
        right: Box::new(col_ref(right)),
        data_type,
    }
}

/// Project one expression, declaring the schema field with the expression's stored type.
fn project(expr: Expr) -> LogicalPlan {
    let field = Field::new("x", expr.get_type(), true);
    LogicalPlan::Project {
        input: Box::new(scan()),
        exprs: vec![expr],
        schema: Schema::new(vec![field]),
    }
}

fn registry_error(plan: &LogicalPlan) -> VerifyErrorKind {
    plan.verify(Phase::Bound)
        .expect("stored types are self-consistent");
    verify_plan(plan, Phase::Bound)
        .expect_err("registry typing must reject the plan")
        .kind
}

#[test]
fn registry_typing_accepts_bound_operators() {
    let [a, _, d] = fields();
    verify_plan(
        &project(binary(&a, BinaryOp::Add, &a, DataType::Int64)),
        Phase::Bound,
    )
    .unwrap();
    verify_plan(
        &project(binary(&d, BinaryOp::Add, &d, DataType::Decimal(11, 2))),
        Phase::Bound,
    )
    .unwrap();
}

#[test]
fn rejects_stale_binary_expression_type() {
    let [a, _, _] = fields();
    let kind = registry_error(&project(binary(&a, BinaryOp::Add, &a, DataType::Int32)));
    assert!(
        matches!(
            &kind,
            VerifyErrorKind::ExprType {
                stored: DataType::Int32,
                derived: DataType::Int64,
                ..
            }
        ),
        "{kind:?}"
    );
}

#[test]
fn rejects_stale_decimal_precision_and_scale() {
    let [_, _, d] = fields();
    let kind = registry_error(&project(binary(
        &d,
        BinaryOp::Mul,
        &d,
        DataType::Decimal(10, 2),
    )));
    assert!(
        matches!(
            &kind,
            VerifyErrorKind::ExprType {
                stored: DataType::Decimal(10, 2),
                derived: DataType::Decimal(_, 4),
                ..
            }
        ),
        "{kind:?}"
    );
}

#[test]
fn rejects_operands_without_a_signature() {
    let [_, b, _] = fields();
    let negated_text = Expr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(Expr::Literal(ScalarValue::Utf8("x".into()))),
        data_type: DataType::Utf8,
    };
    let kind = registry_error(&project(Expr::BinaryExpr {
        left: Box::new(col_ref(&b)),
        op: BinaryOp::Add,
        right: Box::new(negated_text),
        data_type: DataType::Int32,
    }));
    assert!(
        matches!(kind, VerifyErrorKind::ExprInvalid { .. }),
        "{kind:?}"
    );
}

/// Rewrites every plan into a projection whose schema claims the wrong type.
struct StaleSchema;

impl OptimizerRule for StaleSchema {
    fn name(&self) -> &'static str {
        "StaleSchema"
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: goose_ir::memo::PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut goose_ir::memo::PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<goose_ir::memo::PlanId>), IrError> {
        let [a, ..] = fields();
        if matches!(plan, LogicalPlan::Project { .. }) {
            return Ok((plan, false, Some(root_id)));
        }
        let stale = LogicalPlan::Project {
            input: Box::new(plan),
            exprs: vec![col_ref(&a)],
            schema: Schema::new(vec![Field::new("a", DataType::Utf8, false)]),
        };
        Ok((stale, true, None))
    }
}

#[test]
fn debug_builds_name_the_rule_that_breaks_a_plan() {
    let result = Optimizer::with_rules(vec![Box::new(StaleSchema)], 1).optimize(scan());
    if !cfg!(debug_assertions) {
        result.unwrap();
        return;
    }
    let message = result.unwrap_err().to_string();
    for expected in [
        "Optimizer rule StaleSchema produced an invalid plan",
        "field 0 (a) stores type Utf8 but derives Int64 at Project",
        "--- plan before StaleSchema ---\nTableScan",
        "--- plan after StaleSchema ---\nProject",
    ] {
        assert!(message.contains(expected), "{expected}\n{message}");
    }
}

#[test]
fn rule_subsets_may_keep_binder_only_expressions() {
    let [a, ..] = fields();
    let one = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let plan = LogicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Eq,
            right: Box::new(Expr::ScalarSubquery(Box::new(one))),
            data_type: DataType::Boolean,
        },
    };
    // Only the complete pipeline must hand physical planning an optimized plan.
    let kept = Optimizer::with_rules(Vec::new(), 1).optimize(plan).unwrap();
    verify_plan(&kept, Phase::Bound).unwrap();
    let error = verify_plan(&kept, Phase::Optimized).unwrap_err();
    assert_eq!(
        error.kind,
        VerifyErrorKind::BinderOnly {
            construct: "scalar subquery"
        }
    );
    assert_eq!(error.path, "Filter > predicate");
}

#[test]
fn standard_optimizer_accepts_a_bound_plan() {
    let [a, b, _] = fields();
    let plan = LogicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Cast {
                expr: Box::new(col_ref(&b)),
                data_type: DataType::Int64,
            }),
            data_type: DataType::Boolean,
        },
    };
    let optimized = Optimizer::new().optimize(plan).unwrap();
    verify_plan(&optimized, Phase::Optimized).unwrap();
}

#[test]
fn verify_canonical_rejects_non_canonical_plan_and_accepts_canonicalized_plan() {
    let [a, ..] = fields();
    let non_canonical = LogicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::BinaryExpr {
            left: Box::new(Expr::Literal(ScalarValue::Int64(5))),
            op: BinaryOp::Lt,
            right: Box::new(col_ref(&a)),
            data_type: DataType::Boolean,
        },
    };
    verify_plan(&non_canonical, Phase::Bound).unwrap();
    let err = verify_canonical(&non_canonical).unwrap_err();
    assert!(
        err.reason.contains("literal on LHS"),
        "unexpected canonical error: {err}"
    );

    let (canonical, changed) = goose_optimizer::rules::Canonicalize
        .optimize(non_canonical)
        .unwrap();
    assert!(changed);
    verify_plan(&canonical, Phase::Bound).unwrap();
    verify_canonical(&canonical).unwrap();
}

#[test]
fn verify_each_explicit_mode_enforces_per_pass_plan_verification() {
    let err = Optimizer::with_rules(vec![Box::new(StaleSchema)], 1)
        .with_verify_each(true)
        .optimize(scan())
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("Optimizer rule StaleSchema produced an invalid plan"),
        "expected StaleSchema attribution under explicit with_verify_each(true): {msg}"
    );
}

#[test]
fn standard_optimizer_enforces_final_canonicality_and_allows_without_canonicalize() {
    let [a, ..] = fields();
    let non_canonical = LogicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::BinaryExpr {
            left: Box::new(Expr::Literal(ScalarValue::Int64(5))),
            op: BinaryOp::Lt,
            right: Box::new(col_ref(&a)),
            data_type: DataType::Boolean,
        },
    };
    let full = Optimizer::new()
        .with_verify_each(true)
        .optimize(non_canonical.clone())
        .unwrap();
    verify_plan(&full, Phase::Optimized).unwrap();
    verify_canonical(&full).unwrap();

    // Skipping `Canonicalize` must not fail the final canonical check.
    let skipped = Optimizer::new()
        .without_rule("Canonicalize")
        .with_verify_each(true)
        .optimize(non_canonical)
        .unwrap();
    verify_plan(&skipped, Phase::Optimized).unwrap();
}
