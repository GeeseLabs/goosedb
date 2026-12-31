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

//! Structural plan verification through the public IR API.

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_ir::verify::ExprTypeOracle;
use goose_ir::verify::Phase;
use goose_ir::verify::VerifyErrorKind;

fn fields() -> [Field; 2] {
    [
        Field::new("a", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("b", DataType::Int64, true).with_id(ColumnId(2)),
    ]
}

fn scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(fields().to_vec())))
}

fn gt(left: Expr, right: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op: BinaryOp::Gt,
        right: Box::new(right),
        data_type: DataType::Boolean,
    }
}

fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}

fn project(input: LogicalPlan, exprs: Vec<Expr>, schema: Vec<Field>) -> LogicalPlan {
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: Schema::new(schema),
    }
}

fn kind(plan: &LogicalPlan, phase: Phase) -> VerifyErrorKind {
    plan.verify(phase).expect_err("plan must be rejected").kind
}

fn valid() -> LogicalPlan {
    let [a, b] = fields();
    project(
        filter(scan(), gt(col_ref(&a), lit(1i64))),
        vec![col_ref(&a), col_ref(&b)],
        vec![a.clone(), b.clone()],
    )
}

struct NoTypes;

impl ExprTypeOracle for NoTypes {
    fn derive_type(&self, _: &Expr) -> Result<Option<DataType>, IrError> {
        Ok(None)
    }
}

#[test]
fn bound_plan_verifies_in_both_phases() {
    let plan = valid();
    plan.verify(Phase::Bound).unwrap();
    plan.verify(Phase::Optimized).unwrap();
    let report = plan.verify_with(Phase::Bound, &NoTypes).unwrap();
    assert!(report.correlated.is_empty(), "{report:?}");
}

#[test]
fn rejects_unbound_references_and_schema_column_id_violations() {
    let plan = filter(scan(), gt(col_typed(None, "a", DataType::Int64), lit(1i64)));
    let error = plan.verify(Phase::Bound).unwrap_err();
    assert_eq!(error.path, "Filter > predicate");
    assert_eq!(
        error.kind,
        VerifyErrorKind::UnresolvedColumn {
            column: "a#0".into(),
        }
    );

    let unbound_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![Field::new("a", DataType::Int64, false)]),
    ));
    assert_eq!(
        kind(&unbound_scan, Phase::Bound),
        VerifyErrorKind::UnboundSchemaColumn {
            index: 0,
            name: "a".into(),
        }
    );

    let [a, _] = fields();
    let dup_project = project(
        scan(),
        vec![col_ref(&a), col_ref(&a)],
        vec![a.clone(), a.clone()],
    );
    assert_eq!(
        kind(&dup_project, Phase::Bound),
        VerifyErrorKind::DuplicateSchemaColumnId {
            index: 1,
            name: "a".into(),
            id: a.column_id(),
        }
    );

    // Even a semi join whose output schema only keeps the left side must reject
    // duplicate ColumnIds across its left and right inputs.
    let dup_semi = LogicalPlan::Join {
        left: Box::new(scan()),
        right: Box::new(scan()),
        kind: JoinType::LeftSemi.into(),
        condition: None,
        schema: Schema::new(fields().to_vec()),
    };
    assert_eq!(
        kind(&dup_semi, Phase::Bound),
        VerifyErrorKind::DuplicateSchemaColumnId {
            index: 2,
            name: "a".into(),
            id: a.column_id(),
        }
    );
}

#[test]
fn rejects_stale_operator_type() {
    let [a, _] = fields();
    let mut predicate = gt(col_ref(&a), lit(1i64));
    if let Expr::BinaryExpr { data_type, .. } = &mut predicate {
        *data_type = DataType::Int64;
    }
    let error = filter(scan(), predicate).verify(Phase::Bound).unwrap_err();
    assert_eq!(error.path, "Filter > predicate");
    assert!(matches!(
        error.kind,
        VerifyErrorKind::ExprType {
            stored: DataType::Int64,
            derived: DataType::Boolean,
            ..
        }
    ));
}

#[test]
fn rejects_stale_column_type_and_unknown_columns() {
    let [a, _] = fields();
    let stale_a = goose_ir::col_with_id(a.column_id(), None, "a", DataType::Int32);
    let plan = filter(scan(), gt(stale_a, lit(1i32)));
    assert_eq!(
        kind(&plan, Phase::Bound),
        VerifyErrorKind::ColumnType {
            column: "a#1".into(),
            stored: DataType::Int32,
            resolved: DataType::Int64,
        }
    );
    let missing = Field::new("z", DataType::Int64, true).with_id(ColumnId(9));
    let plan = filter(scan(), gt(col_ref(&missing), lit(1i64)));
    assert_eq!(
        kind(&plan, Phase::Bound),
        VerifyErrorKind::UnresolvedColumn {
            column: "z#9".into()
        }
    );
}

#[test]
fn rejects_stale_project_schema() {
    let [a, b] = fields();
    let wrong_type = project(
        scan(),
        vec![col_ref(&a)],
        vec![Field::new("a", DataType::Utf8, false).with_id(a.column_id())],
    );
    assert_eq!(
        kind(&wrong_type, Phase::Bound),
        VerifyErrorKind::SchemaType {
            index: 0,
            name: "a".into(),
            stored: DataType::Utf8,
            derived: DataType::Int64,
        }
    );
    let too_wide = project(scan(), vec![col_ref(&a)], vec![a.clone(), b.clone()]);
    assert_eq!(
        kind(&too_wide, Phase::Bound),
        VerifyErrorKind::SchemaWidth {
            stored: 2,
            derived: 1
        }
    );
    // A stored field may be less strict than derived, never stricter.
    let relaxed = project(
        scan(),
        vec![col_ref(&a)],
        vec![a.clone().with_nullable(true)],
    );
    relaxed.verify(Phase::Bound).unwrap();
    let strict = project(
        scan(),
        vec![col_ref(&b)],
        vec![b.clone().with_nullable(false)],
    );
    assert_eq!(
        kind(&strict, Phase::Bound),
        VerifyErrorKind::SchemaNullability {
            index: 0,
            name: "b".into()
        }
    );
}

#[test]
fn rejects_non_boolean_predicates() {
    let [a, b] = fields();
    let plan = filter(scan(), col_ref(&a));
    assert_eq!(
        kind(&plan, Phase::Bound),
        VerifyErrorKind::NonBooleanPredicate {
            data_type: DataType::Int64
        }
    );
    let right = LogicalPlan::TableScan(TableScanSpec::new(
        "u",
        Schema::new(vec![
            Field::new("a", DataType::Int64, false).with_id(ColumnId(3)),
            Field::new("b", DataType::Int64, true).with_id(ColumnId(4)),
        ]),
    ));
    let join = LogicalPlan::Join {
        left: Box::new(scan()),
        right: Box::new(right),
        kind: JoinType::LeftSemi.into(),
        condition: Some(col_ref(&a).eq(col_ref(&b)).and(col_ref(&b))),
        schema: Schema::new(fields().to_vec()),
    };
    let error = join.verify(Phase::Bound).unwrap_err();
    assert_eq!(error.path, "Join(LeftSemi) > condition");
}

#[test]
fn rejects_incomparable_join_keys() {
    let [a, _] = fields();
    let flag = Field::new("s", DataType::Boolean, true).with_id(ColumnId(3));
    let right = LogicalPlan::TableScan(TableScanSpec::new("u", Schema::new(vec![flag.clone()])));
    let join = LogicalPlan::Join {
        left: Box::new(scan()),
        right: Box::new(right),
        kind: JoinType::LeftSemi.into(),
        condition: Some(col_ref(&a).eq(col_ref(&flag))),
        schema: Schema::new(fields().to_vec()),
    };
    assert_eq!(
        kind(&join, Phase::Bound),
        VerifyErrorKind::IncomparableKeys {
            left: DataType::Int64,
            right: DataType::Boolean,
        }
    );
}

#[test]
fn rejects_dangling_and_cyclic_cte_references() {
    let schema = Schema::new(fields().to_vec());
    let cte_ref = |id| LogicalPlan::CteRef {
        id,
        schema: schema.clone(),
    };
    assert_eq!(
        kind(&cte_ref(7), Phase::Bound),
        VerifyErrorKind::DanglingCteRef { id: 7 }
    );
    let defined = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 7,
            plan: scan(),
        }],
        body: Box::new(cte_ref(7)),
    };
    defined.verify(Phase::Bound).unwrap();
    // A definition may only use the definitions before it.
    let forward = LogicalPlan::WithCtes {
        ctes: vec![
            CteDef {
                materialized: false,
                id: 1,
                plan: cte_ref(2),
            },
            CteDef {
                materialized: false,
                id: 2,
                plan: scan(),
            },
        ],
        body: Box::new(cte_ref(1)),
    };
    let error = forward.verify(Phase::Bound).unwrap_err();
    assert_eq!(error.kind, VerifyErrorKind::CteCycle { id: 2 });
    assert_eq!(error.path, "WithCtes > cte[1]:CteRef(2)");
}

#[test]
fn rejects_union_width_and_type_mismatches() {
    let [a, b] = fields();
    let narrow = project(scan(), vec![col_ref(&a)], vec![a.clone()]);
    let union = LogicalPlan::Union {
        inputs: vec![scan(), narrow],
        schema: Schema::new(vec![a.clone(), b.clone()]),
    };
    let error = union.verify(Phase::Bound).unwrap_err();
    assert_eq!(
        error.kind,
        VerifyErrorKind::InputWidth {
            input: 1,
            expected: 2,
            actual: 1
        }
    );
    assert_eq!(error.path, "Union");
    let text = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("a", DataType::Utf8, false).with_id(ColumnId(3)),
            Field::new("b", DataType::Int64, true).with_id(ColumnId(4)),
        ]),
        rows: vec![],
    };
    let union = LogicalPlan::Union {
        inputs: vec![scan(), text],
        schema: Schema::new(vec![a, b]),
    };
    assert_eq!(
        kind(&union, Phase::Bound),
        VerifyErrorKind::InputType {
            input: 1,
            index: 0,
            expected: DataType::Int64,
            actual: DataType::Utf8,
        }
    );
}

#[test]
fn rejects_values_rows_that_do_not_fit_the_schema() {
    let schema = Schema::new(vec![
        Field::new("v", DataType::Int64, false).with_id(ColumnId(1)),
    ]);
    let values = |rows| LogicalPlan::Values {
        schema: schema.clone(),
        rows,
    };
    values(vec![vec![ScalarValue::Int64(1)]])
        .verify(Phase::Bound)
        .unwrap();
    assert_eq!(
        kind(&values(vec![vec![]]), Phase::Bound),
        VerifyErrorKind::ValuesWidth {
            row: 0,
            expected: 1,
            actual: 0
        }
    );
    assert_eq!(
        kind(&values(vec![vec![ScalarValue::Int32(1)]]), Phase::Bound),
        VerifyErrorKind::ValuesType {
            row: 0,
            index: 0,
            expected: DataType::Int64,
            actual: DataType::Int32,
        }
    );
    assert_eq!(
        kind(
            &values(vec![vec![ScalarValue::Null(DataType::Int64)]]),
            Phase::Bound
        ),
        VerifyErrorKind::ValuesNull { row: 0, index: 0 }
    );
}

#[test]
fn optimized_phase_rejects_binder_only_expressions() {
    let [a, _] = fields();
    let one = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("v", DataType::Int64, false).with_id(ColumnId(3)),
        ]),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let plan = filter(scan(), gt(col_ref(&a), Expr::ScalarSubquery(Box::new(one))));
    plan.verify(Phase::Bound).unwrap();
    assert_eq!(
        kind(&plan, Phase::Optimized),
        VerifyErrorKind::BinderOnly {
            construct: "scalar subquery"
        }
    );
}

#[test]
fn outer_references_resolve_against_the_enclosing_scope() {
    let [a, _] = fields();
    let outer = |name: &str, depth| Expr::OuterColumn {
        id: a.column_id(),
        qualifier: None,
        name: name.into(),
        data_type: DataType::Int64,
        nullable: false,
        depth,
    };
    let exists = |depth| {
        filter(
            scan(),
            Expr::Exists {
                subquery: Box::new(filter(
                    LogicalPlan::Values {
                        schema: Schema::new(vec![
                            Field::new("v", DataType::Int64, false).with_id(ColumnId(3)),
                        ]),
                        rows: vec![],
                    },
                    gt(outer("a", depth), lit(1i64)),
                )),
                negated: false,
            },
        )
    };
    exists(1).verify(Phase::Bound).unwrap();
    assert_eq!(
        kind(&exists(2), Phase::Bound),
        VerifyErrorKind::UnresolvedColumn {
            column: "a#1".into()
        }
    );

    // `LATERAL` joins emit `Expr::OuterColumn` in the join's right subtree referencing the left
    // input (`depth = 1`), and must record the reference as correlated in `Phase::Bound` while
    // rejecting it in `Phase::Optimized` or when `depth` / stored type is out of bounds.
    let v_field = Field::new("v", DataType::Int64, false).with_id(ColumnId(10));
    let right_base = LogicalPlan::Values {
        schema: Schema::new(vec![v_field.clone()]),
        rows: vec![],
    };
    let lateral_join = |pred_expr: Expr| LogicalPlan::Join {
        left: Box::new(scan()),
        right: Box::new(filter(right_base.clone(), pred_expr)),
        kind: JoinType::Left.into(),
        condition: None,
        schema: Schema::new(vec![
            fields()[0].clone(),
            fields()[1].clone(),
            v_field.clone().with_nullable(true),
        ]),
    };

    let bound_lateral = lateral_join(gt(outer("a", 1), lit(0i64)));
    let report = bound_lateral.verify_with(Phase::Bound, &NoTypes).unwrap();
    assert_eq!(report.correlated.len(), 1);
    assert_eq!(report.correlated[0].column, "a#1");
    assert_eq!(
        kind(&bound_lateral, Phase::Optimized),
        VerifyErrorKind::BinderOnly {
            construct: "outer column reference"
        }
    );
    assert_eq!(
        kind(&lateral_join(gt(outer("a", 0), lit(0i64))), Phase::Bound),
        VerifyErrorKind::UnresolvedColumn {
            column: "a#1".into()
        }
    );
    assert_eq!(
        kind(&lateral_join(gt(outer("a", 2), lit(0i64))), Phase::Bound),
        VerifyErrorKind::UnresolvedColumn {
            column: "a#1".into()
        }
    );
    let wrong_type_outer = Expr::OuterColumn {
        id: a.column_id(),
        qualifier: None,
        name: "a".into(),
        data_type: DataType::Int32,
        nullable: false,
        depth: 1,
    };
    assert_eq!(
        kind(&lateral_join(gt(wrong_type_outer, lit(0i32))), Phase::Bound),
        VerifyErrorKind::ColumnType {
            column: "a#1".into(),
            stored: DataType::Int32,
            resolved: DataType::Int64,
        }
    );
}
