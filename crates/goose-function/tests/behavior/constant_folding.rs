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
use goose_function::kernels::cast_vector;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Vector;

fn fold(expr: &Expr) -> Option<ScalarValue> {
    FuncRegistry::get().eval_constant_expr(expr)
}

fn null(dt: DataType) -> Expr {
    lit(ScalarValue::Null(dt))
}

fn failing() -> Expr {
    Expr::BinaryExpr {
        left: Box::new(lit(1i64)),
        op: BinaryOp::Mod,
        right: Box::new(lit(0i64)),
        data_type: DataType::Int64,
    }
}

fn case(
    operand: Option<Expr>,
    when_then: Vec<(Expr, Expr)>,
    else_expr: Option<Expr>,
    dt: DataType,
) -> Expr {
    Expr::Case {
        operand: operand.map(Box::new),
        when_then,
        else_expr: else_expr.map(Box::new),
        data_type: dt,
    }
}

#[test]
fn case_folds_to_its_first_true_arm() {
    let text = |v: &str| Some(ScalarValue::from(v));
    let searched = |conditions: [Expr; 2], otherwise: Option<Expr>| {
        let [first, second] = conditions;
        let arms = vec![(first, lit("first")), (second, lit("second"))];
        fold(&case(None, arms, otherwise, DataType::Utf8))
    };
    let unknown = || null(DataType::Boolean);
    assert_eq!(searched([lit(true), lit(true)], None), text("first"));
    assert_eq!(searched([lit(false), lit(true)], None), text("second"));
    assert_eq!(searched([unknown(), lit(true)], None), text("second"));
    assert_eq!(
        searched([unknown(), lit(false)], Some(lit("else"))),
        text("else")
    );
    assert_eq!(
        searched([unknown(), lit(false)], None),
        Some(ScalarValue::Null(DataType::Utf8))
    );

    let simple = |operand: Expr| {
        let arms = vec![
            (lit(1i64), lit("one")),
            (null(DataType::Int64), lit("null")),
        ];
        fold(&case(
            Some(operand),
            arms,
            Some(lit("else")),
            DataType::Utf8,
        ))
    };
    assert_eq!(simple(lit(1i64)), text("one"));
    assert_eq!(simple(lit(2i64)), text("else"));
    // NULL equals nothing, not even NULL.
    assert_eq!(simple(null(DataType::Int64)), text("else"));
}

#[test]
fn case_evaluates_only_the_arm_that_wins() {
    let int = |v: i64| Some(ScalarValue::Int64(v));
    assert_eq!(fold(&failing()), None);
    let arms = |first: Expr| vec![(first, lit(7i64)), (lit(true), failing())];
    assert_eq!(
        fold(&case(None, arms(lit(true)), None, DataType::Int64)),
        int(7)
    );
    assert_eq!(
        fold(&case(None, arms(lit(false)), None, DataType::Int64)),
        None
    );
    let guarded = vec![(lit(true), lit(3i64))];
    assert_eq!(
        fold(&case(None, guarded, Some(failing()), DataType::Int64)),
        int(3)
    );

    // A column anywhere on the path taken keeps the expression.
    for expr in [
        case(None, vec![(col("b"), lit(1i64))], None, DataType::Int64),
        case(None, vec![(lit(true), col("x"))], None, DataType::Int64),
        case(
            Some(col("x")),
            vec![(lit(1i64), lit(1i64))],
            None,
            DataType::Int64,
        ),
    ] {
        assert_eq!(fold(&expr), None, "{expr:?}");
    }
}

#[test]
fn case_converts_the_result_to_its_own_type() {
    let expr = case(
        None,
        vec![(lit(true), lit(7i32))],
        None,
        DataType::Decimal(10, 2),
    );
    let source = Vector::new_constant(ScalarValue::Int32(7), 1);
    let expected = cast_vector(&source, &DataType::Decimal(10, 2))
        .unwrap()
        .get_scalar(0);
    assert_eq!(fold(&expr), Some(expected));
}

#[test]
fn between_follows_three_valued_logic() {
    let value = |v: Option<i64>| v.map_or_else(|| null(DataType::Int64), lit);
    let choices = [None, Some(1), Some(2), Some(3)];
    for v in choices {
        for low in choices {
            for high in choices {
                let above = v.zip(low).map(|(v, low)| v >= low);
                let below = v.zip(high).map(|(v, high)| v <= high);
                let within = match (above, below) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                for negated in [false, true] {
                    let expr = Expr::Between {
                        expr: Box::new(value(v)),
                        negated,
                        low: Box::new(value(low)),
                        high: Box::new(value(high)),
                    };
                    let expected = within.map_or(ScalarValue::Null(DataType::Boolean), |hit| {
                        ScalarValue::Boolean(hit != negated)
                    });
                    assert_eq!(fold(&expr), Some(expected), "{expr:?}");
                }
            }
        }
    }
    for (v, low, high) in [
        (col("x"), lit(1i64), lit(2i64)),
        (lit(1i64), col("x"), lit(2i64)),
        (lit(1i64), lit(2i64), failing()),
    ] {
        let expr = Expr::Between {
            expr: Box::new(v),
            negated: false,
            low: Box::new(low),
            high: Box::new(high),
        };
        assert_eq!(fold(&expr), None, "{expr:?}");
    }
}
