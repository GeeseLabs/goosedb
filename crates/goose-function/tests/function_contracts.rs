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

//! Contracts between the type checker, the registry metadata and the scalar kernels.
//!
//! - Every signature the type checker accepts has a kernel that never reports a type error.
//! - A function registered as total never errors on valid values of its checked input types.
//! - An expression classified as infallible never errors, even when evaluated eagerly.
//! - TRY_CAST agrees with CAST on success and yields a typed NULL on failure.

use std::collections::HashSet;

use goose_function::DictPolicy;
use goose_function::FuncRegistry;
use goose_function::FunctionError;
use goose_function::expr_is_infallible;
use goose_function::scalar_is_total;
use goose_function::type_check_expr;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_ir::days_from_civil;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DataRange;
use goose_vector::DictionaryVector;
use goose_vector::NullRange;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

type Eval = exn::Result<Vector, FunctionError>;

/// Representative input types. The type system has no INTERVAL, so BINARY takes its slot.
const TYPES: &[DataType] = &[
    DataType::Null,
    DataType::Boolean,
    DataType::Int8,
    DataType::Int16,
    DataType::Int32,
    DataType::Int64,
    DataType::UInt8,
    DataType::UInt16,
    DataType::UInt32,
    DataType::UInt64,
    DataType::Float32,
    DataType::Float64,
    DataType::Decimal(18, 2),
    DataType::Utf8,
    DataType::Date32,
    DataType::TimestampMicros,
    DataType::Binary,
    DataType::Variant,
];

/// Functions whose first argument is a JSON document when typed as text. Their behavior on
/// malformed JSON is a separate policy, so they only see well-formed documents here.
const JSON_DOCUMENT_FUNCS: &[ScalarFunc] = &[
    ScalarFunc::VariantGet,
    ScalarFunc::VariantGetStr,
    ScalarFunc::VariantGetField,
    ScalarFunc::VariantGetFieldStr,
    ScalarFunc::JsonExtract,
    ScalarFunc::JsonExtractString,
    ScalarFunc::JsonExtractScalar,
    ScalarFunc::ArrayElement,
    ScalarFunc::ArraySlice,
];

fn reg() -> &'static FuncRegistry {
    FuncRegistry::get()
}

fn json(text: &str) -> ScalarValue {
    ScalarValue::Variant(goose_ir::variant::parse_json(text).expect("valid JSON"))
}

fn json_texts() -> Vec<ScalarValue> {
    ["{\"a\":1}", "[1,\"x\",null]", "null", "\"s\"", "-1.5", "{}"]
        .map(|s| ScalarValue::Utf8(s.to_owned()))
        .to_vec()
}

fn decimal_extremes(p: u8, s: i8) -> Vec<ScalarValue> {
    let max = 10_i128.pow(u32::from(p)) - 1;
    let one = 10_i128.pow(s.unsigned_abs().into());
    [0, 1, -1, one, -one, max, -max]
        .map(|c| ScalarValue::Decimal128(c, p, s))
        .to_vec()
}

/// Extreme values of one type, always ending with a typed NULL.
fn corpus(dt: &DataType) -> Vec<ScalarValue> {
    use ScalarValue as V;
    macro_rules! ints {
        ($v:ident, $t:ty) => {
            [0, 1, <$t>::MIN, <$t>::MAX, (0 as $t).wrapping_sub(1)]
                .map(V::$v)
                .to_vec()
        };
    }
    let mut values = match dt {
        DataType::Null => Vec::new(),
        DataType::Boolean => vec![V::Boolean(true), V::Boolean(false)],
        DataType::Int8 => ints!(Int8, i8),
        DataType::Int16 => ints!(Int16, i16),
        DataType::Int32 => ints!(Int32, i32),
        DataType::Int64 => ints!(Int64, i64),
        DataType::UInt8 => ints!(UInt8, u8),
        DataType::UInt16 => ints!(UInt16, u16),
        DataType::UInt32 => ints!(UInt32, u32),
        DataType::UInt64 => ints!(UInt64, u64),
        DataType::Float32 => [0.0, -0.0, 1.0, -1.0, f32::NAN, f32::INFINITY]
            .into_iter()
            .chain([f32::NEG_INFINITY, f32::MIN, f32::MAX])
            .map(V::Float32)
            .collect(),
        DataType::Float64 => [0.0, -0.0, 1.0, -1.0, f64::NAN, f64::INFINITY]
            .into_iter()
            .chain([f64::NEG_INFINITY, f64::MIN, f64::MAX])
            .map(V::Float64)
            .collect(),
        DataType::Decimal(p, s) => decimal_extremes(*p, *s),
        DataType::Utf8 => ["", "abc", "ΟΣİ", "2024-02-29", "{\"a\":1}", "-1", "%_\\"]
            .map(|s| V::Utf8(s.to_owned()))
            .to_vec(),
        DataType::Date32 => vec![
            V::Date32(0),
            V::Date32(-1),
            V::Date32(days_from_civil(2024, 2, 29)),
            V::Date32(i32::MIN),
            V::Date32(i32::MAX),
        ],
        DataType::TimestampMicros => vec![
            V::TimestampMicros(0),
            V::TimestampMicros(-1),
            V::TimestampMicros(i64::from(days_from_civil(2024, 2, 29)) * 86_400_000_000),
            V::TimestampMicros(i64::MIN),
            V::TimestampMicros(i64::MAX),
        ],
        DataType::Binary => vec![
            V::Binary(Vec::new()),
            V::Binary(vec![0xff, 0]),
            V::Binary(b"abc".to_vec()),
        ],
        DataType::Variant => [
            "{\"a\":1}",
            "[1,\"x\",null]",
            "null",
            "\"s\"",
            "-1.5",
            "{}",
            "true",
        ]
        .map(json)
        .to_vec(),
        _ => unreachable!("unsupported DataType: {dt:?}"),
    };
    values.push(V::Null(dt.clone()));
    values
}

fn column(dt: &DataType, values: &[ScalarValue]) -> Vector {
    if *dt == DataType::Null {
        return Vector::new_null(DataType::Null, values.len());
    }
    Vector::from_scalars(dt, values).expect("column")
}

fn type_name(dt: &DataType) -> String {
    format!("c_{dt}").replace(|c: char| !c.is_ascii_alphanumeric(), "_")
}

fn schema_of(types: &[DataType]) -> Schema {
    Schema::new(
        types
            .iter()
            .map(|dt| Field::new(type_name(dt), dt.clone(), true))
            .collect(),
    )
}

/// Every row of the cartesian product of `corpora`, one vector per argument.
fn cartesian(types: &[DataType], corpora: &[Vec<ScalarValue>]) -> (Vec<Vector>, usize) {
    let rows: usize = corpora.iter().map(Vec::len).product();
    let mut columns = vec![Vec::with_capacity(rows); corpora.len()];
    for row in 0..rows {
        let mut rest = row;
        for (values, out) in corpora.iter().zip(&mut columns) {
            out.push(values[rest % values.len()].clone());
            rest /= values.len();
        }
    }
    let vectors = types
        .iter()
        .zip(&columns)
        .map(|(dt, v)| column(dt, v))
        .collect();
    (vectors, rows)
}

/// Kernels report an "expects a <type>" rejection as a type mismatch. Domain errors such
/// as "SQRT expects a non-negative argument" carry a value error code instead.
fn is_type_error(error: &FunctionError) -> bool {
    error.code == ErrorCode::TypeMismatch
}

fn signatures(arity: usize, types: &[DataType]) -> Vec<Vec<DataType>> {
    (0..arity).fold(vec![Vec::new()], |acc, _| {
        acc.into_iter()
            .flat_map(|prefix| {
                types.iter().map(move |t| {
                    let mut sig = prefix.clone();
                    sig.push(t.clone());
                    sig
                })
            })
            .collect()
    })
}

#[test]
fn accepted_signatures_have_kernels_and_honest_fallibility() {
    let schema = schema_of(TYPES);
    // DATE_BIN needs four arguments; probe that arity over the types it can coerce.
    let wide = [
        DataType::Null,
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::Date32,
        DataType::TimestampMicros,
    ];
    let narrow = [DataType::Null, DataType::Int64, DataType::Float64];
    let mut seen = HashSet::new();
    let mut violations = Vec::new();
    let mut accepted_funcs = HashSet::new();
    for &func in ScalarFunc::ALL {
        let sig = &reg()
            .scalar(func)
            .expect("every function is registered")
            .sig;
        let max = sig.max_args.unwrap_or(3);
        for arity in sig.min_args..=max.min(4).max(sig.min_args) {
            let types: &[DataType] = if arity > 4 {
                &narrow
            } else if arity > 3 {
                &wide
            } else {
                TYPES
            };
            if arity > 3 && sig.min_args <= 3 {
                continue;
            }
            for input in signatures(arity, types) {
                let args = input.iter().map(|dt| col(type_name(dt))).collect();
                let untyped = Expr::ScalarFunction {
                    func,
                    args,
                    data_type: DataType::Null,
                };
                let Ok(typed) = type_check_expr(untyped, &schema) else {
                    continue;
                };
                accepted_funcs.insert(func);
                let Expr::ScalarFunction {
                    func: kernel,
                    args,
                    data_type,
                } = &typed
                else {
                    panic!("{func}{input:?} type-checked to a non-function");
                };
                let checked: Vec<DataType> = args.iter().map(Expr::get_type).collect();
                if seen.insert(format!("{kernel}{checked:?}->{data_type}")) {
                    violations.extend(check_kernel(*kernel, &checked, data_type));
                }
            }
        }
    }
    let missing: Vec<_> = ScalarFunc::ALL
        .iter()
        .filter(|f| !accepted_funcs.contains(f))
        .collect();
    assert!(
        missing.is_empty(),
        "no accepted signature probed: {missing:?}"
    );
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// Evaluates one checked signature over the cartesian product of its extreme values,
/// returning its first contract violation.
fn check_kernel(func: ScalarFunc, types: &[DataType], out: &DataType) -> Option<String> {
    let total = scalar_is_total(func);
    let corpora: Vec<_> = types
        .iter()
        .enumerate()
        .map(|(i, dt)| {
            if i == 0 && *dt == DataType::Utf8 && JSON_DOCUMENT_FUNCS.contains(&func) {
                json_texts()
            } else {
                corpus(dt)
            }
        })
        .collect();
    let (vectors, rows) = cartesian(types, &corpora);
    let refs: Vec<&Vector> = vectors.iter().collect();
    let label = format!("{func}{types:?} -> {out} (total: {total})");
    let check = |result: Eval, row: &dyn Fn() -> String| match result {
        Err(error) if is_type_error(&error) => Some(format!(
            "{label} is accepted but its kernel rejects {}: {}",
            row(),
            error.message
        )),
        Err(error) if total => Some(format!("{label} fails on {}: {}", row(), error.message)),
        _ => None,
    };
    let batch = reg().eval_scalar(func, &refs, None, out, rows);
    let failed = batch.is_err();
    let batch_violation = check(batch, &|| "a batch".to_owned());
    // Constant folding takes separate paths; a failing batch is narrowed to its rows.
    if failed || rows <= 128 {
        for row in 0..rows {
            let args: Vec<ScalarValue> = vectors.iter().map(|v| v.get_scalar(row)).collect();
            let result = reg()
                .eval_scalar_func(func, &args, out)
                .map(|value| Vector::new_constant(value, 1));
            if let Some(violation) = check(result, &|| format!("{args:?}")) {
                return Some(violation);
            }
        }
    }
    batch_violation
}

/// Eagerly evaluates every node of a checked expression over `batch` columns.
fn eval(expr: &Expr, schema: &Schema, batch: &[Vector], rows: usize) -> Eval {
    let r = reg();
    let child = |e: &Expr| eval(e, schema, batch, rows);
    Ok(match expr {
        Expr::Column { name, .. } => {
            let index = schema.resolve_column(goose_ir::ColumnId::UNBOUND, None, name);
            batch[index.expect("column")].clone()
        }
        Expr::Literal(value) => Vector::new_constant(value.clone(), rows),
        Expr::Cast { expr, data_type } => r.eval_cast(&child(expr)?, None, data_type)?,
        Expr::TryCast { expr, data_type } => r.eval_try_cast(&child(expr)?, None, data_type)?,
        Expr::IsNull(expr) => goose_function::eval_is_null(&child(expr)?, false),
        Expr::IsNotNull(expr) => goose_function::eval_is_null(&child(expr)?, true),
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => r.eval_unary(*op, &child(expr)?, None, data_type)?,
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => r.eval_binary(*op, &child(left)?, &child(right)?, None, data_type)?,
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let args = args.iter().map(child).collect::<Result<Vec<_>, _>>()?;
            let refs: Vec<&Vector> = args.iter().collect();
            r.eval_scalar(*func, &refs, None, data_type, rows)?
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let operand = operand.as_deref().map(child).transpose()?;
            let mut arms = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                let mut when = child(when)?;
                if let Some(operand) = &operand {
                    when = r.eval_binary(BinaryOp::Eq, operand, &when, None, &DataType::Boolean)?;
                }
                arms.push((when, child(then)?));
            }
            let otherwise = else_expr.as_deref().map(child).transpose()?;
            let values: Vec<_> = (0..rows)
                .map(|row| {
                    arms.iter()
                        .find(|(w, _)| w.get_scalar(row) == ScalarValue::Boolean(true))
                        .map(|(_, t)| t)
                        .or(otherwise.as_ref())
                        .map_or(ScalarValue::Null(data_type.clone()), |v| v.get_scalar(row))
                })
                .collect();
            column(data_type, &values)
        }
        other => panic!("unsupported expression in contract matrix: {other:?}"),
    })
}

#[test]
fn infallible_exprs_never_error() {
    let schema = schema_of(TYPES);
    let c = |dt: &DataType| col(type_name(dt));
    let check = |e: Expr| type_check_expr(e, &schema).ok();
    let mut level1 = Vec::new();
    for a in TYPES {
        level1.extend([
            check(goose_ir::is_null(c(a))),
            check(goose_ir::is_not_null(c(a))),
        ]);
        level1.push(check(goose_ir::unary(UnaryOp::Not, c(a))));
        level1.push(check(goose_ir::unary(UnaryOp::BitNot, c(a))));
        for b in TYPES {
            for op in [
                BinaryOp::Eq,
                BinaryOp::Lt,
                BinaryOp::GtEq,
                BinaryOp::IsDistinctFrom,
                BinaryOp::IsNotDistinctFrom,
                BinaryOp::And,
                BinaryOp::Add,
                BinaryOp::Mul,
                BinaryOp::BitXor,
            ] {
                level1.push(check(goose_ir::binary(c(a), op, c(b))));
            }
            level1.push(check(goose_ir::cast(c(a), b.clone())));
            level1.push(check(goose_ir::try_cast(c(a), b.clone())));
            level1.push(check(goose_ir::scalar_fn(
                ScalarFunc::Coalesce,
                vec![c(a), c(b)],
            )));
        }
        for &func in ScalarFunc::ALL.iter().filter(|f| scalar_is_total(**f)) {
            level1.push(check(goose_ir::scalar_fn(func, vec![c(a)])));
            for b in [&DataType::Int64, &DataType::Utf8, a] {
                level1.push(check(goose_ir::scalar_fn(func, vec![c(a), c(b)])));
            }
        }
    }
    let infallible = |e: &Expr| expr_is_infallible(e, Some(&schema));
    let level1: Vec<Expr> = level1.into_iter().flatten().filter(infallible).collect();
    let predicates: Vec<&Expr> = level1
        .iter()
        .filter(|e| e.get_type() == DataType::Boolean)
        .collect();
    // Nest each infallible expression with a partner of the same type and a predicate.
    let mut nested = Vec::new();
    for (i, e) in level1.iter().enumerate() {
        let partner = level1[i + 1..]
            .iter()
            .find(|p| p.get_type() == e.get_type())
            .unwrap_or(e);
        let pred = predicates[i % predicates.len()];
        nested.extend([
            check(Expr::Case {
                operand: None,
                when_then: vec![(pred.clone(), e.clone())],
                else_expr: Some(Box::new(partner.clone())),
                data_type: DataType::Null,
            }),
            check(goose_ir::scalar_fn(
                ScalarFunc::Coalesce,
                vec![e.clone(), partner.clone()],
            )),
            check(goose_ir::binary(
                e.clone(),
                BinaryOp::IsDistinctFrom,
                partner.clone(),
            )),
            check(goose_ir::is_null(e.clone()).or(pred.clone())),
        ]);
    }
    let nested: Vec<Expr> = nested.into_iter().flatten().filter(infallible).collect();
    // Guard against a vacuous matrix: every construct family must contribute.
    for (what, present) in [
        (
            "comparison",
            level1
                .iter()
                .any(|e| matches!(e, Expr::BinaryExpr { op, .. } if op.is_comparison())),
        ),
        (
            "IS NULL",
            level1.iter().any(|e| matches!(e, Expr::IsNull(_))),
        ),
        (
            "IS DISTINCT FROM",
            level1.iter().any(|e| {
                matches!(
                    e,
                    Expr::BinaryExpr {
                        op: BinaryOp::IsDistinctFrom,
                        ..
                    }
                )
            }),
        ),
        (
            "COALESCE",
            level1.iter().any(|e| {
                matches!(
                    e,
                    Expr::ScalarFunction {
                        func: ScalarFunc::Coalesce,
                        ..
                    }
                )
            }),
        ),
        (
            "total function",
            level1.iter().any(
                |e| matches!(e, Expr::ScalarFunction { func, .. } if *func != ScalarFunc::Coalesce),
            ),
        ),
        (
            "lossless CAST",
            level1.iter().any(|e| matches!(e, Expr::Cast { .. })),
        ),
        (
            "CASE",
            nested.iter().any(|e| matches!(e, Expr::Case { .. })),
        ),
    ] {
        assert!(present, "no infallible {what} in the matrix");
    }

    // Each column cycles through its extremes at a different stride.
    let rows = 96;
    let batch: Vec<Vector> = TYPES
        .iter()
        .enumerate()
        .map(|(i, dt)| {
            let values = corpus(dt);
            let cells: Vec<_> = (0..rows)
                .map(|r| values[(r * (i + 1) + r / values.len()) % values.len()].clone())
                .collect();
            column(dt, &cells)
        })
        .collect();
    let mut violations = Vec::new();
    for expr in level1.iter().chain(&nested) {
        if let Err(error) = eval(expr, &schema, &batch, rows) {
            violations.push(format!("infallible {expr:?} failed: {}", error.message));
            continue;
        }
        // The constant folder sees every row as a one-row constant.
        for row in 0..rows {
            let constants: Vec<Vector> = batch
                .iter()
                .map(|v| Vector::new_constant(v.get_scalar(row), 1))
                .collect();
            if let Err(error) = eval(expr, &schema, &constants, 1) {
                let values: Vec<_> = batch.iter().map(|v| v.get_scalar(row)).collect();
                violations.push(format!(
                    "infallible {expr:?} failed on {values:?}: {}",
                    error.message
                ));
                break;
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn try_cast_and_decimal_roundtrip_identities() {
    let mut targets = TYPES.to_vec();
    targets.push(DataType::Decimal(38, 6));
    let adversarial: Vec<ScalarValue> = [
        "bad",
        "99999999999999999999999",
        "-99999999999999999999999",
        "NaN",
        "-inf",
        "1e400",
        " 42 ",
        "1.005",
        "1969-07-20",
        "0001-01-01",
        "2024-02-30",
        "true",
    ]
    .map(|s| ScalarValue::Utf8(s.to_owned()))
    .to_vec();
    let mut pairs = 0;
    for source in &targets {
        let mut values = corpus(source);
        if *source == DataType::Utf8 {
            values.extend(adversarial.iter().cloned());
        }
        if *source == DataType::Date32 {
            values.push(ScalarValue::Date32(days_from_civil(1900, 1, 1)));
        }
        let flat = column(source, &values);
        for target in &targets {
            let batch_cast = reg().eval_cast(&flat, None, target);
            let batch_try = reg().eval_try_cast(&flat, None, target);
            if !goose_ir::is_cast_supported(source, target) {
                assert_eq!(
                    batch_cast.unwrap_err().code,
                    goose_ir::ErrorCode::TypeMismatch,
                    "CAST {source} -> {target} must fail"
                );
                assert_eq!(
                    batch_try.unwrap_err().code,
                    goose_ir::ErrorCode::TypeMismatch,
                    "TRY_CAST {source} -> {target} must fail"
                );
                continue;
            }
            let batch_try = match batch_try {
                Ok(v) => v,
                Err(e) => panic!("TRY_CAST {source} -> {target} errored: {}", e.message),
            };
            let mut any_cast = false;
            for (row, value) in values.iter().enumerate() {
                let label = format!("CAST({value:?} AS {target})");
                let constant = Vector::new_constant(value.clone(), 1);
                let cast = reg()
                    .eval_cast(&constant, None, target)
                    .map(|v| v.get_scalar(0));
                let try_cast = reg()
                    .eval_try_cast(&constant, None, target)
                    .map(|v| v.get_scalar(0))
                    .unwrap_or_else(|e| panic!("TRY_{label} errored: {}", e.message));
                let single = column(source, std::slice::from_ref(value));
                let flat_try = reg()
                    .eval_try_cast(&single, None, target)
                    .unwrap_or_else(|e| panic!("flat TRY_{label} errored: {}", e.message))
                    .get_scalar(0);
                let expected = match &cast {
                    Ok(v) => {
                        any_cast = true;
                        v.clone()
                    }
                    Err(_) => ScalarValue::Null(target.clone()),
                };
                assert_eq!(
                    try_cast, expected,
                    "TRY_{label} disagrees with CAST {cast:?}"
                );
                assert_eq!(flat_try, expected, "flat TRY_{label}");
                assert_eq!(batch_try.get_scalar(row), expected, "batch TRY_{label}");
                if let Ok(batch) = &batch_cast {
                    assert_eq!(batch.get_scalar(row), expected, "batch {label}");
                }
            }
            pairs += usize::from(any_cast);
        }
    }
    assert!(pairs > TYPES.len() * 4, "only {pairs} cast pairs succeeded");

    for (p, s) in [(18, 2), (38, 6)] {
        let dt = DataType::Decimal(p, s);
        let mut values = decimal_extremes(p, s);
        values.push(ScalarValue::Decimal128(-123_456, p, s));
        values.push(ScalarValue::Null(dt.clone()));
        let flat = column(&dt, &values);
        let text = reg()
            .eval_cast(&flat, None, &DataType::Utf8)
            .expect("DECIMAL -> VARCHAR");
        let back = reg()
            .eval_cast(&text, None, &dt)
            .expect("VARCHAR -> DECIMAL");
        for (row, value) in values.iter().enumerate() {
            let rendered = reg()
                .eval_cast(
                    &Vector::new_constant(value.clone(), 1),
                    None,
                    &DataType::Utf8,
                )
                .expect("constant DECIMAL -> VARCHAR");
            let parsed = reg()
                .eval_cast(&rendered, None, &dt)
                .expect("constant round trip")
                .get_scalar(0);
            for (got, how) in [(&parsed, "constant"), (&back.get_scalar(row), "batch")] {
                assert!(
                    got == value && got.data_type() == dt,
                    "{how} {value:?} -> {rendered:?} -> {got:?}"
                );
            }
        }
    }
}

#[test]
fn registry_sql_metadata_invariants() {
    let r = reg();
    let internal: HashSet<ScalarFunc> = [
        ScalarFunc::ExtractYear,
        ScalarFunc::ExtractMonth,
        ScalarFunc::ExtractDay,
        ScalarFunc::ExtractEpoch,
        ScalarFunc::SamplePriority,
        ScalarFunc::MakeArray,
        ScalarFunc::ConcatStrict,
        ScalarFunc::Like,
        ScalarFunc::TimeBucket,
        ScalarFunc::DateParse,
        ScalarFunc::VariantGet,
        ScalarFunc::VariantGetStr,
        ScalarFunc::VariantGetField,
        ScalarFunc::VariantGetFieldStr,
        ScalarFunc::IsNullValue,
        ScalarFunc::JsonExtractString,
        ScalarFunc::JsonExtractScalar,
        ScalarFunc::QuantifiedArray,
        ScalarFunc::CurrentSetting,
    ]
    .into_iter()
    .collect();

    let mut expected_sql_order = Vec::new();
    for &func in ScalarFunc::ALL {
        let entry = r
            .scalar(func)
            .unwrap_or_else(|| panic!("missing scalar {func:?}"));
        let is_internal = internal.contains(&func);
        assert_eq!(entry.sql_callable, !is_internal, "{func:?} sql_callable");
        if is_internal {
            assert!(
                r.lookup_sql_scalar(entry.sig.name).is_none(),
                "internal {func:?} leaked into lookup_sql_scalar"
            );
        } else {
            expected_sql_order.push(func);
            assert_eq!(
                r.lookup_sql_scalar(entry.sig.name).map(|e| e.func),
                Some(func)
            );
            assert_eq!(
                r.lookup_sql_scalar(&entry.sig.name.to_ascii_lowercase())
                    .map(|e| e.func),
                Some(func)
            );
            for &alias in entry.aliases {
                assert_eq!(r.lookup_sql_scalar(alias).map(|e| e.func), Some(func));
                assert_eq!(
                    r.lookup_sql_scalar(&alias.to_ascii_lowercase())
                        .map(|e| e.func),
                    Some(func)
                );
            }
        }
    }

    let actual_sql_order: Vec<ScalarFunc> = r.sql_scalars().map(|e| e.func).collect();
    assert_eq!(actual_sql_order, expected_sql_order);

    for (alias, expected) in [
        ("CHAR_LENGTH", ScalarFunc::Length),
        ("INSTR", ScalarFunc::Strpos),
        ("REGEXP_LIKE", ScalarFunc::RegexpMatches),
        ("CEILING", ScalarFunc::Ceil),
        ("POW", ScalarFunc::Power),
        ("SUBSTR", ScalarFunc::Substring),
    ] {
        assert_eq!(
            r.lookup_sql_scalar(alias).map(|e| e.func),
            Some(expected),
            "scalar alias {alias}"
        );
    }

    let repeat = r.scalar(ScalarFunc::Repeat).unwrap();
    assert_eq!(repeat.sig.fixed_arity(), Some(2));
    assert!(repeat.sig.accepts_arity(2));
    assert!(!repeat.sig.accepts_arity(1));
    assert!(!repeat.sig.accepts_arity(3));

    let coalesce = r.scalar(ScalarFunc::Coalesce).unwrap();
    assert_eq!(coalesce.sig.fixed_arity(), None);
    assert!(!coalesce.sig.accepts_arity(0));
    assert!(coalesce.sig.accepts_arity(1));
    assert!(coalesce.sig.accepts_arity(8));

    // Aggregate SQL lookups and internal exclusion.
    assert_eq!(
        r.lookup_sql_aggregate("stddev_samp").map(|d| d.func),
        Some(AggFunc::StddevSamp)
    );
    assert!(
        !r.sql_aggregates()
            .any(|d| d.func == AggFunc::StddevSampCentered)
    );
    for (alias, expected) in [
        ("VARIANCE", AggFunc::VarSamp),
        ("SKEWNESS", AggFunc::SkewnessSamp),
        ("KURTOSIS", AggFunc::KurtosisSamp),
        ("STDDEV", AggFunc::StddevSamp),
        ("EVERY", AggFunc::BoolAnd),
        ("MAX_BY", AggFunc::ArgMax),
        ("MIN_BY", AggFunc::ArgMin),
        ("LISTAGG", AggFunc::StringAgg),
        ("JSON_ARRAYAGG", AggFunc::ArrayAgg),
    ] {
        assert_eq!(
            r.lookup_sql_aggregate(alias).map(|d| d.func),
            Some(expected),
            "agg alias {alias}"
        );
        assert_eq!(
            r.lookup_sql_aggregate(&alias.to_ascii_lowercase())
                .map(|d| d.func),
            Some(expected)
        );
    }

    // Window SQL lookups and aliases.
    for (alias, expected) in [
        ("STDDEV", WindowFunc::StddevSamp),
        ("SKEWNESS", WindowFunc::SkewnessSamp),
        ("KURTOSIS", WindowFunc::KurtosisSamp),
        ("ROW_NUMBER", WindowFunc::RowNumber),
        ("ntile", WindowFunc::Ntile),
    ] {
        assert_eq!(
            r.lookup_sql_window(alias).map(|d| d.func),
            Some(expected),
            "window {alias}"
        );
    }

    let names: HashSet<&'static str> = r.sql_function_names().collect();
    assert!(names.contains("SUBSTR"));
    assert!(names.contains("VARIANCE"));
    assert!(names.contains("ROW_NUMBER"));
    assert!(names.contains("COUNT_IF"));
    assert!(names.contains("CURRENT_SETTING"));
    assert!(
        r.lookup_sql_aggregate("percentile_cont")
            .unwrap()
            .supports_within_group
    );
    assert!(
        r.lookup_sql_aggregate("mode")
            .unwrap()
            .supports_within_group
    );
    assert!(!r.lookup_sql_aggregate("sum").unwrap().supports_within_group);
    assert!(
        r.lookup_sql_aggregate("array_agg")
            .unwrap()
            .supports_order_by
    );
    assert!(r.lookup_sql_aggregate("array_agg").unwrap().supports_limit);
    assert!(
        r.lookup_sql_aggregate("string_agg")
            .unwrap()
            .supports_order_by
    );
    assert!(!r.lookup_sql_aggregate("string_agg").unwrap().supports_limit);
    for hidden in [
        "EXTRACT_YEAR",
        "SAMPLE_PRIORITY",
        "||",
        "TIME_BUCKET",
        "VARIANT_GET",
        "IS_NULL_VALUE",
        "JSON_EXTRACT_SCALAR",
    ] {
        assert!(!names.contains(hidden), "internal name {hidden} leaked");
    }
}

#[test]
fn concat_ws_dictionary_execution_matches_flat_across_nulls_and_selection() {
    let r = reg();
    assert_eq!(
        r.scalar(ScalarFunc::ConcatWs).unwrap().dict_policy,
        DictPolicy::Strict
    );
    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("-".into()),
            ScalarValue::Utf8("::".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let len = 10;
    let dict_sep = Vector::Dictionary(DictionaryVector {
        values: std::sync::Arc::new(dict_vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 0, 1, 0, 2, 1, 0, 1]),
        nulls: Some(Bitmap::from_bools(&[
            true, true, true, false, true, true, true, false, true, true,
        ])),
    });
    let flat_sep = Vector::Flat(dict_sep.to_flat());
    let arg_a = Vector::new_constant(ScalarValue::Utf8("alpha".into()), len);
    let arg_b = Vector::new_constant(ScalarValue::Utf8("beta".into()), len);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, true, true, false, true, true, true, true, false,
    ]));

    // Multi-arg with active mask: preserves Dictionary encoding and matches flat row-for-row.
    let dict_out = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&dict_sep, &arg_a, &arg_b],
            Some(&active),
            &DataType::Utf8,
            len,
        )
        .unwrap();
    assert!(
        matches!(dict_out, Vector::Dictionary(_)),
        "expected dictionary output for CONCAT_WS"
    );
    let flat_out = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&flat_sep, &arg_a, &arg_b],
            Some(&active),
            &DataType::Utf8,
            len,
        )
        .unwrap();
    for row in 0..len {
        assert_eq!(
            dict_out.get_scalar(row),
            flat_out.get_scalar(row),
            "row {row}"
        );
    }

    // Single-arg CONCAT_WS(dict_sep): separator only yields "" when non-null and NULL when null.
    let single_dict = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&dict_sep],
            None,
            &DataType::Utf8,
            len,
        )
        .unwrap();
    assert!(matches!(single_dict, Vector::Dictionary(_)));
    let single_flat = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&flat_sep],
            None,
            &DataType::Utf8,
            len,
        )
        .unwrap();
    for row in 0..len {
        assert_eq!(
            single_dict.get_scalar(row),
            single_flat.get_scalar(row),
            "single-arg row {row}"
        );
    }

    // Null constant in remaining arguments falls back cleanly and matches flat.
    let null_arg = Vector::new_null(DataType::Utf8, len);
    let with_null_dict = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&dict_sep, &arg_a, &null_arg, &arg_b],
            None,
            &DataType::Utf8,
            len,
        )
        .unwrap();
    let with_null_flat = r
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&flat_sep, &arg_a, &null_arg, &arg_b],
            None,
            &DataType::Utf8,
            len,
        )
        .unwrap();
    for row in 0..len {
        assert_eq!(
            with_null_dict.get_scalar(row),
            with_null_flat.get_scalar(row),
            "null-rest row {row}"
        );
    }
}

#[test]
fn eval_range_distinct_routes_through_registry() {
    let r = reg();
    let low = DataRange::Int64(NullRange::non_null((1, 5)));
    let high = DataRange::Int64(NullRange::non_null((10, 20)));
    let single_five = DataRange::Int64(NullRange::non_null((5, 5)));
    let all_null = DataRange::Int64(NullRange::all_null());

    // Disjoint non-null ranges: IS DISTINCT FROM is always true; IS NOT DISTINCT FROM is always
    // false.
    let disjoint_dist = r
        .eval_range_binary(BinaryOp::IsDistinctFrom, &low, &high, &DataType::Boolean)
        .expect("IsDistinctFrom registered in BinaryOpEntry");
    assert_eq!(
        disjoint_dist,
        DataRange::Boolean(NullRange::non_null((true, true)))
    );
    let disjoint_ndist = r
        .eval_range_binary(BinaryOp::IsNotDistinctFrom, &low, &high, &DataType::Boolean)
        .expect("IsNotDistinctFrom registered in BinaryOpEntry");
    assert_eq!(
        disjoint_ndist,
        DataRange::Boolean(NullRange::non_null((false, false)))
    );

    // Identical non-null singletons and all-null pairs are never distinct.
    assert_eq!(
        r.eval_range_binary(
            BinaryOp::IsDistinctFrom,
            &single_five,
            &single_five,
            &DataType::Boolean
        ),
        Some(DataRange::Boolean(NullRange::non_null((false, false))))
    );
    assert_eq!(
        r.eval_range_binary(
            BinaryOp::IsNotDistinctFrom,
            &all_null,
            &all_null,
            &DataType::Boolean
        ),
        Some(DataRange::Boolean(NullRange::non_null((true, true))))
    );
    assert_eq!(
        r.eval_range_binary(
            BinaryOp::IsDistinctFrom,
            &low,
            &all_null,
            &DataType::Boolean
        ),
        Some(DataRange::Boolean(NullRange::non_null((true, true))))
    );
}
