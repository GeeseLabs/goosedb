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

use std::sync::Arc;

use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::operators::filter::FilterOp;
use goose_exec::operators::project::ProjectOp;
use goose_exec::test_utils::expr_compile::ExprCompiler;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::operators::project::eval_lane_outputs;
use goose_exec::test_utils::primitives::lane_ir::eval_lane_expr_host;
use goose_exec::test_utils::primitives::lane_ir::eval_lane_filter_host;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_ir::unary;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn assert_vec_parity(expr: &Expr, batch: &RowVector) {
    let compiled = ExprCompiler::compile_one(expr, &batch.schema, None).expect("compile expr");
    let expected = compiled
        .eval_one(batch, batch.selection.as_ref())
        .expect("oracle eval");
    let actual = eval_lane_expr_host(expr, batch).expect("lane host eval");
    assert_eq!(actual.len(), expected.len(), "length mismatch for {expr}");
    assert_eq!(
        actual.data_type(),
        expected.data_type(),
        "type mismatch for {expr}"
    );
    match &batch.selection {
        Some(sel) => {
            for row in sel.iter_selected() {
                assert_eq!(
                    actual.get_scalar(row),
                    expected.get_scalar(row),
                    "row {row} mismatch for {expr}"
                );
            }
        }
        None => {
            for row in 0..batch.num_rows {
                assert_eq!(
                    actual.get_scalar(row),
                    expected.get_scalar(row),
                    "row {row} mismatch for {expr}"
                );
            }
        }
    }
}

fn assert_filter_parity(predicate: &Expr, batch: &RowVector) {
    let compiled =
        ExprCompiler::compile_filter(predicate, &batch.schema, None).expect("compile filter");
    let expected = compiled
        .eval_filter_with_active(batch, batch.selection.as_ref())
        .expect("oracle filter");
    let actual = eval_lane_filter_host(predicate, batch).expect("lane host filter");
    assert_eq!(
        actual.to_indices(),
        expected.to_indices(),
        "filter mismatch for {predicate}"
    );
}

fn multi_type_batch(rows: usize) -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
        Field::new("dt", DataType::Date32, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("phone", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("v", DataType::Variant, true),
        Field::new("n", DataType::Null, true),
    ]));

    let mut b_vals = Vec::with_capacity(rows);
    let mut i32_vals = Vec::with_capacity(rows);
    let mut i64_vals = Vec::with_capacity(rows);
    let mut u32_vals = Vec::with_capacity(rows);
    let mut f32_vals = Vec::with_capacity(rows);
    let mut f64_vals = Vec::with_capacity(rows);
    let mut d_vals = Vec::with_capacity(rows);
    let mut dt_vals = Vec::with_capacity(rows);
    let mut s_vals = Vec::with_capacity(rows);
    let mut phone_vals = Vec::with_capacity(rows);
    let mut bin_vals = Vec::with_capacity(rows);
    let mut v_vals = Vec::with_capacity(rows);
    let n_vals = vec![ScalarValue::Null(DataType::Null); rows];

    let words = [
        "Alpha-01",
        "bravo_22",
        "Charlie-33-longer-than-inline-12-bytes",
        "delta",
        "élan_utf8_prefix",
    ];
    let phones = ["13-555-0100", "31-555-0200", "23-555-0300", "99-555-0400"];

    for r in 0..rows {
        let is_null_row = r % 11 == 0;
        b_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(r % 2 == 0)
        });
        i32_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Int32)
        } else {
            ScalarValue::Int32((r as i32) - 50)
        });
        i64_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((r as i64) * 3 - 10)
        });
        u32_vals.push(if is_null_row {
            ScalarValue::Null(DataType::UInt32)
        } else {
            ScalarValue::UInt32((r as u32) + 1)
        });
        f32_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Float32)
        } else {
            ScalarValue::Float32((r as f32) * 0.5 - 3.25)
        });
        f64_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Float64)
        } else {
            ScalarValue::Float64((r as f64) * 1.25 - 7.5)
        });
        d_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Decimal(10, 2))
        } else {
            ScalarValue::Decimal128((r as i128) * 105 - 500, 10, 2)
        });
        dt_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(19_000 + (r as i32))
        });
        s_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(words[r % words.len()].to_owned())
        });
        phone_vals.push(if r % 13 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(phones[r % phones.len()].to_owned())
        });
        bin_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Binary)
        } else {
            ScalarValue::Binary(vec![(r % 251) as u8, 0xAB, 0xCD, (r % 17) as u8])
        });
        v_vals.push(if is_null_row {
            ScalarValue::Null(DataType::Variant)
        } else {
            let json = format!(
                r#"{{"a":{{"b":"row_{r}","num":{}}},"flag":{}}}"#,
                r % 7,
                r % 2 == 0
            );
            ScalarValue::Variant(goose_ir::variant::parse_json(&json).unwrap())
        });
    }

    let cols = vec![
        Vector::from_scalars(&DataType::Boolean, &b_vals).unwrap(),
        Vector::from_scalars(&DataType::Int32, &i32_vals).unwrap(),
        Vector::from_scalars(&DataType::Int64, &i64_vals).unwrap(),
        Vector::from_scalars(&DataType::UInt32, &u32_vals).unwrap(),
        Vector::from_scalars(&DataType::Float32, &f32_vals).unwrap(),
        Vector::from_scalars(&DataType::Float64, &f64_vals).unwrap(),
        Vector::from_scalars(&DataType::Decimal(10, 2), &d_vals).unwrap(),
        Vector::from_scalars(&DataType::Date32, &dt_vals).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &phone_vals).unwrap(),
        Vector::from_scalars(&DataType::Binary, &bin_vals).unwrap(),
        Vector::from_scalars(&DataType::Variant, &v_vals).unwrap(),
        Vector::from_scalars(&DataType::Null, &n_vals).unwrap(),
    ];
    RowVector::new(schema, cols).unwrap()
}

#[test]
fn host_callout_covers_every_dag_op_with_exact_parity() {
    let batch = multi_type_batch(150);

    let exprs: Vec<Expr> = vec![
        // Unary (Int32 neg, Float32 neg, BitNot)
        unary(UnaryOp::Neg, col("i32")),
        unary(UnaryOp::Neg, col("f32")),
        unary(UnaryOp::BitNot, col("i32")),
        // Binary on Utf8, Binary, Variant, Float32, Int32, IS DISTINCT FROM
        binary(col("s"), BinaryOp::Eq, lit("delta")),
        binary(col("s"), BinaryOp::Lt, lit("delta")),
        binary(col("s"), BinaryOp::IsDistinctFrom, lit("delta")),
        binary(
            col("s"),
            BinaryOp::IsNotDistinctFrom,
            lit(ScalarValue::Null(DataType::Utf8)),
        ),
        binary(
            col("bin"),
            BinaryOp::Eq,
            lit(ScalarValue::Binary(vec![0, 0xAB, 0xCD, 0])),
        ),
        binary(col("i32"), BinaryOp::Add, lit(7_i32)),
        binary(col("f32"), BinaryOp::Mul, lit(2.5_f32)),
        // Cast & TryCast across fixed <-> variable <-> Variant
        cast(col("i64"), DataType::Utf8),
        cast(col("dt"), DataType::Utf8),
        cast(col("d"), DataType::Utf8),
        Expr::TryCast {
            expr: Box::new(col("s")),
            data_type: DataType::Int64,
        },
        // IsNull / IsNotNull on Utf8, Binary, Variant, Null
        is_null(col("s")),
        is_not_null(col("bin")),
        is_null(col("v")),
        is_null(col("n")),
        // NullIfValidity (`NULLIF(s, 'delta') IS NULL / IS NOT NULL`)
        is_null(scalar_fn(ScalarFunc::NullIf, vec![col("s"), lit("delta")])),
        is_not_null(scalar_fn(ScalarFunc::NullIf, vec![col("s"), lit("delta")])),
        // Between & NOT BETWEEN on Utf8
        Expr::Between {
            expr: Box::new(col("s")),
            negated: false,
            low: Box::new(lit("Alpha")),
            high: Box::new(lit("charlie")),
        },
        Expr::Between {
            expr: Box::new(col("s")),
            negated: true,
            low: Box::new(lit("Alpha")),
            high: Box::new(lit("charlie")),
        },
        // AdjustedDecimalProduct
        binary(
            col("d"),
            BinaryOp::Mul,
            binary(
                col("d"),
                BinaryOp::Add,
                lit(ScalarValue::Decimal128(100, 10, 2)),
            ),
        ),
        // ScalarFn: string, length, concat_strict chain, 0-arg host function, round
        scalar_fn(ScalarFunc::Upper, vec![col("s")]),
        scalar_fn(ScalarFunc::Lower, vec![col("s")]),
        scalar_fn(ScalarFunc::Length, vec![col("s")]),
        scalar_fn(
            ScalarFunc::ConcatStrict,
            vec![
                scalar_fn(ScalarFunc::ConcatStrict, vec![col("s"), lit(":")]),
                col("phone"),
            ],
        ),
        scalar_fn(ScalarFunc::Pi, vec![]),
        scalar_fn(ScalarFunc::Round, vec![col("d"), lit(1_i64)]),
        // VariantFieldPath (nested -> and ->>)
        scalar_fn(
            ScalarFunc::VariantGetField,
            vec![
                scalar_fn(ScalarFunc::VariantGetField, vec![col("v"), lit("a")]),
                lit("num"),
            ],
        ),
        scalar_fn(
            ScalarFunc::VariantGetFieldStr,
            vec![
                scalar_fn(ScalarFunc::VariantGetField, vec![col("v"), lit("a")]),
                lit("b"),
            ],
        ),
        // InList (dynamic) & LiteralIn (string & dense integer)
        Expr::InList {
            expr: Box::new(col("s")),
            list: vec![col("phone"), lit("delta"), lit("Alpha-01")],
            negated: false,
        },
        Expr::InList {
            expr: Box::new(col("s")),
            list: vec![
                lit("delta"),
                lit("Alpha-01"),
                lit("bravo_22"),
                lit("missing1"),
                lit("missing2"),
            ],
            negated: true,
        },
        Expr::InList {
            expr: Box::new(col("i64")),
            list: vec![lit(2_i64), lit(5_i64), lit(8_i64), lit(11_i64), lit(14_i64)],
            negated: false,
        },
        // ShortPrefixIn (`SUBSTRING(phone, 1, 2) IN ('13', '31', '23')`)
        Expr::InList {
            expr: Box::new(scalar_fn(
                ScalarFunc::Substring,
                vec![col("phone"), lit(1_i64), lit(2_i64)],
            )),
            list: vec![lit("13"), lit("31"), lit("23")],
            negated: false,
        },
        // CompiledLike (plain + LOWER(s) LIKE) & CompiledRegex
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%33%")]),
        scalar_fn(
            ScalarFunc::Like,
            vec![
                scalar_fn(ScalarFunc::Lower, vec![col("s")]),
                lit("charlie%"),
            ],
        ),
        scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), lit("^[A-Za-z]+-[0-9]+")],
        ),
        scalar_fn(
            ScalarFunc::RegexpExtract,
            vec![col("s"), lit("([0-9]+)"), lit(1_i64)],
        ),
        scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("[0-9]+"), lit("NUM")],
        ),
        // Simple CASE returning Utf8, Binary, Variant
        Expr::Case {
            operand: Some(Box::new(col("s"))),
            when_then: vec![
                (lit("delta"), lit("D")),
                (
                    lit("Alpha-01"),
                    scalar_fn(ScalarFunc::Upper, vec![col("phone")]),
                ),
            ],
            else_expr: Some(Box::new(lit("other"))),
            data_type: DataType::Utf8,
        },
        Expr::Case {
            operand: Some(Box::new(lit(ScalarValue::Null(DataType::Utf8)))),
            when_then: vec![(lit(ScalarValue::Null(DataType::Utf8)), lit("wrong"))],
            else_expr: Some(Box::new(lit("right"))),
            data_type: DataType::Utf8,
        },
        Expr::Case {
            operand: None,
            when_then: vec![(binary(col("i64"), BinaryOp::Gt, lit(100_i64)), col("v"))],
            else_expr: Some(Box::new(scalar_fn(
                ScalarFunc::ParseJson,
                vec![lit(r#"{"default":1}"#)],
            ))),
            data_type: DataType::Variant,
        },
        Expr::Case {
            operand: None,
            when_then: vec![(binary(col("i64"), BinaryOp::Gt, lit(0_i64)), col("bin"))],
            else_expr: Some(Box::new(lit(ScalarValue::Binary(vec![0xFF])))),
            data_type: DataType::Binary,
        },
        // NULL literal column expression
        col("n"),
    ];

    for expr in &exprs {
        assert_vec_parity(expr, &batch);
    }

    // Verify 0-arg host-using scalar functions (`uuid()`, `random()`) evaluate cleanly on active
    // rows.
    let uuid_out = eval_lane_expr_host(&scalar_fn(ScalarFunc::Uuid, vec![]), &batch).unwrap();
    assert_eq!(uuid_out.len(), batch.num_rows);
    for row in 0..batch.num_rows {
        assert!(!uuid_out.is_null(row));
    }
    let rand_out = eval_lane_expr_host(&scalar_fn(ScalarFunc::Random, vec![]), &batch).unwrap();
    assert_eq!(rand_out.len(), batch.num_rows);

    // Also verify sparse selection parity across the same expressions.
    let sparse_indices: Vec<u32> = (0..150u32).filter(|r| r % 7 == 1 || r % 19 == 0).collect();
    let sparse_sel = SelectivityVector::try_from_sorted_u32_indices(150, &sparse_indices, |_| {
        Ok::<(), exn::Exn<goose_vector::VectorError>>(())
    })
    .unwrap();
    let sparse_batch = batch.clone().with_selection(sparse_sel);
    for expr in &exprs {
        assert_vec_parity(expr, &sparse_batch);
    }

    // Verify filters including DataType::Null filter (`WHERE NULL`).
    let filters = vec![
        binary(col("s"), BinaryOp::NotEq, lit("delta")),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("Alpha%")]),
        scalar_fn(ScalarFunc::RegexpMatches, vec![col("phone"), lit("^13-")]),
        Expr::InList {
            expr: Box::new(scalar_fn(
                ScalarFunc::Substring,
                vec![col("phone"), lit(1_i64), lit(2_i64)],
            )),
            list: vec![lit("13"), lit("31")],
            negated: false,
        },
        lit(ScalarValue::Null(DataType::Null)),
    ];
    for pred in &filters {
        assert_filter_parity(pred, &batch);
        assert_filter_parity(pred, &sparse_batch);
    }
}

#[test]
fn push_mask_isolates_inactive_lanes_from_fallible_host_calls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Boolean, true),
        Field::new("x", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
        Field::new("num_s", DataType::Utf8, true),
        Field::new("json_s", DataType::Utf8, true),
        Field::new("opt_s", DataType::Utf8, true),
    ]));

    let rows = 140usize;
    let mut ok_v = Vec::with_capacity(rows);
    let mut x_v = Vec::with_capacity(rows);
    let mut tag_v = Vec::with_capacity(rows);
    let mut num_s_v = Vec::with_capacity(rows);
    let mut json_s_v = Vec::with_capacity(rows);
    let mut opt_s_v = Vec::with_capacity(rows);

    for r in 0..rows {
        let active_lane = r % 3 == 0;
        ok_v.push(match r % 3 {
            0 => ScalarValue::Boolean(true),
            1 => ScalarValue::Boolean(false),
            _ => ScalarValue::Null(DataType::Boolean),
        });
        x_v.push(if active_lane {
            ScalarValue::Int64((r as i64) + 1)
        } else if r % 3 == 1 {
            ScalarValue::Int64(0)
        } else {
            ScalarValue::Null(DataType::Int64)
        });
        tag_v.push(match r % 3 {
            0 => ScalarValue::Utf8("num".into()),
            1 => ScalarValue::Utf8("div".into()),
            _ => ScalarValue::Utf8("other".into()),
        });
        // Invalid integer string on every lane where ok != true / tag != "num"
        num_s_v.push(if active_lane {
            ScalarValue::Utf8(format!("{}", r * 10))
        } else {
            ScalarValue::Utf8("NOT_A_NUMBER".into())
        });
        // Invalid JSON on every lane where ok != true
        json_s_v.push(if active_lane {
            ScalarValue::Utf8(format!(r#"{{"v":{r}}}"#))
        } else {
            ScalarValue::Utf8("{broken_json".into())
        });
        // Non-null when num_s is invalid, null when num_s is valid
        opt_s_v.push(if active_lane {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("present_{r}"))
        });
    }

    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Boolean, &ok_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &x_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tag_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &num_s_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &json_s_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &opt_s_v).unwrap(),
        ],
    )
    .unwrap();

    // 1. Searched CASE guarding fallible Utf8 -> Int64 cast
    let case_cast = Expr::Case {
        operand: None,
        when_then: vec![(col("ok"), cast(col("num_s"), DataType::Int64))],
        else_expr: Some(Box::new(lit(-1_i64))),
        data_type: DataType::Int64,
    };
    assert_vec_parity(&case_cast, &batch);

    // 2. Searched CASE guarding fallible parse_json returning Variant
    let case_json = Expr::Case {
        operand: None,
        when_then: vec![(
            col("ok"),
            scalar_fn(ScalarFunc::ParseJson, vec![col("json_s")]),
        )],
        else_expr: Some(Box::new(scalar_fn(
            ScalarFunc::ParseJson,
            vec![lit(r#"{"v":-1}"#)],
        ))),
        data_type: DataType::Variant,
    };
    assert_vec_parity(&case_json, &batch);

    // 3. Simple CASE: tag='num' casts num_s; tag='div' never sees bad num_s; tag='other' never
    //    divides
    let simple_case = Expr::Case {
        operand: Some(Box::new(col("tag"))),
        when_then: vec![
            (lit("num"), cast(col("num_s"), DataType::Int64)),
            (
                lit("div"),
                binary(
                    lit(100_i64),
                    BinaryOp::IntDiv,
                    binary(col("x"), BinaryOp::Add, lit(1_i64)),
                ),
            ),
        ],
        else_expr: Some(Box::new(lit(0_i64))),
        data_type: DataType::Int64,
    };
    assert_vec_parity(&simple_case, &batch);

    // 4. Guard AND: `x > 0 AND CAST(num_s AS BIGINT) >= 0` (must not fault on x == 0 rows!)
    // Use non-null boolean guard `ok = true`? In SQL `NULL AND fallible` evaluates fallible,
    // so guard with `COALESCE(ok, false)` which is definitively FALSE on all non-active lanes.
    let guard_and = binary(
        scalar_fn(ScalarFunc::Coalesce, vec![col("ok"), lit(false)]),
        BinaryOp::And,
        binary(
            cast(col("num_s"), DataType::Int64),
            BinaryOp::GtEq,
            lit(0_i64),
        ),
    );
    assert_vec_parity(&guard_and, &batch);
    assert_filter_parity(&guard_and, &batch);

    // 5. Guard OR: `COALESCE(NOT ok, true) OR CAST(num_s AS BIGINT) > 50`
    let guard_or = binary(
        scalar_fn(
            ScalarFunc::Coalesce,
            vec![unary(UnaryOp::Not, col("ok")), lit(true)],
        ),
        BinaryOp::Or,
        binary(
            cast(col("num_s"), DataType::Int64),
            BinaryOp::Gt,
            lit(50_i64),
        ),
    );
    assert_vec_parity(&guard_or, &batch);
    assert_filter_parity(&guard_or, &batch);

    // 6. COALESCE short-circuit: `opt_s` is non-null on every row where `num_s` is invalid
    let coalesce_guard = scalar_fn(
        ScalarFunc::Coalesce,
        vec![
            col("opt_s"),
            cast(cast(col("num_s"), DataType::Int64), DataType::Utf8),
        ],
    );
    assert_vec_parity(&coalesce_guard, &batch);

    // 7. FilterOp WHERE: `ok AND parse_json(json_s) IS NOT NULL` (WHERE drops NULLs too!)
    let where_pred = binary(
        col("ok"),
        BinaryOp::And,
        is_not_null(scalar_fn(ScalarFunc::ParseJson, vec![col("json_s")])),
    );
    assert_filter_parity(&where_pred, &batch);

    // 8. Verify active failing lane DOES report the exact host error (never silently swallowed!)
    let bad_cast = cast(col("num_s"), DataType::Int64);
    let err = eval_lane_expr_host(&bad_cast, &batch).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
}

#[test]
fn wide_and_deeply_nested_case_exceeds_fixed_mask_stack() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let rows = 96usize;
    let k_vals: Vec<ScalarValue> = (0..rows)
        .map(|r| ScalarValue::Int64((r % 30) as i64))
        .collect();
    let s_vals: Vec<ScalarValue> = (0..rows)
        .map(|r| {
            if r % 30 == 25 {
                ScalarValue::Utf8("250".into())
            } else {
                ScalarValue::Utf8("bad_for_cast".into())
            }
        })
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &k_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
        ],
    )
    .unwrap();

    // 26 WHEN branches (> MAX_MASK_STACK = 16), with branch 25 invoking a fallible host cast
    // that would error if earlier branches leaked active lanes!
    let mut branches = Vec::new();
    for i in 0..26i64 {
        let cond = binary(col("k"), BinaryOp::Eq, lit(i));
        let then_expr = if i == 25 {
            cast(cast(col("s"), DataType::Int64), DataType::Utf8)
        } else {
            lit(format!("branch_{i}"))
        };
        branches.push((cond, then_expr));
    }
    let wide_case = Expr::Case {
        operand: None,
        when_then: branches,
        else_expr: Some(Box::new(lit("else_branch"))),
        data_type: DataType::Utf8,
    };
    assert_vec_parity(&wide_case, &batch);

    // 20-level deeply nested CASE (> MAX_MASK_STACK = 16) testing overflow mask stack!
    let mut nested = lit("leaf");
    for depth in (0..20i64).rev() {
        nested = Expr::Case {
            operand: None,
            when_then: vec![(binary(col("k"), BinaryOp::Gt, lit(depth)), nested)],
            else_expr: Some(Box::new(lit(format!("stopped_{depth}")))),
            data_type: DataType::Utf8,
        };
    }
    assert_vec_parity(&nested, &batch);
}

#[test]
fn try_subprogram_recovers_partial_failures_for_fixed_and_vector_outputs() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("j", DataType::Utf8, true),
    ]));
    let rows = 135usize;
    let x_vals: Vec<ScalarValue> = (0..rows)
        .map(|r| match r % 5 {
            0 => ScalarValue::Int64(0),
            1 => ScalarValue::Null(DataType::Int64),
            _ => ScalarValue::Int64(r as i64),
        })
        .collect();
    let s_vals: Vec<ScalarValue> = (0..rows)
        .map(|r| match r % 4 {
            0 => ScalarValue::Utf8(format!("{}", r * 3)),
            1 => ScalarValue::Utf8("not_int".into()),
            2 => ScalarValue::Null(DataType::Utf8),
            _ => ScalarValue::Utf8(format!("-{r}")),
        })
        .collect();
    let j_vals: Vec<ScalarValue> = (0..rows)
        .map(|r| match r % 3 {
            0 => ScalarValue::Utf8(format!(r#"{{"ok":{r}}}"#)),
            1 => ScalarValue::Utf8("{invalid".into()),
            _ => ScalarValue::Null(DataType::Utf8),
        })
        .collect();

    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &x_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &j_vals).unwrap(),
        ],
    )
    .unwrap();

    // Fixed-width TRY(1000 / x)
    assert_vec_parity(
        &Expr::Try(Box::new(binary(lit(1000_i64), BinaryOp::IntDiv, col("x")))),
        &batch,
    );
    // Host-call TRY(CAST(s AS BIGINT))
    assert_vec_parity(
        &Expr::Try(Box::new(cast(col("s"), DataType::Int64))),
        &batch,
    );
    // Vector-output TRY(parse_json(j))
    assert_vec_parity(
        &Expr::Try(Box::new(scalar_fn(ScalarFunc::ParseJson, vec![col("j")]))),
        &batch,
    );
    // Vector-output TRY(CAST(CAST(s AS BIGINT) AS VARCHAR))
    assert_vec_parity(
        &Expr::Try(Box::new(cast(
            cast(col("s"), DataType::Int64),
            DataType::Utf8,
        ))),
        &batch,
    );
}

#[test]
fn dictionary_and_constant_vector_encodings_and_eval_memory_stay_bounded() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("dict_s", DataType::Utf8, true),
        Field::new("const_s", DataType::Utf8, false),
        Field::new("const_phone", DataType::Utf8, false),
    ]));
    let rows = 150usize;
    let dict_values = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("13-alpha".into()),
                ScalarValue::Utf8("31-bravo-out-of-line-string".into()),
                ScalarValue::Utf8("99-charlie".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let indices = AlignedBuffer::from_fn(rows, |i| (i % 3) as u32);
    let bools: Vec<bool> = (0..rows).map(|i| i % 9 != 0).collect();
    let nulls = Some(Bitmap::from_bools(&bools));
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices,
        values: dict_values,
        nulls,
    });
    let const_col = Vector::new_constant(ScalarValue::Utf8("hello-world-constant".into()), rows);
    let const_phone = Vector::new_constant(ScalarValue::Utf8("13-555-9999".into()), rows);
    let batch = RowVector::new(schema.clone(), vec![dict_col, const_col, const_phone]).unwrap();

    assert_vec_parity(&scalar_fn(ScalarFunc::Upper, vec![col("dict_s")]), &batch);
    assert_vec_parity(
        &scalar_fn(
            ScalarFunc::Concat,
            vec![col("dict_s"), lit(":"), col("const_s")],
        ),
        &batch,
    );
    // ShortPrefixIn on Dictionary and Constant Utf8 inputs
    assert_vec_parity(
        &Expr::InList {
            expr: Box::new(scalar_fn(
                ScalarFunc::Substring,
                vec![col("dict_s"), lit(1_i64), lit(2_i64)],
            )),
            list: vec![lit("13"), lit("31")],
            negated: false,
        },
        &batch,
    );
    assert_vec_parity(
        &Expr::InList {
            expr: Box::new(scalar_fn(
                ScalarFunc::Substring,
                vec![col("const_phone"), lit(1_i64), lit(2_i64)],
            )),
            list: vec![lit("13"), lit("31")],
            negated: false,
        },
        &batch,
    );

    // End-to-end FilterOp + ProjectOp with eval_memory scope verifies zero byte leak.
    let filter_op = FilterOp::new_compiled(
        scalar_fn(ScalarFunc::Like, vec![col("dict_s"), lit("13-%")]),
        &schema,
        0.5,
        OperatorMetrics::new_arc(),
    );
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("up", DataType::Utf8, true),
        Field::new("len", DataType::Int64, true),
    ]));
    let project_op = ProjectOp::new_compiled(
        vec![
            scalar_fn(ScalarFunc::Upper, vec![col("dict_s")]),
            scalar_fn(ScalarFunc::Length, vec![col("const_s")]),
        ],
        &schema,
        out_schema,
        OperatorMetrics::new_arc(),
    );
    let pool = MemoryPool::new(4 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let filtered = filter_op.process(batch).unwrap().expect("some rows kept");
        let projected = project_op.process(filtered).unwrap();
        assert!(projected.active_rows() > 0);
    }
    assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
}

#[test]
fn fallible_case_when_keeps_direct_fault_diagnostics_without_fallback() {
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("c", DataType::Int64, false),
        Field::new("q", DataType::Int64, false),
    ]));
    let fallible_case = Expr::Case {
        operand: None,
        when_then: vec![(
            binary(
                col("flag"),
                BinaryOp::And,
                binary(
                    binary(lit(10_i64), BinaryOp::IntDiv, col("x")),
                    BinaryOp::Gt,
                    lit(1_i64),
                ),
            ),
            lit(1_i64),
        )],
        else_expr: Some(Box::new(lit(0_i64))),
        data_type: DataType::Int64,
    };
    let trailing_div = binary(lit(1_i64), BinaryOp::IntDiv, col("y"));
    let op = ProjectOp::new_compiled(
        vec![fallible_case, trailing_div],
        &schema,
        out_schema,
        OperatorMetrics::new_arc(),
    );

    let make_batch = |flag: Option<bool>, x: i64, y: i64| {
        let f_sv = flag.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean);
        RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Boolean, &[f_sv]).unwrap(),
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(x)]).unwrap(),
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(y)]).unwrap(),
            ],
        )
        .unwrap()
    };

    // Short-circuited WHEN (`flag = false`) avoids x = 0 division and evaluates trailing `1 / y`.
    let ok_batch = make_batch(Some(false), 0, 1);
    let cols = eval_lane_outputs(&op, &ok_batch)
        .expect("lane evaluator must handle fallible CASE WHEN directly")
        .unwrap();
    assert_eq!(cols[0].get_scalar(0), ScalarValue::Int64(0));
    assert_eq!(cols[1].get_scalar(0), ScalarValue::Int64(1));

    // Active fault inside CASE WHEN must be diagnosed directly without fallback.
    let when_fault = make_batch(Some(true), 0, 1);
    let err = eval_lane_outputs(&op, &when_fault)
        .expect("fallible CASE WHEN fault must not defer to fallback")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DivisionByZero);

    // Fault in a subsequent output after a fallible CASE WHEN must also be diagnosed directly
    // (`direct_fault_regs` must not be frozen before the trailing `1 / y`).
    let trailing_fault = make_batch(Some(true), 2, 0);
    let err = eval_lane_outputs(&op, &trailing_fault)
        .expect("trailing 1 / y fault after fallible CASE WHEN must not defer to fallback")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DivisionByZero);
}

#[test]
fn nullable_vector_zero_copy_and_select_narrowed_nulls() {
    let batch = multi_type_batch(150);

    // Nullable Utf8 / Binary / Variant directly into host calls (dense & sparse zero-copy path).
    let exprs = [
        scalar_fn(ScalarFunc::Upper, vec![col("s")]),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%a%")]),
        scalar_fn(ScalarFunc::Length, vec![col("bin")]),
        scalar_fn(
            ScalarFunc::VariantGetFieldStr,
            vec![
                scalar_fn(ScalarFunc::VariantGetField, vec![col("v"), lit("a")]),
                lit("b"),
            ],
        ),
        // `eval_select_vec` `else_valid == 0` narrows `s` valid bits (`exact_nulls = false`).
        scalar_fn(
            ScalarFunc::Upper,
            vec![Expr::Case {
                operand: None,
                when_then: vec![(col("b"), col("s"))],
                else_expr: None,
                data_type: DataType::Utf8,
            }],
        ),
        // `eval_select_vec` `then_valid == 0` narrows `s` valid bits (`exact_nulls = false`).
        scalar_fn(
            ScalarFunc::Upper,
            vec![Expr::Case {
                operand: None,
                when_then: vec![(col("b"), lit(ScalarValue::Null(DataType::Utf8)))],
                else_expr: Some(Box::new(col("s"))),
                data_type: DataType::Utf8,
            }],
        ),
        // `eval_select_vec` with sparse child computed under `PushMask`.
        scalar_fn(
            ScalarFunc::Concat,
            vec![
                Expr::Case {
                    operand: None,
                    when_then: vec![(
                        binary(col("i64"), BinaryOp::Gt, lit(40_i64)),
                        scalar_fn(ScalarFunc::Lower, vec![col("s")]),
                    )],
                    else_expr: None,
                    data_type: DataType::Utf8,
                },
                lit("!"),
            ],
        ),
    ];

    for expr in &exprs {
        assert_vec_parity(expr, &batch);
    }

    let sparse_rows: Vec<u32> = (0..150u32).filter(|r| r % 5 == 0 || r % 11 == 0).collect();
    let sparse_batch = batch
        .clone()
        .with_selection(SelectivityVector::from_sorted_u32_indices(
            150,
            &sparse_rows,
        ));
    for expr in &exprs {
        assert_vec_parity(expr, &sparse_batch);
    }

    let dense_bools: Vec<bool> = (0..150).map(|r| r % 3 != 0).collect();
    let dense_batch = batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
        &dense_bools,
    )));
    for expr in &exprs {
        assert_vec_parity(expr, &dense_batch);
    }

    // Regression for nested PushMask/Select exact_nulls inductive invariant:
    // `s` is CSE-loaded at top level as Dense(exact_nulls=true), then selected inside a narrowed
    // `b1` mask where `b2` is all-true on `b1` (inner else_valid == 0) and outer else is all-NULL.
    let nested_schema = Arc::new(Schema::new(vec![
        Field::new("b1", DataType::Boolean, false),
        Field::new("b2", DataType::Boolean, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("s2", DataType::Utf8, true),
        Field::new("null_col", DataType::Utf8, true),
    ]));
    let nested_batch = RowVector::new(
        nested_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Boolean(false),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Boolean(false),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Utf8("b".into()),
                    ScalarValue::Utf8("c".into()),
                    ScalarValue::Utf8("d".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("x".into()),
                    ScalarValue::Utf8("y".into()),
                    ScalarValue::Utf8("z".into()),
                    ScalarValue::Utf8("w".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let nested_out_schema = Arc::new(Schema::new(vec![
        Field::new("orig", DataType::Utf8, true),
        Field::new("up_then", DataType::Utf8, true),
        Field::new("up_else", DataType::Utf8, true),
    ]));
    let nested_then = scalar_fn(
        ScalarFunc::Upper,
        vec![Expr::Case {
            operand: None,
            when_then: vec![(
                col("b1"),
                Expr::Case {
                    operand: None,
                    when_then: vec![(col("b2"), col("s"))],
                    else_expr: Some(Box::new(col("s2"))),
                    data_type: DataType::Utf8,
                },
            )],
            else_expr: Some(Box::new(col("null_col"))),
            data_type: DataType::Utf8,
        }],
    );
    let nested_else = scalar_fn(
        ScalarFunc::Upper,
        vec![Expr::Case {
            operand: None,
            when_then: vec![(
                col("b1"),
                Expr::Case {
                    operand: None,
                    when_then: vec![(unary(UnaryOp::Not, col("b2")), col("s2"))],
                    else_expr: Some(Box::new(col("s"))),
                    data_type: DataType::Utf8,
                },
            )],
            else_expr: Some(Box::new(col("null_col"))),
            data_type: DataType::Utf8,
        }],
    );
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    // Put `UPPER(s)` first so `s` is CSE-loaded at top level (`active = 0b1111`, `Dense`).
    let op = ProjectOp::new_compiled(
        vec![
            scalar_fn(ScalarFunc::Upper, vec![col("s")]),
            nested_then,
            nested_else,
        ],
        &nested_schema,
        nested_out_schema,
        OperatorMetrics::new_arc(),
    );
    let cols = eval_lane_outputs(&op, &nested_batch)
        .expect("nested CASE must run on LaneProgram")
        .unwrap();
    let expected_nested = [
        ScalarValue::Utf8("A".into()),
        ScalarValue::Utf8("B".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Null(DataType::Utf8),
    ];
    for (row, exp) in expected_nested.iter().enumerate() {
        assert_eq!(cols[1].get_scalar(row), *exp, "nested_then row {row}");
        assert_eq!(cols[2].get_scalar(row), *exp, "nested_else row {row}");
    }
}
