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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::unary;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::filter::collect_table_early_predicates;
use goose_parquet::filter::test_utils::column_predicate;
use goose_vector::Vector;

#[test]
fn mapped_predicates_require_a_unique_column_id() {
    let field =
        |name: &str, id| Field::new(name, DataType::Int32, true).with_id(goose_ir::ColumnId(id));
    let predicate = goose_ir::col_ref(&field("x", 9)).eq(lit(10));
    for (ids, expected) in [
        ([7, 9], Some(1)),
        ([7, 8], None),
        ([9, 9], None),
        ([0, 0], Some(0)),
    ] {
        let schema = Schema::new(vec![field("x", ids[0]), field("y", ids[1])]);
        assert_eq!(column_predicate(&schema, &predicate).map(|p| p.0), expected);
    }
}

#[test]
fn not_in_expands_only_small_distinct_sets() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
    let exclude = |list| Expr::InList {
        expr: Box::new(col("k")),
        list,
        negated: true,
    };
    let small = exclude(vec![lit(1), lit(2)]);
    let tests = collect_table_early_predicates(&schema, &[], &[small]);
    assert_eq!(tests[0].1.len(), 2);
    assert!(tests[0].1.iter().all(|p| matches!(
        p,
        EarlyPredicate::Cmp {
            op: BinaryOp::NotEq,
            ..
        }
    )));
    let repeated = exclude((0..32).map(|i| lit(i % 8)).collect());
    let tests = collect_table_early_predicates(&schema, &[], &[repeated]);
    assert_eq!(tests[0].1.len(), 8);
    let large = exclude((1..=32).map(lit).collect());
    assert!(column_predicate(&schema, &large).is_none());
}

#[test]
fn exact_narrow_literals_are_stored_in_the_column_domain() {
    for (dt, min, max) in [
        (DataType::Int8, -128, 127),
        (DataType::Int16, -32768, 32767),
        (DataType::UInt8, 0, 255),
        (DataType::UInt16, 0, 65535),
        (DataType::UInt32, 0, 4294967295i64),
    ] {
        let schema = Schema::new(vec![Field::new("k", dt.clone(), true)]);
        for value in [
            ScalarValue::Int32(min),
            ScalarValue::Int64(max),
            ScalarValue::UInt64(max as u64),
        ] {
            let expr = binary(lit(value.clone()), BinaryOp::IsNotDistinctFrom, col("k"));
            let tests = collect_table_early_predicates(&schema, &[], &[expr]);
            let EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit,
            } = &tests[0].1[0]
            else {
                panic!()
            };
            assert_eq!(lit.data_type(), dt);
            assert_eq!(lit.as_integer(), value.as_integer());
        }
        for value in [i64::from(min) - 1, max + 1] {
            assert!(column_predicate(&schema, &col("k").eq(lit(value))).is_none());
        }
    }
}

#[test]
fn negation_preserves_membership_nulls_and_float_nan() {
    let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
    let values = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(3.0),
            ScalarValue::Null(DataType::Float64),
        ],
    )
    .unwrap();
    let select = |expr: &Expr| {
        column_predicate(&schema, expr)
            .unwrap()
            .1
            .select(&values, None)
            .unwrap()
            .iter_selected()
            .collect::<Vec<_>>()
    };
    let not = |e| unary(UnaryOp::Not, e);
    for op in [BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
        assert!(column_predicate(&schema, &not(binary(col("f"), op, lit(5.0_f64)))).is_none());
    }
    assert_eq!(select(&not(col("f").eq(lit(0.0_f64)))), [1, 2]);
    assert_eq!(
        select(&not(Expr::Between {
            expr: Box::new(col("f")),
            low: Box::new(lit(1.0_f64)),
            high: Box::new(lit(5.0_f64)),
            negated: false
        })),
        [0, 1]
    );
    let list = Expr::InList {
        expr: Box::new(col("f")),
        list: vec![lit(0.0_f64), lit(ScalarValue::Null(DataType::Float64))],
        negated: false,
    };
    assert_eq!(select(&list), [0]);
    assert!(select(&not(list.clone())).is_empty());
    assert_eq!(select(&not(not(list))), [0]);
}

#[test]
fn estimate_column_selectivity_composes_range_and_runtime_filter() {
    use goose_function::stats::ColumnStats;
    use goose_parquet::filter::estimate_column_selectivity;
    use goose_vector::runtime_filter::RuntimeFilter;

    let stats = ColumnStats {
        min: Some(ScalarValue::Int64(0)),
        max: Some(ScalarValue::Int64(1000)),
        null_count: Some(0),
        nan_count: Some(0),
    };
    let range_only = [EarlyPredicate::Cmp {
        op: BinaryOp::GtEq,
        lit: ScalarValue::Int64(500),
    }];
    let sel_range =
        estimate_column_selectivity(&range_only, &DataType::Int64, true, Some(&stats), None);
    assert!((0.45..=0.55).contains(&sel_range), "sel_range={sel_range}");

    // Composing an Int runtime filter [500, 600] narrows selectivity well below the range-only 50%.
    let rf = RuntimeFilter::from_int_domain("k", &DataType::Int64, 500, 600, None, 0.1).unwrap();
    let combined = [
        EarlyPredicate::Cmp {
            op: BinaryOp::GtEq,
            lit: ScalarValue::Int64(500),
        },
        EarlyPredicate::Runtime(rf),
    ];
    let sel_combined =
        estimate_column_selectivity(&combined, &DataType::Int64, true, Some(&stats), None);
    assert!(
        sel_combined < sel_range * 0.4,
        "expected combined selectivity ({sel_combined}) << range-only ({sel_range})"
    );
}
