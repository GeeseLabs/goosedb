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

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::CompiledProgramTestExt;
use goose_exec::test_utils::operators::filter::*;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn compiled_membership_guards_division_and_preserves_decimal_errors() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, true),
        Field::new("d", DataType::Decimal(8, 2), false),
    ]));
    let ints = |values: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, values).unwrap();
    let batch = RowVector::new(
        schema.clone(),
        vec![
            ints(&[0i64.into(), 2i64.into(), ScalarValue::Null(DataType::Int64)]),
            ints(&[100i64.into(), 100i64.into(), 100i64.into()]),
        ],
    )
    .unwrap();
    let pred = Expr::InList {
        expr: Box::new(col("n")),
        list: vec![lit(2i64), lit(4i64)],
        negated: false,
    }
    .and(binary(lit(8i64), BinaryOp::IntDiv, col("n")).eq(lit(4i64)))
    .and(col("d").eq(lit(ScalarValue::Decimal128(100, 8, 2))));
    let op = FilterOp::new_compiled(pred, &schema, 0.0, OperatorMetrics::new_arc());
    assert!(
        op.compiled
            .get()
            .unwrap()
            .as_ref()
            .unwrap()
            .matches_batch_schema(&batch)
    );
    let out = op.process(batch.clone()).unwrap().unwrap();
    assert_eq!(out.active_indices().collect::<Vec<_>>(), [1]);

    let missing = FilterOp::new_compiled(col("missing"), &schema, 0.0, OperatorMetrics::new_arc());
    assert!(missing.compiled.get().unwrap().is_none());
    assert!(missing.process(RowVector::empty(schema)).unwrap().is_none());
    assert!(
        missing
            .process(batch.with_selection(SelectivityVector::empty(3)))
            .unwrap()
            .is_none()
    );

    // Out-of-contract decimal coefficients fall back to left-to-right evaluation
    // so filter reordering cannot suppress an observable decimal overflow.
    let dec2 = DataType::Decimal(2, 0);
    let dec_schema = Arc::new(Schema::new(vec![
        Field::new("d", dec2.clone(), false),
        Field::new("v", DataType::Int64, true),
    ]));
    let bad_batch = RowVector::new(
        dec_schema.clone(),
        vec![
            Vector::Flat(goose_vector::FlatVector::Decimal128 {
                values: goose_vector::AlignedBuffer::from_slice(&[1000i128]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
            Vector::from_scalars(&DataType::Int64, &[1i64.into()]).unwrap(),
        ],
    )
    .unwrap();
    let dec_pred = col("d")
        .add(col("d"))
        .gt(lit(ScalarValue::Decimal128(0, 3, 0)))
        .and(Expr::IsNull(Box::new(col("v"))));
    let dec_filter = FilterOp::new_compiled(dec_pred, &dec_schema, 0.0, OperatorMetrics::new_arc());
    assert!(dec_filter.process(bad_batch).is_err());
}

#[test]
fn decimal_try_cast_checks_the_input_contract_before_reusing_a_register() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(37, 0),
        false,
    )]));
    let col = Vector::Flat(goose_vector::FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[10i128.pow(38), 1]),
        precision: 37,
        scale: 0,
        nulls: None,
    });
    let batch = RowVector::new(schema.clone(), vec![col]).unwrap();
    let cast = goose_ir::try_cast(goose_ir::col_ref(schema.field(0)), DataType::Decimal(38, 0));
    let op = FilterOp::new_compiled(
        goose_ir::is_null(cast),
        &schema,
        0.0,
        OperatorMetrics::new_arc(),
    );
    for enabled in ["0", "1"] {
        let _guard = goose_ir::GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", enabled)
            .build()
            .enter();
        let out = op.process(batch.clone()).unwrap().unwrap();
        assert!(out.active_indices().eq([0]));
    }
}
