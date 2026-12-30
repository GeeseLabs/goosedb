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
use goose_exec::test_utils::operators::project::*;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn name_bound_projections_keep_their_input_slot() {
    let x = |q| Field::new("x", DataType::Int64, false).with_qualifier(q);
    let duplicate = |name| Field::new(name, DataType::Int64, false).with_id(goose_ir::ColumnId(7));
    let output = Arc::new(Schema::from_fields(
        ["raw", "next"].map(|name| Field::new(name, DataType::Int64, false)),
    ));
    for (input, runtime, expr) in [
        (
            [x("l"), x("r")],
            [x("r"), x("l")],
            goose_ir::col_typed(Some("l".into()), "x", DataType::Int64),
        ),
        (
            [duplicate("a"), duplicate("b")],
            [duplicate("a"), duplicate("b")],
            goose_ir::col_typed(None, "b", DataType::Int64),
        ),
    ] {
        let schema = Schema::from_fields(input);
        let runtime = Arc::new(Schema::from_fields(runtime));
        let next = expr.clone() + lit(1i64);
        let dictionary = Vector::from_dictionary(
            goose_vector::AlignedBuffer::from_slice(&[0]),
            Vector::from_scalars(&DataType::Int64, &[41_i64.into()]).unwrap(),
            None,
        )
        .unwrap();
        for (column, first, expected) in [
            (Vector::new_constant(41i64.into(), 1), expr, 41),
            (dictionary, next.clone(), 42),
        ] {
            let batch = RowVector::new(
                runtime.clone(),
                vec![Vector::new_constant(5i64.into(), 1), column],
            )
            .unwrap();
            let op = ProjectOp::new_compiled(
                vec![first, next.clone()],
                &schema,
                output.clone(),
                OperatorMetrics::new_arc(),
            );
            for enabled in ["0", "1"] {
                let _guard = goose_ir::GlobalContext::isolated()
                    .env("GOOSE_EXEC_PRIMITIVES", enabled)
                    .build()
                    .enter();
                let out = op.process(batch.clone()).unwrap();
                assert_eq!(
                    out.get_row(0),
                    [ScalarValue::Int64(expected), ScalarValue::Int64(42)]
                );
            }
        }
    }
}

#[test]
fn shared_decimal_widening_keeps_selection_and_division_compacts() {
    let decimal = DataType::Decimal(8, 2);
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", decimal.clone(), false),
        Field::new("n", DataType::Int64, false),
    ]));
    let values = Vector::from_scalars(&DataType::Int64, &[0i64.into(), 2i64.into()]).unwrap();
    let batch = RowVector::new(schema.clone(), vec![values.clone(), values])
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true,
        ])));
    let op = ProjectOp::new_compiled(
        vec![col("d"), col("d")],
        &schema,
        Arc::new(Schema::new(vec![
            Field::new("a", decimal.clone(), false),
            Field::new("b", decimal, false),
        ])),
        OperatorMetrics::new_arc(),
    );
    assert_eq!(op.compiled.get().unwrap().as_ref().unwrap().node_count(), 1);
    let out = op.process(batch.clone()).unwrap();
    assert_eq!(out.selection, batch.selection);
    assert_eq!(
        out.column(0).storage_identity(),
        out.column(1).storage_identity()
    );
    assert_eq!(
        out.column(0).get_scalar(1),
        ScalarValue::Decimal128(2, 8, 2)
    );

    let op = ProjectOp::new_compiled(
        vec![binary(lit(8i64), BinaryOp::IntDiv, col("n"))],
        &schema,
        Arc::new(Schema::new(vec![schema.field(1).clone()])),
        OperatorMetrics::new_arc(),
    );
    assert!(!op.compiled.get().unwrap().as_ref().unwrap().is_infallible());
    let out = op.process(batch.clone()).unwrap();
    assert_eq!(out.selection, batch.selection);
    assert_eq!(out.num_rows, 2);
    assert_eq!(out.active_rows(), 1);
    assert_eq!(out.column(0).get_scalar(1), ScalarValue::Int64(4));

    // Empty and fully deselected batches defer invalid expression errors cleanly.
    let out_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let invalid = ProjectOp::new_compiled(
        vec![col("missing")],
        &schema,
        Arc::clone(&out_schema),
        OperatorMetrics::new_arc(),
    );
    assert!(invalid.compiled.get().unwrap().is_none());
    let empty_out = invalid.process(RowVector::empty(schema.clone())).unwrap();
    assert_eq!(empty_out.num_rows, 0);
    assert_eq!(empty_out.schema, out_schema);
    let zero_active = RowVector::new(
        schema.clone(),
        vec![
            Vector::new_constant(1i64.into(), 2),
            Vector::new_constant(2i64.into(), 2),
        ],
    )
    .unwrap()
    .with_selection(SelectivityVector::empty(2));
    let empty_selected = invalid.process(zero_active).unwrap();
    assert_eq!(empty_selected.num_rows, 0);
    assert_eq!(empty_selected.schema, out_schema);
}

#[test]
fn true_division_rounds_wide_integers_only_once() {
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Arc::new(Schema::from_fields([
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::UInt64, false),
    ]));
    let large = (1i64 << 53) + 1;
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::new_constant(large.into(), 1),
            Vector::new_constant((large as u64).into(), 1),
        ],
    )
    .unwrap();
    let x = goose_ir::col_ref(schema.field(0));
    let y = goose_ir::col_ref(schema.field(1));
    let project = ProjectOp::new_compiled(
        vec![
            binary(x.clone(), BinaryOp::Div, lit(3i64)),
            binary(lit(1i64), BinaryOp::Div, y),
            binary(x, BinaryOp::Div, lit(3f64)),
        ],
        &schema,
        Arc::new(Schema::from_fields(
            ["left", "right", "float"].map(|name| Field::new(name, DataType::Float64, false)),
        )),
        OperatorMetrics::new_arc(),
    );
    let out = project.process(batch).unwrap();
    assert_eq!(
        out.get_row(0),
        [
            ScalarValue::Float64(3_002_399_751_580_331.0),
            ScalarValue::Float64(goose_ir::decimal::integer_division(1, large.into()).unwrap()),
            ScalarValue::Float64(3_002_399_751_580_330.5),
        ]
    );

    // Reuse the tile with a masked zero divisor. Neither the previous quotient
    // nor a dead-lane error should appear in the next dense projection.
    let selected = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &[0i64.into(), i64::MIN.into()]).unwrap(),
            Vector::from_scalars(&DataType::UInt64, &[0u64.into(), u64::MAX.into()]).unwrap(),
        ],
    )
    .unwrap()
    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        false, true,
    ])));
    let cols = eval_lane_outputs(&project, &selected)
        .expect("lane ratio")
        .unwrap();
    assert_eq!(cols[0].get_scalar(0), ScalarValue::Float64(0.0));
    assert_eq!(
        cols[0].get_scalar(1),
        ScalarValue::Float64(i64::MIN as f64 / 3.0)
    );
    assert_eq!(
        cols[1].get_scalar(1),
        ScalarValue::Float64(1.0 / u64::MAX as f64)
    );
}
