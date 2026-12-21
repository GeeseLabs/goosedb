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
