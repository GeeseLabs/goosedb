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

use goose_io::arrow_ffi::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn batch() -> RowVector {
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
    RowVector::new(
        Arc::new(schema),
        vec![Vector::new_constant(ScalarValue::Int32(1), 1)],
    )
    .unwrap()
}

#[test]
fn export_checks_physical_buffers_and_stream_schema() {
    let mut batch = batch();
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let mut stream = export_arrow_stream(schema.clone(), vec![batch.clone()]);
    // SAFETY: The stream is a live export consumed once.
    assert!(unsafe { import_arrow_stream(&mut stream) }.is_err());
    batch.schema = Arc::new(schema);
    assert!(export_arrow_array(&batch).is_err());
    assert!(export_arrow_batch(&batch).is_err());
}

#[test]
fn struct_nullability_survives_reexport() {
    let (mut schema, mut array) = export_arrow_batch(&batch()).unwrap();
    schema.flags |= ARROW_FLAG_NULLABLE;
    // SAFETY: The exported schema still owns its entire tree.
    assert!(unsafe { import_arrow_schema(&schema) }.unwrap().fields[0].nullable);
    schema.flags = 0;
    let bits = [0u8];
    let mut buffers = [bits.as_ptr().cast()];
    array.null_count = 1;
    array.buffers = buffers.as_mut_ptr();
    // SAFETY: The parent bitmap covers the one row and lives through import.
    let imported = unsafe { import_arrow_batch(&schema, &array) }.unwrap();
    assert!(imported.column(0).is_null(0));
    let (schema, _) = export_arrow_batch(&imported).unwrap();
    // SAFETY: The exported schema still owns its entire tree.
    assert!(unsafe { import_arrow_schema(&schema) }.unwrap().fields[0].nullable);
}

#[test]
fn moving_descriptors_transfers_the_only_release() {
    let (mut schema, mut array) = export_arrow_batch(&batch()).unwrap();
    let mut stream = export_arrow_stream(Schema::empty(), Vec::new());
    let owners = (
        std::mem::take(&mut schema),
        std::mem::take(&mut array),
        std::mem::take(&mut stream),
    );
    assert!(schema.is_released() && array.is_released() && stream.is_released());
    assert!(!owners.0.is_released() && !owners.1.is_released() && !owners.2.is_released());
}

#[test]
fn non_nullable_exports_only_check_selected_rows() {
    let values = [ScalarValue::Null(DataType::Int32), ScalarValue::Int32(7)];
    let column = Vector::from_scalars(&DataType::Int32, &values).unwrap();
    let schema = batch().schema;
    let rows = RowVector::new(schema.clone(), vec![column]).unwrap();
    assert!(export_arrow_array(&rows).is_err());
    assert!(export_arrow_batch(&rows).is_err());
    let selected = rows
        .clone()
        .with_selection(SelectivityVector::from_sorted_u32_indices(2, &[1]));
    export_arrow_batch(&selected).unwrap();

    let mut nullable = rows;
    Arc::make_mut(&mut nullable.schema).fields[0].nullable = true;
    let mut stream = export_arrow_stream((*schema).clone(), vec![nullable]);
    // SAFETY: The stream owns its batch and is consumed once.
    assert!(unsafe { import_arrow_stream(&mut stream) }.is_err());
}

#[test]
fn sliced_parameter_uses_the_selected_validity_bit() {
    let values = [ScalarValue::Int32(3), ScalarValue::Int32(7)];
    let column = Vector::from_scalars(&DataType::Int32, &values).unwrap();
    let rows = RowVector::new(batch().schema, vec![column]).unwrap();
    let (schema, mut row) = export_arrow_batch(&rows).unwrap();
    row.offset = 1;
    row.length = 1;
    row.null_count = -1;
    for bits in [0b01u8, 0b10] {
        let mut bitmap = (&raw const bits).cast();
        row.buffers = &mut bitmap;
        // SAFETY: Both parent bits and both scalar slots are live during import.
        let result = unsafe { import_arrow_parameter_row(&schema, &row) };
        if bits == 0b10 {
            assert_eq!(result.unwrap().get_row(0), [ScalarValue::Int32(7)]);
        } else {
            assert!(result.is_err());
        }
    }
}

#[test]
fn byte_offsets_include_null_slots_in_a_slice() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let schema = export_arrow_schema(&schema).unwrap();
    let mut child = ArrowArray::empty();
    child.length = 2;
    child.offset = 1;
    child.null_count = 1;
    child.n_buffers = 3;
    let mut array = ArrowArray::empty();
    array.length = 2;
    array.n_children = 1;
    let bits = 0b100u8;
    for (offsets, valid) in [
        ([0i32, 2, 1, 2], false),
        ([0, -1, 1, 2], false),
        ([0, 0, 1, 2], true),
    ] {
        let mut buffers = [
            (&raw const bits).cast(),
            offsets.as_ptr().cast(),
            b"ab".as_ptr().cast(),
        ];
        child.buffers = buffers.as_mut_ptr();
        let mut child_ptr = &raw mut child;
        array.children = &mut child_ptr;
        // SAFETY: The descriptors and buffers cover the slice, including its final offset.
        assert_eq!(
            unsafe { import_arrow_batch(&schema, &array) }.is_ok(),
            valid
        );
    }
}
