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
    assert!(import_arrow_schema(&schema).unwrap().fields[0].nullable);
    schema.flags = 0;
    let bits = [0u8];
    let mut buffers = [bits.as_ptr().cast()];
    array.null_count = 1;
    array.buffers = buffers.as_mut_ptr();
    // SAFETY: The parent bitmap covers the one row and lives through import.
    let imported = unsafe { import_arrow_batch(&schema, &array) }.unwrap();
    assert!(imported.column(0).is_null(0));
    let (schema, _) = export_arrow_batch(&imported).unwrap();
    assert!(import_arrow_schema(&schema).unwrap().fields[0].nullable);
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
