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

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use goose_io::test_utils::arrow_batch::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn null_in_required_field_is_invalid_input() {
    let field = goose_ir::Field::new("id", DataType::Int64, true);
    let null = Vector::new_constant(ScalarValue::Null(DataType::Int64), 1);
    let batch = RowVector::new(Arc::new(goose_ir::Schema::new(vec![field])), vec![null]).unwrap();
    let schema = ArrowSchema::new(vec![ArrowField::new("id", ArrowDataType::Int64, false)]);
    let err = to_record_batch(&Arc::new(schema), &batch).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
}

#[test]
fn record_batch_rejects_mismatched_schema_width() {
    let batch = RowVector::empty(Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
        "t",
        DataType::Int64,
        true,
    )])));
    for width in [0, 2] {
        let fields = vec![ArrowField::new("t", ArrowDataType::Int64, true); width];
        let schema = Arc::new(ArrowSchema::new(fields));
        let err = to_record_batch(&schema, &batch).unwrap_err();
        assert!(err.to_string().contains("does not match batch width 1"));
    }
}

#[test]
fn arrow_owns_the_same_sliced_primitive_storage() {
    let source = AlignedBuffer::from_slice(&[5i64, 7, 11, 13]);
    let slice = source.slice(1, 2);
    let ptr = slice.as_ptr();
    let arrow = shared_values(slice);
    drop(source);
    assert_eq!(arrow.as_ptr(), ptr);
    assert_eq!(arrow.as_ref(), &[7, 11]);
}
