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

use std::ptr;
use std::sync::Arc;

use goose_io::arrow_ffi::ArrowArray;
use goose_io::arrow_ffi::ArrowSchema;
use goose_io::arrow_ffi::export_arrow_batch;
use goose_io::arrow_ffi::import_arrow_batch;
use goose_io::arrow_ffi::import_arrow_schema;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::GooseFrame;
use goose_vector::RowVector;
use goose_vector::Vector;

fn check_roundtrips(column: Vector, expected: &[ScalarValue]) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", column.data_type(), true)]));
    let batch = RowVector::new(schema, vec![column]).unwrap();
    let mounted = GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&batch)).unwrap();
    let imported = {
        let (schema, array) = export_arrow_batch(&batch).unwrap();
        // SAFETY: Both exported owners live until the import returns.
        unsafe { import_arrow_batch(&schema, &array) }.unwrap()
    };
    for result in [mounted, imported] {
        assert_eq!(result.schema, batch.schema);
        assert_eq!(result.num_rows, expected.len());
        for (i, value) in expected.iter().enumerate() {
            match (result.column(0).get_scalar(i), value) {
                (ScalarValue::Float64(actual), ScalarValue::Float64(want)) => {
                    assert_eq!(actual.to_bits(), want.to_bits())
                }
                (actual, want) => assert_eq!(&actual, want),
            }
        }
    }
}

#[test]
fn sliced_representations_preserve_values_and_float_bits() {
    let max = 10i128.pow(38) - 1;
    for value in [
        ScalarValue::Float64(-0.0),
        ScalarValue::Float64(0.0),
        ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_4321)),
        ScalarValue::Decimal128(-max, 38, 0),
        ScalarValue::Decimal128(max, 38, 0),
        ScalarValue::Utf8("out-of-line string".into()),
        ScalarValue::Binary((0..32).collect()),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"items":[null,{"k":1}]}"#).unwrap()),
    ] {
        let ty = value.data_type();
        for item in [value.clone(), ScalarValue::Null(ty.clone())] {
            let expected = vec![item.clone(); 6];
            let flat = Vector::from_scalars(&ty, &expected).unwrap();
            let constant = Vector::new_constant(item.clone(), 6);
            let dictionary = Vector::from_dictionary(
                AlignedBuffer::from_slice(&[0, 2, 1, 2, 1, 0]),
                Vector::from_scalars(&ty, &[value.clone(), item.clone(), item]).unwrap(),
                None,
            )
            .unwrap();
            for column in [flat, constant, dictionary] {
                for len in [0, 1, 4] {
                    check_roundtrips(column.slice(1, len), &expected[1..1 + len]);
                }
            }
        }
    }
}

#[test]
fn parent_validity_widens_batch_nullability() {
    let field = Field::new("id", DataType::Int64, false);
    let column = Vector::new_constant(ScalarValue::Int64(7), 2);
    let batch = RowVector::new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap();
    let (schema, mut array) = export_arrow_batch(&batch).unwrap();
    let mask = [1u8];
    let mut validity = mask.as_ptr().cast();
    array.buffers = &mut validity;
    array.null_count = 1;
    // SAFETY: The replacement parent bitmap and exported children live through import.
    let imported = unsafe { import_arrow_batch(&schema, &array) }.unwrap();
    // SAFETY: The exported schema still owns its entire tree.
    assert!(
        !unsafe { import_arrow_schema(&schema) }
            .unwrap()
            .field(0)
            .nullable
    );
    assert!(imported.schema.field(0).nullable);
    assert_eq!(imported.get_row(0), [ScalarValue::Int64(7)]);
    assert_eq!(imported.get_row(1), [ScalarValue::Null(DataType::Int64)]);
}

#[test]
fn nested_arrow_entries_roundtrip_as_variant() {
    let fields = vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ];
    let entries = RowVector::new(
        Arc::new(Schema::new(fields)),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Utf8("a".into()), ScalarValue::Utf8("b".into())],
            )
            .unwrap(),
            Vector::new_constant(ScalarValue::Int64(7), 2),
        ],
    )
    .unwrap();
    let (mut schema, mut array) = export_arrow_batch(&entries).unwrap();
    for (format, json) in [(c"+l", r#"[{"key":"b","value":7}]"#), (c"+m", r#"{"b":7}"#)] {
        let mut field = ArrowSchema::empty();
        field.format = format.as_ptr();
        field.n_children = 1;
        let mut entry_schema = ptr::from_mut(&mut schema);
        field.children = &mut entry_schema;
        let mut column = ArrowArray::empty();
        column.length = 1;
        column.offset = 1;
        column.n_children = 1;
        let mut entry_array = ptr::from_mut(&mut array);
        column.children = &mut entry_array;
        let offsets = [0i32, 1, 2];
        let mut buffers = [ptr::null(), offsets.as_ptr().cast()];
        column.n_buffers = 2;
        column.buffers = buffers.as_mut_ptr();

        let mut root = ArrowSchema::empty();
        root.format = c"+s".as_ptr();
        root.n_children = 1;
        let mut child = ptr::from_mut(&mut field);
        root.children = &mut child;
        let mut rows = ArrowArray::empty();
        rows.length = 1;
        rows.n_buffers = 1;
        let mut validity = ptr::null();
        rows.buffers = &mut validity;
        rows.n_children = 1;
        let mut data = ptr::from_mut(&mut column);
        rows.children = &mut data;
        // SAFETY: The descriptors borrow live stack buffers and two exported struct entries.
        let nested = unsafe { import_arrow_batch(&root, &rows) }.unwrap();
        let value = ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap());
        check_roundtrips(nested.column(0).clone(), &[value]);
    }
}
