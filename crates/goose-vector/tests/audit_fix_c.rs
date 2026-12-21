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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::*;

fn schema(data_type: DataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("v", data_type, false)]))
}

#[test]
fn constructors_reject_incompatible_columns() {
    let columns = vec![Vector::new_constant(ScalarValue::Int32(1), 1)];
    assert!(RowVector::new(schema(DataType::Date32), columns.clone()).is_err());
    assert!(RowVector::new_with_rows(schema(DataType::Int64), columns, 1).is_err());
}

#[test]
fn only_masked_codes_may_exceed_the_dictionary() {
    let values = Vector::Flat(Vector::new_constant(ScalarValue::Int32(1), 1).to_flat());
    let build = |mask| Vector::from_dictionary(vec![0, 1].into(), values.clone(), mask);
    assert!(build(None).is_err());
    assert!(build(Some(Bitmap::new_all_unset(1))).is_err());
    let masked = build(Some(Bitmap::from_bools(&[true, false]))).unwrap();
    assert!(masked.try_to_flat().unwrap().is_null(1));
}

#[test]
fn bounded_frames_obey_decoder_limits_before_appending() {
    let mut encoder = RowVectorChunkEncoder::default();
    let rows = 1 << 22;
    for (value, count) in [
        (ScalarValue::Int32(0), rows + 1),
        (ScalarValue::Utf8("x".repeat(105)), rows),
    ] {
        let batch = RowVector::new(
            schema(value.data_type()),
            vec![Vector::new_constant(value, count)],
        )
        .unwrap();
        assert!(!encoder.try_push_bounded(&batch, usize::MAX).unwrap());
        assert!(encoder.try_push(&batch).is_err());
        assert!(
            encoder
                .try_push_bounded(&batch.slice(0, rows / 2), usize::MAX)
                .unwrap()
        );
    }
    let decoded = decode_row_vector_chunk(&encoder.finish()).unwrap();
    assert_eq!(decoded.len(), 2);
    assert!(decoded.iter().all(|batch| batch.num_rows == rows / 2));
}

#[test]
fn size_bound_covers_flattened_repeated_long_values() {
    let mut values = vec![ScalarValue::Utf8(String::new()); 16];
    values[0] = ScalarValue::Utf8("x".repeat(4096));
    let dictionary = Vector::from_dictionary(
        (0..15).chain([0]).collect::<Vec<u32>>().into(),
        Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
        None,
    )
    .unwrap();
    let batch = RowVector::new(schema(DataType::Utf8), vec![dictionary]).unwrap();
    assert!(GooseFrame::encode_batch(&batch).len() <= GooseFrame::encoded_size_bound(&batch));
}
