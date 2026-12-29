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

use arrow_array::*;
use goose_ir::ErrorCode;
use goose_parquet::variant::test_utils::arrow_map_key_to_string;

#[test]
fn numeric_map_keys_preserve_their_display_value() {
    let decimal = Decimal128Array::from(vec![12345])
        .with_precision_and_scale(6, 2)
        .unwrap();
    for (array, expected) in [
        (&decimal as &dyn Array, "123.45"),
        (&Date32Array::from(vec![0]), "1970-01-01"),
        (&StringViewArray::from(vec!["abc"]), "abc"),
        (&UInt16Array::from(vec![65535]), "65535"),
        (&Float64Array::from(vec![-1.5]), "-1.5"),
    ] {
        assert_eq!(arrow_map_key_to_string(array, 0).unwrap(), expected);
    }
}

#[test]
fn temporal_and_binary_map_keys_have_one_text_per_value() {
    let micros = 1_700_000_000_123_456i64;
    let text = "2023-11-14 22:13:20.123456";
    let fixed = FixedSizeBinaryArray::try_from_iter([[0u8, 0xab, 0xff]].into_iter()).unwrap();
    for (array, expected) in [
        (
            &TimestampSecondArray::from(vec![1_700_000_000]) as &dyn Array,
            "2023-11-14 22:13:20",
        ),
        (
            &TimestampMillisecondArray::from(vec![1_700_000_000_123]),
            "2023-11-14 22:13:20.123",
        ),
        (&TimestampMicrosecondArray::from(vec![micros]), text),
        (
            &TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC"),
            text,
        ),
        (&TimestampNanosecondArray::from(vec![micros * 1000]), text),
        (
            &TimestampMicrosecondArray::from(vec![-1]),
            "1969-12-31 23:59:59.999999",
        ),
        // TIME values are microseconds since midnight, as in a TIME column.
        (&Time32SecondArray::from(vec![2]), "2000000"),
        (&Time32MillisecondArray::from(vec![3]), "3000"),
        (&Time64MicrosecondArray::from(vec![4]), "4"),
        (&Time64NanosecondArray::from(vec![5000]), "5"),
        // Hex, because key bytes need not be UTF-8.
        (&BinaryArray::from_vec(vec![b"\x00\xab\xff"]), "00abff"),
        (&LargeBinaryArray::from_vec(vec![b"\x00\xab\xff"]), "00abff"),
        (
            &BinaryViewArray::from_iter_values([b"\x00\xab\xff"]),
            "00abff",
        ),
        (&BinaryArray::from_vec(vec![b""]), ""),
        (&fixed, "00abff"),
    ] {
        let key = arrow_map_key_to_string(array, 0).unwrap();
        assert_eq!(key, expected, "{:?}", array.data_type());
    }
}

#[test]
fn invalid_map_keys_are_data_corruption() {
    let day_millis = 86_400_000;
    for array in [
        &Int32Array::from(vec![None]) as &dyn Array,
        &StringArray::from(vec![None::<&str>]),
        &BinaryArray::from_opt_vec(vec![None]),
        &TimestampMicrosecondArray::from(vec![None]),
        &Time32MillisecondArray::from(vec![day_millis]),
        &Time64MicrosecondArray::from(vec![-1]),
        &TimestampNanosecondArray::from(vec![1_999]),
        &TimestampNanosecondArray::from(vec![-1]),
        &Time64NanosecondArray::from(vec![1_999]),
    ] {
        let error = arrow_map_key_to_string(array, 0).unwrap_err();
        assert_eq!(
            error.code,
            ErrorCode::DataCorruption,
            "{:?}",
            array.data_type()
        );
    }
    let error = arrow_map_key_to_string(&Int32Array::from(vec![None]), 0).unwrap_err();
    assert!(
        error.to_string().contains("Parquet MAP key cannot be NULL"),
        "{error}"
    );
    for overflow in [i64::MAX, i64::MIN] {
        let array = TimestampSecondArray::from(vec![overflow]);
        assert!(arrow_map_key_to_string(&array, 0).is_err());
    }
}

#[test]
fn sub_microsecond_nanosecond_map_keys_are_rejected_while_duplicate_keys_keep_last_value() {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use arrow_array::builder::MapBuilder;
    use arrow_array::builder::StringBuilder;
    use arrow_array::builder::Time64NanosecondBuilder;
    use arrow_array::builder::TimestampNanosecondBuilder;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use bytes::Bytes;
    use goose_ir::ScalarValue;
    use goose_ir::variant::VariantRef;
    use goose_parquet::ParquetReadOptions;
    use goose_parquet::ParquetReader;
    use goose_vector::VectorError;
    use goose_vector::eval_memory::EvalMemoryScope;
    use goose_vector::eval_memory::EvalMemoryTracker;
    use parquet::arrow::ArrowWriter;

    let write_map = |map_array: Arc<dyn Array>| -> Bytes {
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "m",
            map_array.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![map_array]).unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    };

    // Even a single sub-microsecond nanosecond MAP key must be rejected to prevent silent
    // truncation on read or rewrite.
    let mut single_ts = MapBuilder::new(
        None,
        TimestampNanosecondBuilder::new(),
        StringBuilder::new(),
    );
    single_ts.keys().append_value(1_999);
    single_ts.values().append_value("a");
    single_ts.append(true).unwrap();

    let mut single_time =
        MapBuilder::new(None, Time64NanosecondBuilder::new(), StringBuilder::new());
    single_time.keys().append_value(1_999);
    single_time.values().append_value("a");
    single_time.append(true).unwrap();

    for map_array in [
        Arc::new(single_ts.finish()) as Arc<dyn Array>,
        Arc::new(single_time.finish()),
    ] {
        let reader = ParquetReader::from_bytes(write_map(map_array)).unwrap();
        let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "{err}");
    }

    // Legitimate duplicate identical Parquet MAP keys preserve last-value-wins semantics.
    let mut dup_map = MapBuilder::new(None, StringBuilder::new(), Int32Array::builder(2));
    dup_map.keys().append_value("k");
    dup_map.values().append_value(1);
    dup_map.keys().append_value("k");
    dup_map.values().append_value(2);
    dup_map.append(true).unwrap();

    let reader = ParquetReader::from_bytes(write_map(Arc::new(dup_map.finish()))).unwrap();
    let batches = reader.read(&ParquetReadOptions::default()).unwrap();
    let ScalarValue::Variant(v) = batches[0].column(0).get_scalar(0) else {
        panic!("expected Variant map");
    };
    assert_eq!(v.as_ref().get_field("k"), Some(VariantRef::Int(2)));

    // Binary hex MAP keys reserve transient scratch bytes against EvalMemoryScope.
    struct ZeroBudget;
    impl EvalMemoryTracker for ZeroBudget {
        fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
            if bytes > 0 {
                exn::bail!(VectorError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "zero eval budget",
                ));
            }
            Ok(())
        }
        fn release(&self, _bytes: usize) {}
    }

    let _scope = EvalMemoryScope::enter(Arc::new(ZeroBudget));
    let err = arrow_map_key_to_string(&BinaryArray::from_vec(vec![b"\x01\x02"]), 0).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded, "{err}");
}
