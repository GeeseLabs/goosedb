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
use goose_ir::ScalarValue;
use goose_parquet::metadata::test_utils::*;
use goose_parquet::schema::ScalarEncoding;
use goose_parquet::schema::map_parquet_type;
use goose_parquet::schema::scalar_encoding;
use goose_parquet::test_utils::int96_to_micros;
use parquet::basic::ColumnOrder;
use parquet::basic::SortOrder;
use parquet::basic::Type as PhysicalType;
use parquet::data_type::ByteArray;
use parquet::data_type::FixedLenByteArray;
use parquet::file::statistics::Statistics;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::ColumnDescriptor;
use parquet::schema::types::ColumnPath;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;

fn with_storage(
    desc: &ColumnDescriptor,
    physical_type: PhysicalType,
    type_length: i32,
) -> ColumnDescriptor {
    ColumnDescriptor::new(
        Arc::new(Type::PrimitiveType {
            basic_info: desc.self_type().get_basic_info().clone(),
            physical_type,
            type_length,
            scale: desc.type_scale(),
            precision: desc.type_precision(),
        }),
        0,
        0,
        ColumnPath::new(vec![desc.name().to_owned()]),
    )
}

#[test]
fn annotated_scalar_layout_rejects_mismatched_storage() {
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message root {
                REQUIRED INT64 stamp (TIMESTAMP(MICROS,false));
                REQUIRED INT32 time_ms (TIME(MILLIS,false));
                REQUIRED INT64 time_us (TIME(MICROS,false));
                REQUIRED INT64 time_ns (TIME(NANOS,false));
                REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
                REQUIRED INT64 legacy_stamp (TIMESTAMP_MILLIS);
                REQUIRED INT32 legacy_time (TIME_MILLIS);
            }",
        )
        .unwrap(),
    ));
    // The schema parser rejects invalid annotations, so construct the mismatched
    // descriptors directly to exercise the guards before physical decoding.
    for (index, physical_type, type_length) in [
        (0, PhysicalType::INT32, -1),
        (1, PhysicalType::INT64, -1),
        (2, PhysicalType::INT32, -1),
        (3, PhysicalType::INT32, -1),
        (4, PhysicalType::FIXED_LEN_BYTE_ARRAY, 15),
        (4, PhysicalType::BYTE_ARRAY, 16),
        (5, PhysicalType::FIXED_LEN_BYTE_ARRAY, 3),
        (5, PhysicalType::FLOAT, 2),
        (6, PhysicalType::INT32, -1),
        (7, PhysicalType::INT64, -1),
    ] {
        let desc = with_storage(&schema.column(index), physical_type, type_length);
        assert_eq!(
            map_parquet_type(&desc).unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
        assert!(
            matches!(scalar_encoding(&desc), Err(err) if err.code == goose_ir::ErrorCode::DataCorruption)
        );
    }
}

#[test]
fn scalar_annotations_validate_widths_and_decimal_capacity() {
    use PhysicalType::*;

    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message root {
                REQUIRED BINARY dec10 (DECIMAL(10,2));
                REQUIRED BINARY dec19 (DECIMAL(19,0));
                REQUIRED BINARY string (STRING);
                REQUIRED BINARY utf8 (UTF8);
                REQUIRED BINARY json (JSON);
                REQUIRED INT32 day (DATE);
                REQUIRED INT32 small (INTEGER(8,false));
                REQUIRED INT64 big (INTEGER(64,true));
                REQUIRED INT64 legacy_big (UINT_64);
                REQUIRED FIXED_LEN_BYTE_ARRAY(16) bytes;
                REQUIRED INT96 legacy_timestamp;
            }",
        )
        .unwrap(),
    ));

    for (index, physical, length) in [
        (0, INT32, -1),
        (0, FIXED_LEN_BYTE_ARRAY, 4),
        (0, DOUBLE, -1),
        (1, INT64, -1),
        (1, FIXED_LEN_BYTE_ARRAY, 17),
        (2, FIXED_LEN_BYTE_ARRAY, 16),
        (3, INT96, -1),
        (4, INT64, -1),
        (5, INT64, -1),
        (6, INT64, -1),
        (7, INT32, -1),
        (8, INT32, -1),
        (9, FIXED_LEN_BYTE_ARRAY, 0),
    ] {
        let invalid = with_storage(&schema.column(index), physical, length);
        assert_eq!(
            map_parquet_type(&invalid).unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }

    let fixed = with_storage(&schema.column(0), FIXED_LEN_BYTE_ARRAY, 5);
    assert_eq!(map_parquet_type(&fixed).unwrap(), DataType::Decimal(10, 2));
    assert!(matches!(
        scalar_encoding(&schema.column(10)),
        Ok(Some(ScalarEncoding::Int96))
    ));
    let annotated_int96 = with_storage(&schema.column(3), INT96, -1);
    assert!(matches!(
        scalar_encoding(&annotated_int96),
        Err(err) if err.code == goose_ir::ErrorCode::DataCorruption
    ));
}

#[test]
fn deprecated_statistics_require_boolean_or_signed_integer_physical_order() {
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message root {
                REQUIRED BOOLEAN flag;
                REQUIRED INT32 day (DATE);
                REQUIRED INT64 stamp (TIMESTAMP_MILLIS);
                REQUIRED INT32 unsigned (UINT_32);
                REQUIRED BINARY text (UTF8);
                REQUIRED DOUBLE fp;
            }",
        )
        .unwrap(),
    ));
    let cases = [
        (
            Statistics::boolean(Some(false), Some(true), None, Some(0), true),
            Some(ScalarValue::Boolean(false)),
        ),
        (
            Statistics::int32(Some(-1), Some(1), None, Some(0), true),
            Some(ScalarValue::Date32(-1)),
        ),
        (
            Statistics::int64(Some(-1), Some(1), None, Some(0), true),
            Some(ScalarValue::TimestampMicros(-1_000)),
        ),
        (
            Statistics::int32(Some(-1), Some(1), None, Some(0), true),
            None,
        ),
        (
            Statistics::byte_array(
                Some(ByteArray::from("a")),
                Some(ByteArray::from("z")),
                None,
                Some(0),
                true,
            ),
            None,
        ),
        (
            Statistics::double(Some(-1.0), Some(1.0), None, Some(0), true),
            None,
        ),
    ];
    for (index, (stats, expected_min)) in cases.into_iter().enumerate() {
        let desc = schema.column(index);
        let dt = map_parquet_type(&desc).unwrap();
        assert_eq!(
            stats_bytes_to_scalar(&stats, true, &dt, &desc),
            expected_min
        );
    }
}

#[test]
fn modern_floating_statistics_skip_nan_bounds_but_keep_infinity() {
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type("message root { REQUIRED FLOAT f; REQUIRED DOUBLE d; }").unwrap(),
    ));
    let cases = [
        (
            Statistics::float(Some(f32::NAN), Some(f32::INFINITY), None, Some(0), false),
            ScalarValue::Float32(f32::INFINITY),
        ),
        (
            Statistics::double(Some(f64::NAN), Some(f64::INFINITY), None, Some(0), false),
            ScalarValue::Float64(f64::INFINITY),
        ),
    ];
    for (index, (stats, expected_max)) in cases.into_iter().enumerate() {
        let desc = schema.column(index);
        let dt = map_parquet_type(&desc).unwrap();
        assert!(stats_bytes_to_scalar(&stats, true, &dt, &desc).is_none());
        assert_eq!(
            stats_bytes_to_scalar(&stats, false, &dt, &desc),
            Some(expected_max)
        );
    }
}

#[test]
fn uuid_and_float16_ignore_deprecated_statistics_bounds() {
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message root {
                REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
            }",
        )
        .unwrap(),
    ));
    for (index, data, expected) in [
        (
            0,
            vec![0; 16],
            ScalarValue::Utf8("00000000-0000-0000-0000-000000000000".to_string()),
        ),
        (1, vec![0, 0xbc], ScalarValue::Float32(-1.0)),
    ] {
        let desc = schema.column(index);
        let ty = map_parquet_type(&desc).unwrap();
        let value = FixedLenByteArray::from(data);
        for deprecated in [true, false] {
            let stats = Statistics::fixed_len_byte_array(
                Some(value.clone()),
                Some(value.clone()),
                None,
                Some(0),
                deprecated,
            );
            for is_min in [true, false] {
                let bound = stats_bytes_to_scalar(&stats, is_min, &ty, &desc);
                assert_eq!(bound, (!deprecated).then_some(expected.clone()));
            }
        }
    }
}

#[test]
fn column_order_rejects_undefined_non_boolean_non_signed_int_and_empty_fixed_bounds() {
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message root {
                REQUIRED BOOLEAN flag;
                REQUIRED INT32 i32_col;
                REQUIRED INT64 i64_col;
                REQUIRED INT32 uint_col (UINT_32);
                REQUIRED BINARY text (UTF8);
                REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
                REQUIRED BINARY dec (DECIMAL(10, 2));
                REQUIRED FIXED_LEN_BYTE_ARRAY(16) fixed_bin;
            }",
        )
        .unwrap(),
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::UNDEFINED,
        &schema.column(0)
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::UNDEFINED,
        &schema.column(1)
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::UNDEFINED,
        &schema.column(2)
    ));
    for col in [3, 4, 5, 6] {
        assert!(
            !is_column_order_compatible(ColumnOrder::UNDEFINED, &schema.column(col)),
            "UNDEFINED order must be rejected for column {col}"
        );
        assert!(!is_column_order_compatible(
            ColumnOrder::UNKNOWN,
            &schema.column(col)
        ));
    }
    assert!(is_column_order_compatible(
        ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
        &schema.column(4)
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::IEEE_754_TOTAL_ORDER,
        &schema.column(5)
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
        &schema.column(5)
    ));
    assert!(is_column_order_compatible(
        ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
        &schema.column(6)
    ));
    assert!(decode_statistic_bound(b"", &DataType::Binary, &schema.column(7)).is_none());
    assert_eq!(
        decode_statistic_bound(&[0xab; 16], &DataType::Binary, &schema.column(7)),
        Some(ScalarValue::Binary(vec![0xab; 16]))
    );
}

#[test]
fn int96_handles_signed_julian_day_and_rejects_excess_nanos() {
    let negative_julian = (-1_i32) as u32;
    let expected = (i128::from(-1) - 2_440_588) * 86_400_000_000;
    assert_eq!(
        int96_to_micros(&[0, 0, negative_julian]).unwrap(),
        expected as i64
    );
    let invalid_nanos = 86_400_000_000_000_u64;
    let err = int96_to_micros(&[
        invalid_nanos as u32,
        (invalid_nanos >> 32) as u32,
        2_440_588,
    ])
    .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
}
