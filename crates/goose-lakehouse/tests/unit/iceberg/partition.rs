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

use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::parse_date32;
use goose_ir::types::parse_iso_timestamp_micros;
use goose_lakehouse::test_utils::iceberg::partition::*;

#[test]
fn partition_hash_matches_iceberg_appendix_b() {
    let day = parse_date32("2017-11-16").unwrap();
    let time = parse_iso_timestamp_micros("2017-11-16T22:31:08").unwrap();
    for (value, expected) in [
        (ScalarValue::Int32(34), 2_017_239_379),
        (ScalarValue::Int64(34), 2_017_239_379),
        (ScalarValue::Decimal128(1420, 4, 2), -500_754_589),
        (ScalarValue::Date32(day), -653_330_422),
        (ScalarValue::Int64(81_068_000_000), -662_762_989), // 22:31:08
        (ScalarValue::TimestampMicros(time), -2_047_944_441),
        (ScalarValue::TimestampMicros(time + 1), -1_207_196_810),
        (ScalarValue::Utf8("iceberg".into()), 1_210_000_089),
        (ScalarValue::Binary(vec![0, 1, 2, 3]), -188_683_207),
    ] {
        assert_eq!(partition_hash(&value), Some(expected as u32), "{value:?}");
        assert_eq!(
            transform_value(PartitionTransform::Bucket(31), value).unwrap(),
            ScalarValue::Int32((expected & i32::MAX) % 31),
        );
    }
}

#[test]
fn truncate_at_integer_limits_never_wraps() {
    for value in [ScalarValue::Int32(i32::MIN), ScalarValue::Int64(i64::MIN)] {
        assert_eq!(
            transform_value(PartitionTransform::Truncate(2), value.clone()).unwrap(),
            value
        );
        assert_eq!(
            transform_value(PartitionTransform::Truncate(10), value)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
    }
    assert_eq!(
        transform_value(
            PartitionTransform::Truncate(10),
            ScalarValue::Decimal128(-999, 3, 2)
        )
        .unwrap_err()
        .code,
        goose_ir::ErrorCode::Overflow
    );
}

#[test]
fn temporal_offsets_floor_before_the_epoch() {
    for (timestamp, month, day) in [
        (-MICROS_PER_DAY - 1, -1, -2),
        (-1, -1, -1),
        (0, 0, 0),
        (31 * MICROS_PER_DAY, 1, 31),
        (-366 * MICROS_PER_DAY, -13, -366),
    ] {
        for input in [
            ScalarValue::TimestampMicros(timestamp),
            ScalarValue::Date32(day),
        ] {
            assert_eq!(
                transform_value(PartitionTransform::Month, input.clone()).unwrap(),
                ScalarValue::Int32(month)
            );
            assert_eq!(
                transform_value(PartitionTransform::Day, input).unwrap(),
                ScalarValue::Date32(day)
            );
        }
    }
}

#[test]
fn identity_transform_preserves_all_scalar_types() {
    let ts = parse_iso_timestamp_micros("2026-01-15T12:34:56").unwrap();
    for value in [
        ScalarValue::TimestampMicros(ts),
        ScalarValue::Boolean(true),
        ScalarValue::Float64(3.25),
        ScalarValue::Int64(42),
        ScalarValue::Utf8("us-east".into()),
        ScalarValue::Null(goose_ir::DataType::TimestampMicros),
        ScalarValue::Null(goose_ir::DataType::Boolean),
    ] {
        assert_eq!(
            transform_value(PartitionTransform::Identity, value.clone()).unwrap(),
            value
        );
    }
}
