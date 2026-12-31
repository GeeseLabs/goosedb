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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::PartitionTransform as Transform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;
use goose_lakehouse::iceberg::manifest::PartitionFieldSummary;
use goose_lakehouse::test_utils::iceberg::partition::partition_hash;
use goose_lakehouse::test_utils::iceberg::reader::partition::*;

#[test]
fn temporal_bounds_prune_manifest_summaries_and_file_partitions() {
    let schema = Schema::new(vec![
        goose_ir::Field::new("event_day", DataType::Date32, true),
        goose_ir::Field::new("event_time", DataType::TimestampMicros, true),
    ]);
    let late_1969 = ScalarValue::Date32(parse_date32("1969-12-31").unwrap());
    let first_1970 = ScalarValue::Date32(0);
    let first_hour = ScalarValue::TimestampMicros(0);
    let last_hour = ScalarValue::TimestampMicros(-1);

    let mut pruner = PartitionPruner::new(&schema);
    pruner.add_summary(
        0,
        Transform::Month,
        &PartitionFieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: Some((-1i32).to_le_bytes().to_vec()),
            upper_bound: Some((-1i32).to_le_bytes().to_vec()),
        },
    );
    pruner.add_file(0, Transform::Day, Some(&late_1969));
    pruner.add_file(1, Transform::Hour, Some(&ScalarValue::Int32(-1)));
    for (column, same, excluded) in [
        ("event_day", late_1969, first_1970),
        ("event_time", last_hour, first_hour),
    ] {
        assert!(!pruner.can_prune(&[goose_ir::col(column).eq(goose_ir::lit(same))]));
        assert!(pruner.can_prune(&[goose_ir::col(column).eq(goose_ir::lit(excluded))]));
    }
}

#[test]
fn absent_partition_bounds_do_not_prove_all_values_are_null() {
    let schema = Schema::new(vec![goose_ir::Field::new("n", DataType::Int64, true)]);
    let mut pruner = PartitionPruner::new(&schema);
    pruner.add_summary(
        0,
        Transform::Identity,
        &PartitionFieldSummary {
            contains_null: true,
            contains_nan: None,
            lower_bound: None,
            upper_bound: None,
        },
    );
    assert!(!pruner.can_prune(&[Expr::IsNotNull(Box::new(goose_ir::col("n")))]));
}

#[test]
fn bucket_and_prefix_projections_keep_compatible_values_and_sql_nulls() {
    let schema = Schema::new(vec![
        goose_ir::Field::new("id", DataType::Int64, true),
        goose_ir::Field::new("prefix", DataType::Utf8, true),
        goose_ir::Field::new("binary", DataType::Binary, true),
    ]);
    let mut pruner = PartitionPruner::new(&schema);
    let bucket = (partition_hash(&ScalarValue::Int64(34)).unwrap() & 0x7fff_ffff) % 31;
    let outsider = (0..34)
        .find(|value| {
            (partition_hash(&ScalarValue::Int64(*value)).unwrap() & 0x7fff_ffff) % 31 != bucket
        })
        .unwrap();
    pruner.add_file(
        0,
        Transform::Bucket(31),
        Some(&ScalarValue::Int32(bucket as i32)),
    );
    pruner.add_file(
        1,
        Transform::Truncate(3),
        Some(&ScalarValue::Utf8("ice".into())),
    );
    pruner.add_file(2, Transform::Identity, None);
    assert!(!pruner.can_prune(&[goose_ir::col("id").eq(goose_ir::lit(ScalarValue::Int64(34)))]));
    assert!(
        pruner.can_prune(&[goose_ir::col("id").eq(goose_ir::lit(ScalarValue::Int64(outsider)))])
    );
    assert!(pruner.can_prune(&[Expr::IsNull(Box::new(goose_ir::col("id")))]));
    assert!(pruner.can_prune(&[Expr::IsNotNull(Box::new(goose_ir::col("binary")))]));
    assert!(!pruner.can_prune(&[
        goose_ir::col("prefix").eq(goose_ir::lit(ScalarValue::Utf8("iceberg".into())))
    ]));
    assert!(
        pruner.can_prune(&[
            goose_ir::col("prefix").eq(goose_ir::lit(ScalarValue::Utf8("icf".into())))
        ])
    );
}

#[test]
fn projected_bounds_keep_rows_matching_cross_type_comparisons() {
    let schema = Schema::new(vec![
        goose_ir::Field::new("amount", DataType::Decimal(38, 0), true),
        goose_ir::Field::new("text_date", DataType::Utf8, true),
    ]);
    let coefficient = 1_i128 << 53;
    let stored_decimal = ScalarValue::Decimal128(coefficient + 1, 38, 0);
    let rounded_decimal = ScalarValue::Decimal128(coefficient, 38, 0);
    let date_text = ScalarValue::Utf8(" 2020-01-01".into());
    let rendered_date = ScalarValue::Utf8("2020-01-01".into());
    let date = ScalarValue::Date32(parse_date32("2020-01-01").unwrap());
    let slot = |value| ScalarValue::Int32((partition_hash(value).unwrap() & 15) as i32);
    assert_ne!(slot(&stored_decimal), slot(&rounded_decimal));
    assert_ne!(slot(&date_text), slot(&rendered_date));

    let mut bucket = PartitionPruner::new(&schema);
    bucket.add_file(0, Transform::Bucket(16), Some(&slot(&stored_decimal)));
    bucket.add_file(1, Transform::Bucket(16), Some(&slot(&date_text)));
    let decimal_filter = goose_ir::col("amount").eq(goose_ir::lit(coefficient as f64));
    let date_filter = goose_ir::col("text_date").eq(goose_ir::lit(date.clone()));
    assert!(!bucket.can_prune(&[decimal_filter]));
    assert!(!bucket.can_prune(std::slice::from_ref(&date_filter)));
    assert!(bucket.can_prune(&[goose_ir::col("amount").eq(goose_ir::lit(rounded_decimal))]));
    assert!(bucket.can_prune(&[goose_ir::col("text_date").eq(goose_ir::lit(rendered_date))]));

    let mut truncate = PartitionPruner::new(&schema);
    truncate.add_file(
        1,
        Transform::Truncate(4),
        Some(&ScalarValue::Utf8(" 202".into())),
    );
    assert!(!truncate.can_prune(&[date_filter]));
}

#[test]
fn numeric_truncate_bounds_cannot_assume_wrapped_keys_are_positive() {
    let limit = i32::MAX as u32 / 2;
    for key in [ScalarValue::Int32(0), ScalarValue::Int64(0)] {
        assert!(truncate_upper(&key, limit).is_some());
        assert!(truncate_upper(&key, limit + 1).is_none());
    }
    assert!(truncate_upper(&ScalarValue::Int32(2_147_483_646), 10).is_none());
    assert!(truncate_upper(&ScalarValue::Int64(i64::MAX - 2), 10).is_none());
    assert_eq!(
        truncate_upper(&ScalarValue::Int32(-10), 10),
        Some(ScalarValue::Int32(-1))
    );
    let bounds = |lo, hi, width| {
        source_bounds(
            Transform::Truncate(width),
            &ScalarValue::Int64(lo),
            &ScalarValue::Int64(hi),
            &DataType::Int64,
        )
    };
    let end = i64::from(i32::MAX);
    assert!(bounds(end - 8, end - 8, 10).is_none());
    assert!(bounds(10, end + 10, 10).is_none());
    assert!(bounds(10, end - 9, 10).is_some());
    assert!(bounds(end + 1, end + 10, 10).is_some());
    assert!(bounds(10, end + 10, 1).is_some());
}
