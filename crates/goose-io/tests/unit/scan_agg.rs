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

use goose_io::format::scan_agg::ScanAggPartialBuilder;
use goose_io::format::scan_agg::WIDE_DECIMAL_RADIX;
use goose_io::format::scan_agg::WideDecimalAccumulator;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;

#[test]
fn wide_decimal_accumulator_carries_and_cancels_across_limbs() {
    let mut acc = WideDecimalAccumulator::default();
    let half_max = i128::MAX / 2 + 10;
    acc.add(half_max).unwrap();
    acc.add(half_max).unwrap();
    let (low, high) = acc.parts().unwrap();
    assert!(high > 0);
    assert!((0..WIDE_DECIMAL_RADIX).contains(&low));

    // Subtracting the carried magnitude back down fits cleanly in `narrow()`.
    acc.add(-half_max).unwrap();
    assert_eq!(acc.narrow().unwrap(), half_max);
}

#[test]
fn scan_agg_partial_builder_emits_accumulated_empty_and_scalar_states() {
    let partial_schema = Arc::new(Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_lo", DataType::Int64, true),
        Field::new("sum_hi", DataType::Int64, true),
        Field::new("w_cnt", DataType::Int64, false),
        Field::new("w_lo", DataType::Decimal(38, 2), false),
        Field::new("w_hi", DataType::Decimal(38, 0), false),
        Field::new("min_v", DataType::Int32, true),
    ]));
    let specs = vec![
        ScanAggSpec {
            op: ScanAggOp::CountStar,
            state_kind: ScanAggStateKind::CountI64,
        },
        ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 0 },
            state_kind: ScanAggStateKind::SignedIntSum2,
        },
        ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 1 },
            state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
        },
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 2 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
    ];

    let empty = ScanAggPartialBuilder::build_empty(&specs, Arc::clone(&partial_schema)).unwrap();
    assert_eq!(empty.num_rows, 1);
    assert_eq!(empty.columns[0].get_scalar(0), ScalarValue::Int64(0));
    assert!(empty.columns[1].get_scalar(0).is_null());
    assert!(empty.columns[2].get_scalar(0).is_null());
    assert_eq!(empty.columns[3].get_scalar(0), ScalarValue::Int64(0));
    assert_eq!(
        empty.columns[4].get_scalar(0),
        ScalarValue::Decimal128(0, 38, 2)
    );
    assert_eq!(
        empty.columns[5].get_scalar(0),
        ScalarValue::Decimal128(0, 38, 0)
    );
    assert!(empty.columns[6].get_scalar(0).is_null());

    let mut sum_acc = WideDecimalAccumulator::default();
    sum_acc.add(i128::from(i64::MAX) + 5).unwrap();
    let mut wide_acc = WideDecimalAccumulator::default();
    wide_acc.add(WIDE_DECIMAL_RADIX * 3 + 42).unwrap();
    let mut min_acc = WideDecimalAccumulator::default();
    min_acc.set_value(-7);

    let mut builder = ScanAggPartialBuilder::new(Arc::clone(&partial_schema));
    builder
        .push_accumulated(&specs[0].state_kind, 11, WideDecimalAccumulator::default())
        .unwrap();
    builder
        .push_accumulated(&specs[1].state_kind, 2, sum_acc)
        .unwrap();
    builder
        .push_accumulated(&specs[2].state_kind, 4, wide_acc)
        .unwrap();
    builder
        .push_accumulated(&specs[3].state_kind, 4, min_acc)
        .unwrap();
    let batch = builder.finish().unwrap();
    assert_eq!(batch.columns[0].get_scalar(0), ScalarValue::Int64(11));
    assert_eq!(
        batch.columns[4].get_scalar(0),
        ScalarValue::Decimal128(42, 38, 2)
    );
    assert_eq!(
        batch.columns[5].get_scalar(0),
        ScalarValue::Decimal128(3, 38, 0)
    );
    assert_eq!(batch.columns[6].get_scalar(0), ScalarValue::Int32(-7));

    // Scalar-state path shared with Parquet footer aggregates validates schema types.
    let scalar_schema = Arc::new(Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("max_s", DataType::Utf8, true),
    ]));
    let mut sb = ScanAggPartialBuilder::new(scalar_schema);
    sb.push_scalar(&ScanAggStateKind::CountI64, ScalarValue::Int64(99))
        .unwrap();
    assert!(
        sb.push_scalar(
            &ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Utf8,
            },
            ScalarValue::Int64(1),
        )
        .is_none()
    );
    sb.push_scalar(
        &ScanAggStateKind::MinMaxScalar {
            output_type: DataType::Utf8,
        },
        ScalarValue::Utf8("zzz".to_owned()),
    )
    .unwrap();
    let sbatch = sb.finish().unwrap();
    assert_eq!(sbatch.columns[0].get_scalar(0), ScalarValue::Int64(99));
    assert_eq!(
        sbatch.columns[1].get_scalar(0),
        ScalarValue::Utf8("zzz".to_owned())
    );
}
