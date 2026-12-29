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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::decoder::test_utils::compiled_pred::*;

#[test]
fn intersect_integer_bounds_before_decoding() {
    let cmp = |op, n| EarlyPredicate::Cmp {
        op,
        lit: ScalarValue::Int64(n),
    };
    let p = [
        cmp(BinaryOp::GtEq, 3),
        cmp(BinaryOp::Lt, 9),
        cmp(BinaryOp::Gt, 4),
    ];
    assert!(matches!(
        CompiledI32::compile(&DataType::Int32, &p),
        Some(CompiledI32::SingleBetween { lo: 5, hi: 8 })
    ));
    assert!(matches!(
        CompiledI64::compile(&DataType::Int64, &p),
        Some(CompiledI64::SingleBetween { lo: 5, hi: 8 })
    ));
    for p in [
        [cmp(BinaryOp::Gt, i64::MAX), cmp(BinaryOp::LtEq, i64::MAX)],
        [cmp(BinaryOp::Lt, i64::MIN), cmp(BinaryOp::GtEq, i64::MIN)],
    ] {
        assert!(matches!(
            CompiledI64::compile(&DataType::Int64, &p),
            Some(CompiledI64::AlwaysFalse)
        ));
    }
    let p = [
        cmp(BinaryOp::Gt, i32::MAX as i64),
        cmp(BinaryOp::LtEq, i64::MAX),
    ];
    assert!(matches!(
        CompiledI32::compile(&DataType::Int32, &p),
        Some(CompiledI32::AlwaysFalse)
    ));
    assert!(matches!(
        CompiledI64::compile(&DataType::Int64, &p),
        Some(CompiledI64::SingleBetween { .. })
    ));
}

#[test]
fn compiled_timestamp_predicates_bail_out_on_date32_literals() {
    let preds = [EarlyPredicate::InSet(vec![
        ScalarValue::Date32(-1),
        ScalarValue::TimestampMicros(0),
    ])];
    assert!(CompiledPreds::compile(&DataType::TimestampMicros, &preds).is_none());
    assert!(
        CompiledPreds::compile(
            &DataType::TimestampMicros,
            &[EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Date32(-1),
            }]
        )
        .is_none()
    );
    assert!(
        CompiledPreds::compile(
            &DataType::TimestampMicros,
            &[EarlyPredicate::Between {
                low: ScalarValue::Date32(-1),
                high: ScalarValue::TimestampMicros(0),
            }]
        )
        .is_none()
    );
    assert!(CompiledPreds::compile(&DataType::Int64, &preds).is_some());

    // End-to-end decoded MembershipSet selects -86_400_000_000 (1969-12-31 00:00:00), not -1.
    let ts_vec = goose_vector::Vector::from_scalars(
        &DataType::TimestampMicros,
        &[
            ScalarValue::TimestampMicros(-86_400_000_000),
            ScalarValue::TimestampMicros(-1),
        ],
    )
    .unwrap();
    let sel = goose_function::predicate::eval_early_predicates(&preds, &ts_vec, None).unwrap();
    assert_eq!(sel.to_indices(), vec![0]);
}
