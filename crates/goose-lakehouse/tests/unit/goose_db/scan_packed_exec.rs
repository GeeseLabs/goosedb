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

use goose_function::predicate::EarlyPredicate;
use goose_function::stats::ColumnStats;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_lakehouse::test_utils::goose_db::scan::packed_exec::*;
use goose_vector::RuntimeFilter;

#[test]
fn stripe_always_true_certificates_are_sound_across_bounds_nulls_like_and_runtime_filters() {
    let stats = ColumnStats {
        min: Some(ScalarValue::Date32(10_000)),
        max: Some(ScalarValue::Date32(10_400)),
        null_count: Some(0),
        nan_count: None,
    };
    assert!(stripe_always_true_by_predicates(
        &stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::LtEq,
            lit: ScalarValue::Date32(10_400),
        }]
    ));
    assert!(!stripe_always_true_by_predicates(
        &stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::Lt,
            lit: ScalarValue::Date32(10_400),
        }]
    ));

    // Nulls > 0 must reject value comparisons!
    let nullable_stats = ColumnStats {
        null_count: Some(1),
        ..stats.clone()
    };
    assert!(!stripe_always_true_by_predicates(
        &nullable_stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::LtEq,
            lit: ScalarValue::Date32(20_000),
        }]
    ));

    // Hash-membership RuntimeFilter must NEVER be certified always-true even when bounds cover!
    let rf_hash = RuntimeFilter::from_i64_keys("k", &[10, 50]);
    let int_stats = ColumnStats {
        min: Some(ScalarValue::Int64(20)),
        max: Some(ScalarValue::Int64(30)),
        null_count: Some(0),
        nan_count: None,
    };
    assert!(!stripe_always_true_by_predicates(
        &int_stats,
        100,
        &DataType::Int64,
        &[EarlyPredicate::Runtime(rf_hash)]
    ));

    // Pure LIKE prefix certificate.
    let str_stats = ColumnStats {
        min: Some(ScalarValue::Utf8("PROMO-AAA".to_owned())),
        max: Some(ScalarValue::Utf8("PROMO-ZZZ".to_owned())),
        null_count: Some(0),
        nan_count: None,
    };
    assert!(stripe_always_true_by_predicates(
        &str_stats,
        100,
        &DataType::Utf8,
        &[EarlyPredicate::Like("PROMO%".to_owned())]
    ));
    assert!(!stripe_always_true_by_predicates(
        &str_stats,
        100,
        &DataType::Utf8,
        &[EarlyPredicate::Like("PROMO%X".to_owned())]
    ));
}
