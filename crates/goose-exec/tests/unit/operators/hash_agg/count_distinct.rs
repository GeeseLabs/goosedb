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

use goose_exec::test_utils::operators::hash_agg::count_distinct::*;
use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;

#[test]
fn flat_u64_distinct_counts_merge_wide_and_narrow_keys_without_losing_multiplicity() {
    let mut left = DistinctCounts::new(&DataType::Int64);
    let mut right = DistinctCounts::new(&DataType::Int64);
    for _ in 0..4 {
        left.push();
    }
    for _ in 0..2 {
        right.push();
    }
    for key in (0..12).chain([i64::MIN, i64::MAX, -1, 0]) {
        right.add(1, &ScalarValue::Int64(key));
        left.add(2, &ScalarValue::Int64(key));
    }
    left.merge(0, &right, 1);
    left.merge(2, &right, 1);
    left.merge(3, &right, 0);
    let out = left.emit(0, 4);
    assert_eq!(
        (0..4).map(|i| out.get_scalar(i)).collect::<Vec<_>>(),
        [15, 0, 15, 0].map(ScalarValue::Int64)
    );
    let before = left.approx_memory_bytes();
    for key in -75..75 {
        right.add(0, &ScalarValue::Int64(key));
    }
    left.merge(1, &right, 0);
    let after_first = left.approx_memory_bytes();
    assert!(after_first >= before);
    left.merge(1, &right, 0);
    assert_eq!(left.approx_memory_bytes(), after_first);
    let out = left.emit(0, 4);
    assert_eq!(out.get_scalar(1), ScalarValue::Int64(150));
}

#[test]
fn flat_u32_and_u64_sets_dedup_per_group_and_track_bytes() {
    let mut u32_set = FlatSetU32::default();
    assert_eq!(u32_set.bytes(), 0);
    assert!(u32_set.insert(0, 10));
    assert!(!u32_set.insert(0, 10));
    assert!(u32_set.insert(1, 10));
    assert_eq!(u32_set.len(), 2);
    assert!(u32_set.bytes() >= 16 * 8);

    let mut u64_set = FlatSetU64::default();
    for g in 0..500u32 {
        for v in [i64::MIN as u64, 0, u64::MAX, 5_000_000_000 + u64::from(g)] {
            assert!(u64_set.insert(g, v));
            assert!(!u64_set.insert(g, v));
        }
    }
    assert_eq!(u64_set.len(), 2_000);
    assert!(u64_set.bytes() >= 2_000 * 12);
}

#[test]
fn flat_distinct_sets_grow_only_for_new_keys_at_load_limits() {
    fn check<S>(
        mut set: S,
        limit: u32,
        insert: impl Fn(&mut S, u32) -> bool,
        state: impl Fn(&S) -> (usize, usize),
    ) {
        for key in 0..limit {
            assert!(insert(&mut set, key));
        }
        let before = state(&set);
        for key in 0..limit {
            assert!(!insert(&mut set, key));
        }
        assert_eq!(state(&set), before);
        assert!(insert(&mut set, limit));
        let (len, bytes) = state(&set);
        assert_eq!(len, limit as usize + 1);
        assert!(bytes > before.1);
        for key in 0..=limit {
            assert!(!insert(&mut set, key));
        }
    }

    // Occupancy limits for 16, 32 and 64 slots.
    for limit in [11, 22, 44] {
        check(
            FlatSetU32::default(),
            limit,
            |set, key| set.insert(key % 2, key / 2),
            |set| (set.len(), set.bytes()),
        );
    }
    for limit in [12, 24, 48] {
        check(
            FlatSetBytes::new(false),
            limit,
            |set, key| {
                // Force hash collisions across groups, inline keys and matching page tags.
                let payload = u64::from(key / 2).to_be_bytes();
                let start = usize::from(key % 4 < 2);
                set.insert_with_hash(key % 2, &payload[start..], 7)
            },
            |set| (set.len(), set.bytes()),
        );
    }
}

#[test]
fn flat_bytes_distinct_handles_inline_pages_and_merges() {
    let mut dst = DistinctCounts::new(&DataType::Utf8);
    dst.push();
    dst.push();
    let payload = |i| format!("repeated string with a common prefix {i}");
    for i in 0..100 {
        dst.add(i % 2, &ScalarValue::Utf8(payload(i)));
    }
    let before = dst.approx_memory_bytes();
    dst.add(1, &ScalarValue::Utf8(payload(11)));
    assert_eq!(dst.approx_memory_bytes(), before);

    let mut src = DistinctCounts::new(&DataType::Utf8);
    src.push();
    src.add(0, &ScalarValue::Utf8(payload(11)));
    src.add(0, &ScalarValue::Utf8(String::new()));
    src.add(
        0,
        &ScalarValue::Utf8("new distinct text beyond the inline limit".into()),
    );
    dst.merge(1, &src, 0);
    dst.merge(1, &src, 0);
    assert_eq!(dst.emit(1, 2).get_scalar(0), ScalarValue::Int64(52));

    // A large value occupies one sealed 64 KiB+ page; the empty key and its neighbor remain
    // distinguishable after merging across pages.
    let large = "x".repeat(90_000);
    src.add(0, &ScalarValue::Utf8(large));
    src.add(0, &ScalarValue::Utf8("next page".into()));
    dst.merge(1, &src, 0);
    let bytes = dst.approx_memory_bytes();
    dst.merge(1, &src, 0);
    assert_eq!(dst.approx_memory_bytes(), bytes);
    assert_eq!(dst.emit(1, 2).get_scalar(0), ScalarValue::Int64(54));
}

#[test]
fn flat_distinct_sums_accumulate_dedup_and_merge_across_numeric_types() {
    let schema = Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("u", DataType::UInt64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ]);
    let spec_i = AggSpec::from_expr(
        &Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col_ref(schema.field(0))],
            order_by: vec![],
            distinct: true,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        },
        &schema,
    )
    .unwrap();
    let mut a = DistinctSums::try_new(&spec_i).unwrap();
    let mut b = DistinctSums::try_new(&spec_i).unwrap();
    a.push();
    a.push();
    b.push();
    for v in [10, 20, 10, -5] {
        a.add(0, &ScalarValue::Int64(v));
    }
    for v in [20, 30, -5] {
        b.add(0, &ScalarValue::Int64(v));
    }
    a.merge(0, &b, 0);
    let out = a.emit(0, 2, &spec_i).unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Int64(55));
    assert_eq!(out.get_scalar(1), ScalarValue::Null(DataType::Int64));

    let spec_d = AggSpec::from_expr(
        &Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col_ref(schema.field(2))],
            order_by: vec![],
            distinct: true,
            filter: None,
            data_type: DataType::Decimal(38, 2),
            ignore_nulls: false,
            limit: None,
        },
        &schema,
    )
    .unwrap();
    let mut da = DistinctSums::try_new(&spec_d).unwrap();
    da.push();
    for v in [125, 250, 125, -75] {
        da.add(0, &ScalarValue::Decimal128(v, 10, 2));
    }
    let dec_out = da.emit(0, 1, &spec_d).unwrap();
    assert_eq!(dec_out.get_scalar(0), ScalarValue::Decimal128(300, 38, 2));
}
