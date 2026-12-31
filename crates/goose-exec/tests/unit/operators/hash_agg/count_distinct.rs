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

fn distinct_sum(schema: &Schema, index: usize) -> AggSpec {
    let mut expr = goose_ir::sum(col_ref(schema.field(index)));
    let Expr::Aggregate { distinct, .. } = &mut expr else {
        unreachable!()
    };
    *distinct = true;
    AggSpec::from_expr(&expr, schema).unwrap()
}

#[test]
fn distinct_and_fallback_group_buffers_pay_the_replacement_peak() {
    use std::sync::Arc;

    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::slot::AggSlot;
    use goose_exec::test_utils::operators::hash_agg::slot::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::table::I64AggTable;

    let schema = Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, true),
        Field::new("u", DataType::UInt64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ]);
    let mut specs = schema
        .fields()
        .iter()
        .map(|field| {
            AggSpec::from_expr(&goose_ir::count_distinct(col_ref(field)), &schema).unwrap()
        })
        .collect::<Vec<_>>();
    specs.extend((2..schema.fields().len()).map(|i| distinct_sum(&schema, i)));
    specs.push(AggSpec::from_expr(&goose_ir::min(col_ref(schema.field(0))), &schema).unwrap());
    let specs = Arc::new(specs);
    let make = |keys: std::ops::Range<i64>| {
        let mut table = I64AggTable::with_config(&DataType::Int64, specs.clone(), 32);
        for key in keys {
            table.find_or_insert(key, goose_ir::hash::hash_u64(key as u64));
        }
        table
    };
    // At eight groups all buffers (including byte masks) are full.
    let row_bytes = (make(0..8).approx_memory_bytes() - make(0..0).approx_memory_bytes()) / 8;
    for (start, end) in [(0, 1), (8, 9), (16, 21)] {
        let mut base = make(0..start);
        let first = (start - 1).max(0);
        let mut donor = make(first..end);
        // Update Boolean masks only, so the sets themselves stay empty.
        for gid in 0..donor.num_groups {
            donor.accs.cols[0].add_scalar_at(gid, &ScalarValue::Boolean(true));
        }
        let before = base.approx_memory_bytes();
        let inputs = before + donor.approx_memory_bytes();
        let delta = (end - start) as usize * row_bytes;
        // MIN(Boolean) replaces the widest buffer last, with its old slots still live.
        let peak = delta + start as usize * size_of::<AggSlot>();
        let pool = goose_exec::MemoryPool::new(inputs + peak);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "inputs");
        charge.try_grow(inputs).unwrap();
        let mut blocker = MemoryReservation::new(Some(pool.clone()), "competitor");
        blocker.try_grow(1).unwrap();
        assert_eq!(
            base.merge_from(&mut donor, &mut charge).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(
            (base.num_groups, base.approx_memory_bytes(), charge.bytes()),
            (start as usize, before, inputs)
        );
        assert_eq!(donor.approx_memory_bytes(), inputs - before);
        drop(blocker);
        base.merge_from(&mut donor, &mut charge).unwrap();
        assert_eq!(pool.peak_bytes(), pool.limit_bytes());
        assert_eq!(charge.bytes(), inputs + delta);
        assert_eq!(base.approx_memory_bytes(), before + delta);
        assert_eq!(base.num_groups, end as usize);
        let out = base
            .accs
            .emit_columns(0, base.num_groups, HashAggMode::Single)
            .unwrap();
        for gid in 0..end {
            assert_eq!(
                out[0].get_scalar(gid as usize),
                ScalarValue::Int64(i64::from(gid >= first))
            );
        }
    }
}

#[test]
fn distinct_pairs_pay_only_for_new_values_in_existing_groups() {
    use std::sync::Arc;

    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::slot::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::table::I64AggTable;

    // Cross the slot load limits and the inline group map boundary.
    for (ty, limit, sum, groups) in [
        (DataType::Int32, 11, false, 2),
        (DataType::Int64, 22, true, 17),
        (DataType::Decimal(10, 2), 44, false, 16),
        (DataType::Utf8, 12, false, 19),
    ] {
        let schema = Schema::new(vec![Field::nullable("v", ty.clone())]);
        let spec = if sum {
            distinct_sum(&schema, 0)
        } else {
            AggSpec::from_expr(&goose_ir::count_distinct(col_ref(schema.field(0))), &schema)
                .unwrap()
        };
        let specs = Arc::new(vec![spec]);
        let make = |n: i64, reverse: bool| {
            let mut t = I64AggTable::with_config(&DataType::Int64, Arc::clone(&specs), 32);
            for idx in 0..groups {
                let k = if reverse { groups - 1 - idx } else { idx };
                if k != 0 {
                    t.find_or_insert(k, goose_ir::hash::hash_u64(k as u64));
                    continue;
                }
                let gid = t.find_or_insert_null();
                for x in 1..=n {
                    let value = match ty {
                        DataType::Int32 => ScalarValue::Int32(x as i32),
                        DataType::Int64 => ScalarValue::Int64(x),
                        DataType::Decimal(p, s) => ScalarValue::Decimal128(x as i128, p, s),
                        DataType::Utf8 => ScalarValue::Utf8(x.to_string()),
                        _ => unreachable!(),
                    };
                    t.accs.cols[0].add_scalar_at(gid as usize, &value);
                }
            }
            t
        };
        let mut base = make(limit, false);
        let mut donor = make(limit + 1, true);
        let before = base.approx_memory_bytes();
        let after = donor.approx_memory_bytes();
        let replacement = after - make(0, false).approx_memory_bytes();
        let inputs = before + after;

        // Reversing the group IDs remaps the NULL group without growing its set.
        let scratch = goose_exec::MemoryPool::new(4096);
        base.merge_from(
            &mut make(limit, true),
            &mut MemoryReservation::new(Some(scratch.clone()), "map"),
        )
        .unwrap();
        assert_eq!(base.approx_memory_bytes(), before);
        assert_eq!(scratch.reserved_bytes(), 0);
        let pool = goose_exec::MemoryPool::new(inputs + replacement + scratch.peak_bytes());
        let mut charge = MemoryReservation::new(Some(pool.clone()), "inputs");
        charge.try_grow(inputs).unwrap();
        let mut blocker = MemoryReservation::new(Some(pool.clone()), "competitor");
        blocker.try_grow(1).unwrap();
        assert_eq!(
            base.merge_from(&mut donor, &mut charge).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(
            (
                base.approx_memory_bytes(),
                donor.approx_memory_bytes(),
                charge.bytes()
            ),
            (before, after, inputs)
        );
        drop(blocker);
        base.merge_from(&mut donor, &mut charge).unwrap();
        assert_eq!(base.approx_memory_bytes(), after);
        assert_eq!(charge.bytes(), 2 * after);
        let out = base
            .accs
            .emit_columns(0, base.num_groups, HashAggMode::Single)
            .unwrap();
        let n = limit + 1;
        assert_eq!(
            out[0].get_scalar(0),
            ScalarValue::Int64(if sum { n * (n + 1) / 2 } else { n })
        );
        assert_eq!(
            out[0].get_scalar(base.num_groups - 1),
            if sum {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(0)
            }
        );
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn distinct_byte_payloads_fit_exactly_and_retry_after_pressure() {
    use std::sync::Arc;

    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::slot::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::table::I64AggTable;

    let schema = Schema::new(vec![Field::nullable("v", DataType::Utf8)]);
    let count = goose_ir::count_distinct(col_ref(schema.field(0)));
    let specs = Arc::new(vec![AggSpec::from_expr(&count, &schema).unwrap()]);
    let make = |v| {
        let mut t = I64AggTable::with_config(&DataType::Int64, Arc::clone(&specs), 16);
        let gid = t.find_or_insert_null();
        t.accs.cols[0].add_scalar_at(gid as usize, &ScalarValue::Utf8(v));
        t
    };

    // First page, replacement, exact page boundary, seal and oversized value.
    // Both inputs already have slots. The only growth comes from the payload.
    for (seed, len, retained, transient) in [
        (7, 8, 4096, 0),
        (4092, 8, 4096, 4096),
        (7, 4093, 4097, 0),
        (7, 65532, 65536, 0),
        (8, 65532, 65536 + size_of::<Vec<u8>>(), 0),
        (8, 65533, 65533 + size_of::<Box<[u8]>>(), 0),
    ] {
        let mut receiver = make("x".repeat(seed));
        let mut donor = make("y".repeat(len));
        let before = receiver.approx_memory_bytes();
        let total = before + donor.approx_memory_bytes();
        let pool = goose_exec::MemoryPool::new(total + retained + transient);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "inputs");
        charge.try_grow(total).unwrap();
        let mut blocker = MemoryReservation::new(Some(pool.clone()), "pressure");
        blocker.try_grow(1).unwrap();
        assert_eq!(
            receiver
                .merge_from(&mut donor, &mut charge)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(receiver.approx_memory_bytes(), before);
        assert_eq!(charge.bytes(), total);
        drop(blocker);
        receiver.merge_from(&mut donor, &mut charge).unwrap();
        assert_eq!(receiver.approx_memory_bytes(), before + retained);
        assert_eq!(charge.bytes(), total + retained);
        // Duplicate bytes need neither a new slot nor a second backing page.
        receiver.merge_from(&mut donor, &mut charge).unwrap();
        let out = receiver
            .accs
            .emit_columns(0, 1, HashAggMode::Single)
            .unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Int64(2));
        assert_eq!(charge.bytes(), total + retained);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn flat_distinct_sums_accumulate_dedup_and_merge_across_numeric_types() {
    let schema = Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("u", DataType::UInt64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ]);
    let spec_i = distinct_sum(&schema, 0);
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

    let spec_d = distinct_sum(&schema, 2);
    let mut da = DistinctSums::try_new(&spec_d).unwrap();
    da.push();
    for v in [125, 250, 125, -75] {
        da.add(0, &ScalarValue::Decimal128(v, 10, 2));
    }
    let dec_out = da.emit(0, 1, &spec_d).unwrap();
    assert_eq!(dec_out.get_scalar(0), ScalarValue::Decimal128(300, 38, 2));
}
