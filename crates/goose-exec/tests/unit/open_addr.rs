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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::config::FastPath;
use goose_exec::config::FastPathSet;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::engine::execute_node;
use goose_exec::test_utils::engine::grouping::dictionary::rollup::drain_and_unify_rollup_input;
use goose_exec::test_utils::operators::hash_agg::count_distinct::DistinctCounts;
use goose_exec::test_utils::operators::hash_agg::count_distinct::FlatSetBytes;
use goose_exec::test_utils::operators::hash_agg::count_distinct::FlatSetU32;
use goose_exec::test_utils::operators::hash_agg::decode_dict_column;
use goose_exec::test_utils::primitives::open_addr::*;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn packed_collisions_wrap_and_resume_at_the_first_missing_key() {
    assert_eq!(next_capacity::<u64>(0, 65), Some(128));
    assert_eq!(next_capacity::<u64>(0, usize::MAX), None);
    assert_eq!(next_capacity::<u64>(usize::MAX / 2 + 1, 0), None);
    assert_eq!(next_capacity::<u64>(0, isize::MAX as usize / 8 + 1), None);
    assert_eq!(max_groups_for_slots(64), 44);
    let keys: Vec<_> = (0..64u64).map(|i| i << 40).collect();
    let mut buckets = 0u64;
    for &key in &keys {
        buckets |= 1 << (mix_key(key) & 63);
    }
    assert!(buckets.count_ones() > 24);
    let hashes = [u64::MAX; 64];
    let mut table = OpenAddrTable64::with_slot_capacity(1);
    let mut ids = [EMPTY_SLOT; 64];
    // NULL and key zero are separate groups. All non-null keys start in the last slot.
    let valid = Some(!2);
    let first = table.probe_bounded(&keys, &hashes, valid, &mut ids);
    assert!(first.needs_grow);
    assert_eq!((first.processed, first.inserted), (44, 44));
    assert_eq!(ids[44], EMPTY_SLOT);
    let hit = table.probe_bounded(&keys[..2], &hashes, valid, &mut ids);
    assert!(!hit.needs_grow);
    assert_eq!(hit.inserted, 0);
    let expected = table.approx_memory_bytes() + table.next_grow_delta_bytes();
    table.grow();
    assert_eq!(table.slots.len(), 128);
    assert_eq!(table.approx_memory_bytes(), expected);
    let rest = table.probe_bounded(&keys[44..], &hashes, None, &mut ids[44..]);
    assert_eq!((rest.processed, rest.inserted), (20, 20));
    ids.fill(EMPTY_SLOT);
    assert_eq!(
        table
            .probe_bounded(&keys, &hashes, valid, &mut ids)
            .inserted,
        0
    );
    assert_eq!(ids, std::array::from_fn(|i| i as u32));
    assert_eq!(table.keys.null_group, Some(1));
    assert_eq!(table.keys.values[0], 0);
    assert_eq!(&table.keys.values[2..table.num_groups()], &keys[2..]);
}

#[test]
fn rehash_charges_the_peak_and_rolls_back_on_denial() {
    for limit in [95, 96] {
        let pool = MemoryPool::new(limit);
        let mut res = MemoryReservation::new(Some(pool.clone()), "rehash");
        let mut slots = vec![1u64, 2, 0, 3];
        res.try_grow(32).unwrap();
        let result = grow_slots(&mut slots, 4, 0, |v| v == 0, |_| 7, Some(&mut res));
        if limit == 95 {
            assert_eq!(result.unwrap_err().code, ErrorCode::MemoryLimitExceeded);
            assert_eq!(slots, [1, 2, 0, 3]);
            assert_eq!(res.bytes(), 32);
        } else {
            result.unwrap();
            assert_eq!(slots, [2, 3, 0, 0, 0, 0, 0, 1]);
            assert_eq!(res.bytes(), 64);
        }
        assert_eq!(pool.reserved_bytes(), res.bytes());
        drop(res);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn distinct_load_limits_and_equal_hashes_preserve_group_counts() {
    let mut ints = FlatSetU32::default();
    let mut bytes = FlatSetBytes::new(false);
    for i in 0..128u32 {
        assert!(ints.insert(0, i));
        assert!(bytes.insert_with_hash(0, &i.to_le_bytes(), 1));
        if (10..=12).contains(&i) {
            assert_eq!(ints.bytes(), if i < 11 { 16 } else { 32 } * 8);
            assert_eq!(bytes.bytes(), if i < 12 { 16 } else { 32 } * 16);
        }
    }
    for i in (0..128u32).rev() {
        assert!(!bytes.insert_with_hash(0, &i.to_le_bytes(), 1));
        assert!(bytes.insert_with_hash(1, &i.to_le_bytes(), 1));
    }
    let mut counts = DistinctCounts::new(&DataType::Int64);
    counts.push();
    counts.push();
    for _ in 0..2 {
        for i in 0..4096 {
            counts.add(i % 2, &ScalarValue::Int64((i as i64) << 40));
        }
    }
    let mut merged = DistinctCounts::new(&DataType::Int64);
    merged.push();
    for src in [1, 0, 1] {
        merged.merge(0, &counts, src);
    }
    assert_eq!(merged.emit(0, 1).get_scalar(0), ScalarValue::Int64(4096));
}

#[test]
fn rollup_reuses_ids_across_dictionary_growth_and_reordered_labels() {
    let schema = Schema::new(vec![Field::new("k", DataType::Utf8, false)]).with_global_ids();
    let k = goose_ir::col_ref(schema.field(0));
    let mut labels: Vec<_> = (0..257)
        .map(|i| ScalarValue::Utf8(format!("shared prefix label {i}")))
        .collect();
    let batch = |values: &[ScalarValue]| {
        let dict = DictionaryVector {
            values: Arc::new(
                Vector::from_scalars(&DataType::Utf8, values)
                    .unwrap()
                    .to_flat(),
            ),
            indices: AlignedBuffer::from_slice(&(0..values.len() as u32).collect::<Vec<_>>()),
            nulls: None,
        };
        RowVector::new(Arc::new(schema.clone()), vec![Vector::Dictionary(dict)]).unwrap()
    };
    let first = batch(&labels);
    labels.reverse();
    let second = batch(&labels);
    let config = ExecutionConfig::default();
    let catalog = Default::default();
    let unified = drain_and_unify_rollup_input(
        BatchStream::from_references(vec![first.clone(), second.clone()]),
        &schema,
        &[vec![k]],
        1,
        &[],
        &ExecutionContext::local(&config, &catalog),
        &OperatorMetrics::new_arc(),
    )
    .unwrap();
    let labels = unified.decode_slots[0].as_ref().unwrap();
    assert_eq!(labels.len(), 257);
    for original in [first, second] {
        let encoded = unified.stream.next_batch().unwrap().unwrap();
        let decoded = decode_dict_column(encoded.column(0), labels).unwrap();
        for i in 0..original.num_rows {
            assert_eq!(decoded.get_scalar(i), original.column(0).get_scalar(i));
        }
    }
}

#[test]
fn fused_except_overflow_matches_grouping_across_shard_resizes() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]).with_global_ids();
    let k = goose_ir::col_ref(schema.field(0));
    let values = |keys: Vec<i64>| PhysicalPlan::Values {
        schema: schema.clone(),
        rows: keys
            .into_iter()
            .map(|k| vec![ScalarValue::Int64(k)])
            .collect(),
    };
    let keys: Vec<_> = (0..4096i64)
        .map(|i| i << 40)
        .chain([i64::MIN, i64::MAX, -1, 1])
        .collect();
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(values(
                keys.iter().chain(keys.iter().rev()).copied().collect(),
            )),
            right: Box::new(values(vec![1, 3])),
            join_type: JoinType::LeftAnti,
            on: vec![(k.clone(), k.clone())],
            null_equals_null: vec![true],
            filter: None,
            schema: schema.clone(),
            output_projection: None,
        }),
        group_exprs: vec![k],
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema,
    };
    let run = |disabled| {
        let config = ExecutionConfig::default().with_disabled_fast_paths(disabled);
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&config, &catalog);
        let (batches, _) = execute_node(&plan, &ctx, &mut None).unwrap();
        let path = FastPath::JoinSetOpDedup;
        assert_eq!(
            config.fast_paths.selections().count(path),
            u64::from(!disabled.contains(path))
        );
        let mut out = Vec::new();
        for batch in batches {
            for i in batch.active_indices() {
                let ScalarValue::Int64(key) = batch.column(0).get_scalar(i) else {
                    panic!("unexpected key");
                };
                out.push(key);
            }
        }
        out.sort_unstable();
        out
    };
    let fused = run(FastPathSet::default());
    assert_eq!(fused.len(), keys.len() - 1);
    assert_eq!(
        fused,
        run(FastPathSet::default().with(FastPath::JoinSetOpDedup))
    );
}

#[test]
fn open_addr_set64_handles_zero_duplicates_and_oom_rollback() {
    let pool = MemoryPool::new(64);
    let res = parking_lot::Mutex::new(MemoryReservation::new(Some(pool.clone()), "set64"));
    let mut set = OpenAddrSet64::default();
    // Zero is tracked out-of-band without allocating slots.
    assert!(set.insert_shared(0, &res).unwrap());
    assert!(!set.insert_shared(0, &res).unwrap());
    assert_eq!(pool.reserved_bytes(), 0);
    // First non-zero key allocates 4 slots (32 bytes), admitting 3 keys at 7/8 load.
    assert!(set.insert_shared(11, &res).unwrap());
    assert!(set.insert_shared(22, &res).unwrap());
    assert!(set.insert_shared(33, &res).unwrap());
    assert!(!set.insert_shared(22, &res).unwrap());
    assert_eq!(pool.reserved_bytes(), 32);
    // Growing 4 -> 8 slots needs 32 + 64 = 96 bytes peak, which exceeds the 64-byte pool.
    let err = set.insert_shared(44, &res).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 32);
    assert!(!set.insert_shared(0, &res).unwrap());
    assert!(!set.insert_shared(33, &res).unwrap());

    let mut unbounded = OpenAddrSet64::with_capacity(8);
    assert!(unbounded.insert(0));
    assert!(!unbounded.insert(0));
    for k in 1..=64u64 {
        assert!(unbounded.insert(k));
    }
    for k in 1..=64u64 {
        assert!(!unbounded.insert(k));
    }
}

#[test]
fn fused_set_op_dedup_handles_narrow_i64_domain_integers() {
    for (dt, left_vals, right_vals, join_type, expected) in [
        (
            DataType::Int8,
            vec![
                ScalarValue::Int8(-10),
                ScalarValue::Int8(0),
                ScalarValue::Int8(0),
                ScalarValue::Int8(5),
                ScalarValue::Int8(5),
                ScalarValue::Null(DataType::Int8),
                ScalarValue::Null(DataType::Int8),
            ],
            vec![ScalarValue::Int8(0), ScalarValue::Int8(5)],
            JoinType::LeftSemi,
            vec![ScalarValue::Int8(0), ScalarValue::Int8(5)],
        ),
        (
            DataType::UInt16,
            vec![
                ScalarValue::UInt16(0),
                ScalarValue::UInt16(0),
                ScalarValue::UInt16(7),
                ScalarValue::UInt16(400),
                ScalarValue::UInt16(400),
                ScalarValue::Null(DataType::UInt16),
                ScalarValue::Null(DataType::UInt16),
            ],
            vec![ScalarValue::UInt16(7), ScalarValue::UInt16(10)],
            JoinType::LeftAnti,
            vec![
                ScalarValue::Null(DataType::UInt16),
                ScalarValue::UInt16(0),
                ScalarValue::UInt16(400),
            ],
        ),
    ] {
        let schema = Schema::new(vec![Field::new("k", dt.clone(), true)]).with_global_ids();
        let k = goose_ir::col_ref(schema.field(0));
        let values = |rows: Vec<ScalarValue>| PhysicalPlan::Values {
            schema: schema.clone(),
            rows: rows.into_iter().map(|v| vec![v]).collect(),
        };
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(values(left_vals)),
                right: Box::new(values(right_vals)),
                join_type,
                on: vec![(k.clone(), k.clone())],
                null_equals_null: vec![true],
                filter: None,
                schema: schema.clone(),
                output_projection: None,
            }),
            group_exprs: vec![k],
            aggr_exprs: vec![],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema,
        };
        let config = ExecutionConfig::default();
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&config, &catalog);
        let (batches, _) = execute_node(&plan, &ctx, &mut None).unwrap();
        assert_eq!(
            config
                .fast_paths
                .selections()
                .count(FastPath::JoinSetOpDedup),
            1
        );
        let mut out = Vec::new();
        for batch in batches {
            for i in batch.active_indices() {
                out.push(batch.column(0).get_scalar(i));
            }
        }
        out.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        let mut exp = expected;
        exp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(out, exp);
    }
}
