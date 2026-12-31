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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryReservationTestExt;
use goose_exec::test_utils::operators::hash_agg::adaptive::AdaptiveState;
use goose_exec::test_utils::operators::hash_agg::exec::compute_local_spill_threshold;
use goose_exec::test_utils::operators::hash_agg::exec::est_agg_entry_bytes;
use goose_exec::test_utils::operators::hash_agg::exec::should_use_radix_scatter;
use goose_exec::test_utils::operators::hash_agg::table::I64AggTable;
use goose_exec::test_utils::operators::hash_agg::table::ResolvedKeyVec;
use goose_exec::test_utils::operators::hash_agg::table::Utf8AggTable;
use goose_exec::test_utils::operators::hash_agg::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::unit::operators::scalar_batch;

#[test]
fn string_group_tags_survive_rehash_and_full_hash_collisions() {
    let mut table = Utf8AggTable::new(Arc::new(vec![]), 16);
    let inputs: Vec<_> = (0..128u64)
        .map(|i| {
            let key = StringView::new_inline(&i.to_le_bytes());
            // All keys initially probe the same bucket. Pairs also share a full hash.
            (key, ((i / 2).wrapping_mul(0x9e3779b9) << 32) | 7)
        })
        .collect();
    for _ in 0..2 {
        for (index, &(key, hash)) in inputs.iter().enumerate() {
            assert_eq!(table.find_or_insert_view(key, &[], hash), index as u32);
        }
    }
}

#[test]
fn batch_probe_checks_keys_along_a_wrapped_chain_before_reusing_a_group() {
    let mut table = GenericAggTable::new(vec![DataType::Int32], Arc::new(vec![]), 16);
    let col =
        Vector::from_scalars(&DataType::Int32, &[10, 20, 30, 40].map(ScalarValue::Int32)).unwrap();
    let resolved = ResolvedKeyVec::from_vector(&col);
    let readers = [resolved.as_reader()];
    let mask = table.slots.len() - 1;
    let [home, other, deep]: [u64; 3] = (0u64..)
        .filter(|&h| {
            goose_exec::test_utils::operators::hash_agg::table::slot_hash(h) as usize & mask == mask
        })
        .take(3)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let hashes = [home, other, deep, deep];
    let mut groups = Vec::new();

    table.probe_batch(None, &readers, &hashes, &[0, 1, 2], &mut groups);
    assert_eq!(groups, [0, 1, 2]);
    assert_eq!(table.slots[0] & mask as u32, 1);
    assert_eq!(table.slots[1] & mask as u32, 2);

    // The last two keys share a tag and hash, and the new one repeats within the block.
    groups.clear();
    table.probe_batch(None, &readers, &hashes, &[3, 2, 3, 1, 0], &mut groups);
    assert_eq!(groups, [3, 2, 3, 1, 0]);
    assert_eq!(table.num_groups, 4);
}

#[test]
fn hash_table_reservation_counts_unused_group_capacity_and_shared_slabs() {
    let mut table =
        GenericAggTable::new(vec![DataType::Int32, DataType::Utf8], Arc::new(vec![]), 16);
    let before = table.approx_memory_bytes();
    let groups = 512;
    table.reserve_for_additional(groups);
    assert_eq!(table.num_groups, 0);
    let slots = table.slots.len() * size_of::<u32>();
    let retained = groups * (size_of::<u64>() + size_of::<i32>() + size_of::<StringView>());
    assert!(table.approx_memory_bytes() >= slots + retained);
    assert!(table.approx_memory_bytes() > before);

    let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
    let mut backing = Vec::with_capacity(1024);
    backing.extend_from_slice(b"a shared string with spare capacity");
    let bytes = backing.capacity();
    let buf = goose_vector::StringBuffer::from(backing);
    strings.keys.arena.buffers.extend([buf.clone(), buf]);
    let mut slabs = goose_exec::test_utils::memory_pool::SharedSlabs::default();
    let first = strings.approx_memory_bytes_dedup(&mut slabs);
    assert_eq!(slabs.values().sum::<usize>(), bytes);
    assert_eq!(first - strings.approx_memory_bytes_dedup(&mut slabs), bytes);
}

#[test]
fn sealed_buffers_survive_colliding_merges_split_and_emit() {
    let specs = Arc::new(vec![]);
    let mut base = Utf8AggTable::new(specs.clone(), 16);
    let backing = Arc::new(b"common prefix on distinct strings".to_vec());
    let input = [goose_vector::StringBuffer::Owned(backing.clone())];
    let long = StringView::new_out_of_line(&backing, 0, 0);
    base.find_or_insert_view(StringView::new_inline(b"in"), &[], 7);
    base.find_or_insert_null();
    let mut peer = Utf8AggTable::new(specs, 16);
    peer.find_or_insert_view(long, &input, 7);
    peer.keys.arena.seal();
    let original = peer.keys.arena.buffers[0].clone();
    base.merge_from(
        &mut peer,
        &mut goose_exec::memory_pool::MemoryReservation::new(None, "test"),
    )
    .unwrap();
    assert_eq!(
        base.keys.arena.buffers[0].identity_key(),
        original.identity_key()
    );
    assert_eq!(base.find_or_insert_view(long, &input, 7), 2);
    let mut part = base.split_into_partitions(4).remove(0);
    assert_eq!(part.num_groups, 3);
    let buffers = part.keys.arena.finish();
    assert_eq!(buffers[0].as_ptr(), original.as_ptr());
    assert_eq!(part.keys.views[2].as_bytes(&buffers), &original[..]);
}

#[test]
fn external_key_merge_admits_both_page_directories_before_any_insert() {
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::memory_pool::SharedSlabs;
    use goose_exec::test_utils::operators::hash_agg::table::AggHashTable;
    use goose_exec::test_utils::operators::hash_agg::table::GroupKeyStore;
    use goose_exec::test_utils::operators::hash_agg::table::StoredKeyCol;
    use goose_exec::test_utils::operators::hash_agg::table::StringArena;
    use goose_vector::StringBuffer;

    #[derive(Clone, Copy)]
    enum Pages {
        InlineMisses,
        OpenTails,
        SpareCapacity,
        Shared,
        Full,
    }

    fn tables(values: &[ScalarValue]) -> (Utf8AggTable, GenericAggTable, GenericAggTable) {
        let names = Vector::from_scalars(&DataType::Utf8, values).unwrap();
        let FlatVector::Utf8 { views, buffers, .. } = names.to_flat() else {
            unreachable!()
        };
        let mut strings = Utf8AggTable::new(Arc::default(), 64);
        for (i, value) in values.iter().enumerate() {
            if value.is_null() {
                strings.find_or_insert_null();
            } else {
                strings.find_or_insert_view(views.as_slice()[i], &buffers, 7);
            }
        }
        let mut rows = GenericAggTable::new(vec![DataType::Utf8], Arc::default(), 64);
        let keys = ResolvedKeyVec::from_vector(&names);
        let hashes = vec![7; values.len()];
        rows.probe_batch(None, &[keys.as_reader()], &hashes, &[], &mut vec![]);

        // The first column has an external hit but no external miss.
        let mut columns = GenericAggTable::new(vec![DataType::Utf8; 2], Arc::default(), 64);
        let mut prefix = vec![ScalarValue::Utf8(String::new()); values.len()];
        prefix[0] = values[0].clone();
        let prefix = Vector::from_scalars(&DataType::Utf8, &prefix).unwrap();
        let first = ResolvedKeyVec::from_vector(&prefix);
        columns.probe_key_columns(&[first.as_reader(), keys.as_reader()], &hashes);
        for col in &mut columns.keys.key_cols {
            if let StoredKeyCol::Bytes { views, nulls, .. } = col {
                views.reserve(3);
                nulls.reserve(values.len() + 3);
            }
        }
        (strings, rows, columns)
    }

    fn check<K: GroupKeyStore>(
        mut base: AggHashTable<K>,
        mut donor: AggHashTable<K>,
        arena: fn(&mut K) -> &mut StringArena,
        scratch: usize,
        pages: Pages,
        expected: &[ScalarValue],
    ) {
        // Leave only page directory growth. A full receiver keeps its old
        // directory live while allocating a replacement for 17 handles.
        base.reserve_for_additional(donor.num_groups);
        let dst = arena(&mut base.keys);
        let src = arena(&mut donor.keys);
        let entries = match pages {
            Pages::InlineMisses => 0,
            Pages::OpenTails => 3,
            Pages::SpareCapacity => {
                dst.buffers.reserve_exact(2);
                src.buffers.reserve_exact(1);
                0
            }
            Pages::Shared | Pages::Full => {
                dst.seal();
                src.seal();
                let first = dst.buffers[0].clone();
                dst.buffers.reserve_exact(15);
                dst.buffers.resize(16, first);
                if matches!(pages, Pages::Shared) {
                    dst.buffers[15] = src.buffers[0].clone();
                    0
                } else {
                    17
                }
            }
        };
        let bytes = |a: &AggHashTable<K>, b: &AggHashTable<K>| {
            let mut slabs = SharedSlabs::default();
            a.approx_memory_bytes_dedup(&mut slabs) + b.approx_memory_bytes_dedup(&mut slabs)
        };
        let before = bytes(&base, &donor);
        let growth = entries * size_of::<StringBuffer>() + scratch;
        let budget = FailAfterNBytes::new(before + growth);
        let mut inputs = budget.reservation("inputs");
        inputs.try_grow(before).unwrap();
        if growth != 0 {
            let mut blocker = budget.reservation("competitor");
            blocker.try_grow(1).unwrap();
            let err = base.merge_from(&mut donor, &mut inputs).unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
            assert_eq!(base.num_groups, 17);
            assert_eq!(donor.num_groups, expected.len());
            assert_eq!(bytes(&base, &donor), before);
            assert_eq!(inputs.bytes(), before);
            assert_eq!(budget.reserved_bytes(), before + 1);
        }
        base.merge_from(&mut donor, &mut inputs).unwrap();
        assert_eq!(inputs.bytes(), bytes(&base, &donor));
        assert_eq!(base.num_groups, expected.len());
        drop(donor);
        let n = base.num_groups;
        let columns = if let Some(backing) = base.keys.emit_slice_direct(n) {
            base.keys.emit_keys_direct(0, n, &backing).unwrap()
        } else {
            let backing = base.keys.prepare_emit();
            base.keys.emit_keys(0, n, &backing).unwrap()
        };
        for (i, value) in expected.iter().enumerate() {
            assert_eq!(&columns.last().unwrap().get_scalar(i), value);
        }
        drop(inputs);
        budget.assert_clean();
    }

    // More hits than the inline remap holds, all colliding. Only the last
    // new group, after a NULL and a short string, can require external pages.
    for pages in [
        Pages::InlineMisses,
        Pages::OpenTails,
        Pages::SpareCapacity,
        Pages::Shared,
        Pages::Full,
    ] {
        let mut values = (0..17)
            .map(|i| ScalarValue::Utf8(format!("already present {i}")))
            .collect::<Vec<_>>();
        let (strings, rows, columns) = tables(&values);
        values.push(ScalarValue::Null(DataType::Utf8));
        values.push(ScalarValue::Utf8("short".into()));
        if !matches!(pages, Pages::InlineMisses) {
            values.push(ScalarValue::Utf8("external missing value".into()));
        }
        let (other_strings, other_rows, other_columns) = tables(&values);
        check(strings, other_strings, |k| &mut k.arena, 0, pages, &values);
        check(
            rows,
            other_rows,
            |k| &mut k.row_store.var_arena,
            0,
            pages,
            &values,
        );
        let scratch = if matches!(pages, Pages::InlineMisses) {
            0
        } else {
            2 * size_of::<Option<u32>>()
        };
        check(
            columns,
            other_columns,
            |k| match &mut k.key_cols[1] {
                StoredKeyCol::Bytes { arena, .. } => arena,
                _ => unreachable!(),
            },
            scratch,
            pages,
            &values,
        );
    }
}

#[test]
fn donor_keys_stay_in_place_until_an_insert_is_admitted() {
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::table::AggHashTable;
    use goose_exec::test_utils::operators::hash_agg::table::GroupKeyStore;

    fn merge<K: GroupKeyStore>(
        base: &mut AggHashTable<K>,
        donor: &mut AggHashTable<K>,
        adds_key: bool,
    ) {
        // Eleven groups fill a 16-slot index. All keys share the same hash.
        let before = (base.approx_memory_bytes(), donor.approx_memory_bytes());
        let pool = goose_exec::MemoryPool::new(before.0 + before.1 + 4096);
        let mut inputs = MemoryReservation::new(Some(pool.clone()), "inputs");
        inputs.try_grow(before.0 + before.1).unwrap();
        let mut blocker = MemoryReservation::new(Some(pool.clone()), "competitor");
        blocker.try_grow(pool.available_bytes()).unwrap();
        let result = base.merge_from(donor, &mut inputs);
        assert_eq!(
            (base.approx_memory_bytes(), donor.approx_memory_bytes()),
            before
        );
        assert_eq!(base.num_groups, 11);
        if adds_key {
            assert_eq!(
                result.unwrap_err().code,
                goose_ir::ErrorCode::MemoryLimitExceeded
            );
            drop(blocker);
            base.merge_from(donor, &mut inputs).unwrap();
            assert_eq!(base.num_groups, 12);
        } else {
            result.unwrap();
        }
    }

    let mut base = Utf8AggTable::new(Arc::default(), 16);
    let mut donor = Utf8AggTable::new(Arc::default(), 16);
    let bytes = b"same out-of-line string";
    let buffers = [goose_vector::StringBuffer::from(bytes.to_vec())];
    let long = StringView::new_out_of_line(bytes, 0, 0);
    for i in 0..10 {
        base.find_or_insert_view(StringView::new_inline(&[i]), &[], 7);
    }
    base.find_or_insert_view(long, &buffers, 7);
    donor.find_or_insert_view(long, &buffers, 7);
    merge(&mut base, &mut donor, false);
    donor.find_or_insert_view(StringView::new_inline(b"new"), &[], 7);
    merge(&mut base, &mut donor, true);
    // Only an inline key was added. Both copies of the long key still have open tails.
    assert_eq!(base.keys.arena.tail.as_slice(), bytes);
    assert_eq!(donor.keys.arena.tail.as_slice(), bytes);
    assert_eq!(base.find_or_insert_view(long, &buffers, 7), 10);

    for (packed_base, packed_donor) in [(true, false), (false, true), (false, false)] {
        let name = |i| match i {
            0 => ScalarValue::Null(DataType::Utf8),
            10 if !packed_base => ScalarValue::Utf8("original out-of-line key".into()),
            11 if !packed_donor => ScalarValue::Utf8("additional out-of-line key".into()),
            _ => ScalarValue::Utf8("key".into()),
        };
        let number = |i: i32| {
            if i == 1 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(-i)
            }
        };
        let make = |indices: &[i32], use_packed: bool| {
            let types = vec![DataType::Utf8, DataType::Int32];
            let mut table = GenericAggTable::new(types, Arc::default(), 16);
            let names = Vector::from_scalars(
                &DataType::Utf8,
                &indices.iter().copied().map(name).collect::<Vec<_>>(),
            )
            .unwrap();
            let nums = Vector::from_scalars(
                &DataType::Int32,
                &indices.iter().copied().map(number).collect::<Vec<_>>(),
            )
            .unwrap();
            let keys = [&names, &nums].map(ResolvedKeyVec::from_vector);
            let readers = keys.each_ref().map(ResolvedKeyVec::as_reader);
            let n = indices.len();
            let packed = use_packed.then(|| {
                packed::Packed::batch(std::slice::from_ref(&table), &readers, n, None).unwrap()
            });
            table.probe_batch(packed.as_ref(), &readers, &vec![7; n], &[], &mut vec![]);
            table
        };
        let mut base = make(&(0..11).collect::<Vec<_>>(), packed_base);
        merge(&mut base, &mut make(&[0, 1, 2], packed_donor), false);
        merge(&mut base, &mut make(&[0, 1, 2, 11], packed_donor), true);
        let columns = if packed_base {
            let backing = base.keys.prepare_emit();
            base.keys.emit_keys(0, 12, &backing).unwrap()
        } else {
            let backing = base.keys.emit_slice_direct(12).unwrap();
            base.keys.emit_keys_direct(0, 12, &backing).unwrap()
        };
        for i in 0..12 {
            assert_eq!(columns[0].get_scalar(i), name(i as i32));
            assert_eq!(columns[1].get_scalar(i), number(i as i32));
        }
    }
}

#[test]
fn packed_short_strings_keep_groups_when_a_shared_slab_outlives_layout_widening() {
    let mut table = GenericAggTable::new(vec![DataType::Utf8, DataType::Int64], Arc::default(), 16);
    let mut builder = goose_vector::StringViewBuilder::with_capacity(3);
    for word in ["ab", "ab", "unused external string on the shared slab"] {
        builder.append_str(word);
    }
    let strings = Vector::Flat(builder.finish()).slice(0, 2);
    for (nums, expected) in [([1, 2], [0, 1]), ([1, -5], [0, 2]), ([-5, 2], [2, 1])] {
        let numbers =
            Vector::from_scalars(&DataType::Int64, &nums.map(ScalarValue::Int64)).unwrap();
        let keys = [&strings, &numbers].map(ResolvedKeyVec::from_vector);
        let readers = keys.each_ref().map(ResolvedKeyVec::as_reader);
        table.keys.prepare_batch_readers(&readers, usize::MAX);
        let packed =
            packed::Packed::batch(std::slice::from_ref(&table), &readers, 2, None).unwrap();
        let mut gids = Vec::new();
        table.probe_batch(Some(&packed), &readers, &[17; 2], &[], &mut gids);
        assert_eq!(gids, expected);
    }
}

#[test]
fn composite_key_merge_admits_new_storage_before_inserting_any_group() {
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::operators::hash_agg::table::GroupKeyStore;

    let make = |keys: std::ops::Range<i32>, packed: bool, late_null: bool, second: &DataType| {
        let values: Vec<_> = keys.map(ScalarValue::Int32).collect();
        let a = Vector::from_scalars(&DataType::Int32, &values).unwrap();
        let mut values: Vec<_> = values
            .iter()
            .map(|value| value.cast_to(second).unwrap())
            .collect();
        if late_null {
            *values.last_mut().unwrap() = ScalarValue::Null(second.clone());
        }
        let b = Vector::from_scalars(second, &values).unwrap();
        let mut table =
            GenericAggTable::new(vec![DataType::Int32, second.clone()], Arc::default(), 64);
        let keys = [&a, &b].map(ResolvedKeyVec::from_vector);
        let readers = keys.each_ref().map(ResolvedKeyVec::as_reader);
        let n = values.len();
        let batch = packed.then(|| {
            packed::Packed::batch(std::slice::from_ref(&table), &readers, n, None).unwrap()
        });
        table.probe_batch(batch.as_ref(), &readers, &vec![7; n], &[], &mut vec![]);
        table
    };

    // Exercise a row page, packed words, native columns and late validity
    // on either side of a bitmap word boundary. The first donor key is a hit.
    for (n, packed, donor_packed, late_null, second) in [
        (16, false, false, false, DataType::Int32),
        (8, true, true, false, DataType::Int32),
        (16, true, true, false, DataType::Int32),
        (7, true, true, true, DataType::Int32),
        (64, true, true, true, DataType::Int32),
        (7, true, false, true, DataType::Int32),
        (16, false, true, true, DataType::Int32),
        (7, true, false, true, DataType::Utf8),
        (16, false, true, true, DataType::Utf8),
    ] {
        let mut base = make(0..n, packed, false, &second);
        let mut donor = make(n - 1..n + 1, donor_packed, late_null, &second);
        let donor_before = donor.approx_memory_bytes();
        let before = base.approx_memory_bytes();
        let budget = FailAfterNBytes::new(before + 4096);
        let mut charge = budget.reservation("base");
        charge.try_grow(before).unwrap();
        let mut blocker = budget.reservation("competitor");
        let rows = n as usize + 1;
        // Leave room only for the hash array, or none for the late NULL.
        let slack = if late_null {
            0
        } else {
            rows * size_of::<u64>()
        };
        blocker.try_grow(4096 - slack).unwrap();
        assert_eq!(
            base.merge_from(&mut donor, &mut charge).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(
            (base.num_groups, base.approx_memory_bytes(), charge.bytes()),
            (rows - 1, before, before)
        );
        assert_eq!(donor.approx_memory_bytes(), donor_before);
        drop(blocker);
        base.merge_from(&mut donor, &mut charge).unwrap();
        assert_eq!(base.num_groups, rows);
        assert!(charge.bytes() > before);
        assert_eq!(charge.bytes(), base.approx_memory_bytes());
        assert_eq!(donor.approx_memory_bytes(), donor_before);
        assert_eq!(donor.keys.row_store.is_empty(), donor_packed);
        assert_eq!(base.keys.row_store.is_empty(), packed);
        let columns = if packed {
            let backing = base.keys.prepare_emit();
            base.keys.emit_keys(0, rows, &backing).unwrap()
        } else {
            let backing = base.keys.emit_slice_direct(rows).unwrap();
            base.keys.emit_keys_direct(0, rows, &backing).unwrap()
        };
        assert_eq!(columns[0].get_scalar(rows - 1), ScalarValue::Int32(n));
        assert_eq!(
            columns[1].get_scalar(rows - 2),
            ScalarValue::Int32(n - 1).cast_to(&second).unwrap()
        );
        assert_eq!(columns[1].get_scalar(rows - 1).is_null(), late_null);
        drop(charge);
        budget.assert_clean();
    }
}

#[test]
fn mixed_key_merges_preserve_external_views_across_split_and_probe() {
    let types = vec![DataType::Utf8, DataType::Binary];
    let names = [
        "",
        "a",
        "common prefix 0",
        "common prefix 1",
        "common prefix 1",
    ]
    .map(|s| ScalarValue::Utf8(s.into()));
    let bytes = [
        ScalarValue::Binary(vec![0, 255]),
        ScalarValue::Binary(vec![]),
        ScalarValue::Null(DataType::Binary),
        ScalarValue::Binary(vec![255; 13]),
        ScalarValue::Binary([&[255; 12][..], &[0]].concat()),
    ];
    let input = [
        Vector::from_scalars(&types[0], &names).unwrap(),
        Vector::from_scalars(&types[1], &bytes).unwrap(),
    ];
    let make = || GenericAggTable::new(types.clone(), Arc::default(), 16);
    let probe = |table: &mut GenericAggTable, indices: &[u32], packed: bool| {
        let columns = input.each_ref().map(|v| v.take_shared(indices));
        let keys = columns.each_ref().map(ResolvedKeyVec::from_vector);
        let readers = keys.each_ref().map(ResolvedKeyVec::as_reader);
        let n = indices.len();
        table.keys.prepare_batch_readers(&readers, 0);
        let batch = packed::Packed::batch(std::slice::from_ref(table), &readers, n, None);
        assert_eq!(batch.is_some(), packed);
        let mut groups = Vec::new();
        table.probe_batch(batch.as_ref(), &readers, &vec![7; n], &[], &mut groups);
        groups
    };

    let merge = |base: &mut GenericAggTable, donor: &mut GenericAggTable| {
        let bytes = |a: &GenericAggTable, b: &GenericAggTable| {
            let mut slabs = goose_exec::test_utils::memory_pool::SharedSlabs::default();
            a.approx_memory_bytes_dedup(&mut slabs) + b.approx_memory_bytes_dedup(&mut slabs)
        };
        let before = bytes(base, donor);
        let groups = (base.num_groups, donor.num_groups);
        let budget = goose_exec::test_utils::fault::FailAfterNBytes::new(before + (1 << 20));
        let mut charge = budget.reservation("inputs");
        charge.try_grow(before).unwrap();
        // Admit the temporary column bases alone. Neither directory may change.
        let mut blocker = budget.reservation("competitor");
        blocker
            .try_grow((1 << 20) - types.len() * size_of::<Option<u32>>())
            .unwrap();
        let err = base.merge_from(donor, &mut charge).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!((base.num_groups, donor.num_groups), groups);
        assert_eq!(bytes(base, donor), before);
        drop(blocker);
        assert_eq!(budget.reserved_bytes(), before);
        base.merge_from(donor, &mut charge).unwrap();
        assert_eq!(bytes(base, donor), charge.bytes());
        drop(charge);
        budget.assert_clean();
    };

    // The first donor contributes an external string only. The second needs
    // distinct buffer bases for its two columns, with every hash colliding.
    let mut columns = make();
    assert_eq!(probe(&mut columns, &[0, 1], true), [0, 1]);
    for indices in [&[0, 2][..], &[2, 3, 4]] {
        let mut donor = make();
        let original = probe(&mut donor, indices, false);
        merge(&mut columns, &mut donor);
        assert!(columns.keys.row_store.is_empty());
        assert_eq!(probe(&mut donor, indices, false), original);
    }
    assert_eq!(columns.num_groups, 5);
    let mut columns = columns.split_into_partitions(2).remove(0);
    let mut rows = make();
    assert_eq!(probe(&mut rows, &[4], false), [0]);
    let before = columns.approx_memory_bytes();
    merge(&mut rows, &mut columns);
    assert_eq!(columns.approx_memory_bytes(), before);
    assert!(columns.keys.row_store.is_empty());
    assert_eq!(probe(&mut rows, &[0, 1, 2, 3, 4], false), [1, 2, 3, 4, 0]);

    // A short batch cannot prove that every previously merged value packs.
    assert_eq!(probe(&mut columns, &[1, 0], false), [1, 0]);
    assert_eq!(probe(&mut columns, &[4, 3, 2], false), [4, 3, 2]);
}

#[test]
fn packed_merge_preserves_collision_checks_at_both_word_widths() {
    for ty in [DataType::Int32, DataType::Int64] {
        let types = vec![DataType::Int32, ty.clone()];
        let make = |xs: &[i32]| {
            let mut t = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
            let columns: Vec<_> = types
                .iter()
                .map(|ty| {
                    Vector::from_scalars(
                        ty,
                        &xs.iter()
                            .map(|&n| ScalarValue::Int32(n).cast_to(ty).unwrap())
                            .collect::<Vec<_>>(),
                    )
                    .unwrap()
                })
                .collect();
            let keys: Vec<_> = columns.iter().map(ResolvedKeyVec::from_vector).collect();
            let readers: Vec<_> = keys.iter().map(ResolvedKeyVec::as_reader).collect();
            let packed = packed::Packed::batch(std::slice::from_ref(&t), &readers, xs.len(), None);
            t.probe_batch(
                packed.as_ref(),
                &readers,
                &vec![17; xs.len()],
                &[],
                &mut vec![],
            );
            t
        };
        let mut t = make(&[1, 2, 3]);
        t.merge_from(
            &mut make(&[3, 4, 5]),
            &mut goose_exec::memory_pool::MemoryReservation::new(None, "test"),
        )
        .unwrap();
        let mut parts = t.split_into_partitions(4);
        parts[0]
            .merge_from(
                &mut make(&[5, 6]),
                &mut goose_exec::memory_pool::MemoryReservation::new(None, "test"),
            )
            .unwrap();
        assert_eq!(parts[0].num_groups, 6);
        assert_eq!(parts[0].keys.packed.as_ref().unwrap().len(), 6);
        let keys = parts[0].keys.key_cols[0]
            .emit_slice(0, 6, &Arc::new(vec![]))
            .unwrap();
        for i in 0..6 {
            assert_eq!(keys.get_scalar(i), ScalarValue::Int32(i as i32 + 1));
        }
    }
}

#[test]
fn dense_and_sparse_splits_agree_on_bucket_ids_and_preserve_packed_keys() {
    let types = vec![
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt8,
        DataType::Int32,
        DataType::Int32,
    ];
    let t = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
    let cols = [
        Vector::from_scalars(&DataType::UInt8, &[0, 1, 2, 3].map(ScalarValue::UInt8)).unwrap(),
        Vector::from_scalars(
            &DataType::UInt16,
            &[10, 20, 30, 40].map(ScalarValue::UInt16),
        )
        .unwrap(),
        Vector::from_scalars(&DataType::UInt8, &[1, 1, 2, 2].map(ScalarValue::UInt8)).unwrap(),
        Vector::from_scalars(
            &DataType::Int32,
            &[1999, 1999, 2000, 2000].map(ScalarValue::Int32),
        )
        .unwrap(),
        Vector::from_scalars(&DataType::Int32, &[1, 2, 3, 4].map(ScalarValue::Int32)).unwrap(),
    ];
    let resolved: Vec<_> = cols.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let packed = packed::Packed::batch(std::slice::from_ref(&t), &readers, 4, None).unwrap();
    // Ignore bits below 48 and above the chosen fanout. Dense and sparse
    // splits must agree, including a collision at the smallest fanout.
    let hashes = [
        0xf005_ffff_ffff_ffff,
        5u64 << 48,
        200u64 << 48,
        0xb0c8_0000_0000_0001,
    ];
    for (fanout, expected) in [
        (1, vec![(0, 4)]),
        (8, vec![(0, 2), (5, 2)]),
        (64, vec![(5, 2), (8, 2)]),
        (256, vec![(5, 2), (200, 2)]),
    ] {
        for sparse in [false, true] {
            let mut table = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
            let mut gids = Vec::new();
            table.probe_batch(Some(&packed), &readers, &hashes, &[], &mut gids);
            assert_eq!(gids, [0, 1, 2, 3]);
            let parts = if sparse {
                table.split_into_partitions_nonempty(fanout)
            } else {
                let all = table.split_into_partitions(fanout);
                assert_eq!(all.len(), fanout);
                all.into_iter()
                    .enumerate()
                    .filter(|(_, t)| t.num_groups > 0)
                    .collect()
            };
            let actual: Vec<_> = parts
                .iter()
                .map(|(id, part)| {
                    assert_eq!(part.keys.packed.as_ref().unwrap().len(), part.num_groups);
                    (*id, part.num_groups)
                })
                .collect();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn string_group_counts_survive_parallel_reduction_and_mixed_promotion() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, false),
    ]));
    for keys in [vec![col("s")], vec![col("s"), col("i")]] {
        let mut fields = schema.fields[..keys.len()].to_vec();
        fields.push(Field::new("n", DataType::Int64, false));
        let agg = HashAggExec::new(
            keys.clone(),
            &[count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(fields)),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        for sizes in [[500, 430, 520, 340, 300], [4900, 130, 80, 420, 300]] {
            let mut counts = HashMap::new();
            let mut states = vec![];
            for (d, n) in sizes.into_iter().enumerate() {
                let mut strings = vec![];
                let mut ints = vec![];
                for row in 0..n {
                    let id = row + d * 21;
                    let text = match id % 23 {
                        0 => ScalarValue::Null(DataType::Utf8),
                        1 => ScalarValue::Utf8("short".into()),
                        _ => ScalarValue::Utf8(format!("long-string-key-{id}")),
                    };
                    let num = ScalarValue::Int32((id % 5) as i32);
                    let mut key = vec![text.clone()];
                    if keys.len() == 2 {
                        key.push(num.clone());
                    }
                    *counts.entry(key).or_insert(0i64) += 1;
                    strings.push(text);
                    ints.push(num);
                }
                let batch = scalar_batch(schema.clone(), &[&strings, &ints]);
                let mut state = agg.new_driver_state();
                agg.ingest_batch(&mut state, &batch).unwrap();
                if let DriverAggState::Row(AdaptiveState::Local { table, .. }) = &state {
                    assert_eq!(table.keys.compare_order, vec![1, 0]);
                }
                states.push(state);
            }
            for b in agg.finalize_parallel(states, 4, 77).unwrap() {
                for r in 0..b.num_rows {
                    let key = b.columns[..keys.len()]
                        .iter()
                        .map(|v| v.get_scalar(r))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        b.columns[keys.len()].get_scalar(r),
                        ScalarValue::Int64(counts.remove(&key).unwrap())
                    );
                }
            }
            assert!(counts.is_empty());
        }
    }
}

#[test]
fn shared_utf8_slabs_adopt_zero_copy_while_transient_slabs_copy() {
    use goose_vector::StringViewBuilder;

    // Build one shared dimension-like slab with 6,000 distinct out-of-line strings (> 12 bytes).
    let mut builder = StringViewBuilder::with_capacity(6_000);
    for i in 0..6_000usize {
        builder.append_str(&format!("dimension_product_name_{i:06}"));
    }
    let dim_vec = Vector::Flat(builder.finish());

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, false),
    ]));

    // Test both single-column Utf8KeyStore and multi-column RowKeyStore across promotion (> 4096).
    for keys in [vec![col("s")], vec![col("s"), col("i")]] {
        let mut fields = schema.fields[..keys.len()].to_vec();
        fields.push(Field::new("n", DataType::Int64, false));
        let agg = HashAggExec::new(
            keys.clone(),
            &[count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(fields)),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();

        let mut expected = HashMap::new();
        let mut states = Vec::new();
        for d in 0..4usize {
            let mut state = agg.new_driver_state();
            // Feed 4 batches that all share the EXACT SAME backing Arc via `take_shared`.
            for b in 0..4usize {
                let start = (b * 1_500 + d * 250) % 6_000;
                let idxs: Vec<u32> = (0..1_500).map(|j| ((start + j) % 6_000) as u32).collect();
                let s_col = dim_vec.take_shared(&idxs);
                let i_vals: Vec<ScalarValue> = idxs
                    .iter()
                    .map(|&idx| ScalarValue::Int32((idx % 3) as i32))
                    .collect();
                let i_col = Vector::from_scalars(&DataType::Int32, &i_vals).unwrap();
                for r in 0..idxs.len() {
                    let mut key = vec![s_col.get_scalar(r)];
                    if keys.len() == 2 {
                        key.push(i_col.get_scalar(r));
                    }
                    *expected.entry(key).or_insert(0i64) += 1;
                }
                let batch = RowVector::new(schema.clone(), vec![s_col, i_col]).unwrap();
                agg.ingest_batch(&mut state, &batch).unwrap();
            }

            // After 4 batches (6,000 groups > ADAPTIVE_SPILL_THRESHOLD), the state promoted to
            // Partitioned and every partition inherited the adopted shared slab with empty tail.
            match &state {
                DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => {
                    assert!(
                        partitions
                            .iter()
                            .all(|p| p.keys.arena.adopted_inputs.len() == 1
                                && p.keys.arena.tail.is_empty())
                    );
                }
                DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                    for p in partitions {
                        let arena = &p.keys.row_store.var_arena;
                        assert_eq!(arena.adopted_inputs.len(), 1);
                        assert!(arena.tail.is_empty());
                    }
                }
                _ => panic!("expected partitioned state after 6,000 distinct groups"),
            }
            states.push(state);
        }

        let pool = goose_exec::MemoryPool::unbounded();
        let mut charges = Vec::new();
        let mut total_private = 0;
        let mut distinct = goose_exec::test_utils::memory_pool::SharedSlabs::default();
        for state in &states {
            let (private, slabs) = state.memory_breakdown();
            assert!(!slabs.is_empty());
            distinct.extend(slabs.clone());
            total_private += private;
            let mut charge =
                goose_exec::memory_pool::MemoryReservation::new(Some(pool.clone()), "HashAgg");
            charge.try_resize(private).unwrap();
            charge.sync_shared_slabs(slabs).unwrap();
            charges.push(charge);
        }
        assert_eq!(
            pool.reserved_bytes(),
            total_private + distinct.values().sum::<usize>()
        );
        drop(charges);
        assert_eq!(pool.reserved_bytes(), 0);
        let out = agg.finalize_parallel(states, 4, 512).unwrap();
        for b in out {
            for r in 0..b.num_rows {
                let key: Vec<_> = b.columns[..keys.len()]
                    .iter()
                    .map(|v| v.get_scalar(r))
                    .collect();
                assert_eq!(
                    b.columns[keys.len()].get_scalar(r),
                    ScalarValue::Int64(expected.remove(&key).unwrap())
                );
            }
        }
        assert!(expected.is_empty());
    }

    // Transient per-batch slabs (distinct Arc per batch, dropped after every batch so the
    // allocator can reuse heap addresses) must NEVER be adopted or suffer ABA pointer aliasing.
    let agg = HashAggExec::new(
        vec![col("s")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ])),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    for b in 0..32usize {
        let mut sb = StringViewBuilder::with_capacity(64);
        for r in 0..64usize {
            // Vary length across batches so any mistaken ABA adoption immediately panics or
            // mismatches.
            let pad = "x".repeat(b % 7);
            sb.append_str(&format!("transient_morsel_batch_{b}_row_{r:04}_{pad}"));
        }
        let flat = sb.finish();
        let FlatVector::Utf8 { buffers, .. } = &flat else {
            unreachable!()
        };
        let upstream = buffers
            .iter()
            .map(|buf| {
                let goose_vector::StringBuffer::Owned(bytes) = buf else {
                    unreachable!()
                };
                Arc::downgrade(bytes)
            })
            .collect::<Vec<_>>();
        let s_col = Vector::Flat(flat);
        let i_col = Vector::new_constant(ScalarValue::Int32(0), 64);
        let batch = RowVector::new(schema.clone(), vec![s_col, i_col]).unwrap();
        agg.ingest_batch(&mut state, &batch).unwrap();
        drop(batch);
        assert!(upstream.iter().all(|slab| slab.upgrade().is_none()));
    }
    let out = agg.finalize_parallel(vec![state], 1, 256).unwrap();
    let total_rows: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, 32 * 64);
}

#[test]
fn shared_partitioned_micro_scatter_matches_exact_counts_and_sums_across_key_kinds() {
    use goose_ir::sum;
    use goose_vector::StringViewBuilder;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k_i64", DataType::Int64, true),
        Field::new("k_str", DataType::Utf8, true),
        Field::new("k_yr", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "0")
        .build();
    let _guard = host.enter();
    // Shared backing slab for out-of-line strings (> 12 bytes).
    let mut sb = StringViewBuilder::with_capacity(6_000);
    for i in 0..6_000usize {
        sb.append_str(&format!("shared_item_desc_{i:06}"));
    }
    let dim_str = Vector::Flat(sb.finish());

    for keys in [
        vec![col("k_i64")],
        vec![col("k_str")],
        vec![col("k_i64"), col("k_yr")],
        vec![col("k_str"), col("k_yr")],
    ] {
        let mut out_fields: Vec<Field> =
            keys.iter().map(|e| e.to_field(&schema).unwrap()).collect();
        out_fields.push(Field::new("cnt", DataType::Int64, false));
        out_fields.push(Field::new("tot", DataType::Int64, true));
        let mut agg = HashAggExec::new(
            keys.clone(),
            &[count_star(), sum(col("v"))],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(out_fields)),
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        agg.enable_shared_partitions(&schema, 4, None, false);

        let mut expected: HashMap<Vec<ScalarValue>, (i64, Option<i64>)> = HashMap::new();
        let mut states = Vec::new();
        // Driver 0 and 1 exceed ADAPTIVE_SPILL_THRESHOLD (> 4,096 groups -> promote to Shared);
        // driver 2 stays below threshold (Local) to exercise mixed Local + Shared finalization.
        for (d, n_batches) in [(0usize, 8usize), (1, 8), (2, 1)] {
            let mut state = agg.new_driver_state();
            for b in 0..n_batches {
                let len = 1_200usize;
                let mut i64s = Vec::with_capacity(len);
                let mut yrs = Vec::with_capacity(len);
                let mut vals = Vec::with_capacity(len);
                let mut str_idxs = Vec::with_capacity(len);
                for r in 0..len {
                    let g = (b * 900 + d * 350 + r) % 5_500;
                    i64s.push(if g % 97 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(g as i64)
                    });
                    yrs.push(ScalarValue::Int64(2000 + (g % 3) as i64));
                    vals.push(if r % 19 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((g % 50) as i64)
                    });
                    str_idxs.push((g % 5_500) as u32);
                }
                let c_i64 = Vector::from_scalars(&DataType::Int64, &i64s).unwrap();
                let c_str = dim_str.take_shared(&str_idxs);
                let c_yr = Vector::from_scalars(&DataType::Int64, &yrs).unwrap();
                let c_v = Vector::from_scalars(&DataType::Int64, &vals).unwrap();
                let batch = RowVector::new(
                    schema.clone(),
                    vec![c_i64.clone(), c_str.clone(), c_yr.clone(), c_v.clone()],
                )
                .unwrap();
                for r in 0..len {
                    let key_tuple: Vec<ScalarValue> = keys
                        .iter()
                        .map(|e| match e {
                            Expr::Column { name, .. } if name == "k_i64" => c_i64.get_scalar(r),
                            Expr::Column { name, .. } if name == "k_str" => c_str.get_scalar(r),
                            Expr::Column { name, .. } if name == "k_yr" => c_yr.get_scalar(r),
                            _ => unreachable!(),
                        })
                        .collect();
                    let entry = expected.entry(key_tuple).or_insert((0, None));
                    entry.0 += 1;
                    if let ScalarValue::Int64(x) = c_v.get_scalar(r) {
                        entry.1 = Some(entry.1.unwrap_or(0) + x);
                    }
                }
                agg.ingest_batch(&mut state, &batch).unwrap();
            }
            if n_batches > 1 {
                assert!(matches!(state, DriverAggState::Radix(_)));
            }
            states.push(state);
        }

        let out = agg.finalize_parallel(states, 4, 256).unwrap();
        for b in out {
            for r in 0..b.num_rows {
                let key_tuple: Vec<ScalarValue> = b.columns[..keys.len()]
                    .iter()
                    .map(|c| c.get_scalar(r))
                    .collect();
                let (exp_cnt, exp_sum) = expected
                    .remove(&key_tuple)
                    .expect("unexpected group emitted");
                assert_eq!(
                    b.columns[keys.len()].get_scalar(r),
                    ScalarValue::Int64(exp_cnt)
                );
                let got_sum = match b.columns[keys.len() + 1].get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Int64(x) => Some(x),
                    other => panic!("unexpected sum scalar {other:?}"),
                };
                assert_eq!(got_sum, exp_sum);
            }
        }
        assert!(expected.is_empty(), "missing groups: {}", expected.len());
    }
}

#[test]
fn adaptive_radix_cost_model_and_thresholds_scale_with_width_drivers_and_memory() {
    // Narrow keys get a larger L2 group threshold than wide Utf8/Decimal rows.
    let narrow_entry = est_agg_entry_bytes(&[DataType::Int32], &[]);
    let wide_entry = est_agg_entry_bytes(
        &[DataType::Utf8, DataType::Utf8, DataType::Decimal(18, 2)],
        &[],
    );
    assert!(
        compute_local_spill_threshold(narrow_entry) > compute_local_spill_threshold(wide_entry)
    );

    // Radix partitions scale with drivers and shrink under tight query memory limits.
    let p2 = shared::compute_radix_partitions(2, 16, None);
    let p16 = shared::compute_radix_partitions(16, 16, None);
    let p64 = shared::compute_radix_partitions(64, 16, None);
    assert_eq!((p2, p16, p64), (32, 128, 256));
    let tight = shared::compute_radix_partitions(16, 64, Some(4 * 1024 * 1024));
    assert!(tight < p16 && tight.is_power_of_two());
    assert_eq!(shared::compute_radix_partitions(16, 64, Some(65536)), 4);
    let pool = goose_exec::memory_pool::MemoryPool::new(65536);
    assert_eq!(
        goose_exec::test_utils::memory_pool::spill_partitions(65536, Some(&pool)),
        4
    );
    assert_eq!(
        goose_exec::test_utils::memory_pool::spill_partitions(1 << 24, Some(&pool)),
        64
    );

    // Single driver never uses radix; narrow high-reduction (100x) stays Partitioned;
    // high-cardinality uses Radix.
    assert!(!should_use_radix_scatter(5_000, 5_000, 16, 33, 1));
    assert!(!should_use_radix_scatter(500, 50_000, 16, 33, 16));
    assert!(should_use_radix_scatter(4_500, 5_000, 16, 33, 16));
    // Wide Utf8 with 50x reduction stays Partitioned, high-NDV switches to Radix.
    assert!(!should_use_radix_scatter(1_000, 50_000, 120, 110, 16));
    assert!(should_use_radix_scatter(4_000, 5_000, 120, 110, 16));
    // Narrow packed keys with moderate early uniqueness (~60%) must stay Partitioned
    // rather than staging raw rows across 256 radix buffers.
    assert!(!should_use_radix_scatter(3_000, 5_000, 36, 45, 16));
}

#[test]
fn buffered_rollup_sizes_partitions_from_rows_and_available_memory() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let pool = goose_exec::MemoryPool::new(96 << 20);
    let for_rows = |rows| {
        let mut agg = HashAggExec::new(
            vec![col("k")],
            &[],
            &schema,
            HashAggMode::Single,
            schema.clone(),
            256,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        agg.enable_shared_partitions(&schema, 16, Some(pool.limit_bytes()), false);
        agg.size_rollup_partitions(rows, 16);
        agg
    };
    assert_eq!(for_rows(16_384).num_partitions, 1);
    assert_eq!(for_rows(138_626).num_partitions, 16);
    assert_eq!(for_rows(usize::MAX).num_partitions, 128);

    let mut other = goose_exec::MemoryReservation::new(Some(pool.clone()), "other buffers");
    other.try_grow(pool.available_bytes() - (1 << 20)).unwrap();
    let agg = for_rows(16_384);
    let needed = (16_384 * agg.est_entry_bytes).div_ceil((1 << 20) / 16 / 2);
    assert!(agg.num_partitions >= needed && agg.num_partitions.is_power_of_two());
    assert!(agg.num_partitions > 1);
}

#[test]
fn wide_keys_promote_and_duplicate_tail_folds_staged_rows() {
    let make = |ty: DataType| {
        let schema = Arc::new(Schema::new(vec![Field::new("k", ty, false)]));
        let out = Arc::new(Schema::new(vec![
            schema.field(0).clone(),
            Field::new("n", DataType::Int64, false),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            out,
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        (schema, agg)
    };
    let (schema, wide) = make(DataType::Utf8);
    let keys = (0..256)
        .map(|i| ScalarValue::Utf8(format!("{i:01024}")))
        .collect::<Vec<_>>();
    let b = scalar_batch(schema, &[&keys]);
    let mut state = wide.new_driver_state();
    wide.ingest_batch(&mut state, &b).unwrap();
    assert!(matches!(
        state,
        DriverAggState::Utf8(AdaptiveState::Partitioned { .. })
    ));
    let (schema, mut agg) = make(DataType::Int64);
    agg.enable_shared_partitions(&schema, 4, None, false);
    let mut state = agg.new_driver_state();
    for duplicate in [false, true] {
        let keys = (0..16384)
            .map(|i| ScalarValue::Int64(if duplicate { i % 2 } else { i }))
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema.clone(), &[&keys]);
        agg.ingest_batch(&mut state, &batch).unwrap();
        assert_eq!(matches!(state, DriverAggState::Radix(_)), !duplicate);
    }
    let out = agg.finalize_parallel(vec![state], 4, 512).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 16384);
    assert!(out.iter().any(|b| {
        (0..b.num_rows).any(|i| {
            b.column(0).get_scalar(i) == ScalarValue::Int64(0)
                && b.column(1).get_scalar(i) == ScalarValue::Int64(8193)
        })
    }));
}

#[test]
fn radix_utf8_groups_preserve_slabs_and_merge_dictionary_nulls() {
    use goose_exec::test_utils::operators::hash_agg::shared::SavedLocal;

    let long_const = "long_constant_grouping_value_exceeding_inline_limit";
    let long_flat = "long_flat_row_value_with_its_own_backing_slab";
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
    let mut agg = HashAggExec::new(
        vec![col("k")],
        &[],
        &schema,
        HashAggMode::Single,
        Arc::clone(&schema),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 4, None, false);
    let radix_parts = shared::compute_radix_partitions(4, 56, None);

    let const_batch = |rows: usize| {
        let key_col = Vector::new_constant(ScalarValue::Utf8(long_const.to_owned()), rows);
        RowVector::new(schema.clone(), vec![key_col]).unwrap()
    };
    let flat_batch = |rows: usize, tag: &str| {
        let key_vals = (0..rows)
            .map(|i| ScalarValue::Utf8(format!("{long_flat}_{tag}_{i}")))
            .collect::<Vec<_>>();
        scalar_batch(schema.clone(), &[&key_vals])
    };

    for const_first in [true, false] {
        let mut local = Utf8AggTable::new(Arc::new(Vec::new()), 4);
        local.find_or_insert_null();
        let saved = SavedLocal::Utf8(vec![local]);
        let mut stage =
            shared::DriverRadixStage::new(saved, 0, &[DataType::Utf8], &[], false, radix_parts);
        let first = if const_first {
            const_batch(3)
        } else {
            flat_batch(4, "a")
        };
        let second = if const_first {
            flat_batch(4, "a")
        } else {
            const_batch(3)
        };
        let third = flat_batch(2, "b");
        let dictionary = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8(long_const.to_owned()),
                        ScalarValue::Null(DataType::Utf8),
                    ],
                )
                .unwrap()
                .to_flat(),
            ),
            indices: vec![0, 1, 0].into(),
            nulls: Some(Bitmap::from_bools(&[false, true, true])),
        });
        let fourth = RowVector::new(schema.clone(), vec![dictionary]).unwrap();
        for b in [first, second, third, fourth] {
            stage.hash_buf.resize(b.num_rows, 0);
            goose_function::hash_vector(b.column(0), &mut stage.hash_buf, false);
            stage
                .scatter_batch(&[b.column(0).clone()], &[], &[], b.num_rows)
                .unwrap();
        }
        assert!(
            stage.memory_with_slabs(
                &mut goose_exec::test_utils::memory_pool::SharedSlabs::default()
            ) >= long_const.len()
        );
        let out = agg
            .finalize_parallel(vec![DriverAggState::Radix(Box::new(stage))], 4, 256)
            .unwrap();
        let mut keys = Vec::new();
        let mut null_groups = 0;
        for batch in out {
            for r in 0..batch.num_rows {
                match batch.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => null_groups += 1,
                    ScalarValue::Utf8(k) => keys.push(k),
                    _ => panic!("expected nullable Utf8 key"),
                }
            }
        }
        assert_eq!(null_groups, 1);
        keys.sort();
        assert_eq!(
            keys,
            vec![
                long_const.to_owned(),
                format!("{long_flat}_a_0"),
                format!("{long_flat}_a_1"),
                format!("{long_flat}_a_2"),
                format!("{long_flat}_a_3"),
                format!("{long_flat}_b_0"),
                format!("{long_flat}_b_1"),
            ]
        );
    }
}

#[test]
fn compact_dictionary_groups_only_selected_codes_across_batches() {
    use goose_vector::AlignedBuffer;
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;
    use goose_vector::SelectivityVector;
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let agg = HashAggExec::new(
        vec![col("s")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(vec![
            schema.fields[0].clone(),
            Field::new("n", DataType::Int64, false),
        ])),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    let mut counts = HashMap::new();
    for name in ["first", "second"] {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8(name.into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("common".into()),
                ScalarValue::Utf8("unused".into()),
            ],
        )
        .unwrap();
        // Map every code, including a NULL and a repeated value, then reuse
        // the dictionary with different indices and a different frequency mix.
        let dense_values = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8(name.into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8(name.into()),
                ],
            )
            .unwrap()
            .to_flat(),
        );
        for period in [3, 5] {
            let dense = Vector::Dictionary(DictionaryVector {
                values: dense_values.clone(),
                indices: (0..64)
                    .map(|i| (i % period).min(2))
                    .collect::<Vec<_>>()
                    .into(),
                nulls: None,
            });
            for i in 0..64 {
                *counts.entry(dense.get_scalar(i)).or_insert(0i64) += 1;
            }
            let batch = RowVector::new(schema.clone(), vec![dense]).unwrap();
            agg.ingest_batch(&mut state, &batch).unwrap();
        }
        let vec = Vector::Dictionary(DictionaryVector {
            values: Arc::new(values.to_flat()),
            indices: AlignedBuffer::from_slice(
                &(0..256).map(|i| (i % 3) as u32).collect::<Vec<_>>(),
            ),
            nulls: Some(Bitmap::from_bools(
                &(0..256).map(|i| i % 7 != 0).collect::<Vec<_>>(),
            )),
        });
        let selected = (0..256).map(|i| i % 5 != 0).collect::<Vec<_>>();
        for (i, &keep) in selected.iter().enumerate() {
            if keep {
                *counts.entry(vec.get_scalar(i)).or_insert(0i64) += 1;
            }
        }
        let batch = RowVector::new(schema.clone(), vec![vec])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
                &selected,
            )));
        for start in (0..256).step_by(64) {
            let mut slice = batch.slice(start, 64);
            if start == 128 {
                // A flat batch can reuse the same local hash scratch between dictionary slices.
                slice.columns[0] = Vector::Flat(slice.columns[0].to_flat());
            }
            agg.ingest_batch(&mut state, &slice).unwrap();
        }
    }
    for batch in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for i in 0..batch.num_rows {
            assert_eq!(
                batch.column(1).get_scalar(i),
                ScalarValue::Int64(counts.remove(&batch.column(0).get_scalar(i)).unwrap())
            );
        }
    }
    assert!(counts.is_empty());
}

#[test]
fn dictionary_pair_groups_use_observed_values_across_codebooks() {
    let mut table = GenericAggTable::new(vec![DataType::Utf8; 2], Arc::new(vec![]), 16);
    let mut expected = HashMap::new();
    for offset in [0, 1] {
        let values = ["same", "same", "long out-of-line value", "unused"]
            .map(|s| ScalarValue::Utf8(s.into()));
        let mut values = values.to_vec();
        values.push(ScalarValue::Null(DataType::Utf8));
        values.rotate_left(offset);
        let keys = [1, 3].map(|stride| {
            Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(
                    Vector::from_scalars(&DataType::Utf8, &values)
                        .unwrap()
                        .to_flat(),
                ),
                indices: (0..2048u32)
                    .map(|r| r / stride % 5)
                    .collect::<Vec<_>>()
                    .into(),
                nulls: None,
            })
        });
        // The second batch sees new pairs in the same codebooks, the third only known pairs.
        let repeated: Vec<_> = (0..2048).step_by(15).collect();
        for rows in [repeated.clone(), (0..256).step_by(2).collect(), repeated] {
            let mut gids = Vec::new();
            table
                .dictionary_pairs(&keys, &rows, rows.len(), &mut gids)
                .unwrap();
            for (&r, gid) in rows.iter().zip(gids) {
                let pair = keys.each_ref().map(|col| col.get_scalar(r));
                let next = expected.len() as u32;
                assert_eq!(gid, *expected.entry(pair).or_insert(next));
            }
        }
        assert_eq!(table.num_groups, expected.len());
    }
}

#[test]
fn adjacent_integer_groups_reuse_lookups_only_with_exact_active_key_equality() {
    use std::collections::HashMap;

    fn check(keys: &[Option<i64>], rows: &[usize], expected_lookups: usize) {
        let mut table = HashMap::new();
        let mut probes = 0;
        let mut out = Vec::new();
        goose_exec::test_utils::operators::hash_agg::table::integer_group_ids(
            rows.iter().copied(),
            |r| keys[r],
            |_, key| {
                probes += 1;
                let next = table.len() as u32;
                *table.entry(key).or_insert(next)
            },
            &mut out,
        );
        let mut reference = HashMap::new();
        let expected: Vec<_> = rows
            .iter()
            .map(|&r| {
                let n = reference.len() as u32;
                *reference.entry(keys[r]).or_insert(n)
            })
            .collect();
        assert_eq!(out, expected);
        assert_eq!(probes, expected_lookups);
    }

    // Equal keys recur after different groups and across raw NULL payloads.
    let keys: Vec<_> = (0..128)
        .map(|r| [Some(i64::MIN), None, Some(i64::MAX), None][r / 4 % 4])
        .collect();
    let all: Vec<_> = (0..128).collect();
    check(&keys, &all, 32);
    check(
        &keys,
        &all.iter().copied().step_by(2).collect::<Vec<_>>(),
        32,
    );
    check(&[None; 128], &all, 1);
    let independent: Vec<_> = (0..128).map(|r| Some(r % 9)).collect();
    check(&independent, &all, 128);
    // Partial and final aggregate batches may have long equal prefixes followed by unique groups.
    let mut partial = vec![Some(42); 32];
    partial.extend((0..96).map(|n| Some(n + 100)));
    check(&partial, &all, 97);
}

#[test]
fn integer_group_reuse_merges_every_selected_partial() {
    let key = Field::new("k", DataType::Int64, true);
    let output = Arc::new(Schema::new(vec![
        key.clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &Schema::new(vec![key]),
        HashAggMode::Single,
        output,
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    let missing = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let err = agg
        .ingest_partial_batch(&mut state, &missing, None)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Internal);

    let mut expected = HashMap::new();
    for (dictionary, constant) in [(false, false), (true, false), (false, true)] {
        let mut keys = vec![];
        let mut counts = vec![];
        let mut selected = vec![];
        for i in 0..128 {
            let k = if (i / 8) % 3 == 1 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i / 8 % 5) as i64)
            };
            let n = if constant { 7 } else { i as i64 + 1 };
            let active = i % 3 != 0;
            if active {
                *expected.entry(k.clone()).or_insert(0i64) += n;
            }
            keys.push(k);
            counts.push(ScalarValue::Int64(n));
            selected.push(active);
        }
        let mut batch = scalar_batch(agg.partial_state_schema(), &[&keys, &counts]).with_selection(
            goose_vector::SelectivityVector::from_bitmap(Bitmap::from_bools(&selected)),
        );
        // Equivalent logical inputs can arrive as flat, dictionary or
        // constant partials. Reverse both dictionary values and indices.
        if dictionary {
            counts.reverse();
            batch.columns[1] = Vector::from_dictionary(
                (0..batch.num_rows as u32).rev().collect::<Vec<_>>().into(),
                Vector::from_scalars(&DataType::Int64, &counts).unwrap(),
                None,
            )
            .unwrap();
        } else if constant {
            batch.columns[1] = Vector::new_constant(counts[0].clone(), batch.num_rows);
        }
        agg.ingest_partial_batch(&mut state, &batch, None).unwrap();
    }
    for batch in agg.finalize_parallel(vec![state], 1, 11).unwrap() {
        for r in 0..batch.num_rows {
            let k = batch.column(0).get_scalar(r);
            assert_eq!(
                batch.column(1).get_scalar(r),
                ScalarValue::Int64(expected.remove(&k).unwrap())
            );
        }
    }
    assert!(expected.is_empty());
}

#[test]
fn staged_groups_survive_radix_partition_budget_miss_before_emission() {
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_vector::SpillRuntime;

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]));
    let candidates = (0..24000).map(ScalarValue::Int64).collect::<Vec<_>>();
    let values = Vector::from_scalars(&DataType::Int64, &candidates).unwrap();
    let mut hashes = vec![0; values.len()];
    goose_function::hash_vector(&values, &mut hashes, false);
    let keys = candidates
        .into_iter()
        .zip(hashes)
        .filter(|(_, h)| (h >> 48) & 3 == 0)
        .take(4096)
        .map(|(v, _)| v)
        .collect::<Vec<_>>();
    assert_eq!(keys.len(), 4096);
    let keys_vec = Vector::from_scalars(&DataType::Int64, &keys).unwrap();
    for (headroom, expect_spill) in [(4 << 20, false), (240 << 10, true)] {
        let pool = MemoryPool::new(4 << 20);
        let mut exec = HashAggExec::new(
            vec![col("k")],
            &[count_star(), goose_ir::sum(col("k"))],
            &schema,
            HashAggMode::Single,
            output.clone(),
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        exec.enable_shared_partitions(&schema, 2, Some(1), true);
        let exec = Arc::new(exec);
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let coord =
            spill::AggSpillCoordinator::new(exec.clone(), scratch.clone(), 256, Some(&pool), 2);
        let mut states = Vec::new();
        for driver in 0..2 {
            let mut charge = MemoryReservation::new(Some(pool.clone()), "RadixTestInput");
            if driver == 0 {
                // The driver reservation is released before external replay.
                charge.try_grow(pool.limit_bytes() - headroom).unwrap();
            }
            let saved = shared::SavedLocal::I64(vec![I64AggTable::with_config(
                &DataType::Int64,
                exec.agg_specs.clone(),
                16,
            )]);
            let mut stage = shared::DriverRadixStage::new(
                saved,
                0,
                &[DataType::Int64],
                &[None, Some(DataType::Int64)],
                false,
                4,
            );
            stage.hash_buf.resize(keys.len(), 0);
            goose_function::hash_vector(&keys_vec, &mut stage.hash_buf, false);
            stage
                .scatter_batch(
                    std::slice::from_ref(&keys_vec),
                    &[None, Some(keys_vec.clone())],
                    &[],
                    keys.len(),
                )
                .unwrap();
            states.push((DriverAggState::Radix(Box::new(stage)), charge));
        }
        let result = coord
            .finalize(states, None, Some(pool.clone()), None, None)
            .unwrap();
        let mut expected = keys.iter().cloned().collect::<HashSet<_>>();
        result
            .visit_batches(Some(&pool), |b| {
                for r in 0..b.num_rows {
                    let key = b.column(0).get_scalar(r);
                    assert!(expected.remove(&key));
                    assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(2));
                    assert_eq!(
                        b.column(2).get_scalar(r).as_integer(),
                        key.as_integer().map(|k| k * 2)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(expected.is_empty());
        assert_eq!(coord.has_spilled(), expect_spill);
        assert_eq!(scratch.bytes_spilled() > 0, expect_spill);
        drop(result);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn centered_integer_stddev_preserves_nulls_and_small_spreads_in_radix() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("dev", DataType::Float64, true),
    ]));
    let expr = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![col("v")],
        data_type: DataType::Float64,
        distinct: false,
        filter: None,
        order_by: vec![],
        ignore_nulls: false,
        limit: None,
    };
    for (mode, radix) in [
        (HashAggMode::Single, false),
        (HashAggMode::Single, true),
        (HashAggMode::Partial, true),
    ] {
        let stage_output = if mode == HashAggMode::Partial {
            let mut fields = vec![schema.field(0).clone()];
            fields.extend(
                AggSpec::from_expr(&expr, &schema)
                    .unwrap()
                    .partial_fields(0),
            );
            Arc::new(Schema::new(fields))
        } else {
            output.clone()
        };
        let mut agg = HashAggExec::new(
            vec![col("k")],
            std::slice::from_ref(&expr),
            &schema,
            mode.clone(),
            stage_output.clone(),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        if radix {
            let host = goose_ir::GlobalContext::isolated()
                .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "0")
                .build();
            let _guard = host.enter();
            agg.enable_shared_partitions(&schema, 2, None, false);
        }
        let mut states = Vec::new();
        for driver in 0..2 {
            let mut state = agg.new_driver_state();
            let keys: Vec<_> = (0..8192).map(ScalarValue::Int64).collect();
            let vals: Vec<_> = (0..8192)
                .map(|k| match (k, driver) {
                    (0, _) | (1, 1) => ScalarValue::Null(DataType::Int64),
                    _ => ScalarValue::Int64(i64::MAX - driver),
                })
                .collect();
            agg.ingest_batch(&mut state, &scalar_batch(schema.clone(), &[&keys, &vals]))
                .unwrap();
            assert_eq!(matches!(state, DriverAggState::Radix(_)), radix);
            agg.ingest_batch(
                &mut state,
                &scalar_batch(
                    schema.clone(),
                    &[
                        &[ScalarValue::Int64(2)],
                        &[ScalarValue::Int64(i64::MAX - 2 - driver)],
                    ],
                ),
            )
            .unwrap();
            states.push(state);
        }
        let mut batches = agg.finalize_parallel(states, 2, 1024).unwrap();
        if mode == HashAggMode::Partial {
            let mut final_agg = HashAggExec::new(
                vec![col("k")],
                std::slice::from_ref(&expr),
                &stage_output,
                HashAggMode::Final,
                output.clone(),
                8,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            final_agg.enable_shared_partitions(&stage_output, 2, None, false);
            let mut states = vec![final_agg.new_driver_state(), final_agg.new_driver_state()];
            for (index, batch) in batches.iter().enumerate() {
                let state = &mut states[index % 2];
                final_agg.ingest_batch(state, batch).unwrap();
            }
            batches = final_agg.finalize_parallel(states, 2, 1024).unwrap();
        }
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 8192);
        for b in batches {
            for i in 0..b.num_rows {
                let key = b.column(0).get_scalar(i).as_integer().unwrap();
                let value = b.column(1).get_scalar(i);
                if key < 2 {
                    assert_eq!(value, ScalarValue::Null(DataType::Float64));
                } else {
                    let expected = if key == 2 {
                        (5.0_f64 / 3.0).sqrt()
                    } else {
                        0.5_f64.sqrt()
                    };
                    // Every merged moment state holds small dyadic values, so each merge
                    // order yields the same sqrt(m2 / (n - 1)).
                    assert_eq!(value, ScalarValue::Float64(expected), "key {key}");
                }
            }
        }
    }
}

#[test]
fn row_probe_index_expands_under_load_only_when_replacement_fits() {
    use goose_exec::memory_pool::MemoryReservation;
    let mut t = GenericAggTable::new(vec![DataType::Int64, DataType::Int64], Arc::new(vec![]), 64);
    let col = Vector::from_scalars(
        &DataType::Int64,
        &(0..23).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let resolved = ResolvedKeyVec::from_vector(&col);
    let readers = [resolved.as_reader(), resolved.as_reader()];
    let pool = goose_exec::MemoryPool::new(768);
    let mut retained = MemoryReservation::new(Some(Arc::clone(&pool)), "test");
    retained.try_grow(256).unwrap();
    let mut other = MemoryReservation::new(Some(pool.clone()), "other driver");
    for r in 0..22 {
        assert_eq!(t.find_or_insert_row(&readers, r, r as u64), r as u32);
    }
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!(t.slots.len(), 64);
    assert_eq!(t.find_or_insert_row(&readers, 22, 22), 22);
    other.try_grow(1).unwrap();
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!((t.slots.len(), retained.bytes()), (64, 256));
    other.shrink(1);
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!((t.slots.len(), retained.bytes()), (128, 512));
    assert_eq!(pool.peak_bytes(), 768);
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!(t.slots.len(), 128);
    for r in 0..23 {
        assert_eq!(t.find_or_insert_row(&readers, r, r as u64), r as u32);
    }
    drop(t);
    drop(retained);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn probe_slot_growth_stays_charged_between_ingest_and_state_measurement() {
    use goose_exec::memory_pool::MemoryReservation;
    fn slot_bytes(state: &DriverAggState) -> usize {
        match state {
            DriverAggState::Row(AdaptiveState::Local { table, .. }) => size_of_val(&*table.slots),
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => partitions
                .iter()
                .map(|part| size_of_val(&*part.slots))
                .sum(),
            _ => unreachable!(),
        }
    }
    for partitions in [1, 2] {
        let pool = goose_exec::MemoryPool::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let agg = HashAggExec::new(
            vec![col("s"), col("n")],
            &[],
            &schema,
            HashAggMode::Single,
            schema.clone(),
            partitions,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let strings = vec![ScalarValue::Utf8("inline-key".into()); 38];
        let ints = (0..38).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = scalar_batch(schema, &[&strings, &ints]);
        let mut state = agg.new_driver_state();
        let mut retained = MemoryReservation::new(Some(pool.clone()), "driver A");
        agg.ingest_batch(&mut state, &batch.slice(0, 1)).unwrap();
        state.promote_if_needed(partitions, 0);
        agg.ingest_batch(&mut state, &batch).unwrap();
        let (private, slabs) = state.memory_breakdown();
        retained.resize_state(private, slabs).unwrap();
        let slots_before = slot_bytes(&state);
        let available_before = pool.available_bytes();

        agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained))
            .unwrap();
        let growth = slot_bytes(&state) - slots_before;
        assert!(
            growth > 0,
            "expected a larger index in {partitions} partition(s)"
        );
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "driver B");
        assert!(
            competitor.try_grow(available_before - growth + 1).is_err(),
            "driver B could reserve driver A's live slots"
        );
        competitor.try_grow(pool.available_bytes()).unwrap();
        let (private, slabs) = state.memory_breakdown();
        retained.resize_state(private, slabs).unwrap();
        drop(state);
        drop(retained);
        drop(competitor);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn mandatory_slot_growth_reserves_replacement_before_updating_counts() {
    use goose_exec::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let mut fields = schema.fields.clone();
    fields.push(Field::new("n", DataType::Int64, false));
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let agg = HashAggExec::new(
        vec![col("s"), col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(fields.into_vec())),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let make = |keys: &[i64]| {
        let names = vec![ScalarValue::Utf8("composite".into()); keys.len()];
        let ints = keys
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>();
        scalar_batch(schema.clone(), &[&names, &ints])
    };
    let mut state = agg.new_driver_state();
    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    agg.ingest_driver_batch(
        &mut state,
        &make(&(0..20).collect::<Vec<_>>()),
        Some(&mut retained),
    )
    .unwrap();
    let (private, slabs) = state.memory_breakdown();
    retained.resize_state(private, slabs).unwrap();
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    // 64 old slots are already charged. Growing to 128 requires another 512 bytes.
    competitor.try_grow(pool.available_bytes() - 511).unwrap();
    let batch = make(&std::iter::once(0).chain(20..45).collect::<Vec<_>>());
    let denied = agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained));
    assert_eq!(
        denied.unwrap_err().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    competitor.shrink(1);
    agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained))
        .unwrap();
    // The old array was freed. The new one remains live before the driver's measurement.
    assert_eq!(pool.peak_bytes(), pool.limit_bytes());
    assert!(competitor.try_grow(257).is_err());
    drop(competitor);
    let mut seen = std::collections::BTreeMap::new();
    for b in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for row in 0..b.num_rows {
            let key = b.column(1).get_scalar(row).as_integer().unwrap();
            let count = b.column(2).get_scalar(row).as_integer().unwrap();
            assert!(seen.insert(key, count).is_none());
        }
    }
    assert_eq!(seen.len(), 45);
    for key in 0..45 {
        assert_eq!(seen[&key], if key == 0 { 2 } else { 1 });
    }
}

#[test]
fn merge_moves_winning_extrema_only_after_admitting_the_group_slots() {
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::operators::hash_agg::slot::TypedAccCol;
    use goose_ir::ScalarValue::Null;
    use goose_ir::ScalarValue::Utf8;

    let schema = Schema::from_fields([Field::nullable("v", DataType::Utf8)]);
    let v = goose_ir::col_ref(schema.field(0));
    let specs = Arc::new(
        [goose_ir::min(v.clone()), goose_ir::max(v)]
            .iter()
            .map(|expr| AggSpec::from_expr(expr, &schema).unwrap())
            .collect(),
    );
    let make = |values: &[ScalarValue]| {
        let mut table = I64AggTable::with_config(&DataType::Int64, Arc::clone(&specs), 16);
        for (i, value) in values.iter().enumerate() {
            let gid = table.find_or_insert(i as i64, goose_ir::hash::hash_u64(i as u64));
            for col in &mut table.accs.cols {
                col.add_scalar_at(gid as usize, value);
            }
        }
        table
    };
    fn values(table: &I64AggTable, i: usize) -> &[ScalarValue] {
        let TypedAccCol::ViewExtrema(col) = &table.accs.cols[i] else {
            unreachable!()
        };
        &col.values
    }
    let winners = |table: &I64AggTable| {
        [0, 1].map(|i| match &values(table, i)[i] {
            Utf8(value) => value.as_ptr(),
            _ => unreachable!(),
        })
    };
    const N: usize = 64 << 10;
    let mut base = make(&["m"; 4].map(|s| Utf8(s.into())));
    let mut donor = make(&[
        Utf8("a".repeat(N)),
        Utf8("z".repeat(N)),
        Null(DataType::Utf8),
    ]);
    donor.find_or_insert_null();
    let owned = winners(&donor);
    let before = base.approx_memory_bytes();
    let incoming = donor.approx_memory_bytes();
    // One new NULL group grows the key and both scalar arrays. The last
    // replacement must coexist with its four old scalar slots.
    let growth = size_of::<u64>() + 2 * size_of::<ScalarValue>();
    let peak = growth + 4 * size_of::<ScalarValue>();
    let budget = FailAfterNBytes::new(before + incoming + peak);
    let mut inputs = budget.reservation("inputs");
    inputs.try_grow(before + incoming + 1).unwrap();
    let mut retained = budget.reservation("merge");
    assert_eq!(
        base.merge_from(&mut donor, &mut retained).unwrap_err().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(winners(&donor), owned);
    assert_eq!(base.approx_memory_bytes(), before);
    inputs.shrink(1);
    base.merge_from(&mut donor, &mut retained).unwrap();
    assert_eq!(winners(&base), owned);
    assert_eq!(retained.bytes(), growth);
    let transferred = 2 * (N - 1);
    assert_eq!(base.approx_memory_bytes(), before + growth + transferred);
    assert_eq!(donor.approx_memory_bytes(), incoming - transferred);
    for i in 0..2 {
        let col = values(&base, i);
        assert_eq!(col[1 - i], Utf8("m".into()));
        assert_eq!(col[2], Utf8("m".into()));
        assert_eq!(col[4], Null(DataType::Utf8));
    }
    drop((base, donor, retained, inputs));
    budget.assert_clean();
}

#[test]
fn merging_existing_groups_needs_no_replacement_and_a_new_key_pays_the_peak() {
    use goose_exec::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let make = |keys: std::ops::Range<i64>| {
        let mut state = agg.new_driver_state();
        let keys = keys.map(ScalarValue::Int64).collect::<Vec<_>>();
        agg.ingest_batch(&mut state, &scalar_batch(schema.clone(), &[&keys]))
            .unwrap();
        let DriverAggState::I64(AdaptiveState::Local { table, .. }) = state else {
            unreachable!()
        };
        table
    };
    // Start with two full 32-word buffers. A new NULL needs both words
    // but no slot. Crossing 44 indexed groups also replaces the 64-slot index.
    for (first, end, add_null) in [
        (31, 33, false),
        (31, 32, true),
        (31, 44, true),
        (31, 45, false),
        (8, 45, true),
    ] {
        let mut base = make(0..32);
        let mut donor = make(first..end);
        if add_null {
            // A partial group with no counted values still needs its own row.
            donor.find_or_insert_null();
        }
        let rows = end as usize + usize::from(add_null);
        let before = base.approx_memory_bytes();
        let index_delta = if end > 44 { 256 } else { 0 };
        let column_delta = (rows - 32) * size_of::<u64>();
        // Keep the old COUNT allocation while its replacement is built.
        let peak = index_delta + column_delta + rows * size_of::<u64>();
        let pool = goose_exec::MemoryPool::new(before + donor.approx_memory_bytes() + peak);
        let mut retained = MemoryReservation::new(Some(pool.clone()), "base");
        retained.try_grow(before).unwrap();
        let mut source = MemoryReservation::new(Some(pool.clone()), "donor");
        source.try_grow(donor.approx_memory_bytes()).unwrap();
        let mut blocker = MemoryReservation::new(Some(pool.clone()), "competitor");
        blocker.try_grow(1).unwrap();
        assert_eq!(
            base.merge_from(&mut donor, &mut retained).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(
            (
                base.num_groups,
                base.approx_memory_bytes(),
                retained.bytes()
            ),
            (32, before, before)
        );
        drop(blocker);
        base.merge_from(&mut donor, &mut retained).unwrap();
        assert_eq!(pool.peak_bytes(), pool.limit_bytes());
        assert_eq!(base.num_groups, rows);
        assert_eq!(retained.bytes(), before + index_delta + 2 * column_delta);
        assert_eq!(base.approx_memory_bytes(), retained.bytes());
        let counts = base
            .accs
            .emit_columns(0, rows, HashAggMode::Single)
            .unwrap();
        for i in 0..rows {
            let count = if (first as usize..32).contains(&i) {
                2
            } else {
                i64::from(i < end as usize)
            };
            assert_eq!(counts[0].get_scalar(i), ScalarValue::Int64(count));
        }
        drop((base, retained, donor, source));
        assert_eq!(pool.reserved_bytes(), 0);
    }
    let mut table = make(0..44);
    let pool = goose_exec::MemoryPool::new(768);
    let mut retained = MemoryReservation::new(Some(pool.clone()), "destination index");
    retained.try_grow(256).unwrap();
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(512).unwrap();
    // Hit-only donors exercise both sides of the index growth threshold.
    // Even with a full COUNT column the payload must stay in place.
    let mut full = make(0..32);
    let bytes = full.approx_memory_bytes();
    full.merge_from(&mut make(31..32), &mut retained).unwrap();
    assert_eq!(full.approx_memory_bytes(), bytes);
    let bytes = table.approx_memory_bytes();
    table.merge_from(&mut make(0..44), &mut retained).unwrap();
    assert_eq!(table.approx_memory_bytes(), bytes);
    assert_eq!(
        (table.num_groups, table.slots.len(), retained.bytes()),
        (44, 64, 256)
    );
    competitor.shrink(511);
    assert_eq!(
        table
            .merge_from(&mut make(43..45), &mut retained)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(table.num_groups, 44);
    competitor.shrink(1);
    table.merge_from(&mut make(43..45), &mut retained).unwrap();
    assert_eq!(
        (table.num_groups, table.slots.len(), retained.bytes()),
        (45, 128, 512)
    );
    assert!(competitor.try_grow(257).is_err());
    let counts = table.accs.emit_columns(0, 45, HashAggMode::Single).unwrap();
    for group in 0..45 {
        let expected = match group {
            43 => 3,
            44 => 1,
            _ => 2,
        };
        assert_eq!(counts[0].get_scalar(group), ScalarValue::Int64(expected));
    }
}

#[test]
fn partitioned_final_retry_does_not_merge_a_sparse_batch_twice() {
    use goose_exec::memory_pool::MemoryReservation;
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let mut agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.num_partitions = 2;
    let DriverAggState::I64(AdaptiveState::Local { table, .. }) = agg.new_driver_state() else {
        unreachable!()
    };
    let mut state = DriverAggState::I64(AdaptiveState::Partitioned {
        partitions: table.split_into_partitions(2),
        hash_buf: vec![],
        part_rows: vec![vec![], vec![]],
        part_gids: vec![vec![], vec![]],
        rows_seen: 0,
        radix_decided: false,
    });
    let keys: Vec<Vec<_>> = (0..2)
        .map(|part| {
            (0_i64..)
                .filter(|&k| (goose_ir::hash::hash_u64(k as u64) >> 48) & 1 == part)
                .take(23)
                .collect()
        })
        .collect();
    let batch = |keys: &[i64], counts: &[i64]| {
        let values = |v: &[i64]| {
            v.iter()
                .copied()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        };
        scalar_batch(
            agg.partial_state_schema(),
            &[&values(keys), &values(counts)],
        )
    };
    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    let initial: Vec<_> = keys
        .iter()
        .flat_map(|part| part[..22].iter().copied())
        .collect();
    agg.ingest_partial_batch(&mut state, &batch(&initial, &[1; 44]), Some(&mut retained))
        .unwrap();
    let (private, slabs) = state.memory_breakdown();
    retained.resize_state(private, slabs).unwrap();

    // Each partition's 23rd group requires 256 bytes while its old 128 bytes are live.
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(pool.available_bytes() - 256).unwrap();
    let input = batch(
        &[keys[0][0], keys[0][22], -1, keys[1][0], keys[1][22]],
        &[2, 3, 99, 2, 3],
    )
    .with_selection(goose_vector::SelectivityVector::from_bitmap(
        Bitmap::from_bools(&[true, true, false, true, true]),
    ));
    assert_eq!(
        agg.ingest_partial_batch(&mut state, &input, Some(&mut retained))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    let DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) = &state else {
        unreachable!()
    };
    assert_eq!(
        (partitions[0].slots.len(), partitions[1].slots.len()),
        (64, 32)
    );
    competitor.shrink(128);
    agg.ingest_partial_batch(&mut state, &input, Some(&mut retained))
        .unwrap();
    drop(competitor);
    let mut expected: std::collections::BTreeMap<_, _> =
        initial.into_iter().map(|k| (k, 1)).collect();
    for part in keys {
        expected.insert(part[0], 3);
        expected.insert(part[22], 3);
    }
    for b in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for row in 0..b.num_rows {
            let key = b.column(0).get_scalar(row).as_integer().unwrap() as i64;
            assert_eq!(
                b.column(1).get_scalar(row),
                ScalarValue::Int64(expected.remove(&key).unwrap())
            );
        }
    }
    assert!(expected.is_empty());
}

#[test]
fn non_radix_finalize_spills_denied_string_merges_before_emitting_groups() {
    use goose_exec::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    for partitions in [1, 4] {
        let pool = goose_exec::MemoryPool::new(16 << 20);
        let agg = Arc::new(
            HashAggExec::new(
                vec![col("s")],
                &[count_star()],
                &schema,
                HashAggMode::Single,
                output.clone(),
                partitions,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool)),
        );
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let coord = spill::AggSpillCoordinator::new(agg.clone(), disk, 64, Some(&pool), 4);
        let mut expected = std::collections::BTreeMap::new();
        let mut states = Vec::new();
        for d in 0..4 {
            let keys = (d * 1024..d * 1024 + 2048)
                .map(|i| {
                    let key = format!("out-of-line key {i}");
                    *expected.entry(key.clone()).or_insert(0i64) += 1;
                    ScalarValue::Utf8(key)
                })
                .collect::<Vec<_>>();
            let mut state = agg.new_driver_state();
            let mut charge = MemoryReservation::new(Some(pool.clone()), "HashAggDriver");
            agg.ingest_batch_impl(
                &mut state,
                &scalar_batch(schema.clone(), &[&keys]),
                false,
                false,
                false,
                Some(&mut charge),
            )
            .unwrap();
            if partitions > 1 {
                state.promote_if_needed(partitions, 0);
            }
            let (private, slabs) = state.memory_breakdown();
            charge.resize_state(private, slabs).unwrap();
            states.push((state, charge));
        }
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "other query");
        competitor.try_grow(pool.available_bytes()).unwrap();
        assert!(coord.handles_finalization(&states));
        let stream = coord
            .finalize(states, None, Some(pool.clone()), None, None)
            .unwrap();
        assert!(coord.has_spilled());
        stream
            .visit_batches(Some(&pool), |batch| {
                for i in 0..batch.num_rows {
                    let ScalarValue::Utf8(s) = batch.column(0).get_scalar(i) else {
                        unreachable!()
                    };
                    assert_eq!(
                        batch.column(1).get_scalar(i),
                        ScalarValue::Int64(expected.remove(&s).unwrap())
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(expected.is_empty());
        drop(stream);
        drop(competitor);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn sparse_hits_can_use_row_scratch_when_slot_credit_would_fill_the_pool() {
    use goose_exec::memory_pool::MemoryReservation;
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let keys = (-44..0).map(ScalarValue::Int32).collect::<Vec<_>>();
    let batch = scalar_batch(schema.clone(), &[&keys]);
    let mut state = agg.new_driver_state();
    let mut driver = MemoryReservation::new(Some(pool.clone()), "driver");
    agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
        .unwrap();
    let (bytes, slabs) = state.memory_breakdown();
    driver.resize_state(bytes, slabs).unwrap();
    // The 512-byte replacement would consume all remaining space. Only
    // existing groups are selected and their 22 row indices fit comfortably.
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(pool.available_bytes() - 512).unwrap();
    // A million physical dictionary indices point to the same 44 keys. Only the
    // first 22 indices are active. Exact admission must not expand that backing.
    let physical = 1 << 20;
    let labels = Arc::new(batch.column(0).to_flat());
    let dict = Vector::Dictionary(goose_vector::DictionaryVector {
        indices: (0..physical)
            .map(|i| (i % 44) as u32)
            .collect::<Vec<_>>()
            .into(),
        values: labels,
        nulls: None,
    });
    let selected = (0..physical).map(|r| r < 22).collect::<Vec<_>>();
    let selection = goose_vector::SelectivityVector::from_bitmap(Bitmap::from_bools(&selected));
    let flat = Vector::Flat(goose_vector::FlatVector::Int32 {
        values: vec![-44; physical].into(),
        nulls: None,
    });
    for column in [flat, dict] {
        let hits = RowVector::new(schema.clone(), vec![column])
            .unwrap()
            .with_selection(selection.clone());
        agg.ingest_driver_batch(&mut state, &hits, Some(&mut driver))
            .unwrap();
    }

    // Distinct misses need temporary row references. A denied reservation must
    // leave all counts untouched, including a hit at the start of the batch.
    competitor.try_grow(pool.available_bytes() - 64).unwrap();
    let values = (0..22)
        .map(|i| ScalarValue::Int32(if i == 0 { -1 } else { i }))
        .collect::<Vec<_>>();
    let misses = scalar_batch(schema, &[&values]);
    let err = agg
        .ingest_driver_batch(&mut state, &misses, Some(&mut driver))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(
        err.message.contains("HashAggAdmissionMisses"),
        "{}",
        err.message
    );
    assert_eq!(pool.available_bytes(), 64);
    drop(competitor);
    agg.ingest_driver_batch(&mut state, &misses, Some(&mut driver))
        .unwrap();
    let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 65);
    for b in batches {
        for row in 0..b.num_rows {
            let key = b.column(0).get_scalar(row).as_integer().unwrap();
            assert_eq!(
                b.column(1).get_scalar(row),
                ScalarValue::Int64(match key {
                    -44 => 24,
                    -43..=-23 | -1 => 2,
                    _ => 1,
                })
            );
        }
    }
}

#[test]
fn index_budget_exact_miss_probe_matches_static_packed_hashes() {
    use goose_exec::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::UInt8, false),
        Field::new("k1", DataType::UInt16, false),
        Field::new("k2", DataType::Int32, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        schema.field(2).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let k0: Vec<_> = (0..11u8).map(ScalarValue::UInt8).collect();
    let k1: Vec<_> = (0..11u16).map(|i| ScalarValue::UInt16(i * 10)).collect();
    let k2: Vec<_> = (0..11i32).map(|i| ScalarValue::Int32(2000 + i)).collect();
    let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2]);

    for promote in [false, true] {
        let pool = goose_exec::MemoryPool::new(16 << 20);
        let agg = HashAggExec::new(
            vec![col("k0"), col("k1"), col("k2")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            output.clone(),
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let mut driver = MemoryReservation::new(Some(pool.clone()), "driver");
        let mut state = agg.new_driver_state();
        if promote {
            state.promote_if_needed(4, 0);
        }
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        let (private, slabs) = state.memory_breakdown();
        driver.resize_state(private, slabs).unwrap();

        // Exhaust all free pool bytes so speculative slot credit fails and
        // exact miss admission must match every existing static-packed group.
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
        competitor.try_grow(pool.available_bytes()).unwrap();
        assert!(
            index_budget::admit(&mut state, &batch.columns, &batch, Some(&mut driver))
                .unwrap()
                .is_none()
        );
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        drop(competitor);

        let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 11);
        for b in batches {
            for row in 0..b.num_rows {
                assert_eq!(b.column(3).get_scalar(row), ScalarValue::Int64(2));
            }
        }
    }
}

#[test]
fn partitioned_observation_window_gates_radix_and_honors_env_overrides() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let make_batch = |keys: &[i32]| {
        let k0: Vec<_> = keys.iter().map(|&k| ScalarValue::Int32(k)).collect();
        let k1: Vec<_> = keys
            .iter()
            .map(|&k| ScalarValue::Int32(k * 3 + 1))
            .collect();
        let k2: Vec<_> = keys
            .iter()
            .map(|&k| ScalarValue::Int32(k * 7 + 2))
            .collect();
        scalar_batch(schema.clone(), &[&k0, &k1, &k2])
    };

    // 1) Medium-cardinality stream (~10K repeating groups): early 4K window has ~85% uniqueness
    //    (below the 95% fast-exit gate), so it enters Partitioned and waits until 16,384 rows where
    //    u = 10K / 16.384K = 0.610 < 0.75 and locks into Partitioned without staging raw rows.
    let mut agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output.clone(),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 8, None, false);
    let mut state = agg.new_driver_state();
    for b in 0..6 {
        // Introduce ~12% repeats in the first 4K batch (u ≈ 0.88 < 0.95) and cap at 10K groups.
        let keys: Vec<i32> = (0..4_096)
            .map(|i| {
                let raw = b * 4_096 + i;
                if raw % 8 == 0 {
                    (raw / 8) % 500
                } else {
                    raw % 10_000
                }
            })
            .collect();
        agg.ingest_batch(&mut state, &make_batch(&keys)).unwrap();
        assert!(
            !matches!(state, DriverAggState::Radix(_)),
            "medium-NDV stream should stay out of Radix at batch {b}"
        );
        if b == 1 {
            // After 8,192 rows: promoted to Partitioned, decision still pending.
            assert!(matches!(
                state,
                DriverAggState::Row(AdaptiveState::Partitioned {
                    radix_decided: false,
                    ..
                })
            ));
        }
    }
    assert!(matches!(
        state,
        DriverAggState::Row(AdaptiveState::Partitioned {
            radix_decided: true,
            ..
        })
    ));
    let out = agg.finalize_parallel(vec![state], 8, 1024).unwrap();
    assert!(agg.radix_finalize_note().is_none());
    let total_count: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(3).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected count scalar {other:?}"),
        })
        .sum();
    assert_eq!(total_count, 24_576);

    // 2a) Near-unique high-cardinality stream (u = 1.0 >= 0.95): fast-exits straight into Radix
    //     once Local overflows with >= 1,024 rows, without building Partitioned/SavedLocal tables.
    let mut fast_states = Vec::new();
    for d in 0..2 {
        let mut st = agg.new_driver_state();
        for b in 0..3 {
            let base = d * 100_000 + b * 4_096;
            let keys: Vec<i32> = (0..4_096).map(|i| base + i).collect();
            agg.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
            if b >= 1 {
                assert!(
                    matches!(st, DriverAggState::Radix(_)),
                    "100%-unique stream should fast-exit into Radix once past Local (batch {b})"
                );
            }
        }
        fast_states.push(st);
    }
    let out = agg.finalize_parallel(fast_states, 2, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 24_576);
    assert!(
        agg.radix_finalize_note()
            .is_some_and(|n| n.contains("rehashes=") && n.contains("alloc_bytes="))
    );

    // 2b) Moderately-high NDV stream (u ≈ 0.857: below 0.95 fast-exit, above 0.75 radix threshold):
    //     promotes Local -> Partitioned, waits until 16,384 rows, then switches Partitioned ->
    //     Radix while preserving every Partitioned group in SavedLocal.
    let mut states = Vec::new();
    let mut expected_keys = std::collections::HashSet::new();
    for d in 0..2 {
        let mut st = agg.new_driver_state();
        for b in 0..6 {
            let base = d * 100_000 + b * 4_096;
            // Every 7th row (coprime to duplicate_tail stride 16) repeats key 0 => u ≈ 6/7 = 0.857.
            let keys: Vec<i32> = (0..4_096)
                .map(|i| if i % 7 == 0 { d * 100_000 } else { base + i })
                .collect();
            expected_keys.extend(keys.iter().copied());
            agg.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
            if b < 3 {
                assert!(
                    !matches!(st, DriverAggState::Radix(_)),
                    "0.857-unique stream should stay in Partitioned before 16,384 rows (batch {b})"
                );
            } else {
                assert!(
                    matches!(st, DriverAggState::Radix(_)),
                    "0.857-unique stream should enter Radix at >= 16,384 rows (batch {b})"
                );
            }
        }
        states.push(st);
    }
    let out = agg.finalize_parallel(states, 2, 1024).unwrap();
    assert_eq!(
        out.iter().map(|b| b.num_rows).sum::<usize>(),
        expected_keys.len()
    );

    // 3) Sweep overrides via GlobalContext env vars: lower window (8,192 rows) and lower uniqueness
    //    threshold (0.50) switch a 73%-unique stream at 8,192 rows (which stays Partitioned under
    //    the default 0.75 threshold).
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "8192")
        .env("GOOSE_HASH_AGG_RADIX_MIN_UNIQUE", "0.50")
        .build();
    let _guard = host.enter();
    let mut tuned = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    tuned.enable_shared_partitions(&schema, 8, None, false);
    let mut st = tuned.new_driver_state();
    // 8,192 rows with 6,000 distinct keys (~73.2% unique, below default 0.75, above 0.50).
    for b in 0..2 {
        let keys: Vec<i32> = (0..4_096).map(|i| (b * 4_096 + i) % 6_000).collect();
        tuned.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
    }
    assert!(matches!(st, DriverAggState::Radix(_)));
    let out = tuned.finalize_parallel(vec![st], 8, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 6_000);
}

#[test]
fn wide_key_near_unique_stream_fast_exits_directly_from_local_to_radix() {
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("s0", DataType::Utf8, false),
        Field::new("s1", DataType::Utf8, false),
        Field::new("s2", DataType::Utf8, false),
        Field::new("s3", DataType::Utf8, false),
    ]));
    let wide_output = Arc::new(Schema::new(vec![
        Field::new("s0", DataType::Utf8, false),
        Field::new("s1", DataType::Utf8, false),
        Field::new("s2", DataType::Utf8, false),
        Field::new("s3", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let mut agg = HashAggExec::new(
        vec![col("s0"), col("s1"), col("s2"), col("s3")],
        &[count_star()],
        &wide_schema,
        HashAggMode::Single,
        wide_output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&wide_schema, 8, None, false);

    // Wide out-of-line UTF-8 keys overflow Local's 256 KiB L2 budget in a single 1,536-row batch
    // (< 4,096 rows). With u = 1.0 >= 0.95 and rows >= 1,024, the driver must exit directly from
    // Local -> Radix (1 saved table) instead of promoting to 64 Partitioned tables first.
    let n = 1_536usize;
    let make_col = |prefix: &str| -> Vec<ScalarValue> {
        (0..n)
            .map(|i| ScalarValue::Utf8(format!("{prefix}_{i:08}_payload_wide_key_value")))
            .collect()
    };
    let c0 = make_col("cat");
    let c1 = make_col("cls");
    let c2 = make_col("brd");
    let c3 = make_col("prd");
    let batch = scalar_batch(wide_schema, &[&c0, &c1, &c2, &c3]);

    let mut st = agg.new_driver_state();
    agg.ingest_batch(&mut st, &batch).unwrap();
    match &st {
        DriverAggState::Radix(stage) => {
            assert_eq!(
                stage.saved_local_table_count(),
                1,
                "wide-key near-unique stream must fast-exit Local -> Radix directly (1 saved table)"
            );
        }
        other => panic!(
            "expected direct Local -> Radix fast-exit on 1,536-row wide-key batch, got {:?}",
            std::mem::discriminant(other)
        ),
    }
    let out = agg.finalize_parallel(vec![st], 8, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), n);
}

#[test]
fn radix_probe_budget_triggers_early_transition_under_tight_memory_without_oom_or_spill() {
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("n", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
    ]));

    // Tight 8 MiB pool across 4 drivers => radix_probe_budget = 8 MiB / 32 = 256 KiB.
    // Use u = 7/8 = 0.875 (below the 0.95 fast-exit gate, above the 0.75 radix threshold) so
    // ONLY radix_probe_budget can trigger the early transition before 16,384 rows, without OOM
    // or premature disk spill.
    let pool = MemoryPool::new(8 << 20);
    let mut agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star(), goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output.clone(),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.enable_shared_partitions(&schema, 4, Some(pool.limit_bytes()), true);

    let dir = std::env::temp_dir().join(format!("goose_radix_budget_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let scratch: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.clone()));
    let spill =
        spill::AggSpillCoordinator::new(Arc::new(agg.clone()), scratch, 1024, Some(&pool), 4);

    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    let mut state = agg.new_driver_state();
    let mut transitioned_at_rows = None;
    let total_rows = 16_384i32;
    let batch_rows = 2_048i32;
    for start in (0..total_rows).step_by(batch_rows as usize) {
        let key_at = |k: i32| if k % 8 == 0 { 0 } else { k };
        let k0: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k)))
            .collect();
        let k1: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k) * 5))
            .collect();
        let k2: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k) * 11))
            .collect();
        let vals: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int64(i64::from(k)))
            .collect();
        let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2, &vals]);
        let ingest = agg
            .try_ingest_batch(&mut state, &batch, false, true, true, Some(&mut retained))
            .unwrap();
        assert!(
            matches!(ingest, exec::Ingest::Applied),
            "tight-memory high-NDV ingest must not OOM or deny admission at row {start}"
        );
        if transitioned_at_rows.is_none() && matches!(state, DriverAggState::Radix(_)) {
            transitioned_at_rows = Some((start + batch_rows) as usize);
        }
    }
    assert!(
        transitioned_at_rows.is_some_and(|rows| rows < exec::DEFAULT_MIN_RADIX_DECISION_ROWS),
        "expected early Radix transition before 16,384 rows under tight memory, got {transitioned_at_rows:?}"
    );
    state.finish_ingest(&mut retained).unwrap();
    assert!(!spill.has_spilled(), "should not spill during observation");
    let out = agg
        .finish_groups(vec![state], 4, 1024, None, Some(&pool), Some(&spill))
        .unwrap();
    drop(retained);
    assert!(
        !spill.has_spilled(),
        "should finalize cleanly without spill"
    );
    let expected_groups = (total_rows as usize - total_rows as usize / 8) + 1;
    assert_eq!(
        out.iter().map(|b| b.num_rows).sum::<usize>(),
        expected_groups
    );
    let sum_total: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(4).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected sum scalar {other:?}"),
        })
        .sum();
    let expected_sum = i64::from(total_rows) * i64::from(total_rows - 1) / 2;
    assert_eq!(sum_total, expected_sum);
    let _ = std::fs::remove_dir_all(&dir);

    // Low-cardinality query under an even tighter pool (2 MiB / 4 drivers => 64 KiB budget)
    // must remain compact in Local rather than splitting into Partitioned or Radix.
    let tight_pool = MemoryPool::new(2 << 20);
    let mut low_agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star(), goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output,
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&tight_pool));
    low_agg.enable_shared_partitions(&schema, 4, Some(tight_pool.limit_bytes()), false);
    let mut low_retained = MemoryReservation::new(Some(tight_pool), "low-ndv-driver");
    let mut low_state = low_agg.new_driver_state();
    for b in 0..8 {
        let k0: Vec<_> = (0..1_024).map(|i| ScalarValue::Int32(i % 200)).collect();
        let k1: Vec<_> = (0..1_024)
            .map(|i| ScalarValue::Int32((i % 200) * 3))
            .collect();
        let k2: Vec<_> = (0..1_024)
            .map(|i| ScalarValue::Int32((i % 200) * 7))
            .collect();
        let vals: Vec<_> = (0..1_024).map(|_| ScalarValue::Int64(1)).collect();
        let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2, &vals]);
        let ingest = low_agg
            .try_ingest_batch(
                &mut low_state,
                &batch,
                false,
                true,
                true,
                Some(&mut low_retained),
            )
            .unwrap();
        assert!(matches!(ingest, exec::Ingest::Applied), "batch {b} failed");
        assert!(
            matches!(low_state, DriverAggState::Row(AdaptiveState::Local { .. })),
            "low-NDV query should remain compact in Local under tight pool (batch {b})"
        );
    }
    let low_out = low_agg.finalize_parallel(vec![low_state], 4, 512).unwrap();
    assert_eq!(low_out.iter().map(|b| b.num_rows).sum::<usize>(), 200);
}

#[test]
fn adaptive_partitioned_fanout_stays_compact_on_small_wide_input() {
    // DS20-shaped wide multi-key aggregation: 2 string columns + 2 integer codes + decimal key,
    // ~4,096 distinct groups per driver across 16 drivers. With num_partitions = 64, progressive
    // partitioning must keep each driver at 8 partitions (128 tables total instead of 1,024)
    // rather than eagerly allocating 64 tables per driver.
    let schema = Arc::new(Schema::new(vec![
        Field::new("item_id", DataType::Utf8, false),
        Field::new("item_desc", DataType::Utf8, false),
        Field::new("cat", DataType::Int32, false),
        Field::new("cls", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("item_id", DataType::Utf8, false),
        Field::new("item_desc", DataType::Utf8, false),
        Field::new("cat", DataType::Int32, false),
        Field::new("cls", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]));
    let group_exprs = vec![
        col("item_id"),
        col("item_desc"),
        col("cat"),
        col("cls"),
        col("price"),
    ];
    let aggr_exprs = [goose_ir::sum(col("v"))];

    let mut agg = HashAggExec::new(
        group_exprs.clone(),
        &aggr_exprs,
        &schema,
        HashAggMode::Single,
        output.clone(),
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 16, None, false);

    // 4,000 unique wide items; each 4,000-row batch repeats keys ~2x (u = 0.50 < 0.75)
    // so the radix gate properly keeps this stream in Partitioned across 6 batches (24,000 rows).
    let num_items = 4_000usize;
    let desc_pad = "x".repeat(110);
    let make_batch = |half: usize| {
        let base = half * 2_000;
        let ids: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Utf8(format!("ITEM_{:011}", base + (r % 2_000))))
            .collect();
        let descs: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Utf8(format!("desc_{:06}_{desc_pad}", base + (r % 2_000))))
            .collect();
        let cats: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int32(((base + (r % 2_000)) % 3) as i32))
            .collect();
        let clss: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int32(((base + (r % 2_000)) % 48) as i32))
            .collect();
        let prices: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int64(100 + (base + (r % 2_000)) as i64))
            .collect();
        let vals: Vec<ScalarValue> = vec![ScalarValue::Int64(7); 4_000];
        scalar_batch(
            schema.clone(),
            &[&ids, &descs, &cats, &clss, &prices, &vals],
        )
    };
    let batch0 = make_batch(0);
    let batch1 = make_batch(1);

    let mut states = Vec::with_capacity(4);
    for _ in 0..4 {
        let mut st = agg.new_driver_state();
        for _ in 0..3 {
            agg.ingest_batch(&mut st, &batch0).unwrap();
            agg.ingest_batch(&mut st, &batch1).unwrap();
        }
        match &st {
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                assert_eq!(
                    partitions.len(),
                    8,
                    "small wide Partitioned driver should stay at 8 partitions, not 64"
                );
            }
            _ => panic!("expected Row::Partitioned"),
        }
        states.push(st);
    }
    let adaptive_mem: usize = states.iter().map(DriverAggState::approx_memory_bytes).sum();

    // Compare against forcing all 64 partitions up front on the identical input.
    let mut forced_states = Vec::with_capacity(4);
    for _ in 0..4 {
        let mut st = agg.new_driver_state();
        st.force_promote(64);
        st.mark_radix_decided();
        for _ in 0..3 {
            agg.ingest_batch(&mut st, &batch0).unwrap();
            agg.ingest_batch(&mut st, &batch1).unwrap();
        }
        forced_states.push(st);
    }
    let forced_64_mem: usize = forced_states
        .iter()
        .map(DriverAggState::approx_memory_bytes)
        .sum();
    assert!(
        adaptive_mem < forced_64_mem,
        "adaptive 8-partition state ({adaptive_mem} B) must use less memory than eager 64-partition state ({forced_64_mem} B)"
    );

    let out = agg.finalize_parallel(states, 4, 1024).unwrap();
    let total_groups: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_groups, num_items);
    let total_sum: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(5).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected sum {other:?}"),
        })
        .sum();
    assert_eq!(total_sum, (4 * 6 * 4_000 * 7) as i64);
}

#[test]
fn adaptive_partitioned_fanout_merges_mixed_levels_with_nulls_across_all_key_stores() {
    // Exercise Local + Partitioned(8) + Partitioned(16) + Partitioned(64) mixed across drivers
    // with NULL keys (partition 0) on I64, Utf8, and Row key stores.
    let n = 300i64;
    let expected_sum: i64 = (0..n).map(|i| i + 1).sum::<i64>() * 4;

    // 1. I64 key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
            Field::new("cd", DataType::Int64, false),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[goose_ir::sum(col("v")), goose_ir::count_distinct(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let ks: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i)
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&ks, &vs]);

        let mut s0 = agg.new_driver_state(); // stays Local
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        // Four drivers repeat the same values. The sum sees each copy, while
        // the bulk DISTINCT transfer must deduplicate within the mapped group.
        let mut expected = HashMap::<_, (i64, i64)>::new();
        for (key, value) in ks.into_iter().zip(1..=n) {
            let (sum, distinct) = expected.entry(key).or_default();
            *sum += 4 * value;
            *distinct += 1;
        }
        for b in out {
            for r in 0..b.num_rows {
                let (sum, distinct) = expected.remove(&b.column(0).get_scalar(r)).unwrap();
                assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(sum));
                assert_eq!(b.column(2).get_scalar(r), ScalarValue::Int64(distinct));
            }
        }
        assert!(expected.is_empty());
    }

    // 2. Utf8 key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[goose_ir::sum(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let ks: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("long_key_prefix_for_utf8_{i:06}"))
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&ks, &vs]);

        let mut s0 = agg.new_driver_state();
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        let groups: usize = out.iter().map(|b| b.num_rows).sum();
        let expected_groups = (0..n).filter(|i| i % 25 != 0).count() + 1;
        assert_eq!(groups, expected_groups);
        let sum: i64 = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.column(1).get_scalar(r)))
            .map(|s| match s {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected utf8 sum {other:?}"),
            })
            .sum();
        assert_eq!(sum, expected_sum);
    }

    // 3. Row (multi-column) key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Utf8, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Utf8, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let agg = HashAggExec::new(
            vec![col("k0"), col("k1")],
            &[goose_ir::sum(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let k0s: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i)
                }
            })
            .collect();
        let k1s: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("row_key_payload_{i:06}"))
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&k0s, &k1s, &vs]);

        let mut s0 = agg.new_driver_state();
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        let groups: usize = out.iter().map(|b| b.num_rows).sum();
        let expected_groups = (0..n).filter(|i| i % 25 != 0).count() + 1;
        assert_eq!(groups, expected_groups);
        let sum: i64 = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.column(2).get_scalar(r)))
            .map(|s| match s {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected row sum {other:?}"),
            })
            .sum();
        assert_eq!(sum, expected_sum);
    }
}

#[test]
fn adaptive_partitioned_fanout_expands_progressively_to_full_partitions() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();

    // Feed 70,000 unique keys in 2,000-row batches and observe 8 -> 16 -> 64 expansion.
    let mut saw_8 = false;
    let mut saw_16 = false;
    let mut saw_64 = false;
    let total_keys = 70_000i64;
    for base in (0..total_keys).step_by(2_000) {
        let ks: Vec<_> = (base..base + 2_000).map(ScalarValue::Int64).collect();
        let vs: Vec<_> = vec![ScalarValue::Int64(1); 2_000];
        let batch = scalar_batch(schema.clone(), &[&ks, &vs]);
        agg.ingest_batch(&mut state, &batch).unwrap();
        if let DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) = &state {
            match partitions.len() {
                8 => saw_8 = true,
                16 => saw_16 = true,
                64 => saw_64 = true,
                other => panic!("unexpected partition count {other}"),
            }
        }
    }
    assert!(saw_8, "must initially promote to 8 partitions");
    assert!(saw_16, "must expand to 16 partitions at >= 16,384 groups");
    assert!(saw_64, "must expand to 64 partitions at >= 65,536 groups");

    let out = agg.finalize_parallel(vec![state], 4, 4096).unwrap();
    let groups: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(groups, total_keys as usize);
}

#[test]
fn adaptive_partitioned_fanout_keeps_full_partitions_for_distinct_agg() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cd", DataType::Int64, false),
    ]));
    let count_distinct = Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![col("v")],
        data_type: DataType::Int64,
        distinct: true,
        filter: None,
        order_by: vec![],
        ignore_nulls: false,
        limit: None,
    };
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_distinct],
        &schema,
        HashAggMode::Single,
        output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert_eq!(agg.initial_partition_count(), 64);

    let mut state = agg.new_driver_state();
    // Feed enough groups to trigger Local -> Partitioned promotion and verify it jumps
    // straight to 64 partitions rather than shrinking to 8/16.
    let num_groups = 4_000i64;
    let ks: Vec<_> = (0..num_groups * 2)
        .map(|i| ScalarValue::Int64(i % num_groups))
        .collect();
    let vs: Vec<_> = (0..num_groups * 2)
        .map(|i| ScalarValue::Int64(i / num_groups))
        .collect();
    let batch = scalar_batch(schema, &[&ks, &vs]);
    agg.ingest_batch(&mut state, &batch).unwrap();

    match &state {
        DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => {
            assert_eq!(partitions.len(), 64);
        }
        _ => panic!("expected Partitioned state with full 64 partitions"),
    }

    let out = agg.finalize_parallel(vec![state], 4, 4096).unwrap();
    let mut rows = 0usize;
    for b in out {
        rows += b.num_rows;
        for r in 0..b.num_rows {
            assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(2));
        }
    }
    assert_eq!(rows, num_groups as usize);
}

#[test]
fn released_probe_scratch_invalidates_the_dictionary_group_cache() {
    use goose_exec::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let words = ["a", "b", "c", "d"].map(|w| ScalarValue::Utf8(w.into()));
    let values = Arc::new(scalar_batch(schema.clone(), &[&words]).column(0).to_flat());
    let batch = |indices: [u32; 8]| {
        let keys = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: indices.to_vec().into(),
            values: Arc::clone(&values),
            nulls: None,
        });
        RowVector::new(schema.clone(), vec![keys]).unwrap()
    };
    let mut state = agg.new_driver_state();
    let mut driver = MemoryReservation::new(None, "driver");
    agg.ingest_driver_batch(&mut state, &batch([0, 1, 2, 3, 0, 1, 2, 3]), None)
        .unwrap();
    state.finish_ingest(&mut driver).unwrap();
    // The same dictionary arrives again after the cached code-to-group map was freed.
    agg.ingest_driver_batch(&mut state, &batch([3, 2, 1, 0, 3, 2, 1, 0]), None)
        .unwrap();
    let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
    let mut counts = HashMap::new();
    for b in &batches {
        for row in 0..b.num_rows {
            counts.insert(b.column(0).get_scalar(row), b.column(1).get_scalar(row));
        }
    }
    assert_eq!(counts.len(), 4, "{counts:?}");
    assert!(
        counts.values().all(|n| *n == ScalarValue::Int64(4)),
        "{counts:?}"
    );
}

#[test]
fn default_groups_ignore_rows_outside_the_selection() {
    use goose_exec::test_utils::spill_buffer::BatchStream;
    use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
    let input = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("set_id", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        input.field(0).clone(),
        input.field(1).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k"), col("set_id")],
        &[count_star()],
        &input,
        HashAggMode::Single,
        output.clone(),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    // The first row equals the grand-total key but a filter deselected it.
    let batch = scalar_batch(
        output,
        &[
            &[ScalarValue::Null(DataType::Int64), ScalarValue::Int64(3)],
            &[ScalarValue::Int64(1), ScalarValue::Int64(0)],
            &[ScalarValue::Int64(5), ScalarValue::Int64(2)],
        ],
    )
    .with_selection(goose_vector::SelectivityVector::from_bitmap(
        Bitmap::from_bools(&[false, true]),
    ));
    let defaults = [vec![
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(1),
    ]];
    let mut out = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "defaults");
    agg.append_missing_groups(
        BatchStream::from_references(vec![batch]),
        &mut out,
        &defaults,
        &[],
        None,
        None,
    )
    .unwrap();
    let stream = out.finish().unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.compact();
        rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
    }
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Int64(0),
                ScalarValue::Int64(2)
            ],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(1),
                ScalarValue::Int64(0)
            ],
        ]
    );
}

#[test]
fn raw_radix_narrow_decimal_flat_dict_constant_and_prepared_args_parity() {
    use goose_vector::AlignedBuffer;
    use goose_vector::DictionaryVector;

    // Schema matches `.goose` NarrowDecimal scan: `qty` is logically `Decimal(15, 2)` while
    // physical input vectors carry unscaled `Int64` mantissas across Flat, Dictionary, Constant,
    // and Constant-Null batches; `v` exercises a compiled fallible argument in `PreparedArguments`.
    let schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("qty", DataType::Decimal(15, 2), true),
        Field::new("v", DataType::Int64, false),
    ]));
    let x = goose_ir::binary(
        goose_ir::col_typed(None, "v", DataType::Int64),
        goose_ir::BinaryOp::Mul,
        goose_ir::lit(3_i64),
    );
    let y = goose_ir::binary(
        goose_ir::col_typed(None, "v", DataType::Int64),
        goose_ir::BinaryOp::Mul,
        goose_ir::lit(7_i64),
    );
    let shared_int_expr = x.clone().add(y).sub(x).add(goose_ir::lit(1_i64));
    let aggr_exprs = [
        goose_ir::sum(col("qty")),
        goose_ir::avg(col("qty")),
        goose_ir::min(col("qty")),
        goose_ir::max(col("qty")),
        goose_ir::count(col("qty")),
        goose_ir::sum(shared_int_expr),
    ];
    let output = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("s_qty", DataType::Decimal(38, 2), true),
        Field::new("a_qty", DataType::Float64, true),
        Field::new("min_qty", DataType::Decimal(15, 2), true),
        Field::new("max_qty", DataType::Decimal(15, 2), true),
        Field::new("c_qty", DataType::Int64, false),
        Field::new("s_int", DataType::Int64, true),
    ]));

    let mut narrow_batches = Vec::new();
    let mut wide_batches = Vec::new();
    let batch_rows = 2_048usize;
    // 16 batches * 2,048 = 32,768 nearly-unique (pk, sk) groups so the driver deterministically
    // transitions from `Local` into `DriverAggState::Radix`.
    for b in 0..16usize {
        let pk: Vec<i64> = (0..batch_rows)
            .map(|i| ((b * batch_rows + i) % 28_000) as i64)
            .collect();
        let sk: Vec<i64> = (0..batch_rows)
            .map(|i| (((b * batch_rows + i) * 7) % 9_973) as i64)
            .collect();
        let v_col: Vec<i64> = (0..batch_rows).map(|i| ((i + b) % 19) as i64 - 5).collect();

        let pk_vec = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&pk),
            nulls: None,
        });
        let sk_vec = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&sk),
            nulls: None,
        });
        let v_vec = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&v_col),
            nulls: None,
        });

        let (narrow_qty, wide_qty): (Vector, Vector) = match b % 4 {
            // 0: Flat Int64 with nulls and negative unscaled mantissas
            0 => {
                let vals: Vec<i64> = (0..batch_rows)
                    .map(|i| ((i as i64 % 41) - 10) * 25)
                    .collect();
                let valid =
                    Bitmap::from_bools(&(0..batch_rows).map(|i| i % 11 != 0).collect::<Vec<_>>());
                let narrow = Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&vals),
                    nulls: Some(valid.clone()),
                });
                let wide = Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_fn(batch_rows, |i| i128::from(vals[i])),
                    precision: 15,
                    scale: 2,
                    nulls: Some(valid),
                });
                (narrow, wide)
            }
            // 1: Dictionary over Flat Int64
            1 => {
                let dict_vals = [-350_i64, 0, 125, 4_200, 99_999];
                let indices: Vec<u32> = (0..batch_rows)
                    .map(|i| ((i + b) % dict_vals.len()) as u32)
                    .collect();
                let valid =
                    Bitmap::from_bools(&(0..batch_rows).map(|i| i % 13 != 0).collect::<Vec<_>>());
                let narrow = Vector::Dictionary(DictionaryVector {
                    indices: AlignedBuffer::from_slice(&indices),
                    values: Arc::new(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&dict_vals),
                        nulls: None,
                    }),
                    nulls: Some(valid.clone()),
                });
                let wide = Vector::Dictionary(DictionaryVector {
                    indices: AlignedBuffer::from_slice(&indices),
                    values: Arc::new(FlatVector::Decimal128 {
                        values: AlignedBuffer::from_fn(dict_vals.len(), |i| {
                            i128::from(dict_vals[i])
                        }),
                        precision: 15,
                        scale: 2,
                        nulls: None,
                    }),
                    nulls: Some(valid),
                });
                (narrow, wide)
            }
            // 2: Constant non-null Int64 mantissa (150 == 1.50; catches silent 10^2 cast scaling!)
            2 => (
                Vector::new_constant(ScalarValue::Int64(150), batch_rows),
                Vector::new_constant(ScalarValue::Decimal128(150, 15, 2), batch_rows),
            ),
            // 3: Constant Null(Int64)
            _ => (
                Vector::new_constant(ScalarValue::Null(DataType::Int64), batch_rows),
                Vector::new_constant(ScalarValue::Null(DataType::Decimal(15, 2)), batch_rows),
            ),
        };

        narrow_batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![pk_vec.clone(), sk_vec.clone(), narrow_qty, v_vec.clone()],
            )
            .unwrap(),
        );
        wide_batches.push(
            RowVector::new(Arc::clone(&schema), vec![pk_vec, sk_vec, wide_qty, v_vec]).unwrap(),
        );
    }

    let run = |batches: &[RowVector], expect_raw_radix: bool| {
        let mut agg = HashAggExec::new(
            vec![col("pk"), col("sk")],
            &aggr_exprs,
            &schema,
            HashAggMode::Single,
            Arc::clone(&output),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        if expect_raw_radix {
            agg.enable_shared_partitions(&schema, 2, None, false);
        }
        let mut state = agg.new_driver_state();
        let mut saw_raw_radix = false;
        for batch in batches {
            agg.ingest_batch(&mut state, batch).unwrap();
            if matches!(state, DriverAggState::Radix(_)) {
                saw_raw_radix = true;
            }
        }
        if expect_raw_radix {
            assert!(
                saw_raw_radix,
                "high-cardinality composite key must promote into bare DriverAggState::Radix"
            );
        }
        let out = agg.finalize_parallel(vec![state], 2, 1024).unwrap();
        let mut map = std::collections::BTreeMap::new();
        for batch in out {
            for r in 0..batch.num_rows {
                let row = batch.get_row(r);
                let key = (row[0].clone(), row[1].clone());
                assert!(map.insert(key, row).is_none());
            }
        }
        map
    };

    let got_narrow_radix = run(&narrow_batches, true);
    let expected_wide = run(&wide_batches, false);
    assert_eq!(got_narrow_radix, expected_wide);
}

#[test]
fn tight_pool_raw_radix_negative_nullable_i32_duplicates_do_not_oom_on_speculative_reserve() {
    // Regression for speculative raw-row radix pre-sizing under a tight bounded pool
    // (no spill coordinator): negative + nullable `(Int32, Int32)` keys require 128-bit
    // `Words::Large`. Phase 1 sees high-uniqueness keys and transitions to raw Radix, then
    // subsequent staged pieces repeat a bounded key set heavily. Conservative budget
    // admission must decline speculative whole-partition over-reservation so finalize
    // succeeds with exact counts instead of failing with MemoryLimitExceeded.
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("cnt", DataType::Int64, false),
    ]));

    let make_batch = |k1: &[Option<i32>], k2: &[Option<i32>]| {
        let v1 = Vector::from_scalars(
            &DataType::Int32,
            &k1.iter()
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let v2 = Vector::from_scalars(
            &DataType::Int32,
            &k2.iter()
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        RowVector::new(Arc::clone(&schema), vec![v1, v2]).unwrap()
    };

    // Build 2 drivers: first 2 batches of 4,096 unique negative/nullable keys (triggers fast
    // exit into raw Radix with high p1_unique_ratio), followed by 10 batches repeating the
    // exact same 1,024 keys (high total_staged, small true distinct count).
    let mut driver_batches: Vec<Vec<RowVector>> = Vec::new();
    let mut expected: std::collections::BTreeMap<(Option<i32>, Option<i32>), i64> =
        std::collections::BTreeMap::new();
    for d in 0..2i32 {
        let mut batches = Vec::new();
        for b in 0..2i32 {
            let mut k1 = Vec::with_capacity(4_096);
            let mut k2 = Vec::with_capacity(4_096);
            for i in 0..4_096i32 {
                let id = d * 100_000 + b * 4_096 + i;
                let a = if i % 17 == 0 { None } else { Some(-id - 1) };
                let c = if i % 23 == 0 { None } else { Some(id) };
                *expected.entry((a, c)).or_insert(0) += 1;
                k1.push(a);
                k2.push(c);
            }
            batches.push(make_batch(&k1, &k2));
        }
        for _rep in 0..10 {
            let mut k1 = Vec::with_capacity(4_096);
            let mut k2 = Vec::with_capacity(4_096);
            for i in 0..4_096i32 {
                let id = i % 1_024;
                let a = if id % 17 == 0 { None } else { Some(-id - 1) };
                let c = if id % 23 == 0 { None } else { Some(id) };
                *expected.entry((a, c)).or_insert(0) += 1;
                k1.push(a);
                k2.push(c);
            }
            batches.push(make_batch(&k1, &k2));
        }
        driver_batches.push(batches);
    }

    // Tight pool: enough for the staged pieces + ~16K real distinct groups (~3 MiB) but smaller
    // than speculative full_hint for all ~98K raw staged rows (~6+ MiB with Words::Large).
    let pool = goose_exec::MemoryPool::new(6 * 1024 * 1024);
    let mut agg = HashAggExec::new(
        vec![col("k1"), col("k2")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::clone(&output),
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.enable_shared_partitions(&schema, 2, Some(pool.limit_bytes()), false);

    let mut states = Vec::new();
    let mut saw_raw_radix = false;
    for batches in &driver_batches {
        let mut st = agg.new_driver_state();
        for batch in batches {
            agg.ingest_batch(&mut st, batch).unwrap();
            if matches!(st, DriverAggState::Radix(_)) {
                saw_raw_radix = true;
            }
        }
        states.push(st);
    }
    assert!(saw_raw_radix, "expected raw Radix transition");

    let out = agg
        .finalize_parallel(states, 2, 1024)
        .expect("tight pool must not fail due to speculative full-partition reserve");
    let mut got: std::collections::BTreeMap<(Option<i32>, Option<i32>), i64> =
        std::collections::BTreeMap::new();
    for batch in out {
        for r in 0..batch.num_rows {
            let row = batch.get_row(r);
            let a = match &row[0] {
                ScalarValue::Int32(v) => Some(*v),
                ScalarValue::Null(_) => None,
                other => panic!("unexpected k1: {other:?}"),
            };
            let b = match &row[1] {
                ScalarValue::Int32(v) => Some(*v),
                ScalarValue::Null(_) => None,
                other => panic!("unexpected k2: {other:?}"),
            };
            let ScalarValue::Int64(cnt) = row[2] else {
                panic!("unexpected cnt: {:?}", row[2]);
            };
            assert!(got.insert((a, b), cnt).is_none());
        }
    }
    assert_eq!(got, expected);
}

#[test]
fn packed_to_row_store_transition_does_not_rebase_stale_adopted_slab() {
    let key_types = vec![DataType::Utf8, DataType::Int32];
    let mut table = GenericAggTable::new(key_types, Arc::new(vec![]), 16);

    // Pre-adopt `arc_a` into `row_store.var_arena`, matching `pre_adopt_partition_utf8_slabs`.
    let arc_a = Arc::new(vec![goose_vector::StringBuffer::from(
        b"STALE_SLAB_A_001".to_vec(),
    )]);
    let _ = table
        .keys
        .row_store
        .var_arena
        .prepare_shared_input(&arc_a, usize::MAX);
    assert!(
        table
            .keys
            .row_store
            .var_arena
            .prepare_shared_input(&arc_a, usize::MAX)
            .is_some(),
        "expected arc_a to be pre-adopted into row_store.var_arena"
    );

    // Piece 0 carries `arc_a`, but its active strings are all <= 3 bytes so `Packed::batch`
    // succeeds and stores groups into `key_cols` + `packed` while leaving `row_store` empty.
    let short_keys = ["a", "bc", "def"];
    let mut views0 = goose_vector::MutableBuffer::<StringView>::with_capacity(short_keys.len());
    for s in short_keys {
        views0.push(StringView::new_inline(s.as_bytes()));
    }
    let key0_utf8 = Vector::Flat(FlatVector::Utf8 {
        views: views0.freeze(),
        buffers: Arc::clone(&arc_a),
        nulls: None,
        is_ascii: true,
    });
    let key0_i32 =
        Vector::from_scalars(&DataType::Int32, &[1, 2, 3].map(ScalarValue::Int32)).unwrap();
    let vecs0 = [key0_utf8, key0_i32];
    let resolved0: Vec<ResolvedKeyVec<'_>> =
        vecs0.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers0: Vec<_> = resolved0.iter().map(ResolvedKeyVec::as_reader).collect();
    table.keys.prepare_batch_readers(&readers0, usize::MAX);
    let packed0 = packed::Packed::batch(std::slice::from_ref(&table), &readers0, 3, None)
        .expect("short <=3B strings + Int32 must pack");
    let mut hashes0 = vec![0u64; 3];
    for (col_idx, v) in vecs0.iter().enumerate() {
        goose_function::hash_key_column(v, &mut hashes0, col_idx, vecs0.len());
    }
    let mut gids = Vec::new();
    table.probe_batch(Some(&packed0), &readers0, &hashes0, &[], &mut gids);
    assert!(table.keys.packed.is_some());
    assert!(table.keys.row_store.is_empty());

    // Piece 1 carries a distinct `arc_b` with long (> 12B) out-of-line strings whose byte offsets
    // exceed `arc_a`'s length; `Packed::batch` returns None and transitions into `RowTupleStore`.
    let long_keys = [
        "piece1_long_string_payload_alpha_0001",
        "piece1_long_string_payload_beta__0002",
        "piece1_long_string_payload_gamma_0003",
    ];
    let mut slab_b = Vec::new();
    let mut views1 = goose_vector::MutableBuffer::<StringView>::with_capacity(long_keys.len());
    for s in long_keys {
        let off = slab_b.len() as u32;
        slab_b.extend_from_slice(s.as_bytes());
        views1.push(StringView::new_out_of_line(s.as_bytes(), 0, off));
    }
    let arc_b = Arc::new(vec![goose_vector::StringBuffer::from(slab_b)]);
    let key1_utf8 = Vector::Flat(FlatVector::Utf8 {
        views: views1.freeze(),
        buffers: Arc::clone(&arc_b),
        nulls: None,
        is_ascii: true,
    });
    let key1_i32 =
        Vector::from_scalars(&DataType::Int32, &[10, 20, 30].map(ScalarValue::Int32)).unwrap();
    let vecs1 = [key1_utf8, key1_i32];
    let resolved1: Vec<ResolvedKeyVec<'_>> =
        vecs1.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers1: Vec<_> = resolved1.iter().map(ResolvedKeyVec::as_reader).collect();
    table.keys.prepare_batch_readers(&readers1, usize::MAX);
    assert!(
        packed::Packed::batch(std::slice::from_ref(&table), &readers1, 3, None).is_none(),
        "long out-of-line strings must trigger fallback to RowTupleStore"
    );
    let mut hashes1 = vec![0u64; 3];
    for (col_idx, v) in vecs1.iter().enumerate() {
        goose_function::hash_key_column(v, &mut hashes1, col_idx, vecs1.len());
    }
    gids.clear();
    table.probe_batch(None, &readers1, &hashes1, &[], &mut gids);
    assert_eq!(table.num_groups, 6);
    assert_eq!(table.keys.row_store.len(), 6);

    use goose_exec::test_utils::operators::hash_agg::table::GroupKeyStore;
    let backing = table
        .keys
        .emit_slice_direct(table.num_groups)
        .expect("RowTupleStore should emit directly");
    let cols = table
        .keys
        .emit_keys_direct(0, table.num_groups, &backing)
        .unwrap();
    let mut got: Vec<(String, i32)> = Vec::new();
    for r in 0..table.num_groups {
        let ScalarValue::Utf8(s) = cols[0].get_scalar(r) else {
            panic!("unexpected utf8: {:?}", cols[0].get_scalar(r));
        };
        let ScalarValue::Int32(n) = cols[1].get_scalar(r) else {
            panic!("unexpected i32: {:?}", cols[1].get_scalar(r));
        };
        got.push((s, n));
    }
    got.sort();
    let mut expected = vec![
        ("a".to_string(), 1),
        ("bc".to_string(), 2),
        ("def".to_string(), 3),
        ("piece1_long_string_payload_alpha_0001".to_string(), 10),
        ("piece1_long_string_payload_beta__0002".to_string(), 20),
        ("piece1_long_string_payload_gamma_0003".to_string(), 30),
    ];
    expected.sort();
    assert_eq!(got, expected);
}

#[test]
fn string_arena_tracks_slice_ptr_without_per_row_upgrade_and_adopts_at_threshold() {
    use goose_exec::test_utils::operators::hash_agg::table::StringArena;
    use goose_exec::test_utils::operators::hash_agg::table::store_str_view_with_base_paged;
    use goose_exec::test_utils::operators::hash_agg::table::stored_view_bytes;

    let mut slab = Vec::new();
    let mut views = Vec::new();
    for i in 0..40_000usize {
        let s = format!("high_ndv_shared_slab_string_entry_{i:06}_payload");
        let off = slab.len() as u32;
        slab.extend_from_slice(s.as_bytes());
        views.push((StringView::new_out_of_line(s.as_bytes(), 0, off), s));
    }
    slab.shrink_to_fit();
    let slab_bytes = slab.len();
    let input_bufs = Arc::new(vec![goose_vector::StringBuffer::from(slab)]);

    let mut arena = StringArena::default();
    assert!(
        arena
            .prepare_shared_input(&input_bufs, 8 * 1024 * 1024)
            .is_none(),
        "bounded headroom should defer adoption until density threshold"
    );
    let mut stored = Vec::with_capacity(views.len());
    for (v, _) in &views {
        stored.push(store_str_view_with_base_paged(
            *v,
            input_bufs.as_slice(),
            None,
            &mut arena,
            64 * 1024,
        ));
    }
    assert!(
        !arena.adopted_inputs.is_empty(),
        "slab ({slab_bytes} B) must be adopted once copied bytes reach density threshold"
    );
    for (sv, (_, expected)) in stored.iter().zip(&views) {
        assert_eq!(stored_view_bytes(sv, &arena), expected.as_bytes());
    }
}
