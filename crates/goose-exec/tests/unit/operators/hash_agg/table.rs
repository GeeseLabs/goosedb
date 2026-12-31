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

mod large_slab_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::operators::hash_agg::table::*;
    use goose_vector::StringBuffer;
    use goose_vector::StringView;

    #[test]
    fn bounded_utf8_probe_scales_with_available_bytes_per_driver() {
        use goose_exec::HashAggMode;
        use goose_exec::MemoryPool;
        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::StringViewBuilder;
        use goose_vector::Vector;

        let _host = goose_ir::GlobalContext::isolated().build().enter();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
        let input: Vec<_> = (0..64)
            .map(|batch| {
                let mut keys = StringViewBuilder::with_capacity_and_bytes(32, 128 * 1024);
                for i in 0..16 {
                    let key = format!("{:04096}", 16 * batch + i);
                    keys.append_str(&key);
                    keys.append_str(&key);
                }
                RowVector::new(schema.clone(), vec![Vector::Flat(keys.finish())]).unwrap()
            })
            .collect();
        let run = |limit, drivers| {
            let pool = MemoryPool::new(limit);
            let agg = HashAggMode::Single
                .utf8_aggregation(&schema, pool.clone(), drivers, 1)
                .unwrap();
            let (rows, pages) = agg.replay_utf8(&input).unwrap();
            assert_eq!(pool.reserved_bytes(), 0);
            assert_eq!(rows[0].num_rows, 1024);
            (rows, pages[0])
        };
        let (expected, reference) = run(usize::MAX, 512);
        assert_eq!(reference, 8);
        for (mib, expected_pages) in [
            (128, 64),
            (256, 64),
            (512, 33),
            (1024, 18),
            (2048, 11),
            (4096, 8),
            (8192, 8),
        ] {
            let (rows, pages) = run(mib << 20, 512);
            assert_eq!(rows, expected);
            assert_eq!(pages, expected_pages);
        }
        assert_eq!(run(128 << 20, 1).1, reference);
        // Non-radix multi-driver aggregations (e.g. filtered COUNT) must still share
        // the bounded-pool arena budget across all active drivers.
        let filtered_count = goose_ir::Expr::Aggregate {
            func: goose_ir::AggFunc::Count,
            args: vec![],
            distinct: false,
            filter: Some(Box::new(goose_ir::lit(true))),
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let non_radix_pool = MemoryPool::new(128 << 20);
        let mut non_radix_exec = goose_exec::test_utils::operators::hash_agg::HashAggExec::new(
            vec![goose_ir::col("k")],
            &[filtered_count],
            &schema,
            HashAggMode::Single,
            out_schema,
            1,
            goose_exec::OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&non_radix_pool));
        non_radix_exec.enable_shared_partitions(&schema, 512, Some(128 << 20), false);
        let mut state = non_radix_exec.new_driver_state();
        let mut budget = goose_exec::MemoryReservation::new(Some(non_radix_pool.clone()), "test");
        for batch in &input {
            non_radix_exec
                .ingest_batch_impl(&mut state, batch, false, false, false, Some(&mut budget))
                .unwrap();
            state.charge_to(&mut budget).unwrap();
        }
        let goose_exec::test_utils::operators::hash_agg::DriverAggState::Utf8(
            goose_exec::test_utils::operators::hash_agg::AdaptiveState::Local { table, .. },
        ) = &state
        else {
            panic!("expected local Utf8 table");
        };
        assert_eq!(
            table.keys.arena.owned_pages() + u32::from(!table.keys.arena.tail.is_empty()),
            64
        );
        drop((state, budget));
        assert_eq!(non_radix_pool.reserved_bytes(), 0);

        let tiny = MemoryPool::new(1024);
        let agg = HashAggMode::Single
            .utf8_aggregation(&schema, tiny.clone(), 1, 1)
            .unwrap();
        assert_eq!(
            agg.replay_utf8(&input).unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(tiny.reserved_bytes(), 0);
    }

    #[test]
    fn tuple_arena_rollover_is_atomic_and_releases_capacity() {
        use goose_exec::MemoryPool;

        let pool = MemoryPool::new(1024);
        let mut arena = arena::TupleArena::<StringBuffer>::with_pool(Some(pool.clone()));
        for _ in 0..2 {
            let mut views = Vec::new();
            for len in [0, 12, 13, 19, 13, 33, 14] {
                let bytes = vec![len; len as usize];
                let view = arena.push_view(&bytes, 32).unwrap();
                assert_eq!(view.is_inline(), len <= 12);
                views.push((view, bytes));
                assert_eq!(
                    pool.reserved_bytes(),
                    arena.allocated_bytes(&mut Default::default())
                );
            }
            assert_eq!(arena.owned_pages(), 3);
            let held = pool.reserved_bytes();
            let err = arena.push_view(&[1; 1024], 32).unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
            assert_eq!(pool.reserved_bytes(), held);
            assert_eq!(arena.owned_pages(), 3);
            for (view, bytes) in &views {
                assert_eq!(arena.view_bytes(view), bytes);
            }
            let pages = arena.finish();
            assert_eq!(pool.reserved_bytes(), 0);
            for (view, bytes) in &views {
                assert_eq!(view.as_bytes(&pages), bytes);
            }
        }
        arena.push_bytes(&[1; 32], 32).unwrap();
        arena.clear();
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn tuple_arena_raw_handles_survive_sealing_and_failed_growth() {
        use goose_exec::MemoryPool;

        let pool = MemoryPool::new(512);
        let mut arena = arena::TupleArena::<Vec<u8>>::with_pool(Some(pool.clone()));
        let mut handles = Vec::new();
        for len in [0, 1, 15, 16, 17, 0, 7] {
            let bytes = vec![len; len as usize];
            handles.push((arena.push_bytes(&bytes, 16).unwrap(), bytes));
            if len == 0 {
                arena.seal();
            }
        }
        let pages = arena.finish();
        for ((page, offset, len), bytes) in handles {
            assert_eq!(
                &pages[page as usize][offset as usize..(offset + len) as usize],
                &bytes
            );
        }
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(arena.push_bytes(&[0; 513], 16).is_err());
        assert!(arena.finish().is_empty());
        arena.push_bytes(&[0; 16], 16).unwrap();
        drop(arena);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn only_copied_pages_drive_growth_and_finish_trims_slack() {
        let mut arena = StringArena::default();
        let input = Arc::new(vec![StringBuffer::Owned(Arc::new(vec![1; 64])); 8]);
        assert_eq!(arena.prepare_shared_input(&input, usize::MAX), None);
        assert_eq!(arena.prepare_shared_input(&input, usize::MAX), Some(0));
        arena.seal();
        for (sealed, kib) in [64, 128, 256, 512, 1024, 1024].into_iter().enumerate() {
            let page = kib * 1024;
            assert_eq!(arena.owned_pages() as usize, sealed);
            assert_eq!(arena.target_page_bytes(usize::MAX, 512), page);
            for fanout in [0usize, 1, 512] {
                for cap in [64, 128, 256, 512, 1024] {
                    let threshold = cap * 1024 * fanout.max(1);
                    assert_eq!(
                        arena.target_page_bytes(threshold, fanout),
                        page.min(cap * 1024)
                    );
                    assert_eq!(
                        arena.target_page_bytes(threshold - 1, fanout),
                        page.min((cap / 2).max(64) * 1024)
                    );
                }
            }
            store_str_bytes_paged(&[2; 64], &mut arena, page);
            if sealed < 2 {
                assert!(arena.tail.capacity() < MIN_UTF8_PAGE_BYTES);
            } else {
                assert_eq!(arena.tail.capacity(), page);
            }
            if sealed < 5 {
                arena.seal();
            }
        }
        let output = arena.finish();
        let StringBuffer::Owned(last) = output.last().unwrap() else {
            panic!()
        };
        assert_eq!(last.capacity(), last.len());
        assert_eq!(last.as_slice(), &[2; 64]);
        assert_eq!(arena.owned_pages(), 0);
        assert_eq!(arena.target_page_bytes(0, usize::MAX), MIN_UTF8_PAGE_BYTES);
    }

    #[test]
    fn substantial_first_batch_reuses_a_large_slab_after_observed_inserts() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES * 2;
        let bytes = Arc::new(vec![b'a'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 4], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        let next = StringView::new_out_of_line(&bytes[size / 4..], 0, (size / 4) as u32);
        let reused = store_str_view_with_base(next, &input, None, &mut arena);
        assert_ne!(stored_view_bytes(&copied, &arena).as_ptr(), bytes.as_ptr());
        assert_eq!(
            stored_view_bytes(&reused, &arena).as_ptr(),
            bytes[size / 4..].as_ptr()
        );

        let mut copied = StringArena::default();
        let text = vec![b'b'; 600 * 1024];
        let a = store_str_bytes(&text, &mut copied);
        let b = store_str_bytes(&text, &mut copied);
        assert_ne!(a.out_of_line_loc().0, b.out_of_line_loc().0);
        assert_eq!(
            stored_view_bytes(&a, &copied),
            stored_view_bytes(&b, &copied)
        );
    }

    #[test]
    fn large_recurring_slab_adoption_requires_live_keys_and_headroom() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES + 4096;
        let bytes = Arc::new(vec![b'x'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 2], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        assert!(arena.prepare_shared_input(&input, size - 1).is_none());
        let base = arena.prepare_shared_input(&input, size).unwrap();
        let last = StringView::new_out_of_line(&bytes[size / 2..], 0, (size / 2) as u32);
        let retained = store_str_view_with_base(last, &input, Some(base), &mut arena);
        assert_eq!(stored_view_bytes(&copied, &arena), &bytes[..size / 2]);
        assert_eq!(
            stored_view_bytes(&retained, &arena).as_ptr(),
            bytes[size / 2..].as_ptr()
        );
        let unrelated = Arc::new(vec![StringBuffer::Owned(Arc::new(vec![0; size]))]);
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
    }
}

mod group_id_tests {
    use goose_exec::test_utils::operators::hash_agg::table::*;

    #[test]
    fn group_capacity_rejects_the_empty_slot_sentinel_before_insertion() {
        assert!(check_group_capacity(MAX_GROUPS - 1, 1).is_ok());
        let error = check_group_capacity(MAX_GROUPS - 1, 2).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::QuotaExceeded);
        assert!(check_group_capacity(MAX_GROUPS, 1).is_err());
        assert!(check_group_capacity(usize::MAX, usize::MAX).is_err());

        let mut groups = MAX_GROUPS - 1;
        assert_eq!(next_group_id(&mut groups), u32::MAX - 1);
        assert_eq!(groups, MAX_GROUPS);
        let mut full = MAX_GROUPS;
        let insert = std::panic::catch_unwind(move || next_group_id(&mut full));
        assert!(insert.is_err(), "group u32::MAX must never be assigned");
    }
}

mod slot_hash_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::operators::hash_agg::table::*;
    use goose_ir::DataType;
    use goose_vector::StringView;

    /// Mean distance from each group's home slot to the slot holding it.
    fn mean_probe_length<K: GroupKeyStore>(
        table: &AggHashTable<K>,
        hash: impl Fn(usize) -> u64,
    ) -> f64 {
        let mask = table.slots.len() - 1;
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        let mut total = 0;
        for (slot, &entry) in table.slots.iter().enumerate() {
            if entry != u32::MAX {
                let home =
                    AggHashTable::<K>::slot_key(hash((entry & ids) as usize)) as usize & mask;
                total += slot.wrapping_sub(home) & mask;
            }
        }
        total as f64 / table.num_groups as f64
    }

    #[test]
    fn colliding_strings_keep_group_ids_at_slot_growth_boundaries() {
        // Wrap the probe chain at every capacity and turn tag bits into ID bits on growth.
        let hash = (0..4096)
            .find(|&h| {
                let key = Utf8AggTable::slot_key(h);
                key & 63 == 63 && (key >> 32) & 48 == 48
            })
            .unwrap();
        let mut table = Utf8AggTable::new(Arc::new(vec![]), 16);
        assert_eq!(table.find_or_insert_null(), 0);
        for (slots, limit) in [(16, 11), (32, 22), (64, 44)] {
            for _ in 0..2 {
                for gid in 1..=limit {
                    let key = StringView::new_inline(format!("k{gid}").as_bytes());
                    assert_eq!(table.find_or_insert_view(key, &[], hash), gid);
                }
                assert_eq!(table.find_or_insert_null(), 0);
                assert_eq!(table.slots.len(), slots);
            }
        }
    }

    #[test]
    fn keys_sharing_exchange_bucket_bits_spread_across_home_slots() {
        // A 64-bucket exchange routes on the low six hash bits, so one worker
        // can receive only keys that agree on them.
        let keys: Vec<i64> = (0..)
            .filter(|&k: &i64| goose_ir::hash::hash_u64(k as u64) & 63 == 0)
            .take(10_000)
            .collect();
        let mut table = I64AggTable::with_config(&DataType::Int64, Arc::new(vec![]), 16);
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        assert_eq!(table.num_groups, keys.len());
        let mask = table.slots.len() - 1;
        let homes: goose_ir::hash::TableSet<usize> = keys
            .iter()
            .map(|&k| slot_hash(goose_ir::hash::hash_u64(k as u64)) as usize & mask)
            .collect();
        // The raw low bits would leave at most one home slot in 64 reachable.
        assert!(
            homes.len() > keys.len() / 2,
            "{} distinct homes",
            homes.len()
        );
        let mean = mean_probe_length(&table, |gid| goose_ir::hash::hash_u64(keys[gid] as u64));
        assert!(mean < 2.0, "mean probe length {mean}");

        // String keys also derive their slot tags from the mixed hash.
        let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
        let names: Vec<String> = (0..).map(|i| format!("key-{i}")).take(4096).collect();
        let hash = |gid: usize| goose_ir::hash::hash_u64(gid as u64) << 6;
        for _ in 0..2 {
            for (gid, name) in names.iter().enumerate() {
                let view = StringView::new_inline(name.as_bytes());
                let found = strings.find_or_insert_view(view, &[], hash(gid));
                assert_eq!(found, gid as u32);
            }
        }
        assert!(mean_probe_length(&strings, hash) < 2.0);
    }

    #[test]
    fn paged_row_blocks_quota_admission_is_atomic_and_releases_on_clear() {
        use goose_exec::MemoryPool;

        let pool = MemoryPool::new(4096);
        let mut blocks =
            arena::PagedRowBlocks::with_row_width_and_pool(32, true, Some(pool.clone()));
        assert!(blocks.is_empty());
        assert_eq!(pool.reserved_bytes(), 0);

        // Grow through initial 16-row and 32-row page steps; reservation matches footprint.
        for i in 0u32..40 {
            let slot = blocks.try_alloc_row().unwrap();
            slot[0..4].copy_from_slice(&i.to_le_bytes());
            assert_eq!(pool.reserved_bytes(), blocks.allocated_bytes());
        }
        assert_eq!(blocks.len(), 40);
        for i in 0u32..40 {
            assert_eq!(&blocks.row_bytes(i as usize)[0..4], &i.to_le_bytes());
        }

        // Denied bulk reserve leaves len, existing rows, and reservation intact.
        let held = pool.reserved_bytes();
        let err = blocks.try_reserve(1024).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(blocks.len(), 40);
        assert_eq!(pool.reserved_bytes(), held);
        for i in 0u32..40 {
            assert_eq!(&blocks.row_bytes(i as usize)[0..4], &i.to_le_bytes());
        }

        // Moderate reserve succeeds atomically and matches footprint.
        blocks.try_reserve(24).unwrap();
        assert_eq!(pool.reserved_bytes(), blocks.allocated_bytes());

        blocks.clear();
        assert!(blocks.is_empty());
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
