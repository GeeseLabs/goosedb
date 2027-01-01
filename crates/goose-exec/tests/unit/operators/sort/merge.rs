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

mod ranges_tests {
    use std::sync::Arc;

    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::operators::sort::SortPrograms;
    use goose_exec::test_utils::operators::sort::merge::MergeGroupSpec;
    use goose_exec::test_utils::operators::sort::merge_ranges::*;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_vector::RowVector;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    #[test]
    fn deep_page_discards_only_proven_prefixes_of_uneven_runs() {
        let runtime = goose_io::DiskSpillRuntime::new(std::env::temp_dir());
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let make_runs = || {
            [11, 7, 2]
                .into_iter()
                .map(|len| {
                    let mut writer = runtime.create_spill_file("page_prefix").unwrap();
                    let values: Vec<_> = (0..len).map(ScalarValue::Int64).collect();
                    for chunk in values.chunks(3) {
                        let v = Vector::from_scalars(&DataType::Int64, chunk).unwrap();
                        writer
                            .write_batch(&RowVector::new(schema.clone(), vec![v]).unwrap())
                            .unwrap();
                    }
                    writer.finish().unwrap()
                })
                .collect::<Vec<_>>()
        };
        let mut runs = make_runs();
        assert_eq!(prune_run_prefixes(&mut runs, 16), 10);
        let mut kept = Vec::new();
        for run in runs {
            let mut values = Vec::new();
            for i in 0..run.num_batches() {
                let batch = run.read_batch(i).unwrap();
                values.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
            }
            kept.push(values);
        }
        let expected =
            [(7..11), (3..7), (0..2)].map(|r| r.map(ScalarValue::Int64).collect::<Vec<_>>());
        assert_eq!(kept, expected);
        let mut runs = make_runs();
        assert_eq!(prune_run_prefixes(&mut runs, 42), 20);
        assert!(runs.is_empty());
    }

    #[test]
    fn sampling_refusal_leaves_all_readers_for_sequential_merge() {
        struct Run(RowVector);
        impl SpillFileReader for Run {
            fn num_batches(&self) -> usize {
                8
            }
            fn decoded_batch_bytes(&self, _: usize) -> Option<usize> {
                Some(32)
            }
            fn read_batch(&self, _: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                Ok(self.0.clone())
            }
        }
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::new_constant(ScalarValue::Utf8("x".repeat(8192)), 1)],
        )
        .unwrap();
        let mut runs: Vec<Box<dyn SpillFileReader>> =
            vec![Box::new(Run(batch.clone())), Box::new(Run(batch))];
        let pool = MemoryPool::new(4096);
        let spec = MergeGroupSpec {
            compiled: SortPrograms::new(Arc::new(vec![SortExpr::new(
                goose_ir::col("k"),
                true,
                false,
            )])),
            pool: Some(pool.clone()),
            schema,
            out_batch_size: 8,
            skip: 0,
            fetch: None,
            cancelled: None,
            parent_cancelled: None,
        };
        assert!(
            try_merge(
                &mut runs,
                &spec,
                2,
                None,
                &OperatorMetrics::new_arc(),
                false
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(runs.len(), 2);
        drop(spec);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn disjoint_parallel_ranges_preserve_ties_across_run_and_batch_boundaries() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let mut runs = Vec::new();
        let mut expected = Vec::new();
        for run in 0..3 {
            let mut writer = runtime.create_spill_file("sort_range_test").unwrap();
            for batch in 0..12 {
                let mut keys = Vec::new();
                let mut payload = Vec::new();
                for row in 0..5 {
                    let seq = batch * 5 + row;
                    let k = (seq + run) / 7;
                    let n = run * 100 + seq;
                    keys.push(ScalarValue::Int64(k));
                    payload.push(ScalarValue::Int64(n));
                    expected.push((k, n));
                }
                let cols = [keys, payload]
                    .into_iter()
                    .map(|values| Vector::from_scalars(&DataType::Int64, &values).unwrap())
                    .collect();
                writer
                    .write_batch(&RowVector::new(schema.clone(), cols).unwrap())
                    .unwrap();
            }
            runs.push(writer.finish().unwrap());
        }
        let spec = MergeGroupSpec {
            compiled: SortPrograms::new(Arc::new(vec![SortExpr::new(
                goose_ir::col("k"),
                true,
                false,
            )])),
            pool: Some(MemoryPool::new(1 << 20)),
            schema,
            out_batch_size: 8,
            skip: 0,
            fetch: None,
            cancelled: None,
            parent_cancelled: None,
        };
        let stream = try_merge(
            &mut runs,
            &spec,
            3,
            Some(runtime),
            &OperatorMetrics::new_arc(),
            false,
        )
        .unwrap()
        .expect("indexed spill runs can merge in independent ranges");
        expected.sort();
        let actual: Vec<_> = stream
            .into_batches()
            .unwrap()
            .into_iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
            .collect();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(k, n)| vec![ScalarValue::Int64(k), ScalarValue::Int64(n)])
            .collect();
        assert_eq!(actual, expected);
    }
}

mod merge_budget_tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use fastant::Instant;
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::pool::MorselThreadPool;
    use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
    use goose_exec::test_utils::operators::sort::SortPrograms;
    use goose_exec::test_utils::operators::sort::merge::*;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_vector::RowVector;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    #[test]
    fn sort_fallback_checks_earlier_keys_across_buffered_batches() {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;

        let schema = Arc::new(Schema::new(vec![
            goose_ir::Field::new("s", DataType::Utf8, false),
            goose_ir::Field::new("c", DataType::Utf8, false),
            goose_ir::Field::new("d", DataType::Int64, false),
        ]));
        let batch = |c: &str, d| {
            let columns = [
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8(c.into()),
                ScalarValue::Int64(d),
            ];
            RowVector::new(
                schema.clone(),
                columns
                    .into_iter()
                    .map(|v| Vector::from_scalars(&v.data_type(), &vec![v; 384]).unwrap())
                    .collect(),
            )
            .unwrap()
        };
        let keys = Arc::new(vec![
            SortExpr::new(
                goose_ir::scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
            SortExpr::new(goose_ir::cast(col("c"), DataType::Int64), true, false),
            SortExpr::new(
                goose_ir::binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
                true,
                false,
            ),
        ]);
        let compound = SortExpr::new(
            goose_ir::binary(keys[1].expr.clone(), BinaryOp::Add, keys[2].expr.clone()),
            true,
            false,
        );
        // Check both competing keys (key 1 cast precedes key 2 div) and a single compound key
        // (tile 0's `1 DIV 0` precedes tile 4+'s `"bad"` cast consistently across pool limits).
        for (keys, expected_code) in [
            (keys.clone(), ErrorCode::TypeMismatch),
            (
                Arc::new(vec![keys[0].clone(), compound]),
                ErrorCode::DivisionByZero,
            ),
        ] {
            // The 768 KiB REPEAT output fits only in the larger pool.
            for limit in [4 << 20, 512 << 10] {
                let pool = MemoryPool::new(limit);
                let mut sort = LocalSortState::new(
                    schema.clone(),
                    keys.clone(),
                    1024,
                    Some(pool.clone()),
                    Some(Arc::new(goose_io::DiskSpillRuntime::new(
                        std::env::temp_dir(),
                    ))),
                    OperatorMetrics::new_arc(),
                );
                sort.ingest(batch("1", 0)).unwrap();
                sort.ingest(batch("bad", 1)).unwrap();
                assert_eq!(sort.buffered.len(), 2);
                let err = sort.flush_buffered_to_disk_with(None, None).unwrap_err();
                assert_eq!(err.code, expected_code);
                drop(sort);
                assert_eq!(pool.reserved_bytes(), 0);
            }
        }
    }

    #[test]
    fn bounded_sort_releases_prefixes_and_admits_outputs_in_key_order() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "s",
            DataType::Utf8,
            false,
        )]));
        let values = vec![ScalarValue::Utf8("a".repeat(1024)); 1024];
        let batch = RowVector::new(
            schema,
            vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
        )
        .unwrap();
        let prefix = |n: i64| scalar_fn(ScalarFunc::Concat, vec![col("s"), lit(format!("{n}"))]);
        let mut keys = Vec::new();
        for (func, needle) in [(ScalarFunc::StartsWith, "a"), (ScalarFunc::EndsWith, "z")] {
            for n in 1000..1016 {
                keys.push(SortExpr::new(
                    scalar_fn(func, vec![prefix(n), lit(needle)]),
                    true,
                    false,
                ));
            }
        }
        // Only one ~1 MiB prefix and the small Boolean outputs should be live.
        let pool = MemoryPool::new(2 << 20);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Sort keys");
        let programs = SortPrograms::new(Arc::new(keys));
        let keys = programs
            .flat(
                &batch,
                4,
                &mut charge,
                0,
                goose_exec::test_utils::operators::sort::input_allocations(&batch),
            )
            .unwrap();
        assert_eq!(keys.len(), 32);
        assert_eq!(keys[0].get_scalar(0), ScalarValue::Boolean(true));
        assert_eq!(keys[31].get_scalar(0), ScalarValue::Boolean(false));
        // Pool counters alone cannot detect uncharged cross-output DAG slots.
        assert!(
            programs
                .values
                .iter()
                .all(|key| key.compiled().unwrap().len() == 1)
        );
        // Tile-fused `STARTS_WITH/ENDS_WITH(CONCAT(...))` releases each 64-row prefix
        // immediately, keeping peak well below 2 MiB and retaining only small Boolean outputs.
        assert!(pool.peak_bytes() < 2 << 20);
        assert!(charge.bytes() < 64 << 10);
        drop(keys);
        drop(programs);
        charge.clear();

        // The second wide output exceeds the pool before the third key executes.
        let programs = SortPrograms::new(Arc::new(vec![
            SortExpr::new(prefix(1022), true, false),
            SortExpr::new(prefix(1023), true, false),
            SortExpr::new(goose_ir::cast(lit("bad"), DataType::Int64), true, false),
        ]));
        let err = programs
            .flat(
                &batch,
                4,
                &mut charge,
                0,
                goose_exec::test_utils::operators::sort::input_allocations(&batch),
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert!(programs.values[2].compiled().is_none());
        drop(programs);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn spilling_drivers_share_one_in_list_program_after_flush() {
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "s",
            DataType::Utf8,
            false,
        )]));
        let key = goose_ir::Expr::InList {
            expr: Box::new(goose_ir::col("s")),
            list: (0..1024)
                .map(|i| goose_ir::lit(format!("item-{i}")))
                .collect(),
            negated: false,
        };
        let programs = SortPrograms::new(Arc::new(vec![SortExpr::new(key, true, false)]));
        let pool = MemoryPool::new(1 << 20);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let caches = MorselThreadPool::new(4).map(4, 4, |i| {
            let mut state = LocalSortState::with_programs(
                schema.clone(),
                programs.clone(),
                16,
                Some(pool.clone()),
                Some(runtime.clone()),
                OperatorMetrics::new_arc(),
            );
            let value = Vector::new_constant(ScalarValue::Utf8(format!("item-{i}")), 8);
            state
                .ingest(RowVector::new(schema.clone(), vec![value]).unwrap())
                .unwrap();
            state.flush_buffered_to_disk_with(None, None).unwrap();
            assert_eq!(state.reservation.bytes(), 0);
            state.compiled
        });
        let program = programs.values[0].compiled().unwrap();
        for cache in caches {
            assert!(std::ptr::eq(program, cache.values[0].compiled().unwrap()));
        }
    }

    #[test]
    fn computed_sort_and_spill_merge_match_interpreted_null_order() {
        use goose_ir::BinaryOp;
        use goose_ir::Field;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let keys = Arc::new(vec![SortExpr::new(
            binary(lit(0_i64), BinaryOp::Sub, col("x")),
            true,
            false,
        )]);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let mut sort = LocalSortState::new(
            schema.clone(),
            keys.clone(),
            1,
            None,
            Some(runtime),
            OperatorMetrics::new_arc(),
        );
        let mut expected = Vec::new();
        for values in [[Some(1), None, Some(4)], [Some(2), Some(5), Some(3)]] {
            let values =
                values.map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
            )
            .unwrap();
            let key =
                goose_exec::test_utils::expr_compile::eval_expr(&keys[0].expr, &batch).unwrap();
            expected.extend(
                values
                    .into_iter()
                    .enumerate()
                    .map(|(i, v)| (key.get_scalar(i), v)),
            );
            sort.ingest(batch).unwrap();
            sort.flush_buffered_to_disk_with(None, None).unwrap();
        }
        expected.sort_by(|a, b| {
            goose_exec::test_utils::operators::sort::compare_scalars_with_sort(&a.0, &b.0, &keys[0])
        });
        let spec = MergeGroupSpec {
            compiled: sort.compiled.clone(),
            pool: None,
            schema,
            out_batch_size: 2,
            fetch: None,
            skip: 0,
            cancelled: None,
            parent_cancelled: None,
        };
        let mut cursor = MergeCursor::open(sort.spilled_runs, &spec).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next(&|| Ok(())).unwrap() {
            actual.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
        }
        assert_eq!(
            actual,
            expected.into_iter().map(|(_, v)| v).collect::<Vec<_>>()
        );
    }

    #[test]
    fn copies_utf8_winning_ranges_within_output_batch() {
        let pool = MemoryPool::new(64 << 10);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "s",
            DataType::Utf8,
            false,
        )]));
        let runtime = goose_io::DiskSpillRuntime::new(std::env::temp_dir());
        let values: Vec<_> = (0..64)
            .map(|i| ScalarValue::Utf8(format!("long string key {i:03}")))
            .collect();
        let mut runs = Vec::new();
        for start in [0, 8] {
            let mut writer = runtime.create_spill_file("utf8").unwrap();
            let input: Vec<_> = values
                .chunks(16)
                .flat_map(|v| v[start..start + 8].iter().cloned())
                .collect();
            let col = Vector::from_scalars(&DataType::Utf8, &input).unwrap();
            writer
                .write_batch(&RowVector::new(schema.clone(), vec![col]).unwrap())
                .unwrap();
            runs.push(writer.finish().unwrap());
        }
        let spec = MergeGroupSpec {
            compiled: SortPrograms::new(Arc::new(vec![SortExpr::new(
                goose_ir::col("s"),
                true,
                false,
            )])),
            pool: Some(pool.clone()),
            schema,
            out_batch_size: 16,
            skip: 0,
            fetch: None,
            cancelled: None,
            parent_cancelled: None,
        };
        let mut cursor = MergeCursor::open(runs, &spec).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next(&|| Ok(())).unwrap() {
            actual.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
        }
        assert_eq!(actual, values);
        assert_eq!(cursor.copied_ranges, 8);
        drop(cursor);
        drop(spec);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn thirty_three_runs_rewrite_only_the_two_smallest() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;
        struct CountReads(Box<dyn SpillFileReader>, Arc<AtomicUsize>);
        impl SpillFileReader for CountReads {
            fn num_batches(&self) -> usize {
                self.0.num_batches()
            }
            fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
                self.0.decoded_batch_bytes(idx)
            }
            fn batch_rows(&self, idx: usize) -> Option<usize> {
                self.0.batch_rows(idx)
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                self.1.fetch_add(1, Relaxed);
                self.0.read_batch(idx)
            }
        }
        let reads = Arc::new(AtomicUsize::new(0));
        let mut expected = Vec::new();
        let pool = MemoryPool::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::UInt64,
            false,
        )]));
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let mut runs = Vec::new();
        for i in 0..33 {
            let mut writer = runtime.create_spill_file("smallest").unwrap();
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::new_constant(ScalarValue::UInt64(i), 1)],
            )
            .unwrap();
            for _ in 0..if i == 3 || i == 27 { 1 } else { 8 } {
                writer.write_batch(&batch).unwrap();
                expected.push(ScalarValue::UInt64(i));
            }
            runs.push(
                Box::new(CountReads(writer.finish().unwrap(), reads.clone()))
                    as Box<dyn SpillFileReader>,
            );
        }
        let keys = Arc::new(vec![SortExpr::new(goose_ir::lit(0i64), true, false)]);
        let stream = finish_kway_merge(
            runs,
            SortPrograms::new(keys.clone()),
            FinishSortParams {
                memory_pool: Some(pool.clone()),
                schema,
                sort_exprs: &keys,
                batch_size: 32,
                drivers: 4,
                fetch: None,
                skip: 0,
                cancelled: None,
                parent_cancelled: None,
                spill_runtime: Some(runtime.clone()),
                metrics: &OperatorMetrics::new_arc(),
            },
            Instant::now(),
            SortOutput::Pull,
        )
        .unwrap();
        // Only the two single-frame runs were rewritten. The other 31
        // original readers have fetched just their first frame for the heap.
        assert_eq!(runtime.files_created(), 34);
        assert_eq!(reads.load(Relaxed), 33);
        let mut actual = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            actual.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
        }
        assert_eq!(actual, expected);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn finite_pool_reduces_cursor_rows_and_fan_in() {
        let schema = Schema::new(vec![goose_ir::Field::new("text", DataType::Utf8, false)]);
        let tight = MemoryPool::new(48 * 1024);
        let (rows, fan) = merge_layout(&schema, 2048, Some(&tight));
        assert!((1..2048).contains(&rows));
        assert!((2..32).contains(&fan));
        assert_eq!(
            merge_layout(&schema, 2048, None),
            (2048, MAX_SORT_MERGE_FAN_IN)
        );
    }

    #[test]
    fn sort_defers_input_until_the_producer_releases_its_budget() {
        let pool = MemoryPool::new(48 * 1024);
        let mut producer = MemoryReservation::new(Some(pool.clone()), "Upstream");
        producer.try_grow(pool.limit_bytes() - 100).unwrap();
        let metrics = OperatorMetrics::new_arc();
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let keys = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let mut state = LocalSortState::new(
            schema.clone(),
            keys.clone(),
            64,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
        );
        state
            .spill_ordered_batches([Ok(RowVector::empty(schema.clone()))], None, None)
            .unwrap();
        assert_eq!(runtime.files_created(), 0);
        for n in (0..32).rev() {
            let column =
                Vector::from_scalars(&DataType::Int64, &[goose_ir::ScalarValue::Int64(n)]).unwrap();
            state
                .ingest(RowVector::new(schema.clone(), vec![column]).unwrap())
                .unwrap();
        }
        assert_eq!(runtime.files_created(), 1);
        assert!(state.defer.is_active());
        assert_eq!(pool.reserved_bytes(), producer.bytes());
        drop(producer);
        let rows = finish_sort_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &keys,
                batch_size: 64,
                drivers: 2,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(runtime),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let actual: Vec<_> = rows
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
            .collect();
        let expected = (0..32)
            .map(|n| vec![goose_ir::ScalarValue::Int64(n)])
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn oversized_sort_input_rechunks_and_charges_run_workspace() {
        let pool = MemoryPool::new(96 * 1024);
        let mut peer = MemoryReservation::new(Some(pool.clone()), "ConcurrentOperator");
        peer.try_grow(32 * 1024).unwrap();
        let metrics = OperatorMetrics::new_arc();
        struct CheckedRuntime(Arc<MemoryPool>, goose_io::DiskSpillRuntime);
        impl SpillRuntime for CheckedRuntime {
            fn create_spill_file(
                &self,
                tag: &str,
            ) -> exn::Result<Box<dyn SpillFileWriter>, goose_vector::IoError> {
                if tag == "sort_run" {
                    // The peer and input hold 80 KiB. A 256-row slice
                    // needs another 6 KiB for gather and serialization.
                    assert!(self.0.reserved_bytes() >= 86 << 10);
                }
                self.1.create_spill_file(tag)
            }
            fn bytes_spilled(&self) -> u64 {
                self.1.bytes_spilled()
            }
            fn files_created(&self) -> u64 {
                self.1.files_created()
            }
        }
        let runtime = Arc::new(CheckedRuntime(
            pool.clone(),
            goose_io::DiskSpillRuntime::new(std::env::temp_dir()),
        ));
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let keys = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let values = (0..16_384)
            .rev()
            .map(goose_ir::ScalarValue::Int64)
            .collect::<Vec<_>>();
        let input = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        assert!(input.approx_memory_bytes() > pool.limit_bytes());
        let mut local = LocalSortState::new(
            schema.clone(),
            keys.clone(),
            256,
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
        );
        local.ingest(input).unwrap();
        assert!(local.spilled_runs.len() > 1);
        assert!(pool.peak_bytes() > peer.bytes());
        let cache = local.compiled.values[0]
            .compiled()
            .unwrap()
            .approx_memory_bytes();
        assert_eq!(pool.reserved_bytes(), peer.bytes() + cache);
        let stream = finish_sort_states(
            vec![local],
            FinishSortParams {
                schema,
                sort_exprs: &keys,
                batch_size: 256,
                drivers: 2,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(runtime),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut expected = 0;
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.num_rows {
                assert_eq!(
                    batch.get_row(row),
                    vec![goose_ir::ScalarValue::Int64(expected)]
                );
                expected += 1;
            }
        }
        assert_eq!(expected, 16_384);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), peer.bytes());
    }

    #[test]
    fn final_merge_reads_only_requested_batches_and_releases_on_drop() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        struct Run(Arc<Schema>, Arc<AtomicUsize>, i64);
        impl SpillFileReader for Run {
            fn num_batches(&self) -> usize {
                20
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                self.1.fetch_add(1, Relaxed);
                let key = goose_ir::ScalarValue::Int64(self.2 + 2 * idx as i64);
                Ok(RowVector::new(self.0.clone(), vec![Vector::new_constant(key, 1)]).unwrap())
            }
        }
        let pool = MemoryPool::new(64 * 1024);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let reads = Arc::new(AtomicUsize::new(0));
        let runs = (0..2)
            .map(|i| Box::new(Run(schema.clone(), reads.clone(), i)) as Box<dyn SpillFileReader>)
            .collect();
        let metrics = OperatorMetrics::new_arc();
        let keys = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let stream = finish_kway_merge(
            runs,
            SortPrograms::new(keys.clone()),
            FinishSortParams {
                schema,
                sort_exprs: &keys,
                batch_size: 1,
                drivers: 4,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: None,
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
            Instant::now(),
            SortOutput::Pull,
        )
        .unwrap();
        assert_eq!(reads.load(Relaxed), 2);
        for i in 0..3 {
            let batch = stream.next_batch().unwrap().unwrap();
            assert_eq!(batch.get_row(0), [goose_ir::ScalarValue::Int64(i)]);
            assert_eq!(reads.load(Relaxed), i as usize + 2);
        }
        assert_eq!(metrics.snapshot().rows_out, 3);
        assert!(pool.reserved_bytes() > 0);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(reads.load(Relaxed), 4);
    }

    #[test]
    fn merge_releases_exhausted_readers_before_emitting() {
        use std::sync::atomic::Ordering::Relaxed;

        struct TrackedRun(RowVector, Arc<AtomicBool>);
        impl Drop for TrackedRun {
            fn drop(&mut self) {
                self.1.store(true, Relaxed);
            }
        }
        impl SpillFileReader for TrackedRun {
            fn num_batches(&self) -> usize {
                1
            }
            fn read_batch(&self, idx: usize) -> exn::Result<RowVector, goose_vector::IoError> {
                assert_eq!(idx, 0);
                Ok(self.0.clone())
            }
        }
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));
        let reader = |keys: &[i64], dropped: Arc<AtomicBool>| -> Box<dyn SpillFileReader> {
            let values: Vec<_> = keys
                .iter()
                .copied()
                .map(goose_ir::ScalarValue::Int64)
                .collect();
            let vector = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            Box::new(TrackedRun(
                RowVector::new(schema.clone(), vec![vector]).unwrap(),
                dropped,
            ))
        };
        let first = Arc::new(AtomicBool::new(false));
        let second = Arc::new(AtomicBool::new(false));
        let runs = vec![reader(&[1], first.clone()), reader(&[2, 3], second.clone())];
        let pool = MemoryPool::new(8192);
        let mut emitted = 0;
        let rows = merge_run_group_into_sink(
            runs,
            &MergeGroupSpec {
                compiled: SortPrograms::new(Arc::new(vec![SortExpr::new(
                    goose_ir::col("k"),
                    true,
                    false,
                )])),
                pool: Some(pool.clone()),
                schema,
                out_batch_size: 1,
                fetch: None,
                skip: 0,
                cancelled: None,
                parent_cancelled: None,
            },
            |batch| {
                emitted += 1;
                assert_eq!(
                    batch.get_row(0),
                    vec![goose_ir::ScalarValue::Int64(emitted)]
                );
                assert!(first.load(Relaxed));
                assert_eq!(second.load(Relaxed), emitted == 3);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
