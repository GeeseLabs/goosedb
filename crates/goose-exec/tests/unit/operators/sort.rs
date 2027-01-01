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

mod cutoff;
mod merge;

mod topn_budget_tests {
    use std::sync::Arc;

    use goose_exec::error::ExecError;
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::ext::CompiledProgramTestExt;
    use goose_exec::test_utils::ext::MemoryPoolTestExt;
    use goose_exec::test_utils::operators::sort::*;
    use goose_io::DiskSpillRuntime;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_vector::FlatVector;
    use goose_vector::RowVector;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    #[test]
    fn topn_capacity_failure_spills_candidates_and_preserves_fetch_and_metrics() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let sort_exprs = Arc::new(vec![SortExpr::new(
            goose_ir::col_ref(&schema.fields[0]),
            true,
            false,
        )]);
        let metrics = OperatorMetrics::new_arc();
        let pool = MemoryPool::new(16 * 1024);
        let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let fallback = LocalSortState::new(
            schema.clone(),
            sort_exprs.clone(),
            16,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let fetch = 200;
        let mut state = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        )
        .with_fallback(Some(fallback));
        let mut strict = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(MemoryPool::new(16 * 1024)),
        );
        let mut strict_failed = false;
        for start in (0..640_i32).step_by(16).rev() {
            let values: Vec<_> = (start..start + 16)
                .rev()
                .map(|value| ScalarValue::Int64(i64::from(value)))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            let batch = RowVector::new_with_rows(schema.clone(), vec![column], 16).unwrap();
            metrics.add_rows_in(batch.num_rows as u64);
            metrics.add_batches_in(1);
            state.ingest(&batch).unwrap();
            if !strict_failed && let Err(err) = strict.ingest(&batch) {
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                strict_failed = true;
            }
        }
        assert!(strict_failed && state.sorting);
        let stream = merge_topn_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 16,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            rows.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
        }
        assert_eq!(
            rows,
            (0..fetch as i64)
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
        let counts = metrics.snapshot();
        assert_eq!(counts.rows_in, 640);
        assert_eq!(counts.batches_in, 40);
        assert_eq!(counts.rows_out, fetch as u64);
        assert!(counts.spill_files > 0 && counts.spilled_bytes > 0);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 16 * 1024);
    }

    #[test]
    fn wide_topn_keys_slice_input_instead_of_abandoning_heap() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values: Vec<_> = (0..512_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
        )
        .unwrap();
        let key = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]);
        let sort_exprs = Arc::new(vec![SortExpr::new(key, true, false)]);
        let programs = SortPrograms::new(sort_exprs.clone());
        let pool = MemoryPool::new(2 << 20);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::with_programs(
            schema.clone(),
            programs.clone(),
            64,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut state = LocalTopNState::new_with_pool(1, programs, Some(pool.clone()))
            .with_fallback(Some(fallback));
        state.ingest(&batch).unwrap();
        assert!(
            !state.sorting,
            "TopN should slice wide keys instead of abandoning heap"
        );
        let stream = merge_topn_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 16,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(out) = stream.next_batch().unwrap() {
            rows.extend((0..out.num_rows).map(|r| out.column(0).get_scalar(r)));
        }
        assert_eq!(rows, vec![ScalarValue::Utf8("0000".to_owned())]);
        let counts = metrics.snapshot();
        assert_eq!(counts.spill_files, 0);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 2 << 20);

        // Scratch-induced heap admission failure (2 MiB + 10 KiB) also retries smaller slices.
        let tight = MemoryPool::new((2 << 20) + (10 << 10));
        let mut no_spill = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(sort_exprs.clone()),
            Some(tight.clone()),
        );
        no_spill.ingest(&batch).unwrap();
        assert!(!no_spill.sorting);
        assert!(tight.peak_bytes() <= (2 << 20) + (10 << 10));
        drop(no_spill);
        assert_eq!(tight.reserved_bytes(), 0);
    }

    #[test]
    fn sliced_dictionary_topn_compacts_active_codes_and_preserves_fallible_key_order() {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 4,096 rows over 2,048 dictionary entries where the first 2,048 rows have 1,024 refs to
        // a 512B string + 1,024 distinct 4B strings (1,025 active codes > 1,024 half-density
        // threshold), plus an unreferenced dictionary payload column that must not be copied.
        let mut dict_vals = Vec::with_capacity(2_048);
        dict_vals.push(ScalarValue::Utf8("z".repeat(512)));
        for i in 1..2_048_u32 {
            dict_vals.push(ScalarValue::Utf8(format!("{i:04}")));
        }
        let dict_vec = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &dict_vals)
                .unwrap()
                .to_flat(),
        );
        let mut codes = vec![0_u32; 1_024];
        codes.extend(1_u32..=1_024);
        codes.extend(1_u32..2_048);
        codes.push(1);
        let col_vec = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&codes),
            values: dict_vec.clone(),
            nulls: None,
        });
        let payload_vec = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&codes),
            values: dict_vec,
            nulls: None,
        });
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        let batch = RowVector::new(schema.clone(), vec![col_vec, payload_vec.clone()]).unwrap();
        let key = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]);
        let sort_exprs = Arc::new(vec![SortExpr::new(key, true, false)]);
        let pool = MemoryPool::new(8 << 20);
        let mut topn =
            LocalTopNState::new_with_pool(1, SortPrograms::new(sort_exprs), Some(pool.clone()));
        topn.ingest(&batch).unwrap();
        assert!(!topn.sorting);
        assert!(pool.peak_bytes() <= 8 << 20);
        drop(topn);
        assert_eq!(pool.reserved_bytes(), 0);

        // Unreferenced dictionary payloads are never copied by compact_dictionary_columns, and
        // sparse Variant gathers share their backing arena via `take_shared` without copying it.
        let slice = batch.slice(0, 2_048);
        let mut scratch = MemoryReservation::new(Some(pool.clone()), "compact test");
        let mut seen = input_allocations(&slice);
        let compacted =
            compact_dictionary_columns(&slice, None, &[true, false], &mut scratch, &mut seen, None)
                .unwrap();
        assert_eq!(
            compacted.column(1).storage_identity(),
            slice.column(1).storage_identity()
        );
        assert!(scratch.bytes() > 0);
        drop(scratch);
        assert_eq!(pool.reserved_bytes(), 0);

        let big_variant_a = goose_ir::VariantValue::string(&"v".repeat(1 << 20)).unwrap();
        let big_variant_b = goose_ir::VariantValue::string(&"w".repeat(1 << 20)).unwrap();
        let var_dict = Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(big_variant_a),
                    ScalarValue::Variant(big_variant_b),
                ],
            )
            .unwrap()
            .to_flat(),
        );
        let var_col = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&[0_u32; 16]),
            values: var_dict,
            nulls: None,
        });
        let var_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, false)]));
        let var_batch = RowVector::new(var_schema, vec![var_col]).unwrap();
        let var_pool = MemoryPool::new(64 << 10);
        let mut var_scratch = MemoryReservation::new(Some(var_pool.clone()), "var compact");
        let mut var_seen = input_allocations(&var_batch);
        let var_compacted = compact_dictionary_columns(
            &var_batch,
            None,
            &[true],
            &mut var_scratch,
            &mut var_seen,
            None,
        )
        .unwrap();
        assert_eq!(var_compacted.num_rows, 16);
        assert!(var_pool.peak_bytes() <= 64 << 10);
        drop(var_scratch);
        assert_eq!(var_pool.reserved_bytes(), 0);

        // First bounded evaluation preserves dictionaries for `LENGTH(REPEAT(s, 1024))` on
        // 32,768 rows with 16,385 active codes (> 50% density) without 8 GiB amplification.
        let mut wide_dict_vals = Vec::with_capacity(16_385);
        wide_dict_vals.push(ScalarValue::Utf8("z".repeat(512)));
        for i in 1..16_385_u32 {
            wide_dict_vals.push(ScalarValue::Utf8(format!("{i:04}")));
        }
        let wide_dict_vec = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &wide_dict_vals)
                .unwrap()
                .to_flat(),
        );
        let mut wide_codes = vec![0_u32; 16_384];
        wide_codes.extend(1_u32..16_385);
        let wide_col = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&wide_codes),
            values: wide_dict_vec,
            nulls: None,
        });
        let wide_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let wide_batch = RowVector::new(wide_schema, vec![wide_col]).unwrap();
        let len_repeat_key = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
        );
        let wide_pool = MemoryPool::new(8 << 20);
        let mut wide_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(len_repeat_key, true, false)])),
            Some(wide_pool.clone()),
        );
        wide_topn.ingest(&wide_batch).unwrap();
        assert!(!wide_topn.sorting);
        assert!(wide_pool.peak_bytes() <= 8 << 20);
        drop(wide_topn);
        assert_eq!(wide_pool.reserved_bytes(), 0);

        // Fallible multi-key & compound-key TopN preserves key 1 cast before key 2 div under
        // both direct retry and spill fallback.
        let err_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let s_vals = vec![ScalarValue::Utf8("a".repeat(4)); 512];
        let mut c_vals = vec![ScalarValue::Utf8("1".to_owned()); 256];
        c_vals.extend(vec![ScalarValue::Utf8("bad".to_owned()); 256]);
        let mut d_vals = vec![ScalarValue::Int64(0); 256];
        d_vals.extend(vec![ScalarValue::Int64(1); 256]);
        let err_batch = RowVector::new(
            err_schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &c_vals).unwrap(),
                Vector::from_scalars(&DataType::Int64, &d_vals).unwrap(),
            ],
        )
        .unwrap();
        let err_keys = Arc::new(vec![
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
            SortExpr::new(cast(col("c"), DataType::Int64), true, false),
            SortExpr::new(binary(lit(1_i64), BinaryOp::IntDiv, col("d")), true, false),
        ]);
        let mut oom_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(err_keys.clone()),
            Some(MemoryPool::new(1 << 20)),
        );
        let err = oom_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);

        // Compound-key `CAST(c AS BIGINT) + (1 DIV d)` evaluates in 64-lane tile order,
        // reporting row 0's `DivisionByZero` before reaching tile 4's `"bad"` cast.
        let compound_keys = Arc::new(vec![
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
            SortExpr::new(
                binary(
                    cast(col("c"), DataType::Int64),
                    BinaryOp::Add,
                    binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
                ),
                true,
                false,
            ),
        ]);
        let mut compound_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(compound_keys),
            Some(MemoryPool::new(1 << 20)),
        );
        let compound_err = compound_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(compound_err.code, ErrorCode::DivisionByZero);

        // Spill-enabled 1 MiB fallback also preserves TypeMismatch (never DivisionByZero).
        let spill_pool = MemoryPool::new(1 << 20);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let spill_programs = SortPrograms::new(err_keys.clone());
        let fallback = LocalSortState::with_programs(
            err_schema.clone(),
            spill_programs.clone(),
            64,
            Some(spill_pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut spill_topn =
            LocalTopNState::new_with_pool(1, spill_programs, Some(spill_pool.clone()))
                .with_fallback(Some(fallback));
        let spill_err = spill_topn
            .ingest(&err_batch)
            .and_then(|()| {
                let stream = merge_topn_states(
                    vec![spill_topn],
                    FinishSortParams {
                        schema: err_schema.clone(),
                        sort_exprs: &err_keys,
                        batch_size: 16,
                        drivers: 1,
                        fetch: Some(1),
                        skip: 0,
                        memory_pool: Some(spill_pool.clone()),
                        spill_runtime: Some(spill),
                        cancelled: None,
                        parent_cancelled: None,
                        metrics: &metrics,
                    },
                )?;
                while stream.next_batch()?.is_some() {}
                Ok(())
            })
            .unwrap_err();
        assert_eq!(spill_err.code, ErrorCode::TypeMismatch);
        assert_eq!(spill_pool.reserved_bytes(), 0);

        let mut err_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(err_keys),
            Some(MemoryPool::new(4 << 20)),
        );
        let err = err_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);

        // Valid multi-key external sort (32,768 rows, 2 UTF-8->BIGINT keys, 2 MiB pool) validates
        // fallible keys in order and spills cleanly.
        let ext_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let a_vals: Vec<_> = (0..32_768_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:06}")))
            .collect();
        let b_vals: Vec<_> = (0..32_768_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:06}")))
            .collect();
        let ext_batch = RowVector::new(
            ext_schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &a_vals).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &b_vals).unwrap(),
            ],
        )
        .unwrap();
        let ext_keys = Arc::new(vec![
            SortExpr::new(cast(col("a"), DataType::Int64), true, false),
            SortExpr::new(cast(col("b"), DataType::Int64), true, false),
        ]);
        let ext_pool = MemoryPool::new(2 << 20);
        let ext_dir = tempfile::tempdir().unwrap();
        let ext_spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(ext_dir.path()));
        let ext_metrics = OperatorMetrics::new_arc();
        let mut ext_sort = LocalSortState::with_programs(
            ext_schema.clone(),
            SortPrograms::new(ext_keys.clone()),
            1024,
            Some(ext_pool.clone()),
            Some(ext_spill.clone()),
            ext_metrics.clone(),
        );
        ext_sort.ingest_unmetered(ext_batch).unwrap();
        let ext_stream = finish_sort_states(
            vec![ext_sort],
            FinishSortParams {
                schema: ext_schema,
                sort_exprs: &ext_keys,
                batch_size: 1024,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(ext_pool.clone()),
                spill_runtime: Some(ext_spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &ext_metrics,
            },
        )
        .unwrap();
        let first = ext_stream.next_batch().unwrap().unwrap();
        assert_eq!(
            first.column(0).get_scalar(0),
            ScalarValue::Utf8("000000".to_owned())
        );
        drop(ext_stream);
        assert_eq!(ext_pool.reserved_bytes(), 0);

        // Valid multi-fallible-key TopN retries once all fallible keys have evaluated cleanly.
        let valid_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let valid_vals: Vec<_> = (0..512_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let valid_batch = RowVector::new(
            valid_schema,
            vec![Vector::from_scalars(&DataType::Utf8, &valid_vals).unwrap()],
        )
        .unwrap();
        let valid_keys = Arc::new(vec![
            SortExpr::new(cast(col("s"), DataType::Int64), true, false),
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
        ]);
        let valid_pool = MemoryPool::new(2 << 20);
        let mut valid_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(valid_keys),
            Some(valid_pool.clone()),
        );
        valid_topn.ingest(&valid_batch).unwrap();
        assert!(!valid_topn.sorting);
        assert_eq!(
            valid_topn.heap.peek().unwrap().row,
            vec![ScalarValue::Utf8("0000".to_owned())]
        );
        assert!(valid_pool.peak_bytes() <= 2 << 20);
        drop(valid_topn);
        assert_eq!(valid_pool.reserved_bytes(), 0);

        // `~CAST(s AS BIGINT)` counts as a single fallible operation (BitNot is infallible) so
        // 262,144 rows spill and sort cleanly under a 1 MiB pool.
        let bitnot_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let bitnot_vals: Vec<_> = (0..262_144_u32)
            .map(|i| ScalarValue::Utf8(format!("{i}")))
            .collect();
        let bitnot_batch = RowVector::new(
            bitnot_schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &bitnot_vals).unwrap()],
        )
        .unwrap();
        let bitnot_expr = goose_ir::Expr::UnaryExpr {
            op: goose_ir::UnaryOp::BitNot,
            expr: Box::new(cast(col("s"), DataType::Int64)),
            data_type: DataType::Int64,
        };
        assert_eq!(count_fallible_ops(&bitnot_expr, &bitnot_schema), 1);
        let bitnot_keys = Arc::new(vec![SortExpr::new(bitnot_expr, true, false)]);
        let bitnot_pool = MemoryPool::new(1 << 20);
        let bitnot_dir = tempfile::tempdir().unwrap();
        let bitnot_spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(bitnot_dir.path()));
        let bitnot_metrics = OperatorMetrics::new_arc();
        let mut bitnot_sort = LocalSortState::with_programs(
            bitnot_schema.clone(),
            SortPrograms::new(bitnot_keys.clone()),
            1024,
            Some(bitnot_pool.clone()),
            Some(bitnot_spill.clone()),
            bitnot_metrics.clone(),
        );
        bitnot_sort.ingest_unmetered(bitnot_batch).unwrap();
        let bitnot_stream = finish_sort_states(
            vec![bitnot_sort],
            FinishSortParams {
                schema: bitnot_schema,
                sort_exprs: &bitnot_keys,
                batch_size: 1024,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(bitnot_pool.clone()),
                spill_runtime: Some(bitnot_spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &bitnot_metrics,
            },
        )
        .unwrap();
        let bitnot_first = bitnot_stream.next_batch().unwrap().unwrap();
        assert_eq!(
            bitnot_first.column(0).get_scalar(0),
            ScalarValue::Utf8("262143".to_owned())
        );
        drop(bitnot_stream);
        assert_eq!(bitnot_pool.reserved_bytes(), 0);

        // Live kernel metering regressions:
        // 1) 30 nested REPEAT(s, 1) completes linearly (no exponential AST preflight).
        let nested_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let nested_batch = RowVector::new(
            nested_schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abcd".to_owned())])
                    .unwrap(),
            ],
        )
        .unwrap();
        let mut nested_expr = col("s");
        for _ in 0..30 {
            nested_expr = scalar_fn(ScalarFunc::Repeat, vec![nested_expr, lit(1_i64)]);
        }
        let nested_pool = MemoryPool::new(4 << 20);
        let mut nested_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(nested_expr, true, false)])),
            Some(nested_pool.clone()),
        );
        nested_topn.ingest(&nested_batch).unwrap();
        drop(nested_topn);
        assert_eq!(nested_pool.reserved_bytes(), 0);

        // 2) Column-driven LENGTH(REPEAT(s, n)) with n=65536 on 8,192 4-byte rows (2 GiB raw)
        //    meters live in the kernel and adaptively slices strictly inside an 8 MiB pool.
        let dyn_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let dyn_s: Vec<_> = (0..8192_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let dyn_n = vec![ScalarValue::Int64(65_536); 8192];
        let dyn_batch = RowVector::new(
            dyn_schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &dyn_s).unwrap(),
                Vector::from_scalars(&DataType::Int64, &dyn_n).unwrap(),
            ],
        )
        .unwrap();
        let dyn_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), col("n")])],
        );
        let dyn_pool = MemoryPool::new(8 << 20);
        let mut dyn_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(dyn_expr, true, false)])),
            Some(dyn_pool.clone()),
        );
        dyn_topn.ingest(&dyn_batch).unwrap();
        assert!(dyn_pool.peak_bytes() <= 8 << 20);
        drop(dyn_topn);
        assert_eq!(dyn_pool.reserved_bytes(), 0);

        // 3) Guarded CASE WHEN false THEN REPEAT(s, 1_000_000) ELSE s END never trips OOM, and
        //    TRY(REPEAT(s, 100_000_000)) yields NULL via recoverable Overflow (not OOM).
        let guard_schema = Arc::new(Schema::new(vec![
            Field::new("keep", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let guard_batch = RowVector::new(
            guard_schema.clone(),
            vec![
                Vector::new_constant(ScalarValue::Boolean(false), 16),
                Vector::new_constant(ScalarValue::Utf8("x".to_owned()), 16),
            ],
        )
        .unwrap();
        let case_expr = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(
                col("keep"),
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1_000_000_i64)]),
            )],
            else_expr: Some(Box::new(col("s"))),
            data_type: DataType::Utf8,
        };
        let try_expr = goose_ir::Expr::Try(Box::new(scalar_fn(
            ScalarFunc::Repeat,
            vec![col("s"), lit(100_000_000_i64)],
        )));
        let guard_pool = MemoryPool::new(8 << 20);
        let mut guard_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![
                SortExpr::new(case_expr, true, false),
                SortExpr::new(try_expr, true, false),
            ])),
            Some(guard_pool.clone()),
        );
        guard_topn.ingest(&guard_batch).unwrap();
        assert_eq!(
            guard_topn.heap.peek().unwrap().keys[1],
            ScalarValue::Null(DataType::Utf8)
        );
        drop(guard_topn);
        assert_eq!(guard_pool.reserved_bytes(), 0);

        // 4) LocalTopNState honours cancellation flag cleanly.
        let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut cancel_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)])),
            Some(MemoryPool::new(1 << 20)),
        )
        .with_cancellation(Some(cancel_flag));
        let cancel_err = cancel_topn.ingest(&nested_batch).unwrap_err();
        assert_eq!(cancel_err.code, ErrorCode::Cancelled);
    }

    #[test]
    fn live_eval_memory_round9_regressions() {
        use goose_ir::ErrorCode;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 1) TRY_CAST propagates MemoryLimitExceeded (never turns OOM into NULL) so adaptive
        //    slicing shrinks the batch and selects the true minimum 16 KiB row instead of 24 KiB.
        let try_cast_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("b", DataType::Binary, false),
        ]));
        let try_cast_batch = RowVector::new(
            try_cast_schema,
            vec![
                Vector::from_scalars(
                    &DataType::Int64,
                    &[
                        ScalarValue::Int64(1),
                        ScalarValue::Int64(2),
                        ScalarValue::Int64(3),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Binary,
                    &[
                        ScalarValue::Binary(vec![b'a'; 32 << 10]),
                        ScalarValue::Binary(vec![b'b'; 24 << 10]),
                        ScalarValue::Binary(vec![b'c'; 16 << 10]),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let try_cast_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::TryCast {
                expr: Box::new(col("b")),
                data_type: DataType::Utf8,
            }],
        );
        let try_cast_pool = MemoryPool::new(64 << 10);
        let mut try_cast_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(try_cast_expr, true, false)])),
            Some(try_cast_pool.clone()),
        );
        try_cast_topn.ingest(&try_cast_batch).unwrap();
        assert_eq!(
            try_cast_topn.heap.peek().unwrap().row[0],
            ScalarValue::Int64(3)
        );
        assert!(try_cast_pool.peak_bytes() <= 64 << 10);
        drop(try_cast_topn);
        assert_eq!(try_cast_pool.reserved_bytes(), 0);

        // 2) Bounded UTF-8 CASE returns MemoryLimitExceeded cleanly instead of panicking.
        let case_schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let case_batch = RowVector::new(
            case_schema.clone(),
            vec![
                Vector::from_scalars(
                    &DataType::Boolean,
                    &[
                        ScalarValue::Boolean(true),
                        ScalarValue::Boolean(false),
                        ScalarValue::Boolean(true),
                        ScalarValue::Boolean(false),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("x".repeat(64 << 10)),
                        ScalarValue::Utf8("y".repeat(64 << 10)),
                        ScalarValue::Utf8("z".repeat(64 << 10)),
                        ScalarValue::Utf8("w".repeat(64 << 10)),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let case_expr = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(col("flag"), col("s"))],
            else_expr: Some(Box::new(lit("fallback"))),
            data_type: DataType::Utf8,
        };
        let case_prog =
            goose_exec::expr_compile::ExprCompiler::compile_one(&case_expr, &case_schema, None)
                .unwrap();
        let case_pool = MemoryPool::new(32 << 10);
        let case_scope = case_pool.enter_eval_memory_scope();
        let case_err = case_prog
            .try_eval_one_trusted(&case_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(case_err.code, ErrorCode::MemoryLimitExceeded);
        drop(case_scope);
        assert_eq!(case_pool.reserved_bytes(), 0);

        // 3) Unreserved large literals do not deduct another node's live reservation.
        let lit_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let lit_batch = RowVector::new(
            lit_schema.clone(),
            vec![
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("a".repeat(32 << 10)),
                        ScalarValue::Utf8("b".repeat(32 << 10)),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let big_literal = "L".repeat(256 << 10);
        let rev_concat = scalar_fn(
            ScalarFunc::Reverse,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![col("s"), lit(big_literal)],
            )],
        );
        let lit_prog =
            goose_exec::expr_compile::ExprCompiler::compile_one(&rev_concat, &lit_schema, None)
                .unwrap();
        let lit_pool = MemoryPool::new(4 << 20);
        let lit_scope = lit_pool.enter_eval_memory_scope();
        let _out = lit_prog
            .try_eval_one_trusted(&lit_batch, None)
            .unwrap()
            .unwrap();
        // Output is 2 rows * (32 KiB + 256 KiB) = 576 KiB; held bytes must still cover it.
        assert!(lit_pool.reserved_bytes() >= 512 << 10);
        drop(lit_scope);
        assert_eq!(lit_pool.reserved_bytes(), 0);

        // 4) Mixed-type CONCAT(REPEAT(s, 65536), 42) streams under 8 MiB without 2 GiB
        //    Vec<ScalarValue>.
        let mix_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let mix_dict = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abcd".to_owned())])
                .unwrap()
                .to_flat(),
        );
        let mix_col = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&vec![0_u32; 8192]),
            values: mix_dict,
            nulls: None,
        });
        let mix_batch = RowVector::new(mix_schema, vec![mix_col]).unwrap();
        let mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65_536_i64)]),
                    lit(42_i64),
                ],
            )],
        );
        let mix_pool = MemoryPool::new(8 << 20);
        let mut mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(mix_expr, true, false)])),
            Some(mix_pool.clone()),
        );
        mix_topn.ingest(&mix_batch).unwrap();
        assert_eq!(
            mix_topn.heap.peek().unwrap().keys[0],
            ScalarValue::Int32(262_146)
        );
        assert!(mix_pool.peak_bytes() <= 8 << 20);
        drop(mix_topn);
        assert_eq!(mix_pool.reserved_bytes(), 0);

        // 4b) Non-dictionary mixed-type CONCAT(s, id) streams directly into StringViewBuilder
        //     without Vec<ScalarValue> accumulation and slices 32 MiB cleanly inside 8 MiB.
        let flat_mix_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let flat_mix_s = vec![ScalarValue::Utf8("x".repeat(128 << 10)); 256];
        let flat_mix_id: Vec<_> = (0..256_i64).map(ScalarValue::Int64).collect();
        let flat_mix_batch = RowVector::new(
            flat_mix_schema,
            vec![
                Vector::from_scalars(&DataType::Utf8, &flat_mix_s).unwrap(),
                Vector::from_scalars(&DataType::Int64, &flat_mix_id).unwrap(),
            ],
        )
        .unwrap();
        let flat_mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Concat, vec![col("s"), col("id")])],
        );
        let flat_mix_pool = MemoryPool::new(8 << 20);
        let mut flat_mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(flat_mix_expr, true, false)])),
            Some(flat_mix_pool.clone()),
        );
        flat_mix_topn.ingest(&flat_mix_batch).unwrap();
        assert!(flat_mix_pool.peak_bytes() <= 8 << 20);
        drop(flat_mix_topn);
        assert_eq!(flat_mix_pool.reserved_bytes(), 0);

        // 4c) Flat 2 GiB mixed CONCAT(REPEAT(s, 65536), id) rejects cleanly at 8 MiB (never
        //     allocating a 2 GiB Vec<ScalarValue>).
        let big_mix_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let big_mix_s = vec![ScalarValue::Utf8("abcd".to_owned()); 8192];
        let big_mix_id: Vec<_> = (0..8192_i64).map(ScalarValue::Int64).collect();
        let big_mix_batch = RowVector::new(
            big_mix_schema,
            vec![
                Vector::from_scalars(&DataType::Utf8, &big_mix_s).unwrap(),
                Vector::from_scalars(&DataType::Int64, &big_mix_id).unwrap(),
            ],
        )
        .unwrap();
        let big_mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65_536_i64)]),
                    col("id"),
                ],
            )],
        );
        let big_mix_pool = MemoryPool::new(8 << 20);
        let mut big_mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(big_mix_expr, true, false)])),
            Some(big_mix_pool.clone()),
        );
        let big_mix_err = big_mix_topn.ingest(&big_mix_batch).unwrap_err();
        assert_eq!(big_mix_err.code, ErrorCode::MemoryLimitExceeded);
        assert!(big_mix_pool.peak_bytes() <= 8 << 20);
        drop(big_mix_topn);
        assert_eq!(big_mix_pool.reserved_bytes(), 0);

        // 5) TRY recovery releases failed-attempt bytes and meters recovered strings cleanly.
        let try_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let try_s = vec![ScalarValue::Utf8("abcd".to_owned()); 16];
        let mut try_n = vec![ScalarValue::Int64(4096); 16];
        try_n[0] = ScalarValue::Int64(100_000_000); // recoverable Overflow -> NULL
        try_n[7] = ScalarValue::Int64(100_000_000);
        let try_batch = RowVector::new(
            try_schema,
            vec![
                Vector::from_scalars(&DataType::Utf8, &try_s).unwrap(),
                Vector::from_scalars(&DataType::Int64, &try_n).unwrap(),
            ],
        )
        .unwrap();
        let try_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::Try(Box::new(scalar_fn(
                ScalarFunc::Repeat,
                vec![col("s"), col("n")],
            )))],
        );
        let try_pool = MemoryPool::new(256 << 10);
        let mut try_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(try_expr, true, false)])),
            Some(try_pool.clone()),
        );
        try_topn.ingest(&try_batch).unwrap();
        assert_eq!(
            try_topn.heap.peek().unwrap().keys[0],
            ScalarValue::Int32(16_384)
        );
        assert!(try_pool.peak_bytes() <= 256 << 10);
        drop(try_topn);
        assert_eq!(try_pool.reserved_bytes(), 0);

        // 6) Inline string descriptors (`views + nulls`) are admitted on builder creation so
        //    262,144 inline `REPEAT('ab', 2)` rows slice inside a 1 MiB pool.
        let inline_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let inline_vals = vec![ScalarValue::Utf8("ab".to_owned()); 262_144];
        let inline_batch = RowVector::new(
            inline_schema,
            vec![Vector::from_scalars(&DataType::Utf8, &inline_vals).unwrap()],
        )
        .unwrap();
        let inline_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(2_i64)])],
        );
        let inline_pool = MemoryPool::new(1 << 20);
        let mut inline_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(inline_expr, true, false)])),
            Some(inline_pool.clone()),
        );
        inline_topn.ingest(&inline_batch).unwrap();
        assert!(inline_pool.peak_bytes() <= 1 << 20);
        drop(inline_topn);
        assert_eq!(inline_pool.reserved_bytes(), 0);

        // 7) TopN spill fallback (`sorting == true`) forwards cancellation into LocalSortState.
        let spill_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let spill_vals: Vec<_> = (0..256_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:08}")))
            .collect();
        let spill_batch = RowVector::new(
            spill_schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &spill_vals).unwrap()],
        )
        .unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let spill_rt: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(spill_dir.path()));
        let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let spill_pool = MemoryPool::new(16 << 10);
        let spill_progs = SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)]));
        let fallback_sort = LocalSortState::with_programs(
            spill_schema,
            spill_progs.clone(),
            1024,
            Some(spill_pool.clone()),
            Some(spill_rt),
            OperatorMetrics::new_arc(),
        );
        let mut spill_topn = LocalTopNState::new_with_pool(10_000, spill_progs, Some(spill_pool))
            .with_fallback(Some(fallback_sort))
            .with_cancellation(Some(cancel_flag.clone()));
        // Trigger spill fallback while uncancelled, then assert cancellation is enforced on
        // the `sorting == true` fallback path.
        spill_topn.ingest(&spill_batch).unwrap();
        assert!(spill_topn.sorting);
        cancel_flag.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = spill_topn.ingest(&spill_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::Cancelled);
    }

    fn eval_in_pool(
        expr: &goose_ir::Expr,
        columns: Vec<(&str, Vector)>,
        limit: usize,
    ) -> exn::Result<Vector, ExecError> {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, v)| Field::new(*name, v.data_type(), false))
                .collect(),
        ));
        let batch = RowVector::new(
            schema.clone(),
            columns.into_iter().map(|(_, v)| v).collect(),
        )
        .unwrap();
        let program =
            goose_exec::expr_compile::ExprCompiler::compile_one(expr, &schema, None).unwrap();
        let pool = MemoryPool::new(limit);
        let scope = pool.enter_eval_memory_scope();
        let result = program.try_eval_one_trusted(&batch, None).unwrap();
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
        result
    }

    #[test]
    fn suffix_broadcasts_share_storage_with_zero_index_overhead() {
        let schema = Arc::new(Schema::new(
            (0..100)
                .map(|i| Field::new(format!("s{i}"), DataType::Utf8, false))
                .collect(),
        ));
        let column = Vector::new_constant(ScalarValue::Utf8("text".into()), 100001);
        let batch = RowVector::new(schema, vec![column.clone(); 100]).unwrap();
        let pool = MemoryPool::new(400000);
        let (slice, lease) = spill_slice(&batch, 1, 100000, Some(&pool)).unwrap();
        assert_eq!(lease.bytes(), 0);
        let Vector::Constant(orig) = &column else {
            panic!("expected constant");
        };
        for i in [0, 99] {
            let Vector::Constant(sliced) = slice.column(i) else {
                panic!("expected constant broadcast");
            };
            assert!(sliced.shares_storage(orig));
            assert_eq!(sliced.len, 100000);
        }
        drop((slice, lease));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn suffix_spill_chunks_large_broadcasts_under_tight_pool() {
        let rows = 50_000_usize;
        let fetch = 1_000_usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s0", DataType::Utf8, false),
            Field::new("s1", DataType::Utf8, false),
            Field::new("s2", DataType::Utf8, false),
            Field::new("s3", DataType::Utf8, false),
        ]));
        let keys = Vector::from_scalars(
            &DataType::Int64,
            &(0..rows as i64)
                .rev()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let text = Vector::new_constant(ScalarValue::Utf8("text".into()), rows);
        let batch = RowVector::new(
            schema.clone(),
            vec![keys, text.clone(), text.clone(), text.clone(), text],
        )
        .unwrap();
        let sort_exprs = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let programs = SortPrograms::new(sort_exprs.clone());

        // Pool smaller than `4 * rows` (200 KiB) so slicing the entire remaining suffix at once
        // would fail OOM; chunked fallback suffix ingestion must spill and finish cleanly.
        let limit = 128 << 10;
        let pool = MemoryPool::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::with_programs(
            schema.clone(),
            programs.clone(),
            1_024,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut topn = LocalTopNState::new_with_pool(fetch, programs, Some(pool.clone()))
            .with_fallback(Some(fallback));
        topn.ingest(&batch).unwrap();
        assert!(topn.sorting);
        let stream = merge_topn_states(
            vec![topn],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 256,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut out = Vec::new();
        while let Some(b) = stream.next_batch().unwrap() {
            for r in 0..b.num_rows {
                match b.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) => out.push(v),
                    other => panic!("unexpected scalar: {other:?}"),
                }
            }
        }
        assert_eq!(out, (0..fetch as i64).collect::<Vec<_>>());
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn compiled_case_admits_fixed_width_intermediate_before_selection() {
        use goose_ir::Expr;
        use goose_ir::col;
        use goose_ir::lit;

        let n = 1_000_000;
        let keep = Vector::Flat(FlatVector::Boolean {
            values: goose_vector::Bitmap::from_bools(
                &(0..n).map(|i| i % 2 == 0).collect::<Vec<_>>(),
            ),
            nulls: None,
        });
        let x = Vector::Flat(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        });
        let case = Expr::Case {
            operand: None,
            when_then: vec![(col("keep"), col("x"))],
            else_expr: Some(Box::new(lit(0_i64))),
            data_type: DataType::Int64,
        };
        // Register-tile evaluation fuses `IS NOT NULL(CASE ...)` without materializing an 8 MiB
        // intermediate Int64 column, fitting cleanly inside 1 MiB.
        let expr = Expr::IsNotNull(Box::new(case));
        let out = eval_in_pool(&expr, vec![("keep", keep), ("x", x)], 1 << 20).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
    }

    #[test]
    fn case_admits_decoded_variants_and_releases_predicate_gathers() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let array = |c: &str| {
            Vector::new_constant(
                ScalarValue::Variant(
                    goose_ir::variant::parse_json(&format!(r#"["{}"]"#, c.repeat(128 << 10)))
                        .unwrap(),
                ),
                8192,
            )
        };
        let keep = Vector::from_scalars(
            &DataType::Boolean,
            &(0..8192)
                .map(|i| ScalarValue::Boolean(i % 2 == 0))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        for (fallback, expected_else_len) in [
            (col("b"), 1_i64),
            (
                Expr::Literal(ScalarValue::Variant(
                    goose_ir::variant::parse_json("[]").unwrap(),
                )),
                0_i64,
            ),
        ] {
            let case = Expr::Case {
                operand: None,
                when_then: vec![(col("keep"), col("a"))],
                else_expr: Some(Box::new(fallback)),
                data_type: DataType::Variant,
            };
            let expr = scalar_fn(ScalarFunc::ArrayLength, vec![case]);
            // Direct CASE scatter deduplicates broadcast Variant constants in the output arena,
            // so 8192 rows of two 128 KiB constants fit within 1 MiB while still failing when
            // the pool cannot hold the deduplicated arena + final aligned copy (256 KiB).
            let out = eval_in_pool(
                &expr,
                vec![("keep", keep.clone()), ("a", array("a")), ("b", array("b"))],
                1 << 20,
            )
            .unwrap();
            assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
            assert_eq!(out.get_scalar(1), ScalarValue::Int64(expected_else_len));
            let err = eval_in_pool(
                &expr,
                vec![("keep", keep.clone()), ("a", array("a")), ("b", array("b"))],
                256 << 10,
            )
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        }

        // Distinct per-row Variant payloads (4096 * ~3 KiB > 8 MiB) still fail admission at 8 MiB.
        let distinct_variants = Vector::from_scalars(
            &DataType::Variant,
            &(0..8192)
                .map(|i| {
                    ScalarValue::Variant(
                        goose_ir::variant::parse_json(&format!(
                            r#"["{i:06}-{}"]"#,
                            "x".repeat(3072)
                        ))
                        .unwrap(),
                    )
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let distinct_case = Expr::Case {
            operand: None,
            when_then: vec![(col("keep"), col("a"))],
            else_expr: Some(Box::new(Expr::Literal(ScalarValue::Variant(
                goose_ir::variant::parse_json("[]").unwrap(),
            )))),
            data_type: DataType::Variant,
        };
        // Tile-fused `ARRAY_LENGTH(CASE ...)` evaluates 64-row tiles without materializing all
        // 4,096 distinct 3 KiB Variant payloads simultaneously, fitting cleanly within 8 MiB.
        let out = eval_in_pool(
            &scalar_fn(ScalarFunc::ArrayLength, vec![distinct_case]),
            vec![("keep", keep), ("a", distinct_variants)],
            8 << 20,
        )
        .unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
        assert_eq!(out.get_scalar(1), ScalarValue::Int64(0));

        let case = Expr::Case {
            operand: None,
            when_then: vec![(col("k").eq(lit(0_i64)), lit(1_i64)); 41],
            else_expr: Some(Box::new(lit(2_i64))),
            data_type: DataType::Int64,
        };
        let values = (0..4096).map(ScalarValue::Int64).collect::<Vec<_>>();
        let input = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let out = eval_in_pool(&case, vec![("k", input)], 1 << 20).unwrap();
        assert_eq!(out.get_scalar(4095), ScalarValue::Int64(2));
    }

    #[test]
    fn recovery_parses_a_gathered_json_broadcast_once() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let json = Vector::new_constant(
            ScalarValue::Utf8(format!(r#"["{}"]"#, "x".repeat(65536))),
            2048,
        );
        let mut values = vec![ScalarValue::Int64(1); 2048];
        values[0] = ScalarValue::Int64(0);
        let d = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let parsed = scalar_fn(ScalarFunc::ParseJson, vec![col("s")]);
        let len = scalar_fn(ScalarFunc::ArrayLength, vec![parsed]);
        let expr = Expr::Try(Box::new(binary(
            len,
            BinaryOp::Add,
            binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
        )));
        let out = eval_in_pool(&expr, vec![("s", json), ("d", d)], 8 << 20).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(2047), ScalarValue::Int64(2));
    }

    #[test]
    fn try_replace_checks_overflow_before_admitting_scratch() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let replacement = scalar_fn(ScalarFunc::Repeat, vec![lit("a"), lit(2048_i64)]);
        let expr = goose_ir::Expr::Try(Box::new(scalar_fn(
            ScalarFunc::Replace,
            vec![col("s"), lit("x"), replacement],
        )));
        let eval = |n| {
            let input = Vector::new_constant(ScalarValue::Utf8("x".repeat(n)), 1);
            eval_in_pool(&expr, vec![("s", input)], 5 << 20)
        };
        assert!(eval(9000).unwrap().is_null(0));
        assert_eq!(eval(3072).unwrap_err().code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn to_json_admits_decimal_expansion_before_formatting() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let array = format!("[{}]", vec!["1e-300"; 1024].join(","));
        let value = ScalarValue::Variant(goose_ir::variant::parse_json(&array).unwrap());
        let json = scalar_fn(ScalarFunc::ToJson, vec![col("v")]);
        let length = scalar_fn(ScalarFunc::Length, vec![json]);
        for input in [
            Vector::new_constant(value.clone(), 1),
            Vector::from_scalars(&DataType::Variant, &[value]).unwrap(),
        ] {
            assert_eq!(
                eval_in_pool(&length, vec![("v", input)], 256 << 10)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }
    }

    #[test]
    fn regex_replacement_and_validation_respect_tight_budgets() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let replace = scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("x"), lit("xx"), lit("g")],
        );
        let s = Vector::new_constant(ScalarValue::Utf8("x".repeat(4 << 20)), 1);
        assert_eq!(
            eval_in_pool(&replace, vec![("s", s)], 5 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        let overflow = Expr::Try(Box::new(scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("x"), lit("a".repeat(2048)), lit("g")],
        )));
        let s = Vector::new_constant(ScalarValue::Utf8("x".repeat(9000)), 1);
        assert!(
            eval_in_pool(&overflow, vec![("s", s)], 5 << 20)
                .unwrap()
                .is_null(0)
        );
        let expr = Expr::Try(Box::new(scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), col("p")],
        )));
        let p =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".repeat(4097))]).unwrap();
        let s = Vector::new_constant(ScalarValue::Utf8("a".into()), 1);
        assert!(
            eval_in_pool(&expr, vec![("s", s), ("p", p)], 1 << 20)
                .unwrap()
                .is_null(0)
        );
    }

    #[test]
    fn json_paths_binary_formatting_and_result_copies_are_admitted() {
        use goose_ir::ScalarFunc;
        use goose_ir::VariantValue;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let path = Vector::from_scalars(
            &DataType::Utf8,
            &[ScalarValue::Utf8("$".to_owned() + &".a".repeat(500000))],
        )
        .unwrap();
        let scalar = scalar_fn(ScalarFunc::JsonExtractScalar, vec![col("v"), col("p")]);
        let json = Vector::new_constant(ScalarValue::Utf8("0".into()), 1);
        assert_eq!(
            eval_in_pool(&scalar, vec![("v", json), ("p", path)], 2 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        for (func, value) in [
            (
                ScalarFunc::JsonExtractScalar,
                VariantValue::binary(&vec![0; 1 << 20]).unwrap(),
            ),
            (
                ScalarFunc::JsonExtract,
                VariantValue::string(&"x".repeat(2 << 20)).unwrap(),
            ),
        ] {
            let input = Vector::new_constant(ScalarValue::Variant(value), 1);
            let extract = scalar_fn(func, vec![col("v"), lit("$")]);
            assert_eq!(
                eval_in_pool(&extract, vec![("v", input)], 1 << 20)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }
    }

    #[test]
    fn variant_display_measures_decimal_expansion_and_quoted_paths() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let array = format!("[{}]", vec!["1e-300"; 1024].join(","));
        let value = ScalarValue::Variant(goose_ir::variant::parse_json(&array).unwrap());
        let display = scalar_fn(ScalarFunc::JsonExtractString, vec![col("v"), lit("$")]);
        for input in [
            Vector::new_constant(value.clone(), 1),
            Vector::from_scalars(&DataType::Variant, &[value]).unwrap(),
        ] {
            assert_eq!(
                eval_in_pool(&display, vec![("v", input)], 256 << 10)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }

        let dots = ".".repeat(65536);
        let obj = goose_ir::variant::parse_json(&format!(r#"{{"{dots}":7}}"#)).unwrap();
        let extract = scalar_fn(ScalarFunc::JsonExtractScalar, vec![col("v"), col("p")]);
        for quote in ['\'', '"'] {
            let path = ScalarValue::Utf8(format!("$[{quote}{dots}{quote}]"));
            let columns = vec![
                (
                    "v",
                    Vector::new_constant(ScalarValue::Variant(obj.clone()), 1),
                ),
                ("p", Vector::from_scalars(&DataType::Utf8, &[path]).unwrap()),
            ];
            assert_eq!(
                eval_in_pool(&extract, columns, 256 << 10)
                    .unwrap()
                    .get_scalar(0),
                ScalarValue::Utf8("7".into())
            );
        }
    }

    #[test]
    fn dynamic_extract_evicts_idle_patterns_for_output() {
        let expr = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::RegexpExtract,
            vec![goose_ir::col("s"), goose_ir::col("p")],
        );
        let strings = |a: &str, b: &str| {
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Utf8(a.into()), ScalarValue::Utf8(b.into())],
            )
            .unwrap()
        };
        let large = "b".repeat(2 << 20);
        let columns = vec![("s", strings("a", &large)), ("p", strings("a+", "b+"))];
        let result = eval_in_pool(&expr, columns, 9 << 20).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Utf8("a".into()));
        assert_eq!(result.get_scalar(1), ScalarValue::Utf8(large));
    }

    #[test]
    fn dynamic_patterns_are_admitted_and_evicted() {
        let expr = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::RegexpMatches,
            vec![goose_ir::col("s"), goose_ir::col("p")],
        );
        let columns = || {
            vec![
                ("s", Vector::new_constant(ScalarValue::Utf8("a".into()), 3)),
                (
                    "p",
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[1000, 2000, 3000].map(|n| ScalarValue::Utf8(format!("[ab]{{{n}}}"))),
                    )
                    .unwrap(),
                ),
            ]
        };
        assert_eq!(
            eval_in_pool(&expr, columns(), 1 << 20).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        let result = eval_in_pool(&expr, columns(), 5 << 20).unwrap();
        assert_eq!(result.get_scalar(2), ScalarValue::Boolean(false));
    }

    #[test]
    fn variant_admission_tracks_parser_and_selected_output() {
        use goose_ir::ScalarFunc::*;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let flat = |s| Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s)]).unwrap();
        let json = flat(format!("[{}0]", "0,".repeat(500000)));
        let extract = scalar_fn(JsonExtractScalar, vec![col("s"), lit("$[0]")]);
        assert_eq!(
            eval_in_pool(&extract, vec![("s", json)], 2 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );

        let payload = "x".repeat(4 << 20);
        for (text, expr) in [
            (
                format!(r#"{{"k":"{payload}"}}"#),
                scalar_fn(ObjectKeys, vec![col("v")]),
            ),
            (
                format!(r#"["{payload}"]"#),
                scalar_fn(ArraySlice, vec![col("v"), lit(2_i64), lit(1_i64)]),
            ),
        ] {
            let v = ScalarValue::Variant(goose_ir::variant::parse_json(&text).unwrap());
            let flat = Vector::from_scalars(&DataType::Variant, std::slice::from_ref(&v)).unwrap();
            for input in [flat, Vector::new_constant(v, 1)] {
                let output = eval_in_pool(&expr, vec![("v", input)], 1 << 20).unwrap();
                assert!(output.variant_at(0).unwrap().as_array().unwrap().len() <= 1);
            }
        }
        let split = goose_ir::Expr::Try(Box::new(scalar_fn(StringSplit, vec![col("s"), lit("")])));
        let input = flat("x".repeat(1_400_000));
        assert!(
            eval_in_pool(&split, vec![("s", input)], 128 << 20)
                .unwrap()
                .is_null(0)
        );
    }

    #[test]
    fn try_recovery_borrows_unused_constant_payloads() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::col;
        use goose_ir::lit;

        let expr = Expr::Try(Box::new(Expr::Case {
            operand: None,
            when_then: vec![(
                col("keep"),
                goose_ir::scalar_fn(goose_ir::ScalarFunc::Length, vec![col("s")]),
            )],
            else_expr: Some(Box::new(goose_ir::binary(
                lit(1_i64),
                BinaryOp::IntDiv,
                col("d"),
            ))),
            data_type: DataType::Int64,
        }));
        let schema = Arc::new(Schema::new(vec![
            Field::new("keep", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let source = Vector::new_constant(ScalarValue::Utf8("x".repeat(8 << 20)), 4);
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::new_constant(ScalarValue::Boolean(false), 4),
                source.clone(),
                Vector::from_scalars(&DataType::Int64, &[1, 0, 1, 1].map(ScalarValue::Int64))
                    .unwrap(),
            ],
        )
        .unwrap();
        let program =
            goose_exec::expr_compile::ExprCompiler::compile_one(&expr, &schema, None).unwrap();
        let pool = MemoryPool::new(1 << 20);
        let _scope = pool.enter_eval_memory_scope();
        let subset = batch.gather_selected(&[1], &[1, 3]).unwrap();
        assert!(matches!(subset.column(0), Vector::Constant(_)));
        assert!(subset.column(0).shares_storage(&source));
        for out in [
            goose_exec::test_utils::expr_compile::eval_expr(&expr, &batch),
            program.try_eval_one_trusted(&batch, None).unwrap(),
        ] {
            let out = out.unwrap();
            assert!(out.is_null(1));
            assert_eq!(out.get_scalar(3), ScalarValue::Int64(1));
        }
    }

    #[test]
    fn shared_inputs_retain_only_allocations_still_in_use() {
        use goose_ir::ScalarFunc::*;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let text =
            || Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap();
        let repeat = scalar_fn(Repeat, vec![col("s"), lit(1_048_576_i64)]);
        let concat = scalar_fn(
            Concat,
            vec![
                scalar_fn(NullIf, vec![repeat.clone(), lit("")]),
                scalar_fn(Left, vec![repeat.clone(), lit(0_i64)]),
            ],
        );
        // REPEAT (1 MiB) fits, and direct-write CONCAT avoids a scratch copy so 2.5 MiB fits,
        // while 1.5 MiB still rejects when REPEAT's aliased result and CONCAT's output coexist.
        eval_in_pool(&concat, vec![("s", text())], 5 << 19).unwrap();
        let err = eval_in_pool(&concat, vec![("s", text())], 3 << 19).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);

        let dict = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(text().to_flat()),
            indices: goose_vector::AlignedBuffer::new_filled(0, 32),
            nulls: None,
        });
        let reverse = scalar_fn(Reverse, vec![scalar_fn(Upper, vec![repeat])]);
        eval_in_pool(&reverse, vec![("s", dict)], 7 << 19).unwrap();

        let constant = Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 1);
        let upper = scalar_fn(Upper, vec![scalar_fn(Lower, vec![col("s")])]);
        let err = eval_in_pool(&upper, vec![("s", constant)], 3 << 19).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn mixed_concat_borrows_repeated_binary_constants() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let flat =
            |n| Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(1); n]).unwrap();
        let dict = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(flat(1).to_flat()),
            indices: goose_vector::AlignedBuffer::new_filled(0, 4),
            nulls: None,
        });
        let mut args = vec![col("id")];
        args.extend(std::iter::repeat_n(col("b"), 64));
        let expr = scalar_fn(ScalarFunc::Concat, args);
        for id in [
            flat(4),
            Vector::new_constant(ScalarValue::Int64(1), 4),
            dict,
        ] {
            let binary = Vector::new_constant(ScalarValue::Binary(vec![1; 8 << 20]), 4);
            let err = eval_in_pool(&expr, vec![("id", id), ("b", binary)], 1 << 20).unwrap_err();
            assert!(matches!(
                err.code,
                ErrorCode::Overflow | ErrorCode::MemoryLimitExceeded
            ));
        }
    }

    #[test]
    fn try_concat_checks_overflow_before_scratch_admission() {
        let s = Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".repeat(16 << 20))])
            .unwrap();
        let concat = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Concat,
            vec![goose_ir::col("s"), goose_ir::lit("!")],
        );
        let result = eval_in_pool(
            &goose_ir::Expr::Try(Box::new(concat)),
            vec![("s", s)],
            8 << 20,
        )
        .unwrap();
        assert!(result.is_null(0));
    }

    #[test]
    fn dag_charges_only_referenced_allocation_tables() {
        let fragmented = Vector::Flat(FlatVector::Utf8 {
            views: goose_vector::AlignedBuffer::new_filled(
                goose_vector::StringView::new_out_of_line(&[0u8; 16], 0, 0),
                1,
            ),
            buffers: Arc::new(
                (0..65536)
                    .map(|_| goose_vector::StringBuffer::from(vec![0; 16]))
                    .collect(),
            ),
            nulls: None,
            is_ascii: true,
        });
        let case = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(goose_ir::col("keep"), goose_ir::col("s"))],
            else_expr: Some(Box::new(goose_ir::col("t"))),
            data_type: DataType::Utf8,
        };
        let keep = Vector::from_scalars(
            &DataType::Boolean,
            &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
        )
        .unwrap();
        let strings = fragmented.take_shared(&[0, 0]);
        let parts = [
            fragmented.clone(),
            Vector::new_constant(ScalarValue::Utf8("v".into()), 1),
        ];
        assert!(
            goose_exec::test_utils::operators::window::concat_workspace_bytes(&parts) > 1 << 20
        );
        // Direct CASE byte-view scatter clones only referenced `StringBuffer` handles (1 buffer,
        // ignoring the 65,535 unreferenced slabs on `s`), while referencing 32,768 distinct slabs
        // exceeds 1 MiB and fails admission.
        let out = eval_in_pool(
            &case,
            vec![
                ("keep", keep),
                ("s", strings),
                ("t", Vector::new_constant(ScalarValue::Utf8("v".into()), 2)),
            ],
            1 << 20,
        )
        .unwrap();
        let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = &out else {
            panic!("expected FlatVector::Utf8 from CASE");
        };
        assert_eq!(buffers.len(), 1);

        let many_referenced = Vector::Flat(FlatVector::Utf8 {
            views: goose_vector::AlignedBuffer::from_fn(32_768, |i| {
                goose_vector::StringView::new_out_of_line(&[0u8; 16], i as u32, 0)
            }),
            buffers: match &fragmented {
                Vector::Flat(FlatVector::Utf8 { buffers, .. }) => Arc::clone(buffers),
                _ => unreachable!(),
            },
            nulls: None,
            is_ascii: true,
        });
        let many_keep = Vector::from_scalars(
            &DataType::Boolean,
            &(0..32_768)
                .map(|i| ScalarValue::Boolean(i != 32_767))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let err = eval_in_pool(
            &case,
            vec![
                ("keep", many_keep),
                ("s", many_referenced),
                (
                    "t",
                    Vector::new_constant(ScalarValue::Utf8("v".into()), 32_768),
                ),
            ],
            1 << 20,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        let columns = || {
            vec![
                ("s", fragmented.clone()),
                ("id", Vector::new_constant(ScalarValue::Int64(1), 1)),
            ]
        };
        // Bare leaf column references skip `LiveAllocations` altogether (zero scratch).
        eval_in_pool(&goose_ir::col("s"), columns(), 1 << 20).unwrap();
        // Non-leaf blocks only charge allocation tracking for referenced slots.
        eval_in_pool(
            &goose_ir::col("id").eq(goose_ir::lit(1i64)),
            columns(),
            1 << 20,
        )
        .unwrap();
        // Tile evaluation reads row 0 directly without building a per-buffer allocation table.
        let out = eval_in_pool(
            &goose_ir::col("s").eq(goose_ir::lit("")),
            columns(),
            1 << 20,
        )
        .unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
    }

    #[test]
    fn concat_borrows_masked_broadcasts_and_preflights_flat_rows() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let mask = goose_vector::Bitmap::from_bools(&[true, false]);
        let masked = Vector::new_constant(ScalarValue::Utf8("x".repeat(8 << 20)), 2)
            .with_active_rows(Some(&mask))
            .unwrap();
        let concat = scalar_fn(ScalarFunc::Concat, vec![col("s"); 64]);
        let err = eval_in_pool(&concat, vec![("s", masked)], 1 << 20).unwrap_err();
        assert_eq!(err.code, ErrorCode::Overflow);
        let flat = |s| Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s)]).unwrap();
        for func in [ScalarFunc::Concat, ScalarFunc::ConcatWs] {
            let mut args = vec![col("a"), col("b"), col("c")];
            if func == ScalarFunc::ConcatWs {
                args.insert(0, col("c"));
            }
            let expr = goose_ir::Expr::Try(Box::new(scalar_fn(func, args)));
            let columns = vec![
                ("a", flat("x".repeat(16 << 20))),
                ("b", flat("!".into())),
                ("c", flat(String::new())),
            ];
            assert!(eval_in_pool(&expr, columns, 8 << 20).unwrap().is_null(0));
        }
    }

    #[test]
    fn variant_builders_admit_rows_before_parsing_or_expansion() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let series = scalar_fn(
            ScalarFunc::GenerateSeries,
            vec![col("n"), lit(1_000_000_i64)],
        );
        let one = Vector::new_constant(ScalarValue::Int64(1), 1);
        assert_eq!(
            eval_in_pool(&series, vec![("n", one)], 1 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        for end in ["1]", "?"] {
            let s = ScalarValue::Utf8(format!("[{}{end}", "1,".repeat(100_000)));
            let flat = Vector::from_scalars(&DataType::Utf8, std::slice::from_ref(&s)).unwrap();
            for input in [flat, Vector::new_constant(s, 1)] {
                let parse = scalar_fn(ScalarFunc::TryParseJson, vec![col("s")]);
                let err = eval_in_pool(&parse, vec![("s", input)], 1 << 20).unwrap_err();
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
            }
        }
    }

    #[test]
    fn flattened_keys_release_temporary_broadcasts() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let source = Vector::new_constant(ScalarValue::Utf8("a".repeat(1 << 20)), 2);
        let batch = RowVector::new(schema, vec![source.clone()]).unwrap();
        let key = goose_ir::scalar_fn(goose_ir::ScalarFunc::Upper, vec![goose_ir::col("s")]);
        let programs = SortPrograms::new(Arc::new(vec![SortExpr::new(key, true, false)]));
        let mut memory = MemoryReservation::new(Some(MemoryPool::new(3 << 20)), "sort");
        let keys = programs
            .flat(&batch, 1, &mut memory, 0, input_allocations(&batch))
            .unwrap();
        assert!(memory.bytes() < 2 << 20);
        assert_eq!(keys[0].len(), 2);
        let (slice, _charge) = spill_slice(&batch, 1, 1, memory.pool()).unwrap();
        let (Vector::Constant(sliced), Vector::Constant(orig)) = (slice.column(0), &source) else {
            panic!("expected shared constant broadcast")
        };
        assert!(sliced.shares_storage(orig));
    }

    #[test]
    fn try_recovery_admits_decoded_variant_rows() {
        let values = [
            ScalarValue::Utf8("{".into()),
            ScalarValue::Utf8(format!("\"{}\"", "x".repeat(256 << 10))),
        ];
        let parse = goose_ir::scalar_fn(goose_ir::ScalarFunc::ParseJson, vec![goose_ir::col("s")]);
        let expr = goose_ir::Expr::Try(Box::new(parse));
        for malformed in [0, 8191] {
            let dict = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(
                    Vector::from_scalars(&DataType::Utf8, &values)
                        .unwrap()
                        .to_flat(),
                ),
                indices: goose_vector::AlignedBuffer::from_fn(8192, |i| u32::from(i != malformed)),
                nulls: None,
            });
            let out = eval_in_pool(&expr, vec![("s", dict)], 8 << 20).unwrap();
            assert!(out.is_null(malformed));
            assert!(!out.is_null(if malformed == 0 { 1 } else { 0 }));
        }

        // Rebuilding the final arena needs admission while the recovered rows are live.
        let value = goose_ir::variant::parse_json("42").unwrap();
        let bytes = 2 * size_of::<goose_vector::VariantSlice>() + value.as_bytes().len() + 1;
        let rows = [
            ScalarValue::Variant(value),
            ScalarValue::Null(DataType::Variant),
        ];
        let pool = MemoryPool::new(bytes);
        let scope = pool.enter_eval_memory_scope();
        let out = Vector::from_scalars(&DataType::Variant, &rows).unwrap();
        assert_eq!(pool.reserved_bytes(), bytes);
        assert_eq!(out.get_scalar(0), rows[0]);
        assert!(out.is_null(1));
        assert!(Vector::from_scalars(&DataType::Variant, &rows).is_err());
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn flattening_uses_prepaid_space_and_charges_masked_constant_payload_once() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let mask = goose_vector::Bitmap::from_bools(&[true, false]);
        let value = Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 2)
            .with_active_rows(Some(&mask))
            .unwrap();
        // Masked constants back a 1-entry FlatVector dictionary whose string slab is shared
        // zero-copy on flatten, so only the descriptor views and validity byte are needed.
        let required = descriptor_bytes(&DataType::Utf8, 2) + 1;
        assert_eq!(
            goose_exec::test_utils::operators::window::flatten_workspace_bytes(&value),
            required
        );
        let batch = RowVector::new(schema, vec![value]).unwrap();
        let flatten = |limit: usize| {
            let key = goose_ir::col("s");
            let cache =
                goose_exec::expr_compile::ExprCompiler::compile_one(&key, &batch.schema, None)
                    .unwrap()
                    .approx_memory_bytes();
            let programs = SortPrograms::new(Arc::new(vec![SortExpr::new(key, true, false)]));
            let pool = MemoryPool::new(limit + cache);
            let mut reservation = MemoryReservation::new(Some(pool), "sort");
            reservation.try_grow(8 * batch.num_rows).unwrap();
            programs.flat(&batch, 1, &mut reservation, 0, input_allocations(&batch))
        };
        assert_eq!(
            flatten(required - 1).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        // The flattened views occupy a minimum-sized slab and reuse the validity mask.
        assert_eq!(
            flatten(511).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        let keys = flatten(512).unwrap();
        assert!(!keys[0].is_null(0));
        assert!(keys[0].is_null(1));
    }

    #[test]
    fn borrowed_key_releases_prepaid_space_for_later_computation() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let strings = Vector::from_scalars(
            &DataType::Utf8,
            &vec![ScalarValue::Utf8("abc".into()); 10_000],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![strings]).unwrap();
        let key = goose_ir::col("s");
        let upper = goose_ir::scalar_fn(goose_ir::ScalarFunc::Upper, vec![key.clone()]);
        let programs = SortPrograms::new(Arc::new(vec![
            SortExpr::new(key, true, false),
            SortExpr::new(upper, true, false),
        ]));
        let mut reservation = MemoryReservation::new(Some(MemoryPool::new(200_000)), "sort");
        reservation.try_grow(160_000).unwrap();
        let keys = programs
            .flat(&batch, 1, &mut reservation, 0, input_allocations(&batch))
            .unwrap();
        assert_eq!(keys[1].get_scalar(9999), ScalarValue::Utf8("ABC".into()));
    }

    #[test]
    fn live_eval_memory_round10_regressions() {
        use goose_ir::BinaryOp;
        use goose_ir::ErrorCode;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 1) Shared backing buffers (NULLIF returning a new Arc sharing REPEAT's buffers) keep
        //    their reservation alive until REVERSE finishes.
        let nullif_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let nullif_batch = RowVector::new(
            nullif_schema.clone(),
            vec![
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("abcd".to_owned()),
                        ScalarValue::Utf8("efgh".to_owned()),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let rev_nullif = scalar_fn(
            ScalarFunc::Reverse,
            vec![scalar_fn(
                ScalarFunc::NullIf,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(32_768_i64)]),
                    lit(""),
                ],
            )],
        );
        let nullif_prog =
            goose_exec::expr_compile::ExprCompiler::compile_one(&rev_nullif, &nullif_schema, None)
                .unwrap();
        // REPEAT produces 2 * 128 KiB = 256 KiB; REVERSE needs another 256 KiB concurrently
        // (+ 128 KiB scratch = 640 KiB total), so a 512 KiB pool MUST fail with OOM.
        let tight_pool = MemoryPool::new(512 << 10);
        let tight_scope = tight_pool.enter_eval_memory_scope();
        let err = nullif_prog
            .try_eval_one_trusted(&nullif_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        drop(tight_scope);
        assert_eq!(tight_pool.reserved_bytes(), 0);

        // 2) Mixed CONCAT(binary_col, 42) borrows binary directly and enforces output/memory limits
        //    before allocating hex scratch.
        let bin_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Binary, false)]));
        let big_bin_batch = RowVector::new(
            bin_schema.clone(),
            vec![
                Vector::from_scalars(
                    &DataType::Binary,
                    &[ScalarValue::Binary(vec![0xab; 10 << 20])],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let bin_concat = scalar_fn(ScalarFunc::Concat, vec![col("b"), lit(42_i64)]);
        let bin_prog =
            goose_exec::expr_compile::ExprCompiler::compile_one(&bin_concat, &bin_schema, None)
                .unwrap();
        let bin_pool = MemoryPool::new(1 << 20);
        let bin_scope = bin_pool.enter_eval_memory_scope();
        let bin_err = bin_prog
            .try_eval_one_trusted(&big_bin_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(bin_err.code, ErrorCode::Overflow);
        assert!(bin_pool.peak_bytes() <= 1 << 20);
        drop(bin_scope);
        assert_eq!(bin_pool.reserved_bytes(), 0);

        let med_bin_batch = RowVector::new(
            bin_schema,
            vec![
                Vector::from_scalars(
                    &DataType::Binary,
                    &[ScalarValue::Binary(vec![0xab; 1 << 20])],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let med_pool = MemoryPool::new(512 << 10);
        let med_scope = med_pool.enter_eval_memory_scope();
        let med_err = bin_prog
            .try_eval_one_trusted(&med_bin_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(med_err.code, ErrorCode::MemoryLimitExceeded);
        drop(med_scope);
        assert_eq!(med_pool.reserved_bytes(), 0);

        // 3) TRY recovery reserves rows + ScalarValue workspace before allocating on 262,144 rows.
        let try_div_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)]));
        let mut div_vals = vec![ScalarValue::Int64(1); 262_144];
        div_vals[100_000] = ScalarValue::Int64(0);
        let try_div_batch = RowVector::new(
            try_div_schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &div_vals).unwrap()],
        )
        .unwrap();
        let try_div_expr =
            goose_ir::Expr::Try(Box::new(binary(lit(1_i64), BinaryOp::IntDiv, col("d"))));
        let try_div_prog = goose_exec::expr_compile::ExprCompiler::compile_one(
            &try_div_expr,
            &try_div_schema,
            None,
        )
        .unwrap();
        let try_div_pool = MemoryPool::new(1 << 20);
        let try_div_scope = try_div_pool.enter_eval_memory_scope();
        let try_div_err = try_div_prog
            .try_eval_one_trusted(&try_div_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(try_div_err.code, ErrorCode::MemoryLimitExceeded);
        drop(try_div_scope);
        assert_eq!(try_div_pool.reserved_bytes(), 0);

        // 4) HEX and UPPER meter scratch before growth.
        let scratch_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let scratch_batch = RowVector::new(
            scratch_schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".repeat(1 << 20))])
                    .unwrap(),
            ],
        )
        .unwrap();
        for func in [ScalarFunc::Hex, ScalarFunc::Upper] {
            let expr = scalar_fn(func, vec![col("s")]);
            let prog =
                goose_exec::expr_compile::ExprCompiler::compile_one(&expr, &scratch_schema, None)
                    .unwrap();
            let p = MemoryPool::new(512 << 10);
            let sc = p.enter_eval_memory_scope();
            let e = prog
                .try_eval_one_trusted(&scratch_batch, None)
                .unwrap()
                .unwrap_err();
            assert_eq!(e.code, ErrorCode::MemoryLimitExceeded);
            drop(sc);
            assert_eq!(p.reserved_bytes(), 0);
        }

        // 5) TRY_CAST counts as 0 extra fallible ops so `LENGTH(TRY_CAST(REPEAT(s, 1024) AS
        //    BINARY))` adaptively slices 4,096 4-byte rows (16 MiB raw) cleanly inside a 2 MiB
        //    pool.
        let tc_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let tc_vals: Vec<_> = (0..4096_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let tc_batch = RowVector::new(
            tc_schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &tc_vals).unwrap()],
        )
        .unwrap();
        let tc_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::TryCast {
                expr: Box::new(scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])),
                data_type: DataType::Binary,
            }],
        );
        assert_eq!(count_fallible_ops(&tc_expr, &tc_schema), 1);
        let tc_pool = MemoryPool::new(2 << 20);
        let mut tc_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(tc_expr, true, false)])),
            Some(tc_pool.clone()),
        );
        tc_topn.ingest(&tc_batch).unwrap();
        assert!(tc_pool.peak_bytes() <= 2 << 20);
        drop(tc_topn);
        assert_eq!(tc_pool.reserved_bytes(), 0);

        // 6) Sort flattening reserves inline constant descriptor bytes BEFORE flattening.
        let const_sort_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let const_sort_batch = RowVector::new(
            const_sort_schema.clone(),
            vec![Vector::new_constant(
                ScalarValue::Utf8("ab".to_owned()),
                262_144,
            )],
        )
        .unwrap();
        let const_progs = SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)]));
        let const_pool = MemoryPool::new(1 << 20);
        let mut const_res = MemoryReservation::new(Some(const_pool.clone()), "sort flatten");
        let const_seen = input_allocations(&const_sort_batch);
        let mut eval_keys = 0;
        let const_err = const_progs
            .flat_tracking(
                &const_sort_batch,
                1,
                &mut const_res,
                0,
                const_seen,
                &mut eval_keys,
            )
            .unwrap_err();
        assert_eq!(const_err.code, ErrorCode::MemoryLimitExceeded);
        assert!(const_pool.reserved_bytes() > 0);
        drop(const_res);
        drop(const_progs);
        assert_eq!(const_pool.reserved_bytes(), 0);

        // 7) spill_ordered_batches stops between batch writes when cancelled mid-spill.
        let mid_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mid_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mid_dir = tempfile::tempdir().unwrap();
        let mid_rt: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(mid_dir.path()));
        let mut mid_sort = LocalSortState::with_programs(
            mid_schema.clone(),
            SortPrograms::new(Arc::new(vec![SortExpr::new(col("x"), true, false)])),
            16,
            Some(MemoryPool::new(1 << 20)),
            Some(mid_rt),
            OperatorMetrics::new_arc(),
        );
        let flag_ref = mid_cancel.clone();
        let mut produced = 0usize;
        let batches_iter = (0..4_i64).map(move |i| {
            produced += 1;
            if produced == 2 {
                flag_ref.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            RowVector::new(
                mid_schema.clone(),
                vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i)]).unwrap()],
            )
            .map_err(ExecError::from_vector)
        });
        let mid_err = mid_sort
            .spill_ordered_batches(batches_iter, Some(mid_cancel.as_ref()), None)
            .unwrap_err();
        assert_eq!(mid_err.code, ErrorCode::Cancelled);

        // 8) Direct FuncRegistry::eval_scalar CONCAT_WS(',', 7) agrees for flat and constant Int64.
        let reg = goose_function::FuncRegistry::get();
        let flat_sep =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(",".into())]).unwrap();
        let flat_num = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap();
        let const_sep = Vector::new_constant(ScalarValue::Utf8(",".into()), 1);
        let const_num = Vector::new_constant(ScalarValue::Int64(7), 1);
        let flat_ws = reg
            .eval_scalar(
                ScalarFunc::ConcatWs,
                &[&flat_sep, &flat_num],
                None,
                &DataType::Utf8,
                1,
            )
            .unwrap();
        let const_ws = reg
            .eval_scalar(
                ScalarFunc::ConcatWs,
                &[&const_sep, &const_num],
                None,
                &DataType::Utf8,
                1,
            )
            .unwrap();
        assert_eq!(flat_ws.get_scalar(0), ScalarValue::Utf8("7".into()));
        assert_eq!(const_ws.get_scalar(0), ScalarValue::Utf8("7".into()));
    }
}

mod topn_selection_tests {
    use std::sync::Arc;

    use goose_exec::error::ExecError;
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::operators::sort::*;
    use goose_exec::test_utils::spill_buffer::BatchStream;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_vector::Bitmap;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("t", DataType::Int64, false),
            Field::new("p", DataType::Utf8, false),
        ]))
    }

    fn batch(rows: &[(Option<i64>, i64)], keep: Option<&[bool]>) -> RowVector {
        padded(rows, keep, 0)
    }

    /// Rows whose payload `row-{t}` is followed by `pad` dashes.
    fn padded(rows: &[(Option<i64>, i64)], keep: Option<&[bool]>, pad: usize) -> RowVector {
        let schema = schema();
        let k: Vec<_> = rows
            .iter()
            .map(|(k, _)| k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        let t: Vec<_> = rows.iter().map(|&(_, t)| ScalarValue::Int64(t)).collect();
        let p: Vec<_> = rows
            .iter()
            .map(|&(_, t)| ScalarValue::Utf8(format!("row-{t}{}", "-".repeat(pad))))
            .collect();
        let columns = vec![
            Vector::from_scalars(&DataType::Int64, &k).unwrap(),
            Vector::from_scalars(&DataType::Int64, &t).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &p).unwrap(),
        ];
        let mut batch = RowVector::new_with_rows(schema, columns, rows.len()).unwrap();
        batch.selection = keep.map(|keep| SelectivityVector::from_bitmap(Bitmap::from_bools(keep)));
        batch
    }

    fn order(asc: bool, nulls_first: bool) -> Arc<Vec<SortExpr>> {
        let schema = schema();
        Arc::new(vec![
            SortExpr::new(goose_ir::col_ref(&schema.fields[0]), asc, nulls_first),
            SortExpr::new(goose_ir::col_ref(&schema.fields[1]), false, false),
        ])
    }

    fn params<'a>(
        sort_exprs: &'a [SortExpr],
        fetch: usize,
        metrics: &'a Arc<OperatorMetrics>,
    ) -> FinishSortParams<'a> {
        FinishSortParams {
            schema: schema(),
            sort_exprs,
            batch_size: 64,
            drivers: 1,
            fetch: Some(fetch),
            skip: 0,
            memory_pool: None,
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            metrics,
        }
    }

    fn collect(stream: BatchStream) -> Vec<(ScalarValue, ScalarValue)> {
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in 0..batch.num_rows {
                let t = batch.column(1).get_scalar(r);
                let ScalarValue::Utf8(payload) = batch.column(2).get_scalar(r) else {
                    panic!("payload")
                };
                assert_eq!(
                    payload.trim_end_matches('-'),
                    format!("row-{}", t.as_integer().unwrap())
                );
                rows.push((batch.column(0).get_scalar(r), t));
            }
        }
        rows
    }

    /// Batch-local selection keeps exactly the rows of a full sort, including NULLs, ties
    /// on the primary key and rows hidden by a selection vector, and copies at most `fetch`
    /// rows per batch.
    #[test]
    fn topn_batch_selection_matches_full_sort_with_ties_nulls_and_selection() {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut batches = Vec::new();
        let mut visible = Vec::new();
        for b in 0..12_i64 {
            let rows: Vec<_> = (0..100_i64)
                .map(|i| {
                    let r = next();
                    let k = (r % 11 != 0).then_some((r >> 8) as i64 % 40);
                    (k, b * 100 + i)
                })
                .collect();
            let keep: Option<Vec<bool>> =
                (b % 3 == 1).then(|| (0..100).map(|i| i % 3 != 0).collect());
            for (i, row) in rows.iter().enumerate() {
                if keep.as_ref().is_none_or(|keep| keep[i]) {
                    visible.push(*row);
                }
            }
            batches.push(batch(&rows, keep.as_deref()));
        }
        for (asc, nulls_first) in [(true, false), (true, true), (false, false), (false, true)] {
            let sort_exprs = order(asc, nulls_first);
            let fetch = 17;
            let metrics = OperatorMetrics::new_arc();
            let mut topn = LocalTopNState::new(fetch, sort_exprs.clone());
            for batch in &batches {
                topn.ingest(batch).unwrap();
            }
            let copies = topn.counters.payload_copies;
            assert!(copies <= (batches.len() * fetch) as u64);
            assert_eq!(
                topn.counters.replacements,
                copies - fetch as u64,
                "every copy beyond the first fetch evicts one candidate"
            );
            let got = collect(
                merge_topn_states(vec![topn], params(&sort_exprs, fetch, &metrics)).unwrap(),
            );
            let key = |(k, t): &(Option<i64>, i64)| {
                (
                    k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                    ScalarValue::Int64(*t),
                )
            };
            let mut expected: Vec<_> = visible.iter().map(key).collect();
            expected.sort_by(|a, b| {
                compare_scalars_with_sort(&a.0, &b.0, &sort_exprs[0])
                    .then_with(|| compare_scalars_with_sort(&a.1, &b.1, &sort_exprs[1]))
            });
            expected.truncate(fetch);
            assert_eq!(got, expected, "asc={asc} nulls_first={nulls_first}");
            let counters = metrics.snapshot().topn;
            assert_eq!(counters.payload_copies, copies);
            assert!(counters.comparisons > 0);
        }
    }

    /// A driver whose rows all sort after another driver's published cutoff copies none.
    #[test]
    fn topn_shared_cutoff_rejects_rows_without_copying_them() {
        let sort_exprs = order(false, false);
        let fetch = 10;
        let cutoff = TopNCutoff::new(&sort_exprs, fetch, None);
        let mut first = LocalTopNState::new(fetch, sort_exprs.clone()).with_cutoff(cutoff.clone());
        let mut second = LocalTopNState::new(fetch, sort_exprs.clone()).with_cutoff(cutoff.clone());
        let high: Vec<_> = (100..200).map(|t| (Some(t), t)).collect();
        let low: Vec<_> = (0..100).map(|t| (Some(t), t)).collect();
        first.ingest(&batch(&high, None)).unwrap();
        assert_eq!(
            cutoff.as_ref().unwrap().current().unwrap().value(),
            &ScalarValue::Int64(190)
        );
        second.ingest(&batch(&low, None)).unwrap();
        assert_eq!(second.counters.payload_copies, 0);
        assert_eq!(second.counters.comparisons, 100);
        assert!(second.heap.is_empty());
        let metrics = OperatorMetrics::new_arc();
        let got = collect(
            merge_topn_states(vec![first, second], params(&sort_exprs, fetch, &metrics)).unwrap(),
        );
        let expected: Vec<_> = (190..200)
            .rev()
            .map(|t| (ScalarValue::Int64(t), ScalarValue::Int64(t)))
            .collect();
        assert_eq!(got, expected);
        assert_eq!(metrics.snapshot().topn.payload_copies, 10);
    }

    fn retained(topn: &LocalTopNState) -> Vec<i64> {
        let mut kept: Vec<i64> = topn
            .heap
            .iter()
            .map(|item| item.row[1].as_integer().unwrap() as i64)
            .collect();
        kept.sort_unstable();
        kept
    }

    fn rows(range: std::ops::Range<i64>) -> RowVector {
        let rows: Vec<_> = range.map(|t| (Some(t), t)).collect();
        batch(&rows, None)
    }

    #[test]
    fn columnar_topn_charges_packed_candidates() {
        for (keys, width) in [(1, size_of::<(u64, u32)>()), (2, size_of::<(u128, u32)>())] {
            let exprs = Arc::new(order(true, false)[..keys].to_vec());
            let pool = MemoryPool::new(256 << 10);
            let mut state = LocalTopNState::new_columnar_with_pool(
                64,
                SortPrograms::new(exprs),
                Some(pool.clone()),
            );
            state.ingest(&rows(0..4096)).unwrap();
            assert!(pool.peak_bytes() >= 4096 * (width + size_of::<u32>()));
            drop(state);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn columnar_topn_refused_radix_scratch_rolls_back_and_releases_merge() {
        let exprs = order(true, false);
        let pool = MemoryPool::new(1 << 20);
        let make = || {
            LocalTopNState::new_columnar_with_pool(
                1024,
                SortPrograms::new(exprs.clone()),
                Some(pool.clone()),
            )
        };
        let mut state = make();
        let batch = rows(0..1024);
        // The retained input fits, but the two packed radix buffers do not.
        let hog = hog_pool(&pool, 90 * 1024);
        assert_eq!(
            state.ingest(&batch).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(state.reservation.bytes(), 0);
        assert_eq!(state.counters.payload_copies, 0);
        drop((state, batch, hog));
        assert_eq!(pool.reserved_bytes(), 0);

        let dir = tempfile::tempdir().unwrap();
        for spill in [false, true] {
            let mut first = make();
            let mut second = make();
            first.ingest(&rows(0..512)).unwrap();
            second.ingest(&rows(512..1024)).unwrap();
            let hog = hog_pool(&pool, 48 * 1024);
            let metrics = OperatorMetrics::new_arc();
            let mut params = params(&exprs, 1024, &metrics);
            params.skip = 768;
            params.memory_pool = Some(pool.clone());
            if spill {
                params.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(
                    dir.path().to_path_buf(),
                )));
            }
            let result = merge_topn_states(vec![first, second], params);
            drop(hog);
            if spill {
                let got = collect(result.unwrap());
                assert!(metrics.snapshot().spill_files > 0);
                let expected: Vec<_> = (768..1024)
                    .map(|i| (ScalarValue::Int64(i), ScalarValue::Int64(i)))
                    .collect();
                assert_eq!(got, expected);
            } else {
                assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
            }
            assert_eq!(pool.reserved_bytes(), 0, "spill={spill}");
        }
    }

    /// The scratch space a batch of `rows` charges once every row would enter a full heap
    /// of `fetch`: key handles, candidates, evicted and entering rows. Its keys are flat
    /// columns of the batch, so they add nothing.
    fn scratch_need(rows: usize, fetch: usize) -> usize {
        2 * std::mem::size_of::<Vector>()
            + rows * std::mem::size_of::<usize>()
            + 2 * fetch * std::mem::size_of::<HeapItem>()
    }

    /// Leaves exactly `headroom` bytes of `pool` free until the returned reservation drops.
    fn hog_pool(pool: &Arc<MemoryPool>, headroom: usize) -> MemoryReservation {
        let mut hog = MemoryReservation::new(Some(pool.clone()), "hog");
        hog.try_grow(pool.available_bytes() - headroom).unwrap();
        hog
    }

    /// Offers a whole batch to the heap once, as one slice, without the caller's retries.
    fn ingest_once(topn: &mut LocalTopNState, batch: &RowVector) -> exn::Result<bool, ExecError> {
        let referenced = vec![true; batch.schema.len()];
        let (mut evaluated, mut key_oom) = (0, false);
        topn.ingest_heap(
            (batch, 0, batch.num_rows),
            true,
            &referenced,
            &mut evaluated,
            &mut key_oom,
        )?;
        Ok(key_oom)
    }

    /// Asserts the heap's reservations match what it holds: every candidate's bytes, and
    /// the free slots of its allocation.
    fn assert_charged(topn: &LocalTopNState) {
        let held: usize = topn.heap.iter().map(|item| item.bytes).sum();
        assert_eq!(topn.reservation.bytes(), held);
        assert_eq!(
            topn.slots.bytes(),
            (topn.heap.capacity() - topn.heap.len()) * HEAP_SLOT
        );
    }

    /// A slice that would evict every retained candidate is refused once its charge fails.
    /// The evicted candidates return to the heap, and the heap's reservations and the pool
    /// hold exactly what they held before the slice.
    #[test]
    fn topn_refused_batch_charge_restores_evicted_candidates() {
        let sort_exprs = order(false, false);
        let fetch = 50;
        let pool = MemoryPool::new(4 << 20);
        let mut topn = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        );
        topn.ingest(&rows(0..fetch as i64)).unwrap();
        let before = retained(&topn);
        let held = topn.reservation.bytes();
        assert_charged(&topn);
        let counters = topn.counters;

        // Leave room for the slice's scratch space, but not for 50 new candidates.
        let fixed = heap_candidate_bytes(3, 2);
        let scratch = scratch_need(fetch, fetch);
        let slack = 2_048;
        assert!(slack < fetch * fixed);
        let hog = hog_pool(&pool, scratch + slack);
        let reserved = pool.reserved_bytes();

        // Every row of the better batch would replace a retained one.
        let better = rows(1_000..1_000 + fetch as i64);
        let error = ingest_once(&mut topn, &better).unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(retained(&topn), before);
        assert_eq!(topn.heap.len(), fetch);
        assert_eq!(topn.reservation.bytes(), held);
        assert_charged(&topn);
        assert_eq!(pool.reserved_bytes(), reserved);
        assert_eq!(topn.counters.replacements, counters.replacements);
        assert_eq!(topn.counters.payload_copies, counters.payload_copies);
        // The eviction list was charged, so every candidate had been evicted.
        assert!(pool.peak_bytes() >= reserved + scratch);

        // Smaller slices fit the same budget and replace every candidate.
        topn.ingest(&better).unwrap();
        assert_eq!(
            retained(&topn),
            (1_000..1_000 + fetch as i64).collect::<Vec<_>>()
        );
        assert_eq!(topn.counters.replacements, fetch as u64);
        assert_charged(&topn);
        drop(hog);
    }

    /// A batch no slice of which fits, with a spill fallback, is ingested exactly once: the
    /// retained candidates spill in chunks whose conversion fits what is left, and the
    /// result equals a full sort of every row.
    #[test]
    fn topn_refused_batch_with_fallback_spills_and_keeps_exact_results() {
        let sort_exprs = order(false, false);
        let fetch = 50;
        let limit = 4 << 20;
        let pool = MemoryPool::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::new(
            schema(),
            sort_exprs.clone(),
            16,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut topn = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        )
        .with_fallback(Some(fallback));
        topn.ingest(&rows(0..fetch as i64)).unwrap();
        // Each better row's payload alone exceeds what is left.
        let better: Vec<_> = (1_000..1_000 + fetch as i64 / 2)
            .map(|t| (Some(t), t))
            .collect();
        let hog = hog_pool(&pool, 2_048);
        topn.ingest(&padded(&better, None, 4_000)).unwrap();
        assert!(topn.sorting);
        assert_eq!(topn.reservation.bytes(), 0);
        assert_eq!(topn.slots.bytes(), 0);
        drop(hog);
        topn.ingest(&rows(500..520)).unwrap();
        let mut params = params(&sort_exprs, fetch, &metrics);
        params.memory_pool = Some(pool.clone());
        params.spill_runtime = Some(spill);
        let got = collect(merge_topn_states(vec![topn], params).unwrap());
        let mut expected: Vec<i64> = (0..fetch as i64)
            .chain(1_000..1_000 + fetch as i64 / 2)
            .chain(500..520)
            .collect();
        expected.sort_unstable_by(|a, b| b.cmp(a));
        expected.truncate(fetch);
        let expected: Vec<_> = expected
            .into_iter()
            .map(|t| (ScalarValue::Int64(t), ScalarValue::Int64(t)))
            .collect();
        assert_eq!(got, expected);
        assert!(metrics.snapshot().spill_files > 0);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// Long string payloads are charged before they are copied. With room for the fixed size
    /// of every entering row but not for its payload, the slice is refused before its first
    /// payload is copied and the heap is restored; smaller slices or the spill fallback then
    /// keep exact results within the same budget.
    #[test]
    fn topn_variable_width_payloads_are_charged_before_they_are_copied() {
        let sort_exprs = order(false, false);
        let fetch = 50;
        let pad = 4_000;
        let limit = 4 << 20;
        let fixed = heap_candidate_bytes(3, 2);
        let headroom = scratch_need(fetch, fetch) + fetch * fixed + 2_048;
        let better: Vec<_> = (1_000..1_000 + fetch as i64)
            .map(|t| (Some(t), t))
            .collect();
        let better = padded(&better, None, pad);

        let pool = MemoryPool::new(limit);
        let mut topn = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        );
        topn.ingest(&rows(0..fetch as i64)).unwrap();
        let before = retained(&topn);
        let held = topn.reservation.bytes();
        let copies = topn.counters.payload_copies;
        let hog = hog_pool(&pool, headroom);
        let reserved = pool.reserved_bytes();
        let error = ingest_once(&mut topn, &better).unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(retained(&topn), before);
        assert_eq!(topn.reservation.bytes(), held);
        assert_eq!(pool.reserved_bytes(), reserved);
        assert_eq!(topn.counters.payload_copies, copies);
        assert_charged(&topn);
        assert!(pool.peak_bytes() <= limit);
        drop(hog);
        drop(topn);

        let pool = MemoryPool::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::new(
            schema(),
            sort_exprs.clone(),
            16,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut topn = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        )
        .with_fallback(Some(fallback));
        topn.ingest(&rows(0..fetch as i64)).unwrap();
        let hog = hog_pool(&pool, headroom);
        topn.ingest(&better).unwrap();
        drop(hog);
        let mut params = params(&sort_exprs, fetch, &metrics);
        params.memory_pool = Some(pool.clone());
        params.spill_runtime = Some(spill);
        let got = collect(merge_topn_states(vec![topn], params).unwrap());
        let expected: Vec<_> = (1_000..1_000 + fetch as i64)
            .rev()
            .map(|t| (ScalarValue::Int64(t), ScalarValue::Int64(t)))
            .collect();
        assert_eq!(got, expected);
        assert!(metrics.snapshot().spill_files > 0);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// A TopN without sort keys keeps any `fetch` rows: the first ones, as their order ties.
    #[test]
    fn topn_without_sort_keys_keeps_fetch_rows() {
        let sort_exprs: Arc<Vec<SortExpr>> = Arc::new(Vec::new());
        let fetch = 5;
        assert!(TopNCutoff::new(&sort_exprs, fetch, None).is_none());
        let mut topn = LocalTopNState::new(fetch, sort_exprs.clone());
        topn.ingest(&rows(0..8)).unwrap();
        topn.ingest(&rows(8..16)).unwrap();
        assert_eq!(retained(&topn), (0..fetch as i64).collect::<Vec<_>>());
        let metrics = OperatorMetrics::new_arc();
        let got =
            collect(merge_topn_states(vec![topn], params(&sort_exprs, fetch, &metrics)).unwrap());
        let mut got: Vec<i64> = got
            .into_iter()
            .map(|(_, t)| t.as_integer().unwrap() as i64)
            .collect();
        got.sort_unstable();
        assert_eq!(got, (0..fetch as i64).collect::<Vec<_>>());
    }

    fn utf8_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]))
    }

    fn utf8_batch(values: &[String]) -> RowVector {
        let scalars: Vec<_> = values.iter().cloned().map(ScalarValue::Utf8).collect();
        RowVector::new(
            utf8_schema(),
            vec![Vector::from_scalars(&DataType::Utf8, &scalars).unwrap()],
        )
        .unwrap()
    }

    fn utf8_params<'a>(
        sort_exprs: &'a [SortExpr],
        metrics: &'a Arc<OperatorMetrics>,
        pool: &Arc<MemoryPool>,
    ) -> FinishSortParams<'a> {
        FinishSortParams {
            schema: utf8_schema(),
            sort_exprs,
            batch_size: 16,
            drivers: 1,
            fetch: Some(1),
            skip: 0,
            memory_pool: Some(pool.clone()),
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            metrics,
        }
    }

    /// Variable-width keys compare to a retained value in place, for flat, dictionary and
    /// constant vectors, exactly as their copied scalars would.
    #[test]
    fn topn_row_comparisons_borrow_variable_width_values() {
        use goose_ir::variant::VariantValue;
        let binary: Vec<_> = [&b"b"[..], b"", b"ab", b"\xff", b"a"]
            .iter()
            .map(|b| ScalarValue::Binary(b.to_vec()))
            .collect();
        let variant: Vec<_> = vec![
            ScalarValue::Variant(VariantValue::int(3)),
            ScalarValue::Variant(VariantValue::string("x").unwrap()),
            ScalarValue::Variant(VariantValue::int(-1)),
            ScalarValue::Variant(VariantValue::string("").unwrap()),
            ScalarValue::Null(DataType::Variant),
        ];
        let utf8: Vec<_> = ["b", "", "ab", "\u{e9}", "a"]
            .iter()
            .map(|s| ScalarValue::Utf8((*s).to_owned()))
            .collect();
        for (data_type, values) in [
            (DataType::Binary, binary),
            (DataType::Variant, variant),
            (DataType::Utf8, utf8),
        ] {
            let flat = Vector::from_scalars(&data_type, &values).unwrap();
            let reversed: Vec<u32> = (0..values.len() as u32).rev().collect();
            let dictionary = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(flat.to_flat()),
                indices: goose_vector::AlignedBuffer::from_slice(&reversed),
                nulls: None,
            });
            for asc in [true, false] {
                let field = Field::new("v", data_type.clone(), true);
                let spec = SortExpr::new(goose_ir::col_ref(&field), asc, !asc);
                for (row, value) in values.iter().enumerate() {
                    let constant = Vector::new_constant(value.clone(), 2);
                    for other in &values {
                        let expected = compare_scalars_with_sort(value, other, &spec);
                        assert_eq!(
                            compare_vector_row_to_scalar(&flat, row, other, &spec),
                            expected
                        );
                        assert_eq!(
                            compare_vector_row_to_scalar(
                                &dictionary,
                                values.len() - 1 - row,
                                other,
                                &spec
                            ),
                            expected
                        );
                        assert_eq!(
                            compare_vector_row_to_scalar(&constant, 1, other, &spec),
                            expected
                        );
                    }
                }
            }
        }
    }

    /// Rows whose large keys lose to the retained one are rejected by an in-place
    /// comparison: none is copied, and the pool never holds more than the one candidate.
    #[test]
    fn topn_large_rejected_keys_are_neither_copied_nor_charged() {
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Binary, false)]));
        let key = |byte: u8| ScalarValue::Binary(vec![byte; 64 << 10]);
        let batch = |bytes: &[u8]| {
            let values: Vec<_> = bytes.iter().map(|&b| key(b)).collect();
            RowVector::new(
                schema.clone(),
                vec![Vector::from_scalars(&DataType::Binary, &values).unwrap()],
            )
            .unwrap()
        };
        let sort_exprs = Arc::new(vec![SortExpr::new(
            goose_ir::col_ref(&schema.fields[0]),
            true,
            false,
        )]);
        let limit = 512 << 10;
        let pool = MemoryPool::new(limit);
        let mut topn =
            LocalTopNState::new_with_pool(1, SortPrograms::new(sort_exprs), Some(pool.clone()));
        topn.ingest(&batch(&[1])).unwrap();
        let held = pool.reserved_bytes();
        let losers: Vec<u8> = (2..=64).collect();
        topn.ingest(&batch(&losers)).unwrap();
        assert_eq!(topn.counters.payload_copies, 1);
        assert_eq!(topn.counters.comparisons, losers.len() as u64);
        assert_eq!(topn.heap.peek().unwrap().keys[0], key(1));
        assert_eq!(pool.reserved_bytes(), held);
        assert!(pool.peak_bytes() < held + (64 << 10));
    }

    /// A key expression that expands its input is evaluated under the pool's limit: slices
    /// shrink until each evaluation fits, and the pool never exceeds its limit.
    #[test]
    fn topn_expanding_key_expression_stays_within_the_pool() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let values: Vec<String> = (0..64_u32).rev().map(|i| format!("{i:04}")).collect();
        let key = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(50_000_i64)]);
        let sort_exprs = Arc::new(vec![SortExpr::new(key, true, false)]);
        let limit = 1 << 20;
        let pool = MemoryPool::new(limit);
        let mut topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        );
        topn.ingest(&utf8_batch(&values)).unwrap();
        assert!(pool.peak_bytes() <= limit, "peak {}", pool.peak_bytes());
        assert_eq!(
            topn.heap.peek().unwrap().keys[0],
            ScalarValue::Utf8("0000".repeat(50_000))
        );
        assert_charged(&topn);
        drop(topn);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// A constant key is charged as what flattening it allocates, one copy of its value
    /// plus a view per row, not as one copy per row.
    #[test]
    fn topn_constant_key_charges_its_flattened_size() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Utf8, false),
            Field::new("t", DataType::Int64, false),
        ]));
        let rows = 1_024;
        let wide = "x".repeat(64 << 10);
        let t: Vec<_> = (0..rows as i64).rev().map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::new_constant(ScalarValue::Utf8(wide.clone()), rows),
                Vector::from_scalars(&DataType::Int64, &t).unwrap(),
            ],
        )
        .unwrap();
        let sort_exprs = Arc::new(vec![
            SortExpr::new(goose_ir::col_ref(&schema.fields[0]), true, false),
            SortExpr::new(goose_ir::col_ref(&schema.fields[1]), true, false),
        ]);
        // Far below one copy per row (64 MiB), above one copy plus the views.
        let limit = 1 << 20;
        let pool = MemoryPool::new(limit);
        let mut topn =
            LocalTopNState::new_with_pool(1, SortPrograms::new(sort_exprs), Some(pool.clone()));
        topn.ingest(&batch).unwrap();
        let best = topn.heap.peek().unwrap();
        assert_eq!(
            best.keys,
            vec![ScalarValue::Utf8(wide), ScalarValue::Int64(0)]
        );
        assert!(pool.peak_bytes() <= limit);
    }

    /// The heap's allocation is charged as it grows, the new one before it exists, and
    /// its unused slots stay charged; the merge charges its own heap's allocation.
    #[test]
    fn topn_heap_allocations_are_charged_as_they_grow() {
        let sort_exprs = order(false, false);
        let fetch = 64;
        let pool = MemoryPool::new(64 << 20);
        let state = |range| {
            let mut topn = LocalTopNState::new_with_pool(
                fetch,
                SortPrograms::new(sort_exprs.clone()),
                Some(pool.clone()),
            );
            topn.ingest(&rows(range)).unwrap();
            assert_charged(&topn);
            topn
        };
        let mut first = state(0..40);
        assert_eq!(first.heap.capacity(), 40);
        let before = pool.reserved_bytes();
        first.ingest(&rows(40..50)).unwrap();
        assert_eq!(first.heap.capacity(), fetch);
        assert_charged(&first);
        // The grown allocation was charged while the old one was still held.
        assert!(pool.peak_bytes() >= before + fetch * HEAP_SLOT);
        let second = state(100..140);
        let metrics = OperatorMetrics::new_arc();
        let mut params = params(&sort_exprs, fetch, &metrics);
        params.memory_pool = Some(pool.clone());
        let got = collect(merge_topn_states(vec![first, second], params).unwrap());
        assert_eq!(got.len(), fetch);
        assert_eq!(got[0], (ScalarValue::Int64(139), ScalarValue::Int64(139)));
        assert_eq!(
            got[fetch - 1],
            (ScalarValue::Int64(26), ScalarValue::Int64(26))
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// Sorting the merged candidates checks for cancellation every 256 steps, and the
    /// merge returns promptly once cancelled.
    #[test]
    fn topn_merge_stops_once_cancelled() {
        let sort_exprs = order(false, false);
        let fetch = 2_000;
        let full = || {
            let mut topn = LocalTopNState::new(fetch, sort_exprs.clone());
            topn.ingest(&rows(0..fetch as i64)).unwrap();
            topn
        };
        let calls = std::cell::Cell::new(0usize);
        let sorted = sort_candidates(std::mem::take(&mut full().heap), &|| {
            calls.set(calls.get() + 1);
            Ok(())
        })
        .unwrap();
        let checks = calls.get();
        assert!(
            checks > (fetch / 2) / 256 + (fetch - 1) / 256,
            "{checks} checks"
        );
        let kept: Vec<i64> = sorted
            .iter()
            .map(|item| item.row[1].as_integer().unwrap() as i64)
            .collect();
        assert_eq!(kept, (0..fetch as i64).rev().collect::<Vec<_>>());
        for stop in 1..=checks {
            calls.set(0);
            let result = sort_candidates(std::mem::take(&mut full().heap), &|| {
                calls.set(calls.get() + 1);
                if calls.get() == stop {
                    exn::bail!(ExecError::cancelled("stop"));
                }
                Ok(())
            });
            assert_eq!(result.err().unwrap().code, ErrorCode::Cancelled);
            assert_eq!(calls.get(), stop);
        }

        let cancelled = std::sync::atomic::AtomicBool::new(true);
        let metrics = OperatorMetrics::new_arc();
        let mut params = params(&sort_exprs, fetch, &metrics);
        params.cancelled = Some(&cancelled);
        let error = merge_topn_states(vec![full(), full()], params)
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Cancelled);
    }

    /// Once ingestion ends, a retired cutoff's value is released as the merge starts, even
    /// while a driver had cached it, so it cannot crowd out the merge's workspace.
    #[test]
    fn topn_merge_releases_the_retired_cutoff_first() {
        let schema = utf8_schema();
        let sort_exprs = Arc::new(vec![SortExpr::new(
            goose_ir::col_ref(&schema.fields[0]),
            true,
            false,
        )]);
        let pool = MemoryPool::new(64 << 20);
        let cutoff = TopNCutoff::new(&sort_exprs, 1, Some(pool.clone())).unwrap();
        let mut topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        )
        .with_cutoff(Some(cutoff.clone()));
        let best = "a".repeat(200_000);
        topn.ingest(&utf8_batch(std::slice::from_ref(&best)))
            .unwrap();
        // A later batch caches the published value in the driver.
        topn.ingest(&utf8_batch(&["b".repeat(200_000)])).unwrap();
        assert!(topn.global.is_some());
        let value = scalar_slice_bytes(&[ScalarValue::Utf8(best.clone())]);
        // The pool also holds the compiled key program's charge.
        let held = pool.reserved_bytes();
        assert!(held >= topn.reservation.bytes() + topn.slots.bytes() + value);
        cutoff.retire();
        assert!(cutoff.current().is_none());
        assert_eq!(pool.reserved_bytes(), held);

        // Room for the merge only once the cutoff's value is released.
        let merge = HEAP_SLOT + topn_batch_workspace(topn.heap.as_slice());
        assert!(merge > value / 2);
        let hog = hog_pool(&pool, merge - value / 2);
        let metrics = OperatorMetrics::new_arc();
        let stream =
            merge_topn_states(vec![topn], utf8_params(&sort_exprs, &metrics, &pool)).unwrap();
        drop(hog);
        let out = stream.next_batch().unwrap().unwrap();
        assert_eq!(out.column(0).get_scalar(0), ScalarValue::Utf8(best));
        drop(out);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(cutoff);
    }

    /// The operator's wall time is exactly its ingest and merge time, measured once, even
    /// when nothing was ingested.
    #[test]
    fn topn_wall_time_is_ingest_plus_merge() {
        let sort_exprs = order(true, false);
        for ingested in [false, true] {
            let mut topn = LocalTopNState::new(5, sort_exprs.clone());
            if ingested {
                topn.ingest(&rows(0..100)).unwrap();
            }
            let metrics = OperatorMetrics::new_arc();
            collect(merge_topn_states(vec![topn], params(&sort_exprs, 5, &metrics)).unwrap());
            let snapshot = metrics.snapshot();
            assert_eq!(
                snapshot.wall_time_ns,
                snapshot.topn.ingest_ns + snapshot.topn.merge_ns
            );
            assert_eq!(snapshot.topn.ingest_ns > 0, ingested);
        }
    }

    /// Skewed multi-driver scheduling can leave all candidates in a single driver's heap
    /// while other drivers remain empty. Merging must reuse that single non-empty heap in
    /// place without charging a duplicate `fetch * HEAP_SLOT` merge heap.
    #[test]
    fn topn_merge_reuses_single_non_empty_driver_heap_without_duplicate_slot_charge() {
        let sort_exprs = order(false, false);
        let fetch = 512;
        // Keep the pool below the 256 KiB columnar threshold so `LocalTopNState` uses the
        // heap path (matching
        // `retaining_union_sort_releases_memory_before_opening_the_next_branch`).
        let limit = 192 * 1024;
        let pool = MemoryPool::new(limit);
        let mut first = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        );
        first.ingest(&rows(0..fetch as i64)).unwrap();
        let empty = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        );
        assert!(!first.sorting && !empty.sorting);
        assert_eq!(first.heap.len(), fetch);
        assert!(empty.heap.is_empty());

        // Leave enough room for output batch materialization, but strictly less than a
        // duplicate `fetch * HEAP_SLOT` (32 KiB) merge heap.
        let free_room = fetch * HEAP_SLOT - 1_024;
        let hog = hog_pool(&pool, free_room);
        let metrics = OperatorMetrics::new_arc();
        let mut params = params(&sort_exprs, fetch, &metrics);
        params.memory_pool = Some(pool.clone());
        let stream = merge_topn_states(vec![first, empty], params).unwrap();
        drop(hog);
        let got = collect(stream);
        let expected: Vec<_> = (0..fetch as i64)
            .rev()
            .map(|t| (ScalarValue::Int64(t), ScalarValue::Int64(t)))
            .collect();
        assert_eq!(got, expected);
        assert_eq!(metrics.snapshot().spill_files, 0);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// When multiple non-empty driver heaps stay under the query pool during ingest but
    /// charging the merged `BinaryHeap` (`capacity * HEAP_SLOT`) exceeds the pool, the
    /// merge falls back to spilling each driver's heap to external sort when a spill runtime
    /// is configured, and returns `MemoryLimitExceeded` without one.
    #[test]
    fn topn_merge_spills_multi_driver_heaps_when_merge_heap_exceeds_pool() {
        let sort_exprs = order(false, false);
        let fetch = 512;
        // Keep the pool below the 256 KiB columnar threshold so both drivers stay on the
        // heap path without spilling during ingest.
        let limit = 192 * 1024;
        let half = (fetch / 2) as i64;
        let expected: Vec<_> = (0..fetch as i64)
            .rev()
            .map(|t| (ScalarValue::Int64(t), ScalarValue::Int64(t)))
            .collect();

        // 1. With spill runtime: falls back to external merge cleanly.
        let pool = MemoryPool::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
        let metrics = OperatorMetrics::new_arc();
        let make_state = |range: std::ops::Range<i64>| {
            let fallback = LocalSortState::new(
                schema(),
                sort_exprs.clone(),
                128,
                Some(pool.clone()),
                Some(spill.clone()),
                metrics.clone(),
            );
            let mut topn = LocalTopNState::new_with_pool(
                fetch,
                SortPrograms::new(sort_exprs.clone()),
                Some(pool.clone()),
            )
            .with_fallback(Some(fallback));
            topn.ingest(&rows(range)).unwrap();
            assert!(!topn.sorting);
            topn
        };
        let first = make_state(0..half);
        let second = make_state(half..fetch as i64);
        assert_eq!(first.heap.len(), fetch / 2);
        assert_eq!(second.heap.len(), fetch / 2);

        let hog = hog_pool(&pool, (fetch * HEAP_SLOT) / 2);
        let mut merge_params = params(&sort_exprs, fetch, &metrics);
        merge_params.memory_pool = Some(pool.clone());
        merge_params.spill_runtime = Some(spill.clone());
        let stream = merge_topn_states(vec![first, second], merge_params).unwrap();
        let got = collect(stream);
        drop(hog);
        assert_eq!(got, expected);
        assert!(metrics.snapshot().spill_files > 0);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);

        // 2. Without spill runtime: cleanly reports MemoryLimitExceeded with zero leaks.
        let pool = MemoryPool::new(limit);
        let metrics = OperatorMetrics::new_arc();
        let make_unspilled = |range: std::ops::Range<i64>| {
            let mut topn = LocalTopNState::new_with_pool(
                fetch,
                SortPrograms::new(sort_exprs.clone()),
                Some(pool.clone()),
            );
            topn.ingest(&rows(range)).unwrap();
            assert!(!topn.sorting);
            topn
        };
        let first = make_unspilled(0..half);
        let second = make_unspilled(half..fetch as i64);
        let hog = hog_pool(&pool, (fetch * HEAP_SLOT) / 2);
        let mut merge_params = params(&sort_exprs, fetch, &metrics);
        merge_params.memory_pool = Some(pool.clone());
        let err = merge_topn_states(vec![first, second], merge_params)
            .err()
            .unwrap();
        drop(hog);
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
