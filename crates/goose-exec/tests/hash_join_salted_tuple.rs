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

//! Integration tests for the chainless 16-bit salted Bloom tag hash directory,
//! paged row-store build tuple container, and large-build probes over every key layout.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::FastPathSwitches;
use goose_exec::MemoryPool;
use goose_exec::OperatorMetrics;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::JoinProbeScratch;
use goose_exec::test_utils::operators::hash_join::ProbeSpec;
use goose_exec::test_utils::operators::hash_join::hash_u64;
use goose_exec::test_utils::operators::hash_join::lookup::KeyScratch;
use goose_exec::test_utils::operators::hash_join::lookup::Lookup;
use goose_exec::test_utils::operators::hash_join::lookup::mix_directory_hash;
use goose_exec::test_utils::operators::hash_join::lookup::salted_tag;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantValue;
use goose_ir::col;
use goose_ir::col_ref;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

fn collect_sorted_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        for r in b.active_indices() {
            rows.push(
                (0..b.columns.len())
                    .map(|c| b.column(c).get_scalar(r))
                    .collect(),
            );
        }
    }
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

#[test]
fn salted_bloom_tag_rejects_over_95_percent_of_false_bucket_collisions() {
    let build_rows = 50_000usize;
    let build_vals: Vec<i64> = (0..build_rows as i64).map(|i| i * 1_000_003 + 7).collect();
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&build_vals),
        nulls: None,
    };
    let lookup = Lookup::build_with_budget(vec![key], build_rows, 4, 0).unwrap();
    assert!(!lookup.is_direct_int());
    assert!(!lookup.has_direct_links());

    let dir = lookup.salted_directory();
    assert!(dir.len().is_power_of_two() && dir.len() >= build_rows);
    let mask = dir.len() - 1;

    let mut non_empty_collisions = 0usize;
    let mut rejected_by_tag = 0usize;
    for p in 0..200_000i64 {
        let miss_key = (p * 1_000_003 + 11) as u64;
        let sh = mix_directory_hash(hash_u64(miss_key));
        let word = dir[sh as usize & mask];
        if word != 0 {
            non_empty_collisions += 1;
            let tag = salted_tag(sh);
            if ((word >> 48) as u16 & tag) != tag {
                rejected_by_tag += 1;
            }
        }
    }
    assert!(
        non_empty_collisions > 10_000,
        "expected substantial bucket collisions to test tag filtering"
    );
    let reject_ratio = rejected_by_tag as f64 / non_empty_collisions as f64;
    assert!(
        reject_ratio > 0.95,
        "expected >95% false-collision rejection from 16-bit salted tag, got {:.2}%",
        reject_ratio * 100.0
    );
}

#[test]
fn distributed_exchange_low_bits_decorrelated_uniform_slots_and_sub_2pct_fp() {
    // Simulate a 16-worker Exchange(Hash) partition where EVERY build and probe key on
    // worker 3 has `(hash_u64(k) & 15) == 3`. Without low-bit decorrelation, 93.75% of
    // directory slots would be dead and false-positive rate would explode to 43%..78%.
    let target_build = 32_768usize;
    let mut build_vals = Vec::with_capacity(target_build);
    let mut candidate = 1_000_000i64;
    while build_vals.len() < target_build {
        if (hash_u64(candidate as u64) & 15) == 3 {
            build_vals.push(candidate);
        }
        candidate += 1;
    }
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&build_vals),
        nulls: None,
    };
    let lookup = Lookup::build_with_budget(vec![key], build_vals.len(), 4, 0).unwrap();
    let dir = lookup.salted_directory();
    // 32,768 rows -> 32,768 slots (or 65,536 for >32,768); verify every mod-16 slot class
    // is populated uniformly (zero dead-slot collapse!).
    let mut mod16_counts = [0usize; 16];
    for (slot, &word) in dir.iter().enumerate() {
        if word != 0 {
            mod16_counts[slot & 15] += 1;
        }
    }
    let total_non_empty: usize = mod16_counts.iter().sum();
    let avg = total_non_empty as f64 / 16.0;
    for (cls, &cnt) in mod16_counts.iter().enumerate() {
        let ratio = cnt as f64 / avg;
        assert!(
            (0.85..=1.15).contains(&ratio),
            "slot class {cls} severely skewed: cnt={cnt}, avg={avg:.1}"
        );
    }

    // Now test 50% load factor (32,768 rows in 65,536 slots via 32,769 rows -> 65,536 slots)
    // and assert Bloom tag false-positive rate < 2% on non-matching worker-3 probe keys.
    build_vals.push(candidate);
    while (hash_u64(*build_vals.last().unwrap() as u64) & 15) != 3 {
        *build_vals.last_mut().unwrap() += 1;
    }
    let lookup_half = Lookup::build_with_budget(
        vec![FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&build_vals),
            nulls: None,
        }],
        build_vals.len(),
        4,
        0,
    )
    .unwrap();
    let dir_half = lookup_half.salted_directory();
    assert_eq!(dir_half.len(), 65_536);
    let mask = dir_half.len() - 1;

    let mut non_empty_hits = 0usize;
    let mut false_positives = 0usize;
    let mut probes_checked = 0usize;
    let mut p = *build_vals.last().unwrap() + 1;
    while probes_checked < 100_000 {
        let h = hash_u64(p as u64);
        if (h & 15) == 3 {
            probes_checked += 1;
            let sh = mix_directory_hash(h);
            let word = dir_half[sh as usize & mask];
            if word != 0 {
                non_empty_hits += 1;
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) == tag {
                    false_positives += 1;
                }
            }
        }
        p += 1;
    }
    let fp_rate = false_positives as f64 / non_empty_hits as f64;
    assert!(
        fp_rate < 0.02,
        "expected <2% salted Bloom FP rate on pre-partitioned worker-3 keys, got {:.2}% ({false_positives}/{non_empty_hits})",
        fp_rate * 100.0
    );
}

#[test]
fn salted_directory_handles_skewed_bucket_over_u16_max_serial_and_sharded() {
    // 70,000 identical hot keys (> u16::MAX = 65,535) plus 70,000 unique keys (> 131,072
    // total rows so workers=4 exercises the parallel sharded builder as well).
    let hot_count = 70_000usize;
    let unique_count = 70_000usize;
    let total = hot_count + unique_count;
    let hot_key = 42_000_000_000i64;

    let mut vals = Vec::with_capacity(total);
    for i in 0..total {
        if i < hot_count {
            vals.push(hot_key);
        } else {
            vals.push((i as i64) * 100_003 + 9);
        }
    }
    let build_key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&vals),
        nulls: None,
    };
    let probe_vals = vec![
        hot_key,
        (hot_count as i64) * 100_003 + 9,
        ((total - 1) as i64) * 100_003 + 9,
        hot_key + 1,
    ];
    let probe_key = [FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&probe_vals),
        nulls: None,
    }];

    for workers in [1, 4] {
        let lookup = Lookup::build_with_budget(vec![build_key.clone()], total, workers, 0).unwrap();
        let mut scratch = KeyScratch::default();
        let probe = lookup.probe(&probe_key, probe_vals.len(), scratch.buffers());

        let mut hot_hits = Vec::new();
        probe.visit(0, |id| {
            hot_hits.push(id);
            true
        });
        assert_eq!(hot_hits.len(), hot_count, "workers={workers}");
        assert_eq!(hot_hits[0], 0);
        assert_eq!(hot_hits[hot_count - 1], (hot_count - 1) as u32);
        assert!(hot_hits.windows(2).all(|w| w[0] < w[1]));

        let mut u0 = Vec::new();
        probe.visit(1, |id| {
            u0.push(id);
            true
        });
        assert_eq!(u0, vec![hot_count as u32]);

        let mut u_last = Vec::new();
        probe.visit(2, |id| {
            u_last.push(id);
            true
        });
        assert_eq!(u_last, vec![(total - 1) as u32]);

        assert!(!probe.contains(3));
    }
}

fn make_wide_build_batches(
    num_batches: usize,
    rows_per_batch: usize,
    key_modulus: i64,
) -> (Arc<Schema>, Vec<RowVector>, Vec<Vec<ScalarValue>>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("c_bool", DataType::Boolean, true),
        Field::new("c_i8", DataType::Int8, true),
        Field::new("c_i16", DataType::Int16, true),
        Field::new("c_i32", DataType::Int32, true),
        Field::new("c_u8", DataType::UInt8, true),
        Field::new("c_u16", DataType::UInt16, true),
        Field::new("c_u32", DataType::UInt32, true),
        Field::new("c_u64", DataType::UInt64, true),
        Field::new("c_f32", DataType::Float32, true),
        Field::new("c_f64", DataType::Float64, true),
        Field::new("c_date", DataType::Date32, true),
        Field::new("c_ts", DataType::TimestampMicros, true),
        Field::new("c_dec", DataType::Decimal(18, 2), true),
        Field::new("c_utf8_mix", DataType::Utf8, true),
        Field::new("c_utf8_dict", DataType::Utf8, true),
        Field::new("c_bin", DataType::Binary, true),
        Field::new("c_var", DataType::Variant, true),
        Field::new("c_const", DataType::Int32, true),
    ]));

    let mut dict_builder = StringViewBuilder::with_capacity(4);
    dict_builder.append_str("short");
    dict_builder.append_str("out_of_line_dictionary_value_alpha");
    dict_builder.append_null();
    dict_builder.append_str("out_of_line_dictionary_value_beta");
    let dict_values = Arc::new(dict_builder.finish());

    let mut batches = Vec::new();
    let mut logical_rows = Vec::new();

    for b in 0..num_batches {
        let len = rows_per_batch;
        let mut bk = Vec::with_capacity(len);
        let mut bk_nulls = MutableBitmap::with_capacity(len);
        let mut c_bool = MutableBitmap::with_capacity(len);
        let mut c_bool_n = MutableBitmap::with_capacity(len);
        let mut c_i8 = Vec::with_capacity(len);
        let mut c_i16 = Vec::with_capacity(len);
        let mut c_i32 = Vec::with_capacity(len);
        let mut c_u8 = Vec::with_capacity(len);
        let mut c_u16 = Vec::with_capacity(len);
        let mut c_u32 = Vec::with_capacity(len);
        let mut c_u64 = Vec::with_capacity(len);
        let mut c_f32 = Vec::with_capacity(len);
        let mut c_f64 = Vec::with_capacity(len);
        let mut c_date = Vec::with_capacity(len);
        let mut c_ts = Vec::with_capacity(len);
        let mut c_dec = Vec::with_capacity(len);
        let mut c_dec_n = MutableBitmap::with_capacity(len);
        let mut c_utf8 = StringViewBuilder::with_capacity(len);
        let mut c_dict_idx = Vec::with_capacity(len);
        let mut c_dict_n = MutableBitmap::with_capacity(len);
        let mut c_bin = BinaryViewBuilder::with_capacity(len);
        let mut c_var = VariantVectorBuilder::with_capacity(len);

        for r in 0..len {
            let g = (b * len + r) as i64;
            let key_val = if r % 11 == 0 {
                None
            } else {
                Some((g % key_modulus) * 100_000)
            };
            bk.push(key_val.unwrap_or(0));
            bk_nulls.push(key_val.is_some());

            let b_valid = r % 5 != 0;
            c_bool.push(g % 2 == 0);
            c_bool_n.push(b_valid);
            c_i8.push((g % 120) as i8 - 60);
            c_i16.push((g * 3 - 500) as i16);
            c_i32.push((g * 7 - 1000) as i32);
            c_u8.push((g % 250) as u8);
            c_u16.push((g * 11) as u16);
            c_u32.push((g * 13) as u32);
            c_u64.push((g * 17) as u64 + 1_000_000_000);
            c_f32.push(g as f32 * 0.5);
            c_f64.push(g as f64 * 1.25);
            c_date.push(19_000 + g as i32);
            c_ts.push(1_700_000_000_000_000 + g * 1000);
            let dec_valid = r % 6 != 0;
            c_dec.push(g as i128 * 100 + 25);
            c_dec_n.push(dec_valid);

            if r % 7 == 0 {
                c_utf8.append_null();
            } else if r % 2 == 0 {
                c_utf8.append_str(&format!("in_{g}"));
            } else {
                c_utf8.append_str(&format!("out_of_line_payload_string_row_{g:06}"));
            }

            if r % 9 == 0 {
                c_dict_idx.push(999);
                c_dict_n.push(false);
            } else {
                c_dict_idx.push((r % 4) as u32);
                c_dict_n.push(true);
            }

            if r % 8 == 0 {
                c_bin.append_null();
            } else if r % 2 == 0 {
                c_bin.try_append(&[1, 2, 3, (g & 0xFF) as u8]).unwrap();
            } else {
                let payload = format!("binary_ool_payload_{g:06}");
                c_bin.try_append(payload.as_bytes()).unwrap();
            }

            if r % 10 == 0 {
                c_var.append_null();
            } else {
                let v = VariantValue::string(&format!("var_{g}")).unwrap();
                c_var.try_append_value(&v).unwrap();
            }
        }

        let cols = vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bk),
                nulls: Some(bk_nulls.freeze()),
            }),
            Vector::Flat(FlatVector::Boolean {
                values: c_bool.freeze(),
                nulls: Some(c_bool_n.freeze()),
            }),
            Vector::Flat(FlatVector::Int8 {
                values: AlignedBuffer::from_slice(&c_i8),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int16 {
                values: AlignedBuffer::from_slice(&c_i16),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&c_i32),
                nulls: None,
            }),
            Vector::Flat(FlatVector::UInt8 {
                values: AlignedBuffer::from_slice(&c_u8),
                nulls: None,
            }),
            Vector::Flat(FlatVector::UInt16 {
                values: AlignedBuffer::from_slice(&c_u16),
                nulls: None,
            }),
            Vector::Flat(FlatVector::UInt32 {
                values: AlignedBuffer::from_slice(&c_u32),
                nulls: None,
            }),
            Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(&c_u64),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float32 {
                values: AlignedBuffer::from_slice(&c_f32),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&c_f64),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Date32 {
                values: AlignedBuffer::from_slice(&c_date),
                nulls: None,
            }),
            Vector::Flat(FlatVector::TimestampMicros {
                values: AlignedBuffer::from_slice(&c_ts),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&c_dec),
                precision: 18,
                scale: 2,
                nulls: Some(c_dec_n.freeze()),
            }),
            Vector::Flat(c_utf8.finish()),
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_values),
                indices: AlignedBuffer::from_slice(&c_dict_idx),
                nulls: Some(c_dict_n.freeze()),
            }),
            Vector::Flat(c_bin.finish()),
            Vector::Flat(c_var.finish()),
            Vector::new_constant(ScalarValue::Int32(777 + b as i32), len),
        ];
        let mut rv = RowVector::new_with_rows(Arc::clone(&schema), cols, len).unwrap();
        if b % 2 == 1 {
            let mask: Vec<bool> = (0..len).map(|i| i % 3 != 0).collect();
            rv = rv.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
        }
        for r in rv.active_indices() {
            logical_rows.push(
                (0..schema.len())
                    .map(|c| rv.column(c).get_scalar(r))
                    .collect(),
            );
        }
        batches.push(rv);
    }

    (schema, batches, logical_rows)
}

#[test]
fn tuple_container_wide_mixed_types_matches_oracle_across_all_join_types() {
    // 1. Small multi-batch / filtered dimension tables (<= 16_384 rows) must remain columnar so
    //    downstream dictionary-encoding and uniqueness fast paths stay active.
    let (small_schema, small_batches, _) = make_wide_build_batches(4, 64, 40);
    let fast_paths = goose_exec::FastPathSwitches::default();
    let small_table = HashJoinTable::build_with_spec(
        small_batches,
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: small_schema,
            build_key_exprs: &[col("bk")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(MemoryPool::new(64 * 1024 * 1024)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(
        !small_table.uses_tuple_store(),
        "small multi-batch filtered dimension build (<= 16_384 rows) must keep columnar build_batch"
    );

    // 2. Large multi-batch mixed-type build (> 16_384 active rows) uses paged TupleContainer.
    let (build_schema, build_batches, build_rows) = make_wide_build_batches(8, 2_560, 4_000);
    assert!(build_rows.len() > 16_384);
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int32, false),
    ]));
    // Include matches, misses, duplicates, and NULLs on probe side.
    let mut pk = Vec::new();
    let mut pk_n = MutableBitmap::with_capacity(60);
    let mut pv = Vec::new();
    for i in 0..60i64 {
        if i % 10 == 0 {
            pk.push(0);
            pk_n.push(false);
        } else if i % 3 == 0 {
            pk.push(999_999_999);
            pk_n.push(true);
        } else {
            pk.push((i % 25) * 100_000);
            pk_n.push(true);
        }
        pv.push(i as i32);
    }
    let probe_batch = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk),
                nulls: Some(pk_n.freeze()),
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&pv),
                nulls: None,
            }),
        ],
        60,
    )
    .unwrap();
    let probe_rows: Vec<Vec<ScalarValue>> = (0..probe_batch.num_rows)
        .map(|r| {
            vec![
                probe_batch.column(0).get_scalar(r),
                probe_batch.column(1).get_scalar(r),
            ]
        })
        .collect();

    // Index build rows by key once for fast O(1) oracle lookup across all join types.
    let mut build_by_key: std::collections::HashMap<Option<i64>, Vec<usize>> =
        std::collections::HashMap::new();
    for (bi, br) in build_rows.iter().enumerate() {
        let k = match br[0] {
            ScalarValue::Int64(v) => Some(v),
            ScalarValue::Null(_) => None,
            ref other => panic!("unexpected key scalar: {other:?}"),
        };
        build_by_key.entry(k).or_default().push(bi);
    }

    let combined_schema = Arc::new(probe_schema.merge(&build_schema));
    let pool = MemoryPool::new(256 * 1024 * 1024);

    for null_eq in [false, true] {
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
        ] {
            let table = HashJoinTable::build_with_spec(
                build_batches.clone(),
                goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
                    build_schema: Arc::clone(&build_schema),
                    build_key_exprs: &[col("bk")],
                    join_type,
                    right_output_indices: None,
                    metrics: OperatorMetrics::new_arc(),
                    drivers: 4,
                    memory_pool: Some(Arc::clone(&pool)),
                    null_equals_null: &[null_eq],
                    fast_paths: &fast_paths,
                },
                None,
            )
            .unwrap();
            assert!(
                table.uses_tuple_store(),
                "multi-batch wide build (> 16_384 rows) must use paged TupleContainer"
            );

            let out_schema = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => Arc::clone(&probe_schema),
                JoinType::RightSemi => Arc::clone(&build_schema),
                _ => Arc::clone(&combined_schema),
            };
            let spec = ProbeSpec {
                probe_keys: &[col("pk")],
                residual_filter: None,
                output_schema: &out_schema,
                output_projection: None,
                batch_size: 257,
            };
            let mut out_batches = Vec::new();
            let mut scratch = JoinProbeScratch::default();
            table
                .probe_with_scratch(&probe_batch, &spec, &mut scratch, |b| {
                    out_batches.push(b);
                    Ok(())
                })
                .unwrap();
            if matches!(
                join_type,
                JoinType::Right | JoinType::Full | JoinType::RightSemi
            ) {
                table
                    .for_each_unmatched_right(
                        &probe_schema,
                        &out_schema,
                        None,
                        513,
                        || Ok(()),
                        |b| {
                            out_batches.push(b);
                            Ok(())
                        },
                    )
                    .unwrap();
            }

            // Build reference oracle rows using indexed key lookup.
            let null_build: Vec<ScalarValue> = build_schema
                .fields
                .iter()
                .map(|f| ScalarValue::Null(f.data_type.clone()))
                .collect();
            let null_probe: Vec<ScalarValue> = probe_schema
                .fields
                .iter()
                .map(|f| ScalarValue::Null(f.data_type.clone()))
                .collect();
            let mut expected = Vec::new();
            let mut build_matched = vec![false; build_rows.len()];
            for pr in &probe_rows {
                let pk_opt = match pr[0] {
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Null(_) => None,
                    ref other => panic!("unexpected probe key: {other:?}"),
                };
                let matched_indices = if pk_opt.is_none() && !null_eq {
                    None
                } else {
                    build_by_key.get(&pk_opt)
                };
                let any = matched_indices.is_some_and(|v| !v.is_empty());
                if let Some(indices) = matched_indices {
                    for &bi in indices {
                        build_matched[bi] = true;
                        if matches!(
                            join_type,
                            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
                        ) {
                            let mut row = pr.clone();
                            row.extend(build_rows[bi].iter().cloned());
                            expected.push(row);
                        }
                    }
                }
                match join_type {
                    JoinType::Left | JoinType::Full if !any => {
                        let mut row = pr.clone();
                        row.extend(null_build.iter().cloned());
                        expected.push(row);
                    }
                    JoinType::LeftSemi if any => expected.push(pr.clone()),
                    JoinType::LeftAnti if !any => expected.push(pr.clone()),
                    _ => {}
                }
            }
            for (bi, br) in build_rows.iter().enumerate() {
                match join_type {
                    JoinType::Right | JoinType::Full if !build_matched[bi] => {
                        let mut row = null_probe.clone();
                        row.extend(br.iter().cloned());
                        expected.push(row);
                    }
                    JoinType::RightSemi if build_matched[bi] => {
                        expected.push(br.clone());
                    }
                    _ => {}
                }
            }
            expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));

            let actual = collect_sorted_rows(&out_batches);
            assert_eq!(
                actual, expected,
                "mismatch for join_type={join_type:?} null_eq={null_eq}"
            );

            drop(table);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn large_build_probe_matches_oracle_for_u128_utf8_and_composite_keys() {
    let build_rows = 20_000usize;
    let probe_rows = 300usize;

    // 1. DomainU128: two full-range Int64 keys spanning i64::MIN..=i64::MAX.
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Int64, true),
            Field::new("v", DataType::Int32, false),
        ]));
        let mut bk1 = Vec::with_capacity(build_rows);
        let mut bk2 = Vec::with_capacity(build_rows);
        let mut bv = Vec::with_capacity(build_rows);
        for i in 0..build_rows as i64 {
            match i {
                0 => {
                    bk1.push(i64::MIN);
                    bk2.push(i64::MAX);
                }
                1 => {
                    bk1.push(i64::MAX);
                    bk2.push(i64::MIN);
                }
                2 | 3 => {
                    bk1.push(42);
                    bk2.push(-42);
                }
                _ => {
                    bk1.push(i * 10_000);
                    bk2.push(-i * 10_000);
                }
            }
            bv.push(i as i32);
        }
        let build_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&bk1),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&bk2),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&bv),
                    nulls: None,
                }),
            ],
            build_rows,
        )
        .unwrap();

        let mut pk1 = Vec::with_capacity(probe_rows);
        let mut pk2 = Vec::with_capacity(probe_rows);
        let mut pv = Vec::with_capacity(probe_rows);
        let mut pvalid = MutableBitmap::new_all_set(probe_rows);
        for r in 0..probe_rows as i64 {
            match r % 6 {
                0 => {
                    pk1.push(i64::MIN);
                    pk2.push(i64::MAX);
                }
                1 => {
                    pk1.push(42);
                    pk2.push(-42);
                }
                2 => {
                    pk1.push((r + 10) * 10_000);
                    pk2.push(-(r + 10) * 10_000);
                }
                3 => {
                    pk1.push(999_999_999_999);
                    pk2.push(999_999_999_999);
                }
                4 => {
                    pk1.push(42);
                    pk2.push(-42);
                    pvalid.unset(r as usize);
                }
                _ => {
                    pk1.push(i64::MAX);
                    pk2.push(i64::MIN);
                }
            }
            pv.push(r as i32);
        }
        let probe_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&pk1),
                    nulls: Some(pvalid.freeze()),
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&pk2),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&pv),
                    nulls: None,
                }),
            ],
            probe_rows,
        )
        .unwrap();
        assert_probe_matches_oracle(&schema, &build_batch, &probe_batch, &[col("k1"), col("k2")]);
    }

    // 2. Single Utf8 key (inline + out-of-line + duplicates + NULLs).
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sk", DataType::Utf8, true),
            Field::new("v", DataType::Int32, false),
        ]));
        let mut b_str = StringViewBuilder::with_capacity(build_rows);
        let mut b_v = Vec::with_capacity(build_rows);
        for i in 0..build_rows {
            match i {
                0 | 1 => b_str.append_str("dup_inline"),
                2 | 3 => b_str.append_str("duplicate_out_of_line_key_payload_0001"),
                4 => b_str.append_null(),
                _ if i % 2 == 0 => b_str.append_str(&format!("k_{i}")),
                _ => b_str.append_str(&format!("long_utf8_build_key_number_{i:07}")),
            }
            b_v.push(i as i32);
        }
        let build_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(b_str.finish()),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&b_v),
                    nulls: None,
                }),
            ],
            build_rows,
        )
        .unwrap();

        let mut p_str = StringViewBuilder::with_capacity(probe_rows);
        let mut p_v = Vec::with_capacity(probe_rows);
        for r in 0..probe_rows {
            match r % 6 {
                0 => p_str.append_str("dup_inline"),
                1 => p_str.append_str("duplicate_out_of_line_key_payload_0001"),
                2 => p_str.append_str(&format!("k_{}", (r + 10) * 2)),
                3 => p_str.append_str(&format!(
                    "long_utf8_build_key_number_{:07}",
                    (r + 10) * 2 + 1
                )),
                4 => p_str.append_null(),
                _ => p_str.append_str(&format!("missing_key_probe_{r:06}")),
            }
            p_v.push(r as i32);
        }
        let probe_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(p_str.finish()),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&p_v),
                    nulls: None,
                }),
            ],
            probe_rows,
        )
        .unwrap();
        assert_probe_matches_oracle(&schema, &build_batch, &probe_batch, &[col("sk")]);
    }

    // 3. Multi-column Generic key (Utf8 + Decimal128).
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sk", DataType::Utf8, true),
            Field::new("dk", DataType::Decimal(18, 2), true),
            Field::new("v", DataType::Int32, false),
        ]));
        let mut b_str = StringViewBuilder::with_capacity(build_rows);
        let mut b_dec = Vec::with_capacity(build_rows);
        let mut b_v = Vec::with_capacity(build_rows);
        for i in 0..build_rows {
            if i < 3 {
                b_str.append_str("shared_composite_key");
                b_dec.push(12345);
            } else {
                b_str.append_str(&format!("grp_{}", i % 500));
                b_dec.push(i as i128 * 100);
            }
            b_v.push(i as i32);
        }
        let build_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(b_str.finish()),
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&b_dec),
                    precision: 18,
                    scale: 2,
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&b_v),
                    nulls: None,
                }),
            ],
            build_rows,
        )
        .unwrap();

        let mut p_str = StringViewBuilder::with_capacity(probe_rows);
        let mut p_dec = Vec::with_capacity(probe_rows);
        let mut p_v = Vec::with_capacity(probe_rows);
        for r in 0..probe_rows {
            match r % 4 {
                0 => {
                    p_str.append_str("shared_composite_key");
                    p_dec.push(12345);
                }
                1 => {
                    let idx = r + 50;
                    p_str.append_str(&format!("grp_{}", idx % 500));
                    p_dec.push(idx as i128 * 100);
                }
                2 => {
                    p_str.append_str("shared_composite_key");
                    p_dec.push(99999);
                }
                _ => {
                    p_str.append_str("no_match_group_string");
                    p_dec.push(0);
                }
            }
            p_v.push(r as i32);
        }
        let probe_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::Flat(p_str.finish()),
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&p_dec),
                    precision: 18,
                    scale: 2,
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&p_v),
                    nulls: None,
                }),
            ],
            probe_rows,
        )
        .unwrap();
        assert_probe_matches_oracle(&schema, &build_batch, &probe_batch, &[col("sk"), col("dk")]);
    }
}

/// Probes one build batch with every hash join type and checks the emitted rows, the matched
/// build flags and `mark_matching_rows` against a map from key values to build rows.
fn assert_probe_matches_oracle(
    schema: &Arc<Schema>,
    build_batch: &RowVector,
    probe_batch: &RowVector,
    keys: &[Expr],
) {
    // Keys are the leading columns. A NULL key matches nothing.
    let key_of = |batch: &RowVector, row: usize| {
        let values: Vec<_> = (0..keys.len())
            .map(|c| batch.column(c).get_scalar(row))
            .collect();
        (!values.iter().any(ScalarValue::is_null)).then(|| format!("{values:?}"))
    };
    let mut build_rows: HashMap<String, Vec<usize>> = HashMap::new();
    for row in 0..build_batch.num_rows {
        if let Some(key) = key_of(build_batch, row) {
            build_rows.entry(key).or_default().push(row);
        }
    }
    let hits = |batch: &RowVector, row: usize| {
        key_of(batch, row)
            .and_then(|key| build_rows.get(&key))
            .map_or(&[][..], Vec::as_slice)
    };
    let null_row: Vec<_> = schema
        .fields
        .iter()
        .map(|f| ScalarValue::Null(f.data_type.clone()))
        .collect();

    let out_both = Arc::new(schema.merge(schema));
    let sparse_mask: Vec<bool> = (0..probe_batch.num_rows).map(|i| i % 2 == 0).collect();
    let sparse_probe = probe_batch
        .clone()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &sparse_mask,
        )));

    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi => Arc::clone(schema),
            _ => Arc::clone(&out_both),
        };
        for p_batch in [probe_batch, &sparse_probe] {
            let mut expected = Vec::new();
            let mut expected_flags = vec![false; build_batch.num_rows];
            for row in p_batch.active_indices() {
                let matches = hits(p_batch, row);
                let left = p_batch.get_row(row);
                for &hit in matches {
                    expected_flags[hit] = true;
                }
                match join_type {
                    JoinType::LeftSemi if !matches.is_empty() => expected.push(left),
                    JoinType::LeftAnti if matches.is_empty() => expected.push(left),
                    JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi => {}
                    _ => {
                        for &hit in matches {
                            expected.push([left.clone(), build_batch.get_row(hit)].concat());
                        }
                        if matches.is_empty()
                            && matches!(join_type, JoinType::Left | JoinType::Full)
                        {
                            expected.push([left, null_row.clone()].concat());
                        }
                    }
                }
            }
            expected.sort_by_key(|row| format!("{row:?}"));

            let table = HashJoinTable::build_with_spec(
                vec![build_batch.clone()],
                goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
                    build_schema: Arc::clone(schema),
                    build_key_exprs: keys,
                    join_type,
                    right_output_indices: None,
                    metrics: OperatorMetrics::new_arc(),
                    drivers: 4,
                    memory_pool: None,
                    null_equals_null: &[],
                    fast_paths: &FastPathSwitches::default(),
                },
                None,
            )
            .unwrap();
            let spec = ProbeSpec {
                probe_keys: keys,
                residual_filter: None,
                output_schema: &out_schema,
                output_projection: None,
                batch_size: 29,
            };
            let mut actual = Vec::new();
            let mut scratch = JoinProbeScratch::default();
            table
                .probe_with_scratch(p_batch, &spec, &mut scratch, |b| {
                    actual.push(b);
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                collect_sorted_rows(&actual),
                expected,
                "join_type={join_type:?}"
            );
            if matches!(
                join_type,
                JoinType::Right | JoinType::Full | JoinType::RightSemi
            ) {
                let flags: Vec<bool> = table
                    .matched_build
                    .iter()
                    .map(|f| f.load(Ordering::Relaxed))
                    .collect();
                assert_eq!(
                    flags, expected_flags,
                    "matched_build mismatch for {join_type:?}"
                );
            }

            if join_type == JoinType::Inner {
                let flat_keys: Vec<FlatVector> = (0..keys.len())
                    .map(|i| p_batch.column(i).to_flat())
                    .collect();
                let mut keep = vec![false; p_batch.num_rows];
                table.mark_matching_rows(
                    &flat_keys,
                    p_batch.num_rows,
                    p_batch.selection.as_ref(),
                    &mut keep,
                    &mut scratch,
                );
                let mut expected_keep = vec![false; p_batch.num_rows];
                for row in p_batch.active_indices() {
                    expected_keep[row] = !hits(p_batch, row).is_empty();
                }
                assert_eq!(keep, expected_keep, "mark_matching_rows mismatch");
            }
        }
    }
}

#[test]
fn tight_memory_grace_spill_parity_with_salted_tuple_container() {
    let left_k = Field::new("lk", DataType::Int64, true).with_id(ColumnId(1));
    let left_v = Field::new("lv", DataType::Utf8, true).with_id(ColumnId(2));
    let right_k = Field::new("rk", DataType::Int64, true).with_id(ColumnId(3));
    let right_p1 = Field::new("rp1", DataType::Utf8, true).with_id(ColumnId(4));
    let right_p2 = Field::new("rp2", DataType::Decimal(18, 2), true).with_id(ColumnId(5));

    let left_schema = Schema::new(vec![left_k.clone(), left_v.clone()]);
    let right_schema = Schema::new(vec![right_k.clone(), right_p1.clone(), right_p2.clone()]);
    let joined_schema = Schema::new(vec![
        left_k.clone(),
        left_v.clone(),
        right_k.clone(),
        right_p1.clone(),
        right_p2.clone(),
    ]);

    let left_rows: Vec<Vec<ScalarValue>> = (0..1_200i64)
        .map(|i| {
            vec![
                if i % 37 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i % 900) * 100_003)
                },
                ScalarValue::Utf8(format!("left_row_payload_{i:06}")),
            ]
        })
        .collect();
    let pad = "x".repeat(400);
    let right_rows: Vec<Vec<ScalarValue>> = (0..3_000i64)
        .map(|i| {
            vec![
                if i % 41 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i % 1_000) * 100_003)
                },
                ScalarValue::Utf8(format!("right_wide_tuple_{pad}_{i:06}")),
                ScalarValue::Decimal128(i as i128 * 100 + 5, 18, 2),
            ]
        })
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let spill_runtime: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));

    let catalog_map = std::collections::HashMap::new();

    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
            JoinType::RightSemi => right_schema.clone(),
            _ => joined_schema.clone(),
        };
        let residual =
            matches!(join_type, JoinType::Inner | JoinType::Left).then(|| Expr::BinaryExpr {
                left: Box::new(col_ref(&right_p2)),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal(ScalarValue::Decimal128(50_000, 18, 2))),
                data_type: DataType::Boolean,
            });
        let plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::Values {
                schema: left_schema.clone(),
                rows: left_rows.clone(),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: right_schema.clone(),
                rows: right_rows.clone(),
            }),
            join_type,
            on: vec![(col_ref(&left_k), col_ref(&right_k))],
            null_equals_null: vec![false],
            filter: residual,
            schema: out_schema,
            output_projection: None,
        };

        let cfg_mem = ExecutionConfig::default().with_num_drivers(2);
        let ctx_mem = ExecutionContext::local(&cfg_mem, &catalog_map);
        let (mem_batches, _) = execute_physical_plan(&plan, &ctx_mem).unwrap();

        let spill_limit = 2 * 1024 * 1024;
        let tight_pool = MemoryPool::new(spill_limit);
        let cfg_spill = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(256)
            .with_memory_limit_bytes(Some(spill_limit));
        let ctx_spill = ExecutionContext::local(&cfg_spill, &catalog_map)
            .with_memory_pool(Arc::clone(&tight_pool))
            .with_spill_runtime(Arc::clone(&spill_runtime));
        let mut stream = execute_physical_plan_stream(&plan, &ctx_spill).unwrap();
        let mut spill_rows = Vec::new();
        for batch in &mut stream {
            let batch = batch.unwrap();
            for r in batch.active_indices() {
                spill_rows.push(
                    (0..batch.columns.len())
                        .map(|c| batch.column(c).get_scalar(r))
                        .collect::<Vec<_>>(),
                );
            }
        }
        drop(stream);
        spill_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));

        assert_eq!(
            spill_rows,
            collect_sorted_rows(&mem_batches),
            "Grace spill parity mismatch for {join_type:?}"
        );
        assert_eq!(tight_pool.reserved_bytes(), 0);
    }
    assert!(
        spill_runtime.bytes_spilled() > 0,
        "expected tight memory pool to trigger Grace external spill"
    );
}

#[test]
fn salted_serial_fallback_accounts_transient_memory_and_triggers_grace_spill() {
    // Build > 131_072 sparse Int64 keys so Lookup chooses Storage::DomainU64 (salted
    // directory, bypassing Direct) and attempts sharded build with 4 workers.
    let rows = 200_000usize;
    let keys: Vec<i64> = (0..rows as i64).map(|i| i * 10_007).collect();
    let vals: Vec<i64> = (0..rows as i64).map(|i| i * 3 + 1).collect();
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]));
    let build_batch = RowVector::new_with_rows(
        Arc::clone(&build_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&vals),
                nulls: None,
            }),
        ],
        rows,
    )
    .unwrap();

    // 1. Measure steady-state retained bytes with an ample pool.
    let ample_pool = MemoryPool::new(128 * 1024 * 1024);
    let fast_paths = goose_exec::FastPathSwitches::default();
    let ample_table = HashJoinTable::build_with_spec(
        vec![build_batch.clone()],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&build_schema),
            build_key_exprs: &[col("bk")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(Arc::clone(&ample_pool)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    let retained_bytes = ample_pool.reserved_bytes();
    assert!(retained_bytes > 0);
    drop(ample_table);
    assert_eq!(ample_pool.reserved_bytes(), 0);

    // 2. Budget below retained_bytes MUST fail with MemoryLimitExceeded and release all
    //    reservations (0 leaked bytes), enabling Grace external spill.
    let too_tight_limit = retained_bytes.saturating_sub(512 * 1024);
    let tight_pool = MemoryPool::new(too_tight_limit);
    let err = HashJoinTable::build_with_spec(
        vec![build_batch.clone()],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&build_schema),
            build_key_exprs: &[col("bk")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(Arc::clone(&tight_pool)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .err()
    .expect("build below retained footprint must fail with MemoryLimitExceeded");
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // 3. Budget just above retained_bytes (far below sharded workspace ~3.7 MiB): sharded build
    //    declines cleanly and falls back to zero-temp `build_salted_serial` (0 B/row transient
    //    heap), succeeding without overshooting the tight budget and settling at `retained_bytes`.
    let serial_fit_limit = retained_bytes + 256 * 1024;
    let serial_pool = MemoryPool::new(serial_fit_limit);
    let serial_table = HashJoinTable::build_with_spec(
        vec![build_batch],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&build_schema),
            build_key_exprs: &[col("bk")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(Arc::clone(&serial_pool)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        serial_pool.reserved_bytes(),
        retained_bytes,
        "serial salted build must release transient source + row_slots reservation after build"
    );
    drop(serial_table);
    assert_eq!(serial_pool.reserved_bytes(), 0);

    // 4. End-to-end physical plan under the same tight serial-fallback budget must seamlessly
    //    trigger Grace external spill and match the in-memory result.
    let lk = Field::new("lk", DataType::Int64, false).with_id(ColumnId(1));
    let rk = Field::new("rk", DataType::Int64, false).with_id(ColumnId(2));
    let rv = Field::new("rv", DataType::Int64, false).with_id(ColumnId(3));
    let left_schema = Schema::new(vec![lk.clone()]);
    let right_schema = Schema::new(vec![rk.clone(), rv.clone()]);
    let out_schema = Schema::new(vec![lk.clone(), rk.clone(), rv.clone()]);

    let left_rows: Vec<Vec<ScalarValue>> = (0..500i64)
        .map(|i| vec![ScalarValue::Int64((i * 397) * 10_007)])
        .collect();
    let right_rows: Vec<Vec<ScalarValue>> = (0..rows as i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i * 10_007),
                ScalarValue::Int64(i * 3 + 1),
            ]
        })
        .collect();

    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Values {
            schema: left_schema,
            rows: left_rows,
        }),
        right: Box::new(PhysicalPlan::Values {
            schema: right_schema,
            rows: right_rows,
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&lk), col_ref(&rk))],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema,
        output_projection: None,
    };

    let catalog_map = std::collections::HashMap::new();
    let cfg_mem = ExecutionConfig::default().with_num_drivers(4);
    let ctx_mem = ExecutionContext::local(&cfg_mem, &catalog_map);
    let (mem_batches, _) = execute_physical_plan(&plan, &ctx_mem).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let spill_runtime: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
    let spill_pool = MemoryPool::new(too_tight_limit);
    let cfg_spill = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(4096)
        .with_memory_limit_bytes(Some(too_tight_limit));
    let ctx_spill = ExecutionContext::local(&cfg_spill, &catalog_map)
        .with_memory_pool(Arc::clone(&spill_pool))
        .with_spill_runtime(Arc::clone(&spill_runtime));
    let mut stream = execute_physical_plan_stream(&plan, &ctx_spill).unwrap();
    let mut spill_batches = Vec::new();
    for batch in &mut stream {
        spill_batches.push(batch.unwrap());
    }
    drop(stream);

    assert_eq!(
        collect_sorted_rows(&spill_batches),
        collect_sorted_rows(&mem_batches),
        "Grace spill triggered from salted serial fallback must match in-memory join"
    );
    assert!(
        spill_runtime.bytes_spilled() > 0,
        "expected tight serial-fallback pool budget to trigger Grace spill"
    );
    assert_eq!(spill_pool.reserved_bytes(), 0);
}
