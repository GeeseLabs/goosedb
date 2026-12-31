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

//! Correctness, memory-pool/spill, and `--release` benchmark verification for Wave 2 D2:
//! 1. Multi-column normalized binary sort keys + parallel MSD/LSD radix sort.
//! 2. Unboxed columnar `TopN` candidate buffering with `TopNCutoff` & spill fallback.
//! 3. General hash-partitioned `TopNRowNumber` (`Window.partition_limit`) across all rank
//!    functions, key types, and directions.
//! 4. Columnar sliding window segment tree (`BIT_*`, `BOOL_*`, `STDDEV_*`, `VAR_*`, and
//!    non-monotonic `RANGE` `MIN`/`MAX`/float `SUM`/`AVG`).

use std::sync::Arc;

use fastant::Instant;
use goose_exec::config::ExecutionConfig;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::AggSlot;
use goose_exec::test_utils::operators::hash_agg::AggSpec;
use goose_exec::test_utils::operators::sort::FinishSortParams;
use goose_exec::test_utils::operators::sort::LocalSortState;
use goose_exec::test_utils::operators::sort::LocalTopNState;
use goose_exec::test_utils::operators::sort::SortPrograms;
use goose_exec::test_utils::operators::sort::TopNCutoff;
use goose_exec::test_utils::operators::sort::compare_scalars_with_sort;
use goose_exec::test_utils::operators::sort::merge_topn_states;
use goose_exec::test_utils::operators::sort::sort_batches_parallel;
use goose_exec::test_utils::operators::window::RankPrefix;
use goose_exec::test_utils::operators::window::execute_batches_with_pool;
use goose_exec::test_utils::operators::window::frames::SlidingSegmentTree;
use goose_exec::test_utils::operators::window::spill::WindowPartitionWriters;
use goose_exec::test_utils::operators::window::spill::WindowStage;
use goose_io::DiskSpillRuntime;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::FrameBound;
use goose_ir::RangeOffset;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_test_kit::comparison::Comparison;
use goose_test_kit::comparison::FloatIdentity;
use goose_test_kit::comparison::compare_values;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    for b in batches {
        for r in b.active_indices() {
            out.push(b.get_row(r));
        }
    }
    out
}

fn collect_stream(
    stream: goose_exec::test_utils::spill_buffer::BatchStream,
) -> Vec<Vec<ScalarValue>> {
    let mut batches = Vec::new();
    while let Some(b) = stream.next_batch().unwrap() {
        batches.push(b);
    }
    collect_rows(&batches)
}

fn reference_sort(
    rows: &[Vec<ScalarValue>],
    key_cols: &[usize],
    specs: &[SortExpr],
) -> Vec<Vec<ScalarValue>> {
    let mut indexed: Vec<(usize, Vec<ScalarValue>)> = rows.iter().cloned().enumerate().collect();
    indexed.sort_by(|(ia, a), (ib, b)| {
        for (&col_idx, spec) in key_cols.iter().zip(specs) {
            let ord = compare_scalars_with_sort(&a[col_idx], &b[col_idx], spec);
            if !ord.is_eq() {
                return ord;
            }
        }
        ia.cmp(ib)
    });
    indexed.into_iter().map(|(_, r)| r).collect()
}

fn assert_rows_eq(actual: &[Vec<ScalarValue>], expected: &[Vec<ScalarValue>]) {
    assert_eq!(actual.len(), expected.len(), "row count mismatch");
    for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(a.len(), e.len(), "row {i} column count mismatch");
        for (c, (av, ev)) in a.iter().zip(e).enumerate() {
            match (av, ev) {
                (ScalarValue::Float32(x), ScalarValue::Float32(y)) => {
                    assert_eq!(
                        goose_ir::types::OrderedF32(*x),
                        goose_ir::types::OrderedF32(*y),
                        "row {i} col {c}: {x} != {y}"
                    );
                }
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                    assert_eq!(
                        goose_ir::types::OrderedF64(*x),
                        goose_ir::types::OrderedF64(*y),
                        "row {i} col {c}: {x} != {y}"
                    );
                }
                _ => assert_eq!(av, ev, "row {i} col {c}"),
            }
        }
    }
}

// =============================================================================
// 1. Multi-column Normalized Sort Keys & Parallel MSD/LSD Radix Sort
// =============================================================================

#[test]
fn normalized_radix_sort_all_types_nulls_floats_and_tie_stability() {
    let mut rng = Rng::new(0xDEAD_BEEF_1234_5678);
    let schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i16", DataType::Int16, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("dec", DataType::Decimal(18, 2), true),
        Field::new("short_s", DataType::Utf8, true),
        Field::new("long_s", DataType::Utf8, true),
        Field::new("seq", DataType::Int64, false),
    ]));

    let special_f64 = [
        f64::NEG_INFINITY,
        -1e12,
        -1.5,
        -0.0,
        0.0,
        1.5,
        1e12,
        f64::INFINITY,
        f64::NAN,
        -f64::NAN,
    ];
    let special_f32 = [
        f32::NEG_INFINITY,
        -42.25,
        -0.0,
        0.0,
        42.25,
        f32::INFINITY,
        f32::NAN,
    ];
    let short_vals = ["", "\0", "a", "a\0", "a\0\0", "a\0b", "ab", "z"];
    let long_prefix = "shared_long_prefix_exceeding_12_bytes_";

    // Build 12 batches of 200 rows each (2,400 rows total) including selection masks on some.
    let mut batches = Vec::new();
    let mut seq = 0i64;
    for bi in 0..12 {
        let len = 200;
        let mut c0 = Vec::with_capacity(len);
        let mut c1 = Vec::with_capacity(len);
        let mut c2 = Vec::with_capacity(len);
        let mut c3 = Vec::with_capacity(len);
        let mut c4 = Vec::with_capacity(len);
        let mut c5 = Vec::with_capacity(len);
        let mut c6 = Vec::with_capacity(len);
        let mut c7 = Vec::with_capacity(len);
        let mut c8 = Vec::with_capacity(len);
        for _ in 0..len {
            let r = rng.next_u64();
            c0.push(if r.is_multiple_of(5) {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean((r & 1) == 0)
            });
            c1.push(if (r >> 3).is_multiple_of(7) {
                ScalarValue::Null(DataType::Int16)
            } else {
                ScalarValue::Int16(((r >> 8) as i16) % 19)
            });
            c2.push(if (r >> 5).is_multiple_of(9) {
                ScalarValue::Null(DataType::UInt32)
            } else {
                ScalarValue::UInt32((r >> 16) as u32 % 17)
            });
            c3.push(if (r >> 7).is_multiple_of(6) {
                ScalarValue::Null(DataType::Float32)
            } else {
                ScalarValue::Float32(special_f32[(r as usize) % special_f32.len()])
            });
            c4.push(if (r >> 9).is_multiple_of(6) {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(special_f64[((r >> 11) as usize) % special_f64.len()])
            });
            c5.push(if (r >> 13).is_multiple_of(8) {
                ScalarValue::Null(DataType::Decimal(18, 2))
            } else {
                ScalarValue::Decimal128((((r >> 17) as i128) % 23) - 11, 18, 2)
            });
            c6.push(if (r >> 19).is_multiple_of(7) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(short_vals[((r >> 21) as usize) % short_vals.len()].to_owned())
            });
            c7.push(if (r >> 23).is_multiple_of(7) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("{long_prefix}{:03}", (r >> 27) % 29))
            });
            c8.push(ScalarValue::Int64(seq));
            seq += 1;
        }
        let mut rv = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Boolean, &c0).unwrap(),
                Vector::from_scalars(&DataType::Int16, &c1).unwrap(),
                Vector::from_scalars(&DataType::UInt32, &c2).unwrap(),
                Vector::from_scalars(&DataType::Float32, &c3).unwrap(),
                Vector::from_scalars(&DataType::Float64, &c4).unwrap(),
                Vector::from_scalars(&DataType::Decimal(18, 2), &c5).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &c6).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &c7).unwrap(),
                Vector::from_scalars(&DataType::Int64, &c8).unwrap(),
            ],
        )
        .unwrap();
        if bi % 3 == 1 {
            let mask =
                Bitmap::from_bools(&(0..len).map(|i| i.is_multiple_of(2)).collect::<Vec<_>>());
            rv = rv.with_selection(SelectivityVector::from_bitmap(mask));
        }
        batches.push(rv);
    }

    let input_rows = collect_rows(&batches);
    let cases: &[(&[usize], Vec<SortExpr>)] = &[
        // u64 tier: Boolean + Int16 + UInt32
        (
            &[0, 1],
            vec![
                SortExpr::new(col("b"), false, true),
                SortExpr::new(col("i16"), true, false),
            ],
        ),
        // u128 tier: Float64 + Float32 with -0.0 / NaN / inf / NULLs
        (
            &[4, 3],
            vec![
                SortExpr::new(col("f64"), true, false),
                SortExpr::new(col("f32"), false, true),
            ],
        ),
        // Fixed24 tier: Decimal128 + short Utf8 with embedded NUL bytes
        (
            &[5, 6],
            vec![
                SortExpr::new(col("dec"), false, false),
                SortExpr::new(col("short_s"), true, true),
            ],
        ),
        // Fixed32/48 + prefix tie-break tier: long shared-prefix Utf8 + Decimal128 + Float64
        (
            &[7, 5, 4],
            vec![
                SortExpr::new(col("long_s"), false, true),
                SortExpr::new(col("dec"), true, false),
                SortExpr::new(col("f64"), false, false),
            ],
        ),
    ];

    for (key_cols, specs) in cases {
        let expected = reference_sort(&input_rows, key_cols, specs);
        for drivers in [1usize, 4usize] {
            let sorted = sort_batches_parallel(
                batches.clone(),
                Arc::clone(&schema),
                specs,
                256,
                drivers,
                0..usize::MAX,
            )
            .unwrap();
            assert_rows_eq(&collect_rows(&sorted), &expected);

            // Also test subrange (OFFSET..LIMIT) with tie stability.
            let slice = sort_batches_parallel(
                batches.clone(),
                Arc::clone(&schema),
                specs,
                128,
                drivers,
                100..450,
            )
            .unwrap();
            assert_rows_eq(&collect_rows(&slice), &expected[100..450]);
        }
    }
}

#[test]
fn parallel_radix_sort_large_20k_matches_reference() {
    // Exercises PARALLEL_RADIX_MIN_ROWS (16,384) parallel MSD scatter + per-bucket LSD.
    let n = 20_000usize;
    let mut rng = Rng::new(0xCAFE_BABE_9999);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Float64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let mut batches = Vec::new();
    for bi in 0..5 {
        let m = n / 5;
        let mut k1 = Vec::with_capacity(m);
        let mut k2 = Vec::with_capacity(m);
        let mut id = Vec::with_capacity(m);
        for j in 0..m {
            let r = rng.next_u64();
            k1.push(ScalarValue::Int64((r as i64) % 500));
            k2.push(ScalarValue::Float64(
                ((r >> 16) % 1000) as f64 * 0.25 - 125.0,
            ));
            id.push(ScalarValue::Int64((bi * m + j) as i64));
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &k2).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &id).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let specs = vec![
        SortExpr::new(col("k1"), false, false),
        SortExpr::new(col("k2"), true, false),
    ];
    let expected = reference_sort(&collect_rows(&batches), &[0, 1], &specs);
    let sorted =
        sort_batches_parallel(batches, Arc::clone(&schema), &specs, 1024, 4, 0..usize::MAX)
            .unwrap();
    assert_rows_eq(&collect_rows(&sorted), &expected);
}

// =============================================================================
// 2. Unboxed Columnar TopN Buffer + TopNCutoff + Spill Fallback
// =============================================================================

#[test]
fn columnar_topn_matches_full_sort_with_cutoff_skip_and_multidriver() {
    let mut rng = Rng::new(0x1122_3344_5566_7788);
    let schema = Arc::new(Schema::new(vec![
        Field::new("score", DataType::Int64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("payload", DataType::Float64, false),
    ]));
    let mut batches = Vec::new();
    for _ in 0..16 {
        let m = 512;
        let mut c0 = Vec::with_capacity(m);
        let mut c1 = Vec::with_capacity(m);
        let mut c2 = Vec::with_capacity(m);
        for _ in 0..m {
            let r = rng.next_u64();
            c0.push(if r.is_multiple_of(11) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((r >> 4) % 4000) as i64 - 2000)
            });
            c1.push(if (r >> 7).is_multiple_of(13) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("item_{:04}", (r >> 12) % 300))
            });
            c2.push(ScalarValue::Float64((r >> 24) as f64 * 0.001));
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &c0).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &c1).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &c2).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let specs = Arc::new(vec![
        SortExpr::new(col("score"), false, false),
        SortExpr::new(col("label"), true, true),
        SortExpr::new(col("payload"), true, false),
    ]);
    let all_rows = collect_rows(&batches);
    let expected_all = reference_sort(&all_rows, &[0, 1, 2], &specs);

    for (fetch, skip) in [(10usize, 0usize), (150, 20), (1000, 50)] {
        let pool = MemoryPool::new(64 << 20);
        let cutoff = TopNCutoff::new(&specs, fetch, Some(pool.clone())).unwrap();
        let programs = SortPrograms::new(Arc::clone(&specs));
        let mut d0 = LocalTopNState::new_columnar_with_pool(
            fetch,
            Arc::clone(&programs),
            Some(pool.clone()),
        )
        .with_cutoff(Some(Arc::clone(&cutoff)));
        let mut d1 = LocalTopNState::new_columnar_with_pool(
            fetch,
            Arc::clone(&programs),
            Some(pool.clone()),
        )
        .with_cutoff(Some(Arc::clone(&cutoff)));
        for (i, b) in batches.iter().enumerate() {
            if i.is_multiple_of(2) {
                d0.ingest(b).unwrap();
            } else {
                d1.ingest(b).unwrap();
            }
        }
        assert!(cutoff.current().is_some(), "TopNCutoff must be published");
        cutoff.retire();
        let metrics = OperatorMetrics::new_arc();
        let stream = merge_topn_states(
            vec![d0, d1],
            FinishSortParams {
                schema: Arc::clone(&schema),
                sort_exprs: &specs,
                batch_size: 128,
                drivers: 2,
                fetch: Some(fetch),
                skip,
                memory_pool: Some(pool.clone()),
                spill_runtime: None,
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let got = collect_stream(stream);
        assert_eq!(got.len(), fetch - skip);
        assert_rows_eq(&got, &expected_all[skip..fetch]);
        drop(programs);
        drop(cutoff);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn columnar_topn_spills_cleanly_under_tight_memory_pool() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]));
    let big = "x".repeat(2048);
    let mut batches = Vec::new();
    for bi in 0..8 {
        let m = 256;
        let k: Vec<_> = (0..m)
            .map(|j| ScalarValue::Int64(((7 - bi) * m + (m - 1 - j)) as i64))
            .collect();
        let pad = vec![ScalarValue::Utf8(big.clone()); m];
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &k).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pad).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let specs = Arc::new(vec![SortExpr::new(col("k"), true, false)]);
    let programs = SortPrograms::new(Arc::clone(&specs));
    let fetch = 200usize;
    let pool = MemoryPool::new(512 << 10);
    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let metrics = OperatorMetrics::new_arc();
    let fallback = LocalSortState::with_programs(
        Arc::clone(&schema),
        Arc::clone(&programs),
        64,
        Some(pool.clone()),
        Some(Arc::clone(&spill)),
        Arc::clone(&metrics),
    );
    let mut topn = LocalTopNState::new_with_pool(fetch, programs, Some(pool.clone()))
        .with_fallback(Some(fallback));
    for b in &batches {
        topn.ingest(b).unwrap();
    }
    assert!(
        topn.sorting,
        "expected columnar TopN to spill under 512 KiB budget"
    );
    let stream = merge_topn_states(
        vec![topn],
        FinishSortParams {
            schema: Arc::clone(&schema),
            sort_exprs: &specs,
            batch_size: 64,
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
    let got: Vec<i64> = collect_stream(stream)
        .into_iter()
        .map(|r| r[0].as_integer().unwrap() as i64)
        .collect();
    assert_eq!(got, (0..fetch as i64).collect::<Vec<_>>());
    assert_eq!(pool.reserved_bytes(), 0);
}

// =============================================================================
// 3. General Hash-Partitioned TopNRowNumber (`Window.partition_limit`)
// =============================================================================

fn run_window_reference(
    batches: &[RowVector],
    input: &Schema,
    expr: &WindowExpr,
    limit: usize,
) -> Vec<Vec<ScalarValue>> {
    let mut out_fields = input.fields.clone();
    out_fields.push(Field::new("rk", DataType::Int64, false));
    let out_schema = Schema::new(out_fields.into_vec());
    let config = ExecutionConfig::default().with_num_drivers(2);
    // Run unbounded exact window, then filter `rk <= limit` as the ground-truth oracle.
    let full = execute_batches_with_pool(
        batches,
        input,
        std::slice::from_ref(expr),
        None,
        &out_schema,
        &config,
        None,
    )
    .unwrap();
    let rk_col = input.len();
    let mut rows: Vec<Vec<ScalarValue>> = collect_rows(&full)
        .into_iter()
        .filter(|r| r[rk_col].as_integer().unwrap() <= limit as i128)
        .collect();
    rows.sort();
    rows
}

#[test]
fn general_topn_row_number_matches_exact_across_funcs_types_and_adversarial_order() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("uid", DataType::Int64, true),
            Field::new("dept", DataType::Utf8, true),
            Field::new("ts", DataType::TimestampMicros, true),
            Field::new("amount", DataType::Decimal(18, 2), true),
            Field::new("tag", DataType::Utf8, true),
        ])
        .with_global_ids(),
    );

    // Adversarial ascending `ts` order with ties, NULL partitions, NULL sort keys, >64 partitions.
    let mut batches = Vec::new();
    for bi in 0..10 {
        let m = 256;
        let mut uid = Vec::with_capacity(m);
        let mut dept = Vec::with_capacity(m);
        let mut ts = Vec::with_capacity(m);
        let mut amount = Vec::with_capacity(m);
        let mut tag = Vec::with_capacity(m);
        for j in 0..m {
            let idx = bi * m + j;
            let p = idx % 80;
            uid.push(if p == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(p as i64)
            });
            dept.push(if p.is_multiple_of(7) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("department_long_name_{:02}", p % 15))
            });
            // Introduce ties by dividing by 2 so RANK and DENSE_RANK differ from ROW_NUMBER.
            ts.push(if idx.is_multiple_of(19) {
                ScalarValue::Null(DataType::TimestampMicros)
            } else {
                ScalarValue::TimestampMicros(((idx / 2) as i64) * 1000)
            });
            amount.push(if idx.is_multiple_of(17) {
                ScalarValue::Null(DataType::Decimal(18, 2))
            } else {
                ScalarValue::Decimal128(((idx / 3) as i128) * 100, 18, 2)
            });
            tag.push(if idx.is_multiple_of(23) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("long_order_tag_{:04}", idx / 2))
            });
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &uid).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &dept).unwrap(),
                    Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(18, 2), &amount).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &tag).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    // The last field tells whether batches hold enough rows per partition for the prefix to drop
    // a quarter of them. About three rows per `uid` and batch do not.
    let (c_uid, c_dept, c_ts, c_amount, c_tag) = (
        goose_ir::col_ref(schema.field(0)),
        goose_ir::col_ref(schema.field(1)),
        goose_ir::col_ref(schema.field(2)),
        goose_ir::col_ref(schema.field(3)),
        goose_ir::col_ref(schema.field(4)),
    );
    let specs = vec![
        // Single Int64 partition, TimestampMicros DESC (U128 tier), ROW_NUMBER / RANK / DENSE_RANK
        (
            vec![c_uid.clone()],
            vec![SortExpr::new(c_ts.clone(), false, false)],
            false,
        ),
        // Multi-column partition (Int64 + long Utf8), Decimal128 ASC NULLS FIRST (Fixed24 tier)
        (
            vec![c_uid, c_dept.clone()],
            vec![SortExpr::new(c_amount, true, true)],
            false,
        ),
        // Long Utf8 order key (Scalar fallback tier)
        (vec![c_dept], vec![SortExpr::new(c_tag, false, true)], true),
        // Unpartitioned
        (vec![], vec![SortExpr::new(c_ts, false, false)], true),
    ];

    let config = ExecutionConfig::default().with_num_drivers(2);
    for (part_by, order_by, prunes) in specs {
        for func in [
            WindowFunc::RowNumber,
            WindowFunc::Rank,
            WindowFunc::DenseRank,
        ] {
            let expr = WindowExpr {
                func,
                args: vec![],
                partition_by: part_by.clone(),
                order_by: order_by.clone(),
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            };
            let k = 3usize;
            let expected = run_window_reference(&batches, &schema, &expr, k);

            // Reduce all 10 batches to their rank prefixes first, as a window input sink does.
            let pool = MemoryPool::new(32 << 20);
            let prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(k)).unwrap();
            let mut reduced = Vec::new();
            let mut kept_total = 0usize;
            for b in &batches {
                let out = prefix.reduce(b.clone(), Some(&pool)).unwrap();
                kept_total += out.active_rows();
                if out.active_rows() > 0 {
                    reduced.push(out);
                }
            }
            drop(prefix);
            assert_eq!(pool.reserved_bytes(), 0);
            assert_eq!(kept_total < 2560, prunes, "{func:?} kept {kept_total} rows");

            let mut out_fields = schema.fields.clone();
            out_fields.push(Field::new("rk", DataType::Int64, false));
            let out_schema = Schema::new(out_fields.into_vec());
            let actual_batches = execute_batches_with_pool(
                &reduced,
                &schema,
                std::slice::from_ref(&expr),
                Some(k),
                &out_schema,
                &config,
                Some(pool.clone()),
            )
            .unwrap();
            let mut actual = collect_rows(&actual_batches);
            actual.sort();
            assert_rows_eq(&actual, &expected);
            drop(actual_batches);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    // Tight memory pool: batches pass through unreduced and still match exact.
    let tight_pool = MemoryPool::new(2048);
    let expr = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![goose_ir::col_ref(schema.field(0))],
        order_by: vec![SortExpr::new(
            goose_ir::col_ref(schema.field(2)),
            false,
            false,
        )],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let expected = run_window_reference(&batches, &schema, &expr, 3);
    let prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(3)).unwrap();
    let mut reduced = Vec::new();
    for b in &batches {
        let out = prefix.reduce(b.clone(), Some(&tight_pool)).unwrap();
        assert_eq!(out.num_rows, b.num_rows);
        reduced.push(out);
    }
    drop(prefix);
    assert_eq!(tight_pool.reserved_bytes(), 0);
    let mut out_fields = schema.fields.clone();
    out_fields.push(Field::new("rk", DataType::Int64, false));
    let out_schema = Schema::new(out_fields.into_vec());
    let actual_batches = execute_batches_with_pool(
        &reduced,
        &schema,
        std::slice::from_ref(&expr),
        Some(3),
        &out_schema,
        &config,
        None,
    )
    .unwrap();
    let mut actual = collect_rows(&actual_batches);
    actual.sort();
    assert_rows_eq(&actual, &expected);
}

// =============================================================================
// 4. Sliding Window Segment Tree (BIT_*, BOOL_*, STDDEV_*, VAR_*, Non-Monotonic RANGE)
// =============================================================================

#[test]
fn sliding_segment_tree_matches_agg_slot_across_all_combinable_ops() {
    let mut rng = Rng::new(0xABCD_EF01_2345_6789);
    let n = 400usize;
    let rows: Vec<u32> = (0..n as u32).collect();

    // 1. Bitwise aggregates on Int64 with NULLs and FILTER selection mask.
    let int_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(9) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((rng.next_u64() & 0xFF) as i64 | 0x10)
            }
        })
        .collect();
    let int_flat = Vector::from_scalars(&DataType::Int64, &int_vals)
        .unwrap()
        .to_flat();
    let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(
        &(0..n).map(|i| !i.is_multiple_of(5)).collect::<Vec<_>>(),
    ));
    let int_schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);

    for func in [AggFunc::BitAndAgg, AggFunc::BitOrAgg, AggFunc::BitXorAgg] {
        let spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func,
                args: vec![col("x")],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Int64,
            },
            &int_schema,
        )
        .unwrap();
        let tree = SlidingSegmentTree::try_new(&spec, &int_flat, &rows, Some(&sel)).unwrap();
        for i in 0..n {
            let a = i.saturating_sub(17);
            let b = (i + 13).min(n);
            let got = tree.query_scalar(a, b, &spec).unwrap();
            let mut slot = AggSlot::new(&spec);
            for (offset, val) in int_vals[a..b].iter().enumerate() {
                if sel.is_selected(a + offset) {
                    slot.add_scalar(val);
                }
            }
            let expected = slot.finalize(&spec.output_type).unwrap();
            assert_eq!(got, expected, "{func:?} frame [{a}..{b})");
        }
    }

    // 2. Boolean aggregates (`BOOL_AND`, `BOOL_OR`) with NULLs.
    let bool_vals: Vec<ScalarValue> = (0..n)
        .map(|i| match i % 7 {
            0 => ScalarValue::Null(DataType::Boolean),
            1 => ScalarValue::Boolean(false),
            _ => ScalarValue::Boolean(true),
        })
        .collect();
    let bool_flat = Vector::from_scalars(&DataType::Boolean, &bool_vals)
        .unwrap()
        .to_flat();
    let bool_schema = Schema::new(vec![Field::new("b", DataType::Boolean, true)]);
    for func in [AggFunc::BoolAnd, AggFunc::BoolOr] {
        let spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func,
                args: vec![col("b")],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Boolean,
            },
            &bool_schema,
        )
        .unwrap();
        let tree = SlidingSegmentTree::try_new(&spec, &bool_flat, &rows, None).unwrap();
        for i in 0..n {
            let a = i.saturating_sub(11);
            let b = (i + 5).min(n);
            let got = tree.query_scalar(a, b, &spec).unwrap();
            let mut slot = AggSlot::new(&spec);
            for val in &bool_vals[a..b] {
                slot.add_scalar(val);
            }
            let expected = slot.finalize(&spec.output_type).unwrap();
            assert_eq!(got, expected, "{func:?} frame [{a}..{b})");
        }
    }

    // 3. Variance & Stddev (`VAR_POP`, `VAR_SAMP`, `STDDEV_POP`, `STDDEV_SAMP`) on Float64.
    let flt_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(11) {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(((rng.next_u64() % 10_000) as f64) * 0.01 - 50.0)
            }
        })
        .collect();
    let flt_flat = Vector::from_scalars(&DataType::Float64, &flt_vals)
        .unwrap()
        .to_flat();
    let flt_schema = Schema::new(vec![Field::new("v", DataType::Float64, true)]);
    for func in [
        AggFunc::VarPop,
        AggFunc::VarSamp,
        AggFunc::StddevPop,
        AggFunc::StddevSamp,
    ] {
        let spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func,
                args: vec![col("v")],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Float64,
            },
            &flt_schema,
        )
        .unwrap();
        let tree = SlidingSegmentTree::try_new(&spec, &flt_flat, &rows, None).unwrap();
        for i in 0..n {
            // Test empty/single-element and wide frames alike.
            for (a, b) in [(i, i + 1), (i.saturating_sub(25), (i + 25).min(n))] {
                let got = tree.query_scalar(a, b, &spec).unwrap();
                let mut slot = AggSlot::new(&spec);
                for val in &flt_vals[a..b] {
                    slot.add_scalar(val);
                }
                let expected = slot.finalize(&spec.output_type).unwrap();
                compare_values(
                    &expected,
                    &got,
                    Comparison::Relative {
                        max: 1e-9,
                        justification: "segment tree pairwise float reduction differs in rounding order from sequential AggSlot",
                    },
                    FloatIdentity::Sql,
                )
                .unwrap_or_else(|e| panic!("{func:?} [{a}..{b}): {e}"));
            }
        }
    }
}

#[test]
fn non_monotonic_calendar_month_range_frames_match_exact() {
    // End-of-month timestamps where `ts - INTERVAL '1 month'` clamps (e.g. Mar 31 -> Feb 28),
    // exercising regressing frame bounds in `frames::compute` for MIN/MAX and float SUM/AVG.
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::TimestampMicros, false),
        Field::new("v", DataType::Float64, true),
    ]));
    let day_us = 86_400_000_000i64;
    let base_us = 1_704_067_200_000_000i64; // 2024-01-01 00:00:00Z
    let n = 200usize;
    let ts: Vec<_> = (0..n)
        .map(|i| {
            ScalarValue::TimestampMicros(
                base_us + (i as i64) * day_us + ((i % 7) as i64) * 3_600_000_000,
            )
        })
        .collect();
    let v: Vec<_> = (0..n)
        .map(|i| {
            if i.is_multiple_of(13) {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(((i * 37) % 100) as f64 - 50.0)
            }
        })
        .collect();
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
            Vector::from_scalars(&DataType::Float64, &v).unwrap(),
        ],
    )
    .unwrap();
    let frame = Some(WindowFrame::Range {
        start: FrameBound::Preceding(RangeOffset::Interval {
            months: 1,
            micros: 0,
        }),
        end: FrameBound::CurrentRow,
    });
    let exprs = vec![
        WindowExpr {
            func: WindowFunc::Min,
            args: vec![col("v")],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("ts"), true, false)],
            frame,
            filter: None,
            data_type: DataType::Float64,
            ignore_nulls: false,
        },
        WindowExpr {
            func: WindowFunc::Max,
            args: vec![col("v")],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("ts"), true, false)],
            frame,
            filter: None,
            data_type: DataType::Float64,
            ignore_nulls: false,
        },
        WindowExpr {
            func: WindowFunc::Avg,
            args: vec![col("v")],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("ts"), true, false)],
            frame,
            filter: None,
            data_type: DataType::Float64,
            ignore_nulls: false,
        },
    ];
    let mut out_fields = schema.fields.clone();
    out_fields.push(Field::new("mn", DataType::Float64, true));
    out_fields.push(Field::new("mx", DataType::Float64, true));
    out_fields.push(Field::new("av", DataType::Float64, true));
    let out_schema = Schema::new(out_fields.into_vec());
    let config = ExecutionConfig::default().with_num_drivers(1);
    let out = execute_batches_with_pool(
        std::slice::from_ref(&batch),
        &schema,
        &exprs,
        None,
        &out_schema,
        &config,
        None,
    )
    .unwrap();
    let rows = collect_rows(&out);
    assert_eq!(rows.len(), n);
    // Verify spot-check invariants: min <= avg <= max for every non-empty frame.
    for row in &rows {
        if let (ScalarValue::Float64(mn), ScalarValue::Float64(mx), ScalarValue::Float64(av)) =
            (&row[2], &row[3], &row[4])
        {
            assert!(mn <= av && av <= mx, "min={mn} avg={av} max={mx}");
        }
    }
}

#[test]
fn radix_sort_long_common_prefix_urls_and_outliers() {
    let mut rng = Rng::new(0x2026_1221_0001);
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int32, true),
        Field::new("url", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]));
    let lcp = "https://www.example.com/api/v1/resources/";
    let mut batches = Vec::new();
    let mut row_id = 0i64;
    for _ in 0..8 {
        let mut grps = Vec::with_capacity(512);
        let mut urls = Vec::with_capacity(512);
        let mut ids = Vec::with_capacity(512);
        for _ in 0..512 {
            let r = rng.next_u64();
            let grp = if r.is_multiple_of(19) {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((r % 7) as i32)
            };
            let url = match r % 40 {
                0 => ScalarValue::Null(DataType::Utf8),
                1 => ScalarValue::Utf8(format!("http://alpha.net/item/{:08x}", r as u32)),
                2 => ScalarValue::Utf8("https://www.example.com/a".to_string()),
                3 => ScalarValue::Utf8(lcp.to_string()),
                4 => ScalarValue::Utf8(format!("https://www.example.org/z/{:08x}", r as u32)),
                5 => ScalarValue::Utf8(format!("zzz://tail/{:08x}", r as u32)),
                _ => ScalarValue::Utf8(format!(
                    "{lcp}bucket_{:02}/item_{:012x}/detail_{:04x}",
                    (r >> 8) % 32,
                    r ^ 0x55AA_33CC_11EE_7799,
                    (r >> 48) as u16,
                )),
            };
            grps.push(grp);
            urls.push(url);
            ids.push(ScalarValue::Int64(row_id));
            row_id += 1;
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int32, &grps).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &urls).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    for &(asc, nulls_first) in &[(true, true), (true, false), (false, true), (false, false)] {
        // Single-column URL sort exercises solo LCP BytesPrefix (32B key).
        let specs_solo = vec![SortExpr::new(col("url"), asc, nulls_first)];
        let actual = sort_batches_parallel(
            batches.clone(),
            Arc::clone(&schema),
            &specs_solo,
            512,
            4,
            0..usize::MAX,
        )
        .unwrap();
        let got = collect_rows(&actual);
        let mut expected = collect_rows(&batches);
        expected.sort_by(|a, b| compare_scalars_with_sort(&a[1], &b[1], &specs_solo[0]));
        let got_urls: Vec<&ScalarValue> = got.iter().map(|r| &r[1]).collect();
        let exp_urls: Vec<&ScalarValue> = expected.iter().map(|r| &r[1]).collect();
        assert_eq!(got_urls, exp_urls, "solo URL asc={asc} nf={nulls_first}");

        // Multi-column `(grp, url)` exercises LCP BytesPrefix following a leading column (48B key).
        let specs_multi = vec![
            SortExpr::new(col("grp"), true, true),
            SortExpr::new(col("url"), asc, nulls_first),
        ];
        let actual_m = sort_batches_parallel(
            batches.clone(),
            Arc::clone(&schema),
            &specs_multi,
            512,
            4,
            0..usize::MAX,
        )
        .unwrap();
        let got_m = collect_rows(&actual_m);
        let mut expected_m = collect_rows(&batches);
        expected_m.sort_by(|a, b| {
            compare_scalars_with_sort(&a[0], &b[0], &specs_multi[0])
                .then_with(|| compare_scalars_with_sort(&a[1], &b[1], &specs_multi[1]))
        });
        let got_pairs: Vec<(&ScalarValue, &ScalarValue)> =
            got_m.iter().map(|r| (&r[0], &r[1])).collect();
        let exp_pairs: Vec<(&ScalarValue, &ScalarValue)> =
            expected_m.iter().map(|r| (&r[0], &r[1])).collect();
        assert_eq!(got_pairs, exp_pairs, "multi URL asc={asc} nf={nulls_first}");
    }
}

#[test]
fn window_spill_depth0_avoids_exchange_hash_low_bit_collision() {
    let schema = Arc::new(Schema::new(vec![Field::new("grp", DataType::Int64, false)]));
    // Collect 2,048 distinct keys whose raw `hash_key_column` low 4 bits are all 0 (simulating
    // a single worker downstream of a 16-worker `Exchange(Hash)` routing on `hash & 15 == 0`).
    let candidates: Vec<ScalarValue> = (0..65_536i64).map(ScalarValue::Int64).collect();
    let cand_vec = Vector::from_scalars(&DataType::Int64, &candidates).unwrap();
    let mut raw_hashes = vec![0u64; candidates.len()];
    goose_function::hash_key_column(&cand_vec, &mut raw_hashes, 0, 1);
    let routed_values: Vec<ScalarValue> = raw_hashes
        .iter()
        .enumerate()
        .filter(|&(_, &h)| (h & 15) == 0)
        .take(2_048)
        .map(|(i, _)| ScalarValue::Int64(i as i64))
        .collect();
    assert_eq!(routed_values.len(), 2_048);

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::from_scalars(&DataType::Int64, &routed_values).unwrap()],
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("goose_d2_win_spill_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let runtime: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(&dir));
    let pool = MemoryPool::new(8 * 1024 * 1024);
    let config = ExecutionConfig::default().with_num_drivers(16);
    let stage = WindowStage {
        input_schema: Arc::clone(&schema),
        exprs: &[],
        limit: None,
        schema: Arc::clone(&schema),
        config: &config,
        pool: Some(Arc::clone(&pool)),
        runtime: Some(Arc::clone(&runtime)),
        metrics: OperatorMetrics::new_arc(),
        post_filter: None,
        cancelled: None,
        parent_cancelled: None,
        check_cancelled: &|| Ok(()),
    };

    let mut writers = WindowPartitionWriters::new(&stage);
    writers.ingest(batch, &[col("grp")], 0).unwrap();
    let (runs, mixed_hashes) = writers.finish().unwrap();
    assert!(mixed_hashes);
    // Without hash mixing, `depth == 0` with 16 partitions placed all 2,048 rows into partition 0
    // (`runs.len() == 1`, leaving 15/16 empty).
    assert_eq!(
        runs.len(),
        16,
        "expected depth-0 spill partitions to fan out across all 16 buckets for hash-routed keys"
    );
    let mut observed = Vec::with_capacity(routed_values.len());
    for run in runs {
        for b in 0..run.reader.num_batches() {
            let chunk = run.reader.read_batch(b).unwrap();
            observed.extend((0..chunk.num_rows).map(|r| chunk.column(0).get_scalar(r)));
        }
    }
    observed.sort_unstable();
    assert_eq!(observed, routed_values);
    drop(stage);
    drop(runtime);
    assert_eq!(pool.reserved_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sort_uneven_tail_larger_than_first_batch_no_panic() {
    let mut rng = Rng::new(0x5050_0001);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let specs = Arc::new(vec![SortExpr::new(col("k"), true, false)]);

    for shape in [&[10usize, 50][..], &[16usize, 16, 100][..]] {
        let mut batches = Vec::with_capacity(shape.len());
        let mut id = 0i64;
        for &rows in shape {
            let mut ks = Vec::with_capacity(rows);
            let mut ss = Vec::with_capacity(rows);
            let mut ids = Vec::with_capacity(rows);
            for _ in 0..rows {
                let r = rng.next_u64();
                ks.push(ScalarValue::Int64((r % 1_000) as i64));
                ss.push(ScalarValue::Utf8(format!(
                    "row_payload_value_{:012x}",
                    r ^ 0xDEAD_BEEF
                )));
                ids.push(ScalarValue::Int64(id));
                id += 1;
            }
            batches.push(
                RowVector::new(
                    Arc::clone(&schema),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    ],
                )
                .unwrap(),
            );
        }

        let mut expected = collect_rows(&batches);
        expected.sort_by(|a, b| {
            compare_scalars_with_sort(&a[0], &b[0], &specs[0]).then_with(|| a[2].cmp(&b[2]))
        });

        // 1. Multi-batch SortExec direct gather path.
        let sorted = sort_batches_parallel(
            batches.clone(),
            Arc::clone(&schema),
            &specs,
            32,
            2,
            0..usize::MAX,
        )
        .unwrap();
        assert_eq!(collect_rows(&sorted), expected, "sort shape={shape:?}");

        // 2. ColumnarTopN compact + merge_columnar_chunks path.
        let fetch = 25usize;
        let programs = SortPrograms::new(Arc::clone(&specs));
        let mut s1 = LocalTopNState::new_columnar_with_pool(fetch, Arc::clone(&programs), None);
        let mut s2 = LocalTopNState::new_columnar_with_pool(fetch, Arc::clone(&programs), None);
        for (idx, b) in batches.iter().enumerate() {
            if idx.is_multiple_of(2) {
                s1.ingest(b).unwrap();
            } else {
                s2.ingest(b).unwrap();
            }
        }
        let metrics = OperatorMetrics::new_arc();
        let stream = merge_topn_states(
            vec![s1, s2],
            FinishSortParams {
                schema: Arc::clone(&schema),
                sort_exprs: &specs,
                batch_size: 16,
                drivers: 2,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: None,
                spill_runtime: None,
                metrics: &metrics,
                cancelled: None,
                parent_cancelled: None,
            },
        )
        .unwrap();
        let got = collect_stream(stream);
        assert_eq!(got, expected[..fetch].to_vec(), "topn shape={shape:?}");
    }
}

#[test]
fn columnar_topn_compact_oom_fallback_no_duplicates() {
    let mut rng = Rng::new(0x5050_0002);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]));
    let specs = Arc::new(vec![
        SortExpr::new(col("k"), true, false),
        SortExpr::new(col("id"), true, false),
    ]);
    let fetch = 128usize;
    let mut batches = Vec::new();
    let mut id = 0i64;
    // Feed batches of 64 rows; batch 0 keeps 64 rows (< fetch, no compact), batch 1 reaches
    // `total_rows == 128 == fetch` and triggers `compact()` where `new_bytes` crosses the tight
    // pool limit, forcing external-sort fallback mid-ingest.
    for _ in 0..16 {
        let mut ks = Vec::with_capacity(64);
        let mut ids = Vec::with_capacity(64);
        let mut pads = Vec::with_capacity(64);
        for _ in 0..64 {
            let r = rng.next_u64();
            ks.push(ScalarValue::Int64((r % 100_000) as i64));
            ids.push(ScalarValue::Int64(id));
            pads.push(ScalarValue::Utf8(format!(
                "compact_oom_payload_{:04}_{}",
                id,
                "x".repeat(256)
            )));
            id += 1;
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let mut expected = collect_rows(&batches);
    expected.sort_by(|a, b| {
        compare_scalars_with_sort(&a[0], &b[0], &specs[0])
            .then_with(|| compare_scalars_with_sort(&a[1], &b[1], &specs[1]))
    });
    let expected_top = expected[..fetch].to_vec();

    // Sweep several tight pool budgets so at least one triggers OOM specifically during
    // `ColumnarTopN::compact()` and falls back to disk sort with zero duplicate/missing rows.
    let mut triggered_spill = false;
    for limit in [96 * 1024usize, 128 * 1024, 160 * 1024, 256 * 1024] {
        let dir = tempfile::tempdir().unwrap();
        let runtime: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
        let pool = MemoryPool::new(limit);
        let programs = SortPrograms::new(Arc::clone(&specs));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::with_programs(
            Arc::clone(&schema),
            Arc::clone(&programs),
            64,
            Some(Arc::clone(&pool)),
            Some(Arc::clone(&runtime)),
            Arc::clone(&metrics),
        );
        let mut topn = LocalTopNState::new_columnar_with_pool(
            fetch,
            Arc::clone(&programs),
            Some(Arc::clone(&pool)),
        )
        .with_fallback(Some(fallback));
        for b in &batches {
            topn.ingest(b).unwrap();
        }
        if topn.sorting {
            triggered_spill = true;
        }
        let stream = merge_topn_states(
            vec![topn],
            FinishSortParams {
                schema: Arc::clone(&schema),
                sort_exprs: &specs,
                batch_size: 64,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(Arc::clone(&pool)),
                spill_runtime: Some(Arc::clone(&runtime)),
                metrics: &metrics,
                cancelled: None,
                parent_cancelled: None,
            },
        )
        .unwrap();
        let got = collect_stream(stream);
        assert_eq!(got.len(), fetch, "limit={limit} must emit exact fetch rows");
        assert_eq!(
            got, expected_top,
            "limit={limit} must have zero duplicate or missing rows after compact OOM fallback"
        );
        drop(programs);
        drop(runtime);
        assert_eq!(pool.reserved_bytes(), 0, "limit={limit} leaked pool bytes");
    }
    assert!(
        triggered_spill,
        "expected at least one tight pool limit to spill from ColumnarTopN::compact()"
    );
}

#[test]
fn columnar_topn_sparse_large_strings_repacks_bounded_memory() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let specs = Arc::new(vec![
        SortExpr::new(col("k"), true, false),
        SortExpr::new(col("id"), true, false),
    ]);
    let fetch = 80usize;
    let num_batches = 64usize;
    let batch_rows = 512usize;
    let mut batches = Vec::with_capacity(num_batches);
    let mut id = 0i64;
    // Each batch has ~192 KiB of non-inline Utf8 buffers (~12 MiB total across 64 batches).
    // Only 2 rows per batch have small keys that beat the TopN cutoff; without repacking sparse
    // StringBuffers, retained memory would grow O(M * batch_bytes) (~12 MiB) and OOM a 4 MiB pool.
    for bi in 0..num_batches {
        let mut ks = Vec::with_capacity(batch_rows);
        let mut ids = Vec::with_capacity(batch_rows);
        let mut bodies = Vec::with_capacity(batch_rows);
        for ri in 0..batch_rows {
            let key_rank = if ri < 2 {
                (num_batches - bi) * 10 + ri
            } else {
                100_000 + bi * batch_rows + ri
            };
            ks.push(ScalarValue::Utf8(format!(
                "key_{key_rank:08}_{}",
                "k".repeat(112)
            )));
            ids.push(ScalarValue::Int64(id));
            bodies.push(ScalarValue::Utf8(format!(
                "body_{id:08}_{}",
                "b".repeat(240)
            )));
            id += 1;
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &bodies).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let pool = MemoryPool::new(4 * 1024 * 1024);
    let programs = SortPrograms::new(Arc::clone(&specs));
    let mut topn =
        LocalTopNState::new_with_pool(fetch, Arc::clone(&programs), Some(Arc::clone(&pool)));
    for b in &batches {
        topn.ingest(b).unwrap();
    }
    let retained_after_ingest = pool.reserved_bytes();
    assert!(
        retained_after_ingest < 1024 * 1024,
        "sparse StringBuffer repacking should keep retained memory O(K) (< 1 MiB), got {retained_after_ingest} bytes"
    );

    let metrics = OperatorMetrics::new_arc();
    let stream = merge_topn_states(
        vec![topn],
        FinishSortParams {
            schema: Arc::clone(&schema),
            sort_exprs: &specs,
            batch_size: 64,
            drivers: 1,
            fetch: Some(fetch),
            skip: 0,
            memory_pool: Some(Arc::clone(&pool)),
            spill_runtime: None,
            metrics: &metrics,
            cancelled: None,
            parent_cancelled: None,
        },
    )
    .unwrap();
    let got = collect_stream(stream);
    let mut expected = collect_rows(&batches);
    expected.sort_by(|a, b| {
        compare_scalars_with_sort(&a[0], &b[0], &specs[0])
            .then_with(|| compare_scalars_with_sort(&a[1], &b[1], &specs[1]))
    });
    assert_eq!(got, expected[..fetch].to_vec());
    drop(programs);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn sliding_segment_tree_large_int64_and_decimal_origin_centering() {
    let base_i64 = 1i64 << 53;
    let i64_vals: Vec<ScalarValue> = (0..5i64)
        .map(|d| ScalarValue::Int64(base_i64 + d))
        .collect();
    let i64_flat = Vector::from_scalars(&DataType::Int64, &i64_vals)
        .unwrap()
        .to_flat();
    let i64_schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let rows: Vec<u32> = (0..5).collect();

    for (func, expected) in [
        (AggFunc::VarSamp, 1.0f64),
        (AggFunc::StddevSamp, 1.0f64),
        (AggFunc::StddevSampCentered, 1.0f64),
        (AggFunc::VarPop, 2.0f64 / 3.0f64),
        (AggFunc::StddevPop, (2.0f64 / 3.0f64).sqrt()),
    ] {
        let spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func,
                args: vec![col("v")],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Float64,
            },
            &i64_schema,
        )
        .unwrap();
        let tree = SlidingSegmentTree::try_new(&spec, &i64_flat, &rows, None)
            .expect("origin-centered Int64 near 2^53 should use segment tree");
        for start in 0..=2 {
            let got = tree.query_scalar(start, start + 3, &spec).unwrap();
            compare_values(
                &ScalarValue::Float64(expected),
                &got,
                Comparison::Exact,
                FloatIdentity::Sql,
            )
            .unwrap_or_else(|e| panic!("Int64 2^53 {func:?} window [{start}, {}): {e}", start + 3));
        }
    }

    // Large UInt64 near u64::MAX.
    let u64_vals: Vec<ScalarValue> = (0..5u64)
        .map(|d| ScalarValue::UInt64(u64::MAX - 4 + d))
        .collect();
    let u64_flat = Vector::from_scalars(&DataType::UInt64, &u64_vals)
        .unwrap()
        .to_flat();
    let u64_schema = Schema::new(vec![Field::new("v", DataType::UInt64, false)]);
    let u64_spec = AggSpec::from_expr(
        &Expr::Aggregate {
            func: AggFunc::VarSamp,
            args: vec![col("v")],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        },
        &u64_schema,
    )
    .unwrap();
    let u64_tree = SlidingSegmentTree::try_new(&u64_spec, &u64_flat, &rows, None)
        .expect("origin-centered UInt64 near u64::MAX should use segment tree");
    let u64_var = u64_tree.query_scalar(0, 3, &u64_spec).unwrap();
    compare_values(
        &ScalarValue::Float64(1.0),
        &u64_var,
        Comparison::Exact,
        FloatIdentity::Sql,
    )
    .unwrap_or_else(|e| panic!("UInt64 VAR_SAMP: {e}"));

    // Decimal(38, 0) near 10^20 and Decimal(38, 2) near 10^18.00.
    let base_dec = 100_000_000_000_000_000_000i128; // 10^20
    for (scale, step) in [(0i8, 1i128), (2i8, 100i128)] {
        let dec_dt = DataType::Decimal(38, scale);
        let dec_vals: Vec<ScalarValue> = (0..5i128)
            .map(|d| ScalarValue::Decimal128(base_dec + d * step, 38, scale))
            .collect();
        let dec_flat = Vector::from_scalars(&dec_dt, &dec_vals).unwrap().to_flat();
        let dec_schema = Schema::new(vec![Field::new("v", dec_dt, false)]);
        let dec_spec = AggSpec::from_expr(
            &Expr::Aggregate {
                func: AggFunc::VarSamp,
                args: vec![col("v")],
                order_by: vec![],
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Float64,
            },
            &dec_schema,
        )
        .unwrap();
        let dec_tree = SlidingSegmentTree::try_new(&dec_spec, &dec_flat, &rows, None)
            .expect("origin-centered Decimal(38, s) near 10^20 should use segment tree");
        let dec_var = dec_tree.query_scalar(1, 4, &dec_spec).unwrap();
        compare_values(
            &ScalarValue::Float64(1.0),
            &dec_var,
            Comparison::Exact,
            FloatIdentity::Sql,
        )
        .unwrap_or_else(|e| panic!("Decimal(38,{scale}) VAR_SAMP: {e}"));
    }

    // Wide spread exceeding 2^53 must decline segment tree and fall back to exact AggSlot.
    let wide_vals = vec![ScalarValue::Int64(0), ScalarValue::Int64(i64::MAX)];
    let wide_flat = Vector::from_scalars(&DataType::Int64, &wide_vals)
        .unwrap()
        .to_flat();
    let wide_spec = AggSpec::from_expr(
        &Expr::Aggregate {
            func: AggFunc::VarSamp,
            args: vec![col("v")],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        },
        &i64_schema,
    )
    .unwrap();
    assert!(
        SlidingSegmentTree::try_new(&wide_spec, &wide_flat, &[0, 1], None).is_none(),
        "span > 2^53 must fall back to exact AggSlot"
    );
}

// =============================================================================
// 5. Release Performance Benchmarks (`cargo test --release -- --ignored --nocapture`)
// =============================================================================

#[test]
#[ignore = "Release benchmark harness run manually for PR before/after comparison"]
fn bench_d2_release_suite() {
    let mut rng = Rng::new(0x2026_1221_D200_0001);

    // 1. Multi-column ORDER BY (Int64 DESC, Float64 ASC, Int32 DESC) on 500k rows (125 x 4096).
    let n_sort = 512_000usize;
    let batch_rows = 4096usize;
    let sort_schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Float64, false),
        Field::new("k3", DataType::Int32, false),
        Field::new("payload", DataType::Int64, false),
    ]));
    let mut sort_batches = Vec::with_capacity(n_sort / batch_rows);
    for _ in 0..(n_sort / batch_rows) {
        let mut k1 = Vec::with_capacity(batch_rows);
        let mut k2 = Vec::with_capacity(batch_rows);
        let mut k3 = Vec::with_capacity(batch_rows);
        let mut p = Vec::with_capacity(batch_rows);
        for _ in 0..batch_rows {
            let r = rng.next_u64();
            k1.push(ScalarValue::Int64((r as i64) % 100_000));
            k2.push(ScalarValue::Float64(((r >> 16) % 50_000) as f64 * 0.1));
            k3.push(ScalarValue::Int32((r >> 32) as i32));
            p.push(ScalarValue::Int64(r as i64));
        }
        sort_batches.push(
            RowVector::new(
                Arc::clone(&sort_schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &k2).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &k3).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &p).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let sort_specs = Arc::new(vec![
        SortExpr::new(col("k1"), false, false),
        SortExpr::new(col("k2"), true, false),
        SortExpr::new(col("k3"), false, false),
    ]);
    let t0 = Instant::now();
    let sorted = sort_batches_parallel(
        sort_batches.clone(),
        Arc::clone(&sort_schema),
        &sort_specs,
        batch_rows,
        4,
        0..usize::MAX,
    )
    .unwrap();
    let sort_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        sorted.iter().map(RowVector::active_rows).sum::<usize>(),
        n_sort
    );
    // Baseline: old concat_batches + boxed comparator + parallel merge sort + take.
    let t0b = Instant::now();
    let merged = goose_exec::test_utils::operators::ordering::concat_batches(
        Arc::clone(&sort_schema),
        &sort_batches,
        4,
    )
    .unwrap();
    let flat_keys: Vec<_> = (0..3).map(|c| merged.column(c).to_flat()).collect();
    let cmp = goose_exec::test_utils::operators::ordering::comparator(&flat_keys, &sort_specs);
    let mut idx: Vec<u32> = (0..n_sort as u32).collect();
    goose_exec::test_utils::operators::ordering::sort_row_indices(&mut idx, 4, |a, b| {
        cmp(*a as usize, *b as usize).then_with(|| a.cmp(b))
    });
    let mut base_out = Vec::with_capacity(n_sort / batch_rows);
    for chunk in idx.chunks(batch_rows) {
        base_out.push(merged.take(chunk));
    }
    let sort_base_ms = t0b.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        base_out.iter().map(RowVector::active_rows).sum::<usize>(),
        n_sort
    );
    assert_rows_eq(&collect_rows(&sorted), &collect_rows(&base_out));
    eprintln!(
        "[D2-BENCH] 1. Multi-col ORDER BY (512k rows, 4 drivers): radix={sort_ms:.2} ms vs baseline_concat_cmp={sort_base_ms:.2} ms ({:.2}x)",
        sort_base_ms / sort_ms
    );

    // 1b. Long common-prefix URL string ORDER BY (256k rows, 4 drivers): LCP radix vs comparison.
    let n_url = 262_144usize;
    let url_schema = Arc::new(Schema::new(vec![
        Field::new("url", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let url_prefix = "https://www.example.com/api/v2/catalog/items/";
    let mut url_batches = Vec::with_capacity(n_url / batch_rows);
    for bi in 0..(n_url / batch_rows) {
        let mut urls = Vec::with_capacity(batch_rows);
        let mut ids = Vec::with_capacity(batch_rows);
        for ri in 0..batch_rows {
            let r = rng.next_u64();
            urls.push(ScalarValue::Utf8(format!(
                "{url_prefix}cat_{:03}/obj_{:012x}",
                (r >> 48) % 512,
                r ^ 0xA5A5_5A5A_1234_5678
            )));
            ids.push(ScalarValue::Int64((bi * batch_rows + ri) as i64));
        }
        url_batches.push(
            RowVector::new(
                Arc::clone(&url_schema),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &urls).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let url_specs = vec![SortExpr::new(col("url"), true, false)];
    let t0_url = Instant::now();
    let url_radix = sort_batches_parallel(
        url_batches.clone(),
        Arc::clone(&url_schema),
        &url_specs,
        batch_rows,
        4,
        0..usize::MAX,
    )
    .unwrap();
    let url_radix_ms = t0_url.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        url_radix.iter().map(RowVector::active_rows).sum::<usize>(),
        n_url
    );

    let t0_url_base = Instant::now();
    let url_merged = goose_exec::test_utils::operators::ordering::concat_batches(
        Arc::clone(&url_schema),
        &url_batches,
        4,
    )
    .unwrap();
    let url_flat = vec![url_merged.column(0).to_flat()];
    let url_cmp = goose_exec::test_utils::operators::ordering::comparator(&url_flat, &url_specs);
    let mut url_idx: Vec<u32> = (0..n_url as u32).collect();
    goose_exec::test_utils::operators::ordering::sort_row_indices(&mut url_idx, 4, |a, b| {
        url_cmp(*a as usize, *b as usize).then_with(|| a.cmp(b))
    });
    let mut url_base_out = Vec::with_capacity(n_url / batch_rows);
    for chunk in url_idx.chunks(batch_rows) {
        url_base_out.push(url_merged.take(chunk));
    }
    let url_base_ms = t0_url_base.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        url_base_out
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        n_url
    );
    assert_rows_eq(&collect_rows(&url_radix), &collect_rows(&url_base_out));
    eprintln!(
        "[D2-BENCH] 1b. Long-prefix URL ORDER BY (256k rows, 4 drivers): radix_lcp={url_radix_ms:.2} ms vs baseline_concat_cmp={url_base_ms:.2} ms ({:.2}x)",
        url_base_ms / url_radix_ms
    );

    // 2. ORDER BY ... LIMIT 10_000 on 512k rows (columnar TopN vs legacy HeapItem).
    let fetch = 10_000usize;
    let programs = SortPrograms::new(Arc::clone(&sort_specs));
    let t1 = Instant::now();
    let mut topn = LocalTopNState::new_with_pool(fetch, Arc::clone(&programs), None);
    for b in &sort_batches {
        topn.ingest(b).unwrap();
    }
    let metrics = OperatorMetrics::new_arc();
    let stream = merge_topn_states(
        vec![topn],
        FinishSortParams {
            schema: Arc::clone(&sort_schema),
            sort_exprs: &sort_specs,
            batch_size: batch_rows,
            drivers: 1,
            fetch: Some(fetch),
            skip: 0,
            memory_pool: None,
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            metrics: &metrics,
        },
    )
    .unwrap();
    assert_eq!(stream.num_rows(), fetch);
    let topn_col_ms = t1.elapsed().as_secs_f64() * 1000.0;

    let t1b = Instant::now();
    let mut legacy = LocalTopNState::new(fetch, Arc::clone(&sort_specs));
    for b in &sort_batches {
        legacy.ingest(b).unwrap();
    }
    let metrics_b = OperatorMetrics::new_arc();
    let stream_b = merge_topn_states(
        vec![legacy],
        FinishSortParams {
            schema: Arc::clone(&sort_schema),
            sort_exprs: &sort_specs,
            batch_size: batch_rows,
            drivers: 1,
            fetch: Some(fetch),
            skip: 0,
            memory_pool: None,
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            metrics: &metrics_b,
        },
    )
    .unwrap();
    assert_eq!(stream_b.num_rows(), fetch);
    let topn_legacy_ms = t1b.elapsed().as_secs_f64() * 1000.0;
    assert_rows_eq(&collect_stream(stream), &collect_stream(stream_b));
    eprintln!(
        "[D2-BENCH] 2. TopN LIMIT 10000 (512k rows): columnar={topn_col_ms:.2} ms vs legacy_boxed={topn_legacy_ms:.2} ms ({:.2}x)",
        topn_legacy_ms / topn_col_ms
    );

    // 3. ROW_NUMBER() OVER (PARTITION BY uid ORDER BY ts DESC) <= 5 on 512k rows (500 partitions,
    //    ~1024 rows/partition, streaming 4 drivers + wide payload column).
    let win_schema = Arc::new(
        Schema::new(vec![
            Field::new("uid", DataType::Int64, false),
            Field::new("ts", DataType::TimestampMicros, false),
            Field::new("val", DataType::Int64, false),
            Field::new("note", DataType::Utf8, false),
        ])
        .with_global_ids(),
    );
    let mut win_batches = Vec::with_capacity(n_sort / batch_rows);
    for _ in 0..(n_sort / batch_rows) {
        let mut uid = Vec::with_capacity(batch_rows);
        let mut ts = Vec::with_capacity(batch_rows);
        let mut val = Vec::with_capacity(batch_rows);
        let mut note = Vec::with_capacity(batch_rows);
        for _ in 0..batch_rows {
            let r = rng.next_u64();
            uid.push(ScalarValue::Int64((r % 500) as i64));
            ts.push(ScalarValue::TimestampMicros((r >> 16) as i64));
            val.push(ScalarValue::Int64(r as i64));
            note.push(ScalarValue::Utf8(format!("payload_event_{:08x}", r as u32)));
        }
        win_batches.push(
            RowVector::new(
                Arc::clone(&win_schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &uid).unwrap(),
                    Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &val).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &note).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let win_expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![col("uid")],
        order_by: vec![SortExpr::new(col("ts"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let mut win_out_fields = win_schema.fields.clone();
    win_out_fields.push(Field::new("rn", DataType::Int64, false));
    let win_out_schema = Schema::new(win_out_fields.into_vec());
    let config = ExecutionConfig::default().with_num_drivers(4);

    let t2 = Instant::now();
    // Simulate 4 parallel pipeline drivers running RankPrefix::reduce, then WindowExec.
    let shard_chunks: Vec<&[RowVector]> =
        win_batches.chunks(win_batches.len().div_ceil(4)).collect();
    let streamed: Vec<RowVector> = std::thread::scope(|s| {
        let handles: Vec<_> = shard_chunks
            .into_iter()
            .map(|slice| {
                let expr = win_expr.clone();
                s.spawn(move || {
                    let prefix = RankPrefix::new(&[expr], Some(5)).unwrap();
                    let mut out_batches = Vec::new();
                    for b in slice {
                        let out = prefix.reduce(b.clone(), None).unwrap();
                        if out.active_rows() > 0 {
                            out_batches.push(out);
                        }
                    }
                    out_batches
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    let res_limited = execute_batches_with_pool(
        &streamed,
        &win_schema,
        std::slice::from_ref(&win_expr),
        Some(5),
        &win_out_schema,
        &config,
        None,
    )
    .unwrap();
    let topn_rn_ms = t2.elapsed().as_secs_f64() * 1000.0;

    let t2b = Instant::now();
    let res_full = execute_batches_with_pool(
        &win_batches,
        &win_schema,
        std::slice::from_ref(&win_expr),
        None,
        &win_out_schema,
        &config,
        None,
    )
    .unwrap();
    let full_rn_ms = t2b.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        res_limited
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        2_500
    );
    assert_eq!(
        res_full.iter().map(RowVector::active_rows).sum::<usize>(),
        n_sort
    );
    let mut expected = collect_rows(&res_full);
    expected.retain(|row| matches!(row[4], ScalarValue::Int64(1..=5)));
    let mut actual = collect_rows(&res_limited);
    expected.sort_unstable();
    actual.sort_unstable();
    assert_rows_eq(&actual, &expected);
    eprintln!(
        "[D2-BENCH] 3. Grouped TopNRowNumber (512k rows, 500 groups, K=5): fast={topn_rn_ms:.2} ms vs full_sort={full_rn_ms:.2} ms ({:.2}x)",
        full_rn_ms / topn_rn_ms
    );

    // 4. Wide sliding window (N = 50_000, W = 1_000): SegmentTree vs naive AggSlot rescan.
    let nw = 50_000usize;
    let half_w = 500usize;
    let w_rows: Vec<u32> = (0..nw as u32).collect();
    let flt_vals: Vec<ScalarValue> = (0..nw)
        .map(|i| ScalarValue::Float64(((i * 97) % 10_000) as f64 * 0.01))
        .collect();
    let flt_flat = Vector::from_scalars(&DataType::Float64, &flt_vals)
        .unwrap()
        .to_flat();
    let flt_schema = Schema::new(vec![Field::new("v", DataType::Float64, false)]);
    let std_spec = AggSpec::from_expr(
        &Expr::Aggregate {
            func: AggFunc::StddevSamp,
            args: vec![col("v")],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        },
        &flt_schema,
    )
    .unwrap();
    let t3 = Instant::now();
    let tree = SlidingSegmentTree::try_new(&std_spec, &flt_flat, &w_rows, None).unwrap();
    let mut segment = Vec::with_capacity(nw);
    for i in 0..nw {
        let a = i.saturating_sub(half_w);
        let b = (i + half_w + 1).min(nw);
        segment.push(tree.query_scalar(a, b, &std_spec).unwrap());
    }
    let seg_ms = t3.elapsed().as_secs_f64() * 1000.0;

    let t3b = Instant::now();
    let mut naive = Vec::with_capacity(nw);
    for i in 0..nw {
        let a = i.saturating_sub(half_w);
        let b = (i + half_w + 1).min(nw);
        let mut slot = AggSlot::new(&std_spec);
        for r in a..b {
            slot.add_scalar(&flt_flat.get_scalar(r));
        }
        naive.push(slot.finalize(&std_spec.output_type).unwrap());
    }
    let naive_ms = t3b.elapsed().as_secs_f64() * 1000.0;
    for (expected, actual) in naive.iter().zip(&segment) {
        compare_values(expected, actual, Comparison::Relative {
            max: 1e-6,
            justification: "STDDEV_SAMP reduction order differs between segment tree and sequential AggSlot",
        }, FloatIdentity::Sql).unwrap();
    }
    eprintln!(
        "[D2-BENCH] 4. Sliding STDDEV_SAMP (N={nw}, W=1001): segment_tree={seg_ms:.2} ms vs naive_rescan={naive_ms:.2} ms ({:.2}x)",
        naive_ms / seg_ms
    );
}

#[test]
fn streaming_rank_cutoff_fast_equiv_slow_randomized_ties_nulls_and_ds67_shape() {
    use goose_exec::FastPath;
    use goose_exec::FastPathSet;
    use goose_exec::FastPathSwitches;

    let mut rng = Rng::new(0x5EED_6700_CAFE_BABEu64);

    // 1. Randomized multi-partition differential property tests across RowNumber / Rank / DenseRank
    //    with heavy ties, NULL partition & order keys, ASC/DESC, NULLS FIRST/LAST, and multi-driver
    //    parallel streaming.
    let schema = Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("sub", DataType::Int64, true),
        Field::new("amt", DataType::Decimal(18, 2), true),
        Field::new("tie", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
    ])
    .with_global_ids();
    let categories = [
        None,
        Some("Books"),
        Some("Electronics"),
        Some("Home"),
        Some("Music"),
        Some("Sports"),
        Some(""),
    ];
    let mut batches = Vec::new();
    let mut next_id = 0i64;
    for _ in 0..16 {
        let n = 256usize;
        let mut cats = Vec::with_capacity(n);
        let mut subs = Vec::with_capacity(n);
        let mut amts = Vec::with_capacity(n);
        let mut ties = Vec::with_capacity(n);
        let mut ids = Vec::with_capacity(n);
        for _ in 0..n {
            cats.push(
                match categories[(rng.next_u64() as usize) % categories.len()] {
                    Some(s) => ScalarValue::Utf8(s.to_string()),
                    None => ScalarValue::Null(DataType::Utf8),
                },
            );
            subs.push(if rng.next_u64().is_multiple_of(5) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((rng.next_u64() % 4) as i64)
            });
            // Heavy ties on `amt` (only 12 distinct values + NULL) to stress tie preservation.
            amts.push(if rng.next_u64().is_multiple_of(7) {
                ScalarValue::Null(DataType::Decimal(18, 2))
            } else {
                let v = ((rng.next_u64() % 12) as i128 - 5) * 100;
                ScalarValue::Decimal128(v, 18, 2)
            });
            ties.push(if rng.next_u64().is_multiple_of(6) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((rng.next_u64() % 8) as i64)
            });
            ids.push(ScalarValue::Int64(next_id));
            next_id += 1;
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &cats).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &subs).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(18, 2), &amts).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ties).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let (c_cat, c_sub, c_amt, c_tie, c_id) = (
        goose_ir::col_ref(schema.field(0)),
        goose_ir::col_ref(schema.field(1)),
        goose_ir::col_ref(schema.field(2)),
        goose_ir::col_ref(schema.field(3)),
        goose_ir::col_ref(schema.field(4)),
    );
    let cases = [
        // DS67 shape: Utf8 nullable partition, Decimal128 DESC NULLS LAST, RANK() <= 5
        (
            WindowFunc::Rank,
            vec![c_cat.clone()],
            vec![SortExpr::new(c_amt.clone(), false, false)],
            5usize,
        ),
        // DENSE_RANK() <= 3 with NULLS FIRST ASC and heavy ties
        (
            WindowFunc::DenseRank,
            vec![c_cat.clone()],
            vec![SortExpr::new(c_amt.clone(), true, true)],
            3usize,
        ),
        // Multi-column PARTITION BY + multi-column ORDER BY with RANK() <= 4
        (
            WindowFunc::Rank,
            vec![c_cat.clone(), c_sub],
            vec![
                SortExpr::new(c_amt.clone(), false, false),
                SortExpr::new(c_tie, true, true),
            ],
            4usize,
        ),
        // Global PARTITION BY () with DENSE_RANK() <= 4
        (
            WindowFunc::DenseRank,
            vec![],
            vec![SortExpr::new(c_amt.clone(), false, true)],
            4usize,
        ),
        // ROW_NUMBER() <= 5 with unique deterministic tie-breaker (multi-col order)
        (
            WindowFunc::RowNumber,
            vec![c_cat.clone()],
            vec![
                SortExpr::new(c_amt, false, false),
                SortExpr::new(c_id.clone(), true, false),
            ],
            5usize,
        ),
        // Single-column ROW_NUMBER() <= 4 over unique order key `id` DESC
        (
            WindowFunc::RowNumber,
            vec![c_cat],
            vec![SortExpr::new(c_id, false, false)],
            4usize,
        ),
    ];

    let config = ExecutionConfig::default().with_num_drivers(4);
    for (func, part_by, order_by, k) in cases {
        let expr = WindowExpr {
            func,
            args: vec![],
            partition_by: part_by,
            order_by,
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let mut out_fields = schema.fields.clone();
        out_fields.push(Field::new("rk", DataType::Int64, false));
        let out_schema = Schema::new(out_fields.into_vec());

        // Slow oracle: FastPath::WindowRankCutoff disabled (raw unpruned WindowExec).
        let disabled_switches =
            FastPathSwitches::disabling(FastPathSet::default().with(FastPath::WindowRankCutoff));
        let prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(k)).unwrap();
        let mut slow_state = prefix.driver_state(None, &disabled_switches);
        let mut slow_in = Vec::new();
        for b in &batches {
            slow_in.push(slow_state.reduce(b.clone(), None).unwrap());
        }
        drop(slow_state);
        assert_eq!(
            disabled_switches
                .selections()
                .count(FastPath::WindowRankCutoff),
            0
        );
        let slow_batches = execute_batches_with_pool(
            &slow_in,
            &schema,
            std::slice::from_ref(&expr),
            Some(k),
            &out_schema,
            &config,
            None,
        )
        .unwrap();
        let mut expected = collect_rows(&slow_batches);
        expected.sort();

        // Fast path: 4 parallel drivers each with a persistent RankPrefixState under bounded pool.
        let pool = MemoryPool::new(32 << 20);
        let fast_switches = FastPathSwitches::default();
        let chunks: Vec<&[RowVector]> = batches.chunks(batches.len().div_ceil(4)).collect();
        let mut fast_in = Vec::new();
        let mut fast_kept_rows = 0usize;
        for chunk in chunks {
            let mut state = prefix.driver_state(Some(pool.clone()), &fast_switches);
            for b in chunk {
                let reduced = state.reduce(b.clone(), Some(&pool)).unwrap();
                fast_kept_rows += reduced.active_rows();
                if reduced.active_rows() > 0 {
                    fast_in.push(reduced);
                }
            }
        }
        drop(prefix);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(
            fast_switches.selections().count(FastPath::WindowRankCutoff) > 0,
            "expected WindowRankCutoff fast path to activate for {func:?}"
        );
        let fast_batches = execute_batches_with_pool(
            &fast_in,
            &schema,
            std::slice::from_ref(&expr),
            Some(k),
            &out_schema,
            &config,
            Some(pool.clone()),
        )
        .unwrap();
        let mut actual = collect_rows(&fast_batches);
        actual.sort();
        assert_rows_eq(&actual, &expected);
        drop(fast_batches);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(
            fast_kept_rows < 16 * 256,
            "expected streaming cutoff to prune rows for {func:?}, kept {fast_kept_rows}"
        );
    }

    // 2. Single-column ROW_NUMBER() with heavy ties: verify exact `(cat, amt, rk)` multiset
    //    equivalence and strict pruning across batches.
    {
        let expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![goose_ir::col_ref(schema.field(0))],
            order_by: vec![SortExpr::new(
                goose_ir::col_ref(schema.field(2)),
                false,
                false,
            )],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let mut out_fields = schema.fields.clone();
        out_fields.push(Field::new("rk", DataType::Int64, false));
        let out_schema = Schema::new(out_fields.into_vec());
        let project_key_rk = |rows: Vec<Vec<ScalarValue>>| {
            let mut out: Vec<_> = rows
                .into_iter()
                .map(|r| vec![r[0].clone(), r[2].clone(), r[5].clone()])
                .collect();
            out.sort();
            out
        };
        let slow = execute_batches_with_pool(
            &batches,
            &schema,
            std::slice::from_ref(&expr),
            Some(5),
            &out_schema,
            &config,
            None,
        )
        .unwrap();
        let prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(5)).unwrap();
        let switches = FastPathSwitches::default();
        let mut state = prefix.driver_state(None, &switches);
        let mut fast_in = Vec::new();
        let mut kept_rows = 0usize;
        for b in &batches {
            let out = state.reduce(b.clone(), None).unwrap();
            kept_rows += out.active_rows();
            if out.active_rows() > 0 {
                fast_in.push(out);
            }
        }
        assert!(
            kept_rows < 500,
            "expected single-col ROW_NUMBER with ties to prune aggressively, kept {kept_rows}"
        );
        let fast = execute_batches_with_pool(
            &fast_in,
            &schema,
            std::slice::from_ref(&expr),
            Some(5),
            &out_schema,
            &config,
            None,
        )
        .unwrap();
        assert_rows_eq(
            &project_key_rk(collect_rows(&fast)),
            &project_key_rk(collect_rows(&slow)),
        );
    }

    // 3. Adversarial monotonically-improving input + > 4,096 partition overflow lossless
    //    pass-through.
    {
        let adv_schema = Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ])
        .with_global_ids();
        let expr = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![goose_ir::col_ref(adv_schema.field(0))],
            order_by: vec![SortExpr::new(
                goose_ir::col_ref(adv_schema.field(1)),
                false,
                false,
            )],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(10)).unwrap();
        let switches = FastPathSwitches::default();
        let mut state = prefix.driver_state(None, &switches);
        // Single partition with strictly improving values 0..4096 in one batch: two-pass cutoff
        // must keep only the top 10 rows instead of all 4096.
        let ps = vec![ScalarValue::Int64(0); 4096];
        let vs: Vec<_> = (0..4096i64).map(ScalarValue::Int64).collect();
        let adv_batch = RowVector::new(
            Arc::new(adv_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &ps).unwrap(),
                Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
            ],
        )
        .unwrap();
        let reduced = state.reduce(adv_batch, None).unwrap();
        assert_eq!(reduced.active_rows(), 10);

        // Overflow past MAX_TRACKED_PARTITIONS (4,096): 5,000 distinct partitions must still
        // pass through losslessly and match WindowExec exactly.
        let mut ov_batches = Vec::new();
        for wave in 0..3i64 {
            let ps: Vec<_> = (0..5000i64).map(ScalarValue::Int64).collect();
            let vs: Vec<_> = (0..5000i64)
                .map(|i| ScalarValue::Int64(wave * 10_000 + i))
                .collect();
            ov_batches.push(
                RowVector::new(
                    Arc::new(adv_schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &ps).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                    ],
                )
                .unwrap(),
            );
        }
        let ov_prefix = RankPrefix::new(std::slice::from_ref(&expr), Some(1)).unwrap();
        let mut ov_state = ov_prefix.driver_state(None, &switches);
        let mut ov_in = Vec::new();
        for b in &ov_batches {
            ov_in.push(ov_state.reduce(b.clone(), None).unwrap());
        }
        let ov_out_schema = Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("rk", DataType::Int64, false),
        ]);
        let fast = execute_batches_with_pool(
            &ov_in,
            &adv_schema,
            std::slice::from_ref(&expr),
            Some(1),
            &ov_out_schema,
            &config,
            None,
        )
        .unwrap();
        let slow = execute_batches_with_pool(
            &ov_batches,
            &adv_schema,
            std::slice::from_ref(&expr),
            Some(1),
            &ov_out_schema,
            &config,
            None,
        )
        .unwrap();
        let mut actual = collect_rows(&fast);
        let mut expected = collect_rows(&slow);
        actual.sort();
        expected.sort();
        assert_rows_eq(&actual, &expected);
    }

    // 4. Competing fallible expressions across PARTITION BY (`CAST(a AS INT)`) and ORDER BY (`1 /
    //    b`): Fast path must bypass early ORDER BY evaluation on Batch 1 so both Fast and Slow
    //    report the exact same CastError from Batch 2's PARTITION BY key (never DivideByZero).
    {
        let fallible_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
        ])
        .with_global_ids();
        let make_batch = |a_vals: &[&str], b_vals: &[i64]| {
            let a_sc: Vec<_> = a_vals
                .iter()
                .map(|s| ScalarValue::Utf8((*s).into()))
                .collect();
            let b_sc: Vec<_> = b_vals.iter().map(|&v| ScalarValue::Int64(v)).collect();
            RowVector::new(
                Arc::new(fallible_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &a_sc).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &b_sc).unwrap(),
                ],
            )
            .unwrap()
        };
        let b1 = make_batch(&["1", "2"], &[0, 1]);
        let b2 = make_batch(&["bad", "3"], &[1, 1]);
        let fallible_expr = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![goose_ir::cast(
                goose_ir::col_ref(fallible_schema.field(0)),
                DataType::Int64,
            )],
            order_by: vec![SortExpr::new(
                goose_ir::binary(
                    goose_ir::lit(1_i64),
                    goose_ir::BinaryOp::IntDiv,
                    goose_ir::col_ref(fallible_schema.field(1)),
                ),
                true,
                false,
            )],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let out_schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
            Field::new("rk", DataType::Int64, false),
        ]);
        let prefix = RankPrefix::new(std::slice::from_ref(&fallible_expr), Some(5)).unwrap();

        let fast_switches = FastPathSwitches::default();
        let mut fast_state = prefix.driver_state(None, &fast_switches);
        let fast_b1 = fast_state.reduce(b1.clone(), None).unwrap();
        let fast_b2 = fast_state.reduce(b2.clone(), None).unwrap();
        assert_eq!(
            fast_switches.selections().count(FastPath::WindowRankCutoff),
            0,
            "competing fallible PARTITION BY + ORDER BY must bypass streaming cutoff"
        );
        let fast_err = execute_batches_with_pool(
            &[fast_b1, fast_b2],
            &fallible_schema,
            std::slice::from_ref(&fallible_expr),
            Some(5),
            &out_schema,
            &config,
            None,
        )
        .unwrap_err();

        let slow_switches =
            FastPathSwitches::disabling(FastPathSet::default().with(FastPath::WindowRankCutoff));
        let mut slow_state = prefix.driver_state(None, &slow_switches);
        let slow_b1 = slow_state.reduce(b1, None).unwrap();
        let slow_b2 = slow_state.reduce(b2, None).unwrap();
        let slow_err = execute_batches_with_pool(
            &[slow_b1, slow_b2],
            &fallible_schema,
            std::slice::from_ref(&fallible_expr),
            Some(5),
            &out_schema,
            &config,
            None,
        )
        .unwrap_err();
        assert_eq!(fast_err.code, slow_err.code);
        assert_eq!(fast_err.code, goose_ir::ErrorCode::TypeMismatch);
    }
}
