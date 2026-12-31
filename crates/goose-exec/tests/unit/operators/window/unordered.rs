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

use goose_exec::memory_pool::MemoryReservation;
use goose_exec::test_utils::operators::window::unordered::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

fn make_batch(
    schema: &Arc<Schema>,
    k0: Vec<i64>,
    k0_nulls: Option<Bitmap>,
    k1: Option<(Vec<i32>, Option<Bitmap>)>,
    vals: Vec<i128>,
    val_nulls: Option<Bitmap>,
) -> RowVector {
    let mut cols: Vec<Vector> = vec![Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from(k0),
        nulls: k0_nulls,
    })];
    if let Some((k1_vals, k1_nulls)) = k1 {
        cols.push(Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from(k1_vals),
            nulls: k1_nulls,
        }));
    }
    cols.push(Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from(vals),
        precision: 15,
        scale: 2,
        nulls: val_nulls,
    }));
    RowVector::new(schema.clone(), cols).unwrap()
}

fn bitmap_from_bools(flags: &[bool]) -> Bitmap {
    let mut b = MutableBitmap::with_capacity(flags.len());
    for &f in flags {
        b.push(f);
    }
    b.freeze()
}

#[test]
fn parallel_unordered_decimal_matches_sequential_with_nulls_and_extremes() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Int32, true),
            Field::new("v", DataType::Decimal(15, 2), true),
        ])
        .with_global_ids(),
    );
    // 40,000 rows across 10 batches triggers parallel path (>= 32,768 rows).
    // Includes i64::MIN, i64::MAX, 0, NULL keys, all-NULL value group, and duplicate keys.
    let mut batches = Vec::new();
    for b in 0..10usize {
        let n = 4000usize;
        let mut k0 = Vec::with_capacity(n);
        let mut k0_v = Vec::with_capacity(n);
        let mut k1 = Vec::with_capacity(n);
        let mut k1_v = Vec::with_capacity(n);
        let mut vals = Vec::with_capacity(n);
        let mut val_v = Vec::with_capacity(n);
        for i in 0..n {
            let g = (b * n + i) % 103;
            match g {
                0 => {
                    k0.push(i64::MIN);
                    k0_v.push(true);
                    k1.push(0);
                    k1_v.push(true);
                }
                1 => {
                    k0.push(0);
                    k0_v.push(false); // NULL k0
                    k1.push(0);
                    k1_v.push(true);
                }
                2 => {
                    k0.push(0);
                    k0_v.push(true);
                    k1.push(0);
                    k1_v.push(false); // NULL k1
                }
                3 => {
                    k0.push(i64::MAX);
                    k0_v.push(true);
                    k1.push(i32::MIN);
                    k1_v.push(true);
                }
                4 => {
                    k0.push(4);
                    k0_v.push(true);
                    k1.push(4);
                    k1_v.push(true);
                }
                _ => {
                    k0.push(g as i64);
                    k0_v.push(true);
                    k1.push((g % 7) as i32);
                    k1_v.push(true);
                }
            }
            if g == 4 {
                // All-NULL value group
                vals.push(999);
                val_v.push(false);
            } else {
                let is_valid = i % 5 != 0;
                vals.push(((b * n + i) as i128) * 100 - 5000);
                val_v.push(is_valid);
            }
        }
        batches.push(make_batch(
            &in_schema,
            k0,
            Some(bitmap_from_bools(&k0_v)),
            Some((k1, Some(bitmap_from_bools(&k1_v)))),
            vals,
            Some(bitmap_from_bools(&val_v)),
        ));
    }

    for (func, out_ty) in [
        (WindowFunc::Avg, DataType::Float64),
        (WindowFunc::Sum, DataType::Decimal(38, 2)),
        (WindowFunc::Min, DataType::Decimal(15, 2)),
        (WindowFunc::Max, DataType::Decimal(15, 2)),
    ] {
        for part_cols in [
            vec![],
            vec![goose_ir::col_ref(in_schema.field(0))],
            vec![
                goose_ir::col_ref(in_schema.field(0)),
                goose_ir::col_ref(in_schema.field(1)),
            ],
        ] {
            let mut fields = in_schema.fields.clone();
            fields.push(Field::new("w", out_ty.clone(), true));
            let out_schema = Schema::new(fields.into_vec());
            let expr = WindowExpr {
                func,
                args: vec![goose_ir::col_ref(in_schema.field(2))],
                partition_by: part_cols,
                order_by: vec![],
                frame: None,
                filter: None,
                data_type: out_ty.clone(),
                ignore_nulls: false,
            };
            let mut r_seq = MemoryReservation::new(None, "seq");
            let mut r_par = MemoryReservation::new(None, "par");
            let seq = decimal_window(
                &batches,
                &in_schema,
                &expr,
                &out_schema,
                1,
                &mut r_seq,
                &|| Ok(()),
            )
            .unwrap()
            .unwrap();
            let par = decimal_window(
                &batches,
                &in_schema,
                &expr,
                &out_schema,
                4,
                &mut r_par,
                &|| Ok(()),
            )
            .unwrap()
            .unwrap();
            assert_eq!(seq.len(), par.len());
            for (sb, pb) in seq.iter().zip(&par) {
                assert_eq!(sb.num_rows, pb.num_rows);
                let sc = sb.column(3);
                let pc = pb.column(3);
                for r in 0..sb.num_rows {
                    assert_eq!(sc.get_scalar(r), pc.get_scalar(r), "func={func:?} row={r}");
                }
            }
        }
    }
}

#[test]
fn parallel_unordered_decimal_falls_back_cleanly_under_tight_memory() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );
    let mut batches = Vec::new();
    for b in 0..10usize {
        let n = 4000usize;
        let k0: Vec<i64> = (0..n).map(|i| ((b * n + i) % 10) as i64).collect();
        let vals: Vec<i128> = (0..n).map(|i| (i as i128) * 100).collect();
        batches.push(make_batch(&in_schema, k0, None, None, vals, None));
    }
    let mut fields = in_schema.fields.clone();
    fields.push(Field::new("w", DataType::Float64, true));
    let out_schema = Schema::new(fields.into_vec());
    let expr = WindowExpr {
        func: WindowFunc::Avg,
        args: vec![goose_ir::col_ref(in_schema.field(1))],
        partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
    };
    // Tight pool: 1 MiB is below parallel scatter (~1.5 MiB) but enough for sequential
    // fallback.
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight");
    let tight = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        4,
        &mut r_tight,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    let mut r_ref = MemoryReservation::new(None, "ref");
    let expected = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        1,
        &mut r_ref,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(tight.len(), expected.len());
    for (tb, eb) in tight.iter().zip(&expected) {
        for r in 0..tb.num_rows {
            assert_eq!(tb.column(2).get_scalar(r), eb.column(2).get_scalar(r));
        }
    }
    drop(r_tight);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_ungrouped_falls_back_on_tight_budget_without_leaking_descriptors() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );
    // 4 batches x 16,384 rows = 65,536 rows: parallel decode needs 4 * 16384 * 16 = 1 MiB,
    // while sequential needs 768 KiB (largest * 48) + descriptors.
    let mut batches = Vec::new();
    for b in 0..4usize {
        let n = 16_384usize;
        let k0 = vec![b as i64; n];
        let vals: Vec<i128> = (0..n).map(|i| ((b * n + i) % 1000) as i128 * 100).collect();
        batches.push(make_batch(&in_schema, k0, None, None, vals, None));
    }
    let mut fields = in_schema.fields.clone();
    fields.push(Field::new("w", DataType::Float64, true));
    let out_schema = Schema::new(fields.into_vec());
    let expr = WindowExpr {
        func: WindowFunc::Avg,
        args: vec![goose_ir::col_ref(in_schema.field(1))],
        partition_by: vec![],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
    };
    let pool = goose_exec::memory_pool::MemoryPool::new(900 * 1024);
    let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight-ungrouped");
    let tight = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        4,
        &mut r_tight,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    let mut r_ref = MemoryReservation::new(None, "ref");
    let expected = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        1,
        &mut r_ref,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(tight.len(), expected.len());
    assert_eq!(
        tight[0].column(2).get_scalar(0),
        expected[0].column(2).get_scalar(0)
    );
    drop(r_tight);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_skewed_single_hot_key_stays_within_exact_budget() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );
    // 256 batches x 1,024 rows = 262,144 rows on a single hot key.
    // Exact scatter + decode is ~8.84 MiB (vs >16 MiB with naive pre-allocation).
    let mut batches = Vec::new();
    for b in 0..256usize {
        let n = 1024usize;
        let k0 = vec![42_i64; n];
        let vals: Vec<i128> = (0..n).map(|i| ((b + i) % 500) as i128 * 100).collect();
        batches.push(make_batch(&in_schema, k0, None, None, vals, None));
    }
    let mut fields = in_schema.fields.clone();
    fields.push(Field::new("w", DataType::Float64, true));
    let out_schema = Schema::new(fields.into_vec());
    let expr = WindowExpr {
        func: WindowFunc::Avg,
        args: vec![goose_ir::col_ref(in_schema.field(1))],
        partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
    };
    let mut r_ref = MemoryReservation::new(None, "ref");
    let expected = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        1,
        &mut r_ref,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    // Succeeds on parallel path under 10 MiB budget (exact scatter) AND falls back cleanly
    // under 4 MiB budget (below scatter, enough for sequential).
    for (limit, expect_parallel) in [(10 * 1024 * 1024, true), (4 * 1024 * 1024, false)] {
        let pool = goose_exec::memory_pool::MemoryPool::new(limit);
        let mut r = MemoryReservation::new(Some(pool.clone()), "skew");
        let out = decimal_window(&batches, &in_schema, &expr, &out_schema, 4, &mut r, &|| {
            Ok(())
        })
        .unwrap()
        .unwrap();
        if expect_parallel {
            // Parallel exact scatter uses packed u64 keys: >= 262,144 * 25 = 6,553,600 B.
            assert!(
                pool.peak_bytes() >= 262_144 * 25,
                "expected parallel scatter path, peak={}",
                pool.peak_bytes()
            );
        } else {
            assert!(pool.peak_bytes() <= limit);
        }
        assert_eq!(out.len(), expected.len());
        assert_eq!(
            out[0].column(2).get_scalar(0),
            expected[0].column(2).get_scalar(0)
        );
        assert_eq!(
            out[255].column(2).get_scalar(1023),
            expected[255].column(2).get_scalar(1023)
        );
        drop(r);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn parallel_output_reservation_oom_falls_back_to_sequential_dictionary() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );
    // 8,192 batches x 8 rows = 65,536 rows on a single hot key with Decimal SUM:
    // parallel scatter fits (~2.16 MiB), flat Decimal128 output + descriptors (~3.55 MiB)
    // exceeds 3 MiB, while sequential dictionary output (~3.02 MiB) fits cleanly.
    let mut batches = Vec::with_capacity(8_192);
    for b in 0..8_192usize {
        let k0 = vec![7_i64; 8];
        let vals: Vec<i128> = (0..8).map(|i| ((b + i) % 100) as i128 * 100).collect();
        batches.push(make_batch(&in_schema, k0, None, None, vals, None));
    }
    let mut fields = in_schema.fields.clone();
    fields.push(Field::new("w", DataType::Decimal(38, 2), true));
    let out_schema = Schema::new(fields.into_vec());
    let expr = WindowExpr {
        func: WindowFunc::Sum,
        args: vec![goose_ir::col_ref(in_schema.field(1))],
        partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Decimal(38, 2),
        ignore_nulls: false,
    };
    let mut r_ref = MemoryReservation::new(None, "ref");
    let expected = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        1,
        &mut r_ref,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(3 * 1024 * 1024);
    let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight-out");
    let out = decimal_window(
        &batches,
        &in_schema,
        &expr,
        &out_schema,
        4,
        &mut r_tight,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(out.len(), expected.len());
    assert_eq!(
        out[0].column(2).get_scalar(0),
        expected[0].column(2).get_scalar(0)
    );
    assert_eq!(
        out[8_191].column(2).get_scalar(7),
        expected[8_191].column(2).get_scalar(7)
    );
    drop(r_tight);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_unordered_decimal_supports_multi_key_and_u192_packed_layouts() {
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Date32, true),
            Field::new("k3", DataType::Boolean, true),
            Field::new("v", DataType::Decimal(15, 2), true),
        ])
        .with_global_ids(),
    );
    let mut batches = Vec::new();
    for b in 0..10usize {
        let n = 4000usize;
        let mut k0 = Vec::with_capacity(n);
        let mut k0_v = Vec::with_capacity(n);
        let mut k1 = Vec::with_capacity(n);
        let mut k1_v = Vec::with_capacity(n);
        let mut k2 = Vec::with_capacity(n);
        let mut k2_v = Vec::with_capacity(n);
        let mut k3 = MutableBitmap::with_capacity(n);
        let mut k3_v = Vec::with_capacity(n);
        let mut vals = Vec::with_capacity(n);
        let mut val_v = Vec::with_capacity(n);
        for i in 0..n {
            let g = (b * n + i) % 61;
            k0.push(if g == 0 { i64::MIN } else { g as i64 });
            k0_v.push(g != 1);
            k1.push(if g == 2 { i64::MAX } else { (g * 3) as i64 });
            k1_v.push(g != 3);
            k2.push((g % 11) as i32);
            k2_v.push(g != 4);
            k3.push(g.is_multiple_of(2));
            k3_v.push(g != 5);
            vals.push(((b * n + i) as i128) * 50 - 1000);
            val_v.push(g != 6 && i % 4 != 0);
        }
        let cols = vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from(k0),
                nulls: Some(bitmap_from_bools(&k0_v)),
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from(k1),
                nulls: Some(bitmap_from_bools(&k1_v)),
            }),
            Vector::Flat(FlatVector::Date32 {
                values: AlignedBuffer::from(k2),
                nulls: Some(bitmap_from_bools(&k2_v)),
            }),
            Vector::Flat(FlatVector::Boolean {
                values: k3.freeze(),
                nulls: Some(bitmap_from_bools(&k3_v)),
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from(vals),
                precision: 15,
                scale: 2,
                nulls: Some(bitmap_from_bools(&val_v)),
            }),
        ];
        batches.push(RowVector::new(in_schema.clone(), cols).unwrap());
    }

    // 1) Two nullable Int64 keys (130 bits -> U192 packed table)
    // 2) Four mixed-type nullable keys (165 bits -> U192 packed table)
    // 3) Two narrow nullable keys: Date32 + Boolean (35 bits -> u64 packed table)
    for part_cols in [
        vec![
            goose_ir::col_ref(in_schema.field(0)),
            goose_ir::col_ref(in_schema.field(1)),
        ],
        vec![
            goose_ir::col_ref(in_schema.field(0)),
            goose_ir::col_ref(in_schema.field(1)),
            goose_ir::col_ref(in_schema.field(2)),
            goose_ir::col_ref(in_schema.field(3)),
        ],
        vec![
            goose_ir::col_ref(in_schema.field(2)),
            goose_ir::col_ref(in_schema.field(3)),
        ],
    ] {
        for (func, out_ty) in [
            (WindowFunc::Sum, DataType::Decimal(38, 2)),
            (WindowFunc::Avg, DataType::Float64),
            (WindowFunc::Min, DataType::Decimal(15, 2)),
            (WindowFunc::Max, DataType::Decimal(15, 2)),
        ] {
            let mut fields = in_schema.fields.clone();
            fields.push(Field::new("w", out_ty.clone(), true));
            let out_schema = Schema::new(fields.into_vec());
            let expr = WindowExpr {
                func,
                args: vec![goose_ir::col_ref(in_schema.field(4))],
                partition_by: part_cols.clone(),
                order_by: vec![],
                frame: None,
                filter: None,
                data_type: out_ty.clone(),
                ignore_nulls: false,
            };
            let mut r_seq = MemoryReservation::new(None, "seq");
            let mut r_par = MemoryReservation::new(None, "par");
            let seq = decimal_window(
                &batches,
                &in_schema,
                &expr,
                &out_schema,
                1,
                &mut r_seq,
                &|| Ok(()),
            )
            .unwrap()
            .unwrap();
            let par = decimal_window(
                &batches,
                &in_schema,
                &expr,
                &out_schema,
                4,
                &mut r_par,
                &|| Ok(()),
            )
            .unwrap()
            .unwrap();
            assert_eq!(seq.len(), par.len());
            for (sb, pb) in seq.iter().zip(&par) {
                let sc = sb.column(5);
                let pc = pb.column(5);
                for r in 0..sb.num_rows {
                    assert_eq!(sc.get_scalar(r), pc.get_scalar(r));
                }
            }
        }
    }
}

#[test]
fn unordered_decimal_respects_runtime_nulls_and_rejects_selection_vectors() {
    // Declare keys non-null in Schema while supplying actual NULLs in the vector to verify
    // runtime `may_have_nulls()` drives PackedLayout null-bit allocation.
    let in_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int32, false),
            Field::new("k1", DataType::Int32, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );
    let batch = RowVector::new(
        in_schema.clone(),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(vec![0, 0]),
                nulls: Some(bitmap_from_bools(&[false, true])),
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(vec![0, 0]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from(vec![100, 200]),
                precision: 15,
                scale: 2,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let mut fields = in_schema.fields.clone();
    fields.push(Field::new("w", DataType::Decimal(38, 2), true));
    let out_schema = Schema::new(fields.into_vec());
    let expr = WindowExpr {
        func: WindowFunc::Sum,
        args: vec![goose_ir::col_ref(in_schema.field(2))],
        partition_by: vec![
            goose_ir::col_ref(in_schema.field(0)),
            goose_ir::col_ref(in_schema.field(1)),
        ],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Decimal(38, 2),
        ignore_nulls: false,
    };
    let mut r = MemoryReservation::new(None, "drift");
    let out = decimal_window(
        std::slice::from_ref(&batch),
        &in_schema,
        &expr,
        &out_schema,
        1,
        &mut r,
        &|| Ok(()),
    )
    .unwrap()
    .unwrap();
    // Row 0 has k0 = NULL (sum 100), Row 1 has k0 = 0 (sum 200) — must stay distinct.
    assert_eq!(
        out[0].column(3).get_scalar(0),
        goose_ir::ScalarValue::Decimal128(100, 38, 2)
    );
    assert_eq!(
        out[0].column(3).get_scalar(1),
        goose_ir::ScalarValue::Decimal128(200, 38, 2)
    );

    // Selection-bearing batch must decline the unordered fast path cleanly.
    let sel_batch = batch.with_selection(goose_vector::SelectivityVector::from_bitmap(
        bitmap_from_bools(&[false, true]),
    ));
    assert!(
        decimal_window(
            &[sel_batch],
            &in_schema,
            &expr,
            &out_schema,
            1,
            &mut r,
            &|| Ok(()),
        )
        .unwrap()
        .is_none()
    );
}
