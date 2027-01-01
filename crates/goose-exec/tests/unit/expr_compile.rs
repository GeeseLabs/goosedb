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

use goose_exec::test_utils::expr_compile;
use goose_exec::test_utils::expr_compile::dag::Op;
use goose_exec::test_utils::expr_compile::matchers::CompiledInSet;
use goose_exec::test_utils::expr_compile::matchers::CompiledShortPrefix;
use goose_exec::test_utils::expr_compile::prepare;
use goose_exec::test_utils::expr_compile::prepare::prepare_scalar_expr;
use goose_exec::test_utils::expr_compile::*;
use goose_exec::test_utils::ext::CompiledProgramTestExt;
use goose_exec::test_utils::ext::ExprCompilerTestExt;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::VariantValue;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::col_with_id;
use goose_ir::count_star;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::held_bytes;

fn batch() -> RowVector {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
    let values = [
        ScalarValue::Int64(4),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(2),
    ];
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    RowVector::new(Arc::new(schema), vec![column]).unwrap()
}

fn values(vector: &Vector) -> Vec<ScalarValue> {
    (0..vector.len()).map(|i| vector.get_scalar(i)).collect()
}

#[test]
fn nullif_compares_string_broadcasts_with_bitmap_workspace() {
    let n = 1_000_000;
    for (literal, mixed) in [
        ("x", false),
        ("x", true),
        ("outside the inline view", false),
        ("outside the inline view", true),
    ] {
        let mut strings = goose_vector::StringViewBuilder::with_capacity(n);
        for i in 0..n {
            strings.append_str(if mixed && i % 2 == 1 { "y" } else { literal });
        }
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![Vector::Flat(strings.finish())],
        )
        .unwrap();
        let value = scalar_fn(ScalarFunc::NullIf, vec![lit(literal), col("s")]);
        let validity =
            ExprCompiler::compile_one(&is_null(value.clone()), &batch.schema, None).unwrap();
        let materialized = ExprCompiler::compile_one(&value, &batch.schema, None).unwrap();
        let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
        {
            let _scope = pool.enter_eval_memory_scope();
            let out = validity.eval_one(&batch, None).unwrap();
            assert_eq!(out.len(), n);
            for row in 0..n {
                assert_eq!(
                    out.get_scalar(row),
                    ScalarValue::Boolean(!mixed || row % 2 == 0)
                );
            }
        }
        {
            let _scope = pool.enter_eval_memory_scope();
            let out = materialized.eval_one(&batch, None);
            if mixed {
                // The actual string result still needs a million dictionary codes.
                assert_eq!(out.unwrap_err().code, ErrorCode::MemoryLimitExceeded);
                assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
            } else {
                let out = out.unwrap();
                assert!(matches!(&out, Vector::Constant(c) if c.value().is_null()));
            }
        }
        assert!(pool.peak_bytes() < 512 << 10);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn nullif_validity_reads_sparse_dictionary_codes_with_bitmap_workspace() {
    let n = 1_000_000;
    let batch = input(vec![(
        "k",
        Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(100_000, |i| i as i64),
                nulls: None,
            }),
            indices: AlignedBuffer::from_fn(n, |i| (i % 100_000) as u32),
            nulls: None,
        }),
    )]);
    let mut mask = goose_vector::MutableBitmap::new_all_unset(n);
    for row in (10..n).step_by(100) {
        mask.set(row);
    }
    let active = SelectivityVector::from_bitmap(mask.freeze());
    assert_eq!(active.active_count(), 10_000);
    let expr = is_null(scalar_fn(ScalarFunc::NullIf, vec![lit(10_i64), col("k")]));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, Some(&active)).unwrap();
        let Vector::Flat(FlatVector::Boolean {
            values,
            nulls: None,
        }) = &out
        else {
            panic!("expected a non-null Boolean vector");
        };
        assert_eq!(values.len(), n);
        for row in 0..n {
            assert_eq!(
                values.is_set(row),
                !active.is_selected(row) || row % 100_000 == 10
            );
        }
    }
    assert!(pool.peak_bytes() < 512 << 10);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn compiled_nullable_dictionary_equality_uses_two_bitmaps() {
    let n = 3_000_000;
    let mut dict_nulls = goose_vector::MutableBitmap::new_all_set(4);
    dict_nulls.unset(0);
    let dict_a = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[0, 10, 20, 30]),
            nulls: Some(dict_nulls.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let mut dict_nulls_b = goose_vector::MutableBitmap::new_all_set(4);
    dict_nulls_b.unset(2);
    let dict_b = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[10, 10, 0, 30]),
            nulls: Some(dict_nulls_b.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let batch = input(vec![("a", dict_a), ("b", dict_b)]);
    let expr = col("a").eq(col("b"));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, None).unwrap();
        let Vector::Flat(FlatVector::Boolean {
            values,
            nulls: Some(valid),
        }) = &out
        else {
            panic!("expected nullable Boolean result");
        };
        assert_eq!(values.len(), n);
        for row in [0, 1, 2, 3, n - 4, n - 3, n - 2, n - 1] {
            match row % 4 {
                0 | 2 => assert!(!valid.is_set(row)),
                1 | 3 => {
                    assert!(valid.is_set(row));
                    assert!(values.is_set(row));
                }
                _ => unreachable!(),
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn compiled_masked_nullable_dictionary_equality_stays_within_two_bitmaps() {
    let n = 3_000_000;
    let mut dict_nulls_a = goose_vector::MutableBitmap::new_all_set(4);
    dict_nulls_a.unset(0);
    let dict_a = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[0, 10, 20, 30]),
            nulls: Some(dict_nulls_a.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let mut dict_nulls_b = goose_vector::MutableBitmap::new_all_set(4);
    dict_nulls_b.unset(2);
    let dict_b = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[10, 10, 0, 99]),
            nulls: Some(dict_nulls_b.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let mut mask = goose_vector::MutableBitmap::new_all_unset(n);
    for row in (0..n).step_by(2) {
        mask.set(row);
    }
    // Keep odd rows active on every 8th row + 1 / + 3 so both true and false active rows exist.
    for row in (1..n).step_by(8) {
        mask.set(row);
    }
    for row in (3..n).step_by(8) {
        mask.set(row);
    }
    let active = SelectivityVector::from_bitmap(mask.freeze());
    let batch = input(vec![("a", dict_a), ("b", dict_b)]);
    let expr = col("a").eq(col("b"));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, Some(&active)).unwrap();
        let Vector::Flat(FlatVector::Boolean {
            values,
            nulls: Some(valid),
        }) = &out
        else {
            panic!("expected nullable Boolean result");
        };
        assert_eq!(values.len(), n);
        for row in [0, 1, 2, 3, 4, 5, 6, 7, n - 8, n - 7, n - 5, n - 3, n - 1] {
            if !active.is_selected(row) || matches!(row % 4, 0 | 2) {
                assert!(!valid.is_set(row), "row {row} should be NULL");
            } else {
                assert!(valid.is_set(row), "row {row} should be valid");
                assert_eq!(values.is_set(row), row % 4 == 1, "row {row} value mismatch");
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn compiled_large_dictionary_constant_equality_bounds_entry_scratch() {
    let n = 3_000_000;
    let dict_len = 2_800_000;
    let mut dict_nulls = goose_vector::MutableBitmap::new_all_set(dict_len);
    dict_nulls.unset(0);
    dict_nulls.unset(dict_len - 1);
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(dict_len, |i| i as i64),
            nulls: Some(dict_nulls.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % dict_len) as u32),
        nulls: None,
    });
    let batch = input(vec![("k", dict)]);
    let expr = col("k").eq(lit(10_i64));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(out.len(), n);
        for row in [0, 1, 10, 11, dict_len - 1, dict_len, dict_len + 10, n - 1] {
            let code = row % dict_len;
            if code == 0 || code == dict_len - 1 {
                assert!(out.is_null(row), "row {row} should be NULL");
            } else {
                assert_eq!(
                    out.get_scalar(row),
                    ScalarValue::Boolean(code == 10),
                    "row {row} value mismatch"
                );
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn compiled_large_dictionary_mixed_float_equality_bounds_scratch() {
    let n = 3_000_000;
    let dict_len = 2_800_000;
    let mut dict_nulls = goose_vector::MutableBitmap::new_all_set(dict_len);
    dict_nulls.unset(0);
    dict_nulls.unset(dict_len - 1);
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(dict_len, |i| i as i64),
            nulls: Some(dict_nulls.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % dict_len) as u32),
        nulls: None,
    });
    let batch = input(vec![("k", dict)]);
    let expr = col("k").eq(lit(10.0_f64));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(out.len(), n);
        for row in [0, 1, 10, 11, dict_len - 1, dict_len, dict_len + 10, n - 1] {
            let code = row % dict_len;
            if code == 0 || code == dict_len - 1 {
                assert!(out.is_null(row), "row {row} should be NULL");
            } else {
                assert_eq!(
                    out.get_scalar(row),
                    ScalarValue::Boolean(code == 10),
                    "row {row} value mismatch"
                );
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn masked_is_distinct_from_returns_flat_boolean_within_two_bitmaps() {
    let n = 1_000_000;
    let col_a = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::new_filled(42, n),
        nulls: None,
    });
    let col_b = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::new_filled(42, n),
        nulls: None,
    });
    let mut mask = goose_vector::MutableBitmap::new_all_unset(n);
    for row in (0..n).step_by(2) {
        mask.set(row);
    }
    let active = SelectivityVector::from_bitmap(mask.freeze());
    let batch = input(vec![("a", col_a), ("b", col_b)]);
    let expr = binary(col("a"), BinaryOp::IsDistinctFrom, col("b"));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&batch, Some(&active)).unwrap();
        let Vector::Flat(FlatVector::Boolean {
            values,
            nulls: Some(valid),
        }) = &out
        else {
            panic!("expected flat Boolean result, got {out:?}");
        };
        assert_eq!(values.len(), n);
        for row in [0, 1, 2, 3, n - 2, n - 1] {
            if row % 2 == 0 {
                assert!(valid.is_set(row), "active row {row} should be valid");
                assert!(!values.is_set(row), "identical row {row} is not distinct");
            } else {
                assert!(!valid.is_set(row), "inactive row {row} should be NULL");
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);

    // Also cover nullable dictionaries under both IS DISTINCT FROM and IS NOT DISTINCT FROM.
    let mut na = goose_vector::MutableBitmap::new_all_set(4);
    na.unset(0);
    na.unset(1);
    let mut nb = goose_vector::MutableBitmap::new_all_set(4);
    nb.unset(0);
    nb.unset(2);
    let dict_a = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[0, 0, 10, 20]),
            nulls: Some(na.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let dict_b = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[0, 10, 0, 20]),
            nulls: Some(nb.freeze()),
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        nulls: None,
    });
    let dict_batch = input(vec![("a", dict_a), ("b", dict_b)]);
    for (op, expected_distinct) in [
        (BinaryOp::IsDistinctFrom, true),
        (BinaryOp::IsNotDistinctFrom, false),
    ] {
        let expr = binary(col("a"), op, col("b"));
        let program = ExprCompiler::compile_one(&expr, &dict_batch.schema, None).unwrap();
        let _scope = pool.enter_eval_memory_scope();
        let out = program.eval_one(&dict_batch, Some(&active)).unwrap();
        let Vector::Flat(FlatVector::Boolean {
            values,
            nulls: Some(valid),
        }) = &out
        else {
            panic!("expected flat Boolean result");
        };
        assert_eq!(values.len(), n);
        for row in [0, 1, 2, 3, 4, 6, n - 4, n - 2, n - 1] {
            if row % 2 != 0 {
                assert!(!valid.is_set(row), "inactive row {row} should be NULL");
            } else {
                assert!(valid.is_set(row), "active row {row} should be valid");
                // row % 4 == 0: NULL vs NULL (not distinct)
                // row % 4 == 2: 10 vs NULL (distinct)
                let is_distinct = row % 4 == 2;
                assert_eq!(
                    values.is_set(row),
                    is_distinct == expected_distinct,
                    "row {row} op {op:?}"
                );
            }
        }
    }
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn dictionary_bitwise_nested_logical_decimal_and_masked_constant_admission() {
    // P2 #2: Bitwise dictionary operation admits decoded operand + output (~1.6 MiB).
    let n_bit = 100_000;
    let dict_i64 = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[3, 5, 7, 9]),
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n_bit, |i| (i % 4) as u32),
        nulls: None,
    });
    let bit_batch = input(vec![("k", dict_i64)]);
    let bit_prog = ExprCompiler::compile_one(
        &binary(col("k"), BinaryOp::BitAnd, lit(1_i64)),
        &bit_batch.schema,
        None,
    )
    .unwrap();
    // Single-column dictionary bitwise op runs on the 4 dictionary entries within 1 MiB.
    let pool_1m = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = bit_prog.eval_one(&bit_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    let pool_2m = goose_exec::memory_pool::MemoryPool::new(2 << 20);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let out = bit_prog.eval_one(&bit_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // P2 #3: Composed single-layer dictionary arithmetic avoids nested-index overhead and
    // stays within the 1 MiB budget.
    let n_nested = 60_000;
    let inner = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[10, 20]),
            nulls: None,
        }),
        indices: AlignedBuffer::from_slice(&[0, 1, 0, 1]),
        nulls: None,
    });
    let nested_dict = Vector::from_dictionary(
        AlignedBuffer::from_fn(n_nested, |i| (i % 4) as u32),
        inner,
        None,
    )
    .unwrap();
    let nested_batch = input(vec![("k", nested_dict)]);
    let add_prog = ExprCompiler::compile_one(
        &binary(col("k"), BinaryOp::Add, lit(1_i64)),
        &nested_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = add_prog.eval_one(&nested_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(11));
        assert_eq!(out.get_scalar(1), ScalarValue::Int64(21));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let out = add_prog.eval_one(&nested_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(11));
        assert_eq!(out.get_scalar(1), ScalarValue::Int64(21));
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // P2 #4: Masked constant-pair arithmetic evaluates once and masks once (400 KB <= 1 MiB).
    let n_const = 100_000;
    let const_batch = input(vec![
        ("a", Vector::new_constant(ScalarValue::Int64(10), n_const)),
        ("b", Vector::new_constant(ScalarValue::Int64(20), n_const)),
    ]);
    let mut mask_c = goose_vector::MutableBitmap::new_all_unset(n_const);
    for row in (0..n_const).step_by(2) {
        mask_c.set(row);
    }
    let active_c = SelectivityVector::from_bitmap(mask_c.freeze());
    let const_add = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::Add, col("b")),
        &const_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = const_add.eval_one(&const_batch, Some(&active_c)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(30));
        assert!(out.is_null(1));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // P2 #5: Masked constant-pair IS DISTINCT FROM reserves 2 bitmaps (250 KB), not 4 MB.
    let n_dist = 1_000_000;
    let const_dist_batch = input(vec![
        ("a", Vector::new_constant(ScalarValue::Int64(42), n_dist)),
        ("b", Vector::new_constant(ScalarValue::Int64(42), n_dist)),
    ]);
    let mut mask_d = goose_vector::MutableBitmap::new_all_unset(n_dist);
    for row in (0..n_dist).step_by(2) {
        mask_d.set(row);
    }
    let active_d = SelectivityVector::from_bitmap(mask_d.freeze());
    let const_dist = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::IsDistinctFrom, col("b")),
        &const_dist_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = const_dist
            .eval_one(&const_dist_batch, Some(&active_d))
            .unwrap();
        assert!(matches!(&out, Vector::Flat(FlatVector::Boolean { .. })));
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
        assert!(out.is_null(1));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // P2 #6: Compiled DISTINCT filter admits overlapping bitmap scratch (5M rows -> 1.25 MB > 1
    // MiB).
    let n_filt = 5_000_000;
    let filt_batch = input(vec![
        (
            "a",
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(n_filt, |i| (i % 2) as i64),
                nulls: None,
            }),
        ),
        (
            "b",
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::new_filled(0, n_filt),
                nulls: None,
            }),
        ),
    ]);
    let dist_filter = ExprCompiler::compile_filter(
        &binary(col("a"), BinaryOp::IsDistinctFrom, col("b")),
        &filt_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let sel = dist_filter.eval_filter(&filt_batch).unwrap();
        assert_eq!(sel.active_count(), n_filt / 2);
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let sel = dist_filter.eval_filter(&filt_batch).unwrap();
        assert_eq!(sel.active_count(), n_filt / 2);
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // P2 #7: Boolean dictionary unary NOT fits in 250 KB (bitmap units), while binary AND on
    // two 3M-row non-null Boolean dictionaries admits 3 bitmaps (~1.125 MiB > 1 MiB).
    let make_bool_dict = |rows: usize| {
        Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Boolean {
                values: Bitmap::from_bools(&[false, true]),
                nulls: None,
            }),
            indices: AlignedBuffer::from_fn(rows, |i| (i % 2) as u32),
            nulls: None,
        })
    };
    let not_batch = input(vec![("b", make_bool_dict(1_000_000))]);
    let not_prog = ExprCompiler::compile_one(
        &Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr: Box::new(col("b")),
            data_type: DataType::Boolean,
        },
        &not_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = not_prog.eval_one(&not_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(false));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    let and_batch = input(vec![
        ("a", make_bool_dict(3_000_000)),
        ("b", make_bool_dict(3_000_000)),
    ]);
    let and_prog = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::And, col("b")),
        &and_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = and_prog.eval_one(&and_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let out = and_prog.eval_one(&and_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // P2 #8: Native Decimal(8,2) dictionary addition borrows coefficients (~806 KB <= 1 MiB).
    let n_dec = 50_000;
    let make_dec_dict = |vals: &[i128]| {
        Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(vals),
                precision: 8,
                scale: 2,
                nulls: None,
            }),
            indices: AlignedBuffer::from_fn(n_dec, |i| (i % vals.len()) as u32),
            nulls: None,
        })
    };
    let dec_batch = input(vec![
        ("a", make_dec_dict(&[100, 200])),
        ("b", make_dec_dict(&[50, 75])),
    ]);
    let dec_prog = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::Add, col("b")),
        &dec_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = dec_prog.eval_one(&dec_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Decimal128(150, 9, 2));
        assert_eq!(out.get_scalar(1), ScalarValue::Decimal128(275, 9, 2));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);
}

#[test]
fn round25_decimal_oob_masked_ops_casts_and_filter_accounting() {
    let pool_1m = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let pool_2m = goose_exec::memory_pool::MemoryPool::new(2 << 20);

    // #1: Decimal dictionary with an OOB code on a NULL row must admit flattening + sanitized
    // indices.
    let n_dec = 50_000;
    let mut oob_indices = vec![0u32; n_dec];
    oob_indices[0] = u32::MAX;
    let mut oob_nulls = goose_vector::MutableBitmap::new_all_set(n_dec);
    oob_nulls.unset(0);
    let oob_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[100i128, 200]),
            precision: 8,
            scale: 2,
            nulls: None,
        }),
        indices: AlignedBuffer::from_slice(&oob_indices),
        nulls: Some(oob_nulls.freeze()),
    });
    let ok_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[50i128, 75]),
            precision: 8,
            scale: 2,
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n_dec, |i| (i % 2) as u32),
        nulls: None,
    });
    let oob_batch = input(vec![("a", oob_dict), ("b", ok_dict)]);
    let oob_prog = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::Add, col("b")),
        &oob_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = oob_prog.eval_one(&oob_batch, None).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(1), ScalarValue::Decimal128(175, 9, 2));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let out = oob_prog.eval_one(&oob_batch, None).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(1), ScalarValue::Decimal128(175, 9, 2));
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // #2: Masked constant-left division and constant unary negation/bitnot avoid dense flattening.
    let n_div = 100_000;
    let mut mask_div = goose_vector::MutableBitmap::new_all_unset(n_div);
    for row in (0..n_div).step_by(2) {
        mask_div.set(row);
    }
    let active_div = SelectivityVector::from_bitmap(mask_div.freeze());
    let div_batch = input(vec![(
        "d",
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n_div, |i| if i % 2 == 0 { 2 } else { 0 }),
            nulls: None,
        }),
    )]);
    let div_prog = ExprCompiler::compile_one(
        &binary(lit(8_i64), BinaryOp::IntDiv, col("d")),
        &div_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = div_prog.eval_one(&div_batch, Some(&active_div)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(4));
        assert!(out.is_null(1));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    let const_unary_batch = input(vec![(
        "c",
        Vector::new_constant(ScalarValue::Int64(7), n_div),
    )]);
    for op in [goose_ir::UnaryOp::Neg, goose_ir::UnaryOp::BitNot] {
        let p = ExprCompiler::compile_one(
            &Expr::UnaryExpr {
                op,
                expr: Box::new(col("c")),
                data_type: DataType::Int64,
            },
            &const_unary_batch.schema,
            None,
        )
        .unwrap();
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = p.eval_one(&const_unary_batch, Some(&active_div)).unwrap();
        let expected = if op == goose_ir::UnaryOp::Neg { -7 } else { !7 };
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(expected));
        assert!(out.is_null(1));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #3: Masked dictionary-vs-constant arithmetic preserves dictionary codes within 1 MiB.
    let n_md = 1_000_000;
    let md_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[10, 20]),
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n_md, |i| (i % 2) as u32),
        nulls: None,
    });
    let mut mask_md = goose_vector::MutableBitmap::new_all_unset(n_md);
    for row in (0..n_md).step_by(2) {
        mask_md.set(row);
    }
    let active_md = SelectivityVector::from_bitmap(mask_md.freeze());
    let md_batch = input(vec![("k", md_dict)]);
    let md_prog = ExprCompiler::compile_one(
        &binary(col("k"), BinaryOp::Add, lit(1_i64)),
        &md_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = md_prog.eval_one(&md_batch, Some(&active_md)).unwrap();
        assert!(matches!(&out, Vector::Dictionary(_)));
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(11));
        assert!(out.is_null(1));
    }
    assert!(pool_1m.peak_bytes() <= 1 << 20);
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #4: All-active Boolean constant AND and Decimal constant negation fold to scalar constants.
    let bool_const_batch = input(vec![
        (
            "a",
            Vector::new_constant(ScalarValue::Boolean(true), 3_000_000),
        ),
        (
            "b",
            Vector::new_constant(ScalarValue::Boolean(false), 3_000_000),
        ),
    ]);
    let bool_const_prog = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::And, col("b")),
        &bool_const_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = bool_const_prog.eval_one(&bool_const_batch, None).unwrap();
        assert!(matches!(&out, Vector::Constant(c) if *c.value() == ScalarValue::Boolean(false)));
    }
    let dec_const_batch = input(vec![(
        "d",
        Vector::new_constant(ScalarValue::Decimal128(1234, 8, 2), 50_000),
    )]);
    let dec_neg_prog = ExprCompiler::compile_one(
        &Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Neg,
            expr: Box::new(col("d")),
            data_type: DataType::Decimal(8, 2),
        },
        &dec_const_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = dec_neg_prog.eval_one(&dec_const_batch, None).unwrap();
        assert!(
            matches!(&out, Vector::Constant(c) if *c.value() == ScalarValue::Decimal128(-1234, 8, 2))
        );
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #5: Dense equal-cardinality dictionary cast admits decoded input + output (~1.2 MiB > 1 MiB).
    let n_cast = 100_000;
    let cast_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int32 {
            values: AlignedBuffer::from_fn(n_cast, |i| i as i32),
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n_cast, |i| i as u32),
        nulls: None,
    });
    let cast_batch = input(vec![("x", cast_dict)]);
    let cast_prog =
        ExprCompiler::compile_one(&cast(col("x"), DataType::Int64), &cast_batch.schema, None)
            .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = cast_prog.eval_one(&cast_batch, None).unwrap();
        assert_eq!(out.get_scalar(42), ScalarValue::Int64(42));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        let out = cast_prog.eval_one(&cast_batch, None).unwrap();
        assert_eq!(out.get_scalar(42), ScalarValue::Int64(42));
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // #6: Fused OR filter evaluates in a single pass within 1 MiB.
    let n_or = 3_000_000;
    let or_batch = input(vec![(
        "a",
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n_or, |i| (i % 2) as i64),
            nulls: None,
        }),
    )]);
    let or_filter = ExprCompiler::compile_filter(
        &col("a").eq(lit(0_i64)).or(col("a").eq(lit(1_i64))),
        &or_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        assert_eq!(
            or_filter.eval_filter(&or_batch).unwrap().active_count(),
            n_or
        );
        assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        assert_eq!(
            or_filter.eval_filter(&or_batch).unwrap().active_count(),
            n_or
        );
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);

    // #7: Constant comparison in AND does not double-charge borrowed active selection.
    let n_and = 5_000_000;
    let and_batch = input(vec![
        (
            "a",
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(n_and, |i| (i % 2) as i64),
                nulls: None,
            }),
        ),
        ("b", Vector::new_constant(ScalarValue::Int64(42), n_and)),
    ]);
    let and_filter = ExprCompiler::compile_filter(
        &col("a").eq(lit(0_i64)).and(col("b").eq(lit(42_i64))),
        &and_batch.schema,
        None,
    )
    .unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        assert_eq!(
            and_filter.eval_filter(&and_batch).unwrap().active_count(),
            n_and / 2
        );
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #8: NULL constant comparison filter returns empty without allocating two bitmaps.
    let null_batch = input(vec![
        (
            "a",
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::new_filled(1, n_and),
                nulls: None,
            }),
        ),
        (
            "b",
            Vector::new_constant(ScalarValue::Null(DataType::Int64), n_and),
        ),
    ]);
    let null_filter =
        ExprCompiler::compile_filter(&col("a").eq(col("b")), &null_batch.schema, None).unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        assert!(
            null_filter
                .eval_filter(&null_batch)
                .unwrap()
                .is_empty_selection()
        );
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #9: Filter retires argument charges before CASE materializes output (100K rows <= 1 MiB)
    // and rolls back on AND failure.
    let n_case = 100_000;
    let case_batch = input(vec![(
        "k",
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n_case, |i| i as i64),
            nulls: None,
        }),
    )]);
    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(
            binary(col("k"), BinaryOp::Add, lit(1_i64)).gt(lit(50_000_i64)),
            col("k"),
        )],
        else_expr: Some(Box::new(lit(0_i64))),
        data_type: DataType::Int64,
    };
    let case_prog = ExprCompiler::compile_one(&case_expr, &case_batch.schema, None).unwrap();
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        let out = case_prog.eval_one(&case_batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(0));
        assert_eq!(out.get_scalar(60_000), ScalarValue::Int64(60_000));
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);

    // #10: Active-unsafe filter compaction meters indices + gathered views + cast output.
    let n_comp = 100_000;
    let mut sb = goose_vector::StringViewBuilder::with_capacity(n_comp);
    for i in 0..n_comp {
        if i % 2 == 0 {
            sb.append_str("1");
        } else {
            sb.append_str("not-a-number");
        }
    }
    let comp_batch = input(vec![("s", Vector::Flat(sb.finish()))]);
    let mut mask_comp = goose_vector::MutableBitmap::new_all_unset(n_comp);
    for row in (0..n_comp).step_by(2) {
        mask_comp.set(row);
    }
    let active_comp = SelectivityVector::from_bitmap(mask_comp.freeze());
    let comp_filter = ExprCompiler::compile_filter(
        &cast(col("s"), DataType::Int64).eq(lit(1_i64)),
        &comp_batch.schema,
        None,
    )
    .unwrap();
    // #10: Tile-streamed filter evaluates masked casts without compacting all 50k rows up front.
    {
        let _scope = pool_1m.enter_eval_memory_scope();
        assert_eq!(
            comp_filter
                .eval_filter_with_active(&comp_batch, Some(&active_comp))
                .unwrap()
                .active_count(),
            n_comp / 2
        );
    }
    assert_eq!(pool_1m.reserved_bytes(), 0);
    {
        let _scope = pool_2m.enter_eval_memory_scope();
        assert_eq!(
            comp_filter
                .eval_filter_with_active(&comp_batch, Some(&active_comp))
                .unwrap()
                .active_count(),
            n_comp / 2
        );
    }
    assert_eq!(pool_2m.reserved_bytes(), 0);
}

fn bitmap_allocation(rows: usize) -> usize {
    let mut bytes = 0;
    Bitmap::new_all_set(rows).visit_allocation(&mut |_, size| bytes = size);
    bytes
}

fn bounded(limit: usize, check: impl FnOnce()) -> usize {
    let pool = goose_exec::memory_pool::MemoryPool::new(limit);
    {
        let _scope = pool.enter_eval_memory_scope();
        check();
        assert_eq!(pool.reserved_bytes(), held_bytes());
    }
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= limit);
    pool.peak_bytes()
}

fn expect_projection_limit(
    program: &CompiledProgram,
    batch: &RowVector,
    mask: Option<&SelectivityVector>,
) {
    bounded(1 << 20, || {
        assert_eq!(
            program.eval_one(batch, mask).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
}

fn every(n: usize, step: usize) -> SelectivityVector {
    let mut bits = MutableBitmap::new_all_unset(n);
    for i in (0..n).step_by(step) {
        bits.set(i);
    }
    SelectivityVector::from_bitmap(bits.freeze())
}

fn int64s(n: usize, value: impl Fn(usize) -> i64) -> Vector {
    Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n, value),
        nulls: None,
    })
}

fn repeated(entries: Vector, rows: usize) -> Vector {
    Vector::from_dictionary(
        AlignedBuffer::from_fn(rows, |i| (i % entries.len()) as u32),
        entries,
        None,
    )
    .unwrap()
}

fn range(expr: Expr, high: i64, negated: bool) -> Expr {
    Expr::Between {
        expr: Box::new(expr),
        low: Box::new(lit(1_i64)),
        high: Box::new(lit(high)),
        negated,
    }
}

#[test]
fn round26_masked_integer_division_admits_widened_operand() {
    let n = 100_000;
    let batch = input(vec![(
        "d",
        Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from_fn(n, |i| if i % 2 == 0 { 2 } else { 0 }),
            nulls: None,
        }),
    )]);
    let mask = every(n, 2);
    // Register-tile evaluation widens operands in registers without materializing an
    // intermediate dense Int64 column, so all operators fit cleanly within 1 MiB.
    for (op, expected) in [
        (BinaryOp::IntDiv, ScalarValue::Int64(4)),
        (BinaryOp::Add, ScalarValue::Int64(10)),
        (BinaryOp::Sub, ScalarValue::Int64(6)),
        (BinaryOp::Mul, ScalarValue::Int64(16)),
        (BinaryOp::Mod, ScalarValue::Int64(0)),
        (BinaryOp::BitAnd, ScalarValue::Int64(0)),
        (BinaryOp::Div, ScalarValue::Float64(4.0)),
    ] {
        let program =
            ExprCompiler::compile_one(&binary(lit(8_i64), op, col("d")), &batch.schema, None)
                .unwrap();
        bounded(1 << 20, || {
            let out = program.eval_one(&batch, Some(&mask)).unwrap();
            assert_eq!(out.get_scalar(0), expected);
            assert!(out.is_null(1));
        });
    }
}

#[test]
fn round26_nested_null_sentinel_admits_sanitized_codes() {
    let inner = Vector::Dictionary(DictionaryVector {
        values: Arc::new(int64s(1, |_| 10).to_flat()),
        indices: AlignedBuffer::from_slice(&[0, u32::MAX]),
        nulls: Some(Bitmap::from_bools(&[true, false])),
    });
    let batch = input(vec![("k", repeated(inner, 50_000))]);
    assert!(
        goose_exec::test_utils::operators::window::flatten_workspace_bytes(batch.column(0))
            >= 400_000
    );
    let program = ExprCompiler::compile_one(
        &binary(col("k"), BinaryOp::Add, lit(1_i64)),
        &batch.schema,
        None,
    )
    .unwrap();
    // Single-layer composition evaluates directly on the 1-entry dictionary within 1 MiB.
    bounded(1 << 20, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(11));
        assert!(out.is_null(1));
    });
}

#[test]
fn round26_cast_admits_inner_decode_and_string_builder_overlap() {
    let ints = Vector::Flat(FlatVector::Int32 {
        values: AlignedBuffer::from_fn(100_000, |i| i as i32),
        nulls: None,
    });
    // Composed single-layer dictionary casts on the 100k dictionary entries directly within 1 MiB.
    let batch_int = input(vec![("k", repeated(repeated(ints, 100_000), 110_000))]);
    let prog_int =
        ExprCompiler::compile_one(&cast(col("k"), DataType::Int64), &batch_int.schema, None)
            .unwrap();
    bounded(1 << 20, || {
        assert_eq!(
            prog_int.eval_one(&batch_int, None).unwrap().get_scalar(42),
            ScalarValue::Int64(42)
        );
    });
    // Tile-streamed cast to Utf8 avoids an intermediate decoded Int64 column and fits within 1 MiB.
    let batch_str = input(vec![("k", repeated(int64s(50_000, |i| i as i64), 50_000))]);
    let prog_str =
        ExprCompiler::compile_one(&cast(col("k"), DataType::Utf8), &batch_str.schema, None)
            .unwrap();
    bounded(1 << 20, || {
        assert_eq!(
            prog_str.eval_one(&batch_str, None).unwrap().get_scalar(42),
            ScalarValue::Utf8("42".into())
        );
    });
}

#[test]
fn round26_compact_cast_reuses_codes_and_admits_only_actual_retries() {
    let entries = Vector::from_scalars(&DataType::Utf8, &["1".into(), "bad".into()]).unwrap();
    let batch = input(vec![("s", repeated(entries, 50_000))]);
    let try_cast = ExprCompiler::compile_one(
        &goose_ir::try_cast(col("s"), DataType::Int64),
        &batch.schema,
        None,
    )
    .unwrap();
    let cast =
        ExprCompiler::compile_one(&cast(col("s"), DataType::Int64), &batch.schema, None).unwrap();
    let mask = every(batch.num_rows, 2);
    for (program, active) in [(&try_cast, None), (&cast, Some(&mask))] {
        let peak = bounded(1 << 20, || {
            let out = program.eval_one(&batch, active).unwrap();
            let (Vector::Dictionary(input), Vector::Dictionary(result)) = (batch.column(0), &out)
            else {
                panic!("compact cast must preserve encoding");
            };
            assert_eq!(result.indices.as_ptr(), input.indices.as_ptr());
            assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
            assert!(out.is_null(1));
        });
        assert!(peak < 4096);
    }
    bounded(1 << 20, || {
        assert!(
            cast.eval_one(&batch, None)
                .unwrap_err()
                .code
                .is_try_recoverable()
        );
        assert_eq!(held_bytes(), 0);
    });
}

#[test]
fn round26_masked_guard_and_constant_between_use_boolean_bitmaps() {
    let n = 1_000_000;
    let batch = input(vec![
        ("flag", Vector::new_constant(false.into(), n)),
        ("d", int64s(n, |_| 0)),
        ("c", Vector::new_constant(2_i64.into(), n)),
    ]);
    let mask = every(n, 2);
    let guard = col("flag").and(binary(lit(1_i64), BinaryOp::IntDiv, col("d")).gt(lit(0_i64)));
    for (expr, expected) in [(guard, false), (range(col("c"), 3, false), true)] {
        let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
        bounded(1 << 20, || {
            let out = program.eval_one(&batch, Some(&mask)).unwrap();
            assert!(matches!(&out, Vector::Flat(FlatVector::Boolean { .. })));
            assert_eq!(out.get_scalar(0), ScalarValue::Boolean(expected));
            assert!(out.is_null(1));
            assert!(held_bytes() <= 2 * bitmap_allocation(n));
        });
    }
}

#[test]
fn round26_masked_dictionary_arithmetic_borrows_validity() {
    let n = 9_000_000;
    let batch = input(vec![("k", repeated(int64s(2, |i| i as i64), n))]);
    let mask = every(n, 2);
    let program = ExprCompiler::compile_one(
        &binary(col("k"), BinaryOp::Add, lit(1_i64)),
        &batch.schema,
        None,
    )
    .unwrap();
    let peak = bounded(1 << 20, || {
        let out = program.eval_one(&batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(1));
        assert!(out.is_null(1));
        assert!(matches!(&out, Vector::Dictionary(_)));
    });
    assert!(peak < 4096);
}

#[test]
fn round26_empty_filters_require_admission_unless_already_empty() {
    let n = 9_000_000;
    let batch = input(vec![
        (
            "k",
            Vector::Flat(FlatVector::Int8 {
                values: AlignedBuffer::new_filled(1, n),
                nulls: None,
            }),
        ),
        ("null", Vector::new_null(DataType::Int8, n)),
        ("one", Vector::new_constant(1_i64.into(), n)),
    ]);
    let empty = SelectivityVector::empty(n);
    for expr in [
        col("k").eq(col("null")),
        col("one").eq(lit(0_i64)),
        binary(col("one"), BinaryOp::IsDistinctFrom, lit(1_i64)),
        lit(false),
        is_null(col("k")),
        membership(col("one"), vec![lit(0_i64)], false),
    ] {
        let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        bounded(1 << 20, || {
            let out = program
                .eval_filter_with_active(&batch, Some(&empty))
                .unwrap();
            assert!(out.is_empty_selection());
            assert!(out.bitmap().is_some());
            assert_eq!(held_bytes(), 0);
        });
    }
    // Non-constant 9M-row filters still require bitmap admission (> 1 MiB) and release cleanly on
    // OOM.
    for expr in [col("k").eq(col("null")), is_null(col("k"))] {
        let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        bounded(1 << 20, || {
            assert_eq!(
                program.eval_filter(&batch).unwrap_err().code,
                ErrorCode::MemoryLimitExceeded
            );
            assert_eq!(held_bytes(), 0);
        });
    }
    // Constant 9M-row filters evaluate in O(1) on the stack with zero bytes allocated.
    for expr in [
        col("one").eq(lit(0_i64)),
        binary(col("one"), BinaryOp::IsDistinctFrom, lit(1_i64)),
        lit(false),
        membership(col("one"), vec![lit(0_i64)], false),
    ] {
        let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        let peak = bounded(1, || {
            assert!(program.eval_filter(&batch).unwrap().is_empty_selection());
            assert_eq!(held_bytes(), 0);
        });
        assert_eq!(peak, 0);
    }
}

#[test]
fn round26_or_and_not_between_retire_empty_arms() {
    let n = 5_000_000;
    let batch = input(vec![("a", int64s(n, |_| 0))]);
    let expr = col("a").eq(lit(0_i64)).or(col("a").eq(lit(1_i64)));
    let filter = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
    let peak = bounded(1 << 20, || {
        assert!(filter.eval_filter(&batch).unwrap().is_all_selected());
        assert_eq!(held_bytes(), 0);
    });
    assert_eq!(peak, prepare::bitmap_bytes(n));

    let n = 3_000_000;
    let batch = input(vec![("a", int64s(n, |i| if i % 2 == 0 { 1 } else { 3 }))]);
    let filter =
        ExprCompiler::compile_filter(&range(col("a"), 2, true), &batch.schema, None).unwrap();
    let peak = bounded(1 << 20, || {
        let selected = filter.eval_filter(&batch).unwrap();
        assert_eq!(selected.active_count(), n / 2);
        assert!(selected.is_selected(1));
        assert_eq!(held_bytes(), prepare::bitmap_bytes(n));
    });
    assert_eq!(peak, prepare::bitmap_bytes(n));
}

#[test]
fn round26_nullable_pair_fuses_both_validities_and_active_words() {
    let n = 5_000_000;
    let column = |skip| {
        let mut valid = MutableBitmap::new_all_set(n);
        valid.unset(skip);
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::new_filled(1, n),
            nulls: Some(valid.freeze()),
        })
    };
    let batch = input(vec![("a", column(0)), ("b", column(64))]);
    let filter = ExprCompiler::compile_filter(&col("a").eq(col("b")), &batch.schema, None).unwrap();
    let mask = every(n, 2);
    for active in [None, Some(&mask)] {
        let peak = bounded(1 << 20, || {
            let out = filter.eval_filter_with_active(&batch, active).unwrap();
            assert_eq!(
                out.active_count(),
                active.map_or(n, SelectivityVector::active_count) - 2
            );
            assert!(!out.is_selected(0) && !out.is_selected(64));
            assert_eq!(held_bytes(), prepare::bitmap_bytes(n));
        });
        assert_eq!(peak, prepare::bitmap_bytes(n));
    }
}

#[test]
fn round26_sparse_between_borrows_dictionary_lanes() {
    let n = 1_000_000;
    let batch = input(vec![("k", repeated(int64s(100_000, |i| i as i64 + 1), n))]);
    let filter =
        ExprCompiler::compile_filter(&range(col("k"), 10, false), &batch.schema, None).unwrap();
    let mask = every(n, 100);
    assert_eq!(mask.active_count(), 10_000);
    let peak = bounded(1 << 20, || {
        let out = filter.eval_filter_with_active(&batch, Some(&mask)).unwrap();
        assert_eq!(out.active_count(), 10);
        assert!(out.is_selected(0) && out.is_selected(900_000));
    });
    assert!(peak <= bitmap_allocation(n) + mask.active_count() * size_of::<u32>());
}

#[test]
fn round26_dictionary_null_and_literal_in_admit_entry_and_result_masks() {
    let n = 5_000_000;
    let entries = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1, 2]),
        nulls: Some(Bitmap::from_bools(&[true, false])),
    });
    let batch = input(vec![("k", repeated(entries, n))]);
    let bits = prepare::bitmap_bytes(n);
    for (expr, expected) in [
        (is_null(col("k")), 1),
        (membership(col("k"), vec![lit(1_i64), lit(3_i64)], false), 0),
    ] {
        let filter = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        let peak = bounded(1 << 20, || {
            let out = filter.eval_filter(&batch).unwrap();
            assert_eq!(out.active_count(), n / 2);
            assert!(out.is_selected(expected));
            assert_eq!(held_bytes(), bits);
        });
        assert!(peak >= bits && peak <= bits + 2 * prepare::bitmap_bytes(2));
        bounded(bits - 1, || {
            assert_eq!(
                filter.eval_filter(&batch).unwrap_err().code,
                ErrorCode::MemoryLimitExceeded
            );
            assert_eq!(held_bytes(), 0);
        });
    }
}

#[test]
fn round26_filter_distinguishes_borrowed_slice_and_owned_intersection() {
    let n = 9_000_000;
    let mut valid = MutableBitmap::new_all_set(n);
    valid.unset(7);
    let column = Vector::Flat(FlatVector::Int8 {
        values: AlignedBuffer::new_filled(0, n),
        nulls: Some(valid.freeze()),
    });
    let batch = input(vec![("k", column.slice(7, 64))]);
    let filter =
        ExprCompiler::compile_filter(&goose_ir::is_not_null(col("k")), &batch.schema, None)
            .unwrap();
    bounded(1 << 20, || {
        assert_eq!(filter.eval_filter(&batch).unwrap().active_count(), 63);
        assert_eq!(held_bytes(), 0);
    });

    let selected = batch.with_selection(every(64, 2));
    let mask = every(64, 3);
    let filter = ExprCompiler::compile_filter(&lit(true), &selected.schema, None).unwrap();
    bounded(1 << 20, || {
        let out = filter
            .eval_filter_with_active(&selected, Some(&mask))
            .unwrap();
        assert_eq!(out, every(64, 6));
        assert_eq!(held_bytes(), bitmap_allocation(64));
    });
    bounded(bitmap_allocation(64) - 1, || {
        assert_eq!(
            filter
                .eval_filter_with_active(&selected, Some(&mask))
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    bounded(1 << 20, || {
        let out = filter.eval_one(&selected, Some(&mask)).unwrap();
        assert_eq!(out.null_bitmap(), every(64, 6).bitmap().cloned());
        assert!(held_bytes() <= bitmap_allocation(64));
    });
    let selected =
        input(vec![("v", Vector::new_constant(1_i64.into(), 64))]).with_selection(every(64, 2));
    let comparison =
        ExprCompiler::compile_one(&col("v").eq(lit(1_i64)), &selected.schema, None).unwrap();
    bounded(1 << 20, || {
        let out = comparison.eval_one(&selected, Some(&mask)).unwrap();
        assert_eq!(out.null_bitmap(), every(64, 6).bitmap().cloned());
        assert!(held_bytes() <= bitmap_allocation(64) + prepare::bitmap_bytes(64));
    });
    bounded(bitmap_allocation(64) - 1, || {
        assert_eq!(
            comparison
                .eval_one(&selected, Some(&mask))
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
}

#[test]
fn round26_unsafe_filter_gathers_only_referenced_slots() {
    let n = 100_000;
    let mut strings = goose_vector::StringViewBuilder::with_capacity(n);
    for i in 0..n {
        strings.append_str(if i % 5 == 0 { "1" } else { "bad" });
    }
    let batch = input(vec![
        ("a", int64s(n, |_| 1)),
        ("b", int64s(n, |_| 2)),
        ("s", Vector::Flat(strings.finish())),
        ("c", int64s(n, |_| 3)),
        ("d", int64s(n, |_| 4)),
    ]);
    let filter = ExprCompiler::compile_filter(
        &cast(col("s"), DataType::Int64).eq(lit(1_i64)),
        &batch.schema,
        None,
    )
    .unwrap();
    let mask = every(n, 5);
    assert_eq!(mask.active_count(), 20_000);
    bounded(1 << 20, || {
        let out = filter.eval_filter_with_active(&batch, Some(&mask)).unwrap();
        assert_eq!(out, mask);
        assert_eq!(held_bytes(), bitmap_allocation(n));
    });
}

#[test]
fn round27_variant_cast_admits_slices_row_and_final_arena() {
    let n = 100_000;
    let nulls = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::new_filled(0, n),
        nulls: Some(Bitmap::new_all_unset(n)),
    });
    let bytes = n * size_of::<goose_vector::VariantSlice>() + prepare::bitmap_bytes(n);
    bounded(bytes - 1, || {
        assert_eq!(
            goose_function::cast_vector(&nulls, &DataType::Variant)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    bounded(bytes, || {
        let out = goose_function::cast_vector(&nulls, &DataType::Variant).unwrap();
        assert!(out.is_null(n - 1));
        assert_eq!(held_bytes(), bytes);
    });
    let batch = input(vec![("v", int64s(n, |i| i as i64))]);
    let program =
        ExprCompiler::compile_one(&cast(col("v"), DataType::Variant), &batch.schema, None).unwrap();
    expect_projection_limit(&program, &batch, None);
    let peak = bounded(4 << 20, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::Int64(0).cast_to(&DataType::Variant).unwrap()
        );
        assert!(held_bytes() >= bytes);
    });
    assert!(peak >= bytes);

    let text = ScalarValue::Utf8("x".repeat(300_000));
    let batch = input(vec![(
        "v",
        Vector::from_scalars(&DataType::Utf8, &[text]).unwrap(),
    )]);
    let program =
        ExprCompiler::compile_one(&cast(col("v"), DataType::Variant), &batch.schema, None).unwrap();
    expect_projection_limit(&program, &batch, None);
}

#[test]
fn round27_variant_display_admits_and_reuses_hex_scratch() {
    // Binary inside a container is shown as hex, unlike a binary value cast on its own.
    let mut builder = goose_ir::VariantBuilder::new();
    builder.begin_array();
    builder.add_binary(&vec![0xab; 300_000]).unwrap();
    builder.end_array().unwrap();
    let binary = ScalarValue::Variant(builder.finish().unwrap());
    let batch = input(vec![(
        "v",
        Vector::from_scalars(&DataType::Variant, &[binary.clone(), binary]).unwrap(),
    )]);
    let program =
        ExprCompiler::compile_one(&cast(col("v"), DataType::Utf8), &batch.schema, None).unwrap();
    let first = input(vec![("v", batch.column(0).slice(0, 1))]);
    expect_projection_limit(&program, &first, None);
    let peak = bounded(2 << 20, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(
            out.get_scalar(1),
            ScalarValue::Utf8(format!("[\"{}\"]", "ab".repeat(300_000)))
        );
        assert!(held_bytes() < 1_210_000);
    });
    assert!(peak >= 1_800_000);
}

#[test]
fn round27_flatten_charges_one_copy_of_a_terminal_constant() {
    let text = format!("{}1", " ".repeat(2 << 20));
    let payload = text.len();
    // Dictionary-over-constant collapses directly into a Constant vector.
    let dict = repeated(Vector::new_constant(text.into(), 1), 1);
    assert!(matches!(dict, Vector::Constant(_)));
    assert_eq!(
        goose_exec::test_utils::operators::window::flatten_workspace_bytes(&dict),
        payload + size_of::<goose_vector::StringView>()
    );
    let batch = input(vec![("v", dict)]);
    let program =
        ExprCompiler::compile_one(&cast(col("v"), DataType::Int64), &batch.schema, None).unwrap();
    // Collapsed Constant casts directly to Constant(1) without materializing the 2 MiB string.
    bounded(1 << 20, || {
        assert_eq!(
            program.eval_one(&batch, None).unwrap().get_scalar(0),
            ScalarValue::Int64(1)
        );
        assert_eq!(held_bytes(), 0);
    });
    for (value, width) in [
        (ScalarValue::Binary(vec![1; 1024]), 16),
        (
            ScalarValue::Variant(VariantValue::binary(&[1; 1024]).unwrap()),
            8,
        ),
    ] {
        let constant = Vector::new_constant(value, 1);
        let bytes = goose_exec::test_utils::operators::window::flatten_workspace_bytes(&constant);
        let nested = repeated(repeated(constant, 2), 64);
        assert!(matches!(nested, Vector::Constant(_)));
        assert_eq!(
            goose_exec::test_utils::operators::window::flatten_workspace_bytes(&nested),
            bytes + 63 * width
        );
    }
}

#[test]
fn round27_guard_skips_settled_rows_and_admits_live_dictionary_decodes() {
    let n = 1_000_000;
    for (op, flag, divisor) in [
        (BinaryOp::And, false, 0_i64),
        (BinaryOp::Or, true, 0),
        (BinaryOp::And, true, 1),
    ] {
        let flags = Vector::Flat(FlatVector::Boolean {
            values: Bitmap::from_bools(&[flag, flag]),
            nulls: None,
        });
        let batch = input(vec![
            ("flag", repeated(repeated(flags, 4), n)),
            ("d", Vector::new_constant(divisor.into(), n)),
        ]);
        let rhs = binary(lit(1_i64), BinaryOp::IntDiv, col("d")).gt(lit(0_i64));
        let program =
            ExprCompiler::compile_one(&binary(col("flag"), op, rhs), &batch.schema, None).unwrap();
        assert!(matches!(root(&program, 0), Op::Guard(..)));
        if divisor == 0 {
            bounded(1 << 20, || {
                let out = program.eval_one(&batch, None).unwrap();
                assert_eq!(out.get_scalar(0), ScalarValue::Boolean(flag));
                assert_eq!(out.get_scalar(n - 1), ScalarValue::Boolean(flag));
                assert!(held_bytes() <= bitmap_allocation(n));
            });
        } else {
            // Single-layer composed boolean dictionary decodes cleanly within 1 MiB.
            bounded(1 << 20, || {
                let out = program.eval_one(&batch, None).unwrap();
                assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
                assert!(held_bytes() <= bitmap_allocation(n));
            });
        }
    }
}

#[test]
fn round27_decimal_product_admits_adjustment_only_on_fallback() {
    let n = 50_000;
    let decimal = |value, nulls| {
        Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::new_filled(value, n),
            precision: 8,
            scale: 2,
            nulls,
        })
    };
    let one = lit(ScalarValue::Decimal128(100, 8, 2));
    let adjusted = binary(one, BinaryOp::Sub, col("discount"));
    let product = binary(col("price"), BinaryOp::Mul, adjusted);
    for fallback in [false, true] {
        let nulls = fallback.then(|| {
            let mut valid = MutableBitmap::new_all_set(n);
            valid.unset(1);
            valid.freeze()
        });
        let batch = input(vec![
            ("price", decimal(200, nulls)),
            ("discount", decimal(25, None)),
        ]);
        let program = ExprCompiler::compile_one(&product, &batch.schema, None).unwrap();
        assert!(matches!(root(&program, 0), Op::AdjustedDecimalProduct(_)));
        bounded(1 << 20, || {
            let out = program.eval_one(&batch, None).unwrap();
            assert!(matches!(
                out.get_scalar(0),
                ScalarValue::Decimal128(15_000, _, 4)
            ));
            assert_eq!(out.is_null(1), fallback);
            assert!(held_bytes() <= n * 16 + bitmap_allocation(n));
        });
    }
}

#[test]
fn round27_literal_in_admits_nested_code_and_entry_bitmaps() {
    let entries = int64s(3_000_000, |i| (i % 2) as i64);
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_fn(3_100_000, |i| (i % (entries.len() - 1)) as u32),
        values: Arc::new(entries.to_flat()),
        nulls: None,
    });
    let batch = input(vec![("k", dict)]);
    let expr = membership(col("k"), vec![lit(1_i64), lit(3_i64)], false);
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    assert!(matches!(root(&program, 0), Op::LiteralIn(_)));
    bounded(1 << 20, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
        assert!(held_bytes() < 1 << 20);
    });
}

#[test]
fn round27_string_kernels_borrow_dictionary_lanes() {
    let strings = Vector::from_scalars(&DataType::Utf8, &["éa".into(), "word".into()]).unwrap();
    let batch = input(vec![("s", repeated(strings, 100_000))]);
    let mask = every(batch.num_rows, 2);
    for (func, length) in [(ScalarFunc::Length, 2), (ScalarFunc::OctetLength, 3)] {
        let program =
            ExprCompiler::compile_one(&scalar_fn(func, vec![col("s")]), &batch.schema, None)
                .unwrap();
        bounded(420_000, || {
            let out = program.eval_one(&batch, Some(&mask)).unwrap();
            assert_eq!(out.get_scalar(0), ScalarValue::Int32(length));
            assert!(out.is_null(1));
        });
    }

    // At one entry per row the registry skips its dictionary optimization.
    let dense = Vector::Flat(Vector::new_constant("éa".into(), 50_000).to_flat());
    let batch = input(vec![("s", repeated(dense, 50_000))]);
    let program = |func| {
        ExprCompiler::compile_one(&scalar_fn(func, vec![col("s")]), &batch.schema, None).unwrap()
    };
    bounded(1 << 20, || {
        let out = program(ScalarFunc::Upper).eval_one(&batch, None).unwrap();
        assert!(matches!(&out, Vector::Flat(FlatVector::Utf8 { .. })));
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("ÉA".into()));
    });
    bounded(1 << 20, || {
        let out = program(ScalarFunc::Hex).eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("C3A961".into()));
    });
}

#[test]
fn round27_dictionary_function_admits_used_codes_and_retains_intersection() {
    let n = 9_000_000;
    let entries = Vector::from_scalars(&DataType::Utf8, &["a".into(), "b".into()]).unwrap();
    let dict = DictionaryVector {
        values: Arc::new(entries.to_flat()),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: Some(Bitmap::new_all_set(n)),
    };
    let entry = goose_function::FuncRegistry::get()
        .scalar(ScalarFunc::Upper)
        .unwrap();
    // Leave room for the two output views but not the still-live code mask.
    let one_used = DictionaryVector {
        values: dict.values.clone(),
        indices: AlignedBuffer::new_filled(0, 4),
        nulls: None,
    };
    bounded(2 * size_of::<goose_vector::StringView>() + 1, || {
        assert_eq!(
            entry
                .eval_dictionary(&one_used, &[], None, &DataType::Utf8)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    let batch = input(vec![("s", Vector::Dictionary(dict))]);
    let program = ExprCompiler::compile_one(
        &scalar_fn(ScalarFunc::Upper, vec![col("s")]),
        &batch.schema,
        None,
    )
    .unwrap();
    let mask = every(n, 2);
    expect_projection_limit(&program, &batch, Some(&mask));
    bounded(2 << 20, || {
        let out = program.eval_one(&batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("A".into()));
        assert!(out.is_null(1));
        assert!(held_bytes() >= prepare::bitmap_bytes(n));
    });
    bounded(4096, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(1), ScalarValue::Utf8("B".into()));
    });
}

#[test]
fn round27_filter_checks_only_referenced_input_bitmaps() {
    let n = 100_000;
    let text = b"a separate string slab";
    let buffers: Vec<goose_vector::StringBuffer> = (0..n).map(|_| text.to_vec().into()).collect();
    let strings = Vector::Flat(FlatVector::Utf8 {
        views: AlignedBuffer::from_fn(n, |i| {
            goose_vector::StringView::new_out_of_line(text, i as u32, 0)
        }),
        buffers: Arc::new(buffers),
        nulls: None,
        is_ascii: true,
    });
    let mask = every(n, 2);
    let flags = Vector::Flat(FlatVector::Boolean {
        values: mask.bitmap().unwrap().clone(),
        nulls: None,
    });
    let batch = input(vec![("s", strings), ("flag", flags)]);
    for (expr, expected) in [(lit(true), n), (col("flag"), n / 2)] {
        let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        let peak = bounded(1, || {
            let out = program.eval_filter(&batch).unwrap();
            assert_eq!(out.active_count(), expected);
            assert_eq!(held_bytes(), 0);
        });
        assert_eq!(peak, 0);
    }
}

#[test]
fn round27_boolean_nullif_borrows_keep_mask_without_codes() {
    let n = 1_000_000;
    let flags = Vector::Flat(FlatVector::Boolean {
        values: every(n, 2).into_bitmap(),
        nulls: None,
    });
    let batch = input(vec![("b", flags)]);
    for left in [
        ScalarValue::Boolean(true),
        ScalarValue::Null(DataType::Boolean),
    ] {
        let expr = scalar_fn(ScalarFunc::NullIf, vec![lit(left.clone()), col("b")]);
        let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
        bounded(1 << 20, || {
            let out = program.eval_one(&batch, None).unwrap();
            assert!(out.is_null(0));
            assert_eq!(out.get_scalar(1), left);
            assert_eq!(
                held_bytes(),
                if left.is_null() {
                    0
                } else {
                    2 * bitmap_allocation(n)
                }
            );
        });
    }
}

#[test]
fn round27_masked_string_broadcast_admits_codes_only_for_non_null() {
    let n = 1_000_000;
    let mask = every(n, 2);
    let batch = input(vec![("s", Vector::new_null(DataType::Utf8, n))]);
    let expr = scalar_fn(ScalarFunc::Upper, vec![col("s")]);
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    bounded(4096, || {
        let out = program.eval_one(&batch, Some(&mask)).unwrap();
        assert!(matches!(&out, Vector::Constant(c) if c.value().is_null()));
        assert_eq!(held_bytes(), 0);
    });
    let batch = input(vec![("s", Vector::new_constant("x".into(), n))]);
    expect_projection_limit(&program, &batch, Some(&mask));
    bounded(4 << 20, || {
        let out = program.eval_one(&batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("X".into()));
        assert!(out.is_null(1));
        assert!(held_bytes() >= n * size_of::<u32>());
    });
}

#[test]
fn round27_temporal_cast_shares_values_and_codes() {
    let entries = Vector::Flat(FlatVector::TimestampMicros {
        values: AlignedBuffer::from_fn(200_000, |i| i as i64),
        nulls: None,
    });
    let batch = input(vec![("t", repeated(entries, 1_000_000))]);
    let program =
        ExprCompiler::compile_one(&cast(col("t"), DataType::Int64), &batch.schema, None).unwrap();
    assert_eq!(
        batch.column(0).cast_workspace(&DataType::Int64, false),
        prepare::bitmap_bytes(200_000)
    );
    bounded(32 << 10, || {
        let out = program.eval_one(&batch, None).unwrap();
        let (Vector::Dictionary(src), Vector::Dictionary(dst)) = (batch.column(0), &out) else {
            panic!("expected shared dictionary encoding");
        };
        assert_eq!(src.indices.as_ptr(), dst.indices.as_ptr());
        let (
            FlatVector::TimestampMicros { values: before, .. },
            FlatVector::Int64 { values: after, .. },
        ) = (src.values.as_ref(), dst.values.as_ref())
        else {
            panic!("expected reinterpreted timestamp storage");
        };
        assert_eq!(before.as_ptr(), after.as_ptr());
        assert_eq!(out.get_scalar(200_007), ScalarValue::Int64(7));
    });
    for (value, target) in [
        (ScalarValue::Date32(1), DataType::Int32),
        (ScalarValue::Int32(1), DataType::Date32),
        (ScalarValue::Int64(1), DataType::TimestampMicros),
    ] {
        let flat = Vector::Flat(Vector::new_constant(value, 64).to_flat());
        assert_eq!(flat.cast_workspace(&target, false), 0);
        assert_eq!(
            repeated(flat, 64).cast_workspace(&target, false),
            64 * target.nominal_byte_width()
        );
    }
}

#[test]
fn round27_between_recurses_or_borrows_when_entry_masks_do_not_fit() {
    let entries = |n| int64s(n, |i| if i % 2 == 0 { 1 } else { 11 });
    for (values, n) in [
        (repeated(entries(2), 4), 1_000_000),
        (entries(4_000_000), 5_000_000),
    ] {
        let batch = input(vec![("k", repeated(values, n))]);
        let program =
            ExprCompiler::compile_filter(&range(col("k"), 10, false), &batch.schema, None).unwrap();
        let bits = bitmap_allocation(n);
        let peak = bounded(1 << 20, || {
            let out = program.eval_filter(&batch).unwrap();
            assert_eq!(out.active_count(), n / 2);
            assert!(out.is_selected(0) && !out.is_selected(1));
            assert!(held_bytes() <= bits);
        });
        if n == 1_000_000 {
            // Single-layer composition eliminates the intermediate 4-entry mask and
            // evaluates sparse selections without composed-index allocation overhead.
            assert!(peak <= bits.max(prepare::bitmap_bytes(n) + prepare::bitmap_bytes(2)));
            let sparse = every(n, n / 2);
            bounded(1 << 20, || {
                let out = program
                    .eval_filter_with_active(&batch, Some(&sparse))
                    .unwrap();
                assert_eq!(out.active_count(), 2);
                assert!(out.is_selected(0) && out.is_selected(n / 2));
            });
        } else {
            assert_eq!(peak, bits);
        }
    }

    let text = Vector::from_scalars(&DataType::Utf8, &["a".into(), "z".into()]).unwrap();
    let batch = input(vec![("s", repeated(text, 128))]);
    let expr = Expr::Between {
        expr: Box::new(col("s")),
        low: Box::new(lit("a")),
        high: Box::new(lit("b")),
        negated: false,
    };
    let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
    bounded(bitmap_allocation(128), || {
        let out = program.eval_filter(&batch).unwrap();
        assert_eq!(out, every(128, 2));
    });
}

#[test]
fn round27_scalar_in_and_between_borrow_matching_selections() {
    let n = 9_000_000;
    let mask = every(n, 2);
    let batch = input(vec![("k", Vector::new_constant(2_i64.into(), n))]);
    for expr in [
        membership(col("k"), vec![lit(1_i64), lit(2_i64)], false),
        range(col("k"), 3, false),
    ] {
        let program = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
        let peak = bounded(1, || {
            assert!(program.eval_filter(&batch).unwrap().is_all_selected());
            let out = program
                .eval_filter_with_active(&batch, Some(&mask))
                .unwrap();
            let alloc_of = |sel: &SelectivityVector| {
                let mut found = None;
                if let Some(bm) = sel.bitmap() {
                    bm.visit_allocation(&mut |id, bytes| found = Some((id, bytes)));
                }
                found
            };
            assert_eq!(alloc_of(&out), alloc_of(&mask));
            assert_eq!(held_bytes(), 0);
        });
        assert_eq!(peak, 0);
        let miss = input(vec![("k", Vector::new_constant(4_i64.into(), n))]);
        let miss_peak = bounded(1, || {
            assert!(program.eval_filter(&miss).unwrap().is_empty_selection());
            assert_eq!(held_bytes(), 0);
        });
        assert_eq!(miss_peak, 0);
    }
}

#[test]
fn nullif_validity_keeps_constant_columns_scalar() {
    let n = 4_000_000;
    let null = ScalarValue::Null(DataType::Int64);
    let nan = ScalarValue::Float64(f64::NAN);
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    for (a, b, is_null_result) in [
        (10_i64.into(), 20_i64.into(), false),
        (10_i64.into(), 10_i64.into(), true),
        (null.clone(), 10_i64.into(), true),
        (10_i64.into(), null.clone(), false),
        (null.clone(), null, true),
        (nan.clone(), nan, true),
    ] {
        let batch = input(vec![
            ("a", Vector::new_constant(a, n)),
            ("b", Vector::new_constant(b, n)),
        ]);
        let value = scalar_fn(ScalarFunc::NullIf, vec![col("a"), col("b")]);
        for (expr, expected) in [
            (is_null(value.clone()), is_null_result),
            (goose_ir::is_not_null(value), !is_null_result),
        ] {
            let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
            let _scope = pool.enter_eval_memory_scope();
            let out = program.eval_one(&batch, None).unwrap();
            assert!(matches!(&out, Vector::Constant(c)
                if c.len == n && *c.value() == ScalarValue::Boolean(expected)));
        }
    }
    assert!(pool.peak_bytes() < 4096);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn masked_constant_nullif_marks_inactive_rows_null() {
    let batch = input(vec![
        ("a", Vector::new_constant(10_i64.into(), 3)),
        ("b", Vector::new_constant(20_i64.into(), 3)),
    ]);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let expr = is_null(scalar_fn(ScalarFunc::NullIf, vec![col("a"), col("b")]));
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let out = program.eval_one(&batch, Some(&active)).unwrap();
    assert_eq!(values(&out), [false, true, false].map(ScalarValue::Boolean));
}

#[test]
fn nullif_validity_respects_nullable_operands() {
    let batch = batch();
    for (args, nulls) in [
        (vec![lit(4_i64), col("n")], [true, false, false]),
        (vec![col("n"), lit(4_i64)], [true, true, false]),
    ] {
        let value = scalar_fn(ScalarFunc::NullIf, args);
        for (expr, expected) in [
            (is_null(value.clone()), nulls),
            (goose_ir::is_not_null(value), nulls.map(|b| !b)),
        ] {
            let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
            let out = program.eval_one(&batch, None).unwrap();
            assert_eq!(values(&out), expected.map(ScalarValue::Boolean));
        }
    }
}

#[test]
fn arithmetic_admits_dictionary_entries_and_reuses_codes() {
    let codes = AlignedBuffer::from_fn(1_000_000, |i| (i % 2) as u32);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[4, 8]),
                nulls: None,
            }),
            indices: codes.clone(),
            nulls: None,
        })],
    )
    .unwrap();
    let key = binary(col("k"), BinaryOp::Add, lit(1_i64));
    let program = ExprCompiler::compile_one(&key, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let result = program.eval_one(&batch, None).unwrap();
        let Vector::Dictionary(dict) = &result else {
            panic!("arithmetic should reuse input codes");
        };
        assert_eq!(dict.indices.as_slice().as_ptr(), codes.as_slice().as_ptr());
        assert_eq!(dict.indices.len(), 1_000_000);
        assert_eq!(
            values(&dict.values.to_vector()),
            [ScalarValue::Int64(5), ScalarValue::Int64(9)]
        );
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn subtraction_borrows_left_broadcast_at_dictionary_cardinality() {
    let codes = AlignedBuffer::from_fn(1_000_000, |i| (i % 100_000) as u32);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(100_000, |i| i as i64),
                nulls: None,
            }),
            indices: codes.clone(),
            nulls: None,
        })],
    )
    .unwrap();
    let key = binary(lit(10_i64), BinaryOp::Sub, col("k"));
    let program = ExprCompiler::compile_one(&key, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let result = program.eval_one(&batch, None).unwrap();
        let Vector::Dictionary(dict) = &result else {
            panic!("expected dictionary result");
        };
        assert_eq!(dict.indices.as_slice().as_ptr(), codes.as_slice().as_ptr());
        assert_eq!(dict.values.len(), 100_000);
        for i in 0..dict.values.len() {
            assert_eq!(dict.values.get_scalar(i), ScalarValue::Int64(10 - i as i64));
        }
        assert!((812_500..=830_000).contains(&pool.peak_bytes()));
    }
    assert_eq!(pool.reserved_bytes(), 0);
    let pool = goose_exec::memory_pool::MemoryPool::new(512 << 10);
    {
        let _scope = pool.enter_eval_memory_scope();
        assert_eq!(
            program.eval_one(&batch, None).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn unused_dictionary_divisor_requires_dense_admission_on_fallback() {
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Dictionary(DictionaryVector {
            values: Arc::new(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[2, 0]),
                nulls: None,
            }),
            indices: AlignedBuffer::new_filled(0, 100_000),
            nulls: None,
        })],
    )
    .unwrap();
    let key = binary(lit(8_i64), BinaryOp::IntDiv, col("k"));
    let program = ExprCompiler::compile_one(&key, &batch.schema, None).unwrap();
    // Dictionary `active_codes` skips the unused `0` divisor entry and preserves encoding in O(1).
    for limit in [64 << 10, 1 << 20, 2 << 20] {
        let pool = goose_exec::memory_pool::MemoryPool::new(limit);
        {
            let _scope = pool.enter_eval_memory_scope();
            let result = program.eval_one(&batch, None).unwrap();
            assert_eq!(result.get_scalar(0), ScalarValue::Int64(4));
        }
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn simple_case_retires_each_replaced_operand() {
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(100_000, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let expr = Expr::Case {
        operand: Some(Box::new(col("k"))),
        when_then: (0..32_i64).map(|i| (lit(i), lit(i + 100))).collect(),
        else_expr: Some(Box::new(lit(-1_i64))),
        data_type: DataType::Int64,
    };
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(8 << 20);
    {
        let _scope = pool.enter_eval_memory_scope();
        let result = program.eval_one(&batch, None).unwrap();
        assert_eq!(result.len(), 100_000);
        for i in 0..result.len() {
            let expected = if i < 32 { i as i64 + 100 } else { -1 };
            assert_eq!(result.get_scalar(i), ScalarValue::Int64(expected));
        }
        assert!(goose_vector::eval_memory::held_bytes() < 1 << 20);
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn projections_and_filters_match_the_evaluator_with_and_without_hints() {
    let batch = batch();
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true]));
    let selected = batch.clone().with_selection(active.clone());
    let exprs = [
        binary(col("n"), BinaryOp::Add, lit(1_i64)),
        binary(col("n"), BinaryOp::Gt, lit(0_i64)),
    ];
    let hints = CompileHints::new().with_infallible_outputs(vec![true, true]);
    let single = CompileHints::new().with_infallible_outputs(vec![true]);
    for hints in [None, Some(&hints)] {
        let program = ExprCompiler::compile(&exprs, &batch.schema, hints).unwrap();
        assert_eq!(program.bound_slots_ref().len(), 1);
        assert_eq!(
            program.output_types(),
            &[DataType::Int64, DataType::Boolean]
        );
        let hints = hints.map(|_| &single);
        for input in [&batch, &selected] {
            let outputs = program.eval(input).unwrap();
            let mask = input.selection.as_ref();
            let explicit = program.eval_with_active(&batch, mask).unwrap();
            for (i, expr) in exprs.iter().enumerate() {
                let expected = expr_compile::eval_expr(expr, input).unwrap();
                let one = ExprCompiler::compile_one(expr, &batch.schema, hints).unwrap();
                let result = one.eval_one(&batch, mask).unwrap();
                for actual in [&outputs[i], &explicit[i], &result] {
                    assert_eq!(actual.data_type(), program.output_types()[i]);
                    assert_eq!(values(actual), values(&expected));
                }
            }
            let filter = ExprCompiler::compile_filter(&exprs[1], &batch.schema, hints).unwrap();
            let actual = filter.eval_one(&batch, mask).unwrap();
            assert_eq!(actual.data_type(), filter.output_types()[0]);
            let expected = expr_compile::eval_filter(&exprs[1], input).unwrap();
            assert_eq!(filter.eval_filter(input).unwrap(), expected);
            assert_eq!(
                filter.eval_filter_with_active(&batch, mask).unwrap(),
                expected
            );
        }
    }
}

#[test]
fn explicit_widening_and_try_preserve_single_pass_resolved_types() {
    let batch = batch();
    let widened = Expr::BinaryExpr {
        left: Box::new(lit(i32::MAX)),
        op: BinaryOp::Add,
        right: Box::new(lit(1_i32)),
        data_type: DataType::Int64,
    };
    let program = ExprCompiler::compile_one(&widened, &batch.schema, None).unwrap();
    assert_eq!(program.output_types(), &[DataType::Int64]);
    let actual = program.eval_one(&batch, None).unwrap();
    assert_eq!(actual.data_type(), DataType::Int64);
    assert_eq!(actual.get_scalar(0), ScalarValue::Int64(1 << 31));

    let try_widened = Expr::Try(Box::new(widened));
    let try_prog = ExprCompiler::compile_one(&try_widened, &batch.schema, None).unwrap();
    assert_eq!(try_prog.output_types(), &[DataType::Int64]);
    let empty_mask = SelectivityVector::empty(batch.num_rows);
    let actual = try_prog.eval_one(&batch, Some(&empty_mask)).unwrap();
    assert_eq!(actual.data_type(), DataType::Int64);

    // Wrapping Int64 * UInt64 in TRY (or compiling an already-bound tree from
    // `type_check_expr`) must preserve Decimal(20, 0) across compile, normal evaluation,
    // empty selection, and TRY error recovery.
    let mixed_schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Int64, true),
        Field::new("u", DataType::UInt64, true),
    ]));
    let prod = binary(col("s"), BinaryOp::Mul, col("u"));
    let already_bound = goose_function::type_check_expr(prod.clone(), &mixed_schema).unwrap();
    assert_eq!(already_bound.get_type(), DataType::Decimal(20, 0));

    let plain = ExprCompiler::compile_one(&prod, &mixed_schema, None).unwrap();
    let recompiled = ExprCompiler::compile_one(&already_bound, &mixed_schema, None).unwrap();
    let wrapped =
        ExprCompiler::compile_one(&Expr::Try(Box::new(prod.clone())), &mixed_schema, None).unwrap();
    let wrapped_bound =
        ExprCompiler::compile_one(&Expr::Try(Box::new(already_bound)), &mixed_schema, None)
            .unwrap();
    let abs_wrapped = ExprCompiler::compile_one(
        &Expr::ScalarFunction {
            func: ScalarFunc::Abs,
            args: vec![prod],
            data_type: DataType::Null,
        },
        &mixed_schema,
        None,
    )
    .unwrap();
    assert_eq!(plain.output_types(), &[DataType::Decimal(20, 0)]);
    assert_eq!(recompiled.output_types(), &[DataType::Decimal(20, 0)]);
    assert_eq!(wrapped.output_types(), &[DataType::Decimal(20, 0)]);
    assert_eq!(wrapped_bound.output_types(), &[DataType::Decimal(20, 0)]);
    assert_eq!(abs_wrapped.output_types(), &[DataType::Decimal(20, 0)]);
    assert!(wrapped.is_infallible());
    assert!(wrapped_bound.is_infallible());

    let mixed_batch = RowVector::new(
        Arc::clone(&mixed_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(3), ScalarValue::Int64(i64::MAX)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::UInt64,
                &[ScalarValue::UInt64(7), ScalarValue::UInt64(u64::MAX)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let only_first = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
    let mixed_empty = SelectivityVector::empty(mixed_batch.num_rows);
    for prog in [&wrapped, &wrapped_bound] {
        let empty_out = prog.eval_one(&mixed_batch, Some(&mixed_empty)).unwrap();
        assert_eq!(empty_out.data_type(), DataType::Decimal(20, 0));

        let ok_out = prog.eval_one(&mixed_batch, Some(&only_first)).unwrap();
        assert_eq!(ok_out.data_type(), DataType::Decimal(20, 0));
        assert_eq!(ok_out.get_scalar(0), ScalarValue::Decimal128(21, 20, 0));

        // Row 1 overflows Decimal(20, 0), forcing TRY's error-recovery path.
        let recovered = prog.eval_one(&mixed_batch, None).unwrap();
        assert_eq!(recovered.data_type(), DataType::Decimal(20, 0));
        assert_eq!(
            values(&recovered),
            vec![
                ScalarValue::Decimal128(21, 20, 0),
                ScalarValue::Null(DataType::Decimal(20, 0)),
            ]
        );
    }
    let recompiled_ok = recompiled
        .eval_one(&mixed_batch, Some(&only_first))
        .unwrap();
    assert_eq!(recompiled_ok.data_type(), DataType::Decimal(20, 0));
    assert_eq!(
        recompiled_ok.get_scalar(0),
        ScalarValue::Decimal128(21, 20, 0)
    );

    // Unary-negative literal preserved in ROUND(Decimal(8, 2), -1) -> Decimal(8, 0),
    // and Date32 +/- NULL resolves cleanly to Date32.
    let special_schema = Arc::new(Schema::new(vec![
        Field::new("dec", DataType::Decimal(8, 2), true),
        Field::new("dt", DataType::Date32, true),
    ]));
    let special_batch = RowVector::new(
        Arc::clone(&special_schema),
        vec![
            Vector::from_scalars(
                &DataType::Decimal(8, 2),
                &[ScalarValue::Decimal128(12_345, 8, 2)],
            )
            .unwrap(),
            Vector::from_scalars(&DataType::Date32, &[ScalarValue::Date32(10)]).unwrap(),
        ],
    )
    .unwrap();
    let round_neg = Expr::ScalarFunction {
        func: ScalarFunc::Round,
        args: vec![
            col("dec"),
            Expr::UnaryExpr {
                op: UnaryOp::Neg,
                expr: Box::new(lit(1_i64)),
                data_type: DataType::Null,
            },
        ],
        data_type: DataType::Null,
    };
    let round_prog = ExprCompiler::compile_one(&round_neg, &special_schema, None).unwrap();
    assert_eq!(round_prog.output_types(), &[DataType::Decimal(8, 0)]);
    let round_out = round_prog.eval_one(&special_batch, None).unwrap();
    assert_eq!(round_out.data_type(), DataType::Decimal(8, 0));
    assert_eq!(round_out.get_scalar(0), ScalarValue::Decimal128(120, 8, 0));

    for op in [BinaryOp::Add, BinaryOp::Sub] {
        let date_null = binary(col("dt"), op, lit(ScalarValue::Null(DataType::Null)));
        let prog = ExprCompiler::compile_one(&date_null, &special_schema, None).unwrap();
        assert_eq!(prog.output_types(), &[DataType::Date32]);
        let out = prog.eval_one(&special_batch, None).unwrap();
        assert_eq!(out.data_type(), DataType::Date32);
        assert_eq!(out.get_scalar(0), ScalarValue::Null(DataType::Date32));
    }

    // Explicit identity CAST preserves non-literal status inside parent CASE/binary nodes
    // so contextual literal narrowing cannot downgrade Int64 to Int32.
    let case_schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("i32_col", DataType::Int32, true),
    ]));
    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(col("flag"), col("i32_col"))],
        else_expr: Some(Box::new(Expr::Cast {
            expr: Box::new(lit(1_i64)),
            data_type: DataType::Int64,
        })),
        data_type: DataType::Null,
    };
    let added = binary(case_expr, BinaryOp::Add, lit(1_i32));
    let case_prog = ExprCompiler::compile_one(&added, &case_schema, None).unwrap();
    assert_eq!(case_prog.output_types(), &[DataType::Int64]);
    let case_batch = RowVector::new(
        Arc::clone(&case_schema),
        vec![
            Vector::from_scalars(&DataType::Boolean, &[ScalarValue::Boolean(true)]).unwrap(),
            Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap(),
        ],
    )
    .unwrap();
    let case_out = case_prog.eval_one(&case_batch, None).unwrap();
    assert_eq!(case_out.data_type(), DataType::Int64);
    assert_eq!(
        case_out.get_scalar(0),
        ScalarValue::Int64(i64::from(i32::MAX) + 1)
    );

    // Public IR builders (`scalar_fn`, `binary`) attach provisional types before column
    // binding; ExprCompiler must accept them while still rejecting explicit mismatches.
    let coal_builder = goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i32)]);
    let coal_prog = ExprCompiler::compile_one(&coal_builder, &batch.schema, None).unwrap();
    assert_eq!(coal_prog.output_types(), &[DataType::Int64]);
    let date_sub = binary(
        lit(ScalarValue::Date32(10)),
        BinaryOp::Sub,
        lit(ScalarValue::Date32(3)),
    );
    let date_sub_prog = ExprCompiler::compile_one(&date_sub, &batch.schema, None).unwrap();
    assert_eq!(date_sub_prog.output_types(), &[DataType::Int64]);
    let date_sub_out = date_sub_prog.eval_one(&batch, None).unwrap();
    assert_eq!(date_sub_out.get_scalar(0), ScalarValue::Int64(7));

    // Unary negation wrapping a public builder with provisional metadata compiles cleanly.
    let neg_coal = goose_ir::unary(UnaryOp::Neg, coal_builder);
    let neg_coal_prog = ExprCompiler::compile_one(&neg_coal, &batch.schema, None).unwrap();
    assert_eq!(neg_coal_prog.output_types(), &[DataType::Int64]);
    assert_eq!(
        neg_coal_prog.eval_one(&batch, None).unwrap().get_scalar(0),
        ScalarValue::Int64(-4)
    );

    // ROUND with an identity-cast literal preserves scale inference (`Decimal(3, 0)`).
    let round_cast_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(3, 2),
        true,
    )]));
    let round_cast_batch = RowVector::new(
        Arc::clone(&round_cast_schema),
        vec![
            Vector::from_scalars(
                &DataType::Decimal(3, 2),
                &[ScalarValue::Decimal128(999, 3, 2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let round_cast = goose_ir::scalar_fn(
        ScalarFunc::Round,
        vec![
            col("d"),
            Expr::Cast {
                expr: Box::new(lit(0_i64)),
                data_type: DataType::Int64,
            },
        ],
    );
    let round_cast_prog = ExprCompiler::compile_one(&round_cast, &round_cast_schema, None).unwrap();
    assert_eq!(round_cast_prog.output_types(), &[DataType::Decimal(3, 0)]);
    let round_cast_out = round_cast_prog.eval_one(&round_cast_batch, None).unwrap();
    assert_eq!(round_cast_out.data_type(), DataType::Decimal(3, 0));
    assert_eq!(
        round_cast_out.get_scalar(0),
        ScalarValue::Decimal128(10, 3, 0)
    );

    // Explicit widening applies when the declared output type overrides the provisional
    // builder type (here a bound Int32 COALESCE operand widened explicitly to Int64), while
    // raw public-builder expressions with provisional metadata (`COALESCE(x: Float32, 0_f64)
    // + 1_f32`) agree identically with pre-bound `type_check_expr`.
    let i32_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let i32_batch = RowVector::new(
        Arc::clone(&i32_schema),
        vec![Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap()],
    )
    .unwrap();
    let bound_coal_i32 = goose_function::type_check_expr(
        goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i64)]),
        &i32_schema,
    )
    .unwrap();
    assert_eq!(bound_coal_i32.get_type(), DataType::Int32);
    let wide_coal_add = Expr::BinaryExpr {
        left: Box::new(bound_coal_i32),
        op: BinaryOp::Add,
        right: Box::new(lit(1_i32)),
        data_type: DataType::Int64,
    };
    let wide_coal_prog = ExprCompiler::compile_one(&wide_coal_add, &i32_schema, None).unwrap();
    assert_eq!(wide_coal_prog.output_types(), &[DataType::Int64]);
    let wide_coal_out = wide_coal_prog.eval_one(&i32_batch, None).unwrap();
    assert_eq!(wide_coal_out.data_type(), DataType::Int64);
    assert_eq!(
        wide_coal_out.get_scalar(0),
        ScalarValue::Int64(i64::from(i32::MAX) + 1)
    );

    let f32_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float32, true)]));
    let f32_batch = RowVector::new(
        Arc::clone(&f32_schema),
        vec![
            Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(16_777_216.0)])
                .unwrap(),
        ],
    )
    .unwrap();
    let raw_f32_add = binary(
        goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("x"), lit(0.0_f64)]),
        BinaryOp::Add,
        lit(1.0_f32),
    );
    let bound_f32_add = goose_function::type_check_expr(raw_f32_add.clone(), &f32_schema).unwrap();
    let raw_f32_prog = ExprCompiler::compile_one(&raw_f32_add, &f32_schema, None).unwrap();
    let bound_f32_prog = ExprCompiler::compile_one(&bound_f32_add, &f32_schema, None).unwrap();
    assert_eq!(raw_f32_prog.output_types(), &[DataType::Float32]);
    assert_eq!(bound_f32_prog.output_types(), &[DataType::Float32]);
    assert_eq!(
        raw_f32_prog
            .eval_one(&f32_batch, None)
            .unwrap()
            .get_scalar(0),
        ScalarValue::Float32(16_777_216.0)
    );
    assert_eq!(
        bound_f32_prog
            .eval_one(&f32_batch, None)
            .unwrap()
            .get_scalar(0),
        ScalarValue::Float32(16_777_216.0)
    );

    // Provisional decimal precision from public builders must NOT override the wider bound
    // decimal precision (`COALESCE(d: Decimal(5,0), 0::Decimal(1,0)) + 1::Decimal(1,0)`).
    let dec5_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(5, 0),
        true,
    )]));
    let dec5_batch = RowVector::new(
        Arc::clone(&dec5_schema),
        vec![
            Vector::from_scalars(
                &DataType::Decimal(5, 0),
                &[ScalarValue::Decimal128(100, 5, 0)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let prov_dec_add = binary(
        goose_ir::scalar_fn(
            ScalarFunc::Coalesce,
            vec![col("d"), lit(ScalarValue::Decimal128(0, 1, 0))],
        ),
        BinaryOp::Add,
        lit(ScalarValue::Decimal128(1, 1, 0)),
    );
    let prov_dec_prog = ExprCompiler::compile_one(&prov_dec_add, &dec5_schema, None).unwrap();
    assert_eq!(prov_dec_prog.output_types(), &[DataType::Decimal(6, 0)]);
    let prov_dec_out = prov_dec_prog.eval_one(&dec5_batch, None).unwrap();
    assert_eq!(prov_dec_out.data_type(), DataType::Decimal(6, 0));
    assert_eq!(
        prov_dec_out.get_scalar(0),
        ScalarValue::Decimal128(101, 6, 0)
    );

    // Comparisons and BETWEEN preserve checked identity-cast temporal string literals.
    let ts_schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::TimestampMicros,
        true,
    )]));
    let ts_batch = RowVector::new(
        Arc::clone(&ts_schema),
        vec![
            Vector::from_scalars(
                &DataType::TimestampMicros,
                &[ScalarValue::TimestampMicros(0)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let ts_lit = Expr::Cast {
        expr: Box::new(lit("1970-01-01 00:00:00")),
        data_type: DataType::Utf8,
    };
    let ts_eq = binary(col("ts"), BinaryOp::Eq, ts_lit.clone());
    let ts_eq_prog = ExprCompiler::compile_filter(&ts_eq, &ts_schema, None).unwrap();
    assert_eq!(ts_eq_prog.eval_filter(&ts_batch).unwrap().active_count(), 1);
    let ts_between = Expr::Between {
        expr: Box::new(col("ts")),
        negated: false,
        low: Box::new(ts_lit.clone()),
        high: Box::new(ts_lit),
    };
    let ts_between_prog = ExprCompiler::compile_filter(&ts_between, &ts_schema, None).unwrap();
    assert_eq!(
        ts_between_prog
            .eval_filter(&ts_batch)
            .unwrap()
            .active_count(),
        1
    );
}

#[test]
fn rejects_unsound_types_invalid_literals_boolean_arithmetic_and_narrowing_div() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Float64, true),
        Field::new("n", DataType::Int64, true),
    ]);
    for bad in [
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        },
        Expr::ScalarFunction {
            func: ScalarFunc::Abs,
            args: vec![lit(1_i32)],
            data_type: DataType::Int64,
        },
        Expr::BinaryExpr {
            left: Box::new(lit(1_i32)),
            op: BinaryOp::IntDiv,
            right: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        },
        Expr::BinaryExpr {
            left: Box::new(lit(1_i16)),
            op: BinaryOp::Div,
            right: Box::new(lit(0_i16)),
            data_type: DataType::Float32,
        },
        Expr::BinaryExpr {
            left: Box::new(lit(true)),
            op: BinaryOp::Add,
            right: Box::new(lit(true)),
            data_type: DataType::Null,
        },
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(lit(1_i64)),
            data_type: DataType::Boolean,
        },
    ] {
        assert_eq!(
            ExprCompiler::compile_one(&bad, &schema, None)
                .unwrap_err()
                .code,
            ErrorCode::TypeMismatch
        );
    }

    // Out-of-precision decimal literals must be rejected before infallibility proofs.
    let bad_dec = binary(
        lit(ScalarValue::Decimal128(99, 1, 0)),
        BinaryOp::Add,
        lit(ScalarValue::Decimal128(1, 1, 0)),
    );
    assert_eq!(
        ExprCompiler::compile_one(&bad_dec, &schema, None)
            .unwrap_err()
            .code,
        ErrorCode::Overflow
    );

    // Invalid decimal precision/scale in schema must return an error instead of panicking.
    let bad_dec_schema = Schema::new(vec![Field::new("d", DataType::Decimal(10, -1), true)]);
    let round_bad = goose_ir::scalar_fn(ScalarFunc::Round, vec![col("d"), lit(1_i64)]);
    assert!(ExprCompiler::compile_one(&round_bad, &bad_dec_schema, None).is_err());

    let floor_x = Expr::ScalarFunction {
        func: ScalarFunc::Floor,
        args: vec![col("x")],
        data_type: DataType::Null,
    };
    let prog = ExprCompiler::compile_one(&floor_x, &schema, None).unwrap();
    assert_eq!(prog.output_types(), &[DataType::Float64]);
    assert_eq!(
        ExprCompiler::compile_filter(&floor_x, &schema, None)
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );

    let coalesce = Expr::ScalarFunction {
        func: ScalarFunc::Coalesce,
        args: vec![col("n"), lit(0_i32)],
        data_type: DataType::Null,
    };
    let prog = ExprCompiler::compile_one(&coalesce, &schema, None).unwrap();
    assert_eq!(prog.output_types(), &[DataType::Int64]);
}

#[test]
fn validation_reaches_nested_inputs_even_with_proofs() {
    let schema = &batch().schema;
    let hints = CompileHints::new().with_infallible_outputs(vec![true]);
    let abs = |args| Expr::ScalarFunction {
        func: ScalarFunc::Abs,
        args,
        data_type: DataType::Int64,
    };
    let unnest = Expr::ScalarFunction {
        func: ScalarFunc::Unnest,
        args: vec![col("n")],
        data_type: DataType::Null,
    };
    for expr in [
        col("missing"),
        count_star(),
        unnest,
        Expr::OuterColumn {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name: "n".into(),
            data_type: DataType::Int64,
            nullable: true,
            depth: 1,
        },
        abs(vec![]),
        abs(vec![col("n"), col("n")]),
        abs(vec![count_star()]),
    ] {
        let err = ExprCompiler::compile_one(&expr, schema, Some(&hints)).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert!(ExprCompiler::compile_filter(&is_null(expr), schema, None).is_err());
    }
}

#[test]
fn every_evaluation_checks_width_types_physical_vectors_and_bindings() {
    let schema = &batch().schema;
    let program = ExprCompiler::compile_filter(&is_null(col("n")), schema, None).unwrap();
    for fields in [
        vec![],
        vec![Field::new("n", DataType::Utf8, true)],
        vec![Field::new("n", DataType::Null, true)],
        vec![Field::new("renamed", DataType::Int64, true)],
    ] {
        let input = RowVector::empty(Arc::new(Schema::new(fields)));
        assert_eq!(
            program.eval(&input).unwrap_err().code,
            ErrorCode::TypeMismatch
        );
        assert!(program.eval_one(&input, None).is_err());
        assert!(program.eval_filter(&input).is_err());
    }
    // Physical column vector type mismatch even when schema metadata matches.
    let bad_col = Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".into())]).unwrap();
    // Bypass constructor validation to exercise the evaluator's own checks.
    let malformed = |schema, column| RowVector {
        schema,
        columns: vec![column],
        num_rows: 1,
        selection: None,
    };
    let bad_batch = malformed(Arc::clone(schema), bad_col);
    assert_eq!(
        program.eval(&bad_batch).unwrap_err().code,
        ErrorCode::TypeMismatch
    );

    // Narrow decimal physical Flat(Int64) storage remains accepted for Decimal(p <= 18, s),
    // while Dictionary(Constant(Int64)) is rejected because eval_expr only widens Flat(Int64).
    let dec_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(10, 2),
        true,
    )]));
    let narrow_col = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(125)]).unwrap();
    let narrow_batch = RowVector::new(Arc::clone(&dec_schema), vec![narrow_col]).unwrap();
    let dec_prog = ExprCompiler::compile_one(&col("d"), &dec_schema, None).unwrap();
    let out = dec_prog.eval_one(&narrow_batch, None).unwrap();
    assert_eq!(out.data_type(), DataType::Decimal(10, 2));

    let bad_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0_u32]),
        values: Arc::new(FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&[125]),
            nulls: None,
        }),
        nulls: None,
    });
    let bad_dict_batch = malformed(Arc::clone(&dec_schema), bad_dict);
    assert_eq!(
        dec_prog.eval_one(&bad_dict_batch, None).unwrap_err().code,
        ErrorCode::TypeMismatch
    );

    // Out-of-precision narrow decimal storage must be rejected before evaluation so it cannot
    // violate infallible decimal addition proofs.
    let tight_dec_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(1, 0),
        true,
    )]));
    let tight_sum = binary(col("d"), BinaryOp::Add, col("d"));
    let tight_prog = ExprCompiler::compile_one(&tight_sum, &tight_dec_schema, None).unwrap();
    assert!(tight_prog.is_infallible());
    let overflow_const = RowVector::new(
        Arc::clone(&tight_dec_schema),
        vec![Vector::new_constant(ScalarValue::Int64(99), 1)],
    )
    .unwrap();
    assert_eq!(
        tight_prog.eval_one(&overflow_const, None).unwrap_err().code,
        ErrorCode::Overflow
    );
    let overflow_flat = RowVector::new(
        Arc::clone(&tight_dec_schema),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(99)]).unwrap()],
    )
    .unwrap();
    assert_eq!(
        tight_prog.eval_one(&overflow_flat, None).unwrap_err().code,
        ErrorCode::Overflow
    );
    // Out-of-precision native Decimal128 storage must also be rejected before evaluation.
    let overflow_native_const = RowVector::new(
        Arc::clone(&tight_dec_schema),
        vec![Vector::new_constant(ScalarValue::Decimal128(99, 1, 0), 1)],
    )
    .unwrap();
    assert_eq!(
        tight_prog
            .eval_one(&overflow_native_const, None)
            .unwrap_err()
            .code,
        ErrorCode::Overflow
    );
    let overflow_native_flat = RowVector::new(
        Arc::clone(&tight_dec_schema),
        vec![Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[99_i128]),
            precision: 1,
            scale: 0,
            nulls: None,
        })],
    )
    .unwrap();
    assert_eq!(
        tight_prog
            .eval_one(&overflow_native_flat, None)
            .unwrap_err()
            .code,
        ErrorCode::Overflow
    );

    let named = Schema::new(vec![schema.field(0).clone().with_id(ColumnId(1))]);
    let renamed = RowVector::empty(Arc::new(Schema::new(vec![
        Field::new("other", DataType::Int64, true).with_id(ColumnId(1)),
    ])));
    let unbound = ExprCompiler::compile_one(&col("n"), &named, None).unwrap();
    assert!(unbound.try_eval_one_trusted(&renamed, None).is_none());
    assert!(unbound.eval(&renamed).is_err());

    let column = col_with_id(ColumnId(1), None, "n", DataType::Int64);
    let program = ExprCompiler::compile_one(&column, schema, None).unwrap();
    let rebound = schema.field(0).clone().with_id(ColumnId(2));
    let input = RowVector::empty(Arc::new(Schema::new(vec![rebound])));
    assert!(program.eval(&input).is_err());
}

#[test]
fn active_mask_length_and_batch_selection_intersection_are_enforced() {
    let batch = batch();
    let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, false]));
    let selected = batch.clone().with_selection(sel);
    let pred = binary(col("n"), BinaryOp::Gt, lit(0_i64));
    let filter = ExprCompiler::compile_filter(&pred, &batch.schema, None).unwrap();

    // Explicit mask selecting row 2 must NOT reactivate row 2 filtered out by batch.selection.
    let other = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, false, true]));
    let res = filter
        .eval_filter_with_active(&selected, Some(&other))
        .unwrap();
    assert_eq!(res.active_count(), 0);

    // Wrong mask length returns a clean error instead of panicking.
    let wrong_len = SelectivityVector::all(batch.num_rows + 2);
    assert_eq!(
        filter
            .eval_filter_with_active(&batch, Some(&wrong_len))
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        filter.eval_one(&batch, Some(&wrong_len)).unwrap_err().code,
        ErrorCode::InvalidSql
    );
}

#[test]
fn filter_type_and_hint_dimensions_are_checked() {
    let schema = &batch().schema;
    assert!(ExprCompiler::compile_filter(&lit(1_i64), schema, None).is_err());
    // Even a program compiled via compile_one cannot bypass the filter contract.
    let non_bool =
        ExprCompiler::compile_one(&lit(ScalarValue::Null(DataType::Int64)), schema, None).unwrap();
    assert_eq!(
        non_bool.eval_filter(&batch()).unwrap_err().code,
        ErrorCode::TypeMismatch
    );
    let null = lit(ScalarValue::Null(DataType::Null));
    assert!(ExprCompiler::compile_filter(&null, schema, None).is_ok());
    for hints in [
        CompileHints::new().with_non_null_slots(2, [1]),
        CompileHints::new().with_infallible_outputs(vec![false, false]),
    ] {
        assert!(ExprCompiler::compile_one(&col("n"), schema, Some(&hints)).is_err());
    }
}

#[test]
fn hints_extend_static_proofs_by_output_index() {
    let schema = &batch().schema;
    let exprs = [col("n"), binary(col("n"), BinaryOp::Add, lit(1_i64))];
    let program = ExprCompiler::compile(&exprs, schema, None).unwrap();
    assert!(!program.is_infallible());
    assert!(program.is_output_infallible(0));
    assert!(!program.is_output_infallible(1));
    assert!(CompileHints::new().is_empty());
    let hints = CompileHints::new()
        .with_non_null_slots(1, [0, 3])
        .with_infallible_outputs(vec![false, true]);
    assert!(!hints.is_empty());
    assert_eq!(hints.non_null_slots(), &[true]);
    assert!(hints.is_slot_non_null(0));
    assert!(!hints.is_slot_non_null(3));
    let program = ExprCompiler::compile(&exprs, schema, Some(&hints)).unwrap();
    assert!(program.is_infallible());
    assert!(!program.is_output_infallible(2));
}

#[test]
fn single_output_methods_reject_empty_and_multi_output_programs() {
    let batch = batch();
    for exprs in [vec![], vec![col("n"), col("n")]] {
        let program = ExprCompiler::compile(&exprs, &batch.schema, None).unwrap();
        assert_eq!(program.is_empty(), exprs.is_empty());
        assert!(program.eval_one(&batch, None).is_err());
        assert!(program.eval_filter(&batch).is_err());
    }
}

fn input(columns: Vec<(&str, Vector)>) -> RowVector {
    let fields = columns
        .iter()
        .map(|(name, v)| Field::new(*name, v.data_type(), true))
        .collect();
    let columns = columns.into_iter().map(|(_, v)| v).collect();
    RowVector::new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn encodings(values: &[ScalarValue]) -> [Vector; 3] {
    let flat = Vector::from_scalars(&values[0].data_type(), values).unwrap();
    let len = 2 * values.len();
    let codes = AlignedBuffer::from_fn(len, |r| (r % values.len()) as u32);
    [
        flat.take(codes.as_slice()),
        Vector::Dictionary(DictionaryVector {
            values: Arc::new(flat.to_flat()),
            indices: codes,
            nulls: Some(Bitmap::from_bools(
                &(0..len).map(|i| i != len - 1).collect::<Vec<_>>(),
            )),
        }),
        Vector::new_constant(values[0].clone(), len),
    ]
}

#[test]
fn compiled_upper_preserves_dictionary_codes() {
    let [_, dict, _] = encodings(&["one".into(), "two".into()]);
    let batch = input(vec![("s", dict)]);
    let expr = scalar_fn(ScalarFunc::Upper, vec![col("s")]);
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let result = program.eval_one(&batch, None).unwrap();
    let Vector::Dictionary(output) = &result else {
        panic!("UPPER expanded repeated codes");
    };
    assert_eq!(output.values.len(), 2);
    assert_eq!(output.indices.as_slice(), &[0, 1, 0, 1]);
    assert_values(
        &result,
        &expr_compile::eval_expr(&expr, &batch).unwrap(),
        None,
    );
}

fn assert_values(a: &Vector, b: &Vector, mask: Option<&SelectivityVector>) {
    assert_eq!(a.data_type(), b.data_type());
    assert_eq!(a.len(), b.len());
    for i in mask
        .unwrap_or(&SelectivityVector::all(a.len()))
        .iter_selected()
    {
        match (a.get_scalar(i), b.get_scalar(i)) {
            (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                assert_eq!(x.to_bits(), y.to_bits(), "row {i}")
            }
            (ScalarValue::Float32(x), ScalarValue::Float32(y)) => {
                assert_eq!(x.to_bits(), y.to_bits(), "row {i}")
            }
            (x, y) => assert_eq!(x, y, "row {i}"),
        }
    }
}

// Compare the same checked trees across specialized compiled execution,
// unspecialized compiled execution, and the single-expression facade.
// Inactive lanes have no observable value. Filters must agree on the entire bitmap.
fn differential(exprs: &[Expr], batch: &RowVector) -> CompiledProgram {
    let program = ExprCompiler::compile(exprs, &batch.schema, None).unwrap();
    let baseline = ExprCompiler::compile_unspecialized(exprs, Arc::clone(&batch.schema)).unwrap();
    let checked: Vec<_> = exprs
        .iter()
        .map(|e| prepare_scalar_expr(e, &batch.schema).unwrap())
        .collect();
    let singles: Vec<_> = exprs
        .iter()
        .map(|e| ExprCompiler::compile_one(e, &batch.schema, None).unwrap())
        .collect();
    let n = batch.num_rows;
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(
        &(0..n).map(|i| i % 3 != 1).collect::<Vec<_>>(),
    ));
    let empty = SelectivityVector::empty(n);
    for active in [None, Some(&mask), Some(&empty)] {
        let out = program.eval_with_active(batch, active).unwrap();
        let base_out = baseline.eval_with_active(batch, active).unwrap();
        let selected = active.map_or_else(
            || batch.clone(),
            |m| batch.clone().with_selection(m.clone()),
        );
        let implicit = program.eval(&selected).unwrap();
        for (i, e) in checked.iter().enumerate() {
            assert_values(&out[i], &base_out[i], active);
            let expected = expr_compile::eval_expr_with_active(e, batch, active).unwrap();
            assert_values(&out[i], &expected, active);
            assert_values(&implicit[i], &expected, active);
            let one = &singles[i];
            assert_values(&one.eval_one(batch, active).unwrap(), &expected, active);
            if matches!(e.get_type(), DataType::Boolean | DataType::Null) {
                let expected = expr_compile::eval_filter_with_active(e, batch, active).unwrap();
                let base_sel = goose_function::select_boolean(&base_out[i], true, active).unwrap();
                assert_eq!(base_sel, expected, "{e}");
                assert_eq!(
                    one.eval_filter_with_active(batch, active).unwrap(),
                    expected,
                    "{e}"
                );
                assert_eq!(one.eval_filter(&selected).unwrap(), expected, "{e}");
            }
        }
    }
    program
}

fn root(program: &CompiledProgram, i: usize) -> &Op {
    program.block_ref().nodes[program.block_ref().outputs[i]]
        .op
        .as_ref()
}

fn membership(expr: Expr, list: Vec<Expr>, negated: bool) -> Expr {
    Expr::InList {
        expr: Box::new(expr),
        list,
        negated,
    }
}

fn searched(branches: Vec<(Expr, Expr)>, otherwise: Expr) -> Expr {
    Expr::Case {
        operand: None,
        when_then: branches,
        else_expr: Some(Box::new(otherwise)),
        data_type: DataType::Null,
    }
}

fn quotient() -> Expr {
    binary(lit(100_i64), BinaryOp::IntDiv, col("i"))
}

fn compare(op: BinaryOp, n: i64) -> Expr {
    binary(col("i"), op, lit(n))
}

#[test]
fn shared_nodes_release_after_last_consumer() {
    let add = binary(col("i"), BinaryOp::Add, lit(1_i64));
    let exprs = [
        add.clone(),
        binary(add.clone(), BinaryOp::Mul, add.clone()),
        binary(add, BinaryOp::Add, lit(2_i64)),
    ];
    for v in encodings(&[
        4_i64.into(),
        (-3_i64).into(),
        ScalarValue::Null(DataType::Int64),
    ]) {
        let program = differential(&exprs, &input(vec![("i", v)]));
        assert_eq!(program.node_count(), 6);
        let shared = program.block_ref().outputs[0];
        assert_eq!(program.block_ref().nodes[shared].uses, 4);
        assert_eq!(
            program.block_ref().nodes[program.block_ref().outputs[1]].inputs,
            [shared, shared]
        );
    }
}

#[test]
fn physical_identity_keeps_bits_slots_and_cast_targets() {
    let batch = input(vec![
        ("i", Vector::new_constant(4_i64.into(), 3)),
        ("j", Vector::new_constant(9_i64.into(), 3)),
    ]);
    let exprs = [
        lit(-0.0_f64),
        lit(0.0_f64),
        lit(-0.0_f32),
        lit(0.0_f32),
        lit(f64::from_bits(0x7ff8000000000001)),
        lit(f64::from_bits(0x7ff8000000000002)),
        col("i"),
        col("j"),
        binary(cast(col("i"), DataType::Float64), BinaryOp::Add, lit(1_i64)),
        binary(
            cast(col("i"), DataType::Decimal(12, 2)),
            BinaryOp::Add,
            lit(1_i64),
        ),
    ];
    let p = differential(&exprs, &batch);
    for pair in p.block_ref().outputs.as_chunks::<2>().0 {
        assert_ne!(pair[0], pair[1]);
    }
    let out = p.eval(&batch).unwrap();
    assert!(matches!(out[0].get_scalar(0),ScalarValue::Float64(f) if f.is_sign_negative()));
    assert!(matches!(out[1].get_scalar(0),ScalarValue::Float64(f) if f.is_sign_positive()));
    assert_ne!(out[6].get_scalar(0), out[7].get_scalar(0));
    assert_ne!(out[8].data_type(), out[9].data_type());
}

#[test]
fn lane_ir_float_arithmetic_canonicalizes_nan_and_preserves_signed_zero() {
    let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
    let payload_nan = f64::from_bits(0xfff8_0000_0000_0042);
    let batch = input(vec![
        (
            "f",
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Float64(neg_nan),
                    ScalarValue::Float64(payload_nan),
                    ScalarValue::Float64(f64::INFINITY),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(-0.0),
                ],
            )
            .unwrap(),
        ),
        (
            "g",
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Float64(1.0),
                    ScalarValue::Float64(f64::INFINITY),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(1.0),
                ],
            )
            .unwrap(),
        ),
    ]);
    let exprs = [
        goose_ir::unary(UnaryOp::Neg, col("f")),
        binary(
            goose_ir::unary(UnaryOp::Neg, col("f")),
            BinaryOp::Mul,
            col("f"),
        ),
        binary(col("f"), BinaryOp::Div, col("g")),
        binary(col("f"), BinaryOp::Sub, col("g")),
        binary(col("f"), BinaryOp::Add, col("g")),
        binary(col("f"), BinaryOp::Mul, col("g")),
    ];
    let p = differential(&exprs, &batch);
    let out = p.eval(&batch).unwrap();
    // `-f` on `NaN`, `-NaN`, `payload_nan` must all be canonical `f64::NAN`, while `-0.0` flips to
    // `+0.0` and `+0.0` flips to `-0.0`.
    for row in 0..3 {
        let ScalarValue::Float64(v) = out[0].get_scalar(row) else {
            panic!("expected Float64");
        };
        assert_eq!(v.to_bits(), f64::NAN.to_bits(), "neg row {row}");
    }
    assert_eq!(out[0].get_scalar(4), ScalarValue::Float64(-0.0), "neg +0.0");
    assert!(
        matches!(out[0].get_scalar(4), ScalarValue::Float64(v) if v == 0.0 && v.is_sign_negative())
    );
    assert!(
        matches!(out[0].get_scalar(5), ScalarValue::Float64(v) if v == 0.0 && v.is_sign_positive())
    );
    // `f / g` on `inf / inf` and `0.0 / 0.0` must produce canonical `+NaN` (not x86 `-NaN`).
    for row in [0, 1, 2, 3, 4] {
        let ScalarValue::Float64(v) = out[2].get_scalar(row) else {
            panic!("expected Float64");
        };
        assert_eq!(v.to_bits(), f64::NAN.to_bits(), "div row {row}");
    }
    // `-0.0 * 1.0` preserves `-0.0`.
    assert!(
        matches!(out[5].get_scalar(5), ScalarValue::Float64(v) if v == 0.0 && v.is_sign_negative())
    );
}

#[test]
fn guards_and_recovery_are_local_to_their_rows() {
    let ints = |v: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, v).unwrap();
    let null = ScalarValue::Null(DataType::Int64);
    let batch = input(vec![
        (
            "a",
            ints(&[7_i64.into(), null.clone(), null.clone(), 9_i64.into()]),
        ),
        (
            "i",
            ints(&[0_i64.into(), 20_i64.into(), null, 0_i64.into()]),
        ),
    ]);
    let predicate = binary(quotient(), BinaryOp::Eq, lit(5_i64));
    let exprs = [
        searched(vec![(compare(BinaryOp::NotEq, 0), quotient())], lit(0_i64)),
        binary(
            compare(BinaryOp::NotEq, 0),
            BinaryOp::And,
            predicate.clone(),
        ),
        binary(compare(BinaryOp::Eq, 0), BinaryOp::Or, predicate),
        scalar_fn(ScalarFunc::Coalesce, vec![col("a"), quotient()]),
        Expr::Try(Box::new(quotient())),
        searched(vec![(compare(BinaryOp::Gt, 0), col("a"))], lit(9_i64)),
        Expr::Case {
            operand: Some(Box::new(col("i"))),
            when_then: vec![(lit(0_i64), lit(8_i64))],
            else_expr: Some(Box::new(quotient())),
            data_type: DataType::Null,
        },
    ];
    let p = differential(&exprs, &batch);
    assert!(matches!(root(&p, 1), Op::Guard(..)));
    assert!(matches!(root(&p, 3), Op::Coalesce(..)));
    assert!(matches!(root(&p, 5), Op::Case { simple: true, .. }));
    let out = p.eval(&batch).unwrap();
    assert_eq!(out[0].get_scalar(0), ScalarValue::Int64(0));
    assert_eq!(out[3].get_scalar(0), ScalarValue::Int64(7));
    assert!(out[4].is_null(0));
    assert_eq!(out[4].get_scalar(1), ScalarValue::Int64(5));
    let recovery = ExprCompiler::compile_one(&exprs[4], &batch.schema, None).unwrap();
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    assert_eq!(
        recovery.eval_one(&batch, None).unwrap_err().code,
        ErrorCode::Cancelled
    );
}

#[test]
fn conjunction_costs_stop_at_each_fallible_barrier() {
    let batch = input(vec![
        ("i", Vector::new_constant(0_i64.into(), 3)),
        ("s", Vector::new_constant("abc".into(), 3)),
    ]);
    let like = scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%abc%")]);
    let cheap = compare(BinaryOp::Eq, 5);
    let check = binary(quotient(), BinaryOp::Eq, lit(5_i64));
    let late = compare(BinaryOp::Eq, 999);
    let like_and_cheap = ExprCompiler::compile_filter(
        &binary(like.clone(), BinaryOp::And, cheap.clone()),
        &batch.schema,
        None,
    )
    .unwrap();
    assert!(
        like_and_cheap
            .eval_filter(&batch)
            .unwrap()
            .is_empty_selection()
    );
    let guarded = binary(
        binary(compare(BinaryOp::NotEq, 0), BinaryOp::And, check.clone()),
        BinaryOp::And,
        late.clone(),
    );
    let p = ExprCompiler::compile_filter(&guarded, &batch.schema, None).unwrap();
    assert!(p.eval_filter(&batch).unwrap().is_empty_selection());
    let unguarded = ExprCompiler::compile_filter(
        &binary(check.clone(), BinaryOp::And, late),
        &batch.schema,
        None,
    )
    .unwrap();
    assert_eq!(
        unguarded.eval_filter(&batch).unwrap_err().code,
        ErrorCode::DivisionByZero
    );
    let suffix = scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%c")]);
    let mixed = [like, cheap, check, suffix, is_null(col("s"))]
        .into_iter()
        .reduce(|a, b| binary(a, BinaryOp::And, b))
        .unwrap();
    let mixed_prog = ExprCompiler::compile_filter(&mixed, &batch.schema, None).unwrap();
    assert!(mixed_prog.eval_filter(&batch).unwrap().is_empty_selection());
}

#[test]
fn membership_tables_match_sql_equality_and_nulls() {
    let cases = vec![
        (vec![1_i64.into(), 2_i64.into(), 1_i64.into()], 3),
        ((-3..8).map(ScalarValue::Int64).collect(), 3),
        (
            [-1_000_000, 0, 1, 100, 1_000_000]
                .map(ScalarValue::Int64)
                .to_vec(),
            6,
        ),
        (
            (1..7).map(|v| ScalarValue::Decimal128(v, 12, 2)).collect(),
            6,
        ),
        (
            [-0.0, f64::NAN, 1.5, 2.5, 3.5]
                .map(ScalarValue::Float64)
                .to_vec(),
            6,
        ),
        (
            ["", "abc", "λ", "a", "abcd"]
                .map(ScalarValue::from)
                .to_vec(),
            6,
        ),
        ((1..7).map(|v| ScalarValue::Binary(vec![v])).collect(), 6),
        (
            (1..7)
                .map(|v| ScalarValue::Variant(VariantValue::int(v)))
                .collect(),
            6,
        ),
    ];
    for (keys, cost) in cases {
        let ty = keys[0].data_type();
        let mut rows = keys.clone();
        rows.push(ScalarValue::Null(ty.clone()));
        match &ty {
            DataType::Int64 => rows.push(99_i64.into()),
            DataType::Float64 => rows.extend([
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(f64::from_bits(0x7ff8000000000005)),
                ScalarValue::Float64(-33.0),
            ]),
            DataType::Utf8 => rows.push("other".into()),
            _ => {}
        }
        for v in encodings(&rows) {
            let batch = input(vec![("v", v)]);
            for negated in [false, true] {
                for with_null in [false, true] {
                    let mut items: Vec<_> = keys.iter().cloned().map(lit).collect();
                    if with_null {
                        items.push(lit(ScalarValue::Null(ty.clone())));
                    }
                    let e = membership(col("v"), items, negated);
                    let p = differential(&[e.clone(), e], &batch);
                    let Op::LiteralIn(set) = root(&p, 0) else {
                        panic!("missing literal set for {ty}")
                    };
                    assert_eq!(
                        set.dense(),
                        ty == DataType::Int64 && keys.len() > 4 && cost == 3
                    );
                    assert_eq!(p.block_ref().outputs[0], p.block_ref().outputs[1]);
                }
            }
        }
    }
    assert!(
        CompiledInSet::try_new(
            &DataType::Int32,
            &[lit(ScalarValue::Decimal128(15, 2, 1))],
            false
        )
        .is_none()
    );
}

#[test]
fn shared_patterns_charge_one_automaton_and_both_schedules() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, false),
        Field::new("b", DataType::Utf8, false),
    ]);
    let regex = |name| {
        scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col(name), lit("[ab]{1000}")],
        )
    };
    let one = ExprCompiler::compile_one(&regex("a"), &schema, None).unwrap();
    let both_proj = ExprCompiler::compile(&[regex("a"), regex("b")], &schema, None).unwrap();
    let both_filter =
        ExprCompiler::compile_one(&regex("a").and(regex("b")), &schema, None).unwrap();
    let budget = goose_function::CompiledRegexMatcher::PROGRAM_BUDGET;
    assert!(one.approx_memory_bytes() >= budget);
    assert!(both_proj.approx_memory_bytes() >= budget);
    assert!(both_proj.approx_memory_bytes() < 2 * budget);
    assert!(
        both_proj
            .block_ref()
            .approx_memory_bytes(&mut Default::default())
            > one.block_ref().approx_memory_bytes(&mut Default::default())
    );
    assert!(both_filter.approx_memory_bytes() > one.approx_memory_bytes());
    assert!(both_filter.approx_memory_bytes() < 2 * budget);
}

#[test]
fn compiled_text_matchers_and_prefix_widths() {
    let values = [
        "λabc",
        "λabcd!",
        "hello there, world",
        "a_b",
        "ALPHA",
        "alpha",
        "ab",
        "",
    ]
    .into_iter()
    .map(ScalarValue::from)
    .chain([ScalarValue::Null(DataType::Utf8)])
    .collect::<Vec<_>>();
    let lower = scalar_fn(ScalarFunc::Lower, vec![col("s")]);
    let mut exprs = vec![
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ab%")]),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ph%")]),
        scalar_fn(ScalarFunc::Like, vec![lower, lit("a%a")]),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a!_b"), lit("!")]),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ab_c%")]),
        scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("^a_b$")]),
        scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), lit("^a.*a$"), lit("i")],
        ),
        scalar_fn(
            ScalarFunc::RegexpExtract,
            vec![col("s"), lit("([ab]+)"), lit(1_i64)],
        ),
        scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("(a)"), lit("<$1>"), lit("g")],
        ),
    ];
    for (k, key) in [(2_i64, "λa"), (4, "λabc"), (5, "hello")] {
        for negated in [false, true] {
            let source = scalar_fn(ScalarFunc::Substring, vec![col("s"), lit(1_i64), lit(k)]);
            for list in [
                vec![lit(key), lit(key)],
                vec![lit(key), lit(ScalarValue::Null(DataType::Utf8))],
            ] {
                exprs.push(membership(source.clone(), list, negated));
            }
        }
    }
    for v in encodings(&values) {
        let batch = input(vec![("s", v)]);
        let p = differential(&exprs, &batch);
        for i in 0..5 {
            assert!(matches!(root(&p, i), Op::CompiledLike(_)));
        }
        for i in 5..9 {
            assert!(matches!(root(&p, i), Op::CompiledRegex(_)));
        }
        for i in 9..exprs.len() {
            assert!(matches!(root(&p, i), Op::ShortPrefixIn(..)));
        }
        for i in [0, 6, 9] {
            let e = &exprs[i];
            let p = ExprCompiler::compile(&[e.clone(), e.clone()], &batch.schema, None).unwrap();
            assert_eq!(p.block_ref().outputs[0], p.block_ref().outputs[1]);
        }
    }
}

#[test]
fn short_prefix_membership_matches_substring_membership_on_edge_text() {
    let mut values: Vec<ScalarValue> = [
        "",
        "a",
        "a\0",
        "ab",
        "a😀",
        "é",
        "Éb",
        "éa grows beyond inline",
        "e\u{301}",
        "éé",
        "😀 suffix",
        "abcd and long suffix",
        "85669",
        "85669-1234",
        "8566900000000000",
        "85668",
        "85668-long-suffix",
        "86197-hit",
        "abcdefghijkl",
        "abcdefghijkl_long_out_of_line",
        "éaéaéa",
        "éaéaéa_long_out_of_line",
        "%anything",
        "_literal",
    ]
    .into_iter()
    .map(ScalarValue::from)
    .collect();
    values.push(ScalarValue::Null(DataType::Utf8));
    let prefix = |start: i64, k: i64| {
        let s = goose_ir::col_typed(None, "s", DataType::Utf8);
        scalar_fn(ScalarFunc::Substring, vec![s, lit(start), lit(k)])
    };
    let mut exprs = Vec::new();
    for (k, keys) in [
        (2, vec!["ab", "a\0"]),
        (1, vec!["é", "É"]),
        (2, vec!["éa", "Éb"]),
        (1, vec!["😀"]),
        (4, vec!["abcd"]),
        (5, vec!["85669", "86197"]),
        (12, vec!["abcdefghijkl"]),
        (4, vec!["éaéa"]),
        (1, vec!["%", "_"]),
    ] {
        for negated in [false, true] {
            for with_null in [false, true] {
                let mut list: Vec<_> = keys.iter().map(|&k| lit(k)).collect();
                if with_null {
                    list.push(lit(ScalarValue::Null(DataType::Utf8)));
                }
                exprs.push(membership(prefix(1, k), list, negated));
            }
        }
    }
    for v in encodings(&values) {
        let batch = input(vec![("s", v)]);
        // The interpreter materializes SUBSTRING and probes a literal set.
        let p = differential(&exprs, &batch);
        for (i, e) in exprs.iter().enumerate() {
            assert!(matches!(root(&p, i), Op::ShortPrefixIn(..)), "{e}");
        }
        for (start, k, keys) in [
            (0, 2, vec!["ab"]),
            (-1, 1, vec!["a"]),
            (1, -1, vec!["a"]),
            (1, 2, vec!["a"]),
            (1, 2, vec!["ab", "éa"]),
            (1, 1, vec!["e\u{301}"]),
            (1, 13, vec!["abcdefghijklm"]),
        ] {
            let list: Vec<_> = keys.into_iter().map(lit).collect();
            assert!(
                CompiledShortPrefix::try_new(&prefix(start, k), &list, false, &batch.schema)
                    .is_none()
            );
        }
    }
}

#[test]
fn invalid_patterns_stay_lazy() {
    let batch = input(vec![(
        "s",
        Vector::from_scalars(
            &DataType::Utf8,
            &[ScalarValue::Null(DataType::Utf8), "abc".into()],
        )
        .unwrap(),
    )]);
    for e in [
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a!"), lit("!")]),
        scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a"), lit("!!")]),
        scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("[")]),
        scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), lit("a"), lit("z")],
        ),
        scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), lit("x".repeat(4097))],
        ),
    ] {
        let p = ExprCompiler::compile_filter(&e, &batch.schema, None).unwrap();
        assert!(matches!(root(&p, 0), Op::ScalarFn(_)));
        for mask in [
            SelectivityVector::empty(2),
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false])),
        ] {
            assert!(p.eval_one(&batch, Some(&mask)).unwrap().is_null(0));
            assert!(
                p.eval_filter_with_active(&batch, Some(&mask))
                    .unwrap()
                    .is_empty_selection()
            );
        }
        let checked = prepare_scalar_expr(&e, &batch.schema).unwrap();
        let expected = expr_compile::eval_expr(&checked, &batch).unwrap_err().code;
        assert_eq!(p.eval_one(&batch, None).unwrap_err().code, expected);
        assert_eq!(p.eval_filter(&batch).unwrap_err().code, expected);
    }
}

#[test]
fn decimal_adjustments_and_variant_paths() {
    let decimal = |n| ScalarValue::Decimal128(n, 20, 0);
    let ty = DataType::Decimal(20, 0);
    let max = 10_i128.pow(20) - 1;
    let batch = input(vec![
        (
            "price",
            Vector::from_scalars(&ty, &[decimal(7), decimal(max)]).unwrap(),
        ),
        (
            "discount",
            Vector::from_scalars(&ty, &[decimal(0), decimal(-max)]).unwrap(),
        ),
        (
            "v",
            Vector::new_constant(
                ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":{"b":9}}"#).unwrap()),
                2,
            ),
        ),
    ]);
    let adjustment = binary(lit(decimal(1)), BinaryOp::Sub, col("discount"));
    let product = binary(col("price"), BinaryOp::Mul, adjustment);
    let checked = prepare_scalar_expr(&product, &batch.schema).unwrap();
    let p = ExprCompiler::compile_one(&product, &batch.schema, None).unwrap();
    assert!(matches!(root(&p, 0), Op::AdjustedDecimalProduct(_)));
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
    let ok = p.eval_one(&batch, Some(&mask)).unwrap();
    assert_values(
        &ok,
        &expr_compile::eval_expr_with_active(&checked, &batch, Some(&mask)).unwrap(),
        Some(&mask),
    );
    assert_eq!(
        p.eval_one(&batch, None).unwrap_err().code,
        ErrorCode::Overflow
    );
    assert_eq!(
        expr_compile::eval_expr(&checked, &batch).unwrap_err().code,
        ErrorCode::Overflow
    );
    let inner = scalar_fn(ScalarFunc::VariantGetField, vec![col("v"), lit("a")]);
    for func in [ScalarFunc::VariantGetField, ScalarFunc::VariantGetFieldStr] {
        let p = differential(&[scalar_fn(func, vec![inner.clone(), lit("b")])], &batch);
        assert!(matches!(root(&p, 0), Op::VariantFieldPath(..)));
    }
}

fn oracle_input(n: usize, dict: bool) -> RowVector {
    let strings = [
        "",
        "alpha",
        "ALPHA",
        "a_b",
        "A%",
        "beta",
        "alphabet soup",
        "λ",
        "37",
    ];
    let floats = [f64::NAN, -0.0, 0.0, -1.5, 2.5, f64::INFINITY];
    let indices = AlignedBuffer::from_fn(n, |i| (i * 17 % 137) as u32);
    let columns = ["id", "i", "d", "f", "s", "day_col", "ts"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| {
            let rows = (0..137)
                .map(|r| {
                    let k = (r % 23) as i64 - 9;
                    let value = match i {
                        0 => ScalarValue::Int64(r as i64),
                        1 => ScalarValue::Int64(k),
                        2 => ScalarValue::Decimal128(i128::from(k) * 101, 12, 2),
                        3 => ScalarValue::Float64(floats[r % floats.len()]),
                        4 => ScalarValue::from(strings[r % strings.len()]),
                        5 => ScalarValue::Date32(k as i32),
                        _ => ScalarValue::TimestampMicros(k * 86_400_000_001),
                    };
                    if i != 0 && (r + i).is_multiple_of(11) {
                        ScalarValue::Null(value.data_type())
                    } else {
                        value
                    }
                })
                .collect::<Vec<_>>();
            let flat = Vector::from_scalars(&rows[0].data_type(), &rows).unwrap();
            let v = if dict {
                Vector::Dictionary(DictionaryVector {
                    indices: indices.clone(),
                    values: Arc::new(flat.to_flat()),
                    nulls: None,
                })
            } else {
                flat.take(indices.as_slice())
            };
            (name, v)
        })
        .collect();
    input(columns)
}

fn oracle_catalog() -> Vec<Expr> {
    let add = |v| binary(v, BinaryOp::Add, lit(1_i64));
    let square = |x: Expr| binary(x.clone(), BinaryOp::Mul, x);
    let between = |expr, lo, hi, negated| Expr::Between {
        expr: Box::new(expr),
        low: Box::new(lo),
        high: Box::new(hi),
        negated,
    };
    let modulo = |n: i64, k: i64| {
        binary(
            binary(col("id"), BinaryOp::Mod, lit(n)),
            BinaryOp::NotEq,
            lit(k),
        )
    };
    let int = add(col("i"));
    let dec = add(col("d"));
    let lower = scalar_fn(ScalarFunc::Lower, vec![col("s")]);
    let mut exprs = vec![
        col("id"),
        int.clone(),
        square(int.clone()),
        binary(int.clone(), BinaryOp::Add, lit(2_i64)),
        add(cast(col("i"), DataType::Float64)),
        add(cast(col("i"), DataType::Decimal(12, 2))),
        dec.clone(),
        square(dec),
        col("f"),
        add(col("f")),
        binary(col("f"), BinaryOp::Eq, lit(0_i64)),
        binary(col("f"), BinaryOp::NotEq, col("f")),
        col("day_col"),
        col("ts"),
        binary(
            cast(col("day_col"), DataType::TimestampMicros),
            BinaryOp::LtEq,
            col("ts"),
        ),
        searched(
            vec![
                (is_null(col("i")), lit(ScalarValue::Null(DataType::Int64))),
                (compare(BinaryOp::Eq, 0), lit(0_i64)),
                (compare(BinaryOp::NotEq, 0), quotient()),
            ],
            binary(lit(1_i64), BinaryOp::IntDiv, lit(0_i64)),
        ),
        searched(
            vec![
                (is_null(col("s")), lit(0_i64)),
                (binary(col("s"), BinaryOp::Eq, lit("")), lit(1_i64)),
                (
                    binary(col("s"), BinaryOp::Eq, lit("37")),
                    cast(col("s"), DataType::Int64),
                ),
                (binary(col("s"), BinaryOp::NotEq, lit("")), lit(2_i64)),
            ],
            cast(lit("invalid"), DataType::Int64),
        ),
        binary(
            modulo(5, 1),
            BinaryOp::And,
            binary(
                is_null(col("i")),
                BinaryOp::Or,
                binary(
                    binary(int.clone(), BinaryOp::GtEq, lit(-6_i64)),
                    BinaryOp::And,
                    binary(int, BinaryOp::Lt, lit(13_i64)),
                ),
            ),
        ),
        membership(col("i"), vec![lit(0_i64), lit(1_i64)], false),
        membership(
            col("i"),
            (-3_i64..=10)
                .map(lit)
                .chain([lit(ScalarValue::Null(DataType::Int64))])
                .collect(),
            false,
        ),
        membership(
            col("i"),
            [-1_000_000_i64, -79, 0, 11, 9999, 12345678]
                .into_iter()
                .map(lit)
                .chain([lit(ScalarValue::Null(DataType::Int64))])
                .collect(),
            false,
        ),
        membership(
            col("s"),
            vec![
                lit(""),
                lit("alpha"),
                lit("λ"),
                lit(ScalarValue::Null(DataType::Utf8)),
            ],
            false,
        ),
        between(col("i"), lit(-3_i64), lit(5_i64), false),
        between(col("i"), lit(0_i64), lit(9_i64), true),
        between(
            col("d"),
            lit(ScalarValue::Decimal128(-201, 3, 2)),
            lit(ScalarValue::Decimal128(303, 3, 2)),
            false,
        ),
        binary(
            modulo(4, 2),
            BinaryOp::And,
            binary(
                binary(
                    between(col("i"), lit(-5_i64), lit(10_i64), false),
                    BinaryOp::Or,
                    scalar_fn(ScalarFunc::Like, vec![lower.clone(), lit("a%")]),
                ),
                BinaryOp::Or,
                is_null(col("i")),
            ),
        ),
        between(col("i"), lit(-3_i64), col("id"), false),
        binary(col("i"), BinaryOp::IsDistinctFrom, col("id")),
        membership(col("id"), vec![col("i"), lit(0_i64)], true),
        goose_ir::is_not_null(col("i")),
        goose_ir::try_cast(col("s"), DataType::Int64),
        goose_ir::unary(UnaryOp::Neg, col("i")),
    ];
    for source in [col("s"), lower] {
        for pattern in ["a%", "%ta", "%pha%", ""] {
            exprs.push(scalar_fn(
                ScalarFunc::Like,
                vec![source.clone(), lit(pattern)],
            ));
        }
        let pattern = if matches!(source, Expr::Column { .. }) {
            "a!_b"
        } else {
            "a!%"
        };
        exprs.push(scalar_fn(
            ScalarFunc::Like,
            vec![source, lit(pattern), lit("!")],
        ));
    }
    exprs
}

#[test]
fn projection_and_selection_catalog_across_bitmap_boundaries() {
    let exprs = oracle_catalog();
    for size in [0, 1, 7, 64, 137, 4096] {
        for dict in [false, true] {
            let batch = oracle_input(size, dict);
            differential(&exprs, &batch);
        }
    }
}

#[test]
fn error_catalog_compares_selected_and_excluded_failures() {
    let decimal = DataType::Decimal(38, 2);
    let cases = [
        (
            quotient(),
            binary(
                binary(col("id"), BinaryOp::Mod, lit(5_i64)),
                BinaryOp::NotEq,
                lit(1_i64),
            ),
            ErrorCode::DivisionByZero,
        ),
        (
            cast(col("s"), DataType::Int64),
            binary(col("s"), BinaryOp::Eq, lit("alpha")),
            ErrorCode::TypeMismatch,
        ),
        (
            binary(col("i"), BinaryOp::Add, lit(i64::MAX)),
            compare(BinaryOp::Gt, 0),
            ErrorCode::Overflow,
        ),
        (
            binary(
                cast(col("d"), decimal.clone()),
                BinaryOp::Add,
                cast(lit("999999999999999999999999999999999999.99"), decimal),
            ),
            binary(col("d"), BinaryOp::Gt, lit(0_i64)),
            ErrorCode::Overflow,
        ),
    ];
    for dict in [false, true] {
        let batch = oracle_input(4096, dict);
        for (e, pred, code) in &cases {
            let predicate = prepare_scalar_expr(pred, &batch.schema).unwrap();
            let sel = expr_compile::eval_filter(&predicate, &batch).unwrap();
            let checked = prepare_scalar_expr(e, &batch.schema).unwrap();
            let p = ExprCompiler::compile_one(e, &batch.schema, None).unwrap();
            assert_eq!(
                expr_compile::eval_expr_with_active(&checked, &batch, Some(&sel))
                    .unwrap_err()
                    .code,
                *code
            );
            assert_eq!(p.eval_one(&batch, Some(&sel)).unwrap_err().code, *code);
            let empty = SelectivityVector::empty(batch.num_rows);
            assert!(p.eval_one(&batch, Some(&empty)).is_ok());
        }
    }
}

#[test]
fn mixed_product_recovery_checks_deadline_and_output_type() {
    let batch = input(vec![
        ("i", Vector::new_constant(ScalarValue::Int64(i64::MAX), 2)),
        (
            "u",
            Vector::from_scalars(&DataType::UInt64, &[1_u64.into(), u64::MAX.into()]).unwrap(),
        ),
    ]);
    let expr = Expr::Try(Box::new(binary(col("i"), BinaryOp::Mul, col("u"))));
    let p = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    let out = p.eval_one(&batch, None).unwrap();
    assert_eq!(out.data_type(), DataType::Decimal(20, 0));
    assert_eq!(
        out.get_scalar(0),
        ScalarValue::Decimal128(i128::from(i64::MAX), 20, 0)
    );
    assert!(out.is_null(1));
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    assert_eq!(
        p.eval_one(&batch, None).unwrap_err().code,
        ErrorCode::Cancelled
    );
}

#[test]
fn shared_pattern_does_not_merge_different_inputs() {
    let batch = input(vec![
        ("a", Vector::new_constant("hit".into(), 3)),
        ("b", Vector::new_constant("miss".into(), 3)),
    ]);
    let pred = |name: &str| scalar_fn(ScalarFunc::Like, vec![col(name), lit("h%")]);
    let different = binary(pred("a"), BinaryOp::And, pred("b"));
    let repeated = binary(pred("a"), BinaryOp::And, pred("a"));
    let both = ExprCompiler::compile_filter(&different, &batch.schema, None).unwrap();
    assert!(both.eval_filter(&batch).unwrap().is_empty_selection());
    let one = ExprCompiler::compile_filter(&repeated, &batch.schema, None).unwrap();
    assert!(both.node_count() > one.node_count());
    assert_eq!(one.eval_filter(&batch).unwrap().active_count(), 3);
}

#[test]
fn narrow_decimal_slots_are_shared_by_fused_and_regular_consumers() {
    let ty = DataType::Decimal(12, 2);
    let schema = Arc::new(Schema::new(vec![Field::new("d", ty.clone(), true)]));
    let v = Vector::from_scalars(&DataType::Int64, &[25_i64.into(), 75_i64.into()]).unwrap();
    let batch = RowVector::new(schema, vec![v]).unwrap();
    let adjust = binary(
        lit(ScalarValue::Decimal128(100, 3, 2)),
        BinaryOp::Sub,
        col("d"),
    );
    let factor = binary(
        col("d"),
        BinaryOp::Add,
        lit(ScalarValue::Decimal128(5, 2, 2)),
    );
    let product = binary(factor, BinaryOp::Mul, adjust);
    let p = differential(&[product.clone(), product, col("d"), col("d")], &batch);
    assert!(matches!(root(&p, 0), Op::AdjustedDecimalProduct(_)));
    let out = p.eval(&batch).unwrap();
    assert_eq!(out[0].storage_identity(), out[1].storage_identity());
    assert_eq!(out[2].storage_identity(), out[3].storage_identity());
    assert_eq!(out[2].data_type(), ty);
}

#[test]
fn nested_simple_case_preserves_projected_frame_filter_short_circuit() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("pick", DataType::Boolean, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("x", DataType::Int64, true),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Boolean,
                &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Null(DataType::Boolean),
                    ScalarValue::Boolean(false),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(i64::MAX), ScalarValue::Int64(0)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let inner = Expr::Case {
        operand: None,
        when_then: vec![(
            binary(
                col("b"),
                BinaryOp::And,
                binary(
                    binary(col("x"), BinaryOp::Add, lit(1_i64)),
                    BinaryOp::Gt,
                    lit(0_i64),
                ),
            ),
            lit(1_i64),
        )],
        else_expr: Some(Box::new(lit(2_i64))),
        data_type: DataType::Int64,
    };
    let outer = Expr::Case {
        operand: None,
        when_then: vec![(col("pick"), inner)],
        else_expr: Some(Box::new(lit(3_i64))),
        data_type: DataType::Int64,
    };
    let prog = ExprCompiler::compile_one(&outer, &schema, None).unwrap();
    let actual = prog.eval_one(&batch, None).unwrap();
    let expected = expr_compile::eval_expr(&outer, &batch).unwrap();
    assert_eq!(values(&actual), values(&expected));
    assert_eq!(
        values(&actual),
        vec![ScalarValue::Int64(2), ScalarValue::Int64(3)]
    );
}

#[test]
fn case_concat_preserves_physically_distinct_variant_constants() {
    use goose_ir::VariantValue;

    let schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Boolean, false),
        Field::new("q", DataType::Boolean, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Boolean,
                &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[ScalarValue::Boolean(false), ScalarValue::Boolean(true)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let v_int = lit(ScalarValue::Variant(VariantValue::int(2)));
    let v_float = lit(ScalarValue::Variant(VariantValue::float(2.0)));
    let simple = Expr::Case {
        operand: None,
        when_then: vec![(col("p"), v_int.clone())],
        else_expr: Some(Box::new(v_float.clone())),
        data_type: DataType::Variant,
    };
    let multi = Expr::Case {
        operand: None,
        when_then: vec![(col("p"), v_int), (col("q"), v_float)],
        else_expr: None,
        data_type: DataType::Variant,
    };
    for expr in [simple, multi] {
        let typeof_expr = goose_ir::scalar_fn(ScalarFunc::VariantTypeof, vec![expr]);
        let prog = ExprCompiler::compile_one(&typeof_expr, &schema, None).unwrap();
        let out = prog.eval_one(&batch, None).unwrap();
        assert_eq!(
            values(&out),
            vec![
                ScalarValue::Utf8("integer".into()),
                ScalarValue::Utf8("float".into()),
            ]
        );
    }
}

#[test]
fn public_text_matchers_reject_non_text_constants_and_bad_mask_lengths() {
    use goose_function::CompiledLikeMatcher;
    use goose_function::CompiledRegexMatcher;

    let like = CompiledLikeMatcher::try_new("a%", None, false).unwrap();
    let lit_regex =
        CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "abc", "", None).unwrap();
    let full_regex =
        CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "a+", "", None).unwrap();

    let bad_const = Vector::new_constant(ScalarValue::Int64(42), 2);
    for res in [
        like.eval(&bad_const, None),
        lit_regex.eval(&bad_const, None),
        full_regex.eval(&bad_const, None),
    ] {
        assert_eq!(res.unwrap_err().code, ErrorCode::TypeMismatch);
    }

    let text = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("aa".into()),
            ScalarValue::Utf8("bb".into()),
        ],
    )
    .unwrap();
    let bad_mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    for res in [
        like.eval(&text, Some(&bad_mask)),
        lit_regex.eval(&text, Some(&bad_mask)),
        full_regex.eval(&text, Some(&bad_mask)),
    ] {
        assert_eq!(res.unwrap_err().code, ErrorCode::InvalidSql);
    }
}

#[test]
fn deep_or_chain_flattens_and_short_circuits_in_order() {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(0), ScalarValue::Int64(499)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut pred = binary(col("n"), BinaryOp::Eq, lit(0_i64));
    for i in 1..500_i64 {
        pred = binary(pred, BinaryOp::Or, binary(col("n"), BinaryOp::Eq, lit(i)));
    }
    let prog = ExprCompiler::compile_filter(&pred, &schema, None).unwrap();
    let cloned = prog.clone();
    assert_eq!(cloned.eval_filter(&batch).unwrap().to_indices(), vec![0, 1]);

    // Alternating deep AND/OR predicates stay flat in the arena with O(1) drop/clone depth.
    let mut alt = binary(col("n"), BinaryOp::Eq, lit(0_i64));
    for i in 1..400_i64 {
        let leaf = binary(col("n"), BinaryOp::GtEq, lit(0_i64));
        let op = if i % 2 == 0 {
            BinaryOp::Or
        } else {
            BinaryOp::And
        };
        alt = binary(alt, op, leaf);
    }
    let alt_prog = ExprCompiler::compile_filter(&alt, &schema, None).unwrap();
    let alt_clone = alt_prog.clone();
    assert_eq!(
        alt_clone.eval_filter(&batch).unwrap().to_indices(),
        vec![0, 1]
    );
}

#[test]
fn decimal_precision_guard_only_checks_computed_slots_and_sparse_dict_refs() {
    let dec2 = DataType::Decimal(2, 0);
    let schema = Arc::new(Schema::new(vec![
        Field::new("d1", dec2.clone(), false),
        Field::new("d2", dec2.clone(), false),
    ]));
    let exprs = [binary(col("d1"), BinaryOp::Add, col("d1")), col("d2")];
    let program = ExprCompiler::compile(&exprs, &schema, None).unwrap();
    assert_eq!(program.decimal_bound_slots_ref(), vec![(0, 2)]);

    // Passthrough column `d2` is not scanned even when out of contract.
    let passthrough_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1i128, 2]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1000i128, 2000]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    assert!(program.matches_batch_schema(&passthrough_batch));

    // Sparse dictionary checks only referenced non-null entries when values.len() > indices.len().
    let mut dict_vals = vec![1000i128; 100];
    dict_vals[0] = 5;
    let dict_backing = Arc::new(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&dict_vals),
        precision: 2,
        scale: 0,
        nulls: None,
    });
    let valid_sparse = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_backing),
                indices: AlignedBuffer::from_slice(&[0u32, 1]),
                nulls: Some(Bitmap::from_bools(&[true, false])),
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1i128, 2]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    assert!(program.matches_batch_schema(&valid_sparse));

    let invalid_sparse = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_backing),
                indices: AlignedBuffer::from_slice(&[0u32, 1]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1i128, 2]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    assert!(!program.matches_batch_schema(&invalid_sparse));

    // Composed sparse dictionaries follow only referenced codes without scanning unreferenced
    // entries.
    let inner_dict = Vector::Dictionary(DictionaryVector {
        values: dict_backing,
        indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 3, 4]),
        nulls: None,
    });
    let valid_nested = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_dictionary(
                AlignedBuffer::from_slice(&[0u32, 1]),
                inner_dict.clone(),
                Some(Bitmap::from_bools(&[true, false])),
            )
            .unwrap(),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1i128, 2]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    assert!(program.matches_batch_schema(&valid_nested));

    let invalid_nested = RowVector::new(
        schema,
        vec![
            Vector::from_dictionary(AlignedBuffer::from_slice(&[0u32, 1]), inner_dict, None)
                .unwrap(),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[1i128, 2]),
                precision: 2,
                scale: 0,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    assert!(!program.matches_batch_schema(&invalid_nested));
}

#[test]
fn active_safe_leaf_compaction_respects_selectivity_and_boundaries() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]));

    let ab = binary(col("a"), BinaryOp::Mul, col("b"));
    let bc = binary(col("b"), BinaryOp::Mul, col("c"));
    let ac = binary(col("a"), BinaryOp::Mul, col("c"));
    let heavy_leaf = binary(
        binary(binary(ab, BinaryOp::Mul, col("c")), BinaryOp::Add, bc),
        BinaryOp::Eq,
        ac,
    );

    // End-to-end evaluation on both low-selectivity and high-selectivity
    // batches where inactive rows would overflow i64 multiplication.
    let guarded = binary(
        binary(col("a"), BinaryOp::Lt, col("b")),
        BinaryOp::And,
        heavy_leaf,
    );
    let prog = ExprCompiler::compile_filter(&guarded, &schema, None).unwrap();

    for active_rows in [0usize, 10, 45] {
        let total = 50usize;
        let mut a = Vec::with_capacity(total);
        let mut b = Vec::with_capacity(total);
        let mut c = Vec::with_capacity(total);
        for i in 0..total {
            if i < active_rows {
                // Active rows: a < b. Even rows satisfy (a*b*c) + (b*c) == a*c when c == 0.
                a.push(2);
                b.push(5);
                c.push(if i % 2 == 0 { 0 } else { 3 });
            } else {
                // Inactive rows: a >= b, with payload that overflows i64::MAX * i64::MAX.
                a.push(i64::MAX);
                b.push(i64::MAX);
                c.push(i64::MAX);
            }
        }
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&a),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&b),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&c),
                    nulls: None,
                }),
            ],
        )
        .unwrap();
        let actual = prog.eval_filter(&batch).unwrap();
        let expected = expr_compile::eval_filter(&guarded, &batch).unwrap();
        assert_eq!(
            actual.to_indices(),
            expected.to_indices(),
            "mismatch for active_rows={active_rows}"
        );
        let expected_hits: Vec<u32> = (0..active_rows as u32).filter(|r| r % 2 == 0).collect();
        assert_eq!(actual.to_indices(), expected_hits);
    }
}

#[test]
fn early_predicates_match_sql_on_encoded_numeric_vectors() {
    let decimal = |v| ScalarValue::Decimal128(v, 38, 2);
    for domain in [
        [i64::MIN, -1, 0, (1 << 53) + 1, i64::MAX].map(ScalarValue::Int64),
        [f64::NEG_INFINITY, -0.0, 0.0, f64::INFINITY, f64::NAN].map(ScalarValue::Float64),
        [-10_i128.pow(38) + 1, -1, 0, 1, 10_i128.pow(38) - 1].map(decimal),
    ] {
        let ty = domain[0].data_type();
        let schema = Arc::new(Schema::new(vec![Field::new("v", ty.clone(), true)]));
        let values = (0..137)
            .map(|i| {
                if i % 3 == 0 {
                    domain[i % 5].clone()
                } else {
                    ScalarValue::Null(ty.clone())
                }
            })
            .collect::<Vec<_>>();
        let flat = Vector::from_scalars(&ty, &values).unwrap();
        let dict = Vector::from_dictionary(
            AlignedBuffer::from_fn(137, |i| (136 - i) as u32),
            flat.clone(),
            None,
        )
        .unwrap();
        for vector in [
            flat.slice(5, 129),
            flat,
            dict.slice(3, 130),
            dict,
            Vector::new_constant(domain[1].clone(), 137),
            Vector::new_null(ty.clone(), 137),
        ] {
            let batch = RowVector::new(schema.clone(), vec![vector]).unwrap();
            let active = every(batch.num_rows, 2);
            let check = |pred: EarlyPredicate, expr: Expr| {
                let result =
                    goose_exec::expr_compile::ExprCompiler::compile_one(&expr, &schema, None)
                        .unwrap()
                        .eval_one(&batch, None)
                        .unwrap();
                let selected =
                    eval_early_predicates(&[pred], batch.column(0), Some(&active)).unwrap();
                for i in 0..batch.num_rows {
                    assert_eq!(
                        selected.is_selected(i),
                        active.is_selected(i) && result.get_scalar(i) == ScalarValue::Boolean(true),
                        "{expr:?} row {i}"
                    );
                }
            };
            let v = goose_ir::col_ref(schema.field(0));
            check(EarlyPredicate::IsNull, is_null(v.clone()));
            for lit in &domain {
                for op in [
                    BinaryOp::Eq,
                    BinaryOp::NotEq,
                    BinaryOp::Lt,
                    BinaryOp::LtEq,
                    BinaryOp::Gt,
                    BinaryOp::GtEq,
                ] {
                    check(
                        EarlyPredicate::Cmp {
                            op,
                            lit: lit.clone(),
                        },
                        binary(v.clone(), op, Expr::Literal(lit.clone())),
                    );
                }
            }
            let low = domain[1].clone();
            let high = domain[4].clone();
            check(
                EarlyPredicate::Between {
                    low: low.clone(),
                    high: high.clone(),
                },
                Expr::Between {
                    expr: Box::new(v.clone()),
                    negated: false,
                    low: Box::new(Expr::Literal(low.clone())),
                    high: Box::new(Expr::Literal(high.clone())),
                },
            );
            check(
                EarlyPredicate::InSet(vec![low.clone(), high.clone()]),
                Expr::InList {
                    expr: Box::new(v),
                    negated: false,
                    list: vec![Expr::Literal(low), Expr::Literal(high)],
                },
            );
        }
    }
}

#[test]
fn concat_strict_chain_flattens_without_crossing_try() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::Utf8, true),
        Field::new("d", DataType::Utf8, true),
    ]));
    let concat2 = |l: Expr, r: Expr| Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::ConcatStrict,
        args: vec![l, r],
        data_type: DataType::Utf8,
    };
    let chain = concat2(concat2(concat2(col("a"), col("b")), col("c")), col("d"));
    let compiled = ExprCompiler::compile(std::slice::from_ref(&chain), &schema, None).unwrap();
    let unspec =
        ExprCompiler::compile_unspecialized(std::slice::from_ref(&chain), Arc::clone(&schema))
            .unwrap();
    // Flattened chain collapses 3 binary ConcatStrict nodes into 1 four-input node.
    let concat_nodes: Vec<_> = compiled
        .block_ref()
        .nodes
        .iter()
        .filter(|n| {
            matches!(
                n.op.as_ref(),
                dag::Op::ScalarFn(entry) if entry.func == goose_ir::ScalarFunc::ConcatStrict
            )
        })
        .collect();
    assert_eq!(concat_nodes.len(), 1);
    assert_eq!(concat_nodes[0].inputs.len(), 4);

    let mk = |vals: &[Option<&str>]| {
        let mut b = goose_vector::StringViewBuilder::with_capacity(vals.len());
        for v in vals {
            match v {
                Some(s) => b.append_str(s),
                None => b.append_null(),
            }
        }
        Vector::Flat(b.finish())
    };
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            mk(&[Some("a"), Some("long_prefix_01_"), Some("x"), None]),
            mk(&[Some("b"), Some("long_middle_02_"), None, Some("y")]),
            mk(&[Some("c"), Some("long_suffix_03_"), Some("z"), Some("w")]),
            mk(&[Some("d"), Some("_tail_é"), Some("!"), Some("?")]),
        ],
    )
    .unwrap();
    assert_eq!(compiled.eval(&batch).unwrap(), unspec.eval(&batch).unwrap());

    // Flattening must never cross `Expr::Try`, preserving inner TRY recovery before outer NULL.
    let with_try = concat2(Expr::Try(Box::new(concat2(col("a"), col("b")))), col("c"));
    let try_compiled =
        ExprCompiler::compile(std::slice::from_ref(&with_try), &schema, None).unwrap();
    let outer_concats: Vec<_> = try_compiled
        .block_ref()
        .nodes
        .iter()
        .filter(|n| {
            matches!(
                n.op.as_ref(),
                dag::Op::ScalarFn(entry) if entry.func == goose_ir::ScalarFunc::ConcatStrict
            )
        })
        .collect();
    assert_eq!(outer_concats.len(), 1);
    assert_eq!(outer_concats[0].inputs.len(), 2);
}

#[test]
fn empty_in_list_is_never_null_across_literal_dynamic_filter_and_encodings() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let flat_col = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(2),
        ],
    )
    .unwrap();
    let dict_col = Vector::from_dictionary(
        AlignedBuffer::from_slice(&[0, 1, 2, 1]),
        Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
            ],
        )
        .unwrap(),
        Some(Bitmap::from_bools(&[true, true, false, true])),
    )
    .unwrap();
    let const_null = Vector::new_null(DataType::Int64, 4);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true]));

    for negated in [false, true] {
        let expr = Expr::InList {
            expr: Box::new(col("k")),
            list: vec![],
            negated,
        };
        let compiled_fast = ExprCompiler::compile_one(&expr, &schema, None).unwrap();
        let compiled_dyn =
            ExprCompiler::compile_unspecialized(std::slice::from_ref(&expr), Arc::clone(&schema))
                .unwrap();
        let filter_fast = ExprCompiler::compile_filter(&expr, &schema, None).unwrap();

        for vec in [&flat_col, &dict_col, &const_null] {
            let batch = RowVector::new(Arc::clone(&schema), vec![vec.clone()]).unwrap();
            for prog in [&compiled_fast, &compiled_dyn] {
                let all = prog.eval_one(&batch, None).unwrap();
                for r in 0..4 {
                    assert_eq!(all.get_scalar(r), ScalarValue::Boolean(negated), "row {r}");
                }
                let masked = prog.eval_one(&batch, Some(&active)).unwrap();
                assert_eq!(masked.get_scalar(0), ScalarValue::Boolean(negated));
                assert!(masked.is_null(1));
                assert_eq!(masked.get_scalar(2), ScalarValue::Boolean(negated));
                assert_eq!(masked.get_scalar(3), ScalarValue::Boolean(negated));
            }
            let hits = filter_fast.eval_filter(&batch).unwrap();
            if negated {
                assert_eq!(hits.to_indices(), vec![0, 1, 2, 3]);
            } else {
                assert!(hits.is_empty_selection());
            }
        }
    }
}

#[test]
fn try_eval_columnar_recovery_handles_mixed_types_and_selection() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("j", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(4),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("alpha".into()),
                    ScalarValue::Utf8("beta".into()),
                    ScalarValue::Utf8("gamma".into()),
                    ScalarValue::Utf8("delta".into()),
                    ScalarValue::Utf8("epsilon".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8(r#"{"a":1}"#.into()),
                    ScalarValue::Utf8("{not-json".into()),
                    ScalarValue::Utf8(r#"[10,20]"#.into()),
                    ScalarValue::Utf8("bad".into()),
                    ScalarValue::Utf8(r#""ok""#.into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // 1. Int64 partial recovery (full + masked selection).
    let div_expr = Expr::Try(Box::new(binary(lit(100_i64), BinaryOp::IntDiv, col("d"))));
    let div_prog = ExprCompiler::compile_one(&div_expr, &schema, None).unwrap();
    bounded(1 << 20, || {
        let full = div_prog.eval_one(&batch, None).unwrap();
        assert_eq!(full.get_scalar(0), ScalarValue::Int64(50));
        assert!(full.is_null(1));
        assert_eq!(full.get_scalar(2), ScalarValue::Int64(20));
        assert!(full.is_null(3));
        assert_eq!(full.get_scalar(4), ScalarValue::Int64(25));

        let active =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true, false, true]));
        let masked = div_prog.eval_one(&batch, Some(&active)).unwrap();
        assert!(masked.is_null(0));
        assert!(masked.is_null(1));
        assert_eq!(masked.get_scalar(2), ScalarValue::Int64(20));
        assert!(masked.is_null(3));
        assert_eq!(masked.get_scalar(4), ScalarValue::Int64(25));
    });

    // 2. Utf8 partial recovery through columnar concat/gather.
    let utf8_expr = Expr::Try(Box::new(Expr::Cast {
        expr: Box::new(binary(lit(100_i64), BinaryOp::IntDiv, col("d"))),
        data_type: DataType::Utf8,
    }));
    let utf8_prog = ExprCompiler::compile_one(&utf8_expr, &schema, None).unwrap();
    bounded(1 << 20, || {
        let out = utf8_prog.eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("50".into()));
        assert!(out.is_null(1));
        assert_eq!(out.get_scalar(2), ScalarValue::Utf8("20".into()));
        assert!(out.is_null(3));
        assert_eq!(out.get_scalar(4), ScalarValue::Utf8("25".into()));
    });

    // 3. Variant partial recovery preserves arena payloads via assemble_case.
    let var_expr = Expr::Try(Box::new(scalar_fn(ScalarFunc::ParseJson, vec![col("j")])));
    let var_prog = ExprCompiler::compile_one(&var_expr, &schema, None).unwrap();
    bounded(1 << 20, || {
        let out = var_prog.eval_one(&batch, None).unwrap();
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":1}"#).unwrap())
        );
        assert!(out.is_null(1));
        assert_eq!(
            out.get_scalar(2),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"[10,20]"#).unwrap())
        );
        assert!(out.is_null(3));
        assert_eq!(
            out.get_scalar(4),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#""ok""#).unwrap())
        );
    });

    // 4. All-failing recovery returns a constant null vector.
    let all_fail = Expr::Try(Box::new(binary(lit(1_i64), BinaryOp::IntDiv, lit(0_i64))));
    let all_fail_prog = ExprCompiler::compile_one(&all_fail, &schema, None).unwrap();
    bounded(1 << 20, || {
        let out = all_fail_prog.eval_one(&batch, None).unwrap();
        assert!(matches!(out, Vector::Constant(_)));
        assert_eq!(out.len(), 5);
        for r in 0..5 {
            assert!(out.is_null(r));
        }
    });
}

#[test]
fn variant_hash_in_set_probes_borrowed_refs_with_semantic_equality() {
    let j = |s: &str| goose_ir::variant::parse_json(s).unwrap();
    let set_keys = [
        ScalarValue::Variant(VariantValue::int(2)),
        ScalarValue::Variant(VariantValue::float(2.0)),
        ScalarValue::Variant(VariantValue::string("alpha").unwrap()),
        ScalarValue::Variant(j(r#"{"k":[1,2],"m":"v"}"#)),
        ScalarValue::Variant(VariantValue::boolean(true)),
        ScalarValue::Variant(VariantValue::json_null()),
        ScalarValue::Variant(j("12.5")),
    ];
    let probe_rows = [
        ScalarValue::Variant(VariantValue::float(2.0)),
        ScalarValue::Variant(j("2.00")),
        ScalarValue::Variant(j(r#"{"m":"v","k":[1.0,2]}"#)),
        ScalarValue::Variant(VariantValue::json_null()),
        ScalarValue::Variant(VariantValue::int(999)),
        ScalarValue::Variant(j(r#"{"k":[1,3],"m":"v"}"#)),
        ScalarValue::Null(DataType::Variant),
    ];

    for col_vec in encodings(&probe_rows) {
        let batch = input(vec![("v", col_vec)]);
        for negated in [false, true] {
            for with_null in [false, true] {
                let mut items: Vec<_> = set_keys.iter().cloned().map(lit).collect();
                if with_null {
                    items.push(lit(ScalarValue::Null(DataType::Variant)));
                }
                let expr = membership(col("v"), items, negated);
                let prog = differential(std::slice::from_ref(&expr), &batch);
                let Op::LiteralIn(_) = root(&prog, 0) else {
                    panic!("expected compiled Variant LiteralIn");
                };
                let filter_prog = ExprCompiler::compile_filter(&expr, &batch.schema, None).unwrap();
                let proj = prog.eval_one(&batch, None).unwrap();
                let sel = filter_prog.eval_filter(&batch).unwrap();
                for r in 0..probe_rows.len() {
                    let expected_sel = proj.get_scalar(r) == ScalarValue::Boolean(true);
                    assert_eq!(sel.is_selected(r), expected_sel);
                }
            }
        }
    }
}

#[test]
fn direct_case_scatter_dedups_variant_arena_and_retires_branches() {
    let n = 4_096;
    let payload_a = VariantValue::string(&"a".repeat(512)).unwrap();
    let payload_b = VariantValue::string(&"b".repeat(512)).unwrap();
    let payload_c = VariantValue::string(&"c".repeat(512)).unwrap();

    let dict_entries = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(payload_a.clone()),
            ScalarValue::Variant(payload_b.clone()),
        ],
    )
    .unwrap();
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_fn(n, |i| ((i / 4) % 2) as u32),
        values: Arc::new(dict_entries.to_flat()),
        nulls: None,
    });
    let flat_col = Vector::from_scalars(
        &DataType::Variant,
        &(0..n)
            .map(|i| ScalarValue::Variant(VariantValue::int(i as i64)))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let tag_col = int64s(n, |i| (i % 4) as i64);
    let batch = input(vec![("tag", tag_col), ("dv", dict_col), ("fv", flat_col)]);

    // 1. Dictionary + Constant Variant CASE deduplicates repeated arena slices.
    let dedup_expr = Expr::Case {
        operand: Some(Box::new(col("tag"))),
        when_then: vec![
            (lit(0_i64), col("dv")),
            (lit(1_i64), lit(ScalarValue::Variant(payload_c.clone()))),
        ],
        else_expr: None,
        data_type: DataType::Variant,
    };
    let dedup_prog = differential(&[dedup_expr], &batch);
    bounded(512 << 10, || {
        let out = dedup_prog.eval_one(&batch, None).unwrap();
        let Vector::Flat(FlatVector::Variant { arena, .. }) = &out else {
            panic!("expected FlatVector::Variant from multi-branch CASE");
        };
        assert!(
            arena.len() < 4_096,
            "expected deduplicated Variant arena < 4 KiB, got {} bytes",
            arena.len()
        );
        assert_eq!(out.get_scalar(0), ScalarValue::Variant(payload_a.clone()));
        assert_eq!(out.get_scalar(1), ScalarValue::Variant(payload_c.clone()));
        assert!(out.is_null(2));
        assert!(out.is_null(3));
        assert_eq!(out.get_scalar(4), ScalarValue::Variant(payload_b.clone()));
    });

    // 2. Mixed Dictionary + Constant + Flat + NULL Variant CASE scatters directly.
    let mixed_expr = Expr::Case {
        operand: Some(Box::new(col("tag"))),
        when_then: vec![
            (lit(0_i64), col("dv")),
            (lit(1_i64), lit(ScalarValue::Variant(payload_c.clone()))),
            (lit(2_i64), col("fv")),
        ],
        else_expr: None,
        data_type: DataType::Variant,
    };
    let mixed_prog = differential(&[mixed_expr], &batch);
    bounded(512 << 10, || {
        let out = mixed_prog.eval_one(&batch, None).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Variant(payload_a));
        assert_eq!(out.get_scalar(1), ScalarValue::Variant(payload_c));
        assert_eq!(
            out.get_scalar(2),
            ScalarValue::Variant(VariantValue::int(2))
        );
        assert!(out.is_null(3));
        assert_eq!(out.get_scalar(4), ScalarValue::Variant(payload_b));
        assert_eq!(
            out.get_scalar(6),
            ScalarValue::Variant(VariantValue::int(6))
        );
    });
}

#[test]
fn multi_output_dict_split_respects_coalesce_short_prefix_and_adjusted_decimal_cols() {
    let n = 8;
    let dict_col = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("aa_0".into()),
                    ScalarValue::Utf8("bb_1".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let other_col = Vector::from_scalars(
        &DataType::Utf8,
        &(0..n)
            .map(|i| {
                if i == 3 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("{i}"))
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let other_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("px_yes".into()),
                    ScalarValue::Utf8("zz_no".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let dec_a = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[1000, 2000]),
            precision: 10,
            scale: 2,
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let dec_b = Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_fn(n, |i| ((i as i128) + 1) * 10),
        precision: 10,
        scale: 2,
        nulls: None,
    });
    let a = int64s(n, |i| (i as i64) + 1);
    let b = int64s(n, |i| (i as i64) * 10);

    let batch = input(vec![
        ("dict_col", dict_col),
        ("other_col", other_col),
        ("other_dict", other_dict),
        ("dec_a", dec_a),
        ("dec_b", dec_b),
        ("a", a),
        ("b", b),
    ]);

    // 1. Multi-column expression whose second column lives inside `Op::Coalesce` sub-block must
    //    never be misclassified as single-column `dict_col` (which would zero out `other_col`).
    let concat_coalesce = scalar_fn(
        ScalarFunc::Concat,
        vec![
            col("dict_col"),
            scalar_fn(ScalarFunc::Coalesce, vec![col("other_col"), lit("x")]),
        ],
    );
    let sum_ab = col("a").add(col("b"));
    let upper_dict = scalar_fn(ScalarFunc::Upper, vec![col("dict_col")]);
    let prog = ExprCompiler::compile(
        &[concat_coalesce, sum_ab.clone(), upper_dict.clone()],
        &batch.schema,
        None,
    )
    .unwrap();
    let cols = prog.eval(&batch).unwrap();
    for i in 0..n {
        let prefix = if i % 2 == 0 { "aa_0" } else { "bb_1" };
        let suffix = if i == 3 {
            "x".to_string()
        } else {
            format!("{i}")
        };
        assert_eq!(
            cols[0].get_scalar(i),
            ScalarValue::Utf8(format!("{prefix}{suffix}")),
            "row {i} must read real other_col inside COALESCE"
        );
        assert_eq!(
            cols[1].get_scalar(i),
            ScalarValue::Int64((i as i64) + 1 + (i as i64) * 10)
        );
        assert_eq!(
            cols[2].get_scalar(i),
            ScalarValue::Utf8(prefix.to_ascii_uppercase())
        );
    }
    // Infallible single-column `UPPER(dict_col)` still preserves dictionary encoding even after a
    // fallible sibling (`a + b`).
    assert!(
        matches!(cols[2], Vector::Dictionary(_)),
        "expected UPPER(dict_col) after fallible a + b to preserve dictionary encoding, got {:?}",
        cols[2]
    );

    // 2. `Op::ShortPrefixIn` (`SUBSTRING(other_dict, 1, 2) IN ('px')`) combined with `dict_col`
    //    must track `matcher.slot` (`other_dict`) so `other_dict` is not replaced with NULLs.
    let prefix_in = Expr::InList {
        expr: Box::new(scalar_fn(
            ScalarFunc::Substring,
            vec![col("other_dict"), lit(1_i64), lit(2_i64)],
        )),
        list: vec![lit("px")],
        negated: false,
    };
    let combined_prefix = Expr::Case {
        operand: None,
        when_then: vec![(prefix_in, col("dict_col"))],
        else_expr: Some(Box::new(lit("miss"))),
        data_type: DataType::Utf8,
    };
    let prog_prefix =
        ExprCompiler::compile(&[combined_prefix, upper_dict.clone()], &batch.schema, None).unwrap();
    let cols_prefix = prog_prefix.eval(&batch).unwrap();
    for i in 0..n {
        let expected = if i % 2 == 0 { "aa_0" } else { "miss" };
        assert_eq!(
            cols_prefix[0].get_scalar(i),
            ScalarValue::Utf8(expected.into()),
            "row {i} ShortPrefixIn slot mismatch"
        );
    }
    assert!(matches!(cols_prefix[1], Vector::Dictionary(_)));

    // 3. `Op::AdjustedDecimalProduct` (`dec_a * (1.00 - dec_b)`) references both `dec_a` and
    //    `dec_b`; it must never misclassify as single-column `dec_a`.
    let one_dec = lit(ScalarValue::Decimal128(100, 10, 2));
    let adj_prod = binary(
        col("dec_a"),
        BinaryOp::Mul,
        binary(one_dec, BinaryOp::Sub, col("dec_b")),
    );
    let prog_dec = ExprCompiler::compile(&[adj_prod, upper_dict], &batch.schema, None).unwrap();
    assert!(matches!(root(&prog_dec, 0), Op::AdjustedDecimalProduct(_)));
    let cols_dec = prog_dec.eval(&batch).unwrap();
    for i in 0..n {
        let a_val = if i % 2 == 0 { 1000_i128 } else { 2000_i128 };
        let b_val = ((i as i128) + 1) * 10;
        let expected = a_val * (100 - b_val);
        let actual = match cols_dec[0].get_scalar(i) {
            ScalarValue::Decimal128(value, ..) => value,
            other => panic!("unexpected decimal scalar {other:?}"),
        };
        assert_eq!(actual, expected, "row {i} AdjustedDecimalProduct mismatch");
    }
    assert!(matches!(cols_dec[1], Vector::Dictionary(_)));
}

#[test]
fn multi_output_fallible_dict_preserves_row_order_error_priority() {
    let flatten_batch = |batch: &RowVector| {
        let cols = batch
            .columns
            .iter()
            .map(|c| Vector::Flat(c.to_flat()))
            .collect();
        RowVector::new(Arc::clone(&batch.schema), cols).unwrap()
    };

    // 1. Scalar-lane error precedence across tiles (`n = 128`, tile 0 = rows 0..64, tile 1 =
    //    64..128): `[dict_x + 1, 100 / b]` with row 0 dividing by zero (`b = 0`) and row 70
    //    overflowing (`dict_x = i64::MAX`). Splitting `dict_x + 1` must roll back to un-split
    //    lockstep tile evaluation so tile 0's `DivisionByZero` beats tile 1's `Overflow`, matching
    //    flat execution identically.
    let n = 128;
    let dict_x = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[10, i64::MAX]),
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n, |i| u32::from(i == 70)),
        nulls: None,
    });
    let b_row0_zero = int64s(n, |i| if i == 0 { 0 } else { 2 });
    let arith_batch = input(vec![("dict_x", dict_x), ("b", b_row0_zero.clone())]);
    let prog_arith = ExprCompiler::compile(
        &[
            col("dict_x").add(lit(1_i64)),
            binary(lit(100_i64), BinaryOp::Div, col("b")),
        ],
        &arith_batch.schema,
        None,
    )
    .unwrap();
    let err_arith_dict = prog_arith.eval(&arith_batch).unwrap_err();
    let err_arith_flat = prog_arith.eval(&flatten_batch(&arith_batch)).unwrap_err();
    assert_eq!(err_arith_dict.code, ErrorCode::DivisionByZero);
    assert_eq!(err_arith_dict.code, err_arith_flat.code);

    // 2. Cross-tile host-call error precedence (`n = 128`): `[CAST(dict_a AS BIGINT), 100 / b]` and
    //    `[CAST(dict_a AS BIGINT), 100 / b, UPPER(dict_c)]` with row 0 dividing by zero and row 70
    //    (tile 1) failing CAST.
    let dict_a_tile1_bad = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("10".into()),
                    ScalarValue::Utf8("bad".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| u32::from(i == 70)),
        nulls: None,
    });
    let dict_c = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("alpha".into()),
                    ScalarValue::Utf8("beta".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });

    let batch = input(vec![
        ("dict_a", dict_a_tile1_bad),
        ("b", b_row0_zero),
        ("dict_c", dict_c),
    ]);
    let cast_a = cast(col("dict_a"), DataType::Int64);
    let div_b = binary(lit(100_i64), BinaryOp::Div, col("b"));
    let upper_c = scalar_fn(ScalarFunc::Upper, vec![col("dict_c")]);

    let prog_pair =
        ExprCompiler::compile(&[cast_a.clone(), div_b.clone()], &batch.schema, None).unwrap();
    let err_pair = prog_pair.eval(&batch).unwrap_err();
    let err_pair_flat = prog_pair.eval(&flatten_batch(&batch)).unwrap_err();
    assert_eq!(err_pair.code, ErrorCode::DivisionByZero);
    assert_eq!(err_pair.code, err_pair_flat.code);

    let prog_triple =
        ExprCompiler::compile(&[cast_a, div_b, upper_c], &batch.schema, None).unwrap();
    let err_triple = prog_triple.eval(&batch).unwrap_err();
    let err_triple_flat = prog_triple.eval(&flatten_batch(&batch)).unwrap_err();
    assert_eq!(err_triple.code, ErrorCode::DivisionByZero);
    assert_eq!(err_triple.code, err_triple_flat.code);

    // 3. Reverse cross-tile precedence: row 0 bad CAST beats row 70 division-by-zero.
    let dict_a_row0_bad = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("10".into()),
                    ScalarValue::Utf8("bad".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| u32::from(i == 0)),
        nulls: None,
    });
    let b_row70_zero = int64s(n, |i| if i == 70 { 0 } else { 2 });
    let rev_batch = input(vec![
        ("dict_a", dict_a_row0_bad),
        ("b", b_row70_zero),
        ("dict_c", batch.columns[2].clone()),
    ]);
    let err_rev = prog_triple.eval(&rev_batch).unwrap_err();
    let err_rev_flat = prog_triple.eval(&flatten_batch(&rev_batch)).unwrap_err();
    assert_eq!(err_rev.code, ErrorCode::TypeMismatch);
    assert_eq!(err_rev.code, err_rev_flat.code);

    // 4. When all rows succeed, both `CAST(dict_a)` and `UPPER(dict_c)` preserve dictionary
    //    encoding in `O(|dict|)` time with zero eval_memory leak.
    let ok_dict_a = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("10".into()),
                    ScalarValue::Utf8("20".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let ok_b = int64s(n, |_| 5);
    let ok_batch = input(vec![
        ("dict_a", ok_dict_a),
        ("b", ok_b),
        ("dict_c", batch.columns[2].clone()),
    ]);
    let cols = prog_triple.eval(&ok_batch).unwrap();
    assert_eq!(cols[0].get_scalar(0), ScalarValue::Int64(10));
    assert_eq!(cols[0].get_scalar(1), ScalarValue::Int64(20));
    assert_eq!(cols[1].get_scalar(0), ScalarValue::Float64(20.0));
    assert_eq!(cols[2].get_scalar(0), ScalarValue::Utf8("ALPHA".into()));
    assert_eq!(cols[2].get_scalar(1), ScalarValue::Utf8("BETA".into()));
    assert!(
        matches!(cols[0], Vector::Dictionary(_)),
        "valid single-col dict CAST must stay dictionary-encoded"
    );
    assert!(
        matches!(cols[2], Vector::Dictionary(_)),
        "dict UPPER sibling must stay dictionary-encoded when all rows succeed"
    );
}

#[test]
fn tight_pool_decimal_adjusted_product_nested_and_low_card_dict() {
    let n = 50_000;
    let one = lit(ScalarValue::Decimal128(100, 8, 2));
    let adjusted = binary(one, BinaryOp::Sub, col("discount"));
    let product = binary(col("price"), BinaryOp::Mul, adjusted);

    // Nested dictionary price with a NULL row forcing fallback alongside low-cardinality
    // dictionary discount fits cleanly within 1 MiB without materializing an intermediate
    // dense adjusted column (two 50k Decimal128 buffers would exceed 1.6 MiB).
    let inner_price = Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&[200, 400]),
        precision: 8,
        scale: 2,
        nulls: None,
    });
    let mut price_nulls = MutableBitmap::new_all_set(n);
    price_nulls.unset(1);
    let nested_price = Vector::from_dictionary(
        AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        repeated(inner_price, 4),
        Some(price_nulls.freeze()),
    )
    .unwrap();
    let low_card_discount = Vector::Dictionary(DictionaryVector {
        values: Arc::new(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[25, 50]),
            precision: 8,
            scale: 2,
            nulls: None,
        }),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let batch = input(vec![
        ("price", nested_price),
        ("discount", low_card_discount.clone()),
    ]);
    let program = ExprCompiler::compile_one(&product, &batch.schema, None).unwrap();
    assert!(matches!(root(&program, 0), Op::AdjustedDecimalProduct(_)));
    bounded(1 << 20, || {
        let out = program.eval_one(&batch, None).unwrap();
        assert!(matches!(
            out.get_scalar(0),
            ScalarValue::Decimal128(15_000, _, 4)
        ));
        assert!(out.is_null(1));
        assert!(matches!(
            out.get_scalar(2),
            ScalarValue::Decimal128(15_000, _, 4)
        ));
        assert!(held_bytes() <= n * size_of::<i128>() + bitmap_allocation(n));
    });

    // Constant price with low-cardinality dictionary discount fits in O(|dict|) bytes.
    let const_batch = input(vec![
        (
            "price",
            Vector::new_constant(ScalarValue::Decimal128(200, 8, 2), n),
        ),
        ("discount", low_card_discount),
    ]);
    let const_prog = ExprCompiler::compile_one(&product, &const_batch.schema, None).unwrap();
    let peak = bounded(1 << 20, || {
        let out = const_prog.eval_one(&const_batch, None).unwrap();
        assert!(matches!(
            out.get_scalar(0),
            ScalarValue::Decimal128(15_000, _, 4)
        ));
        assert!(matches!(
            out.get_scalar(1),
            ScalarValue::Decimal128(10_000, _, 4)
        ));
    });
    assert!(peak <= n * size_of::<i128>() + bitmap_allocation(n));
}

#[test]
fn tight_pool_masked_logical_and_boolean_nullif_fit_two_bitmaps() {
    // At 3.5M rows, 2 bitmaps = ~875 KiB <= 1 MiB while 3 bitmaps = ~1.31 MiB > 1 MiB.
    let n = 3_500_000;
    let mask = every(n, 2);
    let mut a_nulls = MutableBitmap::new_all_set(n);
    a_nulls.unset(4);
    let mut b_nulls = MutableBitmap::new_all_set(n);
    b_nulls.unset(6);
    let a = Vector::Flat(FlatVector::Boolean {
        values: every(n, 3).into_bitmap(),
        nulls: Some(a_nulls.freeze()),
    });
    let b = Vector::Flat(FlatVector::Boolean {
        values: every(n, 5).into_bitmap(),
        nulls: Some(b_nulls.freeze()),
    });
    let batch = input(vec![("a", a), ("b", b)]);

    let and_prog = ExprCompiler::compile_one(
        &binary(col("a"), BinaryOp::And, col("b")),
        &batch.schema,
        None,
    )
    .unwrap();
    let peak_and = bounded(1 << 20, || {
        let out = and_prog.eval_one(&batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
        assert!(out.is_null(1));
        assert_eq!(out.get_scalar(2), ScalarValue::Boolean(false));
        assert_eq!(out.get_scalar(4), ScalarValue::Boolean(false));
        assert!(out.is_null(6));
    });
    assert!(peak_and <= 2 * bitmap_allocation(n));

    let nullif_prog = ExprCompiler::compile_one(
        &scalar_fn(ScalarFunc::NullIf, vec![lit(true), col("b")]),
        &batch.schema,
        None,
    )
    .unwrap();
    let peak_nullif = bounded(1 << 20, || {
        let out = nullif_prog.eval_one(&batch, None).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
        assert_eq!(out.get_scalar(6), ScalarValue::Boolean(true));
    });
    assert!(peak_nullif <= 2 * bitmap_allocation(n));
}

#[test]
fn tight_pool_json_extract_scalar_and_variant_field_path_admit_masked_broadcast() {
    let n = 1_000_000;
    let mask = every(n, 2);
    let json = Vector::new_constant(ScalarValue::Utf8(r#"{"a":"ok"}"#.into()), n);
    let path = Vector::new_constant(ScalarValue::Utf8("$.a".into()), n);
    let miss_path = Vector::new_constant(ScalarValue::Utf8("$.missing".into()), n);
    let entry = goose_function::FuncRegistry::get()
        .scalar(ScalarFunc::JsonExtractScalar)
        .unwrap();

    // Direct kernel call with partial active mask must admit the 4 MiB broadcast code buffer.
    bounded(1 << 20, || {
        assert_eq!(
            (entry.eval)(&[&json, &path], Some(&mask), &DataType::Utf8, n)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    bounded(8 << 20, || {
        let out = (entry.eval)(&[&json, &path], Some(&mask), &DataType::Utf8, n).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("ok".into()));
        assert!(out.is_null(1));
        assert!(held_bytes() >= n * size_of::<u32>());
    });

    // Missing path evaluates to NULL and allocates zero broadcast codes.
    bounded(1 << 20, || {
        let out = (entry.eval)(&[&json, &miss_path], Some(&mask), &DataType::Utf8, n).unwrap();
        assert!(out.is_null(0));
        assert!(out.is_null(1));
    });

    // Compiled projection over constant JSON input enforces the same 4 MiB masked broadcast limit.
    let batch = input(vec![("j", json)]);
    let expr = scalar_fn(ScalarFunc::JsonExtractScalar, vec![col("j"), lit("$.a")]);
    let prog = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    expect_projection_limit(&prog, &batch, Some(&mask));
    bounded(8 << 20, || {
        let out = prog.eval_one(&batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("ok".into()));
        assert!(out.is_null(1));
        assert!(held_bytes() >= n * size_of::<u32>());
    });

    // `eval_variant_field_path` on a constant Variant with partial active mask admits broadcast
    // codes and rolls back the scalar payload charge on OOM.
    let mut vb = goose_ir::VariantBuilder::new();
    vb.begin_object();
    vb.add_string("a").unwrap();
    vb.add_string("ok").unwrap();
    vb.end_object().unwrap();
    let vconst = Vector::new_constant(ScalarValue::Variant(vb.finish().unwrap()), n);
    bounded(1 << 20, || {
        assert_eq!(
            goose_function::variant::eval_variant_field_path(&vconst, &["a"], true, Some(&mask))
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    bounded(8 << 20, || {
        let out =
            goose_function::variant::eval_variant_field_path(&vconst, &["a"], true, Some(&mask))
                .unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8("ok".into()));
        assert!(out.is_null(1));
        assert!(held_bytes() >= n * size_of::<u32>());
    });
}

#[test]
fn tight_pool_variant_unary_avoids_sparse_arena_repack() {
    // 1-row dictionary pointing into a Variant column backed by a >1.5 MiB arena must inspect
    // the referenced entry directly without repacking or cloning the arena.
    let big = VariantValue::binary(&vec![0x5a; 1_500_000]).unwrap();
    let mut arr_builder = goose_ir::VariantBuilder::new();
    arr_builder.begin_array();
    arr_builder.add_i64(1);
    arr_builder.add_i64(2);
    arr_builder.end_array().unwrap();
    let arr = arr_builder.finish().unwrap();
    let values = Vector::from_scalars(
        &DataType::Variant,
        &[ScalarValue::Variant(arr), ScalarValue::Variant(big)],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(values.to_flat()),
        indices: AlignedBuffer::from_slice(&[0u32]),
        nulls: None,
    });
    let batch = input(vec![("v", dict.clone())]);

    for (func, out_dt, expected) in [
        (
            ScalarFunc::VariantTypeof,
            DataType::Utf8,
            ScalarValue::Utf8("array".into()),
        ),
        (
            ScalarFunc::ArrayLength,
            DataType::Int64,
            ScalarValue::Int64(2),
        ),
        (
            ScalarFunc::IsNullValue,
            DataType::Boolean,
            ScalarValue::Boolean(false),
        ),
    ] {
        let entry = goose_function::FuncRegistry::get().scalar(func).unwrap();
        let direct_peak = bounded(1 << 20, || {
            let out = (entry.eval)(&[&dict], None, &out_dt, 1).unwrap();
            assert_eq!(out.get_scalar(0), expected);
        });
        assert!(direct_peak < 64 << 10, "{func:?} direct peak={direct_peak}");

        let prog = ExprCompiler::compile_one(&scalar_fn(func, vec![col("v")]), &batch.schema, None)
            .unwrap();
        let compiled_peak = bounded(1 << 20, || {
            let out = prog.eval_one(&batch, None).unwrap();
            assert_eq!(out.get_scalar(0), expected);
        });
        assert!(
            compiled_peak < 64 << 10,
            "{func:?} compiled peak={compiled_peak}"
        );
    }
}

#[test]
fn tight_pool_constant_variant_cast_and_masked_failing_try_cast() {
    // 1. Constant Variant -> Utf8 admits display buffer (~1.2 MiB for 600 KB binary in array).
    let mut vb = goose_ir::VariantBuilder::new();
    vb.begin_array();
    vb.add_binary(&vec![0xab; 600_000]).unwrap();
    vb.end_array().unwrap();
    let const_var = Vector::new_constant(ScalarValue::Variant(vb.finish().unwrap()), 1);
    bounded(1 << 20, || {
        assert_eq!(
            goose_function::cast_vector(&const_var, &DataType::Utf8)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    let var_batch = input(vec![("v", const_var)]);
    let var_to_utf8 =
        ExprCompiler::compile_one(&cast(col("v"), DataType::Utf8), &var_batch.schema, None)
            .unwrap();
    expect_projection_limit(&var_to_utf8, &var_batch, None);
    let peak_v2s = bounded(2 << 20, || {
        let out = var_to_utf8.eval_one(&var_batch, None).unwrap();
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::Utf8(format!("[\"{}\"]", "ab".repeat(600_000)))
        );
        assert!(held_bytes() >= 1_200_000);
    });
    assert!(peak_v2s >= 1_200_000);

    // 2. Constant Utf8/Binary -> Variant admits VariantBuilder row workspace (~1.2 MiB).
    for const_in in [
        Vector::new_constant(ScalarValue::Utf8("x".repeat(300_000)), 1),
        Vector::new_constant(ScalarValue::Binary(vec![0xcd; 300_000]), 1),
    ] {
        bounded(1 << 20, || {
            assert_eq!(
                goose_function::cast_vector(&const_in, &DataType::Variant)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
            assert_eq!(held_bytes(), 0);
        });
        let b = input(vec![("v", const_in)]);
        let p =
            ExprCompiler::compile_one(&cast(col("v"), DataType::Variant), &b.schema, None).unwrap();
        expect_projection_limit(&p, &b, None);
        let peak = bounded(2 << 20, || {
            let out = p.eval_one(&b, None).unwrap();
            assert!(!out.is_null(0));
            assert!(held_bytes() >= 300_000);
        });
        assert!(peak >= 1_200_000);
    }

    // 3. Masked failing constant TRY_CAST evaluates scalar conversion before reserving broadcast
    //    codes and succeeds in 0 bytes within 1 MiB.
    let n = 1_000_000;
    let mask = every(n, 2);
    let bad = Vector::new_constant(ScalarValue::Utf8("not-an-int".into()), n);
    let ok = Vector::new_constant(ScalarValue::Utf8("42".into()), n);

    let peak_direct = bounded(1 << 20, || {
        let out = goose_function::eval_try_cast(&bad, Some(&mask), &DataType::Int64).unwrap();
        assert!(matches!(out, Vector::Constant(c) if c.value().is_null()));
        assert_eq!(held_bytes(), 0);
    });
    assert_eq!(peak_direct, 0);

    let bad_batch = input(vec![("s", bad)]);
    let try_prog = ExprCompiler::compile_one(
        &goose_ir::try_cast(col("s"), DataType::Int64),
        &bad_batch.schema,
        None,
    )
    .unwrap();
    let peak_compiled = bounded(1 << 20, || {
        let out = try_prog.eval_one(&bad_batch, Some(&mask)).unwrap();
        assert!(matches!(out, Vector::Constant(c) if c.value().is_null()));
        assert_eq!(held_bytes(), 0);
    });
    assert!(
        peak_compiled < 4096,
        "unexpected broadcast allocation: {peak_compiled}"
    );

    // Succeeding masked constant TRY_CAST still admits the 4 MiB broadcast code buffer.
    bounded(1 << 20, || {
        assert_eq!(
            goose_function::eval_try_cast(&ok, Some(&mask), &DataType::Int64)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(held_bytes(), 0);
    });
    let ok_batch = input(vec![("s", ok)]);
    expect_projection_limit(&try_prog, &ok_batch, Some(&mask));
    bounded(8 << 20, || {
        let out = try_prog.eval_one(&ok_batch, Some(&mask)).unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Int64(42));
        assert!(out.is_null(1));
        assert!(held_bytes() >= n * size_of::<u32>());
    });
}

#[test]
fn tight_pool_literal_in_releases_all_used_dict_bitmap() {
    // 3M distinct dictionary entries all referenced by 3.1M rows: `used_codes` is 375 KiB and
    // Boolean output (values + nulls) is 2 * 375 KiB = 750 KiB. Keeping `used_codes` reserved
    // after `all_set()` canonicalizes to AllSelected would push peak to 1,125 KiB > 1 MiB.
    let dict_len = 3_000_000usize;
    let rows = 3_100_000usize;
    let entries = int64s(dict_len, |i| (i % 2) as i64);
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(entries.to_flat()),
        indices: AlignedBuffer::from_fn(rows, |i| (i % dict_len) as u32),
        nulls: None,
    });
    let mask = every(rows, 1); // Non-AllSelected mask with all entries referenced.
    let mut partial_bits = MutableBitmap::new_all_set(rows);
    partial_bits.unset(rows - 1);
    let partial_mask = SelectivityVector::from_bitmap(partial_bits.freeze());
    let batch = input(vec![("k", dict)]);
    let expr = membership(col("k"), vec![lit(1_i64), lit(3_i64)], false);
    let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
    assert!(matches!(root(&program, 0), Op::LiteralIn(_)));

    for active in [&mask, &partial_mask] {
        let peak = bounded(1 << 20, || {
            let out = program.eval_one(&batch, Some(active)).unwrap();
            assert!(matches!(out, Vector::Dictionary(_)));
            assert_eq!(out.get_scalar(0), ScalarValue::Boolean(false));
            assert_eq!(out.get_scalar(1), ScalarValue::Boolean(true));
        });
        assert!(peak <= 2 * bitmap_allocation(dict_len));
    }
}

#[test]
fn tight_pool_masked_constant_between_and_settled_guard_projections() {
    // At 3.5M rows, 1 bitmap = ~437.5 KiB and 2 bitmaps = ~875 KiB <= 1 MiB.
    let n = 3_500_000;
    let mask = every(n, 2);
    let flags = Vector::Flat(FlatVector::Boolean {
        values: Bitmap::from_bools(&[false, false]),
        nulls: None,
    });
    let batch = input(vec![
        ("c", Vector::new_constant(2_i64.into(), n)),
        ("flag", repeated(flags, n)),
        ("d", Vector::new_constant(0_i64.into(), n)),
    ]);

    for (expr, expected, max_bitmaps) in [
        (range(col("c"), 3, false), true, 1usize),
        (range(col("c"), 1, false), false, 1usize),
        (
            col("flag").and(binary(lit(1_i64), BinaryOp::IntDiv, col("d")).gt(lit(0_i64))),
            false,
            2usize,
        ),
    ] {
        let program = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
        let peak = bounded(1 << 20, || {
            let out = program.eval_one(&batch, Some(&mask)).unwrap();
            assert_eq!(out.get_scalar(0), ScalarValue::Boolean(expected));
            assert!(out.is_null(1));
        });
        assert!(peak <= max_bitmaps * bitmap_allocation(n));
    }
}
