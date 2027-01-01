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
use std::sync::Arc;

use goose_exec::test_utils::ext::CompiledProgramTestExt;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn borrowed_keys_admit_literals_in_evaluation_order() {
    use goose_ir::BinaryOp;
    use goose_ir::ErrorCode;
    use goose_ir::ScalarFunc;
    use goose_ir::lit;

    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::new_constant(ScalarValue::Int64(0), 1),
            Vector::new_constant(ScalarValue::Utf8("a".into()), 1),
        ],
    )
    .unwrap();
    let keys = [
        goose_ir::binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
        goose_ir::scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("[ab]{10}")]),
    ];
    let programs = goose_exec::test_utils::operators::exchange::KeyPrograms::new(&keys, &schema)
        .with_pool(Some(&pool));
    assert_eq!(
        programs.eval(&keys, &batch).unwrap_err().code,
        ErrorCode::DivisionByZero
    );
    assert!(programs.shared.program.get().is_none());
    drop(programs);
    let literal = lit("x".repeat(2 << 20));
    let key = goose_ir::Expr::InList {
        expr: Box::new(col("s")),
        list: (0..32)
            .map(|i| lit(format!("{i}{}", "x".repeat(65536))))
            .collect(),
        negated: false,
    };
    for expr in [&literal, &key] {
        let keys = std::slice::from_ref(expr);
        let programs = goose_exec::test_utils::operators::exchange::KeyPrograms::new(keys, &schema)
            .with_pool(Some(&pool));
        assert_eq!(
            programs.eval(keys, &batch).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }
    let _scope = pool.enter_eval_memory_scope();
    assert_eq!(
        goose_exec::test_utils::expr_compile::eval_expr(&literal, &batch)
            .unwrap_err()
            .code,
        ErrorCode::MemoryLimitExceeded
    );
}

#[test]
fn bounded_exchange_routes_large_broadcast_and_preserves_bucket_order() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let by = goose_ir::Partitioning::Hash(vec![col("k")], 4);
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let compiled = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
        .with_pool(Some(&pool));
    let rr = Default::default();
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::new_constant(ScalarValue::Int64(42), 1_000_000)],
    )
    .unwrap();
    let out = compiled
        .partition_batch_compiled(batch, 4, &rr, &|| Ok(()))
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1.num_rows, 1_000_000);

    let batch = RowVector::new(
        schema,
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(100_000, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let expected =
        goose_exec::test_utils::operators::exchange::partition_batch(batch.clone(), &by, 4, &rr)
            .unwrap();
    let actual = compiled
        .partition_batch_compiled(batch, 4, &rr, &|| Ok(()))
        .unwrap();
    assert_eq!(actual, expected);
    drop(compiled);
    assert!(pool.peak_bytes() >= 100_000 * size_of::<u32>());
    assert!(pool.peak_bytes() <= 1 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

fn consecutive_ints(rows: usize) -> RowVector {
    RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(rows, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap()
}

#[test]
fn bounded_exchange_retries_key_admission_before_publication() {
    check_key_admission(consecutive_ints(100_000));
}

#[test]
fn bounded_exchange_retires_dense_gather_before_sparse_retry() {
    let mut selected = goose_vector::MutableBitmap::new_all_set(100_001);
    selected.unset(50_000);
    check_key_admission(consecutive_ints(100_001).with_selection(
        goose_vector::SelectivityVector::from_bitmap(selected.freeze()),
    ));
}

fn highly_selective_input() -> RowVector {
    let mut selected = goose_vector::MutableBitmap::new_all_unset(1_000_000);
    for row in (0..1_000_000).step_by(25) {
        selected.set(row);
    }
    consecutive_ints(1_000_000).with_selection(goose_vector::SelectivityVector::from_bitmap(
        selected.freeze(),
    ))
}

#[test]
fn bounded_exchange_keeps_compact_input_for_highly_selective_keys() {
    check_key_admission(highly_selective_input());
}

fn computed_partitioning() -> goose_ir::Partitioning {
    goose_ir::Partitioning::Hash(
        vec![goose_ir::binary(
            col("k"),
            goose_ir::BinaryOp::Add,
            goose_ir::lit(1_i64),
        )],
        4,
    )
}

fn check_key_admission(input: RowVector) {
    let by = computed_partitioning();
    let rr = Default::default();
    let expected =
        goose_exec::test_utils::operators::exchange::partition_batch(input.clone(), &by, 4, &rr)
            .unwrap();
    for limit in [1 << 20, 1536 << 10] {
        let pool = goose_exec::memory_pool::MemoryPool::new(limit);
        let compiled = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
            .with_pool(Some(&pool));
        let actual = compiled
            .partition_batch_compiled(input.clone(), 4, &rr, &|| Ok(()))
            .unwrap();
        // Gather capacity can split a bucket, without moving any rows.
        let mut offset = 0;
        for (bucket, rows) in &expected {
            let mut start = 0;
            while let Some((id, part)) = actual.get(offset)
                && id == bucket
            {
                assert_eq!(part, &rows.slice(start, part.num_rows));
                start += part.num_rows;
                offset += 1;
            }
            assert_eq!(start, rows.num_rows);
        }
        assert_eq!(offset, actual.len());
        drop(compiled);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn exchange_never_retries_a_sink_memory_error() {
    let by = computed_partitioning();
    for input in [consecutive_ints(128), highly_selective_input()] {
        let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
        let compiled = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
            .with_pool(Some(&pool));
        let mut calls = 0;
        let err = compiled
            .scatter_batch_compiled(input, 4, &Default::default(), 0, &|| Ok(()), |_, _| {
                calls += 1;
                exn::bail!(goose_exec::error::ExecError::memory_limit_exceeded(
                    "sink refused shard"
                ))
            })
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(calls, 1);
        assert_eq!(err.message, "sink refused shard");
        drop(compiled);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn bounded_exchange_checks_cancellation_inside_first_bucket() {
    let by = goose_ir::Partitioning::Hash(vec![col("k")], 256);
    let pool = goose_exec::memory_pool::MemoryPool::new(512 << 10);
    let compiled = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
        .with_pool(Some(&pool));
    let checks = std::cell::Cell::new(0);
    let check = || {
        checks.set(checks.get() + 1);
        if checks.get() == 5 {
            exn::bail!(goose_exec::error::ExecError::cancelled("stop scatter"));
        }
        Ok(())
    };
    let err = compiled
        .scatter_batch_compiled(
            consecutive_ints(64_000),
            256,
            &Default::default(),
            0,
            &check,
            |_, _| panic!("cancel before finishing the first bucket"),
        )
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    assert_eq!(checks.get(), 5);
    drop(compiled);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn bounded_exchange_admits_compilation_and_execution() {
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![
            Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8("ab".into()); 128])
                .unwrap(),
        ],
    )
    .unwrap();
    let key = goose_ir::scalar_fn(
        goose_ir::ScalarFunc::Repeat,
        vec![col("s"), goose_ir::lit(65536_i64)],
    );
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let by = goose_ir::Partitioning::Hash(vec![key], 4);
    let compiled = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
        .with_pool(Some(&pool));
    let err = compiled
        .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    drop(compiled);
    assert_eq!(pool.reserved_bytes(), 0);

    let pool = goose_exec::memory_pool::MemoryPool::new(1024);
    let cache = goose_exec::test_utils::operators::exchange::PreparedValue::new(Some(&pool));
    let key = goose_ir::Expr::InList {
        expr: Box::new(col("s")),
        list: (0..4096)
            .map(|i| goose_ir::lit(format!("item-{i}")))
            .collect(),
        negated: false,
    };
    assert!(
        cache
            .0
            .get(&[key], || panic!("must admit before compiling"))
            .is_err()
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn invalid_literal_regex_is_recoverable_before_cache_admission() {
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![Vector::new_constant(ScalarValue::Utf8("a".into()), 1)],
    )
    .unwrap();
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    for (pattern, flags) in [("a".repeat(4097), ""), ("[ab]+".into(), "z")] {
        let expr = goose_ir::Expr::Try(Box::new(goose_ir::scalar_fn(
            goose_ir::ScalarFunc::RegexpMatches,
            vec![col("s"), goose_ir::lit(pattern), goose_ir::lit(flags)],
        )));
        let _scope = pool.enter_eval_memory_scope();
        let cache = goose_exec::test_utils::operators::exchange::PreparedValue::new(Some(&pool));
        assert!(cache.eval(&expr, &batch, None).unwrap().is_null(0));
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn interpreter_try_recovery_and_cache_refusal_are_bounded() {
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)])),
        vec![Vector::new_constant(ScalarValue::Int64(0), 8192)],
    )
    .unwrap();
    let expr = goose_ir::Expr::Try(Box::new(goose_ir::binary(
        goose_ir::lit(1_i64),
        goose_ir::BinaryOp::IntDiv,
        col("d"),
    )));
    let pool = goose_exec::memory_pool::MemoryPool::new(256);
    let scope = pool.enter_eval_memory_scope();
    for result in [
        goose_exec::test_utils::expr_compile::eval_expr(&expr, &batch),
        goose_exec::test_utils::operators::exchange::PreparedValue::default()
            .eval(&expr, &batch, None),
    ] {
        assert_eq!(
            result.unwrap_err().code,
            goose_ir::ErrorCode::MemoryLimitExceeded
        );
    }
    drop(scope);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn concurrent_exchange_writers_reuse_in_list_matcher() {
    let key = goose_ir::Expr::InList {
        expr: Box::new(col("s")),
        list: (0..1024)
            .map(|i| goose_ir::lit(format!("item-{i}")))
            .collect(),
        negated: false,
    };
    let by = goose_ir::Partitioning::Hash(vec![key], 4);
    let pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let exchange = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
        .with_pool(Some(&pool));
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let programs = goose_exec::pool::MorselThreadPool::new(4).map(4, 4, |i| {
        let value = Vector::new_constant(ScalarValue::Utf8(format!("item-{i}")), 8);
        let batch = RowVector::new(schema.clone(), vec![value]).unwrap();
        let shards = exchange
            .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
            .unwrap();
        assert_eq!(shards.len(), 1);
        exchange.keys()[0].compiled().unwrap()
    });
    assert!(programs.iter().all(|p| std::ptr::eq(*p, programs[0])));
    assert_eq!(pool.reserved_bytes(), programs[0].approx_memory_bytes());
    assert!(pool.reserved_bytes() >= 1024 * size_of::<Vec<u8>>());
    drop(exchange);
    assert_eq!(pool.reserved_bytes(), 0);

    // Matcher-backed programs must reject admission when the pool cannot fit them.
    let tiny_pool = goose_exec::memory_pool::MemoryPool::new(512);
    let tiny_exchange = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&by)
        .with_pool(Some(&tiny_pool));
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::new_constant(ScalarValue::Utf8("item-0".into()), 4)],
    )
    .unwrap();
    let err = tiny_exchange
        .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(tiny_pool.reserved_bytes(), 0);

    // Plain expressions without matchers fall back uncached under spill pressure, then
    // admit once pool headroom returns.
    let plain_by = goose_ir::Partitioning::Hash(vec![goose_ir::col("s")], 4);
    let tight_pool = goose_exec::memory_pool::MemoryPool::new(2048);
    let mut hold =
        goose_exec::memory_pool::MemoryReservation::new(Some(tight_pool.clone()), "spill");
    hold.try_grow(2048).unwrap();
    let plain = goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&plain_by)
        .with_pool(Some(&tight_pool));
    let batch = RowVector::new(
        schema,
        vec![Vector::new_constant(ScalarValue::Utf8("item-0".into()), 4)],
    )
    .unwrap();
    assert_eq!(
        plain
            .partition_batch_compiled(batch.clone(), 4, &Default::default(), &|| Ok(()))
            .unwrap()
            .len(),
        1
    );
    assert!(plain.keys()[0].compiled().is_none());
    assert_eq!(tight_pool.reserved_bytes(), 2048);
    drop(hold);
    assert_eq!(
        plain
            .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
            .unwrap()
            .len(),
        1
    );
    let cached = plain.keys()[0].compiled().unwrap().approx_memory_bytes();
    assert_eq!(tight_pool.reserved_bytes(), cached);
    drop(plain);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // Computed hash keys whose program admission fails while the scatter workspace
    // fills the pool must fall into bounded preparation instead of unadmitted fallback.
    let n = 87_380;
    let dense_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let dense_batch = RowVector::new(
        dense_schema,
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let computed_by = goose_ir::Partitioning::Hash(
        vec![goose_ir::binary(
            col("k"),
            goose_ir::BinaryOp::Add,
            goose_ir::lit(1_i64),
        )],
        4,
    );
    let expected = goose_exec::test_utils::operators::exchange::partition_batch(
        dense_batch.clone(),
        &computed_by,
        4,
        &Default::default(),
    )
    .unwrap();
    let exact_pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let compiled_exchange =
        goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&computed_by)
            .with_pool(Some(&exact_pool));
    let mut actual_rows = vec![Vec::<i64>::new(); 4];
    compiled_exchange
        .scatter_batch_compiled(
            dense_batch,
            4,
            &Default::default(),
            0,
            &|| Ok(()),
            |part, shard| {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    actual_rows[part].push(v);
                }
                Ok(())
            },
        )
        .unwrap();
    assert!(compiled_exchange.keys()[0].compiled().is_some());
    assert!(exact_pool.peak_bytes() <= 1 << 20);
    drop(compiled_exchange);
    assert_eq!(exact_pool.reserved_bytes(), 0);
    for (part, rows) in actual_rows.iter().enumerate() {
        let mut exp = Vec::new();
        for (p, shard) in &expected {
            if *p == part {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    exp.push(v);
                }
            }
        }
        assert_eq!(rows, &exp, "partition {part} mismatch");
    }

    // Passthrough column refs whose physical Int64 storage must widen to Decimal128
    // must meter widening in interpreted fallback:
    // (1) when widening alone exceeds 1 MiB (87,380 * 16 = 1.4 MB), reject cleanly;
    // (2) when scatter + widening exceeds 1 MiB (50,000 rows: 600 KB + 800 KB) but
    //     widening alone fits, fall back cleanly to bounded preparation.
    let dec_schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        DataType::Decimal(18, 0),
        false,
    )]));
    let dec_by = goose_ir::Partitioning::Hash(vec![col("k")], 4);
    let oversize_batch = RowVector::new(
        dec_schema.clone(),
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let oversize_pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let oversize_exchange =
        goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&dec_by)
            .with_pool(Some(&oversize_pool));
    let err = oversize_exchange
        .scatter_batch_compiled(
            oversize_batch,
            4,
            &Default::default(),
            0,
            &|| Ok(()),
            |_, _| Ok(()),
        )
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(oversize_pool.peak_bytes() <= 1 << 20);
    drop(oversize_exchange);
    assert_eq!(oversize_pool.reserved_bytes(), 0);

    let bounded_n = 50_000;
    let dec_batch = RowVector::new(
        dec_schema,
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(bounded_n, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let dec_expected = goose_exec::test_utils::operators::exchange::partition_batch(
        dec_batch.clone(),
        &dec_by,
        4,
        &Default::default(),
    )
    .unwrap();
    let dec_pool = goose_exec::memory_pool::MemoryPool::new(1 << 20);
    let dec_exchange =
        goose_exec::test_utils::operators::exchange::CompiledPartitioning::new(&dec_by)
            .with_pool(Some(&dec_pool));
    let mut dec_actual = vec![Vec::<i64>::new(); 4];
    dec_exchange
        .scatter_batch_compiled(
            dec_batch,
            4,
            &Default::default(),
            0,
            &|| Ok(()),
            |part, shard| {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    dec_actual[part].push(v);
                }
                Ok(())
            },
        )
        .unwrap();
    assert!(dec_pool.peak_bytes() <= 1 << 20);
    drop(dec_exchange);
    assert_eq!(dec_pool.reserved_bytes(), 0);
    for (part, rows) in dec_actual.iter().enumerate() {
        let mut exp = Vec::new();
        for (p, shard) in &dec_expected {
            if *p == part {
                for r in 0..shard.num_rows {
                    let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                        unreachable!();
                    };
                    exp.push(v);
                }
            }
        }
        assert_eq!(rows, &exp, "decimal partition {part} mismatch");
    }
}

#[test]
fn aliased_null_conjunction_short_circuits_consistently() {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::lit;

    let batch = RowVector::new(
        Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, true),
            Field::new("d", DataType::Int64, false),
        ])),
        vec![
            Vector::new_null(DataType::Boolean, 1),
            Vector::new_constant(ScalarValue::Int64(0), 1),
        ],
    )
    .unwrap();
    let pred = col("p").and(binary(lit(8_i64), BinaryOp::IntDiv, col("d")).gt(lit(0_i64)));
    let expected = goose_exec::test_utils::expr_compile::eval_filter(&pred, &batch).unwrap();
    assert!(expected.is_empty_selection());
    let actual = goose_exec::test_utils::operators::exchange::PreparedFilter::default()
        .eval(&pred, &batch)
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn compiled_hash_preserves_selection_errors_and_decimal_fallback() {
    use goose_exec::test_utils::operators::exchange::CompiledPartitioning;
    use goose_exec::test_utils::operators::exchange::partition_batch;
    use goose_ir::BinaryOp;
    use goose_ir::Partitioning;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::lit;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Int64, &[0, 1, 2].map(ScalarValue::Int64)).unwrap()],
    )
    .unwrap();
    let divide = binary(lit(8_i64), BinaryOp::IntDiv, col("x"));
    let rr = Default::default();
    let check = |batch: &RowVector, keys| {
        let by = Partitioning::Hash(keys, 5);
        let compiled = CompiledPartitioning::new(&by);
        let result = compiled.partition_batch_compiled(batch.clone(), 5, &rr, &|| Ok(()));
        let expected = partition_batch(batch.clone(), &by, 5, &rr);
        match expected {
            Ok(rows) => {
                assert_eq!(result.unwrap(), rows);
                None
            }
            Err(err) => {
                assert_eq!(result.unwrap_err().code, err.code);
                Some(err.code)
            }
        }
    };
    let bad = cast(lit("bad"), DataType::Int64);
    let first = check(&batch, vec![divide.clone(), bad.clone()]).unwrap();
    assert_ne!(first, check(&batch, vec![bad, divide.clone()]).unwrap());
    batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(
        goose_vector::Bitmap::from_bools(&[false, true, true]),
    ));
    assert_eq!(check(&batch, vec![divide, col("x")]), None);
    batch.selection = None;
    batch.schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        DataType::Decimal(1, 0),
        false,
    )]));
    batch.columns[0] =
        Vector::from_scalars(&DataType::Int64, &[1, 10, 3].map(ScalarValue::Int64)).unwrap();
    let sum = binary(col("x"), BinaryOp::Add, col("x"));
    let by = Partitioning::Hash(vec![sum.clone(), sum], 5);
    let compiled = CompiledPartitioning::new(&by);
    let rows = compiled
        .partition_batch_compiled(batch.clone(), 5, &rr, &|| Ok(()))
        .unwrap();
    assert_eq!(rows, partition_batch(batch.clone(), &by, 5, &rr).unwrap());
    assert!(compiled.keys().iter().all(|key| {
        key.compiled()
            .unwrap()
            .try_eval_one_trusted(&batch, None)
            .is_none()
    }));
}

#[test]
fn selected_scatter_preserves_original_payload_and_bucket_order() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("row", DataType::Int64, false),
    ]));
    let columns = [3, 1]
        .map(|stride| {
            Vector::from_scalars(
                &DataType::Int64,
                &(0..60)
                    .map(|i| ScalarValue::Int64(i / stride))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        })
        .to_vec();
    let mut batch = RowVector::new(schema, columns).unwrap();
    let mut mask = goose_vector::MutableBitmap::with_capacity(60);
    for i in 0..60 {
        mask.push(i % 3 != 0);
    }
    batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(mask.freeze()));
    let read = |batch| {
        goose_exec::test_utils::operators::exchange::partition_batch(
            batch,
            &goose_ir::Partitioning::Hash(vec![col("key")], 7),
            7,
            &Default::default(),
        )
        .unwrap()
        .into_iter()
        .map(|(p, b)| (p, (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>()))
        .collect::<Vec<_>>()
    };
    assert_eq!(read(batch.compact()), read(batch));
}

#[test]
fn test_hash_exchange_agrees_for_flat_and_constant_utf8() {
    use std::sync::atomic::AtomicUsize;

    use goose_exec::test_utils::operators::exchange::partition_batch;
    use goose_ir::Partitioning;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)]));
    let keys: Vec<_> = [
        "",
        "abcd",
        "abcde",
        "abcdefghijkl",
        "abcdefghijklm",
        "多字节键",
    ]
    .into_iter()
    .map(|s| ScalarValue::Utf8(s.into()))
    .chain([ScalarValue::Null(DataType::Utf8)])
    .collect();
    let partitioning = Partitioning::Hash(vec![col("key")], 17);
    let counter = AtomicUsize::new(0);
    let flat = Vector::from_scalars(&DataType::Utf8, &keys).unwrap();
    let batch = RowVector::new(Arc::clone(&schema), vec![flat]).unwrap();
    let mut flat_partitions = HashMap::new();
    for (partition, rows) in partition_batch(batch, &partitioning, 17, &counter).unwrap() {
        for i in 0..rows.num_rows {
            flat_partitions.insert(rows.column(0).get_scalar(i), partition);
        }
    }
    for key in keys {
        let constant = Vector::new_constant(key.clone(), 1);
        let batch = RowVector::new(Arc::clone(&schema), vec![constant]).unwrap();
        let result = partition_batch(batch, &partitioning, 17, &counter).unwrap();
        assert_eq!(result[0].0, flat_partitions[&key]);
    }
}

#[test]
fn test_contiguous_scatter_single_bucket_zero_copy_and_multi_bucket_stability() {
    use std::sync::atomic::AtomicUsize;

    use goose_exec::test_utils::operators::exchange::partition_batch;
    use goose_ir::Partitioning;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
    ]));
    let counter = AtomicUsize::new(0);

    // 1. All rows hashing to the same bucket must take the zero-copy fast path.
    let same_k =
        Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(42); 128]).unwrap();
    let seq_col = Vector::from_scalars(
        &DataType::Int64,
        &(0..128).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let single_bucket_batch =
        RowVector::new(Arc::clone(&schema), vec![same_k.clone(), seq_col.clone()]).unwrap();
    let part64 = Partitioning::Hash(vec![col("k")], 64);
    let single_out = partition_batch(single_bucket_batch, &part64, 64, &counter).unwrap();
    assert_eq!(single_out.len(), 1);
    assert_eq!(single_out[0].1.num_rows, 128);
    assert_eq!(
        single_out[0].1.columns[0].storage_identity(),
        same_k.storage_identity()
    );
    assert_eq!(
        single_out[0].1.columns[1].storage_identity(),
        seq_col.storage_identity()
    );

    // 2. Multi-bucket scatter preserves ascending row order within each bucket across both
    //    power-of-two (64) and prime (17) bucket counts.
    let keys: Vec<ScalarValue> = (0..512)
        .map(|i| ScalarValue::Int64((i * 37) % 53))
        .collect();
    let seqs: Vec<ScalarValue> = (0..512).map(ScalarValue::Int64).collect();
    let multi_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &seqs).unwrap(),
        ],
    )
    .unwrap();
    for n_buckets in [17usize, 64] {
        let p = Partitioning::Hash(vec![col("k")], n_buckets);
        let scattered = partition_batch(multi_batch.clone(), &p, n_buckets, &counter).unwrap();
        let total_rows: usize = scattered.iter().map(|(_, b)| b.num_rows).sum();
        assert_eq!(total_rows, 512);
        let mut seen_buckets = Vec::new();
        for (b_id, b) in &scattered {
            seen_buckets.push(*b_id);
            let mut prev_seq = -1i64;
            for r in 0..b.num_rows {
                let ScalarValue::Int64(s) = b.column(1).get_scalar(r) else {
                    unreachable!()
                };
                assert!(
                    s > prev_seq,
                    "bucket {b_id} lost row order: {s} <= {prev_seq}"
                );
                prev_seq = s;
            }
        }
        let mut sorted_buckets = seen_buckets.clone();
        sorted_buckets.sort_unstable();
        sorted_buckets.dedup();
        assert_eq!(seen_buckets, sorted_buckets);
    }
}
