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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::operators::exchange::KeyPrograms;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::spill::*;
use goose_exec::test_utils::spill_arbiter::SpillConsumer;
use goose_exec::test_utils::spill_arbiter::SpillWork;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

#[test]
fn grace_rejects_publication_and_new_input_after_partial_spill_failure() {
    for cancel in [false, true] {
        let pool = MemoryPool::new(16 << 20);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("k")],
            runtime.clone(),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let make = |key| {
            RowVector::new(
                schema.clone(),
                vec![Vector::new_constant(ScalarValue::Int64(key), 128)],
            )
            .unwrap()
        };
        collector.ingest_batch(make(1)).unwrap();
        collector.ingest_batch(make(2)).unwrap();
        let writing = std::sync::Barrier::new(2);
        let resume = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let check = || {
                    if runtime.bytes_spilled() == 0 {
                        return Ok(());
                    }
                    writing.wait();
                    resume.wait();
                    if cancel {
                        exn::bail!(ExecError::cancelled("cancelled during eviction"))
                    }
                    Ok(())
                };
                // A zero-byte budget injects an error after the first real write.
                let mut work = SpillWork::new(if cancel { u64::MAX } else { 0 }, &check);
                collector.spill(&mut work).unwrap_err().code
            });
            writing.wait();
            // The forced write is paused with its partition locked. A batch for a
            // different writer must complete before the failing write resumes.
            let partition = |key| {
                partition_batch_by_exprs(
                    &make(key),
                    (
                        collector.writers.keys(&make(key)),
                        &collector.writers.key_exprs,
                    ),
                    collector.writers.seed,
                    None,
                    collector.writers.writers.len(),
                )
                .unwrap()
                .iter()
                .position(|bucket| !bucket.is_empty())
                .unwrap()
            };
            let first = partition(1);
            let other = (3..1024).find(|&k| partition(k) != first).unwrap();
            let ingested = collector.ingest_batch(make(other));
            resume.wait();
            ingested.unwrap();
            let expected = if cancel {
                ErrorCode::Cancelled
            } else {
                ErrorCode::MemoryLimitExceeded
            };
            assert_eq!(worker.join().unwrap(), expected);
            let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
            assert_eq!(collector.spill(&mut work).unwrap_err().code, expected);
            assert_eq!(collector.ingest_batch(make(4)).unwrap_err().code, expected);
        });
        let result = Arc::into_inner(collector).unwrap().into_outcome();
        assert!(result.is_err());
        assert!(runtime.bytes_spilled() > 0);
    }
}

#[test]
fn grace_evicts_unique_input_preserving_shared_columns_and_all_rows() {
    let pool = MemoryPool::new(32 << 20);
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let collector = Arc::new(GraceBuildCollector::new(
        vec![goose_ir::col("k")],
        runtime.clone(),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        1,
        1,
    ));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch_rows = 32768;
    let keys: Vec<_> = (0..batch_rows).map(ScalarValue::Int64).collect();
    let new_batch = || {
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &keys).unwrap()],
        )
        .unwrap()
    };
    let outside = new_batch();
    collector.ingest_batch(outside.clone()).unwrap();
    assert!(collector.reclaimable_bytes() < 1024);
    for _ in 0..12 {
        collector.ingest_batch(new_batch()).unwrap();
    }
    assert!(collector.reclaimable_bytes() >= (12 * batch_rows * 8) as usize);
    let registration = pool.spill_arbiter_ref().register(&collector);
    let needed = pool.available_bytes() + 1;
    pool.spill_arbiter_ref()
        .retry(
            || {
                let mut lease = MemoryReservation::new(Some(pool.clone()), "Replay");
                lease.try_grow(needed)
            },
            || Ok(()),
        )
        .unwrap();
    drop(registration);
    let GraceBuildOutcome::Spilled(parts) =
        Arc::into_inner(collector).unwrap().into_outcome().unwrap()
    else {
        panic!("pressure must spill the real collector")
    };
    let mut counts = vec![0; batch_rows as usize];
    for reader in parts.into_iter().flatten() {
        for index in 0..reader.num_batches() {
            let batch = reader.read_batch(index).unwrap();
            for row in 0..batch.active_rows() {
                let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                    panic!("expected integer key")
                };
                counts[key as usize] += 1;
            }
        }
    }
    assert!(counts.into_iter().all(|occurrences| occurrences == 13));
    assert_eq!(outside.get_row(17), [ScalarValue::Int64(17)]);
}

fn int_batch(schema: &Arc<Schema>, keys: impl Iterator<Item = i64>) -> RowVector {
    let keys: Vec<_> = keys.map(ScalarValue::Int64).collect();
    RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Int64, &keys).unwrap()],
    )
    .unwrap()
}

#[test]
fn grace_waits_only_for_the_unpublished_slice() {
    let pool = MemoryPool::new(4096);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let writers = GracePartitionWriters::new(
        "retry",
        vec![goose_ir::col("k")],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(pool.clone()));
    let batch = int_batch(&schema, 0..2);
    writers.keys(&batch).prepare(&writers.key_exprs).unwrap();
    let mut loan = MemoryReservation::new(Some(pool.clone()), "drain");
    loan.try_grow(pool.available_bytes() - writers.min_slice_scratch())
        .unwrap();
    let loan = std::cell::RefCell::new(loan);
    let checks = std::cell::Cell::new(0);
    let check = || {
        checks.set(checks.get() + 1);
        if checks.get() == 2 {
            // The first one-row slice has been published. Hold the rest
            // of the pool until the writer actually waits for the drain.
            loan.borrow_mut().try_grow(pool.available_bytes())?;
        }
        Ok(())
    };
    let wait = || {
        assert_eq!(writers.first_partition.load(Ordering::Relaxed), 1);
        loan.borrow_mut().clear();
        Ok(())
    };
    let mut scratch = MemoryReservation::new(Some(pool.clone()), "scratch");
    writers
        .write_partitions(batch, None, &check, &mut scratch, Some(&wait))
        .unwrap();
    assert_eq!(checks.get(), 3);
    let parts = writers.finish_counted().unwrap();
    assert_eq!(parts.iter().map(|(_, n)| n).sum::<usize>(), 2);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_drain_permits_progress_with_two_writers_and_3200_bytes() {
    let pool = MemoryPool::new(64 << 10);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let writers = GracePartitionWriters::new(
        "parallel",
        vec![goose_ir::col("k")],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(pool.clone()))
    .with_drivers(2);
    let permit = || {
        let mut p = MemoryReservation::new(Some(pool.clone()), "drain");
        p.try_grow(writers.min_slice_scratch()).unwrap();
        p
    };
    let batch = |key| {
        RowVector::new(
            schema.clone(),
            vec![Vector::new_constant(ScalarValue::Int64(key), 256)],
        )
        .unwrap()
    };
    let partition = |key| {
        let input = batch(key);
        partition_batch_by_exprs(
            &input,
            (writers.keys(&input), &writers.key_exprs),
            0,
            None,
            4,
        )
        .unwrap()
        .iter()
        .position(|rows| !rows.is_empty())
        .unwrap()
    };
    let first = partition(0);
    let other = (1..1024).find(|&k| partition(k) != first).unwrap();
    let mut retained = MemoryReservation::new(Some(pool.clone()), "buffered input");
    retained.try_grow(pool.available_bytes() - 3200).unwrap();
    let (mut a, mut b) = (permit(), permit());
    // Pause A in its first frame write while its scratch and partition
    // lock are live. B must be able to finish on another partition.
    let (started, paused) = std::sync::mpsc::channel();
    let (resume, release) = std::sync::mpsc::channel();
    let timeout = std::time::Duration::from_secs(5);
    std::thread::scope(|scope| {
        let writer = &writers;
        let permit = &mut a;
        let first_batch = batch(0);
        let driver = scope.spawn(move || {
            let once = std::cell::Cell::new(false);
            let pause = || {
                if !once.replace(true) {
                    started.send(()).unwrap();
                    release.recv_timeout(timeout).unwrap();
                }
                Ok(())
            };
            let mut work = SpillWork::new(u64::MAX, &pause);
            writer.write_partitions(first_batch, Some(&mut work), &|| Ok(()), permit, None)
        });
        paused.recv_timeout(timeout).unwrap();
        let result = writers.write_batch_with_budget(batch(other), &|| Ok(()), &mut b);
        resume.send(()).unwrap();
        result.unwrap();
        driver.join().unwrap().unwrap();
    });
    assert_eq!(a.bytes(), writers.min_slice_scratch());
    assert_eq!(b.bytes(), writers.min_slice_scratch());
    drop((a, b, retained));
    let parts = writers.finish_counted().unwrap();
    assert_eq!(parts.iter().map(|(_, n)| n).sum::<usize>(), 512);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn computed_spill_retries_an_unpublished_singleton_after_pressure() {
    let pool = MemoryPool::new(1 << 20);
    let collector = GraceBuildCollector::new(
        vec![goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![goose_ir::col("s"), goose_ir::lit(409600_i64)],
        )],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        2,
        2,
    );
    let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
    collector.spill(&mut work).unwrap();
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap()],
    )
    .unwrap();
    let mut loan = MemoryReservation::new(Some(pool.clone()), "sibling evaluation");
    loan.try_grow(409600).unwrap();
    let loan = std::cell::RefCell::new(loan);
    let started = std::cell::Cell::new(false);
    collector
        .ingest_batch_checking(batch, 0, &|| {
            if started.replace(true) {
                loan.borrow_mut().clear();
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(collector.writers.first_partition.load(Ordering::Relaxed), 1);
    drop(collector.into_outcome().unwrap());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn publication_error_restores_prepaid_scratch_without_retrying() {
    let pool = MemoryPool::new(1 << 20);
    let writers = GracePartitionWriters::new(
        "publication",
        vec![goose_ir::lit(1_i64)],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(pool));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let mut scratch = MemoryReservation::new(writers.pool.clone(), "worker permit");
    scratch.try_grow(writers.min_slice_scratch()).unwrap();
    let mut work = SpillWork::new(0, &|| Ok(()));
    let error = writers
        .write_partitions(
            int_batch(&schema, 0..1024),
            Some(&mut work),
            &|| Ok(()),
            &mut scratch,
            None,
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(scratch.bytes(), writers.min_slice_scratch());
    assert_eq!(writers.first_partition.load(Ordering::Relaxed), 1);
    assert!(writers.publishing_scratch.try_write().is_some());
}

#[test]
fn computed_retry_waits_for_published_bucket_storage() {
    let pool = MemoryPool::new(1 << 20);
    let collector = GraceBuildCollector::new(
        vec![goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![goose_ir::col("s"), goose_ir::col("n")],
        )],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        2,
        2,
    );
    collector
        .spill(&mut SpillWork::new(u64::MAX, &|| Ok(())))
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let batch = |rows, count| {
        let mut strings = goose_vector::StringViewBuilder::with_capacity(rows);
        for _ in 0..rows {
            strings.append_str("a");
        }
        RowVector::new(
            schema.clone(),
            vec![
                Vector::Flat(strings.finish()),
                Vector::new_constant(ScalarValue::Int64(count), rows),
            ],
        )
        .unwrap()
    };
    let first = batch(20_000, 1);
    let second = batch(1, 409_600);
    let writers = &collector.writers;
    assert_eq!(writers.writers.len(), 4);
    writers.keys(&first).prepare(&writers.key_exprs).unwrap();
    let compiled = pool.reserved_bytes();
    let (started, paused) = std::sync::mpsc::channel();
    let (resume, release) = std::sync::mpsc::channel();
    let timeout = std::time::Duration::from_secs(10);
    std::thread::scope(|scope| {
        let build = &collector;
        let a = scope.spawn(move || {
            let pause = || {
                started.send(()).unwrap();
                release.recv_timeout(timeout).unwrap();
                Ok(())
            };
            let mut work = SpillWork::new(u64::MAX, &pause);
            build.write_spilled_batch(first, Some(&mut work), &|| Ok(()), None)
        });
        paused.recv_timeout(timeout).unwrap();
        assert!(writers.computed_retry_gate.try_write().is_some());
        assert!(writers.publishing_scratch.try_write().is_none());
        let buckets = 20_000 * size_of::<u32>() + 4 * size_of::<Vec<u32>>();
        assert_eq!(pool.reserved_bytes(), compiled + buckets);
        // The singleton fits with the other input resident, but only once
        // the first writer returns its bucket storage.
        let mut input = MemoryReservation::new(Some(pool.clone()), "other input");
        input.try_grow(180 << 10).unwrap();
        let b = scope.spawn(|| collector.ingest_batch(second));
        let start = Instant::now();
        while !writers.computed_retry_gate.is_locked_exclusive() {
            assert!(!b.is_finished() && start.elapsed() < timeout);
            std::thread::yield_now();
        }
        resume.send(()).unwrap();
        a.join().unwrap().unwrap();
        b.join().unwrap().unwrap();
    });
    assert_eq!(writers.first_partition.load(Ordering::Relaxed), 2);
    let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
        panic!("expected spilled build");
    };
    let rows = parts
        .into_iter()
        .flatten()
        .map(|reader| {
            (0..reader.num_batches())
                .map(|i| reader.read_batch(i).unwrap().num_rows)
                .sum::<usize>()
        })
        .sum::<usize>();
    assert_eq!(rows, 20_001);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_dictionary_hash_table_is_optional_and_scoped() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let column = Vector::Dictionary(goose_vector::DictionaryVector {
        values: Arc::new(int_batch(&schema, 0..4).column(0).to_flat()),
        indices: goose_vector::AlignedBuffer::from_fn(64, |i| (i % 4) as u32),
        nulls: None,
    });
    let batch = RowVector::new(schema.clone(), vec![column]).unwrap();
    let keys = [goose_ir::col("k")];
    let programs = KeyPrograms::new(&keys, &schema);
    let partition = || partition_batch_by_exprs(&batch, (&programs, &keys), 0, None, 4).unwrap();
    let expected = partition();
    let bytes = 4 * size_of::<u64>();
    for limit in [bytes - 1, bytes] {
        let pool = MemoryPool::new(limit);
        let _scope = pool.enter_eval_memory_scope();
        assert_eq!(partition(), expected);
        assert_eq!(pool.peak_bytes(), if limit == bytes { bytes } else { 0 });
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn grace_hashes_nested_dictionary_with_only_the_prepaid_permit() {
    let pool = MemoryPool::new(3 << 20);
    let collector = GraceBuildCollector::new(
        vec![goose_ir::col("s")],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        1,
        2,
    );
    let dict = |values: Vector| {
        Vector::from_dictionary(goose_vector::AlignedBuffer::new_filled(0, 1), values, None)
            .unwrap()
    };
    let payload = Vector::new_constant(ScalarValue::Utf8("a".repeat(2 << 20)), 1);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![dict(dict(payload))],
    )
    .unwrap();
    collector.ingest_batch(batch).unwrap();
    let mut hold = MemoryReservation::new(Some(pool.clone()), "other input");
    hold.try_grow(pool.available_bytes()).unwrap();
    let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
    assert!(collector.spill(&mut work).unwrap() > 0);
    drop(hold);
    let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
        panic!("expected a buffered drain");
    };
    assert_eq!(
        parts
            .iter()
            .flatten()
            .map(|p| p.num_batches())
            .sum::<usize>(),
        1
    );
    assert_eq!(pool.peak_bytes(), pool.limit_bytes());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_buffered_drain_has_prepaid_broadcast_indices() {
    let pool = MemoryPool::new(4096);
    let collector = GraceBuildCollector::new(
        vec![goose_ir::col("k")],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        1,
        1,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        schema,
        vec![
            Vector::new_constant(ScalarValue::Int64(1), 2),
            Vector::new_constant(ScalarValue::Utf8("abc".into()), 2),
        ],
    )
    .unwrap();
    collector.ingest_batch(batch).unwrap();
    let mut hold = MemoryReservation::new(Some(pool.clone()), "other input");
    hold.try_grow(pool.available_bytes()).unwrap();
    let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
    assert!(collector.spill(&mut work).unwrap() > 0);
    drop(hold);
    drop(collector.into_outcome().unwrap());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_hash_and_bucket_scratch_force_bounded_slices() {
    let pool = MemoryPool::new(1 << 20);
    let writers = GracePartitionWriters::new(
        "bounded",
        vec![goose_ir::lit(7_i64)],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(pool.clone()));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let n = 1_000_000;
    let batch =
        RowVector::new(schema, vec![Vector::new_constant(ScalarValue::Int64(1), n)]).unwrap();
    writers.write_batch(batch).unwrap();
    let parts = writers.finish_counted().unwrap();
    assert_eq!(parts.iter().map(|(_, rows)| rows).sum::<usize>(), n);
    // One writer can use one third of the original headroom, rounded
    // down to a whole row. The rest remains available for the pipeline.
    assert!(pool.peak_bytes() >= pool.limit_bytes() / 3 - size_of::<u64>() - size_of::<u32>());
    assert!(pool.peak_bytes() < pool.limit_bytes() / 2);
    assert!(
        parts
            .into_iter()
            .filter_map(|(r, _)| r)
            .any(|r| r.num_batches() > 1)
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_validation_retries_broadcast_indices_and_checks_cancellation() {
    let n = 16384;
    let pool = MemoryPool::new(24 << 10);
    let key = goose_ir::scalar_fn(
        goose_ir::ScalarFunc::Repeat,
        vec![goose_ir::col("s"), goose_ir::lit(1_i64)],
    );
    let writers = GracePartitionWriters::new(
        "validate",
        vec![key.clone()],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(pool.clone()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("unused", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8("a".into()); n]).unwrap(),
            Vector::new_constant(ScalarValue::Utf8("v".into()), n),
        ],
    )
    .unwrap();
    let attempts = std::cell::Cell::new(0);
    writers
        .validate_key(&batch, 0, &key, &|| {
            attempts.set(attempts.get() + 1);
            Ok(())
        })
        .unwrap();
    assert!(attempts.get() > 2);
    for parent in [false, true] {
        let worker = AtomicBool::new(false);
        let job = AtomicBool::new(false);
        let check = || {
            check_cancelled(Some(&worker), Some(&job))?;
            if parent { &job } else { &worker }.store(true, Ordering::Relaxed);
            Ok(())
        };
        assert_eq!(
            writers
                .validate_key(&batch, 0, &key, &check)
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
        worker.store(false, Ordering::Relaxed);
        job.store(false, Ordering::Relaxed);
        assert_eq!(
            writers
                .write_batch_checking(batch.clone(), &check)
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
    }
    drop(writers);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_preserves_key_order_across_buffered_batches() {
    use goose_ir::col;
    let schema = Arc::new(Schema::new(vec![
        Field::new("c", DataType::Utf8, false),
        Field::new("d", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let collector = GraceBuildCollector::new(
        vec![
            goose_ir::cast(col("c"), DataType::Int64),
            goose_ir::binary(goose_ir::lit(1_i64), goose_ir::BinaryOp::IntDiv, col("d")),
            col("k"),
        ],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(MemoryPool::new(1 << 20)),
        1,
        1,
    );
    for (c, d, k) in [("1", 0, 1), ("bad", 1, 2)] {
        let columns = [
            ScalarValue::Utf8(c.into()),
            ScalarValue::Int64(d),
            ScalarValue::Int64(k),
        ]
        .map(|value| Vector::new_constant(value, 1));
        collector
            .ingest_batch(RowVector::new(schema.clone(), columns.into()).unwrap())
            .unwrap();
    }
    let err = collector
        .spill_buffered(None, None, &|| Ok(()))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);
}

#[test]
fn grace_slices_computed_keys_while_draining_full_collector() {
    let pool = MemoryPool::new(224 << 10);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let collector = GraceBuildCollector::new(
        vec![goose_ir::cast(goose_ir::col("k"), DataType::Utf8)],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        1,
        1,
    );
    for start in [0, 8192, 16384, 24576] {
        collector
            .ingest_batch(int_batch(&schema, start..start + 8192))
            .unwrap();
    }
    let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
        panic!("expected spill");
    };
    let mut rows = 0;
    for part in parts.into_iter().flatten() {
        for i in 0..part.num_batches() {
            rows += part.read_batch(i).unwrap().num_rows;
        }
    }
    assert_eq!(rows, 32768);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_validation_precedes_later_keys_and_matcher_admission() {
    use goose_ir::BinaryOp;
    use goose_ir::ScalarFunc;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::scalar_fn;
    let n = 4096;
    let schema = Arc::new(Schema::new(vec![
        Field::new("c", DataType::Utf8, false),
        Field::new("d", DataType::Int64, false),
    ]));
    let mut text = vec![ScalarValue::Utf8("1".into()); n];
    text[n - 1] = ScalarValue::Utf8("bad".into());
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &text).unwrap(),
            Vector::new_constant(ScalarValue::Int64(0), n),
        ],
    )
    .unwrap();
    let collector = |keys: Vec<Expr>| {
        GraceBuildCollector::new(
            keys,
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(MemoryPool::new(1 << 20)),
            1,
            1,
        )
    };
    let div = binary(lit(1_i64), BinaryOp::IntDiv, col("d"));
    let keys = vec![
        scalar_fn(ScalarFunc::Repeat, vec![col("c"), lit(1024_i64)]),
        cast(col("c"), DataType::Int64),
        div.clone(),
    ];
    assert_eq!(
        collector(keys)
            .writers
            .write_batch(batch.clone())
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );
    let keys = vec![
        div,
        scalar_fn(ScalarFunc::RegexpMatches, vec![col("c"), lit("[ab]{10}")]),
    ];
    let collector = collector(keys);
    collector.ingest_batch(batch).unwrap();
    assert_eq!(
        collector
            .spill_buffered(None, None, &|| Ok(()))
            .unwrap_err()
            .code,
        ErrorCode::DivisionByZero
    );
}

#[test]
fn grace_admits_matchers_before_buffering_and_meters_build_keys() {
    let pool = MemoryPool::new(128 << 10);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let key = Expr::InList {
        expr: Box::new(goose_ir::col("k")),
        list: (0..128_i64).map(goose_ir::lit).collect(),
        negated: false,
    };
    let collector = GraceBuildCollector::new(
        vec![key],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        1,
        1,
    );
    collector.ingest_batch(int_batch(&schema, 0..8192)).unwrap();
    assert!(collector.writers.compiled.get().is_some());
    collector
        .ingest_batch(int_batch(&schema, 8192..16384))
        .unwrap();
    assert!(matches!(
        collector.into_outcome().unwrap(),
        GraceBuildOutcome::Spilled(_)
    ));
    assert_eq!(pool.reserved_bytes(), 0);

    let key = goose_ir::scalar_fn(
        goose_ir::ScalarFunc::Repeat,
        vec![goose_ir::lit("x"), goose_ir::col("k")],
    );
    let fast_paths = goose_exec::FastPathSwitches::default();
    let result = HashJoinTable::build_with_spec(
        vec![int_batch(&schema, 65536..65664)],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: schema,
            build_key_exprs: &[key],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 2,
            memory_pool: Some(pool.clone()),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    );
    assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn computed_join_keys_and_guarded_residual_survive_spill() {
    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_exec::test_utils::expr_compile::eval_filter;
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    let input = |name| {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
        int_batch(&schema, 0..4).with_selection(goose_vector::SelectivityVector::from_bitmap(
            goose_vector::Bitmap::from_bools(&[true, true, false, true]),
        ))
    };
    let probe = input("p");
    let build = input("b");
    let key = |name| binary(col(name), BinaryOp::Add, lit(1_i64));
    let filter = binary(
        binary(col("p"), BinaryOp::NotEq, lit(0_i64)),
        BinaryOp::And,
        binary(
            binary(lit(6_i64), BinaryOp::IntDiv, col("p")),
            BinaryOp::Gt,
            col("b"),
        ),
    );
    let output = Arc::new(probe.schema.merge(&build.schema));
    let candidates = RowVector::new(
        output.clone(),
        vec![probe.column(0).clone(), build.column(0).clone()],
    )
    .unwrap()
    .with_selection(probe.selection.clone().unwrap());
    let selected = eval_filter(&filter, &candidates).unwrap();
    let left = eval_expr(&key("p"), &probe).unwrap();
    let right = eval_expr(&key("b"), &build).unwrap();
    let expected = candidates.take(
        &selected
            .iter_selected()
            .filter(|&i| left.get_scalar(i) == right.get_scalar(i))
            .map(|i| i as u32)
            .collect::<Vec<_>>(),
    );
    let metrics = OperatorMetrics::new_arc();
    let table = HashJoinTable::build(
        vec![build.clone()],
        build.schema.clone(),
        &[key("b")],
        JoinType::Inner,
        None,
        metrics.clone(),
    )
    .unwrap();
    assert_eq!(
        table
            .probe(&probe, &[key("p")], Some(&filter), &output, None)
            .unwrap()
            .unwrap(),
        expected
    );
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let spill = |batch, expr| {
        let writers =
            GracePartitionWriters::new("keys", vec![expr], runtime.clone(), metrics.clone(), 0, 4);
        writers.write_batch(batch).unwrap();
        writers.finish().unwrap()
    };
    let source = GraceSource {
        partitions: vec![],
        join_type: JoinType::Inner,
        probe_schema: probe.schema.clone(),
        build_schema: build.schema.clone(),
        output_schema: output,
        probe_keys: vec![key("p")].into(),
        build_keys: vec![key("b")].into(),
        null_equals_null: vec![false],
        residual_filter: Some(filter),
        output_projection: None,
        subquery_facts: None,
        metrics: metrics.clone(),
        spill_runtime: runtime.clone(),
    };
    let params = GraceJoinParams {
        plan: &source,
        host: Some(goose_ir::GlobalContext::current()),
        batch_size: 1,
        drivers: 1,
        memory_pool: None,
        cancelled: None,
        parent_cancelled: None,
        fast_paths: &goose_exec::FastPathSwitches::default(),
    };
    let mut rows = vec![];
    for (b, p) in spill(build, key("b"))
        .into_iter()
        .zip(spill(probe, key("p")))
    {
        execute_single_partition(b, p, 0, false, &params, &mut |batch| {
            rows.push(batch);
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(rows, [expected]);
}

#[test]
fn radix_slices_coalesce_into_frames_and_release_their_staging_charge() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batches = 16;
    let rows = 4096;
    for (limit, max_frames) in [(256 << 20, 1), (1 << 20, batches - 1)] {
        let pool = MemoryPool::new(limit);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let writers = GracePartitionWriters::new(
            "coalesce",
            vec![goose_ir::col("k")],
            runtime,
            OperatorMetrics::new_arc(),
            0,
            64,
        )
        .with_memory_pool(Some(pool.clone()));
        for b in 0..batches {
            let start = (b * rows) as i64;
            writers
                .write_batch(int_batch(&schema, start..start + rows as i64))
                .unwrap();
        }
        assert!(
            pool.reserved_bytes() > 0,
            "slices must be staged and charged"
        );
        let readers = writers.finish().unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
        let mut seen = vec![false; batches * rows];
        for reader in readers.iter().flatten() {
            // Each partition receives about 64 rows of every batch. Without
            // staging it would hold one frame per batch.
            assert!(
                reader.num_batches() <= max_frames,
                "{} frames under a {limit}-byte pool",
                reader.num_batches()
            );
            for index in 0..reader.num_batches() {
                let batch = reader.read_batch(index).unwrap();
                for row in 0..batch.num_rows {
                    let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                        panic!("expected integer key")
                    };
                    assert!(!std::mem::replace(&mut seen[key as usize], true));
                }
            }
        }
        assert!(seen.into_iter().all(|row| row));
    }
}

#[test]
fn chunked_join_packs_build_frames_into_few_probe_passes() {
    let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
    let build_schema = Arc::new(Schema::new(vec![Field::new("bk", DataType::Int64, true)]));
    let runtime: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let write = |schema: &Arc<Schema>, frames: i64, rows: i64| {
        let mut writer = runtime.create_spill_file("chunked_join_test").unwrap();
        for frame in 0..frames {
            writer
                .write_batch(&int_batch(schema, frame * rows..(frame + 1) * rows))
                .unwrap();
        }
        writer.finish().unwrap()
    };
    // 200 frames of 8 build rows, as a recursive split of a hot partition leaves them.
    let build = write(&build_schema, 200, 8);
    let probe = write(&probe_schema, 4, 1000);
    for pool in [None, Some(MemoryPool::new(64 << 20))] {
        let metrics = OperatorMetrics::new_arc();
        let source = GraceSource {
            partitions: Vec::new(),
            join_type: JoinType::Left,
            probe_schema: probe_schema.clone(),
            build_schema: build_schema.clone(),
            output_schema: Arc::new(probe_schema.merge(&build_schema)),
            probe_keys: vec![goose_ir::col("pk")].into(),
            build_keys: vec![goose_ir::col("bk")].into(),
            null_equals_null: vec![false],
            residual_filter: None,
            output_projection: None,
            subquery_facts: None,
            metrics: metrics.clone(),
            spill_runtime: runtime.clone(),
        };
        let params = GraceJoinParams {
            plan: &source,
            host: Some(goose_ir::GlobalContext::current()),
            batch_size: 1024,
            drivers: 1,
            memory_pool: pool.clone(),
            cancelled: None,
            parent_cancelled: None,
            fast_paths: &goose_exec::FastPathSwitches::default(),
        };
        let (mut rows, mut matched) = (0, 0);
        chunked_join(&*build, &*probe, &params, &mut |batch| {
            rows += batch.active_rows();
            for row in batch.active_indices() {
                if let ScalarValue::Int64(key) = batch.column(1).get_scalar(row) {
                    assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(key));
                    matched += 1;
                }
            }
            Ok(())
        })
        .unwrap();
        assert_eq!((rows, matched), (4000, 1600));
        // One table covers every frame, so no pass carries probe matches to a next one.
        assert_eq!(metrics.spill_files.load(Ordering::Relaxed), 0);
        if let Some(pool) = pool {
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn chunked_join_copies_rows_of_a_build_frame_larger_than_the_pool_headroom() {
    // One hot key with wide payloads: the spilled frame decodes into one shared slab.
    const ROWS: usize = 2048;
    let probe_schema =
        Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]).with_global_ids());
    let build_schema = Arc::new(
        Schema::new(
            (0..16)
                .map(|i| Field::new(format!("b{i}"), DataType::Int64, false))
                .collect(),
        )
        .with_global_ids(),
    );
    let runtime: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let spill = |batch: RowVector| {
        let mut writer = runtime.create_spill_file("chunked_join_test").unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap()
    };
    let columns = (0..16)
        .map(|c| {
            int_batch(
                &probe_schema,
                (0..ROWS as i64).map(|r| if c == 0 { 1 } else { r }),
            )
        })
        .map(|batch| batch.column(0).clone())
        .collect();
    let build = spill(RowVector::new(build_schema.clone(), columns).unwrap());
    let probe = spill(int_batch(&probe_schema, [1, 2, 1].into_iter()));
    // A one-row slice of the decoded frame still charges its whole slab, so only
    // compact copies of the frame's rows fit beside the decoded frame.
    let frame = build.read_batch(0).unwrap();
    let limit = frame.approx_memory_bytes() * 7 / 4;
    let pool = MemoryPool::new(1 << 30);
    let fast_paths = goose_exec::FastPathSwitches::default();
    HashJoinTable::build_with_spec(
        vec![frame.slice(0, 1)],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: build_schema.clone(),
            build_key_exprs: &[goose_ir::col_ref(build_schema.field(0))],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 1,
            memory_pool: Some(pool.clone()),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(pool.peak_bytes() > limit);
    drop(frame);

    let pool = MemoryPool::new(limit);
    let metrics = OperatorMetrics::new_arc();
    let source = GraceSource {
        partitions: Vec::new(),
        join_type: JoinType::Left,
        probe_schema: probe_schema.clone(),
        build_schema: build_schema.clone(),
        output_schema: Arc::new(probe_schema.merge(&build_schema)),
        probe_keys: vec![goose_ir::col_ref(probe_schema.field(0))].into(),
        build_keys: vec![goose_ir::col_ref(build_schema.field(0))].into(),
        null_equals_null: vec![false],
        residual_filter: None,
        output_projection: None,
        subquery_facts: None,
        metrics: metrics.clone(),
        spill_runtime: runtime.clone(),
    };
    let params = GraceJoinParams {
        plan: &source,
        host: Some(goose_ir::GlobalContext::current()),
        batch_size: 1024,
        drivers: 1,
        memory_pool: Some(pool.clone()),
        cancelled: None,
        parent_cancelled: None,
        fast_paths: &goose_exec::FastPathSwitches::default(),
    };
    // Each probe row with key 1 meets every build row once; key 2 is unmatched.
    let mut seen = vec![0; ROWS];
    let mut unmatched = 0;
    chunked_join(&*build, &*probe, &params, &mut |batch| {
        for row in batch.active_indices() {
            match batch.column(2).get_scalar(row) {
                ScalarValue::Int64(r) => seen[r as usize] += 1,
                _ => unmatched += 1,
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(seen.iter().all(|&n| n == 2));
    assert_eq!(unmatched, 1);
    // Halving stops at chunks that fit instead of one probe pass per build row.
    assert!(metrics.spill_files.load(Ordering::Relaxed) < 4);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn chunked_join_halves_build_chunk_to_leave_room_for_large_probe_frames() {
    const ROWS: usize = 2048;
    let key_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let wide_schema = |prefix: &str| {
        Arc::new(Schema::new(
            (0..16)
                .map(|i| Field::new(format!("{prefix}{i}"), DataType::Int64, false))
                .collect(),
        ))
    };
    let probe_schema = wide_schema("p");
    let build_schema = wide_schema("b");
    let runtime: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let make_wide = |schema: &Arc<Schema>, keys: Vec<i64>| {
        let mut writer = runtime
            .create_spill_file("chunked_join_probe_room")
            .unwrap();
        let cols = (0..16)
            .map(|c| {
                int_batch(
                    &key_schema,
                    (0..keys.len()).map(|r| if c == 0 { keys[r] } else { r as i64 }),
                )
                .column(0)
                .clone()
            })
            .collect();
        writer
            .write_batch(&RowVector::new(schema.clone(), cols).unwrap())
            .unwrap();
        writer.finish().unwrap()
    };
    let build = make_wide(&build_schema, vec![1; ROWS]);
    // Only row 0 matches; the other 2047 probe rows are unmatched and wide.
    let mut probe_keys = vec![2; ROWS];
    probe_keys[0] = 1;
    let probe = make_wide(&probe_schema, probe_keys);

    // Measure the full build table and probe frame so the pool fits the full
    // build table alone, but NOT the full build table plus the wide probe frame.
    let probe_frame = probe.read_batch(0).unwrap();
    let probe_bytes =
        probe_frame.approx_memory_bytes() + ROWS * (size_of::<i64>() + size_of::<bool>());
    drop(probe_frame);
    let full_build_pool = MemoryPool::new(1 << 30);
    let fast_paths = goose_exec::FastPathSwitches::default();
    let full_table = HashJoinTable::build_with_spec(
        vec![build.read_batch(0).unwrap()],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: build_schema.clone(),
            build_key_exprs: &[goose_ir::col_ref(build_schema.field(0))],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 1,
            memory_pool: Some(full_build_pool.clone()),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    let full_peak = full_build_pool.peak_bytes();
    let full_live = full_build_pool.reserved_bytes();
    drop(full_table);
    // Pool fits the full build peak alone, yet full_live + probe_bytes overflows it.
    let limit = (full_peak + probe_bytes / 2).min(full_live + probe_bytes - 16 * 1024);
    assert!(limit > full_peak);
    assert!(limit < full_live + probe_bytes);

    let pool = MemoryPool::new(limit);
    let metrics = OperatorMetrics::new_arc();
    let source = GraceSource {
        partitions: Vec::new(),
        join_type: JoinType::Left,
        probe_schema: probe_schema.clone(),
        build_schema: build_schema.clone(),
        output_schema: Arc::new(probe_schema.merge(&build_schema)),
        probe_keys: vec![goose_ir::col("p0")].into(),
        build_keys: vec![goose_ir::col("b0")].into(),
        null_equals_null: vec![false],
        residual_filter: None,
        output_projection: None,
        subquery_facts: None,
        metrics: metrics.clone(),
        spill_runtime: runtime.clone(),
    };
    let params = GraceJoinParams {
        plan: &source,
        host: Some(goose_ir::GlobalContext::current()),
        batch_size: 1024,
        drivers: 1,
        memory_pool: Some(pool.clone()),
        cancelled: None,
        parent_cancelled: None,
        fast_paths: &goose_exec::FastPathSwitches::default(),
    };
    let mut matched = 0usize;
    let mut unmatched = 0usize;
    chunked_join(&*build, &*probe, &params, &mut |batch| {
        for row in batch.active_indices() {
            if batch.column(16).is_null(row) {
                unmatched += 1;
            } else {
                matched += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(matched, ROWS);
    assert_eq!(unmatched, ROWS - 1);
    assert!(metrics.spill_files.load(Ordering::Relaxed) >= 1);
    assert_eq!(pool.reserved_bytes(), 0);
}
