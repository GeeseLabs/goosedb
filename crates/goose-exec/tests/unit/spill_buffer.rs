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

use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_exec::test_utils::spill_buffer::*;
use goose_io::DiskSpillRuntime;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;

fn batch(start: i64, rows: usize) -> RowVector {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let values: Vec<_> = (start..start + rows as i64)
        .map(ScalarValue::Int64)
        .collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    RowVector::new_with_rows(schema, vec![column], rows).unwrap()
}

#[test]
fn concurrent_visitors_share_resident_reservations_without_advancing_stream() {
    use std::sync::mpsc;
    use std::time::Duration;
    let stream = BatchStream::from_references(vec![batch(42, 1)]);
    std::thread::scope(|scope| {
        let (entered, visiting) = mpsc::channel();
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let (release, wait) = mpsc::channel();
            waiters.push(release);
            let entered = entered.clone();
            let stream = &stream;
            scope.spawn(move || {
                stream
                    .visit_batches(None, |row| {
                        assert_eq!(row.get_row(0), [ScalarValue::Int64(42)]);
                        entered.send(()).unwrap();
                        wait.recv().unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
        }
        let both = (0..2).all(|_| visiting.recv_timeout(Duration::from_secs(5)).is_ok());
        for release in waiters {
            release.send(()).unwrap();
        }
        assert!(both);
    });
    assert_eq!(
        stream.next_batch().unwrap().unwrap().get_row(0),
        [ScalarValue::Int64(42)]
    );
}

#[test]
fn replay_cursors_share_reservations_and_cancel_before_claiming_a_frame() {
    let pool = MemoryPool::new(16 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let metrics = OperatorMetrics::new_arc();
    let buffer = || {
        SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
            "Cte",
        )
    };
    let source = BatchStream::from_pull(Box::new({
        let mut i = 0;
        move |_| {
            i += 1;
            Ok((i <= 64).then(|| batch(i, 64)))
        }
    }));
    let stored = source.into_replayable(buffer(), &|| Ok(())).unwrap();
    let held = pool.reserved_bytes();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "alias",
        DataType::Int64,
        false,
    )]));
    let readers = [stored.reader(schema.clone()), stored.reader(schema.clone())];
    assert_eq!(pool.reserved_bytes(), held);
    assert_eq!(metrics.snapshot().spill_files, 1);
    assert!(readers[0].memory_batches().is_none());
    drop(stored);
    for i in 1..=64 {
        for reader in &readers {
            if i == 60 {
                let err = reader
                    .next_charged_batch_checking(Some(pool.clone()), "Cte", &|| {
                        Err(ExecError::cancelled("cancel replay").into())
                    })
                    .err()
                    .unwrap();
                assert_eq!(err.code, ErrorCode::Cancelled);
            }
            let (row, _charge) = reader
                .next_charged_batch(Some(pool.clone()), "Cte")
                .unwrap()
                .unwrap();
            assert_eq!(row.schema, schema);
            assert_eq!(row.get_row(0), [ScalarValue::Int64(i)]);
        }
    }
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(metrics.snapshot().spill_files, 1);
}

#[test]
fn disk_replay_spills_largest_consumer_and_delivers_each_claimed_frame_once() {
    let pool = MemoryPool::new(16 * 1024);
    let child = pool.child(12 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let buffer = || {
        SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime.clone()),
            OperatorMetrics::new_arc(),
            "Cte",
        )
    };
    let mut output = buffer().spill_output(true);
    output.push(batch(17, 1)).unwrap();
    output.push(batch(42, 1)).unwrap();
    let stored = output
        .finish()
        .unwrap()
        .into_replayable(buffer(), &|| Ok(()))
        .unwrap();
    let reader = stored.reader(batch(0, 1).schema);
    assert!(reader.has_disk_segments());

    let small = Arc::new(Mutex::new(MemoryReservation::new(
        Some(pool.clone()),
        "small",
    )));
    let large = Arc::new(Mutex::new(MemoryReservation::new(
        Some(child.clone()),
        "large",
    )));
    small.lock().try_grow(4 * 1024).unwrap();
    large.lock().try_grow(12 * 1024).unwrap();
    let small_registration = pool.spill_arbiter_ref().register(&small);
    let large_registration = child.spill_arbiter_ref().register(&large);
    for expected in [17, 42] {
        let (row, _charge) = reader.next_charged_batch(None, "Replay").unwrap().unwrap();
        assert_eq!(row.get_row(0), [ScalarValue::Int64(expected)]);
    }
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(large.lock().bytes(), 0);
    assert_eq!(small.lock().bytes(), 4 * 1024);
    assert_eq!(pool.reserved_bytes(), 4 * 1024);

    // Two drivers claim different frames from the same stream under pressure.
    large.lock().try_grow(12 * 1024).unwrap();
    let reader = stored.reader(batch(0, 1).schema);
    let start = std::sync::Barrier::new(2);
    let mut values = std::thread::scope(|scope| {
        let read_one = || {
            start.wait();
            let batch = reader.next_batch().unwrap().unwrap();
            match batch.column(0).get_scalar(0) {
                ScalarValue::Int64(value) => value,
                value => panic!("unexpected replay value {value:?}"),
            }
        };
        let first = scope.spawn(read_one);
        let second = scope.spawn(read_one);
        [first.join().unwrap(), second.join().unwrap()]
    });
    values.sort_unstable();
    assert_eq!(values, [17, 42]);
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(pool.reserved_bytes(), 4 * 1024);

    drop((large_registration, small_registration));
    large.lock().try_grow(12 * 1024).unwrap();
    let reader = stored.reader(batch(0, 1).schema);
    let error = reader.next_batch().unwrap_err();
    assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), pool.limit_bytes());
}

#[test]
fn disk_backed_operator_output_arbitrates_without_a_cte() {
    let parent = MemoryPool::new(32 * 1024);
    let first = MemoryPool::for_execution(Some(&parent), None);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let mut buffer = SpillableBatchBuffer::new(
        Some(first.clone()),
        Some(runtime),
        OperatorMetrics::new_arc(),
        "Rollup output",
    )
    .spill_output(true);
    buffer.push(batch(42, 1)).unwrap();
    let stream = buffer.finish().unwrap();
    let victim = Arc::new(Mutex::new(MemoryReservation::new(
        Some(first.clone()),
        "victim",
    )));
    victim.lock().try_grow(parent.limit_bytes()).unwrap();
    let _registration = first.spill_arbiter_ref().register(&victim);
    assert_eq!(
        stream
            .next_charged_batch(Some(first.clone()), "Rollup")
            .unwrap()
            .unwrap()
            .0
            .get_row(0),
        [ScalarValue::Int64(42)]
    );
    assert_eq!(victim.lock().bytes(), 0);
    assert_eq!(parent.reserved_bytes(), 0);
}

#[test]
fn resident_replay_exposes_only_remaining_batches_with_reader_schema() {
    let schema = batch(0, 1).schema;
    let source = BatchStream::from_references(vec![batch(0, 1), batch(1, 1)]);
    let buffer = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "Cte");
    let stored = source.into_replayable(buffer, &|| Ok(())).unwrap();
    let alias = Arc::new(Schema::new(vec![Field::new(
        "alias",
        DataType::Int64,
        false,
    )]));
    let reader = stored.reader(alias.clone());
    reader.next_batch().unwrap().unwrap();
    let remaining = reader.memory_batches().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].schema, alias);
    assert_eq!(remaining[0].get_row(0), [ScalarValue::Int64(1)]);
    assert_eq!(stored.reader(schema).memory_batches().unwrap().len(), 2);
}

#[test]
fn cancelled_pull_materialization_releases_cached_memory_and_scratch() {
    let pool = MemoryPool::new(16 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let dir = runtime.query_dir().to_path_buf();
    let metrics = OperatorMetrics::new_arc();
    let buffer = SpillableBatchBuffer::new(
        Some(pool.clone()),
        Some(runtime),
        metrics.clone(),
        "CancelledCte",
    );
    let source = BatchStream::from_pull(Box::new(|_| Ok(Some(batch(0, 128)))));
    let checks = std::cell::Cell::new(0);
    let err = source
        .into_replayable(buffer, &|| {
            checks.set(checks.get() + 1);
            if checks.get() == 24 {
                return Err(ExecError::cancelled("cancel materialization").into());
            }
            Ok(())
        })
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(metrics.snapshot().spill_files, 1);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(!dir.exists());
}

#[test]
fn ordered_ranges_preserve_batch_order_and_transfer_live_reservations() {
    let pool = MemoryPool::new(8192);
    let mut buffer = SpillableBatchBuffer::new(
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "OrderedInput",
    );
    for i in 0..7 {
        buffer.push(batch(i, 1)).unwrap();
    }
    let stream = buffer.finish().unwrap();
    let held = pool.reserved_bytes();
    let ranges = stream.into_ordered_ranges(3);
    assert_eq!(
        ranges.iter().map(BatchStream::num_rows).collect::<Vec<_>>(),
        [3, 3, 1]
    );
    assert_eq!(pool.reserved_bytes(), held);
    let values = BatchStream::concat(ranges)
        .into_batches()
        .unwrap()
        .into_iter()
        .map(|b| b.column(0).get_scalar(0))
        .collect::<Vec<_>>();
    assert_eq!(values, (0..7).map(ScalarValue::Int64).collect::<Vec<_>>());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn spill_partitions_preserve_order_and_retry_only_after_releasing_scratch() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    let pool = MemoryPool::new(128);
    let attempts = (0..6).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>();
    let seen = finish_spill_partitions(
        (0..6).collect(),
        4,
        Some(&pool),
        |i| match i {
            0 => None,
            4 => Some(128),
            _ => Some(32),
        },
        |i, parallel| {
            let previous = attempts[i].fetch_add(1, Ordering::Relaxed);
            if parallel {
                assert!(matches!(i, 1 | 2 | 3 | 5));
                let mut scratch = MemoryReservation::new(Some(pool.clone()), "partition");
                scratch.try_grow(32)?;
                if i == 2 {
                    return Ok(PartitionResult::Retry(i));
                }
            } else {
                assert!(matches!(i, 0 | 4) || (i == 2 && previous == 1));
                assert_eq!(pool.reserved_bytes(), 0);
            }
            Ok(PartitionResult::Complete(BatchStream::from_references(
                vec![batch(i as i64, 1)],
            )))
        },
    )
    .unwrap()
    .into_batches()
    .unwrap();
    assert_eq!(attempts[2].load(Ordering::Relaxed), 2);
    for (i, row) in seen.iter().enumerate() {
        assert_eq!(row.get_row(0), vec![ScalarValue::Int64(i as i64)]);
    }
    assert_eq!(seen.len(), 6);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn concatenation_and_forwarding_keep_shared_slabs_reserved_until_last_owner() {
    let data = batch(0, 128);
    let pool = MemoryPool::new(16 * 1024);
    let metrics = OperatorMetrics::new_arc();
    let make = || {
        let mut buffer = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            None,
            Arc::clone(&metrics),
            "TestBuffer",
        );
        buffer.push(data.clone()).unwrap();
        buffer.finish().unwrap()
    };
    let first = make();
    let single_charge = pool.reserved_bytes();
    let second = make();
    let both_charged = pool.reserved_bytes();
    assert!(both_charged < single_charge * 2);
    let concatenated = BatchStream::concat([first, second]);
    assert_eq!(pool.reserved_bytes(), both_charged);

    let (_, charge) = concatenated
        .next_charged_batch(Some(Arc::clone(&pool)), "TestConsumer")
        .unwrap()
        .unwrap();
    assert_eq!(pool.reserved_bytes(), both_charged);
    drop(charge);
    assert_eq!(pool.reserved_bytes(), single_charge);
    assert!(concatenated.next_batch().unwrap().is_some());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn collecting_drivers_share_the_spillable_memory_budget() {
    let pool = MemoryPool::new(32 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let metrics = OperatorMetrics::new_arc();
    let mut streams = Vec::new();
    for driver in 0..4 {
        let mut buffer = SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime.clone()),
            metrics.clone(),
            "ParallelCollect",
        )
        .split_budget(4);
        buffer.push(batch(driver, 128)).unwrap();
        buffer.push(batch(driver, 128)).unwrap();
        streams.push(buffer.finish().unwrap());
    }
    let stream = BatchStream::concat(streams);
    assert_eq!(stream.num_rows(), 1024);
    assert_eq!(metrics.snapshot().spill_files, 4);
    assert!(pool.reserved_bytes() <= pool.limit_bytes() / 4);
    let total: usize = stream
        .into_batches()
        .unwrap()
        .iter()
        .map(RowVector::active_rows)
        .sum();
    assert_eq!(total, 1024);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn auto_spill_keeps_queue_order_and_cleans_files() {
    let pool = MemoryPool::new(4 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let dir = runtime.query_dir().to_path_buf();
    let metrics = OperatorMetrics::new_arc();
    let mut buffer = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        Some(runtime.clone()),
        Arc::clone(&metrics),
        "Timeline",
    );
    buffer.push(batch(1, 1)).unwrap();
    buffer.push(batch(2, 512)).unwrap();
    buffer.push(batch(514, 1)).unwrap();
    let stream = buffer.finish().unwrap();
    assert_eq!(stream.num_rows(), 514);
    assert_eq!(stream.num_batches(), 3);
    assert_eq!(metrics.snapshot().spill_files, 1);
    assert!(metrics.snapshot().spilled_bytes > 0);
    assert!(pool.reserved_bytes() > 0);
    for expected in [1, 2, 514] {
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(batch.column(0).get_scalar(0), ScalarValue::Int64(expected));
    }
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
    drop(stream);
    drop(runtime);
    assert!(!dir.exists());
}

#[test]
fn precharged_push_preserves_soft_limit_spill_order_and_zeroes_pool() {
    let pool = MemoryPool::new(4 * 1024);
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let dir = runtime.query_dir().to_path_buf();
    let metrics = OperatorMetrics::new_arc();
    let mut buffer = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        Some(runtime.clone()),
        Arc::clone(&metrics),
        "Precharged",
    );

    let b1 = batch(10, 1);
    let p1 = try_precharge_batch(b1, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();
    assert!(p1.is_precharged());
    let b2 = batch(20, 512);
    // Large batch either fails hard limit (returns uncharged) or exceeds soft_limit (1 KiB) on
    // push.
    let p2 = try_precharge_batch(b2, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();
    let b3 = batch(30, 1);
    // Precharged BEFORE buffer transitioned to spilling; push_precharged must drop p3 and
    // spill b3 to preserve exact FIFO order without leaking its reservation.
    let p3 = try_precharge_batch(b3, Some(Arc::clone(&pool)), "Precharged", true, None).unwrap();

    buffer.push_precharged(p1).unwrap();
    assert!(!buffer.is_spilling());
    buffer.push_precharged(p2).unwrap();
    assert!(buffer.is_spilling());
    buffer.push_precharged(p3).unwrap();

    let stream = buffer.finish().unwrap();
    assert_eq!(stream.num_rows(), 514);
    assert_eq!(stream.num_batches(), 3);
    assert_eq!(metrics.snapshot().spill_files, 1);
    for expected in [10, 20, 30] {
        let out = stream.next_batch().unwrap().unwrap();
        assert_eq!(out.column(0).get_scalar(0), ScalarValue::Int64(expected));
    }
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
    drop(stream);
    drop(runtime);
    assert!(!dir.exists());
}

#[test]
fn precharged_wave_budget_respects_soft_limit_and_avoids_premature_spill() {
    let pool = MemoryPool::new(32 * 1024);
    let soft_limit = pool.limit_bytes() / 4; // 8 KiB
    let runtime = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
    let dir = runtime.query_dir().to_path_buf();
    let metrics = OperatorMetrics::new_arc();
    let mut buffer = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        Some(runtime.clone()),
        Arc::clone(&metrics),
        "WaveBudget",
    );

    let wave_budget = std::sync::atomic::AtomicUsize::new(buffer.soft_limit_headroom());
    assert_eq!(
        wave_budget.load(std::sync::atomic::Ordering::Relaxed),
        soft_limit
    );

    // Precharge 16 batches (~2 KiB each = 32 KiB total = 4x soft_limit) concurrently before
    // pushing any of them. The wave budget must cap live reservations strictly at soft_limit.
    let mut prepared = Vec::new();
    for i in 0..16i64 {
        let b = batch(i * 1000, 256);
        let p = try_precharge_batch(
            b,
            Some(Arc::clone(&pool)),
            "WaveBudget",
            true,
            Some(&wave_budget),
        )
        .unwrap();
        prepared.push(p);
    }
    assert!(
        pool.peak_bytes() <= soft_limit,
        "wave precharge peak {} exceeded soft_limit {}",
        pool.peak_bytes(),
        soft_limit
    );
    assert!(
        prepared.iter().any(|p| p.is_precharged()),
        "at least one batch must fit within soft_limit"
    );
    assert!(
        prepared.iter().any(|p| !p.is_precharged()),
        "batches beyond soft_limit must skip precharge instead of spiking pool"
    );

    for p in prepared {
        buffer.push_precharged(p).unwrap();
    }
    assert!(buffer.is_spilling());
    assert!(
        pool.peak_bytes() <= soft_limit,
        "post-push peak {} exceeded soft_limit {}",
        pool.peak_bytes(),
        soft_limit
    );

    let stream = buffer.finish().unwrap();
    assert_eq!(stream.num_batches(), 16);
    assert_eq!(stream.num_rows(), 16 * 256);
    for i in 0..16i64 {
        let out = stream.next_batch().unwrap().unwrap();
        assert_eq!(out.column(0).get_scalar(0), ScalarValue::Int64(i * 1000));
    }
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
    drop(stream);
    drop(runtime);
    assert!(!dir.exists());
}

#[test]
fn shared_pull_preserves_counts_and_streams_concurrently_without_duplicates() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let total_batches = 64usize;
    let rows_per_batch = 16usize;
    let next_idx = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&next_idx);
    let stream = Arc::new(BatchStream::from_shared_pull(
        Arc::new(move |check| {
            check()?;
            let i = counter.fetch_add(1, Ordering::Relaxed);
            if i >= total_batches {
                return Ok(None);
            }
            Ok(Some(batch((i * rows_per_batch) as i64, rows_per_batch)))
        }),
        total_batches,
        total_batches * rows_per_batch,
    ));
    assert_eq!(stream.num_batches(), total_batches);
    assert_eq!(stream.num_rows(), total_batches * rows_per_batch);

    let seen = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let s = Arc::clone(&stream);
                scope.spawn(move || {
                    let mut vals = Vec::new();
                    while let Some(b) = s.next_batch().unwrap() {
                        for r in 0..b.num_rows {
                            let ScalarValue::Int64(v) = b.column(0).get_scalar(r) else {
                                panic!("expected Int64");
                            };
                            vals.push(v);
                        }
                    }
                    vals
                })
            })
            .collect();
        let mut all = Vec::new();
        for h in handles {
            all.extend(h.join().unwrap());
        }
        all
    });
    let mut sorted = seen;
    sorted.sort_unstable();
    let expected: Vec<i64> = (0..(total_batches * rows_per_batch) as i64).collect();
    assert_eq!(sorted, expected);
}

#[test]
fn sixteen_drivers_pop_and_churn_reservations_within_the_pool_limit() {
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;

    const DRIVERS: usize = 16;
    const BATCHES: usize = 128;
    const ROWS: usize = 64;
    const LIMIT: usize = 1 << 20;
    let pool = MemoryPool::new(LIMIT);
    let mut buffer = SpillableBatchBuffer::new(
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "ContendedStream",
    );
    for b in 0..BATCHES {
        buffer.push(batch((b * ROWS) as i64, ROWS)).unwrap();
    }
    let stream = buffer.finish().unwrap();
    assert!(pool.reserved_bytes() > 0);

    let rows = AtomicUsize::new(0);
    let total = AtomicI64::new(0);
    let workers = goose_exec::pool::MorselThreadPool::new(DRIVERS);
    workers.scope(DRIVERS, &|driver| {
        let mut churn = MemoryReservation::new(Some(pool.clone()), "Churn");
        while let Some(popped) = stream.next_batch().unwrap() {
            rows.fetch_add(popped.num_rows, Relaxed);
            for row in 0..popped.num_rows {
                let ScalarValue::Int64(v) = popped.column(0).get_scalar(row) else {
                    panic!("expected an Int64 row");
                };
                total.fetch_add(v, Relaxed);
            }
            // Sixteen drivers together request more than the remaining headroom.
            for step in 1..=8 {
                let bytes = step * 1024 * (driver + 1);
                if churn.try_grow(bytes).is_ok() {
                    churn.shrink(bytes);
                }
            }
        }
        assert_eq!(churn.bytes(), 0);
    });

    let n = BATCHES * ROWS;
    assert_eq!(rows.into_inner(), n);
    assert_eq!(total.into_inner(), (n * (n - 1) / 2) as i64);
    assert!(stream.next_batch().unwrap().is_none());
    drop(stream);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= LIMIT);
}

#[test]
fn batch_coalescer_merges_tiny_batches_under_memory_pool_and_spill() {
    let pool = MemoryPool::new(512 << 10);
    let metrics = OperatorMetrics::new_arc();
    let mut buffer = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        None,
        Arc::clone(&metrics),
        "CoalescedStream",
    )
    .coalesce(64);
    for i in 0..500i64 {
        buffer.push(batch(i, 1)).unwrap();
    }
    let stream = buffer.finish().unwrap();
    assert_eq!(stream.num_rows(), 500);
    assert!(
        stream.num_batches() <= 9,
        "expected coalesced dense batches, got {}",
        stream.num_batches()
    );
    let mut values = Vec::new();
    while let Some(b) = stream.next_batch().unwrap() {
        for r in 0..b.num_rows {
            let ScalarValue::Int64(v) = b.column(0).get_scalar(r) else {
                panic!("expected Int64");
            };
            values.push(v);
        }
    }
    assert_eq!(values, (0..500i64).collect::<Vec<_>>());
    drop(stream);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn absorb_eval_scope_resize_releases_scope_bytes_on_untracked_or_cross_pool_mismatch() {
    // (1) `self.pool == None` must drop `scope` naturally instead of stealing & leaking `held`.
    let pool_a = MemoryPool::new(16 * 1024);
    let scope_a = pool_a.enter_eval_memory_scope();
    goose_vector::eval_memory::try_reserve_eval_bytes(4096).unwrap();
    assert_eq!(pool_a.reserved_bytes(), 4096);
    let mut untracked = MemoryReservation::new(None, "UntrackedTarget");
    untracked.absorb_eval_scope_resize(scope_a, 2048).unwrap();
    assert_eq!(
        pool_a.reserved_bytes(),
        0,
        "untracked reservation must not leak scope bytes on scope's pool"
    );
    assert_eq!(untracked.bytes(), 2048);

    // (2) Cross-pool `self.pool == Some(pool_b)` while `scope` belongs to `pool_a` (even when
    // `pool_b` already holds unrelated reservations >= `held`): `pool_a` must drop back to 0 and
    // `pool_b` must resize cleanly without underflowing on drop.
    let pool_b = MemoryPool::new(32 * 1024);
    let mut anchor_b = MemoryReservation::new(Some(pool_b.clone()), "AnchorB");
    anchor_b.try_grow(8192).unwrap();
    let scope_a2 = pool_a.enter_eval_memory_scope();
    goose_vector::eval_memory::try_reserve_eval_bytes(4096).unwrap();
    assert_eq!(pool_a.reserved_bytes(), 4096);

    let mut res_b = MemoryReservation::new(Some(pool_b.clone()), "CrossPoolTarget");
    res_b.absorb_eval_scope_resize(scope_a2, 1024).unwrap();
    assert_eq!(
        pool_a.reserved_bytes(),
        0,
        "cross-pool absorb must release scope bytes back to pool_a"
    );
    assert_eq!(pool_b.reserved_bytes(), 8192 + 1024);
    drop(res_b);
    assert_eq!(pool_b.reserved_bytes(), 8192);
    drop(anchor_b);
    assert_eq!(pool_b.reserved_bytes(), 0);

    // (3) Same-pool `absorb_eval_scope_resize` at 100% capacity transfers without double-charging.
    let pool_c = MemoryPool::new(4096);
    let scope_c = pool_c.enter_eval_memory_scope();
    goose_vector::eval_memory::try_reserve_eval_bytes(4096).unwrap();
    let mut res_c = MemoryReservation::new(Some(pool_c.clone()), "SamePoolTarget");
    res_c.absorb_eval_scope_resize(scope_c, 4096).unwrap();
    assert_eq!(pool_c.reserved_bytes(), 4096);
    assert_eq!(pool_c.peak_bytes(), 4096);
    drop(res_c);
    assert_eq!(pool_c.reserved_bytes(), 0);
}

#[test]
fn batch_stream_recharges_on_pool_mismatch_and_prevents_asof_cursor_leak() {
    use goose_exec::test_utils::operators::asof_join::Cursor;
    use goose_ir::BinaryOp;
    use goose_ir::col;
    use goose_ir::lit;

    // Build a stream from an unpooled `SpillableBatchBuffer` (slots carry `MemoryReservation {
    // pool: None }`).
    let make_unpooled_stream = || {
        let mut buf =
            SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "UnpooledSrc");
        buf.push(batch(10, 32)).unwrap();
        buf.finish().unwrap()
    };

    // (a) `next_charged_batch_checking` must re-charge onto `pool_dst`.
    let pool_dst = MemoryPool::new(64 * 1024);
    let stream = make_unpooled_stream();
    let (popped, charge) = stream
        .next_charged_batch_checking(Some(pool_dst.clone()), "DstCharge", &|| Ok(()))
        .unwrap()
        .unwrap();
    assert_eq!(popped.num_rows, 32);
    assert!(
        charge.pool().is_some_and(|p| Arc::ptr_eq(p, &pool_dst)),
        "returned reservation must belong to destination pool"
    );
    assert!(pool_dst.reserved_bytes() > 0);
    drop(charge);
    drop(popped);
    assert_eq!(pool_dst.reserved_bytes(), 0);

    // (b) Cross-pool `next_charged_batch_checking` releases `pool_src` and charges `pool_dst`.
    let pool_src = MemoryPool::new(64 * 1024);
    let mut src_buf = SpillableBatchBuffer::new(
        Some(pool_src.clone()),
        None,
        OperatorMetrics::new_arc(),
        "PooledSrc",
    );
    src_buf.push(batch(0, 32)).unwrap();
    let src_stream = src_buf.finish().unwrap();
    assert!(pool_src.reserved_bytes() > 0);
    let (_b, dst_charge) = src_stream
        .next_charged_batch_checking(Some(pool_dst.clone()), "Recharged", &|| Ok(()))
        .unwrap()
        .unwrap();
    assert_eq!(pool_src.reserved_bytes(), 0);
    assert!(pool_dst.reserved_bytes() > 0);
    drop(dst_charge);
    assert_eq!(pool_dst.reserved_bytes(), 0);

    // (c) `collect_bounded` on an unpooled stream must enforce `tight_pool` admission.
    let tight_pool = MemoryPool::new(16);
    let err = make_unpooled_stream()
        .collect_bounded(&tight_pool, 4_096, "TightCollect", &|| Ok(()))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    let collected = make_unpooled_stream()
        .collect_bounded(&pool_dst, 4_096, "BoundedCollect", &|| Ok(()))
        .unwrap();
    assert_eq!(collected.len(), 1);
    assert_eq!(pool_dst.reserved_bytes(), 0);

    // (d) `asof_join::Cursor::ensure_batch` evaluating computed key expressions over an unpooled
    // `BatchStream` must charge `pool_dst` without leaking `EvalMemoryScope` allocations.
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let computed_group = goose_ir::Expr::BinaryExpr {
        left: Box::new(col("n")),
        op: BinaryOp::Add,
        right: Box::new(lit(ScalarValue::Int64(1))),
        data_type: DataType::Int64,
    };
    let mut cursor = Cursor::new(
        make_unpooled_stream(),
        vec![computed_group],
        col("n"),
        schema,
    );
    assert!(
        cursor
            .ensure_batch(Some(pool_dst.clone()), &|| Ok(()))
            .unwrap()
    );
    assert!(pool_dst.reserved_bytes() > 0);
    drop(cursor);
    assert_eq!(
        pool_dst.reserved_bytes(),
        0,
        "asof_join::Cursor::ensure_batch must leave zero leaked bytes on destination pool"
    );

    // (e) `next_charged_batch_checking(None, ...)` on a pooled stream must preserve the source
    // pool's live reservation while the batch is held, rather than dropping it to untracked.
    let owner = OperatorMetrics::new_arc();
    let mut keep_buf =
        SpillableBatchBuffer::new(Some(pool_src.clone()), None, owner.clone(), "PooledKeepSrc");
    keep_buf.push(batch(0, 32)).unwrap();
    let keep_stream = keep_buf.finish().unwrap();
    let expected_reserved = pool_src.reserved_bytes();
    assert!(expected_reserved > 0);
    let (_kept_batch, kept_charge) = keep_stream
        .next_charged_batch_checking(None, "PreservePool", &|| Ok(()))
        .unwrap()
        .unwrap();
    assert!(
        kept_charge
            .pool()
            .is_some_and(|p| p.same_budget(&pool_src) && !p.same_budget(&pool_dst)),
        "pool=None must preserve the batch's existing source-pool reservation"
    );
    assert_eq!(pool_src.reserved_bytes(), expected_reserved);
    assert_eq!(
        owner.snapshot().active_reserved_bytes,
        expected_reserved as u64
    );
    drop(kept_charge);
    assert_eq!(owner.snapshot().active_reserved_bytes, 0);
    assert_eq!(pool_src.reserved_bytes(), 0);
}

#[test]
fn collect_bounded_deflates_fragmented_spilled_frames_within_tight_pool() {
    let dir = std::env::temp_dir().join(format!(
        "goose_collect_bounded_compact_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("pay", DataType::Utf8, false),
    ]));
    let runtime: Arc<dyn goose_vector::SpillRuntime> = Arc::new(DiskSpillRuntime::new(&dir));
    let pool = MemoryPool::new(1 << 20);

    // Build 4 per-driver spilled buffers containing 6 partial 2,600-row GooseFrame batches
    // (15,600 rows total, ~580 KiB decoded). Uncompacted GooseFrame mounting would pin
    // 6 * (131,072 + 65,536) = 1,179,648 bytes (> 1 MiB); streaming slab deflation + 4,096-row
    // coalescing keeps peak and retained memory well inside the 1 MiB pool.
    let chunk_rows = 2_600usize;
    let num_chunks = 6usize;
    let mut streams = Vec::with_capacity(num_chunks);
    for chunk in 0..num_chunks {
        let base = (chunk * chunk_rows) as i64;
        let ks: Vec<_> = (0..chunk_rows as i64)
            .map(|i| ScalarValue::Int64(base + i))
            .collect();
        let vs: Vec<_> = (0..chunk_rows as i64)
            .map(|i| ScalarValue::Int64((base + i) * 3))
            .collect();
        let pays: Vec<_> = (0..chunk_rows as i64)
            .map(|i| ScalarValue::Utf8(format!("payload-{}", base + i)))
            .collect();
        let batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &pays).unwrap(),
            ],
            chunk_rows,
        )
        .unwrap();
        let mut buf = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            Some(Arc::clone(&runtime)),
            OperatorMetrics::new_arc(),
            "FragmentedSpill",
        )
        .spill_output(true);
        buf.push(batch).unwrap();
        streams.push(buf.finish().unwrap());
    }
    let combined = BatchStream::concat(streams);
    assert!(combined.has_disk_segments());
    assert_eq!(pool.reserved_bytes(), 0);

    let collected = combined
        .collect_bounded(&pool, 4_096, "ResultCollect", &|| Ok(()))
        .unwrap();
    assert_eq!(pool.reserved_bytes(), 0);

    let batch_lengths: Vec<usize> = collected.iter().map(RowVector::active_rows).collect();
    assert_eq!(batch_lengths, vec![4_096, 4_096, 4_096, 3_312]);

    let mut unique_slabs = std::collections::BTreeMap::new();
    let mut next_expected = 0i64;
    for b in &collected {
        b.visit_allocations(|id, sz| {
            unique_slabs.insert(id, sz);
        });
        for row in 0..b.active_rows() {
            assert_eq!(
                b.column(0).get_scalar(row),
                ScalarValue::Int64(next_expected)
            );
            assert_eq!(
                b.column(1).get_scalar(row),
                ScalarValue::Int64(next_expected * 3)
            );
            assert_eq!(
                b.column(2).get_scalar(row),
                ScalarValue::Utf8(format!("payload-{next_expected}"))
            );
            next_expected += 1;
        }
    }
    assert_eq!(next_expected, (chunk_rows * num_chunks) as i64);
    let retained_slab_bytes: usize = unique_slabs.values().sum();
    assert!(
        retained_slab_bytes < 700 * 1024,
        "expected compacted slabs < 700 KiB, got {retained_slab_bytes}"
    );

    // Ample-headroom bounded pools must preserve exact incoming batch boundaries rather than
    // eagerly coalescing small batches.
    let ample_pool = MemoryPool::new(32 << 20);
    let small_stream = BatchStream::from_references(vec![
        batch(0, 10),
        batch(10, 10),
        batch(20, 10),
        batch(30, 10),
    ]);
    let preserved = small_stream
        .collect_bounded(&ample_pool, 4_096, "AmpleCollect", &|| Ok(()))
        .unwrap();
    let preserved_lens: Vec<usize> = preserved.iter().map(RowVector::active_rows).collect();
    assert_eq!(preserved_lens, vec![10, 10, 10, 10]);
    assert_eq!(ample_pool.reserved_bytes(), 0);

    // Under pressure, coalesced batches must never exceed `max_batch_rows`.
    let capped_chunks = 10usize;
    let capped_rows = 1_500usize;
    let mut capped_streams = Vec::with_capacity(capped_chunks);
    for chunk in 0..capped_chunks {
        let base = (chunk * capped_rows) as i64;
        let ks: Vec<_> = (0..capped_rows as i64)
            .map(|i| ScalarValue::Int64(base + i))
            .collect();
        let vs: Vec<_> = (0..capped_rows as i64)
            .map(|i| ScalarValue::Int64((base + i) * 2))
            .collect();
        let pays: Vec<_> = (0..capped_rows as i64)
            .map(|i| ScalarValue::Utf8(format!("payload-{}", base + i)))
            .collect();
        let b = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &pays).unwrap(),
            ],
            capped_rows,
        )
        .unwrap();
        let mut buf = SpillableBatchBuffer::new(
            Some(Arc::clone(&pool)),
            Some(Arc::clone(&runtime)),
            OperatorMetrics::new_arc(),
            "CappedSpill",
        )
        .spill_output(true);
        buf.push(b).unwrap();
        capped_streams.push(buf.finish().unwrap());
    }
    let capped_collected = BatchStream::concat(capped_streams)
        .collect_bounded(&pool, 2_048, "ResultCollect", &|| Ok(()))
        .unwrap();
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(
        capped_collected.iter().all(|b| b.active_rows() <= 2_048),
        "coalesced batch exceeded max_batch_rows=2048"
    );
    assert_eq!(
        capped_collected
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        capped_chunks * capped_rows
    );

    let _ = std::fs::remove_dir_all(&dir);
}
