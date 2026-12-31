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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::error::ExecError;
use goose_exec::test_utils::spill_arbiter::*;
use goose_ir::ErrorCode;

struct Victim {
    held: usize,
    written: u64,
    growth: usize,
    fail_after_write: bool,
    calls: AtomicUsize,
}

impl Victim {
    fn new(held: usize, written: u64) -> Self {
        Self {
            held,
            written,
            growth: 0,
            fail_after_write: false,
            calls: 0.into(),
        }
    }
}

impl SpillConsumer for Victim {
    fn reclaimable_bytes(&self) -> usize {
        self.held
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        work.record(self.written, 0, self.growth)?;
        if self.fail_after_write {
            exn::bail!(ExecError::memory_limit_exceeded(
                "could not encode second partial group"
            ));
        }
        Ok(self.held)
    }
}

fn denied() -> exn::Result<(), ExecError> {
    exn::bail!(ExecError::memory_limit_exceeded("blocked frame admission"))
}

#[test]
fn partial_spill_failure_is_terminal_even_for_memory_errors() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let first = Arc::new(Victim {
        fail_after_write: true,
        ..Victim::new(1024, 80)
    });
    let second = Arc::new(Victim::new(1024, 40));
    let _first = arbiter.register(&first);
    let _second = arbiter.register(&second);
    let err = arbiter.retry(denied, || Ok(())).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert!(err.to_string().contains("second partial group"));
    assert_eq!(arbiter.arbitration.lock().written, 80);
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn registered_empty_and_cancelled_consumers_are_not_spilled() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let empty = Arc::new(Victim::new(0, 5));
    let _empty = arbiter.register(&empty);
    assert_eq!(
        arbiter.retry(denied, || Ok(())).unwrap_err().code,
        ErrorCode::MemoryLimitExceeded
    );
    let live = Arc::new(Victim::new(64, 50));
    let _live = arbiter.register(&live);
    let result = arbiter.retry(denied, || {
        Err(exn::Exn::new(ExecError::cancelled("cancel")))
    });
    assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);
}

/// Admit one replay frame per spill of `victim`, stopping at the first error.
fn replay_frames(arbiter: &SpillArbiter, victim: &Victim, frames: usize) -> Option<String> {
    (0..frames).find_map(|frame| {
        arbiter
            .retry(
                || {
                    if victim.calls.load(Ordering::SeqCst) > frame {
                        Ok(())
                    } else {
                        denied()
                    }
                },
                || Ok(()),
            )
            .err()
            .map(|error| error.to_string())
    })
}

#[test]
fn productive_evictions_stream_beyond_the_byte_budget() {
    // Each eviction writes one byte and returns 64: far more than the budget
    // passes through disk, but every write was repaid by released memory.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim::new(64, 1));
    let _registration = arbiter.register(&victim);
    assert_eq!(replay_frames(&arbiter, &victim, 800), None);
    let usage = arbiter.arbitration.lock();
    assert_eq!((usage.stalled_attempts, usage.written), (0, 0));
}

#[test]
fn forced_io_is_bounded_across_distinct_replay_frames() {
    // Each eviction writes 30 bytes to release one: the excess accumulates.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim::new(1, 30));
    let _registration = arbiter.register(&victim);
    let error = replay_frames(&arbiter, &victim, 80).expect("thrashing must exhaust the budget");
    assert!(error.contains("forced spill"), "{error}");
    assert!(victim.calls.load(Ordering::SeqCst) <= 3);
    assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);

    // Writer growth that retains the released charge is not progress either.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim {
        growth: 64,
        ..Victim::new(64, 30)
    });
    let _registration = arbiter.register(&victim);
    let error = replay_frames(&arbiter, &victim, 80).expect("retained writes must count");
    assert!(error.contains("forced spill"), "{error}");
}

#[test]
fn writer_growth_does_not_prevent_retrying_a_frame_or_other_victims() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let first = Arc::new(Victim {
        growth: 1024,
        ..Victim::new(900, 2)
    });
    let second = Arc::new(Victim::new(100, 1));
    let _first = arbiter.register(&first);
    let _second = arbiter.register(&second);
    arbiter
        .retry(
            || {
                if second.calls.load(Ordering::SeqCst) > 0 {
                    Ok(())
                } else {
                    denied()
                }
            },
            || Ok(()),
        )
        .unwrap();
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 1);

    let zero = Arc::new(SpillArbiter::new(4096));
    let _registered = zero.register(&first);
    for _ in 0..MAX_STALLED_SPILLS {
        assert!(zero.retry(denied, || Ok(())).is_err());
    }
    assert!(
        zero.retry(denied, || Ok(()))
            .unwrap_err()
            .to_string()
            .contains("stalled attempts")
    );
}

#[test]
fn failed_or_cancelled_fused_migration_never_publishes_partial_groups() {
    use std::cell::Cell;
    use std::sync::atomic::AtomicBool;

    use goose_exec::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::ext::MemoryPoolTestExt;
    use goose_exec::test_utils::operators::hash_agg::HashAggExec;
    use goose_exec::test_utils::operators::hash_agg::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_vector::IoError;
    use goose_vector::RowVector;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;
    use parking_lot::Mutex;

    // Enough groups for the slot array alone to exceed a partial chunk's scratch.
    const GROUPS: usize = 8192;

    #[derive(Clone)]
    enum Fault {
        DiskFull {
            pool: Arc<MemoryPool>,
            table_bytes: usize,
        },
        CancelAtPoll(usize),
        CancelOnWrite(Arc<AtomicBool>),
        DenyResume(Arc<Mutex<MemoryReservation>>),
    }

    impl SpillFileWriter for Fault {
        fn retained_bytes(&self) -> usize {
            match self {
                Self::DenyResume(held) => held.lock().bytes(),
                _ => 0,
            }
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            match self {
                Self::DiskFull { pool, table_bytes } => {
                    // At this power of two the key and hash arrays are equal in
                    // size, and two u32 slots per group match each u64 count.
                    // Half the table stays charged alongside the emitted slice.
                    let live = pool.reserved_bytes();
                    assert!(live >= *table_bytes / 2 + batch.approx_memory_bytes());
                    assert!(live + GROUPS * size_of::<u64>() < *table_bytes);
                    exn::bail!(IoError::internal("disk full during fused agg eviction"))
                }
                Self::CancelOnWrite(cancelled) => cancelled.store(true, Ordering::SeqCst),
                Self::DenyResume(held) => held.lock().try_resize(1).unwrap(),
                Self::CancelAtPoll(_) => unreachable!("uses the disk runtime"),
            }
            Ok(1)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            panic!("a failed eviction must not publish a reader")
        }
    }

    impl SpillRuntime for Fault {
        fn create_spill_file(&self, _tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(self.clone()))
        }
        fn bytes_spilled(&self) -> u64 {
            0
        }
        fn files_created(&self) -> u64 {
            0
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]));
    let agg = Arc::new(
        HashAggExec::new(
            vec![col("k")],
            &[goose_ir::count_star()],
            &schema,
            HashAggMode::Single,
            out_schema,
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );

    let make_batch = |start: i64, rows: usize| {
        let vals: Vec<_> = (start..start + rows as i64)
            .map(ScalarValue::Int64)
            .collect();
        let col = Vector::from_scalars(&DataType::Int64, &vals).unwrap();
        RowVector::new_with_rows(Arc::clone(&schema), vec![col], rows).unwrap()
    };

    let pool = MemoryPool::new(8 * 1024 * 1024);
    // Measure the same table after normal ingestion releases its register file.
    let mut probe = agg.fused_sink(&schema, Arc::clone(&pool)).unwrap();
    let minimum = pool.reserved_bytes();
    probe.ingest(make_batch(0, GROUPS), None).unwrap();
    let outcome = probe.finish().unwrap();
    let table_bytes = pool.reserved_bytes();
    assert!(table_bytes > 0);
    drop(outcome);
    assert_eq!(pool.reserved_bytes(), 0);
    let tight = MemoryPool::new(minimum);
    for fault in [
        Fault::DiskFull {
            pool: pool.clone(),
            table_bytes,
        },
        Fault::CancelAtPoll(0),
        Fault::CancelAtPoll(1),
        Fault::CancelAtPoll(2),
        Fault::CancelOnWrite(Arc::new(AtomicBool::new(false))),
        Fault::DenyResume(Arc::new(Mutex::new(MemoryReservation::new(
            Some(tight.clone()),
            "writer",
        )))),
    ] {
        let pool = if matches!(fault, Fault::DenyResume(_)) {
            tight.clone()
        } else {
            pool.clone()
        };
        let dir = tempfile::tempdir().unwrap();
        let runtime: Arc<dyn SpillRuntime> = if matches!(fault, Fault::CancelAtPoll(_)) {
            Arc::new(goose_io::DiskSpillRuntime::new(dir.path()))
        } else {
            Arc::new(fault.clone())
        };
        let agg = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&pool)));
        let spill = Arc::new(AggSpillCoordinator::new(
            Arc::clone(&agg),
            runtime,
            64,
            Some(&pool),
            1,
        ));
        let mut sink = agg
            .fused_sink_with_spill(&schema, Some(spill), Arc::clone(&pool))
            .expect("fusible grouped count");
        let evict = || {
            pool.spill_arbiter_ref()
                .retry(denied, || Ok(()))
                .unwrap_err()
        };
        let error = match fault {
            Fault::DiskFull { .. } => {
                sink.ingest(make_batch(0, GROUPS), None).unwrap();
                let err = evict();
                assert!(
                    err.to_string()
                        .contains("disk full during fused agg eviction"),
                    "{err}"
                );
                err
            }
            Fault::CancelAtPoll(n) => {
                sink.ingest(make_batch(0, 1025), None).unwrap();
                let polls = Cell::new(0);
                let err = sink
                    .flush_memory(&|| {
                        let i = polls.get();
                        polls.set(i + 1);
                        if i == n {
                            return Err(exn::Exn::new(ExecError::cancelled("cancel migration")));
                        }
                        Ok(())
                    })
                    .unwrap_err();
                assert_eq!(err.code, ErrorCode::Cancelled);
                assert_eq!(polls.get(), n + 1);
                err
            }
            Fault::CancelOnWrite(cancelled) => {
                // One row is staged until the final flush. No next chunk can poll.
                sink.ingest(make_batch(0, 1), None).unwrap();
                let err = sink
                    .flush_memory(&|| {
                        if cancelled.load(Ordering::SeqCst) {
                            exn::bail!(ExecError::cancelled("cancel during last write"));
                        }
                        Ok(())
                    })
                    .unwrap_err();
                assert_eq!(err.code, ErrorCode::Cancelled);
                assert_eq!(err.message, "cancel during last write");
                err
            }
            Fault::DenyResume(held) => {
                // An explicit eviction returns the full driver charge. One
                // byte retained by the writer prevents the next admission.
                sink.ingest(make_batch(0, 1), None).unwrap();
                sink.flush_memory(&|| Ok(())).unwrap();
                let err = sink.ingest(make_batch(1, 1), None).unwrap_err();
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                assert!(err.message.contains("FusedPrimitivesAgg"), "{err}");
                assert_eq!(pool.reserved_bytes(), 1);
                held.lock().clear();
                assert_eq!(pool.reserved_bytes(), 0);
                err
            }
        };

        // Neither the arbiter nor the driver may resume a partially transferred table.
        assert!(evict().to_string().contains("blocked frame admission"));
        for subsequent in [
            sink.ingest(make_batch(2000, 8), None).unwrap_err(),
            sink.flush_memory(&|| Ok(())).unwrap_err(),
            sink.finish().err().expect("lost aggregate groups"),
        ] {
            assert_eq!(subsequent.code, error.code);
            assert_eq!(subsequent.message, error.message);
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
