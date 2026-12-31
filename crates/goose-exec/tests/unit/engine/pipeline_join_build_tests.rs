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

use goose_exec::memory_pool::MemoryPool;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use super::*;
use crate::engine::grouping::sink::AggregateSink;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::spill::AggSpillCoordinator;

#[test]
fn computed_grace_drain_leaves_room_for_repeat_output() {
    let pool = MemoryPool::new(1 << 20);
    let collector = GraceBuildCollector::new(
        vec![goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![col("s"), goose_ir::lit(409600_i64)],
        )],
        Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        2,
        2,
    );
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    for s in ["a", "b"] {
        let input = Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s.into())]).unwrap();
        collector
            .ingest_batch(RowVector::new(schema.clone(), vec![input]).unwrap())
            .unwrap();
    }
    let GraceBuildOutcome::InMemory {
        batches,
        writers,
        reservation,
        scratch,
    } = collector.into_outcome().unwrap()
    else {
        panic!("expected two buffered batches");
    };
    assert_eq!(batches.len(), 2);
    drain_grace_build(&writers, batches, reservation, scratch, 2, &|| Ok(())).unwrap();
    let mut rows = 0;
    for reader in writers.finish().unwrap().into_iter().flatten() {
        for index in 0..reader.num_batches() {
            rows += reader.read_batch(index).unwrap().num_rows;
        }
    }
    assert_eq!(rows, 2);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn saturated_grace_drain_avoids_single_row_slicing_and_coalesces_frames() {
    use goose_exec::MemoryReservation;

    let pool = MemoryPool::new(16 << 20);
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let collector = GraceBuildCollector::new(
        vec![col("k")],
        runtime,
        OperatorMetrics::new_arc(),
        Some(pool.clone()),
        96 * 2048,
        8,
    );

    let rows_per_batch = 2048usize;
    for b in 0..96usize {
        let base = (b * rows_per_batch) as i64;
        let ks: Vec<_> = (base..base + rows_per_batch as i64)
            .map(ScalarValue::Int64)
            .collect();
        let vs: Vec<_> = (0..rows_per_batch as i64).map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
            ],
        )
        .unwrap();
        collector.ingest_batch(batch).unwrap();
    }
    let GraceBuildOutcome::InMemory {
        batches,
        writers,
        reservation,
        scratch,
    } = collector.into_outcome().unwrap()
    else {
        panic!("expected collector to stay in memory before drain");
    };
    assert!(
        scratch.bytes() >= writers.preferred_slice_scratch(),
        "collector must pre-reserve vectorized slice scratch on >= 4 MiB pools"
    );
    let mut blocker = MemoryReservation::new(Some(pool.clone()), "PeerOperator");
    // Occupy remaining headroom leaving 0 bytes free at entry to `drain_grace_build`.
    let fill = pool.available_bytes();
    blocker.try_grow(fill).unwrap();
    assert_eq!(pool.available_bytes(), 0);

    let parts = writers.writers.len();
    drain_grace_build(&writers, batches, reservation, scratch, 8, &|| Ok(())).unwrap();
    let readers = writers.finish().unwrap();
    let mut total_rows = 0usize;
    let mut total_frames = 0usize;
    for reader in readers.into_iter().flatten() {
        total_frames += reader.num_batches();
        for idx in 0..reader.num_batches() {
            total_rows += reader.read_batch(idx).unwrap().num_rows;
        }
    }
    assert_eq!(total_rows, 96 * rows_per_batch);
    // Without vectorized slicing and compact staging, 96 * 2048 rows under 0-byte initial
    // headroom would explode into 96 * 2048 = 196,608 1-row slices (or 96 * parts * 2
    // uncoalesced 1024-row slices).
    assert!(
        total_frames < 96 * parts,
        "expected coalesced vectorized spill frames (< {}) under saturated drain, got {total_frames}",
        96 * parts
    );
    drop(blocker);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn aggregate_flush_releases_staging_and_latches_failed_fallback_writes() {
    let pool = MemoryPool::new(16 << 20);
    let schema = Arc::new(Schema::from_fields(
        ["k", "h"].map(|name| Field::new(name, DataType::Int64, false)),
    ));
    let output = Arc::new(Schema::new(vec![
        schema.fields[0].clone(),
        schema.fields[1].clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let exec = Arc::new(
        HashAggExec::new(
            vec![col("k"), col("h")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            output,
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool)),
    );
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let coordinator = || {
        Arc::new(AggSpillCoordinator::new(
            exec.clone(),
            runtime.clone(),
            1,
            Some(&pool),
            1,
        ))
    };
    let mut sink = AggregateSink::ordinary(exec.clone(), Some(coordinator()), Some(pool.clone()));
    let keys = (0..64).map(ScalarValue::Int64).collect::<Vec<_>>();
    let input = goose_test_kit::fixtures::row_batch(&schema, &[keys.clone(), keys]);
    sink.ingest_ordinary(&input, None).unwrap();
    assert!(pool.reserved_bytes() > 0);
    // Poll after each physical write without forcing one frame per group.
    let last = std::cell::Cell::new(0);
    let frames = std::cell::Cell::new(0);
    sink.flush_memory(&|| {
        let bytes = runtime.bytes_spilled();
        if last.replace(bytes) != bytes {
            frames.set(frames.get() + 1);
        }
        Ok(())
    })
    .unwrap();
    assert!(
        (1..input.num_rows).contains(&frames.get()),
        "writes={}",
        frames.get()
    );
    assert!(runtime.files_created() > 0);
    assert_eq!(pool.reserved_bytes(), 0);
    drop(sink);

    // A NULL that cannot fit the packed key switches to ordinary aggregation.
    let nullable = Schema::from_fields([
        schema.field(0).clone().with_nullable(true),
        schema.field(1).clone(),
    ]);
    let null = goose_test_kit::fixtures::row_batch(
        &nullable,
        &[
            vec![ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(42)],
        ],
    );
    enum Fault {
        BeforeTransfer,
        AfterWrite,
        ClosedAccount,
    }
    for fault in [
        Fault::BeforeTransfer,
        Fault::AfterWrite,
        Fault::ClosedAccount,
    ] {
        let spill = coordinator();
        let mut fallback = exec
            .fused_sink_with_spill(&schema, Some(spill.clone()), pool.clone())
            .unwrap();
        fallback.ingest(null.clone(), None).unwrap();
        let before = runtime.bytes_spilled();
        if matches!(fault, Fault::ClosedAccount) {
            runtime.account().mark_finished();
        }
        let error = fallback
            .flush_memory(&|| {
                let cancel = match fault {
                    Fault::BeforeTransfer => true,
                    Fault::AfterWrite => runtime.bytes_spilled() > before,
                    Fault::ClosedAccount => false,
                };
                if cancel {
                    exn::bail!(goose_exec::ExecError::cancelled("cancel fallback flush"));
                }
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        if !matches!(fault, Fault::ClosedAccount) {
            assert_eq!(error.message, "cancel fallback flush");
            let written = matches!(fault, Fault::AfterWrite);
            assert_eq!(runtime.bytes_spilled() > before, written);
        }
        for next in [
            fallback.ingest(input.slice(0, 0), None).unwrap_err(),
            fallback.flush_memory(&|| Ok(())).unwrap_err(),
            fallback
                .finish()
                .err()
                .expect("failed groups cannot be published"),
        ] {
            assert_eq!(next.code, error.code);
            assert_eq!(next.message, error.message);
        }
        drop(spill);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
