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

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::*;
use goose_exec::test_utils::spill_arbiter::SpillConsumer;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use super::*;
use crate::operators::hash_agg::HashAggMode;

#[test]
fn replay_pressure_flushes_real_aggregate_groups_and_preserves_counts() {
    let pool = MemoryPool::new(64 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let exec = Arc::new(
        HashAggExec::new(
            vec![col("k")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            output,
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool)),
    );
    let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let coordinator = Arc::new(AggSpillCoordinator::new(
        exec.clone(),
        scratch.clone(),
        4096,
        Some(&pool),
        1,
    ));
    let mut sink =
        AggregateSink::ordinary(exec.clone(), Some(coordinator.clone()), Some(pool.clone()));
    let keys = (0..65536)
        .map(goose_ir::ScalarValue::Int64)
        .collect::<Vec<_>>();
    let column = Vector::from_scalars(&DataType::Int64, &keys).unwrap();
    let input = RowVector::new(schema, vec![column]).unwrap();
    sink.ingest(input.clone(), None).unwrap();
    for cancel in [true, false] {
        let fail_scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let fail_writer = Arc::new(AggSpillCoordinator::new(
            exec.clone(),
            fail_scratch.clone(),
            4096,
            Some(&pool),
            1,
        ));
        let mut failed =
            AggregateSink::ordinary(exec.clone(), Some(fail_writer), Some(pool.clone()));
        failed.ingest(input.clone(), None).unwrap();
        let AggregateSink::Spillable(driver, _) = &failed else {
            unreachable!()
        };
        let check = || {
            if cancel {
                Err(exn::Exn::new(ExecError::cancelled(
                    "stopped during forced spill",
                )))
            } else {
                Ok(())
            }
        };
        let mut work = SpillWork::new(if cancel { u64::MAX } else { 0 }, &check);
        let expected = if cancel {
            ErrorCode::Cancelled
        } else {
            ErrorCode::MemoryLimitExceeded
        };
        assert_eq!(driver.spill(&mut work).unwrap_err().code, expected);
        assert!(fail_scratch.bytes_spilled() > 0);
        assert_eq!(
            failed.ingest(input.clone(), None).unwrap_err().code,
            expected
        );
        assert!(failed.finish_ordinary().is_err());
    }
    assert_eq!(scratch.bytes_spilled(), 0);
    let needed = pool.available_bytes() + 1;
    let lease = pool
        .spill_arbiter_ref()
        .retry(
            || {
                let mut lease = MemoryReservation::new(Some(pool.clone()), "Replay");
                lease.try_grow(needed)?;
                Ok(lease)
            },
            || Ok(()),
        )
        .unwrap();
    drop(lease);
    assert!(scratch.bytes_spilled() > 0);
    let mut seen = vec![false; keys.len()];
    let stream = coordinator
        .finalize(
            vec![sink.finish_ordinary().unwrap()],
            None,
            Some(pool),
            None,
            None,
        )
        .unwrap();
    while let Some(batch) = stream.next_batch().unwrap() {
        for row in 0..batch.active_rows() {
            let values = batch.get_row(row);
            let [
                goose_ir::ScalarValue::Int64(k),
                goose_ir::ScalarValue::Int64(1),
            ] = values.as_slice()
            else {
                panic!("unexpected group {values:?}");
            };
            assert!(!std::mem::replace(&mut seen[*k as usize], true));
        }
    }
    assert!(seen.into_iter().all(|present| present));
}

#[test]
fn a_new_group_can_reclaim_peer_state_before_admitting_its_first_key() {
    use goose_ir::ScalarValue;

    use crate::engine::steps::DriverSink;
    use crate::engine::steps::apply_steps_and_feed;

    let key = Field::new("k", DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![key.clone()]));
    let output = Arc::new(Schema::new(vec![
        key,
        Field::new("n", DataType::Int64, false),
    ]));
    let keys = (0..256)
        .map(|i| ScalarValue::Utf8(format!("{i:04}{}", "w".repeat(411))))
        .collect::<Vec<_>>();
    let batch = |rows: &[ScalarValue]| {
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, rows).unwrap()],
        )
        .unwrap()
    };
    for (has_peer, prefix, denied) in [
        (false, false, Some(ErrorCode::MemoryLimitExceeded)),
        (true, false, Some(ErrorCode::Cancelled)),
        (true, false, None),
        (true, true, None),
    ] {
        let pool = MemoryPool::new(1 << 20);
        let metrics = OperatorMetrics::new_arc();
        let exec = Arc::new(
            HashAggExec::new(
                vec![col("k")],
                &[count_star()],
                &schema,
                HashAggMode::Single,
                output.clone(),
                4,
                metrics.clone(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool)),
        );
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let spill = Arc::new(AggSpillCoordinator::new(
            exec.clone(),
            scratch.clone(),
            128,
            Some(&pool),
            4,
        ));
        let driver =
            || AggregateSink::ordinary(exec.clone(), Some(spill.clone()), Some(pool.clone()));
        let mut resident = driver();
        let mut sink = DriverSink::HashAgg(driver());
        if has_peer {
            resident.ingest(batch(&keys), None).unwrap();
        }
        assert_eq!(scratch.bytes_spilled(), 0);
        // This 415-byte key cannot fit in the last 397 bytes. An empty driver
        // has no local table to flush. Only its peer can release space.
        let mut sibling = MemoryReservation::new(Some(pool.clone()), "sibling");
        sibling.try_grow(pool.available_bytes() - 397).unwrap();
        let mut input = Vec::new();
        if prefix {
            input.push(ScalarValue::Utf8(String::new()));
        }
        input.push(keys[0].clone());
        let config = goose_exec::ExecutionConfig::default().with_num_drivers(4);
        let catalog = Default::default();
        let cancel = std::sync::atomic::AtomicBool::new(denied == Some(ErrorCode::Cancelled));
        let ctx = goose_exec::ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_cancelled(&cancel);
        let result = apply_steps_and_feed(batch(&input), &[], &mut [], &mut sink, &ctx);
        let DriverSink::HashAgg(incoming) = sink else {
            unreachable!()
        };
        drop(sibling);
        if let Some(code) = denied {
            assert_eq!(result.unwrap_err().code, code);
            assert_eq!(scratch.bytes_spilled(), 0);
            drop((resident, incoming));
        } else {
            result.unwrap();
            assert!(scratch.bytes_spilled() > 0);
            let stats = metrics.snapshot();
            assert_eq!(stats.rows_in, (keys.len() + input.len()) as u64);
            assert_eq!(stats.batches_in, 2);
            let stream = spill
                .finalize(
                    vec![
                        resident.finish_ordinary().unwrap(),
                        incoming.finish_ordinary().unwrap(),
                    ],
                    None,
                    Some(pool.clone()),
                    None,
                    None,
                )
                .unwrap();
            let mut actual = Vec::new();
            while let Some(out) = stream.next_batch().unwrap() {
                actual.extend(out.active_indices().map(|i| out.get_row(i)));
            }
            actual.sort_unstable();
            let mut expected = keys
                .iter()
                .enumerate()
                .map(|(i, k)| vec![k.clone(), ScalarValue::Int64(if i == 0 { 2 } else { 1 })])
                .collect::<Vec<_>>();
            if prefix {
                expected.insert(0, vec![input[0].clone(), ScalarValue::Int64(1)]);
            }
            assert_eq!(actual.len(), expected.len());
            for (got, want) in actual.iter().zip(expected) {
                assert_eq!(*got, want);
            }
        }
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        assert_eq!(scratch.live_bytes(), 0);
    }
}
