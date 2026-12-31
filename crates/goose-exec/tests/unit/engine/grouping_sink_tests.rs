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
    sink.ingest_ordinary(&input, None).unwrap();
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
        failed.ingest_ordinary(&input, None).unwrap();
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
            failed.ingest_ordinary(&input, None).unwrap_err().code,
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
