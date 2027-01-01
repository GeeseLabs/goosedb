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

//! Driver error propagation across sibling drivers.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::error::ExecError;
use goose_exec::metrics::OperatorMetrics;

use crate::engine::pipeline::scheduling::SinkDriverState;
use crate::engine::pipeline::scheduling::run_driver_tasks_quanta;
use crate::engine::steps::DriverSink;
use crate::spill_buffer::SpillableBatchBuffer;

#[test]
fn first_driver_error_retires_siblings() {
    // Siblings would spin until this bound if the failure did not stop them.
    const SIBLING_STEP_BOUND: usize = 1 << 26;
    let failed = AtomicBool::new(false);
    let sibling_steps = AtomicUsize::new(0);
    let exhausted = AtomicBool::new(false);
    let init = |driver| {
        Ok(SinkDriverState {
            sink: DriverSink::Collect(SpillableBatchBuffer::new(
                None,
                None,
                OperatorMetrics::new_arc(),
                "Driver abort test",
            )),
            scratches: Vec::new(),
            cursor: driver,
            blocked: None,
            suspended: None,
            has_open_claim: false,
        })
    };
    let advance = |state: &mut SinkDriverState<'_, usize>| {
        if state.cursor == 0 {
            failed.store(true, Ordering::Release);
            return Err(ExecError::internal("first driver failed").into());
        }
        if sibling_steps.fetch_add(1, Ordering::Relaxed) >= SIBLING_STEP_BOUND {
            exhausted.store(true, Ordering::Relaxed);
            return Ok(false);
        }
        Ok(true)
    };
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let pool = goose_exec::pool::MorselThreadPool::for_host(&host);
    let err = run_driver_tasks_quanta(&pool, 4, &init, &advance)
        .err()
        .expect("the failing driver must fail the pipeline");
    assert!(failed.load(Ordering::Acquire));
    assert!(err.to_string().contains("first driver failed"), "{err}");
    assert!(
        !exhausted.load(Ordering::Relaxed),
        "siblings kept running after the first error"
    );
}

#[test]
fn single_huge_morsel_cooperatively_yields_between_batches_on_one_worker() {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    use fastant::Instant;
    use goose_exec::ExecGlobalContext;
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::GlobalContext;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TenantTag;
    use goose_vector::CustomMorsel;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MorselBatchCursor;
    use goose_vector::MorselPoll;
    use goose_vector::RowVector;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    #[derive(Debug)]
    struct SingleGiantMorsel;
    impl CustomMorsel for SingleGiantMorsel {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn estimated_rows(&self) -> usize {
            32
        }
    }

    struct PacedBatchCursor {
        schema: Arc<Schema>,
        total_batches: usize,
        emitted: Arc<AtomicUsize>,
        first_batch_tx: Option<mpsc::Sender<()>>,
    }

    impl MorselBatchCursor for PacedBatchCursor {
        fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
            let idx = self.emitted.load(Ordering::Acquire);
            if idx >= self.total_batches {
                return Ok(MorselPoll::Done);
            }
            // Burn ~1.5ms of real elapsed time per batch so a 32-batch single morsel spans ~48ms
            // and crosses multiple 2.5ms cooperative CPU quanta.
            let until = Instant::now() + Duration::from_micros(1_500);
            while Instant::now() < until {
                std::hint::spin_loop();
            }
            let next = self.emitted.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some(tx) = self.first_batch_tx.take() {
                let _ = tx.send(());
            }
            let col = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(next as i64)])
                .map_err(IoError::from_vector)?;
            let batch = RowVector::new_with_rows(Arc::clone(&self.schema), vec![col], 1)
                .map_err(IoError::from_vector)?;
            Ok(MorselPoll::Batch(batch))
        }
    }

    struct PacedSingleMorselSource {
        schema: Schema,
        total_batches: usize,
        emitted: Arc<AtomicUsize>,
        first_batch_tx: parking_lot::Mutex<Option<mpsc::Sender<()>>>,
    }

    impl TableSource for PacedSingleMorselSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "paced"
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(256)
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((
                vec![IoMorsel::custom(SingleGiantMorsel)],
                ScanPlanStats::default(),
            ))
        }
        fn open_morsel_cursor(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
            _max_window_bytes: usize,
        ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
            Ok(Some(Box::new(PacedBatchCursor {
                schema: Arc::new(self.schema.clone()),
                total_batches: self.total_batches,
                emitted: Arc::clone(&self.emitted),
                first_batch_tx: self.first_batch_tx.lock().take(),
            })))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            unreachable!("table_scan uses open_morsel_cursor")
        }
    }

    let host = GlobalContext::isolated().build();
    host.set_extension(Arc::new(ExecGlobalContext::with_worker_threads_for_host(
        &host, 1,
    )));
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let emitted = Arc::new(AtomicUsize::new(0));
    let (first_tx, first_rx) = mpsc::channel();
    let source: Arc<dyn TableSource> = Arc::new(PacedSingleMorselSource {
        schema: schema.clone(),
        total_batches: 32,
        emitted: Arc::clone(&emitted),
        first_batch_tx: parking_lot::Mutex::new(Some(first_tx)),
    });
    let mut catalog = HashMap::new();
    catalog.insert("paced".to_string(), source);

    let plan = PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec::new("paced", schema),
    };

    let observed_at_preempt = AtomicUsize::new(usize::MAX);
    std::thread::scope(|s| {
        let scan_handle = s.spawn(|| {
            let _h = host.enter();
            let cfg = ExecutionConfig {
                tenant: TenantTag::new("batch_scan", 100).unwrap(),
                num_drivers: 1,
                batch_size: 16,
                ..ExecutionConfig::default()
            };
            let ctx = ExecutionContext::local(&cfg, &catalog);
            let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
            let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
            assert_eq!(total_rows, 32);
        });

        first_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let _h = host.enter();
        let interactive = TenantTag::new("interactive", 300).unwrap();
        goose_exec::pool::MorselThreadPool::for_host(&host)
            .for_tenant(&interactive)
            .scope(1, &|_| {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap_or("")
                        .starts_with("goose-worker-"),
                    "short task must run on the sole pool worker"
                );
                observed_at_preempt.store(emitted.load(Ordering::Acquire), Ordering::Release);
            });

        scan_handle.join().unwrap();
    });

    let preempted_at = observed_at_preempt.load(Ordering::Acquire);
    assert!(
        (1..28).contains(&preempted_at),
        "expected single 32-batch morsel to yield mid-morsel within a few 2.5ms quanta, but short task ran at batch {preempted_at}"
    );
    assert_eq!(emitted.load(Ordering::Acquire), 32);
}
