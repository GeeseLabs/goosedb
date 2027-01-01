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

use std::time::Duration;

use super::*;

#[test]
fn cancel_handle_wakes_producer_waiting_for_the_consumer() {
    let (sender, _receiver) = mpsc::sync_channel(1);
    let slot = Arc::new(PullSlot::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let sink = PhysicalPullSink {
        target: PullTarget::Channel {
            sender,
            handoff: None,
        },
        pool: MemoryPool::new(1 << 20),
        cancelled: Arc::clone(&cancelled),
        abort: Arc::default(),
        schema_override: None,
        send_gate: Arc::default(),
        slot: Arc::clone(&slot),
    };
    // The consumer has not taken the previous batch yet.
    let (ready, waiting) = mpsc::channel();
    {
        let mut state = slot.state.lock();
        state.available = false;
        state.before_wait = Some(ready);
    }
    let (done_tx, done_rx) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        let outcome = sink.acquire_slot().map(drop);
        done_tx.send(outcome.map_err(|e| e.code)).unwrap();
    });
    // The producer signals under the slot lock. Cancellation acquires it after wait
    // parks the producer, so this exercises the wakeup even on a busy runner.
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let handle = cancel_handle(cancelled, slot);
    handle.cancel();
    assert!(handle.is_cancelled());
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(goose_ir::ErrorCode::Cancelled)
    );
    producer.join().unwrap();
}

mod simulated {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_ir::runtime::SimRuntime;
    use goose_vector::CustomMorsel;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::MorselBatchCursor;
    use goose_vector::MorselPoll;
    use goose_vector::ScanPlanStats;
    use goose_vector::Vector;

    use super::*;

    const ROWS: usize = 64;

    fn simulation(seed: u64) -> (Arc<SimRuntime>, Arc<GlobalContext>) {
        let runtime = SimRuntime::from_seed(seed);
        let context = GlobalContext::isolated()
            .simulation(runtime.clone())
            .parallelism(4)
            .build();
        (runtime, context)
    }

    fn batch(schema: &Arc<Schema>, first: usize) -> RowVector {
        let values: Vec<_> = (first..first + ROWS)
            .map(|v| ScalarValue::Int64(v as i64))
            .collect();
        let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        RowVector::new_with_rows(Arc::clone(schema), vec![column], ROWS).unwrap()
    }

    fn values(batch: &RowVector) -> Vec<i64> {
        let batch = batch.compact();
        (0..batch.num_rows)
            .map(|row| match batch.column(0).get_scalar(row) {
                ScalarValue::Int64(value) => value,
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    /// 64K rows (512 KiB of values) in 64-row batches.
    fn large_table() -> (PhysicalPlan, HashMap<String, Arc<dyn TableSource>>) {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        let shared = Arc::new(schema.clone());
        let batches = (0..1024).map(|b| batch(&shared, b * ROWS)).collect();
        let source = MemoryTableSource::new("t", schema.clone(), batches);
        let catalog = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema),
        };
        (plan, catalog)
    }

    #[test]
    fn a_simulated_stream_stays_bounded_by_its_pool() {
        let (_runtime, context) = simulation(21);
        let _entered = context.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
        let (plan, catalog) = large_table();
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(ROWS);
        let pool = MemoryPool::new(192 * 1024);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let mut seen = Vec::new();
        for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
            seen.extend(values(&batch.unwrap()));
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..1024 * ROWS as i64).collect::<Vec<_>>());
        assert!(pool.peak_bytes() <= 192 * 1024);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[derive(Debug)]
    struct OneMorsel;

    impl CustomMorsel for OneMorsel {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn estimated_rows(&self) -> usize {
            4 * ROWS
        }
    }

    /// Three batches, then a storage error.
    struct FailingCursor {
        schema: Arc<Schema>,
        emitted: usize,
    }

    impl MorselBatchCursor for FailingCursor {
        fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
            if self.emitted == 3 {
                exn::bail!(IoError::internal("storage failed after three batches"));
            }
            self.emitted += 1;
            Ok(MorselPoll::Batch(batch(
                &self.schema,
                (self.emitted - 1) * ROWS,
            )))
        }
    }

    struct FailingSource {
        schema: Schema,
    }

    impl TableSource for FailingSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "failing"
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(4096)
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((vec![IoMorsel::custom(OneMorsel)], ScanPlanStats::default()))
        }
        fn open_morsel_cursor(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
            _max_window_bytes: usize,
        ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
            Ok(Some(Box::new(FailingCursor {
                schema: Arc::new(self.schema.clone()),
                emitted: 0,
            })))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            unreachable!("the scan uses open_morsel_cursor")
        }
    }

    #[test]
    fn a_simulated_stream_returns_every_batch_before_a_later_error() {
        let (_runtime, context) = simulation(22);
        let _entered = context.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        let catalog = HashMap::from([(
            "failing".to_owned(),
            Arc::new(FailingSource {
                schema: schema.clone(),
            }) as Arc<dyn TableSource>,
        )]);
        let plan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("failing", schema),
        };
        let config = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(ROWS);
        let pool = MemoryPool::new(1 << 20);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
        let mut seen = Vec::new();
        let error = loop {
            match stream.next().expect("the stream ends with the error") {
                Ok(batch) => seen.extend(values(&batch)),
                Err(error) => break error,
            }
        };
        assert_eq!(seen, (0..3 * ROWS as i64).collect::<Vec<_>>());
        assert!(error.to_string().contains("storage failed"), "{error}");
        assert!(stream.next().is_none());
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    /// Opens the large stream (simulated or on host threads), takes one batch, applies
    /// `interrupt`, and returns the next pull's error.
    fn interrupted_after_one_batch(
        simulated: bool,
        parent: Option<Arc<AtomicBool>>,
        deadline_ms: Option<u64>,
        interrupt: impl FnOnce(&SimRuntime),
    ) -> (goose_ir::ErrorCode, String) {
        let (runtime, context) = simulation(23);
        let _entered = simulated.then(|| {
            (
                context.enter(),
                goose_exec::pool::enter_driver_host(Arc::clone(&context)),
            )
        });
        let (plan, catalog) = large_table();
        let query_deadline = if simulated {
            QueryDeadline::after_ms_for_host(&context, deadline_ms)
        } else {
            QueryDeadline::after_ms(deadline_ms)
        };
        let config = ExecutionConfig {
            query_deadline,
            ..ExecutionConfig::default()
                .with_num_drivers(2)
                .with_batch_size(ROWS)
        };
        let pool = MemoryPool::new(1 << 20);
        let mut ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        if let Some(flag) = parent {
            ctx = ctx.with_shared_cancelled(flag);
        }
        let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
        assert!(stream.next().unwrap().is_ok());
        interrupt(&runtime);
        let error = stream.next().unwrap().unwrap_err();
        assert!(stream.next().is_none());
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        (error.code, error.message.clone())
    }

    #[test]
    fn parent_cancellation_between_pulls_stops_host_and_simulated_streams() {
        for simulated in [false, true] {
            let parent = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&parent);
            let (code, message) =
                interrupted_after_one_batch(simulated, Some(parent), None, move |_| {
                    flag.store(true, Ordering::Release)
                });
            assert_eq!(code, goose_ir::ErrorCode::Cancelled, "{message}");
            assert!(message.contains("Job cancelled"), "{message}");
        }
    }

    /// An I/O wake signal that never fires.
    struct SilentSignal;

    impl goose_vector::IoWakeSignal for SilentSignal {
        fn generation(&self) -> u64 {
            0
        }
        fn subscribe(&self, _waker: Arc<dyn goose_vector::IoSignalWaker>, _observed: u64) -> bool {
            true
        }
    }

    /// A cursor whose I/O never completes.
    struct ParkedCursor;

    impl MorselBatchCursor for ParkedCursor {
        fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
            Ok(MorselPoll::PendingIo {
                signal: Arc::new(SilentSignal),
                observed: 0,
            })
        }
    }

    struct ParkedSource {
        schema: Schema,
    }

    impl TableSource for ParkedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "parked"
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(4096)
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((vec![IoMorsel::custom(OneMorsel)], ScanPlanStats::default()))
        }
        fn open_morsel_cursor(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
            _max_window_bytes: usize,
        ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
            Ok(Some(Box::new(ParkedCursor)))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            unreachable!("the scan uses open_morsel_cursor")
        }
    }

    #[test]
    fn a_configured_deadline_wakes_a_scan_parked_on_unsignalled_io() {
        for drivers in [1, 2] {
            let (runtime, context) = simulation(24);
            let _entered = context.enter();
            let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
            assert_eq!(QueryDeadline::current(), QueryDeadline::default());
            let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
            let catalog = HashMap::from([(
                "parked".to_owned(),
                Arc::new(ParkedSource {
                    schema: schema.clone(),
                }) as Arc<dyn TableSource>,
            )]);
            let plan = PhysicalPlan::Scan {
                spec: TableScanSpec::new("parked", schema),
            };
            // Only the configuration carries the deadline; nothing is active.
            let config = ExecutionConfig {
                query_deadline: QueryDeadline::after_ms_for_host(&context, Some(5)),
                ..ExecutionConfig::default()
                    .with_num_drivers(drivers)
                    .with_batch_size(ROWS)
            };
            let ctx = ExecutionContext::local(&config, &catalog);
            let error = crate::engine::execute_physical_plan(&plan, &ctx).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Cancelled, "{error:?}");
            assert!(error.message.contains("deadline"), "{error:?}");
            assert!(runtime.failure().is_none());
            let now = runtime.now_ns();
            assert!((5_000_000..5_100_000).contains(&now), "{drivers}: {now}");
        }
    }

    #[test]
    fn a_stream_keeps_a_tighter_ambient_deadline_than_its_configuration() {
        let (runtime, context) = simulation(25);
        let _entered = context.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
        let _ambient = QueryDeadline::after_ms_for_host(&context, Some(5))
            .enter_for_host(Arc::clone(&context));
        let (plan, catalog) = large_table();
        let config = ExecutionConfig {
            query_deadline: QueryDeadline::after_ms_for_host(&context, Some(60_000)),
            ..ExecutionConfig::default()
                .with_num_drivers(2)
                .with_batch_size(ROWS)
        };
        let pool = MemoryPool::new(1 << 20);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
        assert!(stream.next().unwrap().is_ok());
        runtime.advance_by(5_000_000);
        let error = stream.next().unwrap().unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(error.message.contains("deadline"), "{error:?}");
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn a_deadline_expiring_between_pulls_stops_a_simulated_stream() {
        let (code, message) = interrupted_after_one_batch(true, None, Some(5), |runtime| {
            runtime.advance_by(5_000_000);
        });
        assert_eq!(code, goose_ir::ErrorCode::Cancelled);
        assert!(message.contains("deadline"), "{message}");
    }

    #[test]
    fn direct_output_cancelled_by_its_callback_fails_on_host_and_simulated_pools() {
        for simulated in [false, true] {
            let (_runtime, context) = simulation(26);
            let _entered = simulated.then(|| {
                (
                    context.enter(),
                    goose_exec::pool::enter_driver_host(Arc::clone(&context)),
                )
            });
            let (plan, catalog) = large_table();
            let mut config = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_batch_size(ROWS);
            if simulated {
                config.query_deadline = QueryDeadline::after_ms_for_host(&context, Some(5));
            }
            let cancelled = Arc::new(AtomicBool::new(false));
            let delivered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let output: RootOutput = {
                let cancelled = Arc::clone(&cancelled);
                let delivered = Arc::clone(&delivered);
                Arc::new(move |_| {
                    delivered.fetch_add(1, Ordering::Relaxed);
                    cancelled.store(true, Ordering::Release);
                    Ok(())
                })
            };
            let ctx = ExecutionContext::local(&config, &catalog).with_shared_cancelled(cancelled);
            let error = execute_to_output(&plan, &ctx, &output).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Cancelled, "{error:?}");
            let delivered = delivered.load(Ordering::Relaxed);
            assert!((1..1024).contains(&delivered), "{simulated}: {delivered}");
        }
    }

    #[test]
    fn root_chunks_stop_between_chunks_on_cancellation_or_deadline() {
        let (runtime, context) = simulation(27);
        let _entered = context.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let rows = 40_000;
        let values: Vec<_> = (0..rows).map(ScalarValue::Int64).collect();
        let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let large = RowVector::new_with_rows(schema, vec![column], rows as usize).unwrap();
        for expire in [false, true] {
            let _deadline = QueryDeadline::after_ms_for_host(&context, Some(1))
                .enter_for_host(Arc::clone(&context));
            let cancelled = Arc::new(AtomicBool::new(false));
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let output: RootOutput = {
                let cancelled = Arc::clone(&cancelled);
                let calls = Arc::clone(&calls);
                let runtime = Arc::clone(&runtime);
                Arc::new(move |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    if expire {
                        runtime.advance_by(1_000_000);
                    } else {
                        cancelled.store(true, Ordering::Release);
                    }
                    Ok(())
                })
            };
            let sink = PhysicalPullSink::for_output(
                Arc::clone(&output),
                MemoryPool::new(1 << 20),
                cancelled,
            );
            let error = deliver_root_chunks(large.clone(), &output, || sink.check_interrupted())
                .unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
            let expected = if expire { "deadline" } else { "cancelled" };
            assert!(error.message.contains(expected), "{error:?}");
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    /// An empty table whose last release panics.
    struct PanicOnDrop {
        schema: Schema,
    }

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("injected catalog release failure");
        }
    }

    impl TableSource for PanicOnDrop {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "panic_on_drop"
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(0)
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((Vec::new(), ScanPlanStats::default()))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            unreachable!("the table has no morsels")
        }
    }

    #[test]
    fn a_panicking_catalog_release_fails_host_and_simulated_streams() {
        for simulated in [false, true] {
            let (_runtime, context) = simulation(28);
            let _entered = simulated.then(|| {
                (
                    context.enter(),
                    goose_exec::pool::enter_driver_host(Arc::clone(&context)),
                )
            });
            let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
            let plan = PhysicalPlan::Scan {
                spec: TableScanSpec::new("panic_on_drop", schema.clone()),
            };
            // Only the stream owns the table, so its producer releases it last.
            let catalog = HashMap::from([(
                "panic_on_drop".to_owned(),
                Arc::new(PanicOnDrop { schema }) as Arc<dyn TableSource>,
            )]);
            let config = ExecutionConfig::default().with_num_drivers(2);
            let empty = HashMap::new();
            let ctx = ExecutionContext::local(&config, &empty);
            let mut stream = LocalStreamContext::capture(&ctx)
                .unwrap()
                .open(plan, catalog)
                .unwrap();
            let error = stream.next().unwrap().unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Internal, "{error:?}");
            assert!(error.message.contains("panicked"), "{error:?}");
            assert!(stream.next().is_none());
        }
    }

    #[test]
    fn a_result_worker_that_stops_without_reporting_fails_the_stream() {
        let (_runtime, context) = simulation(29);
        let workers = Arc::new(ResultWorkers::new(1));
        let (sender, receiver) = mpsc::sync_channel::<PullItem>(1);
        let producer = workers
            .start(move || {
                let _sender = sender;
                panic!("injected result worker failure")
            })
            .unwrap();
        let mut stream = buffered_stream(receiver, producer, context);
        let error = stream.next().unwrap().unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Internal, "{error:?}");
        assert!(error.message.contains("stopped"), "{error:?}");
        assert!(stream.next().is_none());
    }

    #[test]
    fn cancelling_a_simulated_stream_retires_its_suspended_producer() {
        let (_runtime, context) = simulation(30);
        let _entered = context.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
        let (plan, catalog) = large_table();
        let table = Arc::downgrade(&catalog["t"]);
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(ROWS);
        let pool = MemoryPool::new(1 << 20);
        let empty = HashMap::new();
        let ctx = ExecutionContext::local(&config, &empty).with_memory_pool(pool.clone());
        let mut stream = LocalStreamContext::capture(&ctx)
            .unwrap()
            .open(plan, catalog)
            .unwrap();
        assert!(stream.next().unwrap().is_ok());
        // The producer is suspended after its first batch and still owns the table.
        assert!(table.upgrade().is_some());
        stream.cancel_handle().cancel();
        // Without another pull, the producer has finished and released everything.
        assert!(table.upgrade().is_none());
        assert_eq!(pool.reserved_bytes(), 0);
        let error = stream.next().unwrap().unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(stream.next().is_none());
    }

    #[test]
    fn explicit_host_simulated_stream_runs_without_ambient_enter() {
        let (_runtime, context) = simulation(31);
        let (plan, catalog) = large_table();
        let config = ExecutionConfig::for_host(&context)
            .with_num_drivers(2)
            .with_batch_size(ROWS);
        let pool = MemoryPool::for_host(192 * 1024, Arc::clone(&context));
        let empty = HashMap::new();
        let ctx = ExecutionContext::local(&config, &empty).with_memory_pool(pool.clone());
        let mut stream = LocalStreamContext::capture(&ctx)
            .unwrap()
            .open(plan, catalog)
            .unwrap();
        assert!(stream.next().unwrap().is_ok());
        stream.cancel_handle().cancel();
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
