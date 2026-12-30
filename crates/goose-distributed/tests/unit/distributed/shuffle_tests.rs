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

use goose_distributed::decode_wire_chunk as decode_row_vector_chunk;
use goose_distributed::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Vector;

use super::*;

fn with_streaming_shuffle<T>(
    exchange: &OutgoingExchange,
    job_id: u64,
    cancelled: &AtomicBool,
    local_deposit: impl Fn(u16, RowVector) -> Result<(), DistributedError> + Sync,
    produce: impl FnOnce(&StreamingShuffle<'_>) -> exn::Result<T, ExecError>,
) -> Result<(T, Vec<BucketStat>), DistributedError> {
    let pool = MemoryPool::unbounded();
    let retain_local = |bucket: u16, seq: &AtomicU64, batch: &RowVector| {
        local_deposit(bucket, batch.clone())?;
        seq.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    };
    let retain = |bucket: u16, _seq: u64, bytes: Arc<Vec<u8>>| {
        let batches =
            decode_row_vector_chunk(&bytes).map_err(|e| DistributedError::from_vector_value(&e))?;
        for b in batches {
            local_deposit(bucket, b)?;
        }
        Ok(())
    };
    let (val, stats, _) = with_streaming_shuffle_with_transport(
        exchange,
        job_id,
        cancelled,
        transport(usize::MAX, &pool, Some(&retain_local), Some(&retain)),
        produce,
    )?;
    Ok((val, stats))
}

struct GatedSource {
    inner: goose_vector::MemoryTableSource,
    next: Mutex<std::sync::mpsc::Receiver<()>>,
    reads: AtomicUsize,
}

impl goose_vector::TableSource for GatedSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema(&self) -> &Schema {
        self.inner.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        self.inner.plan_morsels(req)
    }
    fn read_morsel(
        &self,
        m: &goose_vector::IoMorsel,
        size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        if self.reads.fetch_add(1, Ordering::Relaxed) == 1 {
            self.next
                .lock()
                .recv_timeout(std::time::Duration::from_secs(3))
                .map_err(|_| {
                    goose_vector::IoError::transport(
                        "Second morsel reached before first shuffle chunk arrived",
                    )
                })?;
        }
        self.inner.read_morsel(m, size)
    }
}

#[test]
fn blocking_sort_preserves_profile_and_streams_its_ordered_output() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_ir::SortExpr;
    use goose_ir::col;
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Values {
            schema,
            rows: [5, 1, 2].map(|v| vec![ScalarValue::Int32(v)]).to_vec(),
        }),
        exprs: vec![SortExpr::new(col("x"), true, false)],
    };
    let cfg = ExecutionConfig::default();
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let mut ex = OutgoingExchange::for_targets(
        2,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let rows = Mutex::new(Vec::new());
    let (profile, stats) = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, b| {
            rows.lock().extend((0..b.num_rows).map(|i| b.get_row(i)));
            Ok(())
        },
        |s| crate::engine::execute_streaming_stage(&plan, &ctx, s),
    )
    .unwrap();
    let output = profile
        .metrics
        .output_schedule
        .as_ref()
        .expect("ordered output");
    assert_eq!((output.admitted, output.active, output.finishes), (1, 1, 1));
    assert_eq!(output.finish_only_runs, 0);
    assert!(output.batches > 0);
    assert!(profile.operator.contains("Sort"));
    assert_eq!(profile.metrics.rows_out, 3);
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].rows, 3);
    assert_eq!(
        rows.into_inner(),
        [1, 2, 5].map(|x| vec![ScalarValue::Int32(x)])
    );
}

#[test]
fn cancellation_after_a_local_deposit_stops_the_next_batch() {
    let mut ex = OutgoingExchange::for_targets(
        2,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let cancel = AtomicBool::new(false);
    let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let deposits = AtomicUsize::new(0);
    let error = with_streaming_shuffle(
        &ex,
        1,
        &cancel,
        |_, _| {
            deposits.fetch_add(1, Ordering::Relaxed);
            cancel.store(true, Ordering::Release);
            Ok(())
        },
        |s| {
            let mut w = s.writer();
            w.push(b.clone())?;
            w.push(b)?;
            w.finish()
        },
    )
    .unwrap_err();
    assert!(error.message.contains("cancelled"));
    assert_eq!(deposits.load(Ordering::Relaxed), 1);
}

#[test]
fn a_scan_pushes_before_reading_its_next_morsel() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Int32(1), 16_384)],
    )
    .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let source = Arc::new(GatedSource {
        inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
        next: Mutex::new(rx),
        reads: 0.into(),
    });
    let catalog =
        std::collections::HashMap::from([("t".to_owned(), source.clone() as Arc<dyn TableSource>)]);
    let cfg = ExecutionConfig {
        num_drivers: 1,
        morsel_size: 16_384,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["remote".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    let pool = MemoryPool::unbounded();
    let (profile, _, _) = with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &pool,
            None,
            Some(&|_, _, _| {
                let _ = tx.send(());
                Ok(())
            }),
        ),
        |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
    )
    .unwrap();
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(profile.metrics.rows_out, 32_768);
}

#[test]
fn streaming_partial_hashagg_pushes_before_reading_the_next_morsel() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::HashAggMode;
    use goose_exec::MemoryPool;
    use goose_exec::PhysicalPlan;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::count_star;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    const ROWS: usize = 16_384;
    const LIMIT: usize = 256 * 1024;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let values = (0..ROWS as i64).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let source = Arc::new(GatedSource {
        inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
        next: Mutex::new(rx),
        reads: 0.into(),
    });
    let catalog =
        std::collections::HashMap::from([("t".to_owned(), source.clone() as Arc<dyn TableSource>)]);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(256)
        .with_morsel_size(ROWS);
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Partial,
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("cnt", DataType::Int64, false),
        ]),
    };
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let sums = Mutex::new(vec![0i64; ROWS]);
    let deposits = AtomicUsize::new(0);
    let (profile, stats) = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, b| {
            if deposits.fetch_add(1, Ordering::Relaxed) == 0 {
                assert_eq!(source.reads.load(Ordering::Relaxed), 1);
                tx.send(()).unwrap();
            }
            let mut sums = sums.lock();
            for row in 0..b.num_rows {
                let [ScalarValue::Int64(key), ScalarValue::Int64(count)] = b.get_row(row)[..]
                else {
                    panic!("unexpected aggregate output")
                };
                sums[key as usize] += count;
            }
            Ok(())
        },
        |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
    )
    .unwrap();
    assert!(profile.operator.contains("StreamingPartial"));
    assert_eq!(profile.metrics.rows_in, (2 * ROWS) as u64);
    assert_eq!(stats[0].rows, profile.metrics.rows_out);
    assert!(sums.into_inner().iter().all(|&v| v == 2));
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn high_cardinality_partial_shuffle_preserves_reproducible_bucket_digests_across_attempts() {
    use std::collections::HashMap;

    use goose_exec::config::ExecutionConfig;
    use goose_ir::AggFunc;
    use goose_ir::Expr;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    use crate::engine::ExecutionContext;
    use crate::operators::hash_agg::HashAggMode;
    use crate::planner::PhysicalPlan;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Decimal(10, 2), false),
    ]));
    // 300k distinct rows across 6 chunks.
    let chunk_rows = 50_000usize;
    let batches: Vec<RowVector> = (0..6usize)
        .map(|c| {
            let base = (c * chunk_rows) as i64;
            let ks: Vec<ScalarValue> = (0..chunk_rows)
                .map(|i| ScalarValue::Int64(base + i as i64))
                .collect();
            let vs: Vec<ScalarValue> = (0..chunk_rows)
                .map(|i| ScalarValue::Decimal128((i as i128) * 100 + 5, 10, 2))
                .collect();
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(10, 2), &vs).unwrap(),
                ],
            )
            .unwrap()
        })
        .collect();
    let table: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", (*schema).clone(), batches));
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".to_string(), table)]);
    let aggr_expr = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Decimal(38, 2),
        ignore_nulls: false,
        limit: None,
    };
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_expr, &schema).unwrap();
    let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
    partial_fields.extend(spec.partial_fields(0));
    let partial_schema = Schema::new(partial_fields);
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", (*schema).clone()),
        }),
        group_exprs: vec![goose_ir::col("k")],
        aggr_exprs: vec![aggr_expr],
        mode: HashAggMode::Partial,
        schema: partial_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };

    let run_attempt = |attempt: u64, drivers: usize| {
        let mut out = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("k")], 4),
            vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
            4,
            None,
            goose_exec::ShuffleWireCompression::Never,
        );
        out.attempt = Some(attempt);
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_morsel_size(chunk_rows);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let cancelled = AtomicBool::new(false);
        let pool = MemoryPool::unbounded();
        let (profile, stats, _) = with_streaming_shuffle_with_transport(
            &out,
            77,
            &cancelled,
            transport(usize::MAX, &pool, None, Some(&|_, _, _| Ok(()))),
            |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
        )
        .unwrap();
        (profile, stats)
    };

    let (p1, s1) = run_attempt(1, 1);
    let (p2, s2) = run_attempt(2, 4);
    for (p, n) in [(&p1, 1), (&p2, 4)] {
        let schedule = p.metrics.output_schedule.as_ref().expect("group drain");
        assert_eq!(schedule.finish_only_runs, 0);
        assert!(schedule.batches > 0);
        assert_eq!(schedule.requested, n);
        assert!(schedule.finishes > 0 && schedule.finishes <= n);
        assert!(schedule.active > 0 && schedule.active <= schedule.admitted);
    }
    let summary = |stats: &[BucketStat]| -> Vec<(u16, u64, u64)> {
        stats
            .iter()
            .map(|s| (s.bucket_id, s.rows, s.digest))
            .collect()
    };
    assert_eq!(summary(&s1), summary(&s2));
    assert_eq!(s1.iter().map(|s| s.rows).sum::<u64>(), 300_000);
}

#[test]
fn local_inbox_failure_stops_other_writers_and_preserves_cause() {
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let deposits = AtomicUsize::new(0);
    let error = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, _| {
            deposits.fetch_add(1, Ordering::Relaxed);
            Err(DistributedError::memory_limit("inbox full"))
        },
        |s| {
            assert_eq!(
                s.writer().push(b.clone()).unwrap_err().message,
                "inbox full"
            );
            s.writer().push(b)
        },
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(error.message, "inbox full");
    assert_eq!(deposits.load(Ordering::Relaxed), 1);
}

#[test]
fn sparse_string_views_flush_on_wire_bytes() {
    let data = [
        ScalarValue::Utf8("y".repeat(600_000)),
        ScalarValue::Utf8("tiny".into()),
    ];
    let strings = Vector::from_scalars(&DataType::Utf8, &data).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let all = RowVector::new(schema, vec![strings]).unwrap();
    let small = all.slice(1, 1);
    assert!(small.approx_memory_bytes() > 512 * 1024);
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["retained".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    ex.attempt = Some(1);
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, _| Ok(())),
        ),
        |s| {
            let mut writer = s.writer();
            writer.push(small.clone())?;
            writer.push(small)?;
            assert_eq!(writer.chunks[0].rows, 2);
            assert!(writer.charge.bytes() < 1024);
            writer.push(all)?;
            assert_eq!(writer.chunks[0].rows, 0);
            writer.finish()
        },
    )
    .unwrap();
}

#[test]
fn sparse_hash_inputs_batch_within_budget_and_live_push_is_immediate() {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let parent = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("x".repeat(3 << 20)),
                    ScalarValue::Utf8("a small string outside inline storage".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let small = parent.slice(1, 1);
    assert!(small.approx_memory_bytes() > 2 << 20);
    for (overlap, attempt) in [(false, Some(0)), (true, Some(1))] {
        let staged = !overlap;
        let mut exchange = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("s")], 1),
            vec!["local".into()],
            64,
            None,
            goose_exec::ShuffleWireCompression::Never,
        );
        exchange.local_target_idx = Some(0);
        exchange.stream_overlap = overlap;
        exchange.attempt = attempt;
        let count = AtomicUsize::new(0);
        with_streaming_shuffle_with_transport(
            &exchange,
            1,
            &AtomicBool::new(false),
            transport(
                usize::MAX,
                &MemoryPool::unbounded(),
                Some(&|_, _, batch| {
                    count.fetch_add(batch.num_rows, Ordering::Relaxed);
                    Ok(true)
                }),
                Some(&|_, _, _| Ok(())),
            ),
            |s| {
                let mut w = s.writer();
                w.push(small.clone())?;
                assert_eq!(count.load(Ordering::Relaxed), usize::from(!staged));
                assert_eq!(w.pending_rows, usize::from(staged));
                assert!(w.scatter_charge.bytes() < 16 * 1024);
                w.finish()
            },
        )
        .unwrap();
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn committed_scatter_forms_dense_decoded_batches_with_replayable_buckets() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let values: Vec<_> = (0..1024).map(ScalarValue::Int32).collect();
    let batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Int32, &values).unwrap()],
    )
    .unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        1,
        Partitioning::Hash(vec![goose_ir::col("v")], 1),
        vec!["retained".into()],
        64,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    exchange.attempt = Some(1);
    let run = |limit, writers| {
        let pool = MemoryPool::new(limit);
        let decoded = AtomicUsize::new(0);
        let rows = AtomicUsize::new(0);
        let sum = AtomicU64::new(0);
        let (_, stats, _) = with_streaming_shuffle_with_transport(
            &exchange,
            1,
            &AtomicBool::new(false),
            transport(
                limit,
                &pool,
                None,
                Some(&|_, _, frame| {
                    for b in decode_row_vector_chunk(&frame).unwrap() {
                        decoded.fetch_add(1, Ordering::Relaxed);
                        rows.fetch_add(b.num_rows, Ordering::Relaxed);
                        let mut subtotal = 0;
                        for row in 0..b.num_rows {
                            let ScalarValue::Int32(value) = b.columns[0].get_scalar(row) else {
                                panic!("expected an integer");
                            };
                            subtotal += value as u64;
                        }
                        sum.fetch_add(subtotal, Ordering::Relaxed);
                    }
                    Ok(())
                }),
            ),
            |s| {
                assert!(s.concurrent_writers());
                assert_eq!(
                    s.writer_capacity().clamp(1, 2),
                    if limit == 1 << 20 { 1 } else { 2 }
                );
                let write = |_| {
                    let mut writer = s.writer();
                    for _ in 0..128 / writers {
                        writer.push(batch.clone())?;
                    }
                    writer.finish()
                };
                if writers == 1 {
                    return write(0);
                }
                for result in
                    goose_exec::pool::MorselThreadPool::global().map(writers, writers, write)
                {
                    result?;
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows.into_inner(), 128 * 1024);
        assert_eq!(sum.into_inner(), 128 * 1023 * 1024 / 2);
        assert_eq!(pool.reserved_bytes(), 0);
        (
            decoded.into_inner(),
            stats
                .iter()
                .map(|s| (s.bucket_id, s.rows, s.digest))
                .collect::<Vec<_>>(),
        )
    };
    let (dense, expected) = run(128 << 20, 1);
    let (narrow, replayed) = run(1 << 20, 1);
    assert_eq!(expected.len(), 64);
    assert_eq!(dense, 64);
    assert!(narrow > dense);
    assert_eq!(expected, replayed);
    let (_, parallel) = run(128 << 20, 2);
    assert_eq!(expected, parallel);
}

#[test]
fn self_shard_uses_serialized_size_to_admit_zero_copy_replay() {
    let values: Vec<_> = (0..16_384).map(ScalarValue::Int64).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    assert!(
        goose_vector::GooseFrame::encode_workspace_bound(&batch) > COMMITTED_CHUNK_TARGET_BYTES
    );
    let mut out = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["self".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    out.local_target_idx = Some(0);
    out.attempt = Some(3);
    let cancelled = Arc::new(AtomicBool::new(false));
    let pool = MemoryPool::new(16 << 20);
    let store =
        crate::distributed::partition_store::ShufflePartitionStore::new(pool.clone(), false);
    let attempt_writer = store
        .begin_attempt(1, 3, 0, 1, None, cancelled.clone())
        .unwrap();
    with_streaming_shuffle_with_transport(
        &out,
        1,
        &cancelled,
        transport(
            4 << 20,
            &pool,
            Some(&|bucket, seq, batch| {
                let ok = attempt_writer.try_append_local_rows(bucket, batch)?;
                if ok {
                    seq.fetch_add(1, Ordering::Relaxed);
                }
                Ok(ok)
            }),
            Some(&|_, _, _| unreachable!("self shard fits the decode window")),
        ),
        |s| {
            let mut writer = s.writer();
            writer.push(batch.clone())?;
            writer.finish()
        },
    )
    .unwrap();
    attempt_writer.seal().unwrap();
    let local_resp = store
        .fetch_local(crate::distributed::partition_store::FetchChunkRequest {
            job_id: 1,
            exchange_id: 1,
            attempt_id: 3,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 4 << 20,
            wait_ms: 0,
            pipelined: false,
        })
        .unwrap();
    let crate::distributed::partition_store::LocalFetchItem::Rows(local) = &local_resp.items[0]
    else {
        panic!("expected zero-copy local rows");
    };
    assert_eq!(
        local.columns[0].storage_identity(),
        batch.columns[0].storage_identity()
    );
    let remote_resp = store
        .fetch_chunks(crate::distributed::partition_store::FetchChunkRequest {
            job_id: 1,
            exchange_id: 1,
            attempt_id: 3,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 4 << 20,
            wait_ms: 0,
            pipelined: false,
        })
        .unwrap();
    let remote = &remote_resp.chunks[0];
    assert!(goose_vector::row_vector_chunk_decode_reservation(remote).unwrap() <= 1 << 20);
    assert_eq!(
        decode_row_vector_chunk(remote).unwrap()[0].get_row(16_383),
        batch.get_row(16_383)
    );
}

#[test]
fn repeated_small_local_hash_shards_share_a_replay_chunk() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::new_constant(ScalarValue::Int32(7), 64)],
    )
    .unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        1,
        Partitioning::Hash(vec![goose_ir::col("v")], 1),
        vec!["local".into()],
        2,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    exchange.local_target_idx = Some(0);
    exchange.attempt = Some(1);
    let raw_rows = AtomicUsize::new(0);
    let wire_rows = AtomicUsize::new(0);
    let (_, stats, _) = with_streaming_shuffle_with_transport(
        &exchange,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            Some(&|_, seq, b| {
                assert_eq!(seq.fetch_add(1, Ordering::Relaxed), 0);
                raw_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                Ok(true)
            }),
            Some(&|_, seq, frame| {
                assert_eq!(seq, 1);
                let batches = decode_row_vector_chunk(&frame).unwrap();
                for b in batches {
                    assert_eq!(b.get_row(0), vec![ScalarValue::Int32(7)]);
                    wire_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                }
                Ok(())
            }),
        ),
        |s| {
            let mut writer = s.writer();
            for _ in 0..64 {
                writer.push(batch.clone())?;
            }
            writer.finish()
        },
    )
    .unwrap();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].output.as_ref().unwrap().count, 2);
    assert_eq!(raw_rows.load(Ordering::Relaxed), 64);
    assert_eq!(wire_rows.load(Ordering::Relaxed), 63 * 64);
}

#[test]
fn broadcast_preserves_local_arcs_and_retains_one_shared_partition_for_remote_pull() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let col = Vector::new_constant(ScalarValue::Int32(3), 10);
    let b = RowVector::new(schema, vec![col.clone()]).unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        2,
        Partitioning::Broadcast,
        vec!["local".into(), "remote-1".into(), "remote-2".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    exchange.local_target_idx = Some(0);
    exchange.attempt = Some(1);
    let locals = AtomicUsize::new(0);
    let retained = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &exchange,
        4,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            Some(&|_, seq, local| {
                locals.fetch_add(1, Ordering::Relaxed);
                seq.fetch_add(1, Ordering::Relaxed);
                assert_eq!(local.columns[0].storage_identity(), col.storage_identity());
                Ok(true)
            }),
            Some(&|_, _, bytes| {
                retained.lock().push(bytes);
                Ok(())
            }),
        ),
        |stream| {
            let mut writer = stream.writer();
            writer.push(b.clone())?;
            writer.push(b)?;
            writer.finish()
        },
    )
    .unwrap();
    assert_eq!(locals.load(Ordering::Relaxed), 2);
    assert!(retained.lock().is_empty());
}

#[test]
fn auto_wire_compression_compresses_remote_buckets_and_skips_local() {
    goose_io::ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let n = 4_096usize;
    let ks: Vec<_> = (0..n as i64).map(ScalarValue::Int64).collect();
    let vs: Vec<_> = (0..n as i64)
        .map(|i| ScalarValue::Int64((i / 64) * 10))
        .collect();
    let ss: Vec<_> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("tag_{:02}", i % 4)))
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
        ],
    )
    .unwrap();

    let addrs = vec![
        "10.0.0.1:9001".to_string(),
        "10.0.0.2:9001".to_string(),
        "10.0.1.3:9001".to_string(),
    ];
    let mut ex = OutgoingExchange::for_targets(
        11,
        Partitioning::Hash(vec![goose_ir::col("k")], 3),
        addrs.clone(),
        3,
        None,
        goose_exec::ShuffleWireCompression::Auto,
    );
    ex.local_target_idx = Some(0);
    ex.attempt = Some(1);

    let frames = Mutex::new(std::collections::HashMap::<u16, Vec<Arc<Vec<u8>>>>::new());
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|bucket, _, bytes| {
                frames.lock().entry(bucket).or_default().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(batch.clone())?;
            w.finish()
        },
    )
    .unwrap();

    let frames = frames.into_inner();
    let is_lz4 = |frame: &[u8]| {
        (u32::from_le_bytes(frame[..4].try_into().unwrap()) & goose_vector::COMPRESSED_CHUNK_FLAG)
            != 0
    };
    let is_col_enc = |frame: &[u8]| {
        (u32::from_le_bytes(frame[..4].try_into().unwrap())
            & goose_vector::COLUMN_ENCODED_CHUNK_FLAG)
            != 0
    };
    // Bucket 0 (local) skips both column encoding and LZ4; remote buckets 1 & 2 use
    // zero-trial lightweight column encoding without forcing outer whole-chunk LZ4.
    assert!(frames[&0].iter().all(|f| !is_lz4(f) && !is_col_enc(f)));
    assert!(frames[&1].iter().all(|f| !is_lz4(f) && is_col_enc(f)));
    assert!(frames[&2].iter().all(|f| !is_lz4(f) && is_col_enc(f)));
    let local_bytes: usize = frames[&0].iter().map(|f| f.len()).sum();
    let remote_bytes: usize = frames[&2].iter().map(|f| f.len()).sum();
    assert!(
        remote_bytes < local_bytes,
        "remote={remote_bytes} local={local_bytes}"
    );

    // Broadcast under Auto uses column encoding without outer LZ4 when remote consumers exist.
    let mut bcast = OutgoingExchange::for_targets(
        12,
        Partitioning::Broadcast,
        addrs.clone(),
        1,
        None,
        goose_exec::ShuffleWireCompression::Auto,
    );
    bcast.local_target_idx = Some(0);
    bcast.attempt = Some(2);
    let out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &bcast,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, bytes| {
                out.lock().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(batch.clone())?;
            w.finish()
        },
    )
    .unwrap();
    let out = out.into_inner();
    assert!(!out.is_empty());
    assert!(out.iter().all(|f| !is_lz4(f) && is_col_enc(f)));

    // Always still applies outer LZ4 on non-column-encoded (string-only) batches, and skips
    // double LZ4 on column-encoded batches.
    let str_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let long_strs: Vec<_> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "highly_compressible_payload_{:02}_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                i % 4
            ))
        })
        .collect();
    let str_batch = RowVector::new(
        str_schema,
        vec![Vector::from_scalars(&DataType::Utf8, &long_strs).unwrap()],
    )
    .unwrap();
    let mut always_ex = OutgoingExchange::for_targets(
        13,
        Partitioning::Broadcast,
        addrs,
        1,
        None,
        goose_exec::ShuffleWireCompression::Always,
    );
    always_ex.local_target_idx = Some(0);
    always_ex.attempt = Some(3);
    let lz4_out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &always_ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, bytes| {
                lz4_out.lock().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(str_batch)?;
            w.finish()
        },
    )
    .unwrap();
    let lz4_out = lz4_out.into_inner();
    assert!(!lz4_out.is_empty());
    assert!(lz4_out.iter().all(|f| is_lz4(f) && !is_col_enc(f)));

    // Pure-numeric batch under Always uses column encoding ONLY (skips double LZ4).
    let num_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let num_batch = RowVector::new(
        num_schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
        ],
    )
    .unwrap();
    let no_double_out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &always_ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, bytes| {
                no_double_out.lock().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(num_batch)?;
            w.finish()
        },
    )
    .unwrap();
    let no_double_out = no_double_out.into_inner();
    assert!(!no_double_out.is_empty());
    assert!(no_double_out.iter().all(|f| !is_lz4(f) && is_col_enc(f)));

    // Mixed numeric + wide repetitive Utf8 batch under Always (including object-store shuffle)
    // uses the dual-flag header (COMPRESSED_CHUNK_FLAG | COLUMN_ENCODED_CHUNK_FLAG) so wide
    // unencoded strings still get LZ4 compression without discarding column encoding.
    let mixed_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let mixed_batch = RowVector::new(
        mixed_schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &long_strs).unwrap(),
        ],
    )
    .unwrap();
    let dual_out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &always_ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, bytes| {
                dual_out.lock().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(mixed_batch)?;
            w.finish()
        },
    )
    .unwrap();
    let dual_out = dual_out.into_inner();
    assert!(!dual_out.is_empty());
    assert!(dual_out.iter().all(|f| is_lz4(f) && is_col_enc(f)));
    for chunk in &dual_out {
        let decoded = decode_row_vector_chunk(chunk).unwrap();
        assert!(!decoded.is_empty());
    }
}

#[test]
fn single_frame_column_encoded_chunk_flushes_without_reallocation_under_tight_pool() {
    goose_io::ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let n = 4_096usize;
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64)
                    .map(|i| ScalarValue::Int64(i / 16))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // 1. Direct RowVectorChunkEncoder: single-frame finish_maybe_compressed(false) must shift in
    //    place with strictly zero Vec capacity growth.
    let hints = [
        Some(goose_vector::WireColumnEncoding::DeltaBitPack),
        Some(goose_vector::WireColumnEncoding::Rle),
    ];
    let mut enc = goose_vector::RowVectorChunkEncoder::default();
    let outcome = enc
        .try_push_with_column_codecs(
            &batch,
            &hints,
            Some(&goose_format::FormatWireColumnCodec),
            None,
        )
        .unwrap();
    assert!(outcome.used_column_encoding);
    let cap_before = enc.capacity_bytes();
    let wire = enc.finish_maybe_compressed(false);
    assert_eq!(
        wire.capacity(),
        cap_before,
        "finish_maybe_compressed must not reallocate single-frame column-encoded chunk"
    );

    // 2. End-to-end tight-pool DriverShuffleWriter flush: reserve nearly all of the pool leaving
    //    only minimal headroom above the encoder workspace so any 2x reallocation at flush would
    //    fail with ResourceExhausted.
    let pool = MemoryPool::new(512 * 1024);
    let mut ex = OutgoingExchange::for_targets(
        15,
        Partitioning::Broadcast,
        vec!["10.0.0.1:9001".to_string(), "10.0.0.2:9001".to_string()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Auto,
    );
    ex.local_target_idx = Some(0);
    ex.attempt = Some(1);
    let out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(
            pool.limit_bytes(),
            &pool,
            None,
            Some(&|_, _, bytes| {
                out.lock().push(bytes);
                Ok(())
            }),
        ),
        |s| {
            let mut w = s.writer();
            w.push(batch.clone())?;
            w.finish()
        },
    )
    .unwrap();
    let chunks = out.into_inner();
    assert!(!chunks.is_empty());
    let total_rows: usize = chunks
        .iter()
        .flat_map(|c| decode_row_vector_chunk(c).unwrap())
        .map(|b| b.num_rows)
        .sum();
    assert_eq!(total_rows, n);
}

#[test]
fn sticky_column_codec_locks_in_and_reverts_after_two_low_savings_chunks() {
    goose_io::ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    // `stream_overlap = true` sets `chunk_max_rows = 4_096`, so every push flushes one chunk.
    let n = 4_096usize;
    let compressible = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    // High-entropy full-64-bit values defeat FOR/Delta/PFOR/RLE (< 6.25% savings).
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let incompressible_vals: Vec<_> = (0..n)
        .map(|_| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            ScalarValue::Int64(rng as i64)
        })
        .collect();
    let incompressible = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::from_scalars(&DataType::Int64, &incompressible_vals).unwrap()],
    )
    .unwrap();

    let mut ex = OutgoingExchange::for_targets(
        14,
        Partitioning::Broadcast,
        vec!["10.0.0.1:9001".to_string(), "10.0.0.2:9001".to_string()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Auto,
    );
    ex.local_target_idx = Some(0);
    ex.stream_overlap = true;
    ex.attempt = Some(1);
    let out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
    let fast_paths = goose_exec::FastPathSwitches::default();
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(
            usize::MAX,
            &MemoryPool::unbounded(),
            None,
            Some(&|_, _, bytes| {
                out.lock().push(bytes);
                Ok(())
            }),
        )
        .with_fast_paths(&fast_paths),
        |s| {
            let mut w = s.writer();
            // Chunk 0: probes & locks in DeltaBitPack/ForBitPack (>= 12.5% savings).
            w.push(compressible.clone())?;
            // Chunk 1: uses locked codec directly without re-probing.
            w.push(compressible.clone())?;
            // Chunk 2: low-savings streak = 1 (still locked).
            w.push(incompressible.clone())?;
            // Chunk 3: low-savings streak = 2 -> reverts sticky state to Flat.
            w.push(incompressible)?;
            // Chunk 4: even though compressible again, sticky state stays Flat.
            w.push(compressible)?;
            w.finish()
        },
    )
    .unwrap();

    let is_col_enc = |frame: &[u8]| {
        (u32::from_le_bytes(frame[..4].try_into().unwrap())
            & goose_vector::COLUMN_ENCODED_CHUNK_FLAG)
            != 0
    };
    let chunks = out.into_inner();
    assert_eq!(chunks.len(), 5, "expected 5 chunks, got {}", chunks.len());
    assert!(
        is_col_enc(&chunks[0]),
        "chunk 0 should lock in column encoding"
    );
    assert!(
        is_col_enc(&chunks[1]),
        "chunk 1 should reuse locked encoding"
    );
    assert!(
        !is_col_enc(&chunks[2]),
        "incompressible chunk 2 falls back to FLAT"
    );
    assert!(
        !is_col_enc(&chunks[3]),
        "incompressible chunk 3 trips streak=2 -> Flat"
    );
    assert!(
        !is_col_enc(&chunks[4]),
        "chunk 4 must stay FLAT after sticky revert"
    );
    assert_eq!(
        fast_paths
            .selections()
            .count(goose_exec::FastPath::ShuffleColumnEncoding),
        2
    );
}

#[test]
fn scatter_deduplicates_shared_dictionary_slabs_and_compacts_remote_frames() {
    // 8,000 long strings (~500 KiB shared dictionary slab) referenced across 16 small batches
    // hashed into 16 buckets. Without shared-slab deduplication, charging the 500 KiB slab per
    // batch would overflow a tight scatter pool and flush every batch individually; with
    // deduplication + dictionary-preserving concat + compacted GooseFrame encoding, all 16
    // batches stage together and encode compactly as dictionaries.
    let dict_vals: Vec<ScalarValue> = (0..8_000)
        .map(|i| ScalarValue::Utf8(format!("shared_product_dictionary_label_{i:05}_payload")))
        .collect();
    let shared_dict = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &dict_vals)
            .unwrap()
            .to_flat(),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let mut batches = Vec::new();
    for b in 0..16u32 {
        // Only 32 distinct keys across all 16 batches so every bucket has high repetition.
        let indices: Vec<u32> = (0..256).map(|r| ((r + b) % 32) * 200).collect();
        let vals: Vec<i32> = (0..256).map(|r| (b * 256 + r) as i32).collect();
        let k_col = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&indices),
            values: Arc::clone(&shared_dict),
            nulls: None,
        });
        let v_col = Vector::Flat(goose_vector::FlatVector::Int32 {
            values: goose_vector::AlignedBuffer::from_slice(&vals),
            nulls: None,
        });
        batches.push(RowVector::new(Arc::clone(&schema), vec![k_col, v_col]).unwrap());
    }

    let mut exchange = OutgoingExchange::for_targets(
        9,
        Partitioning::Hash(vec![goose_ir::col("k")], 16),
        vec!["worker-0".into(), "worker-1".into()],
        16,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    exchange.attempt = Some(1);
    exchange.local_target_idx = Some(0);
    let retained_frames: Mutex<Vec<Arc<Vec<u8>>>> = Mutex::new(Vec::new());
    let retain = |_: u16, _: u64, bytes: Arc<Vec<u8>>| {
        retained_frames.lock().push(bytes);
        Ok(())
    };
    // Pool sized so scatter_pool (limit/8 = 8 MiB, scatter limit = 4 MiB) easily fits the
    // 500 KiB shared dict ONCE plus 16 batches of indices, whereas 16× naive dict charging
    // (~8 MiB + flattened workspace) would have flushed prematurely.
    let pool = MemoryPool::new(64 << 20);
    with_streaming_shuffle_with_transport(
        &exchange,
        10,
        &AtomicBool::new(false),
        transport(64 << 20, &pool, None, Some(&retain)),
        |stream| {
            let mut writer = stream.writer();
            for batch in batches {
                writer.push(batch)?;
            }
            // All 16 batches (4096 rows < target 65536) must stay staged together before
            // finish.
            assert_eq!(writer.pending.len(), 16);
            writer.finish()
        },
    )
    .unwrap();

    let frames = retained_frames.into_inner();
    assert!(!frames.is_empty());
    let mut total_rows = 0usize;
    let mut saw_dict = false;
    for frame in &frames {
        for decoded in decode_row_vector_chunk(frame).unwrap() {
            total_rows += decoded.num_rows;
            if let Vector::Dictionary(d) = decoded.column(0) {
                saw_dict = true;
                assert!(
                    d.values.len() <= 32,
                    "expected compacted per-bucket dictionary <= 32 entries, got {}",
                    d.values.len()
                );
            }
        }
    }
    assert_eq!(total_rows, 16 * 256);
    assert!(
        saw_dict,
        "expected remote shuffle frames to preserve compacted dictionary encoding"
    );
}

#[test]
fn large_filter_keys_share_one_bloom_across_concurrent_drivers() {
    const DRIVERS: i64 = 4;
    const PER_DRIVER: i64 = 20_000;
    const LARGE: usize = DIRECT_BLOOM_MIN_WORDS * 2;
    const SMALL: usize = 64;
    let mut ex = OutgoingExchange::for_targets(
        3,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    ex.local_target_idx = Some(0);
    ex.filter_keys = vec![(0, LARGE as u32), (1, SMALL as u32), (2, LARGE as u32)];
    let schema = Arc::new(Schema::new(vec![
        Field::new("wide", DataType::Int64, false),
        Field::new("narrow", DataType::Int64, false),
        Field::new("few", DataType::Int64, false),
    ]));
    let wide = |d: i64, i: i64| (d * PER_DRIVER + i) * 7_919 - 3_000_000;
    let narrow = |d: i64, i: i64| 1_000 + d * 100 + i % 5;
    let few = |d: i64| 5_000 + d * 1_000;
    let pool = MemoryPool::unbounded();
    let ((), stats, _) = with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        transport(usize::MAX, &pool, None, Some(&|_, _, _| Ok(()))),
        |s| {
            // Shared Blooms and the merged small ring are charged once.
            let summary = pool.reserved_bytes();
            assert!(summary >= (2 * LARGE + SMALL + 2 * EXACT_REPLAY_KEYS) * 8);
            let barrier = std::sync::Barrier::new(DRIVERS as usize);
            std::thread::scope(|scope| {
                for d in 0..DRIVERS {
                    let (barrier, pool) = (&barrier, &pool);
                    let schema = schema.clone();
                    scope.spawn(move || {
                        let mut writer = s.writer();
                        barrier.wait();
                        // Each driver holds its small exact ring and observed keys only.
                        assert_eq!(
                            pool.reserved_bytes() - summary,
                            DRIVERS as usize * (SMALL + 2 * EXACT_REPLAY_KEYS) * 8
                        );
                        barrier.wait();
                        let column = |values: Vec<i64>| {
                            Vector::from_scalars(
                                &DataType::Int64,
                                &values
                                    .into_iter()
                                    .map(ScalarValue::Int64)
                                    .collect::<Vec<_>>(),
                            )
                            .unwrap()
                        };
                        for chunk in (0..PER_DRIVER).collect::<Vec<_>>().chunks(4_096) {
                            let batch = RowVector::new(
                                schema.clone(),
                                vec![
                                    column(chunk.iter().map(|&i| wide(d, i)).collect()),
                                    column(chunk.iter().map(|&i| narrow(d, i)).collect()),
                                    column(chunk.iter().map(|_| few(d)).collect()),
                                ],
                            )
                            .unwrap();
                            writer.push(batch).unwrap();
                        }
                        writer.finish().unwrap();
                    });
                }
            });
            Ok(())
        },
    )
    .unwrap();
    let ranges = &stats[0].key_ranges;
    assert_eq!(ranges.len(), 3);
    // A shared Bloom that observed few keys replays them into an exact ring.
    let (slot, tiny) = &ranges[2];
    assert_eq!(*slot, 2);
    assert!(!tiny.is_bloom());
    let set = tiny.clone().into_scan_set(2).unwrap();
    assert!(!set.is_bloom);
    assert_eq!(set.words.len(), 48);
    let decoded: Vec<i64> = (set.base..=set.max)
        .filter(|&n| {
            let offset = (n - set.base) as usize;
            set.words[offset / 64] & (1 << (offset % 64)) != 0
        })
        .collect();
    assert_eq!(decoded, (0..DRIVERS).map(few).collect::<Vec<_>>());
    let (slot, large) = &ranges[0];
    assert_eq!(*slot, 0);
    assert!(large.is_bloom());
    assert_eq!(large.words().len(), LARGE);
    assert_eq!(large.min, wide(0, 0));
    assert_eq!(large.max, wide(DRIVERS - 1, PER_DRIVER - 1));
    let mut mask = 0u64;
    let bloom = goose_vector::BloomFilter::from_blocks(Arc::new(large.words().to_vec()));
    for d in 0..DRIVERS {
        for i in 0..PER_DRIVER {
            let key = wide(d, i);
            mask |= 1 << (key as u64 & 63);
            assert!(bloom.might_contain_hash(goose_ir::hash::hash_u64(key as u64)));
        }
    }
    assert_eq!(large.mask, mask);
    let (slot, small) = &ranges[1];
    assert_eq!(*slot, 1);
    assert!(!small.is_bloom());
    assert_eq!((small.min, small.max), (1_000, narrow(DRIVERS - 1, 4)));
    let set = small.clone().into_scan_set(1).unwrap();
    assert!(!set.is_bloom);
    let decoded: Vec<i64> = (set.base..=set.max)
        .filter(|&n| {
            let offset = (n - set.base) as usize;
            set.words[offset / 64] & (1 << (offset % 64)) != 0
        })
        .collect();
    let expected: Vec<i64> = (0..DRIVERS)
        .flat_map(|d| (0..5).map(move |i| narrow(d, i)))
        .collect();
    assert_eq!(decoded, expected);
}
