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

//! Driver sources: resolve a pipeline source into table morsels, exchange streams,
//! grace partitions, or materialized batches; run exchange-stream drivers; and emit
//! unmatched build rows after every probe driver finishes.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_vector::RuntimeFilter;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use parking_lot::Mutex;

use crate::ProfileOperatorKind as Kind;
use crate::engine::ExchangeBatchStream;
use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::scheduling::SinkDriverState;
use crate::engine::pipeline::scheduling::run_sink_driver_tasks_quanta;
use crate::engine::pipeline::scheduling::schedule_sink_drivers;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::apply_steps_and_feed;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::spill::GraceSource;
use crate::planner::PhysicalPlan;
use crate::pool::DriverBlock;
use crate::pool::DriverTicket;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;

pub(crate) enum DriverSourcePlan<'plan> {
    Table {
        source: Arc<dyn TableSource>,
        morsels: ScanMorsels,
        scan_schema_override: Option<Arc<Schema>>,
        scan_pass: Option<goose_vector::ScanPass>,
        topn: Option<crate::engine::pipeline::ScanTopN>,
    },
    ExchangeStream {
        stream: Arc<dyn ExchangeBatchStream>,
        output_schema: Arc<Schema>,
    },

    Union(
        &'plan [PhysicalPlan],
        Arc<Schema>,
        Vec<RuntimeFilter>,
        Option<goose_ir::PlanId>,
    ),

    Materialized(BatchStream, Arc<Schema>),
    Grace(Box<GraceSource>),
}

pub(crate) fn prepare_driver_source<'plan>(
    source: PipelineSource<'plan>,
) -> exn::Result<
    (
        DriverSourcePlan<'plan>,
        Arc<OperatorMetrics>,
        Option<MetricsSnapshot>,
        ExecutionProfileNode,
    ),
    ExecError,
> {
    match source {
        PipelineSource::Union(inputs, schema, filters, id) => Ok((
            DriverSourcePlan::Union(inputs, schema, filters, id),
            OperatorMetrics::new_arc(),
            None,
            ExecutionProfileNode {
                kind: Kind::Union,
                rf_meta: Default::default(),
                operator: "UnionExec".into(),
                metrics: Default::default(),
                children: vec![],
            },
        )),
        PipelineSource::Grace { source, profile } => {
            let metrics = source.metrics.clone();
            Ok((DriverSourcePlan::Grace(source), metrics, None, *profile))
        }
        PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            infallible_filters: _,
            metrics,
            name,
            topn,
        } => {
            let prof = ExecutionProfileNode {
                kind: Kind::Scan {
                    table_name: scan_table,
                },
                rf_meta,
                operator: name,
                metrics: MetricsSnapshot::default(),
                children: vec![],
            };
            Ok((
                DriverSourcePlan::Table {
                    source,
                    morsels,
                    scan_schema_override: Some(output_schema),
                    scan_pass,
                    topn,
                },
                metrics,
                None,
                prof,
            ))
        }
        PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        } => {
            let prof = ExecutionProfileNode {
                kind: Kind::ExchangeSource { exchange_id },
                rf_meta: Default::default(),
                operator: name,
                metrics: MetricsSnapshot::default(),
                children: vec![],
            };
            Ok((
                DriverSourcePlan::ExchangeStream {
                    stream,
                    output_schema,
                },
                metrics,
                None,
                prof,
            ))
        }
        PipelineSource::Materialized {
            batches,
            schema,
            metrics,
            profile_kind,
            rf_meta,
            preserved_metrics,
            name,
            children_profiles,
        } => {
            let prof = ExecutionProfileNode {
                kind: profile_kind,
                rf_meta,
                operator: name,
                metrics: metrics.snapshot(),
                children: children_profiles,
            };
            Ok((
                DriverSourcePlan::Materialized(batches, Arc::new(schema)),
                metrics,
                preserved_metrics.map(|snapshot| *snapshot),
                prof,
            ))
        }
    }
}

pub(crate) fn run_exchange_stream_source<'a>(
    stream: Arc<dyn ExchangeBatchStream>,
    output_schema: Arc<Schema>,
    source_metrics: &Arc<OperatorMetrics>,
    steps: &[StreamStep],
    effective_drivers: usize,
    sink_kind: &PipelineSinkKind<'a>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let sinks = run_sink_driver_tasks_quanta(
        sink_kind,
        effective_drivers,
        steps,
        ctx,
        source_metrics,
        |_| (),
        |state| {
            ctx.check_cancelled()?;
            let t_read = Instant::now();
            let exchange = source_metrics.phase(
                crate::metrics::phase::Phase::Exchange,
                ctx.config.host.as_ref(),
            );
            let signal = stream.input_signal();
            let observed = signal.map(|s| s.generation());
            let next = stream.poll_batch()?;
            drop(exchange);
            source_metrics.add_wall_ns(t_read.elapsed().as_nanos() as u64);

            let mut rb = match next {
                std::task::Poll::Pending => {
                    state.blocked = Some(DriverBlock::exchange_input(
                        signal.zip(observed).map(|(s, n)| DriverTicket::new(s, n)),
                    ));
                    return Ok(true);
                }
                std::task::Poll::Ready(None) => return Ok(false),
                std::task::Poll::Ready(Some(batch)) => batch,
            };
            ctx.check_cancelled()?;
            if rb.columns.len() == output_schema.len()
                && rb.schema.as_ref() != output_schema.as_ref()
            {
                rb.schema = Arc::clone(&output_schema);
            }
            let rows = rb.active_rows() as u64;
            if rows == 0 {
                return Ok(true);
            }
            source_metrics.add_morsels(1);
            source_metrics.add_rows_out(rows);
            source_metrics.add_batches_out(1);
            apply_steps_and_feed(rb, steps, &mut state.scratches, &mut state.sink, ctx)?;
            Ok(true)
        },
    )?;
    let (spilled_bytes, spill_files) = stream.take_spill_stats();
    if spilled_bytes > 0 {
        source_metrics.add_spilled_bytes(spilled_bytes);
    }
    if spill_files > 0 {
        source_metrics.add_spill_files(spill_files);
    }
    Ok(sinks)
}

/// Runs emission that happens after a pipeline's drivers returned. A streaming
/// shuffle waits for exchange credit inside each push, so under a simulation the
/// emission gets its own credit continuation and suspends as a blocked driver
/// instead of waiting on the only thread. Other sinks, and every native run, run
/// `work` inline.
pub(crate) fn emit_after_drivers<T: Send>(
    kind: &PipelineSinkKind<'_>,
    work: impl FnOnce() -> exn::Result<T, ExecError> + Send,
) -> exn::Result<T, ExecError> {
    if matches!(
        kind.target(),
        PipelineSinkKind::Stream(_)
            | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Shuffle(_), _)
    ) {
        crate::pool::credit::cooperative(work)
    } else {
        work()
    }
}

pub(crate) fn emit_unmatched_right_rows<'a>(
    steps: &[StreamStep],
    sinks: &mut Vec<DriverSink<'a>>,
    kind: &PipelineSinkKind<'a>,
    ordered: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    for (idx, stage) in steps.iter().enumerate() {
        let outer = match stage {
            StreamStep::Tile(program) => program.outer_tails().collect::<Vec<_>>(),
            // Non-range right-semi probes publish their first visits
            // immediately even when the source schema arrived late.
            StreamStep::HashJoinProbe { table, .. }
                if table.range.is_some() || table.join_type != goose_ir::JoinType::RightSemi =>
            {
                vec![(stage, None)]
            }
            _ => continue,
        };
        for (step, suffix) in outer {
            let StreamStep::HashJoinProbe {
                table,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } = step
            else {
                continue;
            };
            if !crate::operators::hash_join::emits_build_after_probe(table.join_type) {
                continue;
            }
            let tail = &steps[idx + 1..];
            let feed = |batch, scratches: &mut [JoinProbeScratch], sink: &mut DriverSink<'a>| {
                let batch = if let Some(program) = suffix {
                    if program.expands() {
                        return program.feed(batch, None, &|| ctx.check_cancelled(), |out| {
                            apply_steps_and_feed(out, tail, scratches, sink, ctx)?;
                            Ok(if crate::engine::steps::pipeline_limit_exhausted(tail) {
                                std::ops::ControlFlow::Break(())
                            } else {
                                std::ops::ControlFlow::Continue(())
                            })
                        });
                    }
                    let Some(out) = program.process(batch, &|| ctx.check_cancelled())? else {
                        return Ok(());
                    };
                    out
                } else {
                    batch
                };
                apply_steps_and_feed(batch, tail, scratches, sink, ctx)
            };
            let size = ctx.config.batch_size.max(1);
            let rows = table.matched_build.len();
            let batches = rows.div_ceil(size);
            // Unordered driver-local sinks (including Union branches targeting them) can
            // consume disjoint unmatched build ranges and execute tail steps in parallel.
            // Keep positional operations and order-sensitive reductions in build order.
            let parallel_reduction = kind.supports_parallel_unmatched()
                && !suffix.is_some_and(|p| p.has_limit() || p.has_row_numbers())
                && !ordered
                && !kind.branch_ordered()
                && !tail.iter().any(|s| {
                    matches!(s, StreamStep::Limit { .. } | StreamStep::RowNumbers { .. })
                        || matches!(s, StreamStep::Tile(p) if p.has_limit() || p.has_row_numbers())
                });
            // A tiny probe can finish with a single driver sink even when the
            // unmatched build side spans many morsels. Extra local group tables can
            // duplicate every group, so reuse the admitted states under a hard cap.
            let max_drivers = if ctx
                .memory_pool
                .as_ref()
                .is_none_or(|pool| !pool.is_constrained())
            {
                ctx.config.num_drivers
            } else {
                sinks.len()
            };
            let workers = MorselThreadPool::effective_workers(rows, 8, max_drivers).min(batches);
            if parallel_reduction && workers > 1 {
                for d in sinks.len()..workers {
                    sinks.push(build_driver_sink(kind, d, workers, ctx, &table.metrics)?);
                }
                let slots: Vec<_> = sinks
                    .drain(..workers)
                    .map(|sink| Mutex::new(Some(sink)))
                    .collect();
                let next_batch = std::sync::atomic::AtomicUsize::new(0);
                let restored = schedule_sink_drivers(
                    kind,
                    workers,
                    &|d| {
                        Ok(SinkDriverState {
                            sink: slots[d].lock().take().expect("prepared driver sink"),
                            scratches: (0..tail.len())
                                .map(|_| JoinProbeScratch::default())
                                .collect(),
                            cursor: (),
                            blocked: None,
                            suspended: None,
                            has_open_claim: false,
                        })
                    },
                    &|driver| {
                        ctx.check_cancelled()?;
                        if kind.branch_done() {
                            return Ok(false);
                        }
                        let i = next_batch.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if i >= batches {
                            return Ok(false);
                        }
                        let start = i * size;
                        if let Some(batch) = table.unmatched_right_batch(
                            start..(start + size).min(rows),
                            probe_schema,
                            output_schema,
                            output_projection.as_ref(),
                        )? {
                            feed(batch, &mut driver.scratches, &mut driver.sink)?;
                        }
                        Ok(true)
                    },
                )?;
                sinks.splice(..0, restored);
            } else {
                let sink = &mut sinks[0];
                emit_after_drivers(kind, || {
                    let mut scratches = (0..tail.len())
                        .map(|_| JoinProbeScratch::default())
                        .collect::<Vec<_>>();
                    table.for_each_unmatched_right(
                        probe_schema,
                        output_schema,
                        output_projection.as_ref(),
                        size,
                        || ctx.check_cancelled(),
                        |batch| feed(batch, &mut scratches, sink),
                    )
                })?;
            }
        }
    }
    Ok(())
}
