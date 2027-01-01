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

//! Per-driver sinks and the merge of their results into one global sink result.

use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::DriverPartialAgg;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::grouping::sink::AggregateSink;
use crate::engine::pipeline::scheduling::run_driver_tasks;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::ForwardBatch;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_join::spill::GraceBuildCollector;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::LocalTopNState;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::TopNCutoff;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::stage::StageShuffleSink;

/// A global TopN consuming a pipeline: the rows it keeps, their order, and the primary-key
/// cutoff its drivers share with the pipeline's scan.
#[derive(Clone, Copy)]
pub struct Rank<'a> {
    pub(crate) fetch: usize,
    pub(crate) order: &'a [SortExpr],
    pub(crate) cutoff: Option<&'a Arc<TopNCutoff>>,
}

#[derive(Clone)]
pub enum PipelineSinkKind<'a> {
    Branch {
        push: &'a ForwardBatch<'a>,
        target: &'a PipelineSinkKind<'a>,
        done: &'a (dyn Fn() -> bool + Sync),
        flush: &'a (dyn Fn() -> exn::Result<(), ExecError> + Sync),
        ordered: bool,
    },
    Stream(&'a dyn StageShuffleSink),
    Pull(&'a PhysicalPullSink),
    GracePull(&'a PhysicalPullSink),

    Collect,
    SpillBoundary,
    WindowInput(
        Arc<OperatorMetrics>,
        Option<crate::operators::window::RankPrefix>,
    ),

    HashAgg {
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        lanes: Option<Arc<crate::primitives::pipeline::FusedAggPlan>>,
    },
    HashAggStreamingPartial(
        Arc<HashAggExec>,
        PartialSink<'a>,
        Option<Arc<crate::primitives::pipeline::FusedAggPlan>>,
    ),

    TopN(
        usize,
        Arc<Schema>,
        Arc<SortPrograms>,
        Arc<OperatorMetrics>,
        Option<Arc<TopNCutoff>>,
    ),
    Sort(Arc<Schema>, Arc<SortPrograms>, Arc<OperatorMetrics>),

    Witness(&'a crate::engine::witness::CandidateIndex),
    GraceBuild(Arc<GraceBuildCollector>),
    GracePartition(Arc<GracePartitionWriters>),

    TableSink {
        runtime: Arc<dyn SinkRuntime>,
        spec: Arc<SinkSpec>,
        input_schema: Arc<Schema>,

        staging_dir: PathBuf,
        worker_id: usize,
        shared_writer: Option<Arc<Mutex<Box<dyn SinkDriverWriter>>>>,
        metrics: Arc<OperatorMetrics>,
    },
}

impl PipelineSinkKind<'_> {
    pub(crate) fn branch_done(&self) -> bool {
        matches!(self, Self::Branch { done, .. } if done())
    }

    pub(crate) fn branch_ordered(&self) -> bool {
        match self {
            Self::Branch { ordered: true, .. } => true,
            Self::Branch { target, .. } => target.branch_ordered(),
            _ => false,
        }
    }

    pub(crate) fn target(&self) -> &Self {
        match self {
            Self::Branch { target, .. } => target.target(),
            _ => self,
        }
    }

    pub(crate) fn supports_parallel_unmatched(&self) -> bool {
        match self.target() {
            Self::HashAgg { exec, .. } | Self::HashAggStreamingPartial(exec, _, _) => exec
                .agg_specs
                .iter()
                .all(|spec| spec.capabilities().radix_stage_final),
            Self::Collect
            | Self::SpillBoundary
            | Self::WindowInput(..)
            | Self::Sort(..)
            | Self::TopN(..)
            | Self::Witness(..)
            | Self::GraceBuild(..)
            | Self::GracePartition(..) => true,
            _ => false,
        }
    }

    pub(crate) fn can_flush_memory(&self) -> bool {
        matches!(
            self.target(),
            Self::HashAggStreamingPartial(..) | Self::HashAgg { spill: Some(_), .. }
        )
    }
}

pub(crate) fn topn_state(
    fetch: usize,
    schema: &Arc<Schema>,
    programs: &Arc<SortPrograms>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> LocalTopNState {
    let fallback = ctx.spill_runtime.as_ref().map(|runtime| {
        LocalSortState::with_programs(
            Arc::clone(schema),
            Arc::clone(programs),
            ctx.config.batch_size,
            ctx.memory_pool.clone(),
            Some(Arc::clone(runtime)),
            Arc::clone(metrics),
        )
        .with_cancellation(ctx.shared_cancelled())
    });
    LocalTopNState::new_with_pool(
        fetch,
        Arc::clone(programs),
        ctx.memory_pool
            .as_ref()
            .map(|pool| pool.for_operator(metrics)),
    )
    .with_cancellation(ctx.shared_cancelled())
    .with_fallback(fallback)
}

pub fn build_driver_sink<'a>(
    sink_kind: &PipelineSinkKind<'a>,
    driver_id: usize,
    effective_drivers: usize,
    ctx: &ExecutionContext<'_>,
    source_metrics: &Arc<OperatorMetrics>,
) -> exn::Result<DriverSink<'a>, ExecError> {
    match sink_kind {
        PipelineSinkKind::Branch { push, done, .. } => Ok(DriverSink::Branch {
            push: *push,
            driver: driver_id,
            done: *done,
        }),
        PipelineSinkKind::Collect | PipelineSinkKind::SpillBoundary => {
            let buffer = SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(source_metrics),
                "Result collection",
            )
            .coalesce(ctx.config.batch_size);
            Ok(DriverSink::Collect(
                if matches!(sink_kind, PipelineSinkKind::SpillBoundary) {
                    buffer.boundary()
                } else {
                    buffer.split_budget(effective_drivers)
                },
            ))
        }
        PipelineSinkKind::WindowInput(metrics, prefix) => Ok(DriverSink::WindowInput(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(metrics),
                "WindowExec input",
            )
            .split_budget(effective_drivers)
            .coalesce(ctx.config.batch_size),
            Arc::clone(metrics),
            prefix
                .as_ref()
                .map(|p| Box::new(p.driver_state(ctx.memory_pool.clone(), &ctx.config.fast_paths))),
        )),
        PipelineSinkKind::Stream(stream) => Ok(DriverSink::Stream(stream.boxed_writer())),
        PipelineSinkKind::Pull(sink) => Ok(DriverSink::Pull(sink)),
        PipelineSinkKind::GracePull(sink) => {
            Ok(DriverSink::GracePull(sink, None, source_metrics.clone()))
        }
        PipelineSinkKind::Witness(index) => Ok(DriverSink::Witness(index)),
        PipelineSinkKind::HashAgg { exec, spill, lanes } => {
            Ok(DriverSink::HashAgg(AggregateSink::new(
                Arc::clone(exec),
                spill.clone(),
                lanes.clone(),
                ctx.memory_pool.clone(),
                &|| ctx.check_cancelled(),
            )))
        }
        PipelineSinkKind::HashAggStreamingPartial(exec, target, lanes) => {
            Ok(DriverSink::HashAggStreamingPartial(Box::new(
                DriverPartialAgg::new(Arc::clone(exec), *target, effective_drivers, ctx)
                    .with_tiles(lanes.clone(), ctx)?,
            )))
        }
        PipelineSinkKind::TopN(fetch, schema, programs, topn_metrics, cutoff) => {
            Ok(DriverSink::TopN(
                topn_state(*fetch, schema, programs, topn_metrics, ctx).with_cutoff(cutoff.clone()),
                Arc::clone(topn_metrics),
            ))
        }

        PipelineSinkKind::Sort(schema, programs, sort_metrics) => {
            let state = LocalSortState::with_programs(
                Arc::clone(schema),
                Arc::clone(programs),
                ctx.config.batch_size,
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(sort_metrics),
            )
            .with_cancellation(ctx.shared_cancelled());
            // An upstream source (shuffle pull or spill replay) may need to
            // reserve wire or decode space before the next batch reaches
            // ingest. Register buffered runs so arbitration can flush them.
            if ctx.spill_runtime.is_some()
                && let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded())
            {
                let state = Arc::new(Mutex::new(state));
                let registration = pool.spill_arbiter.register(&state);
                Ok(DriverSink::SpillableSort(
                    registration,
                    state,
                    sort_metrics.clone(),
                ))
            } else {
                Ok(DriverSink::Sort(state))
            }
        }
        PipelineSinkKind::GraceBuild(collector) => {
            Ok(DriverSink::GraceBuild(Arc::clone(collector)))
        }
        PipelineSinkKind::GracePartition(writers) => {
            Ok(DriverSink::GracePartition(Arc::clone(writers)))
        }
        PipelineSinkKind::TableSink {
            runtime,
            spec,
            input_schema,
            staging_dir,
            worker_id,
            shared_writer,
            metrics,
        } => {
            if let Some(sw) = shared_writer {
                Ok(DriverSink::SharedTableSink(
                    Arc::clone(sw),
                    Arc::clone(metrics),
                ))
            } else {
                let mut writer = runtime
                    .open_driver_writer(spec, input_schema, staging_dir, *worker_id, driver_id)
                    .map_err(ExecError::from_io)?;
                crate::engine::configure_sink_writer(writer.as_mut(), ctx);
                Ok(DriverSink::TableSink(writer, Arc::clone(metrics)))
            }
        }
    }
}

pub fn collect_global_sink_result(
    sink_kind: PipelineSinkKind,
    sinks: Vec<DriverSink>,
    ordered: bool,
    schedule: &mut Option<Box<crate::metrics::OutputSchedule>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GlobalSinkResult, ExecError> {
    match sink_kind {
        PipelineSinkKind::Stream(stream) => {
            *schedule = Some(Box::new(crate::engine::pipeline::output::finish_stream(
                sinks, ordered, stream, ctx,
            )?));
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Pull(pull) | PipelineSinkKind::GracePull(pull) => {
            for sink in sinks {
                if let DriverSink::GracePull(_, Some(buffer), _) = sink {
                    let batches = buffer.finish()?;
                    while let Some(batch) = batches.next_batch()? {
                        ctx.check_cancelled()?;
                        pull.push(batch)?;
                    }
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Witness(_) | PipelineSinkKind::Branch { .. } => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Collect
        | PipelineSinkKind::SpillBoundary
        | PipelineSinkKind::WindowInput(..) => {
            let mut streams = Vec::with_capacity(sinks.len());
            for sink in sinks {
                if let DriverSink::Collect(buffer) | DriverSink::WindowInput(buffer, ..) = sink {
                    streams.push(buffer.finish()?);
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::concat(streams)))
        }
        PipelineSinkKind::HashAgg { .. } => {
            let mut outcomes = Vec::with_capacity(sinks.len());
            for sink in sinks {
                let DriverSink::HashAgg(agg) = sink else {
                    unreachable!("hash aggregate has a dedicated driver sink")
                };
                outcomes.push(agg.finish()?);
            }
            Ok(GlobalSinkResult::AggStates(outcomes))
        }
        PipelineSinkKind::HashAggStreamingPartial(exec, _, _) => {
            let identity = exec.group_exprs.is_empty() && sinks.iter().all(|sink| {
                matches!(sink, DriverSink::HashAggStreamingPartial(agg) if agg.is_empty())
            });
            for (i, sink) in sinks.into_iter().enumerate() {
                let DriverSink::HashAggStreamingPartial(agg) = sink else {
                    unreachable!("streaming partial aggregate has a dedicated driver sink")
                };
                agg.finish(identity && i == 0, ctx)?;
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::TopN(..) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                if let DriverSink::TopN(st, _) = s {
                    states.push(st);
                }
            }
            Ok(GlobalSinkResult::TopNStates(states))
        }
        PipelineSinkKind::Sort(_, _, _) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                match s {
                    DriverSink::Sort(st) => states.push(st),
                    DriverSink::SpillableSort(registration, state, _) => {
                        // Detach and wait for outstanding evictions before merging.
                        drop(registration);
                        let st = Arc::into_inner(state)
                            .ok_or_else(|| {
                                ExecError::internal("Sort driver still referenced after detach")
                            })?
                            .into_inner();
                        st.check_spill_error()?;
                        states.push(st);
                    }
                    _ => unreachable!("sort drivers have a dedicated sink"),
                }
            }
            Ok(GlobalSinkResult::SortStates(states))
        }
        PipelineSinkKind::GraceBuild(_) | PipelineSinkKind::GracePartition(_) => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::TableSink {
            shared_writer,
            metrics,
            runtime,
            spec,
            ..
        } => {
            let remote = runtime.upload_buffer_bytes(&spec).is_some();
            let t_fin = Instant::now();
            let writers: Vec<_> = if let Some(sw) = shared_writer {
                drop(sinks);
                let mutex = Arc::try_unwrap(sw).map_err(|_| {
                    ExecError::internal(
                        "Internal error: shared single-file sink writer still referenced",
                    )
                })?;
                vec![mutex.into_inner()]
            } else {
                sinks
                    .into_iter()
                    .filter_map(|s| match s {
                        DriverSink::TableSink(w, _) => Some(w),
                        _ => None,
                    })
                    .collect()
            };
            let slots: Vec<_> = writers.into_iter().map(|w| Mutex::new(Some(w))).collect();
            let finish = |d: usize| {
                let w = slots[d].lock().take().expect("Missing sink writer");
                ctx.check_cancelled()?;
                w.finish().map_err(ExecError::from_io)
            };
            let outcomes = match slots.len() {
                0 => Vec::new(),
                n if remote => crate::pool::credit::run(n, finish)?,
                1 => vec![finish(0)?],
                n => run_driver_tasks(n, "Missing sink finish outcome", finish)?,
            };
            metrics.add_wall_ns(t_fin.elapsed().as_nanos() as u64);
            Ok(GlobalSinkResult::SinkOutcomes(outcomes))
        }
    }
}

/// Keep physical row identity when the query can observe which row received an
/// ordinal. If only the ordinals reach a permutation-invariant aggregate, every
/// assignment presents exactly the same input multiset 1..=N to that operator.
pub(crate) fn needs_ordered_numbering(steps: &[StreamStep], sink: &PipelineSinkKind<'_>) -> bool {
    let Some(index) = steps
        .iter()
        .position(|step| matches!(step, StreamStep::RowNumbers { .. }))
    else {
        return false;
    };
    let [
        StreamStep::RowNumbers { schema, .. },
        StreamStep::Project { op, .. },
    ] = &steps[index..]
    else {
        return true;
    };
    let (PipelineSinkKind::HashAgg {
        exec, lanes: None, ..
    }
    | PipelineSinkKind::HashAggStreamingPartial(exec, _, _)) = sink
    else {
        return true;
    };
    steps[..index]
        .iter()
        .any(|s| matches!(s, StreamStep::Limit { .. }))
        || !op.exprs.iter().all(|e| {
            crate::planner::filter_lineage::column_index(e, schema) == schema.len().checked_sub(1)
        })
        || !exec
            .agg_specs
            .iter()
            .all(|s| s.capabilities().order_insensitive_ordinal)
}
