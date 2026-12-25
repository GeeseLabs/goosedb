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

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanMorsels;
use goose_vector::SinkDriverWriter;
use goose_vector::TableSource;
use parking_lot::Mutex;

use super::ExchangeBatchStream;
use super::ExecutionContext;
use super::grouping::partial::DriverPartialAgg;
use super::grouping::sink::AggregateSink;
use super::pipeline::CrossJoinFanout;
use super::pull::PhysicalPullSink;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::FastPath;
use crate::distributed::shuffle::DriverShuffleWriter;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::OperatorMetrics;
use crate::operators::expand::ExpandOp;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinKeys;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::ProbeSpec;
use crate::operators::limit::LimitOp;
use crate::operators::project::ProjectOp;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::LocalTopNState;
use crate::operators::unnest::UnnestOp;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub enum PipelineSource<'plan> {
    Union(&'plan [PhysicalPlan], Arc<Schema>, Vec<RuntimeFilter>),
    Grace {
        source: Box<crate::operators::hash_join::spill::GraceSource>,
        profile: Box<ExecutionProfileNode>,
    },
    CoPartitionedAggJoin {
        source: Box<super::pipeline::CoPartitionedJoinSource>,
        profile: Box<ExecutionProfileNode>,
    },
    Table {
        scan_table: String,
        scan_pass: Option<goose_vector::ScanPass>,
        rf_meta: RfMeta,
        source: Arc<dyn TableSource>,
        morsels: ScanMorsels,
        output_schema: Arc<Schema>,
        infallible_filters: bool,
        metrics: Arc<OperatorMetrics>,
        name: String,
        /// The global TopN reading this scan, when splits can be ordered and skipped.
        topn: Option<super::pipeline::ScanTopN>,
    },
    ExchangeStream {
        exchange_id: u64,
        stream: Arc<dyn ExchangeBatchStream>,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
        name: String,
    },
    Materialized {
        profile_kind: Kind,
        rf_meta: RfMeta,
        batches: BatchStream,
        schema: Schema,
        metrics: Arc<OperatorMetrics>,
        preserved_metrics: Option<Box<MetricsSnapshot>>,
        name: String,
        children_profiles: Vec<ExecutionProfileNode>,
    },
}

impl PipelineSource<'_> {
    /// Replay materialized rows while retaining the child operator's original profile.
    pub fn replay(batches: BatchStream, schema: Schema, profile: ExecutionProfileNode) -> Self {
        Self::Materialized {
            batches,
            schema,
            metrics: OperatorMetrics::new_arc(),
            preserved_metrics: Some(Box::new(profile.metrics)),
            profile_kind: profile.kind,
            rf_meta: profile.rf_meta,
            name: profile.operator,
            children_profiles: profile.children,
        }
    }
}

pub enum StreamStep {
    UniqueGroup {
        agg: Arc<HashAggExec>,
        project: Option<ProjectOp>,
        kind: Kind,
        name: String,
    },
    PartialPassthrough {
        agg: Arc<HashAggExec>,
        dictionaries: Arc<Vec<super::grouping::dictionary::GroupDictionary>>,
        output_schema: Arc<Schema>,
        kind: Kind,
        name: String,
    },

    Expand(ExpandOp),
    Unnest(Box<UnnestOp>),
    RuntimeFilter {
        filters: Arc<Vec<RuntimeFilter>>,
        col_slots: Vec<Option<usize>>,
        metrics: Arc<OperatorMetrics>,
        name: String,
    },
    UnionSemiFilter {
        tables: Vec<Arc<HashJoinTable>>,
        key_slots: Vec<usize>,
        metrics: Arc<OperatorMetrics>,
        name: String,
    },
    Filter {
        op: FilterOp,
        name: String,
    },
    Project {
        op: ProjectOp,
        name: String,
    },
    FusedFilterProject(Box<crate::primitives::fused_filter_project::FusedFilterProjectOp>),
    HashJoinProbe {
        table: Arc<HashJoinTable>,
        probe_keys: JoinKeys,
        residual_filter: Option<Expr>,
        probe_schema: Schema,
        output_schema: Arc<Schema>,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
        early_stop: bool,
        name: String,
        right_profile: ExecutionProfileNode,
    },
    NotIn(Box<super::not_in::Membership>),
    SetOpDedup(Box<super::set_op_dedup::SetOpDedup>),
    CandidateJoin(Box<super::witness::CandidateJoin>),
    ElidedJoinProject {
        _filter_charge: MemoryReservation,
        left_indices: Option<Vec<usize>>,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
        name: String,
        right_profile: ExecutionProfileNode,
    },
    RowNumbers {
        next: std::sync::atomic::AtomicU64,
        schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
    },
    Limit {
        ordered_input: bool,
        op: LimitOp,
        name: String,
    },
}

impl StreamStep {
    fn profile_label(&self) -> (&'static str, &OperatorMetrics) {
        match self {
            Self::UniqueGroup { agg, .. } => ("UniqueGroup", &agg.metrics),
            Self::PartialPassthrough { agg, .. } => ("PartialPassthrough", &agg.metrics),
            Self::Expand(op) => ("Expand", &op.metrics),
            Self::Unnest(op) => ("Unnest", &op.metrics),
            Self::RuntimeFilter { metrics, .. } => ("RuntimeFilter", metrics),
            Self::UnionSemiFilter { metrics, .. } => ("UnionSemiFilter", metrics),
            Self::Filter { op, .. } => ("Filter", &op.metrics),
            Self::Project { op, .. } => ("Project", &op.metrics),
            Self::FusedFilterProject(op) => ("FusedFilterProject", op.metrics()),
            Self::HashJoinProbe { table, .. } => ("HashJoinProbe", &table.metrics),
            Self::NotIn(join) => ("NotIn", &join.metrics),
            Self::SetOpDedup(op) => ("SetOpDedup", &op.join_metrics),
            Self::CandidateJoin(join) => ("CandidateJoin", &join.metrics),
            Self::ElidedJoinProject { metrics, .. } => ("ElidedJoinProject", metrics),
            Self::RowNumbers { metrics, .. } => ("RowNumbers", metrics),
            Self::Limit { op, .. } => ("Limit", &op.metrics),
        }
    }
}

pub(super) type ForwardBatch<'a> = dyn Fn(usize, RowVector, Option<&mut MemoryReservation>) -> exn::Result<(), ExecError>
    + Sync
    + 'a;

pub enum DriverSink<'a> {
    Branch(&'a ForwardBatch<'a>, usize),

    Stream(DriverShuffleWriter<'a>),
    Pull(&'a PhysicalPullSink),
    GracePull(
        &'a PhysicalPullSink,
        Option<SpillableBatchBuffer>,
        Arc<OperatorMetrics>,
    ),
    Witness(&'a super::witness::CandidateIndex),
    Collect(SpillableBatchBuffer),
    CollectVec(&'a mut Vec<RowVector>),
    WindowInput(
        SpillableBatchBuffer,
        Arc<OperatorMetrics>,
        Option<crate::operators::window::DriverRankPrefix>,
    ),
    HashAgg(AggregateSink),
    FusedPrimitives(crate::primitives::pipeline::FusedAggSink),
    HashAggStreamingPartial(Box<DriverPartialAgg<'a>>),
    TopN(LocalTopNState, Arc<OperatorMetrics>),
    Sort(LocalSortState),
    SpillableSort(
        crate::spill_arbiter::SpillRegistration,
        Arc<Mutex<LocalSortState>>,
        Arc<OperatorMetrics>,
    ),
    SetInput(SpillableBatchBuffer, Option<Arc<ProjectOp>>),
    GraceBuild(Arc<crate::operators::hash_join::spill::GraceBuildCollector>),
    GracePartition(Arc<crate::operators::hash_join::spill::GracePartitionWriters>),
    TableSink(Box<dyn SinkDriverWriter>, Arc<OperatorMetrics>),
    SharedTableSink(Arc<Mutex<Box<dyn SinkDriverWriter>>>, Arc<OperatorMetrics>),
}

pub enum GlobalSinkResult {
    Batches(BatchStream),
    SetInput(BatchStream),
    AggStates(Vec<(DriverAggState, MemoryReservation)>),
    FusedPrimitives(Vec<crate::primitives::pipeline::FusedDriverOutcome>),
    TopNStates(Vec<LocalTopNState>),
    SortStates(Vec<LocalSortState>),
    SinkOutcomes(Vec<Vec<u8>>),
}

pub struct PipelineResult {
    pub sink_result: GlobalSinkResult,
    pub profile: ExecutionProfileNode,
}

/// Pushes unary streaming physical nodes (`Filter`, `Unnest`, `Expand`, `Project`, `Limit`)
/// onto `steps`. Returns `false` if `node` requires specialized handling.
pub(super) fn try_push_simple_step(
    steps: &mut Vec<StreamStep>,
    node: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<bool, ExecError> {
    if let Some(spec) = super::not_in::Spec::new(node)
        && spec.admitted(ctx)
        && ctx.config.fast_paths.select(FastPath::JoinNotInFused)
    {
        steps.push(StreamStep::NotIn(Box::new(spec.build(ctx)?)));
        return Ok(true);
    }
    Ok(match node {
        PhysicalPlan::Filter { input, predicate } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(node, &metrics);
            steps.push(StreamStep::Filter {
                op: FilterOp::new_compiled(
                    predicate.clone(),
                    &input.schema(),
                    ctx.config.compaction_threshold,
                    metrics,
                ),
                name: format!("FilterExec ({predicate})"),
            });
            true
        }
        PhysicalPlan::Unnest {
            mode,
            input,
            exprs,
            fields,
            outer_on,
        } => {
            let op = UnnestOp::new_compiled(
                *mode,
                outer_on.clone(),
                exprs.clone(),
                fields.clone(),
                &input.schema(),
                ctx.config.batch_size,
                ctx.memory_pool.clone(),
            );
            ctx.register_flow_plan(node, &op.metrics);
            steps.push(StreamStep::Unnest(Box::new(op)));
            true
        }
        PhysicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let op = ExpandOp::new_compiled(projections.clone(), &input.schema(), schema.clone());
            ctx.register_flow_plan(node, &op.metrics);
            steps.push(StreamStep::Expand(op));
            true
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(node, &metrics);
            steps.push(StreamStep::Project {
                op: ProjectOp::new_compiled(
                    exprs.clone(),
                    &input.schema(),
                    Arc::new(schema.clone()),
                    metrics,
                ),
                name: "ProjectExec".to_string(),
            });
            true
        }
        PhysicalPlan::Window { schema, .. } if streams_row_numbers(node) => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(node, &metrics);
            steps.push(StreamStep::RowNumbers {
                next: std::sync::atomic::AtomicU64::new(1),
                schema: Arc::new(schema.clone()),
                metrics,
            });
            true
        }
        PhysicalPlan::Limit { input, skip, fetch } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(node, &metrics);
            steps.push(StreamStep::Limit {
                ordered_input: input.produces_ordered_rows(),
                op: LimitOp::new(*skip, *fetch, metrics),
                name: format!("LimitExec (skip={skip}, fetch={fetch:?})"),
            });
            true
        }
        _ => false,
    })
}

pub(super) fn streams_row_numbers(plan: &PhysicalPlan) -> bool {
    plan.streams_row_numbers()
}

// The plan holds paired, borrowed expressions. Admit the split arrays before
// cloning any subtree, including lists, literal payloads and the residual.
pub fn join_keys(
    on: &[(Expr, Expr)],
    left: &Schema,
    right: &Schema,
    filter: Option<&Expr>,
    pool: Option<&Arc<crate::memory_pool::MemoryPool>>,
) -> exn::Result<(JoinKeys, JoinKeys), ExecError> {
    let admit = |exprs: &mut dyn Iterator<Item = &Expr>| -> exn::Result<_, ExecError> {
        let mut charge = MemoryReservation::new(pool.cloned(), "Join keys");
        if pool.is_some_and(|p| p.is_bounded()) {
            let mut bytes = 0usize;
            for expr in exprs {
                expr.any_expr(&mut |node| {
                    let payload = match node {
                        Expr::Column {
                            name, qualifier, ..
                        } => name
                            .len()
                            .saturating_add(qualifier.as_ref().map_or(0, String::len)),
                        Expr::Literal(goose_ir::ScalarValue::Utf8(s)) => s.len(),
                        Expr::Literal(goose_ir::ScalarValue::Binary(b)) => b.len(),
                        Expr::Literal(goose_ir::ScalarValue::Variant(v)) => v.as_bytes().len(),
                        _ => 0,
                    };
                    bytes = bytes
                        .saturating_add(size_of::<Expr>())
                        .saturating_add(payload);
                    false
                });
            }
            charge.try_grow(bytes)?;
        }
        Ok(charge)
    };
    let mut probe = admit(&mut on.iter().map(|p| &p.0).chain(filter))?;
    let mut build = admit(&mut on.iter().map(|p| &p.1))?;
    let (l, r) = on
        .iter()
        .map(|(l, r)| coerce_join_key(l, left, r, right, &mut probe, &mut build))
        .collect::<exn::Result<(Vec<_>, Vec<_>), ExecError>>()?;
    Ok((
        JoinKeys(Arc::new((l, probe))),
        JoinKeys(Arc::new((r, build))),
    ))
}

/// Widen only strictly lossless equijoin key pairs (`Int32 <-> Int64` and `Float32 <-> Float64`).
/// Never casts `Int64 -> Float64` (precision loss above `2^53`), `Decimal` precision/scale
/// (handled losslessly by normalized hashing + exact decimal compare in `Lookup`), or `Utf8 ->
/// Date32`.
fn coerce_join_key(
    left: &Expr,
    left_schema: &Schema,
    right: &Expr,
    right_schema: &Schema,
    probe: &mut MemoryReservation,
    build: &mut MemoryReservation,
) -> exn::Result<(Expr, Expr), ExecError> {
    let (Ok(l_dt), Ok(r_dt)) = (left.data_type(left_schema), right.data_type(right_schema)) else {
        return Ok((left.clone(), right.clone()));
    };
    let common_dt = match (&l_dt, &r_dt) {
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => DataType::Int64,
        (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
            DataType::Float64
        }
        _ => return Ok((left.clone(), right.clone())),
    };
    // The narrower side retains one additional boxed expression.
    if l_dt != common_dt { probe } else { build }.try_grow(size_of::<Expr>())?;
    let wrap = |expr: &Expr, dt: DataType| {
        if dt == common_dt {
            expr.clone()
        } else {
            Expr::Cast {
                expr: Box::new(expr.clone()),
                data_type: common_dt.clone(),
            }
        }
    };
    Ok((wrap(left, l_dt), wrap(right, r_dt)))
}

pub(super) fn pipeline_has_early_stop(steps: &[StreamStep]) -> bool {
    steps.iter().any(|s| match s {
        StreamStep::Limit { .. } => true,
        StreamStep::HashJoinProbe { early_stop, .. } => *early_stop,
        _ => false,
    })
}

pub(super) fn pipeline_limit_exhausted(steps: &[StreamStep]) -> bool {
    steps.iter().any(|s| match s {
        StreamStep::Limit { op, .. } => op.is_exhausted(),
        StreamStep::HashJoinProbe {
            table, early_stop, ..
        } => *early_stop && table.is_right_semi_exhausted(),
        _ => false,
    })
}

pub fn apply_steps_and_feed(
    batch: RowVector,
    steps: &[StreamStep],
    join_scratches: &mut [JoinProbeScratch],
    sink: &mut DriverSink,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    apply_steps_and_feed_with_bytes(batch, None, steps, join_scratches, sink, ctx)
}

pub(super) fn apply_steps_and_feed_with_bytes(
    batch: RowVector,
    in_bytes: Option<u64>,
    steps: &[StreamStep],
    join_scratches: &mut [JoinProbeScratch],
    sink: &mut DriverSink,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    apply_steps_and_feed_with_fanout(batch, in_bytes, steps, join_scratches, sink, ctx, None)
}

pub(super) fn apply_steps_and_feed_with_fanout(
    mut batch: RowVector,
    mut in_bytes: Option<u64>,
    steps: &[StreamStep],
    join_scratches: &mut [JoinProbeScratch],
    sink: &mut DriverSink,
    ctx: &ExecutionContext<'_>,
    cross_fanout: Option<&CrossJoinFanout<'_, '_, '_>>,
) -> exn::Result<(), ExecError> {
    let track_flow_bytes = ctx.flow_sampling_active();
    let observe_steps = track_flow_bytes || goose_ir::timeline::is_active();
    for (idx, step) in steps.iter().enumerate() {
        let _op = observe_steps.then(|| {
            let (operator, metrics) = step.profile_label();
            metrics.enter_compute(operator, || batch.active_rows())
        });
        let step_in_bytes = in_bytes.take();
        if track_flow_bytes {
            let bytes = step_in_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64);
            step.profile_label().1.add_bytes_in(bytes);
        }
        match step {
            StreamStep::UniqueGroup { agg, project, .. } => {
                let started = Instant::now();
                agg.metrics.add_rows_in(batch.active_rows() as u64);
                agg.metrics.add_batches_in(1);
                batch = match project {
                    Some(op) => op.process(batch)?,
                    None => agg.finalize_unique_partial_batch(&batch)?,
                };
                agg.metrics.add_rows_out(batch.active_rows() as u64);
                agg.metrics.add_batches_out(1);
                agg.metrics.add_wall_ns(started.elapsed().as_nanos() as u64);
            }
            StreamStep::PartialPassthrough {
                agg,
                dictionaries,
                output_schema,
                ..
            } => {
                let started = Instant::now();
                agg.metrics.add_rows_in(batch.active_rows() as u64);
                agg.metrics.add_batches_in(1);
                batch = agg.project_raw_to_partial(&batch, output_schema, |slot, col| {
                    if let Some(dict) = dictionaries.iter().find(|d| d.group_slot == slot) {
                        crate::operators::hash_agg::decode_dict_column(&col, dict.labels())
                    } else {
                        Ok(col)
                    }
                })?;
                agg.metrics.add_rows_out(batch.active_rows() as u64);
                agg.metrics.add_batches_out(1);
                agg.metrics.add_wall_ns(started.elapsed().as_nanos() as u64);
            }
            StreamStep::Unnest(op) => {
                return op.process(batch, |out| {
                    ctx.check_cancelled()?;
                    let out_bytes = track_flow_bytes.then(|| {
                        let b = out.decoded_bytes() as u64;
                        op.metrics.add_output_bytes(b);
                        b
                    });
                    goose_ir::timeline::output(|| (out.active_rows(), None));
                    apply_steps_and_feed_with_fanout(
                        out,
                        out_bytes,
                        &steps[idx + 1..],
                        &mut join_scratches[idx + 1..],
                        sink,
                        ctx,
                        cross_fanout,
                    )
                });
            }
            StreamStep::Expand(op) => {
                return op.process(batch, |out| {
                    ctx.check_cancelled()?;
                    let out_bytes = track_flow_bytes.then(|| {
                        let b = out.decoded_bytes() as u64;
                        op.metrics.add_output_bytes(b);
                        b
                    });
                    goose_ir::timeline::output(|| (out.active_rows(), None));
                    apply_steps_and_feed_with_fanout(
                        out,
                        out_bytes,
                        &steps[idx + 1..],
                        &mut join_scratches[idx + 1..],
                        sink,
                        ctx,
                        cross_fanout,
                    )
                });
            }
            StreamStep::RuntimeFilter {
                filters,
                col_slots,
                metrics,
                ..
            } => {
                let t0 = Instant::now();
                let in_rows = batch.active_rows() as u64;
                metrics.add_rows_in(in_rows);
                metrics.add_batches_in(1);
                let mut sel = batch.selection.clone();
                for (rf, &col_slot) in filters.iter().zip(col_slots) {
                    if let Some(col_idx) = col_slot {
                        let next_sel = rf.eval_on_vector(&batch.columns[col_idx], sel.as_ref());
                        if next_sel.is_empty_selection() {
                            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                            return Ok(());
                        }
                        sel = Some(next_sel);
                    }
                }
                if let Some(s) = sel {
                    let active = s.active_count();
                    batch = batch.with_selection(s);
                    metrics.add_rows_out(active as u64);
                } else {
                    metrics.add_rows_out(in_rows);
                }
                metrics.add_batches_out(1);
                metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            }
            StreamStep::UnionSemiFilter {
                tables,
                key_slots,
                metrics,
                ..
            } => {
                let t0 = Instant::now();
                let in_rows = batch.active_rows() as u64;
                metrics.add_rows_in(in_rows);
                metrics.add_batches_in(1);
                if batch.num_rows == 0 || in_rows == 0 {
                    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                    return Ok(());
                }
                let mut flat_keys = Vec::with_capacity(key_slots.len());
                for &slot in key_slots {
                    flat_keys.push(batch.columns[slot].to_flat());
                }
                let mut keep = vec![false; batch.num_rows];
                let scratch = &mut join_scratches[idx];
                for table in tables {
                    table.mark_matching_rows(
                        &flat_keys,
                        batch.num_rows,
                        batch.selection.as_ref(),
                        &mut keep,
                        scratch,
                    );
                }
                let selection = if batch.num_rows <= goose_vector::MAX_U16_SELECTION_LEN {
                    let mut indices = goose_vector::MutableBuffer::<u16>::new();
                    for (row, &k) in keep.iter().enumerate() {
                        if k {
                            indices.push(row as u16);
                        }
                    }
                    goose_vector::SelectivityVector::from_u16_indices(
                        batch.num_rows,
                        indices.freeze(),
                    )
                } else {
                    let mut bitmap = goose_vector::MutableBitmap::with_capacity(batch.num_rows);
                    for &k in &keep {
                        bitmap.push(k);
                    }
                    goose_vector::SelectivityVector::from_bitmap(bitmap.freeze())
                };
                let kept = selection.active_count();
                if kept == 0 {
                    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                    return Ok(());
                }
                batch = batch.with_selection(selection);
                metrics.add_rows_out(kept as u64);
                metrics.add_batches_out(1);
                metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            }
            StreamStep::Filter { op, .. } => match op.process(batch)? {
                Some(b) => batch = b,
                None => return Ok(()),
            },
            StreamStep::Project { op, .. } => {
                batch = op.process(batch)?;
            }
            StreamStep::FusedFilterProject(op) => match op.process(batch)? {
                Some(b) => batch = b,
                None => return Ok(()),
            },
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter,
                output_schema,
                output_projection,
                batch_size,
                ..
            } => {
                let (cur_slice, rest_scratches) = join_scratches[idx..].split_at_mut(1);
                let spec = ProbeSpec {
                    probe_keys,
                    residual_filter: residual_filter.as_ref(),
                    output_schema,
                    output_projection: output_projection.as_ref(),
                    batch_size: *batch_size,
                };
                if let Some(fanout) = cross_fanout
                    && table.range.is_none()
                    && (table.join_type == JoinType::Cross
                        || (table.join_type == JoinType::Inner && probe_keys.is_empty()))
                    && fanout.try_probe_cross(table, &batch, &spec, &steps[idx + 1..])?
                {
                    return Ok(());
                }
                let tail = &steps[idx + 1..];
                table.probe_with_scratch_until(
                    &batch,
                    &spec,
                    &mut cur_slice[0],
                    || pipeline_limit_exhausted(tail) || ctx.check_cancelled().is_err(),
                    |chunk| {
                        ctx.check_cancelled()?;
                        let out_bytes = track_flow_bytes.then(|| {
                            let b = chunk.decoded_bytes() as u64;
                            table.metrics.add_output_bytes(b);
                            b
                        });
                        goose_ir::timeline::output(|| (chunk.active_rows(), None));
                        apply_steps_and_feed_with_fanout(
                            chunk,
                            out_bytes,
                            tail,
                            rest_scratches,
                            sink,
                            ctx,
                            cross_fanout,
                        )
                    },
                )?;
                return ctx.check_cancelled();
            }
            StreamStep::NotIn(join) => {
                let mut visit = |input| {
                    ctx.check_cancelled()?;
                    let mut scratch =
                        MemoryReservation::new(ctx.memory_pool.clone(), "NOT IN probe");
                    if let Some(out) = join.filter(input, &mut scratch)? {
                        let out_bytes = track_flow_bytes.then(|| {
                            let b = out.decoded_bytes() as u64;
                            join.metrics.add_output_bytes(b);
                            b
                        });
                        goose_ir::timeline::output(|| (out.active_rows(), None));
                        apply_steps_and_feed_with_fanout(
                            out,
                            out_bytes,
                            &steps[idx + 1..],
                            &mut join_scratches[idx + 1..],
                            sink,
                            ctx,
                            cross_fanout,
                        )?;
                    }
                    Ok(())
                };
                let size = ctx.config.batch_size.max(1);
                if batch.num_rows <= size {
                    return visit(batch);
                }
                for offset in (0..batch.num_rows).step_by(size) {
                    visit(batch.slice(offset, size.min(batch.num_rows - offset)))?;
                }
                return Ok(());
            }
            StreamStep::SetOpDedup(op) => {
                ctx.check_cancelled()?;
                let (cur_slice, rest_scratches) = join_scratches[idx..].split_at_mut(1);
                let Some(out) = op.process_batch(batch, &mut cur_slice[0])? else {
                    return Ok(());
                };
                let out_bytes = track_flow_bytes.then(|| {
                    let b = out.decoded_bytes() as u64;
                    op.join_metrics.add_output_bytes(b);
                    op.agg_metrics.add_output_bytes(b);
                    b
                });
                goose_ir::timeline::output(|| (out.active_rows(), None));
                return apply_steps_and_feed_with_bytes(
                    out,
                    out_bytes,
                    &steps[idx + 1..],
                    rest_scratches,
                    sink,
                    ctx,
                );
            }
            StreamStep::CandidateJoin(join) => {
                let mut mask =
                    MemoryReservation::new(ctx.memory_pool.clone(), "Candidate join selection");
                mask.try_grow(batch.num_rows.div_ceil(64) * size_of::<u64>())?;
                let Some(batch) = join.filter(batch) else {
                    return Ok(());
                };
                let out_bytes = track_flow_bytes.then(|| {
                    let b = batch.decoded_bytes() as u64;
                    join.metrics.add_output_bytes(b);
                    b
                });
                goose_ir::timeline::output(|| (batch.active_rows(), None));
                return apply_steps_and_feed_with_fanout(
                    batch,
                    out_bytes,
                    &steps[idx + 1..],
                    &mut join_scratches[idx + 1..],
                    sink,
                    ctx,
                    cross_fanout,
                );
            }
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                metrics,
                ..
            } => {
                let rows = batch.active_rows() as u64;
                metrics.add_rows_in(rows);
                metrics.add_batches_in(1);
                if let Some(l_idxs) = left_indices {
                    let mut cols = Vec::with_capacity(l_idxs.len());
                    for &ci in l_idxs {
                        cols.push(batch.columns[ci].clone());
                    }
                    let mut projected =
                        RowVector::new_with_rows(Arc::clone(output_schema), cols, batch.num_rows)
                            .map_err(ExecError::from_vector)?;
                    if let Some(sel) = batch.selection {
                        projected = projected.with_selection(sel);
                    }
                    batch = projected;
                }
                metrics.add_rows_out(rows);
                metrics.add_batches_out(1);
            }
            StreamStep::RowNumbers {
                next,
                schema,
                metrics,
            } => {
                let dense = batch.compact();
                let len = dense.num_rows;
                let first = next
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |n| {
                            n.checked_add(len as u64)
                                .filter(|end| *end <= i64::MAX as u64 + 1)
                        },
                    )
                    .map_err(|_| ExecError::overflow("Row number exceeds BIGINT"))?;
                let mut values = goose_vector::MutableBuffer::with_capacity(len);
                for i in 0..len {
                    values.push((first + i as u64) as i64);
                }
                let mut columns = dense.columns;
                columns.push(goose_vector::Vector::Flat(
                    goose_vector::FlatVector::Int64 {
                        values: values.freeze(),
                        nulls: None,
                    },
                ));
                batch = RowVector::new_with_rows(schema.clone(), columns, len)
                    .map_err(ExecError::from_vector)?;
                metrics.add_rows_in(len as u64);
                metrics.add_rows_out(len as u64);
                metrics.add_batches_in(1);
                metrics.add_batches_out(1);
            }
            StreamStep::Limit { op, .. } => match op.process(batch) {
                Some(b) => batch = b,
                None => return Ok(()),
            },
        }
        if track_flow_bytes && !matches!(step, StreamStep::Filter { .. }) {
            let bytes = batch.decoded_bytes() as u64;
            step.profile_label().1.add_output_bytes(bytes);
            in_bytes = Some(bytes);
        }
        goose_ir::timeline::output(|| (batch.active_rows(), None));
    }
    feed_sink_with_bytes(sink, batch, in_bytes, None, ctx)
}

pub(super) fn feed_sink(
    sink: &mut DriverSink,
    batch: RowVector,
    donor: Option<&mut MemoryReservation>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    feed_sink_with_bytes(sink, batch, None, donor, ctx)
}

pub(super) fn feed_sink_with_bytes(
    sink: &mut DriverSink,
    batch: RowVector,
    in_bytes: Option<u64>,
    donor: Option<&mut MemoryReservation>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    let _span = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
        instance: match sink {
            DriverSink::TopN(_, m)
            | DriverSink::TableSink(_, m)
            | DriverSink::SharedTableSink(_, m)
            | DriverSink::WindowInput(_, m, _) => Some(m.profile_id()),
            DriverSink::HashAggStreamingPartial(agg) => Some(agg.exec.metrics.profile_id()),
            DriverSink::Sort(sort) => Some(sort.metrics.profile_id()),
            DriverSink::SpillableSort(_, _, metrics) => Some(metrics.profile_id()),
            DriverSink::Witness(index) => Some(index.metrics.profile_id()),
            _ => None,
        },
        operator: match sink {
            DriverSink::Branch(..) => "Branch",
            DriverSink::Stream(_) => "ExchangeSend",
            DriverSink::Pull(_) | DriverSink::GracePull(..) => "Result",
            DriverSink::Witness(_) => "JoinWitness",
            DriverSink::Collect(_) | DriverSink::CollectVec(_) => "Collect",
            DriverSink::WindowInput(..) => "WindowInput",
            DriverSink::HashAgg(_) => "AggregateDispatch",
            DriverSink::FusedPrimitives(_) => "FusedPrimitivesAgg",
            DriverSink::HashAggStreamingPartial(_) => "HashAggregate",
            DriverSink::TopN(..) => "TopN",
            DriverSink::Sort(_) | DriverSink::SpillableSort(..) => "Sort",
            DriverSink::SetInput(..) => "SetInput",
            DriverSink::GraceBuild(_) => "HashJoinBuild",
            DriverSink::GracePartition(_) => "GracePartition",
            DriverSink::TableSink(..) | DriverSink::SharedTableSink(..) => "TableSink",
        },
        rows: batch.active_rows(),
    });
    let _flow_op = if ctx.flow_sampling_active() {
        let sink_metrics: Option<&OperatorMetrics> = match sink {
            DriverSink::TopN(_, m)
            | DriverSink::TableSink(_, m)
            | DriverSink::SharedTableSink(_, m)
            | DriverSink::WindowInput(_, m, _) => Some(m),
            DriverSink::HashAggStreamingPartial(agg) => Some(&agg.exec.metrics),
            DriverSink::Sort(sort) => Some(&sort.metrics),
            DriverSink::SpillableSort(_, _, metrics) => Some(metrics),
            DriverSink::Witness(index) => Some(&index.metrics),
            _ => None,
        };
        if let Some(m) = sink_metrics {
            m.add_bytes_in(in_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64));
            crate::flow::enter_op(m)
        } else {
            None
        }
    } else {
        None
    };
    match sink {
        DriverSink::Branch(push, driver) => push(*driver, batch, donor)?,
        DriverSink::Stream(w) => w.push(batch)?,
        DriverSink::Pull(sink) => sink.push_with_charge(batch.compact(), donor)?,
        DriverSink::GracePull(sink, deferred, metrics) => {
            let batch = batch.compact();
            if let Some(buffer) = deferred {
                buffer.push(batch)?;
            } else if let Some(batch) = sink.push_or_defer(batch)? {
                let mut buffer = SpillableBatchBuffer::new(
                    ctx.memory_pool.clone(),
                    ctx.spill_runtime.clone(),
                    metrics.clone(),
                    "Grace deferred output",
                )
                .spill_output(true);
                buffer.push(batch)?;
                *deferred = Some(buffer);
            }
        }
        DriverSink::Witness(index) => index.observe(&batch)?,
        DriverSink::Collect(buffer) => buffer.push_with_charge(batch.compact(), donor)?,
        DriverSink::CollectVec(out) => {
            if batch.active_rows() > 0 {
                out.push(batch.compact());
            }
        }
        DriverSink::WindowInput(buffer, metrics, prefix) => {
            metrics.add_rows_in(batch.active_rows() as u64);
            metrics.add_batches_in(1);
            let mut batch = batch.compact();
            if let Some(prefix) = prefix {
                batch = prefix.reduce(batch, ctx.memory_pool.as_ref())?;
            }
            buffer.push_with_charge(batch, donor)?;
        }
        DriverSink::HashAgg(agg) => agg.ingest(&batch, in_bytes)?,
        DriverSink::FusedPrimitives(agg) => agg.ingest(batch, in_bytes)?,
        DriverSink::HashAggStreamingPartial(agg) => agg.ingest(&batch, ctx)?,
        DriverSink::TopN(st, topn_m) => {
            topn_m.add_rows_in(batch.active_rows() as u64);
            topn_m.add_batches_in(1);
            st.ingest_with(
                &batch,
                ctx.cancelled.or(ctx.shared_cancelled.as_deref()),
                ctx.parent_cancelled,
            )?;
        }
        DriverSink::Sort(st) => st.ingest(batch)?,
        DriverSink::SpillableSort(_, state, _) => state.lock().ingest(batch)?,
        DriverSink::SetInput(c, op) => {
            let batch = match op {
                Some(op) => op.process(batch)?,
                None => batch,
            };
            c.push(batch)?;
        }
        DriverSink::GraceBuild(collector) => {
            let overhead = donor.as_ref().map_or(0, |charge| charge.bytes());
            collector.ingest_batch_checking(batch, overhead, &|| ctx.check_cancelled())?;
        }
        DriverSink::GracePartition(writers) => {
            writers.write_batch_checking(batch, &|| ctx.check_cancelled())?;
        }
        DriverSink::TableSink(writer, sink_m) => {
            let t0 = Instant::now();
            let rows = batch.active_rows() as u64;
            sink_m.add_rows_in(rows);
            sink_m.add_batches_in(1);
            writer.write_batch(&batch).map_err(ExecError::from_io)?;
            sink_m.add_wall_ns(t0.elapsed().as_nanos() as u64);
        }
        DriverSink::SharedTableSink(shared, sink_m) => {
            let compacted = batch.compact();
            if compacted.num_rows > 0 {
                let t0 = Instant::now();
                let rows = compacted.num_rows as u64;
                sink_m.add_rows_in(rows);
                sink_m.add_batches_in(1);
                // Deferred encoders keep both their inputs and compressed chunks alive on
                // each producer. A finite query or container pool must use one encoder.
                let task = {
                    // A sibling may be suspended mid-upload with the writer locked.
                    // Return our CPU grant so that sibling can resume.
                    let mut writer = if crate::pool::credit::in_continuation() {
                        loop {
                            if let Some(guard) = shared.try_lock() {
                                break guard;
                            }
                            ctx.check_cancelled()?;
                            crate::pool::credit::checkpoint(Some(
                                crate::pool::DriverBlock::SinkIo(None),
                            ))?;
                        }
                    } else {
                        shared.lock()
                    };
                    if ctx
                        .memory_pool
                        .as_ref()
                        .is_some_and(|pool| pool.is_bounded())
                    {
                        writer.write_batch(&compacted).map_err(ExecError::from_io)?;
                        None
                    } else {
                        writer
                            .prepare_shared_batch(&compacted)
                            .map_err(ExecError::from_io)?
                    }
                };
                if let Some(encode) = task {
                    encode().map_err(ExecError::from_io)?;
                }
                sink_m.add_wall_ns(t0.elapsed().as_nanos() as u64);
            }
        }
    }
    drop(_flow_op);
    drop(_span);
    goose_vector::maybe_flush_active_query_cpu();
    crate::pool::credit::checkpoint(None)?;
    Ok(())
}

pub(super) fn step_profile_node(
    step: &StreamStep,
    child: ExecutionProfileNode,
) -> ExecutionProfileNode {
    match step {
        StreamStep::UniqueGroup {
            agg, kind, name, ..
        }
        | StreamStep::PartialPassthrough {
            agg, kind, name, ..
        } => ExecutionProfileNode {
            kind: kind.clone(),
            rf_meta: Default::default(),
            operator: name.clone(),
            metrics: agg.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::RuntimeFilter {
            metrics,
            name,
            filters,
            ..
        } => ExecutionProfileNode {
            kind: Kind::RuntimeFilter,
            rf_meta: RfMeta::applied(filters),
            operator: name.clone(),
            metrics: metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::UnionSemiFilter { metrics, name, .. } => ExecutionProfileNode {
            kind: Kind::RuntimeFilter,
            rf_meta: Default::default(),
            operator: name.clone(),
            metrics: metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::Filter { op, name } => ExecutionProfileNode {
            kind: Kind::Filter,
            rf_meta: Default::default(),
            operator: name.clone(),
            metrics: op.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::Unnest(op) => ExecutionProfileNode {
            kind: Kind::Unnest,
            rf_meta: Default::default(),
            operator: "UnnestExec".into(),
            metrics: op.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::Expand(op) => ExecutionProfileNode {
            kind: Kind::Expand,
            rf_meta: Default::default(),
            operator: "ExpandExec".into(),
            metrics: op.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::Project { op, name } => ExecutionProfileNode {
            kind: Kind::Project,
            rf_meta: Default::default(),
            operator: name.clone(),
            metrics: op.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::FusedFilterProject(op) => op.profile_node(child),
        StreamStep::RowNumbers { metrics, .. } => ExecutionProfileNode {
            kind: Kind::Window,
            rf_meta: Default::default(),
            operator: "RowNumberExec".into(),
            metrics: metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::Limit { op, name, .. } => ExecutionProfileNode {
            kind: Kind::Limit,
            rf_meta: Default::default(),
            operator: name.clone(),
            metrics: op.metrics.snapshot(),
            children: vec![child],
        },
        StreamStep::HashJoinProbe {
            table,
            name,
            right_profile,
            ..
        } => ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: table.metrics.join_id,
                ..Default::default()
            },
            operator: name.clone(),
            metrics: table.metrics.snapshot(),
            children: vec![child, right_profile.clone()],
        },
        StreamStep::CandidateJoin(join) => join.profile(child),
        StreamStep::NotIn(join) => join.profile(child),
        StreamStep::SetOpDedup(op) => op.profile(child),
        StreamStep::ElidedJoinProject {
            metrics,
            name,
            right_profile,
            ..
        } => ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: metrics.join_id,
                elided_exact_rf: true,
                ..Default::default()
            },
            operator: name.clone(),
            metrics: metrics.snapshot(),
            children: vec![child, right_profile.clone()],
        },
    }
}
