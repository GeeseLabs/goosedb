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

//! Hash join build: materialize a build side, pin or spill its table, and attach the
//! resulting probe step (including grace partition replay) to a pipeline source.

use std::sync::Arc;

use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::TableSource;
use parking_lot::Mutex;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::execute_node;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::join_filters::ElisionCandidate;
use crate::engine::pipeline::join_filters::ElisionTarget;
use crate::engine::pipeline::join_filters::collect_join_advisory_filters;
use crate::engine::pipeline::join_filters::try_build_elided_exact_rf;
use crate::engine::pipeline::run_pipeline_with_filters;
use crate::engine::pipeline::stage::run_decomposed_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::join_keys;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinKeys;
use crate::operators::hash_join::spill::GraceBuildCollector;
use crate::operators::hash_join::spill::GraceBuildOutcome;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::hash_join::spill::GraceSource;
use crate::operators::hash_join::spill::SpillKeyRange;
use crate::operators::hash_join::spill::can_grace_spill;
use crate::planner::PhysicalPlan;
use crate::planner::filter_lineage;
use crate::pool::MorselThreadPool;

pub enum BuiltJoin {
    Full {
        table: Arc<HashJoinTable>,
        probe_keys: JoinKeys,
        right_profile: ExecutionProfileNode,
        filters: Vec<RuntimeFilter>,
        independent_build: bool,
    },
    ElidedExactRf {
        charge: MemoryReservation,
        rf: RuntimeFilter,
        metrics: Arc<OperatorMetrics>,
        right_profile: ExecutionProfileNode,
    },
    GraceSpilled(GraceSpilledJoin),
}

pub struct GraceSpilledJoin {
    filter: Option<RuntimeFilter>,
    build_readers: Vec<Option<Box<dyn SpillFileReader>>>,
    metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
    probe_keys: JoinKeys,
    build_keys: JoinKeys,
}

impl GraceSpilledJoin {
    /// The key range of the spilled build, for the scan that feeds its probe.
    pub(crate) fn take_filter(&mut self) -> Option<RuntimeFilter> {
        self.filter.take()
    }
}

/// Follow the input a pinned hash table will probe. Blocking operators below it can
/// materialize output before emitting their first row, including lazily initialized CTEs.
/// A sibling build or an unused CTE definition has its own execution lifetime.
#[stacksafe::stacksafe]
fn probe_may_read_spill(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::WithCtes { body, .. } => probe_may_read_spill(body),
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::OrderedProducer { input } => probe_may_read_spill(input),
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(probe_may_read_spill),
        PhysicalPlan::HashJoin {
            build_side: crate::planner::BuildSide::Right,
            join_type,
            left,
            ..
        } if !join_type.appends_subquery_value() => probe_may_read_spill(left),
        PhysicalPlan::Window { input, .. } if crate::engine::steps::streams_row_numbers(plan) => {
            probe_may_read_spill(input)
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => false,
        // An exchange without a streaming override can replay buffered input.
        PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::CteRef { .. }
        | PhysicalPlan::RecursiveUnion { .. }
        | PhysicalPlan::Sort { .. }
        | PhysicalPlan::TopN { .. }
        | PhysicalPlan::Window { .. }
        | PhysicalPlan::HashAgg { .. }
        | PhysicalPlan::Distinct { .. }
        | PhysicalPlan::HashJoin { .. }
        | PhysicalPlan::AsofJoin { .. }
        | PhysicalPlan::Exchange { .. }
        | PhysicalPlan::Sink { .. } => true,
    }
}

pub fn build_one_join(
    node: &PhysicalPlan,
    spec: &filter_lineage::JoinFilterSpec,
    scan_proj_schema: Option<&Schema>,
    scan_table_source: Option<&Arc<dyn TableSource>>,
    mut build_filters: Vec<RuntimeFilter>,
    release_redundant_keys: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuiltJoin, ExecError> {
    let keys = &spec.keys;
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        output_projection,
        schema,
        ..
    } = node
    else {
        unreachable!()
    };
    let join_metrics = OperatorMetrics::new_join();
    ctx.register_operator(&join_metrics);
    let ctx = &ctx.for_operator(&join_metrics);
    let independent_build = build_filters.is_empty();
    for rf in &mut build_filters {
        rf.producer_join_id.get_or_insert(join_metrics.join_id);
    }
    let left_schema = left.schema();
    let right_schema = right.schema();
    let (probe_keys, build_keys) = join_keys(
        on,
        &left_schema,
        &right_schema,
        filter.as_ref(),
        ctx.memory_pool.as_ref(),
    )?;
    let right_output_indices = if filter.is_none() {
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };
    let grace_spill_rt = ctx.spill_runtime.as_ref().filter(|_| {
        can_grace_spill(
            *join_type,
            on,
            filter.as_ref(),
            &left_schema,
            &right_schema,
            &probe_keys,
            &build_keys,
        )
    });

    // A resident build stays pinned while drivers read the probe and pass batches downstream.
    // Leave those batches room to run when spilling the build is an available alternative.
    let build_pool = ctx.memory_pool.as_ref().map(|pool| {
        if grace_spill_rt.is_none() || !pool.is_bounded() {
            return pool.clone();
        }
        let available = pool.available_bytes();
        let probe_work = left_schema
            .nominal_row_bytes()
            .saturating_add(schema.nominal_row_bytes())
            .saturating_mul(ctx.config.batch_size)
            .saturating_mul(ctx.config.num_drivers);
        // Published build tables stay pinned across the probe subtree, including any
        // intermediate input it materializes before producing a row.
        const MAX_PROBE_HEADROOM_DIVISOR: usize = 4;
        let replay_floor = if probe_may_read_spill(left) {
            available / crate::operators::hash_join::REPLAY_HEADROOM_DIVISOR
        } else {
            0
        };
        let headroom = probe_work.clamp(replay_floor, available / MAX_PROBE_HEADROOM_DIVISOR);
        pool.child(available.saturating_sub(headroom))
    });

    let spill_filter = grace_spill_rt.and_then(|_| {
        let scan = scan_proj_schema?;
        // Each routed key has been proven safe across the intervening nodes.
        // Do not bypass errors from another key expression by pruning its rows.
        if !probe_keys
            .iter()
            .all(|e| goose_function::expr_is_infallible(e, Some(&left_schema)))
        {
            return None;
        }
        spec.keys.iter().find_map(|(index, name)| {
            SpillKeyRange::new(
                *index,
                scan.field_by_name(name)?,
                &build_keys[*index].data_type(&right_schema).ok()?,
                ctx.memory_pool.as_ref().map(|p| p.limit_bytes()),
            )
        })
    });
    // Exact-RF Semi-Join Build+Probe Elision:
    // When the scan TableSource guarantees exact enforcement of exact bitset RFs,
    // 0 right-side columns are needed, no residual filter exists, and (for Inner) build keys
    // are strictly unique, skip allocating the hash table / build_batch and elide probe!
    let zero_right_cols = matches!(join_type, JoinType::LeftSemi)
        || output_projection
            .as_ref()
            .is_some_and(|(_, r)| r.is_empty())
        || right_schema.is_empty();
    let can_elide = !null_equals_null.iter().any(|&flag| flag)
        && !keys.is_empty()
        && filter.is_none()
        && on.len() == 1
        && matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
        && zero_right_cols;

    let finish_spill =
        |build_readers: Vec<Option<Box<dyn SpillFileReader>>>, right_profile| -> BuiltJoin {
            BuiltJoin::GraceSpilled(GraceSpilledJoin {
                filter: spill_filter
                    .as_ref()
                    .map(|f| f.finish(join_metrics.join_id)),
                build_readers,
                metrics: Arc::clone(&join_metrics),
                right_profile,
                probe_keys: probe_keys.clone(),
                build_keys: build_keys.clone(),
            })
        };
    let (mut build_batches, right_prof, grace_writers, mut input_charge) =
        if let Some(spill_rt) = grace_spill_rt {
            let collector = Arc::new(
                GraceBuildCollector::new(
                    build_keys.clone(),
                    Arc::clone(spill_rt),
                    Arc::clone(&join_metrics),
                    build_pool.clone(),
                    right_schema
                        .nominal_row_bytes()
                        .saturating_mul(ctx.config.morsel_size),
                    ctx.config.num_drivers,
                )
                .with_spill_filter(spill_filter.clone()),
            );
            let registration = build_pool
                .as_ref()
                .map(|pool| pool.spill_arbiter.register(&collector));
            let right_pipe = run_pipeline_with_filters(
                right,
                PipelineSinkKind::GraceBuild(Arc::clone(&collector)),
                &ctx.child(1),
                build_filters,
            )?;
            drop(registration);
            let outcome = Arc::try_unwrap(collector)
                .map_err(|_| ExecError::internal("GraceBuildCollector still referenced"))?
                .into_outcome()?;
            match outcome {
                GraceBuildOutcome::Spilled(build_readers) => {
                    return Ok(finish_spill(build_readers, right_pipe.profile));
                }
                GraceBuildOutcome::InMemory {
                    batches,
                    writers,
                    reservation,
                    scratch,
                } => (
                    batches,
                    right_pipe.profile,
                    Some((writers, scratch)),
                    Some(reservation),
                ),
            }
        } else if build_filters.is_empty() {
            let (batches, prof) = execute_node(right, &ctx.child(1), &mut None)?;
            (batches, prof, None, None)
        } else {
            let result = run_pipeline_with_filters(
                right,
                PipelineSinkKind::Collect,
                &ctx.child(1),
                build_filters,
            )?;
            let GlobalSinkResult::Batches(batches) = result.sink_result else {
                unreachable!()
            };
            (batches.into_batches()?, result.profile, None, None)
        };

    let _phase = join_metrics.phase(
        crate::metrics::phase::Phase::Build,
        ctx.config.host.as_ref(),
    );
    if can_elide
        && let Some(elided) =
            ctx.config
                .fast_paths
                .try_attempt(FastPath::JoinElidedExactFilter, || {
                    try_build_elided_exact_rf(
                        ElisionTarget {
                            scan_table_source,
                            scan_proj_schema,
                            keys,
                        },
                        ElisionCandidate {
                            right,
                            right_key: &on[0].1,
                            join_type: *join_type,
                            build_batches: &build_batches,
                            join_metrics: &join_metrics,
                            right_profile: &right_prof,
                        },
                        ctx,
                    )
                })?
    {
        return Ok(elided);
    }

    let build_rows: usize = build_batches.iter().map(RowVector::active_rows).sum();
    // Retain a fallback copy of `build_batches` only when Grace spill is armed on a
    // bounded memory pool (the only case where `build_with_input_charge` can return
    // `MemoryLimitExceeded` and spill). Otherwise move `build_batches` directly so
    // `build_with_input_charge` frees raw input buffers before allocating the lookup table.
    let retain_for_grace =
        grace_writers.is_some() && build_pool.as_ref().is_some_and(|pool| pool.is_bounded());
    let build_input = if retain_for_grace {
        build_batches.clone()
    } else {
        std::mem::take(&mut build_batches)
    };
    let build_result = {
        let _op = join_metrics.enter_compute("HashJoinBuild", || build_rows);
        HashJoinTable::build_with_spec(
            build_input,
            crate::operators::hash_join::HashJoinBuildSpec {
                build_schema: Arc::new(right_schema),
                build_key_exprs: &build_keys,
                join_type: *join_type,
                right_output_indices,
                metrics: Arc::clone(&join_metrics),
                drivers: ctx.config.num_drivers,
                memory_pool: build_pool,
                null_equals_null,
                fast_paths: &ctx.config.fast_paths,
            },
            input_charge
                .as_mut()
                .map(|reservation| crate::operators::hash_join::InputCharge {
                    reservation,
                    retained: retain_for_grace,
                }),
        )
    };
    let mut ht = match build_result {
        Ok(table) => {
            drop(build_batches);
            drop(input_charge);
            drop(grace_writers);
            table
        }
        Err(err)
            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                && grace_writers.is_some()
                && retain_for_grace =>
        {
            let (writers, scratch) = grace_writers.expect("grace writers present");
            writers.validate_batches(build_batches.iter(), &|| ctx.check_cancelled())?;
            drain_grace_build(
                &writers,
                build_batches,
                input_charge.take().expect("charged Grace build"),
                scratch,
                ctx.config.num_drivers,
                &|| ctx.check_cancelled(),
            )?;
            let build_readers = writers.finish()?;
            return Ok(finish_spill(build_readers, right_prof));
        }
        Err(err) => return Err(err),
    };
    ht.set_probe_pool(ctx.memory_pool.as_ref());
    if let Some(range) = node.range_spec() {
        ht.build_range(range, &|| ctx.check_cancelled())?;
    }
    let filters = {
        let _flow_op = crate::flow::enter_op(&join_metrics);
        collect_join_advisory_filters(&ht, right, on.len() > 1, spec, scan_proj_schema, ctx)
    };
    // Free redundant build key vectors immediately whenever no adjacent join's
    // `preceding_build_key` pass will later build a runtime filter from `table.keys`.
    if release_redundant_keys
        && let Ok(probe_types) = probe_keys
            .iter()
            .map(|e| e.data_type(&left_schema))
            .collect::<Result<Vec<_>, _>>()
    {
        ht.release_redundant_keys(&probe_types);
    }
    Ok(BuiltJoin::Full {
        table: Arc::new(ht),
        probe_keys,
        right_profile: right_prof,
        filters,
        independent_build,
    })
}

pub fn drain_grace_build(
    writers: &GracePartitionWriters,
    build_batches: Vec<RowVector>,
    mut donor: MemoryReservation,
    scratch: MemoryReservation,
    drivers: usize,
    check: &(dyn Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<(), ExecError> {
    // Convert the collector's deduplicated charge to per-batch leases before
    // any worker drops a batch. Shared slabs stay charged through their last use.
    let mut pending = Vec::with_capacity(build_batches.len());
    for batch in build_batches {
        let mut slabs = SharedSlabs::default();
        batch.visit_allocations(|id, bytes| {
            slabs.insert((id, bytes), bytes);
        });
        let mut lease = MemoryReservation::new(donor.pool().cloned(), "GraceBuildDrain");
        let private =
            size_of::<RowVector>() + batch.columns.capacity() * size_of::<goose_vector::Vector>();
        lease.charge_batch(private, slabs, Some(&mut donor))?;
        pending.push(Mutex::new(Some((batch, lease))));
    }
    let drain_pool = donor.pool().cloned();
    drop(donor);
    if pending.is_empty() {
        return Ok(());
    }
    let mut scratch = scratch;
    let target_scratch = drain_pool.as_deref().map_or_else(
        || writers.min_slice_scratch(),
        |pool| writers.initial_slice_scratch(pool),
    );
    let try_top_up = |res: &mut MemoryReservation| -> exn::Result<(), ExecError> {
        if target_scratch > res.bytes() {
            match res.try_grow(target_scratch - res.bytes()) {
                Ok(()) => {}
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    };
    try_top_up(&mut scratch)?;
    // When the pool starts saturated (all build batches still leased in `pending`), drain one
    // batch first on Driver 0 and drop its lease immediately so freed batch memory unlocks
    // vectorized permits for sibling drain threads instead of starving 32 threads at `len = 1`.
    let mut start_idx = 0usize;
    if pending.len() > 1
        && drain_pool
            .as_deref()
            .is_some_and(|pool| pool.is_bounded() && pool.available_bytes() < target_scratch * 4)
    {
        check()?;
        let (batch, lease) = pending[0].lock().take().expect("batch claimed once");
        writers.write_batch_with_budget(batch, check, &mut scratch)?;
        drop(lease);
        start_idx = 1;
        try_top_up(&mut scratch)?;
    }
    // Driver zero inherits the collector's permit. Each additional
    // driver must own a vectorized workspace (or minimum floor for the first sibling) before
    // starting.
    let mut permits = vec![Mutex::new(scratch)];
    let remaining = pending.len() - start_idx;
    // A permit covers partitioning. The data-dependent peak of a computed
    // key cannot be prepaid for multiple drivers sharing a bounded pool.
    let drain_drivers =
        if writers.computed_keys() && drain_pool.as_ref().is_some_and(|pool| pool.is_bounded()) {
            1
        } else {
            drivers.min(remaining)
        };
    for _ in 1..drain_drivers {
        let mut permit = MemoryReservation::new(drain_pool.clone(), "Grace partition scratch");
        match permit.try_grow(target_scratch) {
            Ok(()) => permits.push(Mutex::new(permit)),
            Err(err)
                if permits.len() < 2
                    && target_scratch > writers.min_slice_scratch()
                    && err.code == goose_ir::ErrorCode::MemoryLimitExceeded =>
            {
                match permit.try_grow(writers.min_slice_scratch()) {
                    Ok(()) => permits.push(Mutex::new(permit)),
                    Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => break,
                    Err(err) => return Err(err),
                }
            }
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => break,
            Err(err) => return Err(err),
        }
    }
    let active_drivers = permits.len();
    let next_idx = std::sync::atomic::AtomicUsize::new(start_idx);
    MorselThreadPool::current()
        .map(active_drivers, active_drivers, |driver| {
            let mut permit = permits[driver].lock();
            loop {
                let idx = next_idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if idx >= pending.len() {
                    break;
                }
                check()?;
                let (batch, lease) = pending[idx].lock().take().expect("batch claimed once");
                writers.write_batch_with_budget(batch, check, &mut permit)?;
                drop(lease);
            }
            Ok(())
        })
        .into_iter()
        .collect::<exn::Result<(), ExecError>>()?;
    drop(permits);
    Ok(())
}

pub(crate) fn full_join_step(
    node: &PhysicalPlan,
    table: Arc<HashJoinTable>,
    probe_keys: JoinKeys,
    right_profile: ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
    filtered: Option<bool>,
) -> StreamStep {
    let PhysicalPlan::HashJoin {
        left,
        join_type,
        filter,
        schema,
        output_projection,
        ..
    } = node
    else {
        unreachable!()
    };
    let left_schema = left.schema();
    let operator = if table.range.is_some() {
        "RangeJoinExec"
    } else {
        "HashJoinExec"
    };
    StreamStep::HashJoinProbe {
        table,
        probe_keys,
        residual_filter: filter.clone(),
        probe_schema: left_schema,
        output_schema: Arc::new(schema.clone()),
        output_projection: output_projection.clone(),
        batch_size: ctx.config.batch_size,
        early_stop: false,
        name: match filtered {
            Some(applied) => format!("{operator} ({join_type}, build scan filtered={applied})"),
            None => format!("{operator} ({join_type})"),
        },
        right_profile,
    }
}

pub(crate) fn elided_join_step(
    node: &PhysicalPlan,
    charge: MemoryReservation,
    metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
) -> StreamStep {
    let PhysicalPlan::HashJoin {
        join_type,
        schema,
        output_projection,
        ..
    } = node
    else {
        unreachable!()
    };
    StreamStep::ElidedJoinProject {
        _filter_charge: charge,
        left_indices: output_projection.as_ref().map(|(l, _)| l.clone()),
        output_schema: Arc::new(schema.clone()),
        metrics,
        name: format!("HashJoinExec ({join_type}, elided-exact-rf)"),
        right_profile,
    }
}

/// Resume a regular join from captured candidates before consuming its witness subtree.
pub(crate) fn join_materialized_probe<'plan>(
    node: &PhysicalPlan,
    source: PipelineSource<'plan>,
    filters: Option<Vec<RuntimeFilter>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Option<StreamStep>), ExecError> {
    let filtered = filters.as_ref().map(|f| !f.is_empty());
    let built = build_one_join(
        node,
        &Default::default(),
        None,
        None,
        filters.unwrap_or_default(),
        true,
        ctx,
    )?;
    attach_built_join(node, built, source, &mut Vec::new(), filtered, ctx)
}

pub(crate) fn attach_built_join<'plan>(
    node: &PhysicalPlan,
    built: BuiltJoin,
    source: PipelineSource<'plan>,
    probe_steps: &mut Vec<StreamStep>,
    filtered: Option<bool>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Option<StreamStep>), ExecError> {
    match built {
        BuiltJoin::Full {
            table,
            probe_keys,
            right_profile,
            ..
        } => Ok((
            source,
            Some(full_join_step(
                node,
                table,
                probe_keys,
                right_profile,
                ctx,
                filtered,
            )),
        )),
        BuiltJoin::GraceSpilled(spilled) => {
            let steps = std::mem::take(probe_steps);
            Ok((
                execute_grace_join_step(node, source, steps, spilled, ctx)?,
                None,
            ))
        }
        // The caller has already routed the exact filter to the scan below.
        BuiltJoin::ElidedExactRf {
            charge,
            metrics,
            right_profile,
            ..
        } => Ok((
            source,
            Some(elided_join_step(node, charge, metrics, right_profile)),
        )),
    }
}

pub(crate) fn execute_grace_join_step(
    node: &PhysicalPlan,
    probe: PipelineSource<'_>,
    probe_steps: Vec<StreamStep>,
    spilled: GraceSpilledJoin,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        null_equals_null,
        filter,
        schema,
        output_projection,
        ..
    } = node
    else {
        unreachable!()
    };
    let spill_rt = Arc::clone(
        ctx.spill_runtime
            .as_ref()
            .expect("GraceSpilled requires SpillRuntime"),
    );
    let probe_schema = Arc::new(left.schema());
    let build_schema = Arc::new(right.schema());
    let probe_writers = Arc::new(
        GracePartitionWriters::new(
            "grace_probe",
            spilled.probe_keys.clone(),
            Arc::clone(&spill_rt),
            Arc::clone(&spilled.metrics),
            0,
            spilled.build_readers.len(),
        )
        .with_memory_pool(ctx.memory_pool.clone())
        .with_drivers(ctx.config.num_drivers),
    );
    let left_pipe = run_decomposed_pipeline(
        probe,
        probe_steps,
        false,
        PipelineSinkKind::GracePartition(Arc::clone(&probe_writers)),
        ctx,
    )?;
    let probe_readers = Arc::try_unwrap(probe_writers)
        .map_err(|_| ExecError::internal("Grace probe writers still referenced"))?
        .finish()?;
    let source = GraceSource {
        partitions: spilled
            .build_readers
            .into_iter()
            .zip(probe_readers)
            .filter(|(build, probe)| build.is_some() || probe.is_some())
            .collect(),
        join_type: *join_type,
        probe_schema,
        build_schema,
        output_schema: Arc::new(schema.clone()),
        probe_keys: spilled.probe_keys,
        build_keys: spilled.build_keys,
        null_equals_null: null_equals_null.clone(),
        residual_filter: filter.clone(),
        output_projection: output_projection.clone(),
        subquery_facts: None,
        metrics: spilled.metrics.clone(),
        spill_runtime: spill_rt,
    };
    Ok(PipelineSource::Grace {
        source: Box::new(source),
        profile: Box::new(ExecutionProfileNode {
            metrics: Default::default(),
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: spilled.metrics.join_id,
                ..Default::default()
            },
            operator: format!("HashJoinExec ({join_type}, grace-spill)"),
            children: vec![left_pipe.profile, spilled.right_profile],
        }),
    })
}
