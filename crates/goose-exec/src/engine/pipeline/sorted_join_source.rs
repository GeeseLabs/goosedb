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

//! Sorted-input join pipeline sources: ASOF, IEJoin, and MergeJoin.

use std::sync::Arc;

use goose_vector::TableSource;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::plan_is_simple_single_stage;
use crate::engine::steps::PipelineSource;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::ie_join::IeJoinPlan;
use crate::planner::MergeJoinOrder;
use crate::planner::PhysicalPlan;
use crate::planner::SortedJoinPlan;
use crate::planner::cardinality::plan_base_rows;

impl SortedJoinPlan {
    /// A bounded range build can run inside the probe pipeline. Other
    /// inequality sweeps need their own spillable source.
    pub(crate) fn needs_source(
        &self,
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        has_limit: bool,
    ) -> bool {
        match self {
            Self::Inequality(_) => use_external_sweep(plan, ctx),
            Self::Merge(_) => self.can_open(plan, ctx, has_limit),
        }
    }

    /// A join isolated by an empty-input guard already has its own source.
    /// Recheck merge admission using memory left after building upper joins.
    pub(crate) fn can_open(
        &self,
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        has_limit: bool,
    ) -> bool {
        match self {
            Self::Inequality(_) => true,
            Self::Merge(order) => should_use_merge_join(plan, ctx, order, has_limit),
        }
    }

    pub(crate) fn open(
        self,
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<PipelineSource<'static>, ExecError> {
        match self {
            Self::Inequality(ie) => build_ie_join_source(plan, ctx, ie),
            Self::Merge(order) => build_merge_join_source(plan, ctx, order),
        }
    }
}

// Keep the spillable sweep for builds without a reliable in-memory bound.
fn use_external_sweep(plan: &PhysicalPlan, ctx: &ExecutionContext<'_>) -> bool {
    if plan.range_spec().is_none() {
        return true;
    }
    let Some(pool) = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded() && ctx.spill_runtime.is_some())
    else {
        return false;
    };
    let PhysicalPlan::HashJoin { right, .. } = plan else {
        unreachable!()
    };
    let schema = right.schema_ref();
    // Allow one input copy during compaction and leave half the pool for the probe.
    let width = schema
        .nominal_row_bytes()
        .saturating_add(size_of::<[u32; 2]>());
    !plan_is_simple_single_stage(right)
        || schema
            .fields
            .iter()
            .any(|f| f.data_type.is_variable_width())
        || plan_base_rows(right, ctx.catalog).is_none_or(|rows| {
            rows.saturating_mul(width as u64) > (pool.available_bytes() / 4) as u64
        })
}

pub(crate) fn build_asof_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::AsofJoin {
        left,
        right,
        join_type,
        on,
        left_time,
        right_time,
        match_op,
        schema,
        output_projection,
    } = plan
    else {
        unreachable!("ASOF source requires AsofJoin")
    };
    let (left_keys, right_keys): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let left_sort = crate::operators::asof_join::sort_order(&left_keys, left_time, *match_op);
    let right_sort = crate::operators::asof_join::sort_order(&right_keys, right_time, *match_op);
    // With a finite pool and spill available, release the left sort footprint before
    // reserving space for the right sort.
    let (sorted_left, lp) =
        crate::engine::execute_sort_node_with_spill_output(left, &left_sort, &ctx.child(0), true)?;
    // Equal right times select the first matching input row. Keep source ranges
    // in order as the sorted runs are built, even when drivers finish out of order.
    let (sorted_right, rp) = crate::engine::run_sort(
        right,
        &right_sort,
        &ctx.child(1),
        crate::engine::SortOutput::Buffer,
        true,
        0..usize::MAX,
        OperatorMetrics::new_arc(),
    )?;
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    metrics.add_rows_in(
        sorted_left
            .num_rows()
            .saturating_add(sorted_right.num_rows()) as u64,
    );
    metrics.add_batches_in(
        sorted_left
            .num_batches()
            .saturating_add(sorted_right.num_batches()) as u64,
    );

    let batches =
        crate::operators::asof_join::merge_stream(crate::operators::asof_join::AsofMergeSpec {
            sorted_left,
            sorted_right,
            left_keys,
            right_keys,
            left_time: left_time.clone(),
            right_time: right_time.clone(),
            left_schema: left.schema(),
            right_schema: right.schema(),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            match_op: *match_op,
            pool: ctx.memory_pool.clone(),
            batch_size: ctx.config.batch_size,
        });
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::AsofJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("AsofJoinExec ({join_type:?})"),
        children_profiles: vec![lp, rp],
    })
}

fn build_ie_join_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    ie_plan: IeJoinPlan,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!("IEJoin source requires HashJoin")
    };
    let left_sort = ie_plan.left_sort_order();
    let right_sort = ie_plan.right_sort_order();
    let (sorted_right, rp) = crate::engine::execute_sort_node_with_spill_output(
        right,
        &right_sort,
        &ctx.child(1),
        true,
    )?;
    let metrics = OperatorMetrics::new_join();
    ctx.register_operator(&metrics);
    let host = ctx.host();
    let start_ns = crate::pool::monotonic_ns(host.as_deref());
    let left_schema = Arc::new(left.schema());
    let right_schema = Arc::new(right.schema());
    let output_schema = Arc::new(schema.clone());

    let (batches, lp) = if sorted_right.num_rows() == 0 {
        let (left_stream, lp) = crate::engine::execute_node_stream(left, &ctx.child(0), &mut None)?;
        metrics.add_rows_in(left_stream.num_rows() as u64);
        metrics.add_batches_in(left_stream.num_batches() as u64);
        let batches = if matches!(
            join_type,
            goose_ir::JoinType::Left | goose_ir::JoinType::LeftAnti
        ) {
            let mut out = crate::spill_buffer::SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(&metrics),
                "IEJoinEmptyRight",
            )
            .spill_output(true);
            let mut emitter = crate::operators::join_emit::JoinPairEmitter::new(
                crate::operators::join_emit::JoinEmitSpec {
                    join_type: *join_type,
                    left_schema: &left_schema,
                    right_schema: &right_schema,
                    output_schema: &output_schema,
                    output_projection: output_projection.as_ref(),
                    residual: None,
                    batch_size: ctx.config.batch_size,
                },
                &mut out,
            )?;
            while let Some(batch) = left_stream.next_batch()? {
                ctx.check_cancelled()?;
                if batch.active_rows() == 0 {
                    continue;
                }
                let dense = if batch.selection.is_some() {
                    batch.into_compact()
                } else {
                    batch
                };
                emitter.emit_left_only_slice(&dense)?;
            }
            drop(emitter);
            out.finish()?
        } else {
            while left_stream.next_batch()?.is_some() {
                ctx.check_cancelled()?;
            }
            crate::spill_buffer::BatchStream::default()
        };
        (batches, lp)
    } else {
        let (sorted_left, lp) = crate::engine::execute_sort_node_with_spill_output(
            left,
            &left_sort,
            &ctx.child(0),
            true,
        )?;
        metrics.add_rows_in(
            sorted_left
                .num_rows()
                .saturating_add(sorted_right.num_rows()) as u64,
        );
        metrics.add_batches_in(
            sorted_left
                .num_batches()
                .saturating_add(sorted_right.num_batches()) as u64,
        );
        let batches = if sorted_left.num_rows() == 0 {
            crate::spill_buffer::BatchStream::default()
        } else {
            crate::operators::ie_join::execute_ie_join(
                crate::operators::ie_join::IeJoinExecSpec {
                    plan: ie_plan,
                    sorted_left,
                    sorted_right,
                    left_schema,
                    right_schema,
                    output_schema,
                    output_projection: output_projection.clone(),
                    join_type: *join_type,
                    batch_size: ctx.config.batch_size,
                    drivers: ctx.config.num_drivers,
                    pool: ctx.memory_pool.clone(),
                    spill: ctx.spill_runtime.clone(),
                    metrics: Arc::clone(&metrics),
                },
                &|| ctx.check_cancelled(),
            )?
        };
        (batches, lp)
    };
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(crate::pool::monotonic_ns(host.as_deref()).saturating_sub(start_ns));
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::HashJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("IEJoinExec ({join_type})"),
        children_profiles: vec![lp, rp],
    })
}

/// Estimates the input byte footprint of a join's build subtree from base catalog statistics.
fn estimate_subtree_bytes(
    plan: &PhysicalPlan,
    catalog: &std::collections::HashMap<String, Arc<dyn TableSource>>,
) -> Option<u64> {
    let mut total = 0u64;
    let mut any = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node
            && let Some(src) = catalog.get(&spec.table_name)
            && let Some(bytes) = src.estimated_size_bytes()
        {
            total = total.saturating_add(bytes);
            any = true;
        }
    });
    any.then_some(total)
}

/// Gates streaming single-stream `SortMergeJoinExec` to net-win scenarios:
/// 1. Single-driver execution (`num_drivers <= 1`);
/// 2. A downstream consumer (`Sort` bypass, `OrderedAgg`, `OrderedLimit`, outer `SortMergeJoin`)
///    consumes the join's preserved output order to eliminate a sort or hash table;
/// 3. Tight `MemoryPool` where building a full hash table risks spilling (estimated build-table
///    footprint `> avail / 2`, or pool headroom `< 8 MiB` per driver).
///
/// Under multi-driver wide-memory execution with no downstream order consumer, keep parallel
/// `HashJoin` to preserve multi-core throughput.
fn should_use_merge_join(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    order: &MergeJoinOrder,
    has_limit: bool,
) -> bool {
    if ctx.config.num_drivers <= 1 {
        return true;
    }
    if ctx.require_merge_join_order
        || (has_limit && !plan.merge_join_output_orderings(order).is_empty())
    {
        return true;
    }
    if let Some(pool) = ctx.memory_pool.as_ref().filter(|pool| pool.is_bounded()) {
        let avail = pool.available_bytes();
        let tight_per_driver = avail < ctx.config.num_drivers.saturating_mul(8 << 20);
        let build_risks_spill = if let PhysicalPlan::HashJoin {
            build_side,
            left,
            right,
            ..
        } = plan
        {
            let build_plan = match build_side {
                crate::planner::BuildSide::Left(_) => left.as_ref(),
                crate::planner::BuildSide::Right => right.as_ref(),
            };
            estimate_subtree_bytes(build_plan, ctx.catalog).is_some_and(|bytes| {
                usize::try_from(bytes.saturating_mul(2)).unwrap_or(usize::MAX) > avail / 2
            })
        } else {
            false
        };
        if tight_per_driver || build_risks_spill {
            return true;
        }
    }
    false
}

fn build_merge_join_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    order: MergeJoinOrder,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        filter,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!("SortMergeJoin source requires HashJoin")
    };
    let MergeJoinOrder {
        left_keys,
        right_keys,
        key_orders,
        ..
    } = order;
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    let (left_stream, lp, right_stream, rp) = if matches!(
        join_type,
        goose_ir::JoinType::Right | goose_ir::JoinType::RightSemi
    ) {
        let (mut right_stream, rp) =
            crate::engine::execute_node_stream(right, &ordered_ctx.child(1), &mut None)?;
        if crate::engine::pipeline::decompose::should_short_circuit_empty_join_side(
            *join_type,
            crate::planner::guards::JoinEmptySide::Right,
            left,
            &mut right_stream,
            ctx,
        )? {
            let metrics = OperatorMetrics::new_join();
            ctx.register_operator(&metrics);
            return Ok(PipelineSource::Materialized {
                batches: crate::spill_buffer::BatchStream::default(),
                schema: schema.clone(),
                metrics,
                profile_kind: crate::ProfileOperatorKind::SortMergeJoin,
                rf_meta: Default::default(),
                preserved_metrics: None,
                name: format!("SortMergeJoinExec ({join_type})"),
                children_profiles: vec![rp],
            });
        }
        let (left_stream, lp) =
            crate::engine::execute_node_stream(left, &ordered_ctx.child(0), &mut None)?;
        (left_stream, lp, right_stream, rp)
    } else {
        let (mut left_stream, lp) =
            crate::engine::execute_node_stream(left, &ordered_ctx.child(0), &mut None)?;
        if crate::engine::pipeline::decompose::should_short_circuit_empty_join_side(
            *join_type,
            crate::planner::guards::JoinEmptySide::Left,
            right,
            &mut left_stream,
            ctx,
        )? {
            let metrics = OperatorMetrics::new_join();
            ctx.register_operator(&metrics);
            return Ok(PipelineSource::Materialized {
                batches: crate::spill_buffer::BatchStream::default(),
                schema: schema.clone(),
                metrics,
                profile_kind: crate::ProfileOperatorKind::SortMergeJoin,
                rf_meta: Default::default(),
                preserved_metrics: None,
                name: format!("SortMergeJoinExec ({join_type})"),
                children_profiles: vec![lp],
            });
        }
        let (right_stream, rp) =
            crate::engine::execute_node_stream(right, &ordered_ctx.child(1), &mut None)?;
        (left_stream, lp, right_stream, rp)
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_operator(&metrics);
    let batches = crate::operators::merge_join::execute_merge_join(
        crate::operators::merge_join::MergeJoinSpec {
            left: left_stream,
            right: right_stream,
            left_keys,
            right_keys,
            key_orders,
            residual: filter.clone(),
            left_schema: Arc::new(left.schema()),
            right_schema: Arc::new(right.schema()),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            batch_size: ctx.config.batch_size,
            pool: ctx.memory_pool.clone(),
            spill: ctx.spill_runtime.clone(),
            metrics: Arc::clone(&metrics),
        },
    );
    // The batch driver polls this single-consumer stream only while its steps need rows.
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::SortMergeJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("SortMergeJoinExec ({join_type})"),
        children_profiles: vec![lp, rp],
    })
}
