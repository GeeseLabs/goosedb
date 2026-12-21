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

//! Detects `HashJoin` over two `HashAgg(Single)` / `Distinct` subplans whose group keys
//! match the equijoin keys 1-to-1 with identical types, and runs both sides through
//! co-partitioned radix aggregation so each partition probes directly against the already-built
//! right `AggHashTable` without materializing intermediate batches or rebuilding a join table.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;

use super::PipelineSinkKind;
use super::decompose::decompose_pipeline;
use super::stage::run_decomposed_pipeline;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::engine::ExecutionContext;
use crate::engine::grouping::aggregate_spill_coordinator;
use crate::engine::grouping::configure_parallel_groups;
use crate::engine::grouping::finalize_standard_grouping_states;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::copartition_join::CoPartitionedJoinSpec;
use crate::operators::copartition_join::CoPartitionedJoinTables;
use crate::operators::copartition_join::prepare_copartitioned_join;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::hash_join::spill::GraceSource;
use crate::planner::PhysicalPlan;
use crate::planner::filter_lineage;

fn bare_column_index(expr: &Expr, schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => schema.resolve_column(*id, qualifier.as_deref(), name),
        _ => None,
    }
}

struct UnwrappedAggSide<'plan> {
    agg_plan: &'plan PhysicalPlan,
    input: &'plan PhysicalPlan,
    group_exprs: Vec<Expr>,
    aggr_exprs: &'plan [Expr],
    input_schema: Schema,
    agg_schema: Schema,
    positional_groups: bool,
    kind: Kind,
    operator: String,
    /// Maps each column index in the top-most unwrapped plan's schema to the column index
    /// in `agg_schema` (`0..group_exprs.len()` are group keys, `group_exprs.len()..` are aggs).
    col_map: Vec<usize>,
}

fn unwrap_agg_side<'plan>(mut plan: &'plan PhysicalPlan) -> Option<UnwrappedAggSide<'plan>> {
    let mut col_map: Vec<usize> = (0..plan.schema().len()).collect();
    loop {
        match plan {
            PhysicalPlan::Project { input, exprs, .. } => {
                let in_schema = input.schema();
                let mut step_map = Vec::with_capacity(exprs.len());
                for expr in exprs {
                    step_map.push(bare_column_index(expr, &in_schema)?);
                }
                col_map = col_map.into_iter().map(|i| step_map[i]).collect();
                plan = input;
            }
            PhysicalPlan::HashAgg {
                input,
                group_exprs,
                aggr_exprs,
                mode: HashAggMode::Single,
                default_groups,
                schema,
                ..
            } if default_groups.is_empty() && !group_exprs.is_empty() => {
                return Some(UnwrappedAggSide {
                    agg_plan: plan,
                    input,
                    group_exprs: group_exprs.clone(),
                    aggr_exprs,
                    input_schema: input.schema(),
                    agg_schema: schema.clone(),
                    positional_groups: false,
                    kind: Kind::HashAgg(AggProfile::Single),
                    operator: "HashAggExec (Single)".into(),
                    col_map,
                });
            }
            PhysicalPlan::Distinct {
                input,
                partial: false,
            } => {
                let schema = input.schema();
                if schema.fields.is_empty() {
                    return None;
                }
                let positional = schema.with_global_ids();
                let group_exprs = positional.fields.iter().map(goose_ir::col_ref).collect();
                return Some(UnwrappedAggSide {
                    agg_plan: plan,
                    input,
                    group_exprs,
                    aggr_exprs: &[],
                    input_schema: positional,
                    agg_schema: schema,
                    positional_groups: true,
                    kind: Kind::Distinct { partial: false },
                    operator: "DistinctExec".into(),
                    col_map,
                });
            }
            _ => return None,
        }
    }
}

fn supports_exact_copartitioned_key_type(dt: &DataType) -> bool {
    !matches!(
        dt,
        DataType::Float32 | DataType::Float64 | DataType::Variant | DataType::Null
    )
}

/// Reorders `side`'s `group_exprs` to follow `key_order`, returning the reordered expressions,
/// output schema, and an inverse mapping from original `agg_schema` slot to reordered slot.
fn reorder_agg_keys(
    side: &UnwrappedAggSide<'_>,
    key_order: &[usize],
) -> (Vec<Expr>, Schema, Vec<usize>) {
    let num_keys = side.group_exprs.len();
    let total_cols = side.agg_schema.len();
    let mut new_exprs = Vec::with_capacity(num_keys);
    let mut new_fields = Vec::with_capacity(total_cols);
    let mut inv_perm = vec![0usize; total_cols];
    for (new_pos, &orig_pos) in key_order.iter().enumerate() {
        new_exprs.push(side.group_exprs[orig_pos].clone());
        new_fields.push(side.agg_schema.field(orig_pos).clone());
        inv_perm[orig_pos] = new_pos;
    }
    for (orig_pos, slot) in inv_perm.iter_mut().enumerate().skip(num_keys) {
        new_fields.push(side.agg_schema.field(orig_pos).clone());
        *slot = orig_pos;
    }
    (new_exprs, Schema::new(new_fields), inv_perm)
}

pub struct CoPartitionedJoinSource {
    pub(super) tables: CoPartitionedJoinTables,
    pub(super) left_operator: String,
    pub(super) right_operator: String,
}

impl CoPartitionedJoinSource {
    pub(super) fn finalize_profile(&self, profile: &mut ExecutionProfileNode) {
        profile.metrics = self.tables.join_metrics().snapshot();
        if let Some(left_child) = profile.children.get_mut(0) {
            let left_exec = self.tables.left_exec();
            let mut label = self.left_operator.clone();
            if let Some(note) = left_exec.radix_finalize_note() {
                label.push_str(&format!(" [{note}]"));
            }
            left_child.operator = label;
            left_child.metrics = left_exec.metrics.snapshot();
        }
        if let Some(right_child) = profile.children.get_mut(1) {
            let right_exec = self.tables.right_exec();
            let mut label = self.right_operator.clone();
            if let Some(note) = right_exec.radix_finalize_note() {
                label.push_str(&format!(" [{note}]"));
            }
            right_child.operator = label;
            right_child.metrics = right_exec.metrics.snapshot();
        }
    }
}

fn is_identity_perm(order: &[usize]) -> bool {
    order.iter().enumerate().all(|(i, &p)| i == p)
}

pub(super) struct PreparedCoPartitionedPlan<'plan> {
    node: &'plan PhysicalPlan,
    join_type: JoinType,
    null_equals_null: Vec<bool>,
    schema: &'plan Schema,
    left_side: UnwrappedAggSide<'plan>,
    right_side: UnwrappedAggSide<'plan>,
    left_agg_schema: Schema,
    right_agg_schema: Schema,
    left_out_cols: Vec<usize>,
    right_out_cols: Vec<usize>,
    left_exec: HashAggExec,
    right_exec: HashAggExec,
    left_metrics: Arc<OperatorMetrics>,
    right_metrics: Arc<OperatorMetrics>,
    shared_parts: usize,
}

/// Validates and prepares a `HashJoin` over two pure group-deduplicating `HashAgg(Single)` /
/// `Distinct` inputs whose group keys match the join keys 1-to-1 with identical non-float types.
///
/// Returns `Ok(None)` whenever any structural, key-ordering, null-semantics, or radix-aggregate
/// precondition is not met, so the caller continues standard pipeline decomposition without
/// re-entering this node.
pub(super) fn prepare_copartitioned_agg_join<'plan>(
    node: &'plan PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<PreparedCoPartitionedPlan<'plan>>, ExecError> {
    if ctx.memory_pool.as_ref().is_some_and(|p| {
        p.is_bounded() && p.limit_bytes() < ctx.config.num_drivers.saturating_mul(16 << 20)
    }) {
        return Ok(None);
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        filter,
        null_equals_null,
        output_projection,
        schema,
        ..
    } = node
    else {
        return Ok(None);
    };
    if filter.is_some()
        || on.is_empty()
        || join_type.appends_subquery_value()
        || *join_type == JoinType::Cross
    {
        return Ok(None);
    }
    if matches!(
        join_type,
        JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
    ) && filter_lineage::grouped_columns(left, ctx.catalog).is_some()
    {
        return Ok(None);
    }
    let Some(left_side) = unwrap_agg_side(left) else {
        return Ok(None);
    };
    let Some(right_side) = unwrap_agg_side(right) else {
        return Ok(None);
    };
    // Admit pure group deduplication only so skipped empty opposite partitions or unprojected
    // aggregate columns can never hide aggregate finalization errors (such as SUM overflow).
    if !left_side.aggr_exprs.is_empty() || !right_side.aggr_exprs.is_empty() {
        return Ok(None);
    }
    let num_keys = on.len();
    if left_side.group_exprs.len() != num_keys || right_side.group_exprs.len() != num_keys {
        return Ok(None);
    }
    if !null_equals_null.is_empty() && null_equals_null.len() != num_keys {
        return Ok(None);
    }
    let normalized_null_equals_null = if null_equals_null.is_empty() {
        vec![false; num_keys]
    } else {
        null_equals_null.clone()
    };

    let left_schema = left.schema();
    let right_schema = right.schema();
    let mut seen_l = vec![false; num_keys];
    let mut seen_r = vec![false; num_keys];
    let mut l_key_order = Vec::with_capacity(num_keys);
    let mut r_key_order = Vec::with_capacity(num_keys);
    for (l_expr, r_expr) in on {
        let Some(l_col) = bare_column_index(l_expr, &left_schema) else {
            return Ok(None);
        };
        let Some(r_col) = bare_column_index(r_expr, &right_schema) else {
            return Ok(None);
        };
        let l_agg = left_side.col_map[l_col];
        let r_agg = right_side.col_map[r_col];
        if l_agg >= num_keys || r_agg >= num_keys || seen_l[l_agg] || seen_r[r_agg] {
            return Ok(None);
        }
        seen_l[l_agg] = true;
        seen_r[r_agg] = true;
        let lt = &left_side.agg_schema.field(l_agg).data_type;
        let rt = &right_side.agg_schema.field(r_agg).data_type;
        if lt != rt || !supports_exact_copartitioned_key_type(lt) {
            return Ok(None);
        }
        l_key_order.push(l_agg);
        r_key_order.push(r_agg);
    }

    // `Distinct` reads group columns positionally (`0..num_keys`) from its input batch, so
    // non-identity key permutations would bind the wrong input columns.
    if (left_side.positional_groups && !is_identity_perm(&l_key_order))
        || (right_side.positional_groups && !is_identity_perm(&r_key_order))
    {
        return Ok(None);
    }

    let (left_group_exprs, left_agg_schema, left_inv_perm) =
        reorder_agg_keys(&left_side, &l_key_order);
    let (right_group_exprs, right_agg_schema, right_inv_perm) =
        reorder_agg_keys(&right_side, &r_key_order);

    let (left_out_cols, right_out_cols): (Vec<usize>, Vec<usize>) = match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            let l_proj: Vec<usize> = match output_projection {
                Some((l, _)) => l.clone(),
                None => (0..left_schema.len()).collect(),
            };
            let r_proj: Vec<usize> = match output_projection {
                Some((_, r)) => r.clone(),
                None => (0..right_schema.len()).collect(),
            };
            (
                l_proj
                    .into_iter()
                    .map(|i| left_inv_perm[left_side.col_map[i]])
                    .collect(),
                r_proj
                    .into_iter()
                    .map(|i| right_inv_perm[right_side.col_map[i]])
                    .collect(),
            )
        }
        JoinType::LeftSemi | JoinType::LeftAnti => {
            let l_proj: Vec<usize> = match output_projection {
                Some((l, _)) => l.clone(),
                None => (0..left_schema.len()).collect(),
            };
            (
                l_proj
                    .into_iter()
                    .map(|i| left_inv_perm[left_side.col_map[i]])
                    .collect(),
                Vec::new(),
            )
        }
        JoinType::RightSemi => {
            let r_proj: Vec<usize> = match output_projection {
                Some((_, r)) => r.clone(),
                None => (0..right_schema.len()).collect(),
            };
            (
                Vec::new(),
                r_proj
                    .into_iter()
                    .map(|i| right_inv_perm[right_side.col_map[i]])
                    .collect(),
            )
        }
        _ => return Ok(None),
    };
    if left_out_cols.len() + right_out_cols.len() != schema.len() {
        return Ok(None);
    }

    let left_metrics = OperatorMetrics::new_arc();
    let right_metrics = OperatorMetrics::new_arc();
    let mut left_exec_inner = HashAggExec::new(
        left_group_exprs,
        left_side.aggr_exprs,
        &left_side.input_schema,
        HashAggMode::Single,
        Arc::new(left_agg_schema.clone()),
        ctx.config.aggregate_partitions(),
        Arc::clone(&left_metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref())
    .with_fast_paths(&ctx.config.fast_paths);
    left_exec_inner.positional_groups = left_side.positional_groups;

    let mut right_exec_inner = HashAggExec::new(
        right_group_exprs,
        right_side.aggr_exprs,
        &right_side.input_schema,
        HashAggMode::Single,
        Arc::new(right_agg_schema.clone()),
        ctx.config.aggregate_partitions(),
        Arc::clone(&right_metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref())
    .with_fast_paths(&ctx.config.fast_paths);
    right_exec_inner.positional_groups = right_side.positional_groups;

    if !left_exec_inner.supports_copartitioned_radix()
        || !right_exec_inner.supports_copartitioned_radix()
    {
        return Ok(None);
    }

    configure_parallel_groups(&mut left_exec_inner, &left_side.input_schema, ctx);
    configure_parallel_groups(&mut right_exec_inner, &right_side.input_schema, ctx);

    let left_parts_cfg = left_exec_inner.radix_partitions_count();
    let right_parts_cfg = right_exec_inner.radix_partitions_count();
    let shared_parts = match (left_parts_cfg, right_parts_cfg) {
        (0, 0) => ctx.config.aggregate_partitions().max(2).next_power_of_two(),
        (a, 0) => a.max(2).next_power_of_two(),
        (0, b) => b.max(2).next_power_of_two(),
        (a, b) => a.min(b).max(2).next_power_of_two(),
    };
    left_exec_inner.set_shared_radix_partitions(shared_parts);
    right_exec_inner.set_shared_radix_partitions(shared_parts);

    Ok(Some(PreparedCoPartitionedPlan {
        node,
        join_type: *join_type,
        null_equals_null: normalized_null_equals_null,
        schema,
        left_side,
        right_side,
        left_agg_schema,
        right_agg_schema,
        left_out_cols,
        right_out_cols,
        left_exec: left_exec_inner,
        right_exec: right_exec_inner,
        left_metrics,
        right_metrics,
        shared_parts,
    }))
}

/// Runs both sides of a validated co-partitioned `HashAgg`-to-`HashJoin` into aligned radix
/// partition states and returns a streaming `PipelineSource::CoPartitionedAggJoin` (or
/// `PipelineSource::Grace` fallback if either side spilled or bounded memory headroom is tight).
pub(super) fn build_copartitioned_agg_join<'plan>(
    prepared: PreparedCoPartitionedPlan<'plan>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    let PreparedCoPartitionedPlan {
        node,
        join_type,
        null_equals_null,
        schema,
        left_side,
        right_side,
        left_agg_schema,
        right_agg_schema,
        left_out_cols,
        right_out_cols,
        left_exec: left_exec_inner,
        right_exec: right_exec_inner,
        left_metrics,
        right_metrics,
        shared_parts,
    } = prepared;
    let num_keys = left_side.group_exprs.len();

    ctx.register_flow_plan(left_side.agg_plan, &left_metrics);
    ctx.register_flow_plan(right_side.agg_plan, &right_metrics);
    let join_metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(node, &join_metrics);

    let left_exec = Arc::new(left_exec_inner);
    let right_exec = Arc::new(right_exec_inner);

    let right_spill = aggregate_spill_coordinator(&right_exec, ctx);
    let (right_source, right_steps) = decompose_pipeline(right_side.input, ctx, vec![])?;
    let right_pipe = run_decomposed_pipeline(
        right_source,
        right_steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&right_exec), right_spill.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(right_parts) = right_pipe.sink_result else {
        unreachable!()
    };

    let left_spill = aggregate_spill_coordinator(&left_exec, ctx);
    let (left_source, left_steps) = decompose_pipeline(left_side.input, ctx, vec![])?;
    let left_pipe = run_decomposed_pipeline(
        left_source,
        left_steps,
        false,
        PipelineSinkKind::HashAgg(Arc::clone(&left_exec), left_spill.clone()),
        ctx,
    )?;
    let GlobalSinkResult::AggStates(left_parts) = left_pipe.sink_result else {
        unreachable!()
    };

    let right_spilled = right_spill.as_ref().is_some_and(|c| c.has_spilled());
    let left_spilled = left_spill.as_ref().is_some_and(|c| c.has_spilled());
    let tight_pool = ctx.spill_runtime.is_some()
        && ctx.memory_pool.as_ref().is_some_and(|pool| {
            if !pool.is_bounded() {
                return false;
            }
            let private_held: usize = right_parts
                .iter()
                .chain(left_parts.iter())
                .map(|(st, _)| st.memory_breakdown().0)
                .fold(0usize, usize::saturating_add);
            let fanout_overhead = right_parts
                .len()
                .saturating_add(left_parts.len())
                .saturating_mul(shared_parts)
                .saturating_mul(2048);
            // Leave headroom for 2x local-table splitting, per-partition fanout metadata,
            // and concurrent partition finalization tables so co-partitioned execution does
            // not hit MemoryLimitExceeded after consuming the raw driver states.
            let needed = private_held
                .saturating_mul(3)
                .saturating_add(fanout_overhead);
            private_held > 0 && pool.available_bytes() < needed
        });
    if right_spilled || left_spilled || tight_pool {
        let right_stream = finalize_standard_grouping_states(
            &right_exec,
            right_spill.as_ref(),
            right_parts,
            None,
            None,
            false,
            ctx,
        )?;
        let left_stream = finalize_standard_grouping_states(
            &left_exec,
            left_spill.as_ref(),
            left_parts,
            None,
            None,
            false,
            ctx,
        )?;
        let spill_rt = Arc::clone(
            ctx.spill_runtime
                .as_ref()
                .expect("spilled HashAgg requires SpillRuntime"),
        );
        let probe_keys: Vec<Expr> = (0..num_keys)
            .map(|k| goose_ir::col_ref(left_agg_schema.field(k)))
            .collect();
        let build_keys: Vec<Expr> = (0..num_keys)
            .map(|k| goose_ir::col_ref(right_agg_schema.field(k)))
            .collect();
        let build_writers = Arc::new(
            GracePartitionWriters::new(
                "copart_spill_build",
                build_keys.clone(),
                Arc::clone(&spill_rt),
                Arc::clone(&join_metrics),
                0,
                16,
            )
            .with_memory_pool(ctx.memory_pool.clone()),
        );
        let right_iter = right_stream;
        while let Some((batch, _)) =
            right_iter
                .next_charged_batch_checking(None, "CoPartSpillBuild", &|| ctx.check_cancelled())?
        {
            build_writers.write_batch_checking(batch, &|| ctx.check_cancelled())?;
        }
        let build_readers = Arc::try_unwrap(build_writers)
            .map_err(|_| ExecError::internal("Grace build writers still referenced"))?
            .finish()?;

        let probe_writers = Arc::new(
            GracePartitionWriters::new(
                "copart_spill_probe",
                probe_keys.clone(),
                Arc::clone(&spill_rt),
                Arc::clone(&join_metrics),
                0,
                build_readers.len(),
            )
            .with_memory_pool(ctx.memory_pool.clone()),
        );
        let left_iter = left_stream;
        while let Some((batch, _)) =
            left_iter
                .next_charged_batch_checking(None, "CoPartSpillProbe", &|| ctx.check_cancelled())?
        {
            probe_writers.write_batch_checking(batch, &|| ctx.check_cancelled())?;
        }
        let probe_readers = Arc::try_unwrap(probe_writers)
            .map_err(|_| ExecError::internal("Grace probe writers still referenced"))?
            .finish()?;

        let grace_proj = match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                Some((left_out_cols, right_out_cols))
            }
            JoinType::LeftSemi | JoinType::LeftAnti => Some((left_out_cols, Vec::new())),
            JoinType::RightSemi => Some((Vec::new(), right_out_cols)),
            _ => None,
        };
        let mut left_label = left_side.operator;
        if let Some(note) = left_exec.radix_finalize_note() {
            left_label.push_str(&format!(" [{note}]"));
        }
        let mut right_label = right_side.operator;
        if let Some(note) = right_exec.radix_finalize_note() {
            right_label.push_str(&format!(" [{note}]"));
        }
        let source = GraceSource {
            partitions: build_readers
                .into_iter()
                .zip(probe_readers)
                .filter(|(b, p)| b.is_some() || p.is_some())
                .collect(),
            join_type,
            probe_schema: Arc::new(left_agg_schema),
            build_schema: Arc::new(right_agg_schema),
            output_schema: Arc::new(schema.clone()),
            probe_keys: probe_keys.into(),
            build_keys: build_keys.into(),
            null_equals_null,
            residual_filter: None,
            output_projection: grace_proj,
            subquery_facts: None,
            metrics: Arc::clone(&join_metrics),
            spill_runtime: spill_rt,
        };
        return Ok(PipelineSource::Grace {
            source: Box::new(source),
            profile: Box::new(ExecutionProfileNode {
                metrics: Default::default(),
                kind: Kind::HashJoin,
                rf_meta: RfMeta {
                    join_id: join_metrics.join_id,
                    ..Default::default()
                },
                operator: format!("HashJoinExec ({join_type}, grace-spill)"),
                children: vec![
                    ExecutionProfileNode {
                        kind: left_side.kind,
                        rf_meta: Default::default(),
                        operator: left_label,
                        metrics: left_metrics.snapshot(),
                        children: vec![left_pipe.profile],
                    },
                    ExecutionProfileNode {
                        kind: right_side.kind,
                        rf_meta: Default::default(),
                        operator: right_label,
                        metrics: right_metrics.snapshot(),
                        children: vec![right_pipe.profile],
                    },
                ],
            }),
        });
    }

    let spec = CoPartitionedJoinSpec {
        join_type,
        null_equals_null,
        output_schema: Arc::new(schema.clone()),
        left_out_cols,
        right_out_cols,
        left_exec,
        right_exec,
        join_metrics: Arc::clone(&join_metrics),
    };
    let tables = prepare_copartitioned_join(
        spec,
        left_parts,
        right_parts,
        shared_parts,
        ctx.config.num_drivers,
        ctx.memory_pool.as_ref(),
    )?;

    let left_profile = ExecutionProfileNode {
        kind: left_side.kind,
        rf_meta: Default::default(),
        operator: left_side.operator.clone(),
        metrics: left_metrics.snapshot(),
        children: vec![left_pipe.profile],
    };
    let right_profile = ExecutionProfileNode {
        kind: right_side.kind,
        rf_meta: Default::default(),
        operator: right_side.operator.clone(),
        metrics: right_metrics.snapshot(),
        children: vec![right_pipe.profile],
    };
    let profile = ExecutionProfileNode {
        kind: Kind::HashJoin,
        rf_meta: RfMeta {
            join_id: join_metrics.join_id,
            ..Default::default()
        },
        operator: format!("HashJoinExec ({join_type}, co-partitioned)"),
        metrics: Default::default(),
        children: vec![left_profile, right_profile],
    };

    Ok(PipelineSource::CoPartitionedAggJoin {
        source: Box::new(CoPartitionedJoinSource {
            tables,
            left_operator: left_side.operator,
            right_operator: right_side.operator,
        }),
        profile: Box::new(profile),
    })
}
