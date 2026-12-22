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

//! Strategy selection for one grouping request.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_ir::SortExpr;

use super::GroupingOutput;
use super::GroupingRequest;
use super::bare_column_index;
use super::deferred_keys::rank_before_recovery;
use super::deferred_keys::reconstruct_deferred_fd_batches;
use super::deferred_keys::try_defer_unique_join_group_keys;
use super::semi_filter::try_insert_group_semi_filter;
use super::standard::certified_multi_int_group_bounds;
use super::standard::certified_single_int_group_domain;
use super::standard::configure_parallel_groups_with_domain;
use super::standard::execute_raw_spill_grouping;
use super::standard::execute_standard_grouping;
use super::unique_bypass::FinalAggUniqueBypass;
use super::unique_bypass::build_speculative_pruned_unique_input;
use super::unique_bypass::check_unique_final_agg_pipeline;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::UnionSemiFilterSpec;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::SpillableBatchBuffer;

/// Trace a direct ORDER BY back through pure projections. No other expressions or
/// pipeline steps may bypass evaluation for rows removed from the prefix.
fn order_slots(steps: &[StreamStep], original: &Schema, order: &[SortExpr]) -> Option<Vec<usize>> {
    let mut source = original;
    let mut slots: Vec<_> = (0..original.len()).collect();
    for step in steps {
        let StreamStep::Project { op, .. } = step else {
            return None;
        };
        slots = op
            .exprs
            .iter()
            .map(|e| slots.get(bare_column_index(e, source)?).copied())
            .collect::<Option<_>>()?;
        source = &op.output_schema;
    }
    order
        .iter()
        .map(|s| slots.get(bare_column_index(&s.expr, source)?).copied())
        .collect()
}

fn into_owned_pipeline_source<'plan>(source: PipelineSource<'_>) -> Option<PipelineSource<'plan>> {
    match source {
        PipelineSource::Union(..) => None,
        PipelineSource::Grace { source, profile } => {
            Some(PipelineSource::Grace { source, profile })
        }
        PipelineSource::CoPartitionedAggJoin { source, profile } => {
            Some(PipelineSource::CoPartitionedAggJoin { source, profile })
        }
        PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            infallible_filters,
            metrics,
            name,
            topn,
        } => Some(PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            infallible_filters,
            metrics,
            name,
            topn,
        }),
        PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        } => Some(PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        }),
        PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        } => Some(PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        }),
    }
}

pub(in crate::engine) fn execute_grouping_filtered<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    execute_grouping_filtered_inner(
        req,
        ctx,
        filters,
        output_steps,
        rank,
        semi_filter,
        None,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Coordinates optional dictionary retention and streaming partial bypass on the single decomposed grouping pipeline"
)]
pub(super) fn execute_grouping_filtered_inner<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
    keep_dictionaries: Option<&mut Vec<super::dictionary::GroupDictionary>>,
    shuffle_stream: Option<&crate::distributed::shuffle::StreamingShuffle<'_>>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    let agg_kind = Kind::HashAgg(match req.mode {
        HashAggMode::Partial
        | HashAggMode::RollupPartial(_)
        | HashAggMode::RollupPrunedPartial(_) => AggProfile::Partial,
        HashAggMode::Final => AggProfile::Final,
        HashAggMode::Rollup | HashAggMode::Single => AggProfile::Single,
    });
    let metrics = OperatorMetrics::new_arc();
    if let Some(plan) = req.plan {
        ctx.register_flow_plan(plan, &metrics);
    }
    let _flow_op = crate::flow::enter_op(&metrics);

    // Streaming O(1)-memory OrderedAgg when upstream already delivers rows ordered on GROUP BY
    // keys (or any permutation prefix): zero hash table, zero spill. Outlined (`#[inline(never)]`)
    // so its locals never bloat recursive debug stack frames when OrderedAgg is not taken.
    if filters.is_empty()
        && req.default_groups.is_empty()
        && req.positional_input.is_none()
        && keep_dictionaries.is_none()
        && shuffle_stream.is_none()
        && matches!(
            req.mode,
            HashAggMode::Single | HashAggMode::Partial | HashAggMode::Final
        )
        && req.input.ordered_for_group_by(&req.group_exprs)
    {
        return execute_ordered_agg_branch(req, agg_kind, metrics, ctx);
    }

    let final_unique_eligible = req.mode == HashAggMode::Final
        && req.positional_input.is_none()
        && req.default_groups.is_empty();
    let probe_exec = if final_unique_eligible {
        let raw_input_schema = req.input.schema();
        let exec = HashAggExec::new(
            req.group_exprs.clone(),
            req.aggr_exprs,
            &raw_input_schema,
            req.mode.clone(),
            Arc::new(req.schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(&metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref())
        .with_fast_paths(&ctx.config.fast_paths);
        if exec.can_finalize_unique_partial(&raw_input_schema) {
            if let Some((pruned_input, saved_cols)) = build_speculative_pruned_unique_input(
                &req,
                &raw_input_schema,
                exec.group_exprs.len(),
                &filters,
                ctx,
            ) {
                let (pruned_source, mut pruned_steps) =
                    decompose_pipeline(&pruned_input, ctx, filters.clone())?;
                match check_unique_final_agg_pipeline(
                    &pruned_input,
                    &pruned_source,
                    &pruned_steps,
                    exec.group_exprs.len(),
                    ctx,
                )? {
                    FinalAggUniqueBypass::Direct
                        if ctx.config.fast_paths.select(FastPath::AggUniqueFinal) =>
                    {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} (unique-passthrough, pruned_cols={saved_cols})",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::BuildColProved { cols, check_ms }
                        if ctx.config.fast_paths.select(FastPath::AggUniqueFinal) =>
                    {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            let col_desc = cols
                                .iter()
                                .map(|(c, _)| c.as_str())
                                .collect::<Vec<_>>()
                                .join("+");
                            let build_rows = cols.first().map_or(0, |(_, n)| *n);
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}, pruned_cols={saved_cols}]",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::Direct
                    | FinalAggUniqueBypass::BuildColProved { .. }
                    | FinalAggUniqueBypass::BuildColFallback { .. }
                    | FinalAggUniqueBypass::NotEligible => {
                        // Fall through cleanly to the unpruned input so all original group
                        // keys remain intact for final aggregation (or an alternative key).
                    }
                }
            }
            Some(exec)
        } else {
            None
        }
    } else {
        None
    };

    let witness = ctx
        .config
        .fast_paths
        .try_attempt(FastPath::AggExtremaWitness, || {
            super::extrema::witness_source(&req, &filters, ctx)
        })?;
    let (source, mut steps) = match witness {
        Some(witness) => (witness, Vec::new()),
        None => decompose_pipeline(req.input, ctx, filters)?,
    };
    if let Some(semi) = semi_filter
        && ctx.config.fast_paths.enabled(FastPath::AggUnionSemiFilter)
    {
        let before = steps.len();
        try_insert_group_semi_filter(&source, &mut steps, &req, semi);
        if steps.len() > before {
            ctx.config.fast_paths.record(FastPath::AggUnionSemiFilter);
        }
    }
    let rank = rank.and_then(|(fetch, order)| {
        (req.mode == HashAggMode::Single
            && req.group_exprs.len() >= 2
            && !steps.is_empty()
            && fetch > 0)
            .then_some(())?;
        Some((fetch, order, order_slots(output_steps, req.schema, order)?))
    });
    let mut unique_bypass_fallback: Option<String> = None;
    if let Some(probe_exec) = probe_exec {
        match check_unique_final_agg_pipeline(
            req.input,
            &source,
            &steps,
            probe_exec.group_exprs.len(),
            ctx,
        )? {
            FinalAggUniqueBypass::Direct
                if ctx.config.fast_paths.select(FastPath::AggUniqueFinal) =>
            {
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!("{} (unique-passthrough)", req.operator),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColProved { cols, check_ms }
                if ctx.config.fast_paths.select(FastPath::AggUniqueFinal) =>
            {
                let col_desc = cols
                    .iter()
                    .map(|(c, _)| c.as_str())
                    .collect::<Vec<_>>()
                    .join("+");
                let build_rows = cols.first().map_or(0, |(_, n)| *n);
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!(
                        "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}]",
                        req.operator
                    ),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColFallback { reason, check_ms } => {
                unique_bypass_fallback = Some(format!(
                    "unique_bypass=fallback({reason}), check_ms={check_ms:.2}"
                ));
            }
            FinalAggUniqueBypass::Direct
            | FinalAggUniqueBypass::BuildColProved { .. }
            | FinalAggUniqueBypass::NotEligible => {}
        }
    }
    let mut dictionaries = Vec::new();
    let (eff_group_exprs, eff_input_schema, eff_agg_schema, deferred_fd) = if let Some(positional) =
        req.positional_input
    {
        (
            req.group_exprs,
            positional.clone(),
            req.schema.clone(),
            None,
        )
    } else {
        match ctx
            .config
            .fast_paths
            .attempt(FastPath::AggDeferredKeys, || {
                try_defer_unique_join_group_keys(
                    &mut steps,
                    &req,
                    rank.as_ref().map_or(&[], |(_, _, slots)| slots.as_slice()),
                    ctx.memory_pool
                        .as_ref()
                        .map_or(usize::MAX, |p| p.limit_bytes() / 3),
                )
            }) {
            Some((g, in_s, out_s, fd)) => (g, in_s, out_s, Some(fd)),
            None => {
                let mut input = req.input.schema();
                let mut output = req.schema.clone();
                let materialized_source_rows = match &source {
                    PipelineSource::Materialized { batches, .. } => Some(batches.num_rows()),
                    _ => None,
                };
                dictionaries = ctx
                    .config
                    .fast_paths
                    .attempt(FastPath::AggGroupDictionary, || {
                        Some(super::dictionary::prepare(
                            &mut steps,
                            materialized_source_rows,
                            &req,
                            ctx,
                        ))
                        .filter(|encoded| !encoded.is_empty())
                    })
                    .unwrap_or_default();
                let mut groups = req.group_exprs;
                for encoded in &dictionaries {
                    input.fields[encoded.input_slot].data_type = encoded.code_type.clone();
                    output.fields[encoded.group_slot].data_type = encoded.code_type.clone();
                    groups[encoded.group_slot] = goose_ir::col_ref(input.field(encoded.input_slot));
                }
                (groups, input, output, None)
            }
        }
    };
    // A global result belongs to the Single exchange's first worker. A UNION
    // stage can also run this branch on workers with no input for that exchange.
    let nonowner_global = eff_group_exprs.is_empty()
        && req.mode != HashAggMode::Partial
        && ctx.worker_shard.is_some_and(|(id, _)| id != 0);
    let mut agg_exec_inner = HashAggExec::new(
        eff_group_exprs,
        req.aggr_exprs,
        &eff_input_schema,
        req.mode,
        Arc::new(eff_agg_schema),
        ctx.config.aggregate_partitions(),
        Arc::clone(&metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref())
    .with_fast_paths(&ctx.config.fast_paths);
    agg_exec_inner.positional_groups = req.positional_input.is_some();
    let candidate = if deferred_fd.is_some()
        || !dictionaries.is_empty()
        || !req.default_groups.is_empty()
        || unique_bypass_fallback.is_some()
        || !ctx
            .config
            .fast_paths
            .enabled(FastPath::AggUniqueKeyPassthrough)
    {
        None
    } else if req.positional_input.is_none() {
        super::unique::Candidate::new(
            req.input,
            req.aggr_exprs,
            &agg_exec_inner,
            &eff_input_schema,
            ctx,
        )
        .filter(|_| {
            super::unique::can_collect(
                &source,
                &steps,
                &eff_input_schema,
                final_unique_eligible,
                ctx,
            )
        })
    } else {
        None
    };
    let mut source = source;
    if let Some(candidate) = candidate {
        let collected = run_decomposed_pipeline(
            source,
            std::mem::take(&mut steps),
            false,
            PipelineSinkKind::Collect,
            ctx,
        )?;
        let GlobalSinkResult::Batches(input) = collected.sink_result else {
            unreachable!()
        };
        let start = Instant::now();
        let proven = candidate.proven(&input, ctx)?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        source = PipelineSource::replay(input, eff_input_schema.clone(), collected.profile);
        if proven {
            ctx.config
                .fast_paths
                .record(FastPath::AggUniqueKeyPassthrough);
            steps.push(StreamStep::UniqueGroup {
                agg: Arc::new(agg_exec_inner),
                project: candidate.into_project(),
                kind: agg_kind,
                name: format!("{} (unique-passthrough)", req.operator),
            });
            return Ok(GroupingOutput::Pipeline(source, steps));
        }
    }
    if shuffle_stream.is_some()
        && deferred_fd.is_none()
        && req.default_groups.is_empty()
        && keep_dictionaries.is_none()
        && unique_bypass_fallback.is_none()
        && let Some(passthrough) =
            ctx.config
                .fast_paths
                .try_attempt(FastPath::AggPartialPassthrough, || {
                    super::partial::try_bypass_partial_for_shuffle(
                        &agg_exec_inner,
                        &mut dictionaries,
                        req.schema,
                        &source,
                        &steps,
                        ctx,
                    )
                })?
    {
        steps.push(passthrough);
        return Ok(GroupingOutput::Pipeline(source, steps));
    }
    let certified_max_groups = if dictionaries.is_empty() && deferred_fd.is_none() {
        certified_single_int_group_domain(
            &source,
            &steps,
            &eff_input_schema,
            &agg_exec_inner.group_exprs,
        )
    } else {
        None
    };
    let static_perfect_enabled = if dictionaries.is_empty()
        && deferred_fd.is_none()
        && agg_exec_inner.group_exprs.len() >= 2
        && !agg_exec_inner.needs_raw_spill()
        && matches!(
            agg_exec_inner.mode,
            HashAggMode::Single | HashAggMode::Partial | HashAggMode::Final
        ) {
        configure_perfect_hash_domain(&mut agg_exec_inner, &source, &steps, &eff_input_schema, ctx)
    } else {
        false
    };
    if !static_perfect_enabled {
        configure_parallel_groups_with_domain(
            &mut agg_exec_inner,
            &eff_input_schema,
            certified_max_groups,
            ctx,
        );
    }
    let use_raw_spill = agg_exec_inner.needs_raw_spill()
        && ctx.spill_runtime.is_some()
        && ctx.memory_pool.as_ref().is_some_and(|p| p.is_bounded());
    // Synthetic default groups, deferred join attributes and raw DISTINCT states
    // need further processing before an expression can see the final output schema.
    let final_filter = match output_steps.first() {
        Some(StreamStep::Filter { op, .. })
            if !use_raw_spill
                && deferred_fd.is_none()
                && dictionaries.is_empty()
                && req.default_groups.is_empty()
                && !agg_exec_inner.group_exprs.is_empty()
                && matches!(
                    agg_exec_inner.mode,
                    HashAggMode::Single | HashAggMode::Final
                )
                && op.can_filter_final_groups(req.schema)
                && ctx.config.fast_paths.select(FastPath::AggHavingFusion) =>
        {
            Some(op)
        }
        _ => None,
    };
    if steps.is_empty() && !agg_exec_inner.positional_groups {
        if let Some(filter) = final_filter {
            if agg_exec_inner.mode == HashAggMode::Single
                && let Some((out, node, filter_metrics)) =
                    ctx.config
                        .fast_paths
                        .try_attempt(FastPath::AggDisjointRanges, || {
                            super::ranges::try_execute(
                                &source,
                                &agg_exec_inner,
                                req.aggr_exprs,
                                Some(filter),
                                &req.operator,
                                ctx,
                            )
                        })?
            {
                let StreamStep::Filter { mut op, name } = output_steps.remove(0) else {
                    unreachable!()
                };
                op.metrics = filter_metrics.expect("filter metrics");
                let filter = StreamStep::Filter {
                    op,
                    name: format!("{name} [final groups]"),
                };
                return Ok(GroupingOutput::Complete(
                    out,
                    crate::engine::steps::step_profile_node(&filter, node),
                ));
            }
        } else if agg_exec_inner.mode == HashAggMode::Partial
            && ctx.worker_shard.is_some()
            && !use_raw_spill
            && req.default_groups.is_empty()
            && keep_dictionaries.is_none()
            && dictionaries.is_empty()
            && deferred_fd.is_none()
            && let Some((out, node, _)) =
                ctx.config
                    .fast_paths
                    .try_attempt(FastPath::AggDisjointRanges, || {
                        super::ranges::try_execute(
                            &source,
                            &agg_exec_inner,
                            req.aggr_exprs,
                            None,
                            &req.operator,
                            ctx,
                        )
                    })?
        {
            return Ok(GroupingOutput::Complete(out, node));
        }
    }

    let mut pushed_partial_passthru = false;
    if steps.is_empty()
        && !use_raw_spill
        && final_filter.is_none()
        && !agg_exec_inner.positional_groups
        && req.default_groups.is_empty()
        && deferred_fd.is_none()
        && dictionaries.is_empty()
        && !nonowner_global
        && ctx.config.fast_paths.enabled(FastPath::AggScanPushdown)
        && let Some((scan_aggs, partial_schema)) =
            compile_pushed_scan_aggregates(&agg_exec_inner, &eff_input_schema)
        && let PipelineSource::Table {
            morsels: goose_vector::ScanMorsels::Fixed(ref mut morsels),
            ref mut output_schema,
            ..
        } = source
        && !morsels.is_empty()
    {
        let upgraded: Option<Vec<_>> = morsels
            .iter()
            .map(|m| m.with_pushed_aggregates(&scan_aggs, Arc::clone(&partial_schema)))
            .collect();
        if let Some(new_morsels) = upgraded {
            ctx.config.fast_paths.record(FastPath::AggScanPushdown);
            *morsels = new_morsels;
            *output_schema = Arc::clone(&partial_schema);
            if agg_exec_inner.mode == HashAggMode::Single {
                agg_exec_inner = HashAggExec::new(
                    Vec::new(),
                    req.aggr_exprs,
                    &partial_schema,
                    HashAggMode::Final,
                    Arc::clone(&agg_exec_inner.output_schema),
                    ctx.config.aggregate_partitions(),
                    Arc::clone(&metrics),
                )?
                .with_memory_pool(ctx.memory_pool.as_ref())
                .with_fast_paths(&ctx.config.fast_paths);
            } else {
                pushed_partial_passthru = true;
            }
        }
    }

    if !pushed_partial_passthru
        && steps.is_empty()
        && !use_raw_spill
        && !agg_exec_inner.positional_groups
        && matches!(
            agg_exec_inner.mode,
            HashAggMode::Single | HashAggMode::Partial
        )
        && ctx
            .config
            .fast_paths
            .enabled(FastPath::AggNarrowDecimalScan)
        && try_enable_narrow_decimal_scan(&mut source, &agg_exec_inner, &eff_input_schema)
    {
        ctx.config.fast_paths.record(FastPath::AggNarrowDecimalScan);
    }

    let (source_profile, mut out_batches, agg_exec) = if pushed_partial_passthru {
        let collected =
            run_decomposed_pipeline(source, Vec::new(), false, PipelineSinkKind::Collect, ctx)?;
        let GlobalSinkResult::Batches(batches) = collected.sink_result else {
            unreachable!()
        };
        (collected.profile, batches, Arc::new(agg_exec_inner))
    } else if use_raw_spill {
        execute_raw_spill_grouping(
            agg_exec_inner,
            source,
            steps,
            &metrics,
            nonowner_global,
            ctx,
        )?
    } else {
        execute_standard_grouping(
            Arc::new(agg_exec_inner),
            source,
            steps,
            final_filter,
            None,
            nonowner_global,
            ctx,
        )?
    };
    if !dictionaries.is_empty() && keep_dictionaries.is_none() {
        out_batches = super::dictionary::decode_all(
            &mut dictionaries,
            out_batches,
            req.schema,
            ctx,
            &metrics,
        )?;
    }
    let mut prefix = None;
    if let Some(fd) = &deferred_fd {
        if let Some((fetch, order, slots)) = rank.filter(|(n, _, _)| {
            *n > 0
                && *n < out_batches.num_rows()
                && ctx
                    .memory_pool
                    .as_ref()
                    .is_none_or(|p| !p.is_bounded() || ctx.spill_runtime.is_some())
        }) && let Some(order) = fd.rank_order(&agg_exec.output_schema, order, &slots)
        {
            out_batches = rank_before_recovery(
                out_batches,
                agg_exec.output_schema.clone(),
                order,
                fetch,
                ctx,
            )?;
            prefix = Some(fetch);
        }
        out_batches = reconstruct_deferred_fd_batches(
            fd,
            req.schema,
            req.needed_output_cols,
            out_batches,
            ctx,
            &metrics,
        )?;
    }
    if !req.default_groups.is_empty() {
        let mut completed = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            metrics.clone(),
            "HashAggDefaultGroups",
        );
        agg_exec.append_missing_groups(
            out_batches,
            &mut completed,
            req.default_groups,
            req.default_key_positions,
            ctx.worker_shard,
            input_bucket_owner(req.input, ctx)?.map(|(m, assigned)| (*m, assigned.as_slice())),
        )?;
        out_batches = completed.finish()?;
    }
    let mut operator_label = match &deferred_fd {
        Some(_) if prefix.is_some() => format!(
            "{} [deferred group keys, ranked rows={}]",
            req.operator,
            out_batches.num_rows()
        ),
        Some(fd) => format!(
            "{} [deferred group keys={}]",
            req.operator,
            fd.group_slots.len() - fd.reduced_group_len
        ),
        None if !dictionaries.is_empty() => {
            let desc = dictionaries
                .iter()
                .map(|d| d.description.as_str())
                .collect::<Vec<_>>()
                .join("; ");
            format!("{} [{desc}]", req.operator)
        }
        None => req.operator,
    };
    if let Some(note) = unique_bypass_fallback {
        operator_label.push_str(&format!(" [{note}]"));
    }
    if agg_exec
        .used_perfect_hash
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        operator_label.push_str(" [perfect_hash]");
    }
    if let Some(note) = agg_exec.radix_finalize_note() {
        operator_label.push_str(&format!(" [{note}]"));
    }
    let node_prof = ExecutionProfileNode {
        kind: agg_kind,
        rf_meta: Default::default(),
        operator: operator_label,
        metrics: metrics.snapshot(),
        children: vec![source_profile],
    };
    let profile = if final_filter.is_some() {
        let mut profile =
            crate::engine::steps::step_profile_node(&output_steps.remove(0), node_prof);
        profile.operator.push_str(" [final groups]");
        profile
    } else {
        node_prof
    };
    if let Some(sink_dicts) = keep_dictionaries {
        *sink_dicts = dictionaries;
    }
    Ok(GroupingOutput::Complete(out_batches, profile))
}

/// Bucket ownership of the exchanges read by one aggregate input. Another input of
/// the same stage, such as a union branch, can read an exchange with other owners.
#[inline(never)]
fn execute_ordered_agg_branch<'plan>(
    req: GroupingRequest<'plan, '_>,
    agg_kind: crate::ProfileOperatorKind,
    metrics: Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    let (input_stream, child_prof) =
        crate::engine::execute_node_stream(req.input, &ordered_ctx, &mut None)?;
    let input_schema = req.input.schema();
    let exec = HashAggExec::new(
        req.group_exprs.clone(),
        req.aggr_exprs,
        &input_schema,
        req.mode.clone(),
        Arc::new(req.schema.clone()),
        1,
        Arc::clone(&metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref())
    .with_fast_paths(&ctx.config.fast_paths);
    let out = crate::operators::ordered_agg::execute_ordered_agg(
        &exec,
        input_stream,
        ctx.config.batch_size,
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(&metrics),
        &|| ctx.check_cancelled(),
    )?;
    metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns),
    );
    let node = ExecutionProfileNode {
        kind: agg_kind,
        rf_meta: Default::default(),
        operator: format!("OrderedAggExec ({:?})", req.mode),
        metrics: metrics.snapshot(),
        children: vec![child_prof],
    };
    Ok(GroupingOutput::Complete(out, node))
}

#[inline(never)]
fn configure_perfect_hash_domain(
    agg_exec: &mut HashAggExec,
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    eff_input_schema: &Schema,
    ctx: &ExecutionContext<'_>,
) -> bool {
    let multi_bounds =
        certified_multi_int_group_bounds(source, steps, eff_input_schema, &agg_exec.group_exprs);
    let memory_limit = ctx
        .memory_pool
        .as_ref()
        .map(|pool| pool.limit_bytes())
        .or(ctx.config.memory_limit_bytes);
    let static_perfect =
        crate::operators::hash_agg::perfect::PerfectDomainSpec::from_static_bounds(
            &agg_exec.key_types,
            &multi_bounds,
        )
        .filter(|spec| {
            let per_driver = spec.domain_size.saturating_mul(size_of::<u32>());
            let total = per_driver.saturating_mul(ctx.config.num_drivers.max(1));
            memory_limit
                .filter(|&l| l < usize::MAX)
                .is_none_or(|limit| total <= limit / 4)
        });
    let enabled = static_perfect.is_some();
    let allow_dynamic_dict = agg_exec.mode != HashAggMode::Final
        && !agg_exec.positional_groups
        && !agg_exec.has_grouped_fused_decimal_fast_path();
    agg_exec.set_perfect_domain(static_perfect, Some(multi_bounds), allow_dynamic_dict);
    enabled
}

fn input_bucket_owner<'c>(
    input: &PhysicalPlan,
    ctx: &'c ExecutionContext<'_>,
) -> exn::Result<Option<&'c (usize, Vec<u16>)>, ExecError> {
    let mut owner = None;
    let mut ambiguous = false;
    input.visit(&mut |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node
            && let Some(found) = ctx.virtual_bucket_assignments.get(exchange_id)
        {
            ambiguous |= owner.replace(found).is_some_and(|prior| prior != found);
        }
    });
    if ambiguous {
        exn::bail!(ExecError::internal(
            "Aggregate default groups read exchanges with different bucket owners"
        ));
    }
    Ok(owner)
}

fn try_enable_narrow_decimal_scan(
    source: &mut PipelineSource<'_>,
    agg_exec: &HashAggExec,
    input_schema: &Schema,
) -> bool {
    let PipelineSource::Table {
        morsels: goose_vector::ScanMorsels::Fixed(morsels),
        ..
    } = source
    else {
        return false;
    };
    if morsels.is_empty() {
        return false;
    }
    let mut group_keys = std::collections::HashSet::new();
    for g in &agg_exec.group_exprs {
        g.referenced_ids_in(input_schema, &mut group_keys);
    }
    let mut group_slots = vec![false; input_schema.len()];
    for key in group_keys {
        if let Some(slot) = input_schema.index_of_id(key) {
            group_slots[slot] = true;
        }
    }
    let narrow_slots: Vec<usize> = (0..input_schema.len())
        .filter(|&slot| {
            !group_slots[slot]
                && matches!(
                    input_schema.field(slot).data_type,
                    goose_ir::DataType::Decimal(1..=18, _)
                )
        })
        .collect();
    if narrow_slots.is_empty() {
        return false;
    }
    let mut upgraded_any = false;
    for morsel in morsels.iter_mut() {
        if let Some(upgraded) = morsel.with_narrow_decimal_outputs(&narrow_slots) {
            *morsel = upgraded;
            upgraded_any = true;
        }
    }
    upgraded_any
}

fn compile_pushed_scan_aggregates(
    agg_exec: &HashAggExec,
    input_schema: &Schema,
) -> Option<(Vec<goose_vector::ScanAggSpec>, Arc<Schema>)> {
    use goose_ir::AggFunc;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_vector::ScanAggAdjOp;
    use goose_vector::ScanAggOp;
    use goose_vector::ScanAggSpec;
    use goose_vector::ScanAggStateKind;

    if !agg_exec.group_exprs.is_empty()
        || agg_exec.agg_specs.is_empty()
        || !matches!(agg_exec.mode, HashAggMode::Single | HashAggMode::Partial)
    {
        return None;
    }

    let parse_adj = |expr: &Expr| -> Option<(usize, i8, ScanAggAdjOp, i64)> {
        let Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type: DataType::Decimal(ip @ 1..=19, is),
        } = expr
        else {
            return None;
        };
        if !(0..=(*ip as i8)).contains(is) {
            return None;
        }
        let (slot, lit, adj_op) = match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(k), col_e) => (
                bare_column_index(col_e, input_schema)?,
                k,
                if *op == BinaryOp::Add {
                    ScanAggAdjOp::Add
                } else {
                    ScanAggAdjOp::ConstSub
                },
            ),
            (col_e, Expr::Literal(k)) => (
                bare_column_index(col_e, input_schema)?,
                k,
                if *op == BinaryOp::Add {
                    ScanAggAdjOp::Add
                } else {
                    ScanAggAdjOp::SubConst
                },
            ),
            _ => return None,
        };
        let DataType::Decimal(1..=18, col_s) = input_schema.field(slot).data_type else {
            return None;
        };
        if col_s != *is {
            return None;
        }
        let (k_coeff, ks) = goose_ir::decimal::coefficient(lit)?;
        if ks < 0 || ks > *is {
            return None;
        }
        let k_scaled = goose_ir::decimal::rescale(k_coeff, ks, *is).ok()?;
        let k_i64 = i64::try_from(k_scaled).ok()?;
        let max_k = 10u64.pow(u32::from((*ip).min(18)));
        if k_i64.unsigned_abs() >= max_k {
            return None;
        }
        Some((slot, *is, adj_op, k_i64))
    };

    let mut specs = Vec::with_capacity(agg_exec.agg_specs.len());
    let mut partial_fields = Vec::new();
    for (idx, spec) in agg_exec.agg_specs.iter().enumerate() {
        if spec.distinct
            || !spec.order_by.is_empty()
            || spec.filter_expr.is_some()
            || spec.extra_arg.is_some()
            || spec.conditional().is_some()
        {
            return None;
        }
        let p_fields = spec.partial_fields(idx);
        let (op, state_kind) = match spec.func {
            AggFunc::Count => {
                if p_fields.len() != 1 || p_fields[0].data_type != DataType::Int64 {
                    return None;
                }
                let op = match &spec.arg_expr {
                    None => ScanAggOp::CountStar,
                    Some(expr) => ScanAggOp::CountCol {
                        output_slot: bare_column_index(expr, input_schema)?,
                    },
                };
                (op, ScanAggStateKind::CountI64)
            }
            AggFunc::Min | AggFunc::Max => {
                if spec.input_type != spec.output_type
                    || p_fields.len() != 1
                    || !matches!(
                        spec.input_type,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date32
                            | DataType::TimestampMicros
                            | DataType::Decimal(1..=18, _)
                    )
                {
                    return None;
                }
                let slot = bare_column_index(spec.arg_expr.as_ref()?, input_schema)?;
                if input_schema.field(slot).data_type != spec.input_type {
                    return None;
                }
                let op = if spec.func == AggFunc::Min {
                    ScanAggOp::MinCol { output_slot: slot }
                } else {
                    ScanAggOp::MaxCol { output_slot: slot }
                };
                (
                    op,
                    ScanAggStateKind::MinMaxScalar {
                        output_type: spec.output_type.clone(),
                    },
                )
            }
            AggFunc::Sum => {
                let state_kind = match p_fields.as_slice() {
                    [f0, f1]
                        if f0.data_type == DataType::Int64 && f1.data_type == DataType::Int64 =>
                    {
                        ScanAggStateKind::SignedIntSum2
                    }
                    [f0, f1, f2]
                        if f0.data_type == DataType::Int64
                            && matches!(f1.data_type, DataType::Decimal(38, _))
                            && f2.data_type == DataType::Decimal(38, 0) =>
                    {
                        let DataType::Decimal(38, scale) = f1.data_type else {
                            return None;
                        };
                        ScanAggStateKind::WideDecimalSum3 { scale }
                    }
                    [f0] if matches!(f0.data_type, DataType::Decimal(..)) => {
                        let DataType::Decimal(precision, scale) = f0.data_type else {
                            return None;
                        };
                        ScanAggStateKind::DecimalSum1 { precision, scale }
                    }
                    _ => return None,
                };
                let arg = spec.arg_expr.as_ref()?;
                let op = if let Some(slot) = bare_column_index(arg, input_schema) {
                    let col_dt = &input_schema.field(slot).data_type;
                    if *col_dt != spec.input_type {
                        return None;
                    }
                    match (col_dt, &state_kind) {
                        (
                            DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32,
                            ScanAggStateKind::SignedIntSum2,
                        ) => ScanAggOp::SumCol { output_slot: slot },
                        (
                            DataType::Decimal(1..=18, s1),
                            ScanAggStateKind::DecimalSum1 { scale: s2, .. }
                            | ScanAggStateKind::WideDecimalSum3 { scale: s2 },
                        ) if s1 == s2 => ScanAggOp::SumCol { output_slot: slot },
                        _ => return None,
                    }
                } else if let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Mul,
                    right,
                    data_type: DataType::Decimal(_, prod_scale),
                } = arg
                {
                    let out_scale = match &state_kind {
                        ScanAggStateKind::DecimalSum1 { scale, .. }
                        | ScanAggStateKind::WideDecimalSum3 { scale } => *scale,
                        _ => return None,
                    };
                    if out_scale != *prod_scale {
                        return None;
                    }
                    if let (Some(ls), Some(rs)) = (
                        bare_column_index(left, input_schema),
                        bare_column_index(right, input_schema),
                    ) {
                        let (DataType::Decimal(1..=18, s1), DataType::Decimal(1..=18, s2)) = (
                            &input_schema.field(ls).data_type,
                            &input_schema.field(rs).data_type,
                        ) else {
                            return None;
                        };
                        if i16::from(*s1) + i16::from(*s2) != i16::from(*prod_scale) {
                            return None;
                        }
                        ScanAggOp::SumAdjustedProduct {
                            left_slot: ls,
                            right_slot: rs,
                            right_adj: None,
                        }
                    } else if let (Some(ls), Some((rs, s2, adj_op, k_i64))) =
                        (bare_column_index(left, input_schema), parse_adj(right))
                    {
                        let DataType::Decimal(1..=18, s1) = input_schema.field(ls).data_type else {
                            return None;
                        };
                        if i16::from(s1) + i16::from(s2) != i16::from(*prod_scale) {
                            return None;
                        }
                        ScanAggOp::SumAdjustedProduct {
                            left_slot: ls,
                            right_slot: rs,
                            right_adj: Some((adj_op, k_i64)),
                        }
                    } else if let (Some((rs, s2, adj_op, k_i64)), Some(ls)) =
                        (parse_adj(left), bare_column_index(right, input_schema))
                    {
                        let DataType::Decimal(1..=18, s1) = input_schema.field(ls).data_type else {
                            return None;
                        };
                        if i16::from(s1) + i16::from(s2) != i16::from(*prod_scale) {
                            return None;
                        }
                        ScanAggOp::SumAdjustedProduct {
                            left_slot: ls,
                            right_slot: rs,
                            right_adj: Some((adj_op, k_i64)),
                        }
                    } else {
                        return None;
                    }
                } else {
                    return None;
                };
                (op, state_kind)
            }
            _ => return None,
        };
        partial_fields.extend(p_fields);
        specs.push(ScanAggSpec { op, state_kind });
    }
    Some((specs, Arc::new(Schema::new(partial_fields))))
}
