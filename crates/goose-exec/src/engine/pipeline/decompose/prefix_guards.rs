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

//! Zero-materialization empty-probe guards, deferred volatile build boundaries, materialized
//! prefix advancement, and `MaterializeCte` profile restoration across decomposed join spines.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Schema;
use goose_vector::RuntimeFilter;
use goose_vector::TableSource;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::decompose::assemble::PipelineSpine;
use crate::engine::pipeline::decompose::assemble::assemble_pipeline;
use crate::engine::pipeline::decompose::empty_guard::JoinEmptySide;
use crate::engine::pipeline::decompose::empty_guard::empty_build_short_circuits_left;
use crate::engine::pipeline::decompose::empty_guard::empty_run_end;
use crate::engine::pipeline::decompose::empty_guard::join_empty_side_needs_error_guard_with_ctes;
use crate::engine::pipeline::decompose::empty_guard::left_input_guarding_fallible_right;
use crate::engine::pipeline::decompose::empty_guard::plan_may_error_with_ctes;
use crate::engine::pipeline::decompose::keep_keys_for_preceding;
use crate::engine::pipeline::decompose::plan_props::plan_is_statically_empty;
use crate::engine::pipeline::decompose::plan_props::plan_is_volatile_or_oneshot;
use crate::engine::pipeline::decompose::plan_props::scan_is_statically_non_empty;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::join_build::build_one_join;
use crate::engine::pipeline::join_filters::sibling_filters;
use crate::engine::pipeline::stage::run_decomposed_pipeline_in_stage;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;
use crate::planner::filter_lineage;

#[derive(Default)]
pub(crate) struct SpineGuardState<'plan> {
    pub(crate) pre_materialized_source: Option<PipelineSource<'plan>>,
    pub(crate) deferred_boundaries: Vec<usize>,
    pub(crate) probe_cte_profiles: HashMap<u64, ExecutionProfileNode>,
    pub(crate) restored_cte_profiles: HashSet<u64>,
}

pub(crate) struct DeferredBuildCtx<'a, 'cat, 'plan> {
    pub(crate) leaf: &'plan PhysicalPlan,
    pub(crate) rev_nodes: &'a mut Vec<&'plan PhysicalPlan>,
    pub(crate) rev_set_ops: &'a mut Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
    pub(crate) built_joins: &'a mut Vec<Option<BuiltJoin>>,
    pub(crate) join_specs: &'a mut Vec<filter_lineage::JoinFilterSpec>,
    pub(crate) grouped: &'a mut Option<filter_lineage::GroupedColumns>,
    pub(crate) scan_proj_schema: &'a mut Option<Schema>,
    pub(crate) scan_table_source: &'a mut Option<&'cat Arc<dyn TableSource>>,
}

fn shift_boundaries(boundaries: &mut Vec<usize>, drained: usize) {
    boundaries.retain_mut(|b| {
        if *b < drained {
            false
        } else {
            *b -= drained;
            true
        }
    });
}

impl<'plan> SpineGuardState<'plan> {
    /// Physical SSOT zero-materialization empty-probe guard before join builds begin.
    ///
    /// Returns `Ok(Some(empty_source))` when the entire decomposed spine short-circuits to 0 rows.
    pub(crate) fn evaluate_initial_guards(
        &mut self,
        leaf: &'plan PhysicalPlan,
        rev_nodes: &mut Vec<&'plan PhysicalPlan>,
        rev_set_ops: &mut Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
        runtime_filters: &[RuntimeFilter],
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Option<PipelineSource<'plan>>, ExecError> {
        // Check enclosing upper `JoinEmptySide::Right` error-guard joins (e.g. `RIGHT JOIN
        // empty_scan` above a fallible left subtree) BEFORE running lower `Limit(1, left_k)`
        // probes so an empty upper build short-circuits before any lower fallible probe can run.
        let mut upper_empty_right: Option<(usize, ExecutionProfileNode)> = None;
        for (hi, (node, fused)) in rev_nodes.iter().zip(&*rev_set_ops).enumerate().rev() {
            if fused.is_some() {
                continue;
            }
            let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                ..
            } = node
            else {
                continue;
            };
            if !join_empty_side_needs_error_guard_with_ctes(
                *join_type,
                JoinEmptySide::Right,
                left,
                ctx.cte_results,
            ) || plan_may_error_with_ctes(right, ctx.cte_results)
            {
                continue;
            }
            if plan_is_statically_empty(right) {
                let profile = ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyBuildShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                };
                upper_empty_right = Some((hi, profile));
                break;
            }
            if runtime_filters.is_empty() && scan_is_statically_non_empty(right, ctx.catalog) {
                continue;
            }
            if !plan_is_volatile_or_oneshot(right) {
                let probe_one = PhysicalPlan::Limit {
                    input: Box::new(right.as_ref().clone()),
                    skip: 0,
                    fetch: Some(1),
                };
                let (mut one_stream, rp) =
                    crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    upper_empty_right = Some((hi, rp));
                    break;
                }
                collect_probe_cte_profiles(&rp, &mut self.probe_cte_profiles);
            } else {
                // Volatile/one-shot upper build cannot be pre-probed without consuming it; defer
                // strictly lower `left_k` probes (`0..hi`) until `rev_nodes[hi]` runs in
                // `built_joins`.
                self.deferred_boundaries.push(hi);
            }
        }
        self.deferred_boundaries.reverse();
        if let Some((hi, empty_profile)) = upper_empty_right {
            let empty_end = empty_run_end(rev_nodes, rev_set_ops, hi + 1);
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut self.probe_cte_profiles,
                    &mut self.restored_cte_profiles,
                );
                return Ok(Some(empty_source));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            shift_boundaries(&mut self.deferred_boundaries, empty_end);
            self.pre_materialized_source = Some(empty_source);
        }

        let mut empty_probe: Option<(usize, ExecutionProfileNode)> = None;
        let mut materialized_prefix: Option<(usize, PipelineSource<'plan>)> = None;
        let max_deferred = self.deferred_boundaries.last().copied().unwrap_or(0);
        for (join_idx, (node, fused)) in rev_nodes.iter().zip(&*rev_set_ops).enumerate() {
            if fused.is_some() {
                continue;
            }
            let Some(left_k) = left_input_guarding_fallible_right(node, ctx.cte_results) else {
                continue;
            };
            if join_idx < max_deferred && plan_may_error_with_ctes(left_k, ctx.cte_results) {
                continue;
            }
            if plan_is_statically_empty(left_k) {
                let profile = ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyProbeShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                };
                empty_probe = Some((join_idx, profile));
                break;
            }
            if runtime_filters.is_empty() && scan_is_statically_non_empty(left_k, ctx.catalog) {
                continue;
            }
            if !plan_is_volatile_or_oneshot(left_k) {
                let probe_one = PhysicalPlan::Limit {
                    input: Box::new(left_k.clone()),
                    skip: 0,
                    fetch: Some(1),
                };
                let (mut one_stream, lp) =
                    crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    empty_probe = Some((join_idx, lp));
                    break;
                }
                collect_probe_cte_profiles(&lp, &mut self.probe_cte_profiles);
                // Non-empty: drop the 1-row probe so the full pipeline runs normally with
                // Runtime Filter pushdown and multi-driver streaming intact.
                continue;
            }
            if materialized_prefix.is_none() {
                let (mut probe_stream, lp) =
                    crate::engine::execute_node_stream(left_k, ctx, &mut None)?;
                if !probe_stream.has_any_rows(&|| ctx.check_cancelled())? {
                    empty_probe = Some((join_idx, lp));
                    break;
                }
                materialized_prefix = Some((
                    join_idx,
                    PipelineSource::replay(probe_stream, left_k.schema(), lp),
                ));
                // Do not re-execute a volatile/one-shot prefix for later joins in the same spine.
                break;
            }
        }
        if let Some((join_idx, empty_profile)) = empty_probe {
            let empty_end = empty_run_end(rev_nodes, rev_set_ops, join_idx);
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut self.probe_cte_profiles,
                    &mut self.restored_cte_profiles,
                );
                return Ok(Some(empty_source));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            shift_boundaries(&mut self.deferred_boundaries, empty_end);
            self.pre_materialized_source = Some(empty_source);
        } else if let Some((drain_upto, source)) = materialized_prefix {
            if drain_upto > 0 {
                rev_nodes.drain(..drain_upto);
                rev_set_ops.drain(..drain_upto);
                shift_boundaries(&mut self.deferred_boundaries, drain_upto);
            }
            // Continue evaluating any higher fallible join guards over the replayed volatile
            // prefix (stopping before the lowest deferred volatile build boundary) so a lower
            // semi-join returning 0 rows still short-circuits higher fallible joins without
            // re-executing the volatile leaf.
            let before_len = rev_nodes.len();
            let prefix_limit = self
                .deferred_boundaries
                .first()
                .copied()
                .unwrap_or(before_len);
            let mut prefix_source = Some(source);
            if let Some(early) = self.advance_materialized_prefix_guards(
                leaf,
                &mut prefix_source,
                rev_nodes,
                rev_set_ops,
                None,
                None,
                (prefix_limit, !self.deferred_boundaries.is_empty()),
                ctx,
            )? {
                return Ok(Some(early));
            }
            shift_boundaries(&mut self.deferred_boundaries, before_len - rev_nodes.len());
            self.pre_materialized_source = prefix_source;
        }
        Ok(None)
    }

    /// Pre-builds upper right-guarding joins above fallible lower subtrees and evaluates any
    /// deferred lower `left_k` existence probes once upper volatile builds turn out non-empty.
    pub(crate) fn evaluate_upper_builds_and_deferred_guards(
        &mut self,
        dctx: DeferredBuildCtx<'_, '_, 'plan>,
        runtime_filters: &[RuntimeFilter],
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Option<PipelineSource<'plan>>, ExecError> {
        let DeferredBuildCtx {
            leaf,
            rev_nodes,
            rev_set_ops,
            built_joins,
            join_specs,
            grouped,
            scan_proj_schema,
            scan_table_source,
        } = dctx;
        let has_deferred = !self.deferred_boundaries.is_empty();
        let max_deferred = self.deferred_boundaries.last().copied().unwrap_or(0);
        let mut upper_empty_build: Option<(usize, usize)> = None;
        for spec in join_specs.iter().rev() {
            let is_deferred_boundary = self
                .deferred_boundaries
                .binary_search(&spec.rev_idx)
                .is_ok();
            if !is_deferred_boundary && spec.rev_idx < max_deferred {
                continue;
            }
            let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                ..
            } = rev_nodes[spec.rev_idx]
            else {
                continue;
            };
            if !join_empty_side_needs_error_guard_with_ctes(
                *join_type,
                JoinEmptySide::Right,
                left,
                ctx.cte_results,
            ) || ((self.pre_materialized_source.is_some() || has_deferred)
                && plan_may_error_with_ctes(right, ctx.cte_results))
                || (!has_deferred && !join_specs.iter().any(|other| other.rev_idx < spec.rev_idx))
            {
                continue;
            }
            let filters = sibling_filters(
                rev_nodes,
                built_joins,
                spec,
                scan_proj_schema.as_ref(),
                runtime_filters,
                ctx,
            );
            // When lower `left_k` probes are deferred (`has_deferred`), forbid
            // `BuiltJoin::ElidedExactRf` on upper pre-built joins so a subsequent volatile
            // `deferred_materialized` replay cannot bypass scan-enforced filters.
            let prebuild_table_source = (!has_deferred).then_some(*scan_table_source).flatten();
            let built = build_one_join(
                rev_nodes[spec.rev_idx],
                spec,
                scan_proj_schema.as_ref(),
                prebuild_table_source,
                filters,
                !keep_keys_for_preceding(rev_nodes, spec.rev_idx, ctx),
                ctx,
            )?;
            let is_empty = empty_build_short_circuits_left(
                rev_nodes[spec.rev_idx],
                Some(&built),
                ctx.cte_results,
            );
            built_joins[spec.rev_idx] = Some(built);
            if is_empty {
                let empty_end = empty_run_end(rev_nodes, rev_set_ops, spec.rev_idx + 1);
                upper_empty_build = Some((spec.rev_idx, empty_end));
                break;
            }
        }
        if let Some((empty_idx, empty_end)) = upper_empty_build {
            let empty_profile = match built_joins[empty_idx].take() {
                Some(
                    BuiltJoin::Full { right_profile, .. }
                    | BuiltJoin::ElidedExactRf { right_profile, .. },
                ) => right_profile,
                _ => ExecutionProfileNode {
                    kind: crate::ProfileOperatorKind::Other,
                    rf_meta: Default::default(),
                    operator: "EmptyBuildShortCircuit".into(),
                    metrics: Default::default(),
                    children: vec![],
                },
            };
            let empty_schema = rev_nodes[empty_end - 1].schema();
            let mut empty_source = PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                empty_schema,
                empty_profile,
            );
            if empty_end == rev_nodes.len() {
                restore_probe_cte_profiles_in_source(
                    &mut empty_source,
                    &mut self.probe_cte_profiles,
                    &mut self.restored_cte_profiles,
                );
                return Ok(Some(empty_source));
            }
            rev_nodes.drain(..empty_end);
            rev_set_ops.drain(..empty_end);
            built_joins.drain(..empty_end);
            join_specs.retain(|spec| spec.rev_idx >= empty_end);
            for spec in join_specs.iter_mut() {
                spec.rev_idx -= empty_end;
            }
            shift_boundaries(&mut self.deferred_boundaries, empty_end);
            *grouped = None;
            *scan_proj_schema = None;
            *scan_table_source = None;
            self.pre_materialized_source = Some(empty_source);
        }
        // If upper volatile/one-shot builds deferred lower fallible `left_k` probes (or paused
        // materialized prefix advancement) and turned out non-empty, resume prefix guard
        // evaluation across the full remaining spine before building lower/higher fallible joins.
        let max_deferred = self.deferred_boundaries.last().copied().unwrap_or(0);
        if has_deferred {
            let has_lower_prebuilt = built_joins
                .iter()
                .take(max_deferred.min(built_joins.len()))
                .any(Option::is_some);
            if self.pre_materialized_source.is_some() || has_lower_prebuilt {
                let full_limit = rev_nodes.len();
                let mut cur_source = self.pre_materialized_source.take();
                let early = self.advance_materialized_prefix_guards(
                    leaf,
                    &mut cur_source,
                    rev_nodes,
                    rev_set_ops,
                    Some(built_joins),
                    Some(join_specs),
                    (full_limit, false),
                    ctx,
                )?;
                self.pre_materialized_source = cur_source;
                if let Some(early) = early {
                    return Ok(Some(early));
                }
                if self.pre_materialized_source.is_some() {
                    *grouped = None;
                    *scan_proj_schema = None;
                    *scan_table_source = None;
                }
            } else {
                let mut deferred_empty: Option<(usize, ExecutionProfileNode)> = None;
                let mut deferred_materialized: Option<(usize, PipelineSource<'plan>)> = None;
                for (join_idx, (node, fused)) in rev_nodes.iter().zip(&*rev_set_ops).enumerate() {
                    if join_idx >= max_deferred || fused.is_some() {
                        continue;
                    }
                    let Some(left_k) = left_input_guarding_fallible_right(node, ctx.cte_results)
                    else {
                        continue;
                    };
                    if !plan_may_error_with_ctes(left_k, ctx.cte_results) {
                        continue;
                    }
                    if plan_is_statically_empty(left_k) {
                        let profile = ExecutionProfileNode {
                            kind: crate::ProfileOperatorKind::Other,
                            rf_meta: Default::default(),
                            operator: "EmptyProbeShortCircuit".into(),
                            metrics: Default::default(),
                            children: vec![],
                        };
                        deferred_empty = Some((join_idx, profile));
                        break;
                    }
                    if runtime_filters.is_empty()
                        && scan_is_statically_non_empty(left_k, ctx.catalog)
                    {
                        continue;
                    }
                    if !plan_is_volatile_or_oneshot(left_k) {
                        let probe_one = PhysicalPlan::Limit {
                            input: Box::new(left_k.clone()),
                            skip: 0,
                            fetch: Some(1),
                        };
                        let (mut one_stream, lp) =
                            crate::engine::execute_node_stream(&probe_one, ctx, &mut None)?;
                        if !one_stream.has_any_rows(&|| ctx.check_cancelled())? {
                            deferred_empty = Some((join_idx, lp));
                            break;
                        }
                        collect_probe_cte_profiles(&lp, &mut self.probe_cte_profiles);
                        continue;
                    }
                    let (mut probe_stream, lp) =
                        crate::engine::execute_node_stream(left_k, ctx, &mut None)?;
                    if !probe_stream.has_any_rows(&|| ctx.check_cancelled())? {
                        deferred_empty = Some((join_idx, lp));
                        break;
                    }
                    deferred_materialized = Some((
                        join_idx,
                        PipelineSource::replay(probe_stream, left_k.schema(), lp),
                    ));
                    // Do not re-execute a volatile/one-shot prefix for later joins in the same
                    // spine.
                    break;
                }
                if let Some((join_idx, empty_profile)) = deferred_empty {
                    let empty_end = empty_run_end(rev_nodes, rev_set_ops, join_idx);
                    let empty_schema = rev_nodes[empty_end - 1].schema();
                    let mut empty_source = PipelineSource::replay(
                        crate::spill_buffer::BatchStream::default(),
                        empty_schema,
                        empty_profile,
                    );
                    if empty_end == rev_nodes.len() {
                        restore_probe_cte_profiles_in_source(
                            &mut empty_source,
                            &mut self.probe_cte_profiles,
                            &mut self.restored_cte_profiles,
                        );
                        return Ok(Some(empty_source));
                    }
                    rev_nodes.drain(..empty_end);
                    rev_set_ops.drain(..empty_end);
                    built_joins.drain(..empty_end);
                    join_specs.retain(|spec| spec.rev_idx >= empty_end);
                    for spec in join_specs.iter_mut() {
                        spec.rev_idx -= empty_end;
                    }
                    *grouped = None;
                    *scan_proj_schema = None;
                    *scan_table_source = None;
                    self.pre_materialized_source = Some(empty_source);
                } else if let Some((drain_upto, source)) = deferred_materialized {
                    if drain_upto > 0 {
                        rev_nodes.drain(..drain_upto);
                        rev_set_ops.drain(..drain_upto);
                        built_joins.drain(..drain_upto);
                        join_specs.retain(|spec| spec.rev_idx >= drain_upto);
                        for spec in join_specs.iter_mut() {
                            spec.rev_idx -= drain_upto;
                        }
                    }
                    let full_limit = rev_nodes.len();
                    let mut prefix_source = Some(source);
                    if let Some(early) = self.advance_materialized_prefix_guards(
                        leaf,
                        &mut prefix_source,
                        rev_nodes,
                        rev_set_ops,
                        Some(built_joins),
                        Some(join_specs),
                        (full_limit, false),
                        ctx,
                    )? {
                        return Ok(Some(early));
                    }
                    *grouped = None;
                    *scan_proj_schema = None;
                    *scan_table_source = None;
                    self.pre_materialized_source = prefix_source;
                }
            }
        }
        Ok(None)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Prefix guard advancement updates decomposed spine vectors and optional deferred build indices in lockstep."
    )]
    fn advance_materialized_prefix_guards(
        &mut self,
        leaf: &'plan PhysicalPlan,
        source: &mut Option<PipelineSource<'plan>>,
        rev_nodes: &mut Vec<&'plan PhysicalPlan>,
        rev_set_ops: &mut Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
        mut built_joins: Option<&mut Vec<Option<BuiltJoin>>>,
        mut join_specs: Option<&mut Vec<filter_lineage::JoinFilterSpec>>,
        (mut limit, defer_fallible_prefix): (usize, bool),
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Option<PipelineSource<'plan>>, ExecError> {
        loop {
            let bound = limit.min(rev_nodes.len());
            let start_idx = usize::from(source.is_some());
            let next_j = (start_idx..bound).find(|&j| {
                if rev_set_ops[j].is_some() {
                    return false;
                }
                let Some(left_k) =
                    left_input_guarding_fallible_right(rev_nodes[j], ctx.cte_results)
                else {
                    return false;
                };
                !(defer_fallible_prefix && plan_may_error_with_ctes(left_k, ctx.cte_results))
            });
            let Some(next_j) = next_j else {
                return Ok(None);
            };
            let prefix_nodes: Vec<&'plan PhysicalPlan> = rev_nodes.drain(..next_j).collect();
            let prefix_set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>> =
                rev_set_ops.drain(..next_j).collect();
            let mut prefix_joins: Vec<Option<BuiltJoin>> = match built_joins.as_deref_mut() {
                Some(joins) => joins.drain(..next_j).collect(),
                None => (0..next_j).map(|_| None).collect(),
            };
            if let Some(specs) = join_specs.as_deref_mut() {
                specs.retain(|spec| spec.rev_idx >= next_j);
                for spec in specs.iter_mut() {
                    spec.rev_idx -= next_j;
                }
            }
            limit = limit.saturating_sub(next_j);
            for k in 0..next_j {
                if prefix_set_ops[k].is_none()
                    && prefix_joins[k].is_none()
                    && matches!(prefix_nodes[k], PhysicalPlan::HashJoin { .. })
                {
                    let spec = filter_lineage::JoinFilterSpec {
                        grouped: false,
                        rev_idx: k,
                        keys: Vec::new(),
                        build_only: Vec::new(),
                        residual_bounds: Vec::new(),
                    };
                    prefix_joins[k] = Some(build_one_join(
                        prefix_nodes[k],
                        &spec,
                        None,
                        None,
                        Vec::new(),
                        true,
                        ctx,
                    )?);
                }
            }
            let prefix_schema = if next_j == 0 {
                leaf.schema()
            } else {
                prefix_nodes[next_j - 1].schema()
            };
            let cur_source = source.take();
            let (prefix_source, prefix_steps) = assemble_pipeline(
                PipelineSpine {
                    leaf,
                    sorted_join: None,
                    preserved_build: None,
                    materialized: cur_source,
                    grouped: None,
                    nodes: prefix_nodes,
                    set_ops: prefix_set_ops,
                    joins: prefix_joins,
                    preceding_rf_used: vec![false; next_j],
                },
                Vec::new(),
                None,
                false,
                ctx,
            )?;
            let run = run_decomposed_pipeline_in_stage(
                prefix_source,
                prefix_steps,
                false,
                PipelineSinkKind::SpillBoundary,
                ctx,
            )?;
            let GlobalSinkResult::Batches(mut batches) = run.sink_result else {
                unreachable!()
            };
            if !batches.has_any_rows(&|| ctx.check_cancelled())? {
                let empty_end = empty_run_end(rev_nodes, rev_set_ops, 0);
                let empty_schema = rev_nodes[empty_end - 1].schema();
                let mut empty_source = PipelineSource::replay(
                    crate::spill_buffer::BatchStream::default(),
                    empty_schema,
                    run.profile,
                );
                if empty_end == rev_nodes.len() {
                    restore_probe_cte_profiles_in_source(
                        &mut empty_source,
                        &mut self.probe_cte_profiles,
                        &mut self.restored_cte_profiles,
                    );
                    return Ok(Some(empty_source));
                }
                rev_nodes.drain(..empty_end);
                rev_set_ops.drain(..empty_end);
                if let Some(joins) = built_joins.as_deref_mut() {
                    joins.drain(..empty_end);
                }
                if let Some(specs) = join_specs.as_deref_mut() {
                    specs.retain(|spec| spec.rev_idx >= empty_end);
                    for spec in specs.iter_mut() {
                        spec.rev_idx -= empty_end;
                    }
                }
                limit = limit.saturating_sub(empty_end);
                *source = Some(empty_source);
                continue;
            }
            *source = Some(PipelineSource::replay(batches, prefix_schema, run.profile));
        }
    }

    pub(crate) fn restore_cte_profiles(
        &mut self,
        source: &mut PipelineSource<'_>,
        steps: &mut [StreamStep],
    ) {
        if self.probe_cte_profiles.is_empty() {
            return;
        }
        restore_probe_cte_profiles_in_source(
            source,
            &mut self.probe_cte_profiles,
            &mut self.restored_cte_profiles,
        );
        for step in steps {
            restore_probe_cte_profiles_in_step(
                step,
                &mut self.probe_cte_profiles,
                &mut self.restored_cte_profiles,
            );
        }
    }
}

fn collect_probe_cte_profiles(
    node: &ExecutionProfileNode,
    out: &mut HashMap<u64, ExecutionProfileNode>,
) {
    if let crate::ProfileOperatorKind::MaterializeCte { id: Some(id) } = node.kind {
        out.entry(id).or_insert_with(|| node.clone());
    }
    for child in &node.children {
        collect_probe_cte_profiles(child, out);
    }
}

fn dedup_restored_cte_profiles(
    node: &mut ExecutionProfileNode,
    captured: &mut HashMap<u64, ExecutionProfileNode>,
    restored: &mut HashSet<u64>,
) {
    if let crate::ProfileOperatorKind::MaterializeCte { id: Some(id) } = node.kind {
        captured.remove(&id);
        if !restored.insert(id) {
            *node = ExecutionProfileNode {
                kind: crate::ProfileOperatorKind::CteScan { id: Some(id) },
                rf_meta: Default::default(),
                operator: format!("CteScan({id})"),
                metrics: Default::default(),
                children: Vec::new(),
            };
            return;
        }
    }
    for child in &mut node.children {
        dedup_restored_cte_profiles(child, captured, restored);
    }
}

fn restore_probe_cte_profiles_in_node(
    node: &mut ExecutionProfileNode,
    captured: &mut HashMap<u64, ExecutionProfileNode>,
    restored: &mut HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    if let crate::ProfileOperatorKind::CteScan { id: Some(id) } = node.kind
        && let Some(mut mat) = captured.remove(&id)
    {
        if restored.insert(id) {
            for child in &mut mat.children {
                dedup_restored_cte_profiles(child, captured, restored);
            }
            *node = mat;
        }
        return;
    }
    for child in &mut node.children {
        restore_probe_cte_profiles_in_node(child, captured, restored);
    }
}

fn restore_probe_cte_profiles_in_source(
    source: &mut PipelineSource<'_>,
    captured: &mut HashMap<u64, ExecutionProfileNode>,
    restored: &mut HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    match source {
        PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            name,
            preserved_metrics,
            children_profiles,
            ..
        } => {
            if let crate::ProfileOperatorKind::CteScan { id: Some(id) } = *profile_kind
                && let Some(mut mat) = captured.remove(&id)
            {
                if restored.insert(id) {
                    for child in &mut mat.children {
                        dedup_restored_cte_profiles(child, captured, restored);
                    }
                    *profile_kind = mat.kind;
                    *rf_meta = mat.rf_meta;
                    *name = mat.operator;
                    *preserved_metrics = Some(Box::new(mat.metrics));
                    *children_profiles = mat.children;
                }
                return;
            }
            for child in children_profiles {
                restore_probe_cte_profiles_in_node(child, captured, restored);
            }
        }
        PipelineSource::Grace { profile, .. } => {
            restore_probe_cte_profiles_in_node(profile, captured, restored);
        }
        PipelineSource::Table { .. }
        | PipelineSource::ExchangeStream { .. }
        | PipelineSource::Union(..) => {}
    }
}

fn restore_probe_cte_profiles_in_step(
    step: &mut StreamStep,
    captured: &mut HashMap<u64, ExecutionProfileNode>,
    restored: &mut HashSet<u64>,
) {
    if captured.is_empty() {
        return;
    }
    match step {
        StreamStep::HashJoinProbe { right_profile, .. } => {
            restore_probe_cte_profiles_in_node(right_profile, captured, restored);
        }
        StreamStep::ElidedJoinProject { right_profile, .. } => {
            restore_probe_cte_profiles_in_node(right_profile, captured, restored);
        }
        _ => {}
    }
}
