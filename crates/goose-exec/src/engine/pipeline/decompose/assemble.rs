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

//! Assemble a decomposed probe spine (`PipelineSpine`) into a `PipelineSource` and `StreamStep`s,
//! including Grace Hash Join spill partitioning and tail build retention.

use goose_ir::JoinType;
use goose_vector::RuntimeFilter;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::Rank;
use crate::engine::pipeline::decompose::empty_guard::empty_build_short_circuits_left;
use crate::engine::pipeline::decompose::empty_guard::empty_run_end;
use crate::engine::pipeline::decompose::plan_props::plan_is_volatile_or_oneshot;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::join_build::attach_built_join;
use crate::engine::pipeline::join_build::build_one_join;
use crate::engine::pipeline::join_build::elided_join_step;
use crate::engine::pipeline::join_build::execute_grace_join_step;
use crate::engine::pipeline::join_build::full_join_step;
use crate::engine::pipeline::join_filters::build_semi_probe_filter;
use crate::engine::pipeline::source::build_pipeline_source;
use crate::engine::pipeline::stage::seal_pipeline_output;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::try_push_simple_step;
use crate::error::ExecError;
use crate::planner::LeftBuild;
use crate::planner::PhysicalPlan;
use crate::planner::SortedJoinPlan;
use crate::planner::filter_lineage;

/// A decomposed probe spine, leaf first, with every join build completed.
pub(crate) struct PipelineSpine<'plan> {
    pub(crate) leaf: &'plan PhysicalPlan,
    /// An eligible sorted join that ended the probe spine. The resource
    /// decision is rechecked after builds, without re-deriving key orders.
    pub(crate) sorted_join: Option<SortedJoinPlan>,
    pub(crate) preserved_build: Option<&'plan LeftBuild>,
    /// Rows already read from the leaf, or from a prefix that replaced it.
    pub(crate) materialized: Option<PipelineSource<'plan>>,
    pub(crate) grouped: Option<filter_lineage::GroupedColumns>,
    pub(crate) nodes: Vec<&'plan PhysicalPlan>,
    pub(crate) set_ops: Vec<Option<Box<crate::engine::set_op_dedup::SetOpDedup>>>,
    pub(crate) joins: Vec<Option<BuiltJoin>>,
    /// Joins whose build was pruned by the membership of the join above.
    pub(crate) preceding_rf_used: Vec<bool>,
}

/// Opens the leaf and attaches each built join to it.
///
/// A build may have drained a one-shot input such as an exchange, which has no rows left
/// for a second read. Completed builds are therefore probed as they are. Only a build above
/// a spilled join, and only one whose input can be read again, is dropped and rebuilt.
#[stacksafe::stacksafe]
pub(crate) fn assemble_pipeline<'plan>(
    mut spine: PipelineSpine<'plan>,
    mut runtime_filters: Vec<RuntimeFilter>,
    rank: Option<Rank<'_>>,
    table_sink: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'plan>, Vec<StreamStep>), ExecError> {
    // If any join in the spine overflowed into Grace Hash Join, partition the probe of the highest
    // spilled join through the joins built below it, then continue the remaining upper pipeline
    // steps from its output.
    if let Some(spill_idx) = spine
        .joins
        .iter()
        .rposition(|j| matches!(j, Some(BuiltJoin::GraceSpilled(_))))
    {
        let mut tail_joins = spine.joins.split_off(spill_idx + 1);
        let mut tail_set_ops = spine.set_ops.split_off(spill_idx + 1);
        let tail_nodes = spine.nodes.split_off(spill_idx + 1);
        let Some(Some(BuiltJoin::GraceSpilled(mut spilled))) = spine.joins.pop() else {
            unreachable!()
        };
        spine.set_ops.pop();
        let spilled_node = spine.nodes.pop().expect("spilled join node");
        // A small dimension can still filter the probe before it reaches disk.
        // Reuse the same build at probe time so its filter and joined rows refer
        // to the same evaluation, even for a one-shot build input.
        let mut budget = ctx
            .memory_pool
            .as_ref()
            .map_or(0, |p| p.available_bytes() / 8);
        let mut must_retain = spine.preceding_rf_used[spill_idx];
        for (tail_offset, (node, join)) in tail_nodes.iter().zip(&mut tail_joins).enumerate() {
            let rev_idx = spill_idx + 1 + tail_offset;
            match join {
                Some(BuiltJoin::Full { table, filters, .. }) => {
                    let bytes = table.pool_charge();
                    let PhysicalPlan::HashJoin { right, .. } = node else {
                        unreachable!()
                    };
                    // Retain any upper build whose membership filter pruned a retained
                    // (or spilled) lower join, propagating through multi-hop chains so
                    // the exact same build checks the final join even for volatile or
                    // one-shot inputs.
                    if must_retain
                        || (!filters.is_empty() && bytes <= budget)
                        || plan_is_volatile_or_oneshot(right)
                    {
                        budget = budget.saturating_sub(bytes);
                        runtime_filters.append(filters);
                        must_retain = spine.preceding_rf_used[rev_idx];
                        continue;
                    }
                }
                // The leaf scan enforces this join, so nothing remains to rebuild.
                Some(BuiltJoin::ElidedExactRf { rf, .. }) => {
                    runtime_filters.push(rf.clone());
                    must_retain = spine.preceding_rf_used[rev_idx];
                    continue;
                }
                Some(BuiltJoin::GraceSpilled(_)) => unreachable!("highest spilled join"),
                None => {}
            }
            must_retain = false;
            *join = None;
        }
        runtime_filters.extend(spilled.take_filter());
        let (source, steps) = assemble_pipeline(spine, runtime_filters, None, false, ctx)?;
        let mut source = execute_grace_join_step(spilled_node, source, steps, spilled, ctx)?;
        let mut tail_steps = Vec::new();
        for ((node, retained), fused) in tail_nodes.iter().zip(tail_joins).zip(&mut tail_set_ops) {
            if let Some(fused) = fused.take() {
                tail_steps.push(StreamStep::SetOpDedup(fused));
                continue;
            }
            if retained.is_none()
                && matches!(node, PhysicalPlan::HashJoin { .. })
                && matches!(source, PipelineSource::Grace { .. })
            {
                // Partition probes must finish before an upper build can pin the pool.
                source = seal_pipeline_output(source, ctx)?;
            }
            if try_push_simple_step(&mut tail_steps, node, ctx)? {
                continue;
            }
            let built = match retained {
                Some(join) => join,
                None => build_one_join(node, &Default::default(), None, None, vec![], true, ctx)?,
            };
            let (next, step) = attach_built_join(node, built, source, &mut tail_steps, None, ctx)?;
            source = next;
            tail_steps.extend(step);
        }
        return Ok((source, tail_steps));
    }

    let PipelineSpine {
        leaf: plan,
        sorted_join,
        preserved_build,
        materialized: mut pre_materialized_source,
        grouped,
        nodes: mut rev_nodes,
        set_ops: mut rev_set_ops,
        joins: mut built_joins,
        ..
    } = spine;

    // Physical SSOT empty-build guard: when a built join has 0 build rows and its join type
    // guarantees 0 output rows on an empty right side (`Inner`, `Cross`, `LeftSemi`, `Right`,
    // `RightSemi`), skip scanning `left` whenever EITHER:
    //   1. `left` may error and has no optimizer-attached 3VL permission CTE
    //      (`join_empty_side_needs_error_guard`), OR
    //   2. `on` is empty (so no `RuntimeFilterKind::Empty` can prune `left`) and `left` is pure and
    //      infallible (so skipping cannot suppress errors or volatile/one-shot side effects).
    // Keyed infallible probes keep `RuntimeFilterKind::Empty` so `EXPLAIN ANALYZE` trees stay
    // intact.
    if preserved_build.is_none()
        && let Some(empty_build_idx) = rev_nodes.iter().enumerate().rposition(|(rev_idx, node)| {
            empty_build_short_circuits_left(node, built_joins[rev_idx].as_ref(), ctx.cte_results)
        })
    {
        let empty_profile = match built_joins[empty_build_idx].take() {
            Some(BuiltJoin::Full { right_profile, .. })
            | Some(BuiltJoin::ElidedExactRf { right_profile, .. }) => right_profile,
            _ => unreachable!(),
        };
        let empty_schema = rev_nodes[empty_build_idx].schema();
        let empty_source = PipelineSource::replay(
            crate::spill_buffer::BatchStream::default(),
            empty_schema,
            empty_profile,
        );
        if empty_build_idx + 1 == rev_nodes.len() {
            return Ok((empty_source, vec![]));
        }
        let tail_end = empty_run_end(&rev_nodes, &rev_set_ops, empty_build_idx + 1);
        if tail_end == rev_nodes.len() {
            let final_schema = rev_nodes[rev_nodes.len() - 1].schema();
            return Ok((
                PipelineSource::replay(
                    crate::spill_buffer::BatchStream::default(),
                    final_schema,
                    crate::metrics::ExecutionProfileNode {
                        kind: crate::ProfileOperatorKind::Other,
                        rf_meta: Default::default(),
                        operator: "EmptyBuildShortCircuit".into(),
                        metrics: Default::default(),
                        children: vec![],
                    },
                ),
                vec![],
            ));
        }
        rev_nodes.drain(..=empty_build_idx);
        rev_set_ops.drain(..=empty_build_idx);
        built_joins.drain(..=empty_build_idx);
        pre_materialized_source = Some(empty_source);
    }

    let mut steps = Vec::with_capacity(rev_nodes.len());
    for (rev_idx, node) in rev_nodes.into_iter().enumerate() {
        if let Some(fused) = rev_set_ops[rev_idx].take() {
            steps.push(StreamStep::SetOpDedup(fused));
            continue;
        }
        if try_push_simple_step(&mut steps, node, ctx)? {
            continue;
        }
        match node {
            PhysicalPlan::HashJoin { .. } => {
                match built_joins[rev_idx].take().expect("Missing HashJoinTable") {
                    BuiltJoin::Full {
                        table: ht,
                        probe_keys,
                        right_profile: right_prof,
                        filters,
                        ..
                    } => {
                        runtime_filters.extend(filters);
                        steps.push(full_join_step(node, ht, probe_keys, right_prof, ctx, None));
                    }
                    BuiltJoin::ElidedExactRf {
                        charge,
                        rf,
                        metrics,
                        right_profile,
                    } => {
                        runtime_filters.push(rf);
                        steps.push(elided_join_step(node, charge, metrics, right_profile));
                    }
                    BuiltJoin::GraceSpilled(_) => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    if let Some(build) = preserved_build {
        let (source, step) = match build {
            LeftBuild::Witness(spec) => crate::engine::witness::build(plan, *spec, ctx)?,
            LeftBuild::Membership { keys, base, .. } => {
                build_semi_probe_filter(plan, keys, *base, ctx)?
            }
        };
        if let Some(step) = step {
            steps.insert(0, step);
        }
        clear_ordered_limit_after_unordered_join(&mut steps);
        return Ok((source, steps));
    }
    // A table sink consumes the sort exactly once, including through projections, provided no
    // earlier guard already materialized a filtered prefix over the spine.
    if table_sink
        && pre_materialized_source.is_none()
        && matches!(plan, PhysicalPlan::Sort { .. })
        && runtime_filters.is_empty()
    {
        let root = crate::engine::RootBatches::open(plan, ctx, &mut None)?;
        let profile = root.profile;
        let source = if let Some(metrics) = root.sort_metrics {
            PipelineSource::Materialized {
                batches: root.rows,
                schema: plan.schema(),
                metrics,
                preserved_metrics: None,
                profile_kind: profile.kind,
                rf_meta: profile.rf_meta,
                name: profile.operator,
                children_profiles: profile.children,
            }
        } else {
            PipelineSource::replay(root.rows, plan.schema(), profile)
        };
        clear_ordered_limit_after_unordered_join(&mut steps);
        return Ok((source, steps));
    }
    clear_ordered_limit_after_unordered_join(&mut steps);
    let source = if let Some(source) = pre_materialized_source {
        source
    } else if matches!(plan, PhysicalPlan::HashJoin { .. })
        // An empty-input guard can also end the spine before join selection.
        && let Some(candidate) = sorted_join.or_else(|| plan.sorted_join_plan())
        && candidate.can_open(
            plan,
            ctx,
            steps.iter().any(|s| matches!(s, StreamStep::Limit { .. })),
        )
    {
        candidate.open(plan, ctx)?
    } else {
        build_pipeline_source(
            plan,
            &mut steps,
            runtime_filters,
            grouped.as_ref().map(|g| &g.names),
            rank,
            ctx,
        )?
    };
    Ok((source, steps))
}

/// Clears `ordered_input` on any `StreamStep::Limit` positioned above an unordered parallel join
/// step (`HashJoinProbe` or `CandidateJoin`), preventing `stage.rs` from locking the pipeline to
/// `drivers = 1` when multi-core gating kept a parallel join probe.
fn clear_ordered_limit_after_unordered_join(steps: &mut [StreamStep]) {
    let mut saw_unordered_join = false;
    for step in steps {
        match step {
            StreamStep::HashJoinProbe { .. } | StreamStep::CandidateJoin(_) => {
                saw_unordered_join = true;
            }
            StreamStep::Limit { ordered_input, .. } if saw_unordered_join => {
                *ordered_input = false;
            }
            _ => {}
        }
    }
}

fn is_unfiltered_scan_side(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::Scan { spec } => {
                return spec.filters.is_empty() && spec.key_sets.is_empty() && spec.limit.is_none();
            }
            PhysicalPlan::ExchangeSource {
                has_filter_or_reduction,
                ..
            } => return !*has_filter_or_reduction,
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::Exchange { input, .. } => plan = input,
            _ => return false,
        }
    }
}

pub fn enclosing_join_may_filter(node: &PhysicalPlan) -> bool {
    let PhysicalPlan::HashJoin {
        right,
        join_type,
        filter,
        ..
    } = node
    else {
        return false;
    };
    if *join_type == JoinType::Left {
        return false;
    }
    *join_type != JoinType::Inner || filter.is_some() || !is_unfiltered_scan_side(right)
}
