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

//! Runtime filters derived from join builds: exact filters for elided joins, advisory
//! filters for probe-side scans, and sibling membership reuse.

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::TableSource;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::RF_DEFAULT_SELECTIVITY;
use crate::operators::hash_join::RF_MAX_SELECTIVITY;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::plan_base_rows;
use crate::planner::cardinality::plan_has_filter_or_reduction;
use crate::planner::filter_lineage;

fn estimate_build_selectivity(
    build_rows: usize,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> f64 {
    if build_rows == 0 {
        0.0
    } else {
        plan_base_rows(plan, ctx.catalog).map_or(RF_DEFAULT_SELECTIVITY, |base| {
            (build_rows as f64 / base.max(1) as f64).min(1.0)
        })
    }
}

pub(crate) struct ElisionTarget<'a> {
    pub(crate) scan_table_source: Option<&'a Arc<dyn TableSource>>,
    pub(crate) scan_proj_schema: Option<&'a Schema>,
    pub(crate) keys: &'a [(usize, String)],
}

pub(crate) struct ElisionCandidate<'a> {
    pub(crate) right: &'a PhysicalPlan,
    pub(crate) right_key: &'a Expr,
    pub(crate) join_type: JoinType,
    pub(crate) build_batches: &'a [RowVector],
    pub(crate) join_metrics: &'a Arc<OperatorMetrics>,
    pub(crate) right_profile: &'a ExecutionProfileNode,
}

pub(crate) fn try_build_elided_exact_rf(
    target: ElisionTarget<'_>,
    candidate: ElisionCandidate<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<BuiltJoin>, ExecError> {
    let (Some(ts), Some(scan_s), Some((_, p_col))) = (
        target.scan_table_source,
        target.scan_proj_schema,
        target.keys.first(),
    ) else {
        return Ok(None);
    };
    if !ts.supports_unprojected_filters() {
        return Ok(None);
    }
    let Some(f) = scan_s.field_by_name(p_col) else {
        return Ok(None);
    };
    let build_rows: usize = candidate
        .build_batches
        .iter()
        .map(RowVector::active_rows)
        .sum();
    let est_sel = estimate_build_selectivity(build_rows, candidate.right, ctx);
    let mut charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let Some(rf) = HashJoinTable::try_build_reserved_exact_rf(
        candidate.build_batches,
        candidate.right_key,
        candidate.join_type,
        crate::operators::hash_join::ExactRfTarget {
            probe_col_name: p_col,
            probe_col_type: &f.data_type,
            estimated_selectivity: est_sel,
        },
        candidate.join_metrics,
        &mut charge,
    )?
    else {
        return Ok(None);
    };
    if !ts.supports_exact_runtime_filter(&rf) {
        return Ok(None);
    }
    Ok(Some(BuiltJoin::ElidedExactRf {
        charge,
        rf: rf.with_producer_join_id(candidate.join_metrics.join_id),
        metrics: Arc::clone(candidate.join_metrics),
        right_profile: candidate.right_profile.clone(),
    }))
}

pub(crate) fn collect_join_advisory_filters(
    ht: &HashJoinTable,
    right: &PhysicalPlan,
    multiple_keys: bool,
    spec: &filter_lineage::JoinFilterSpec,
    scan_proj_schema: Option<&Schema>,
    ctx: &ExecutionContext<'_>,
) -> Vec<RuntimeFilter> {
    let join_id = ht.metrics.join_id;
    let mut filters = Vec::new();
    let Some(scan_s) = scan_proj_schema else {
        return filters;
    };
    if !spec.keys.is_empty() {
        let rows = ht.build_batch.num_rows;
        let sel = estimate_build_selectivity(rows, right, ctx);
        // Separate key filters cannot exploit joint selectivity through an aggregation.
        // Avoid constructing them for an unreduced grouped build.
        if (multiple_keys && !spec.grouped)
            || rows == 0
            || (plan_has_filter_or_reduction(right) && sel < RF_MAX_SELECTIVITY)
        {
            for (i, name) in &spec.keys {
                let Some(field) = scan_s.field_by_name(name) else {
                    continue;
                };
                if let Some(filter) = ht.build_runtime_filter_at(*i, name, &field.data_type, sel) {
                    filters.push(filter.with_producer_join_id(join_id).advisory());
                }
            }
        }
    }
    for rb in &spec.residual_bounds {
        let Some(field) = scan_s.field_by_name(&rb.scan_col) else {
            continue;
        };
        if let Some(filter) =
            ht.build_residual_bound_rf(rb.build_col_idx, rb.op, &rb.scan_col, &field.data_type)
        {
            filters.push(filter.with_producer_join_id(join_id).advisory());
        }
    }
    filters
}

// Grace can discard the producer and evaluate it again. A stale filter on the
// non-preserved side of a left join would manufacture unmatched rows. Restrict
// reuse to direct scans without transient upstream restrictions or volatile keys.
fn stable_membership(node: &PhysicalPlan, ctx: &ExecutionContext<'_>) -> bool {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        filter: None,
        null_equals_null,
        ..
    } = node
    else {
        return false;
    };
    let [(l, r)] = on.as_slice() else {
        return false;
    };
    let PhysicalPlan::Scan { spec } = right.as_ref() else {
        return false;
    };
    !null_equals_null.contains(&true)
        && goose_ir::properties::equal_slots(l, r, &left.schema_ref(), &right.schema_ref())
            .is_some()
        && spec.limit.is_none()
        && spec.filter_schema().is_ok_and(|fs| {
            spec.filters.iter().all(|e| {
                e.is_infallible_with(Some(&fs), false, &|_| false, None)
                    && !e.any_expr(&mut |x| matches!(x, Expr::Try(_)))
            })
        })
        && ctx
            .catalog
            .get(&spec.table_name)
            .is_some_and(|s| s.supports_stable_rescan())
}

/// If an earlier inner (or semi) join has already restricted the probe key, every
/// matching row of this build has that membership too. Reuse the completed
/// filter's shared payload; the original joins still check equality and multiplicity.
pub(crate) fn sibling_filters(
    nodes: &[&PhysicalPlan],
    built: &[Option<BuiltJoin>],
    spec: &filter_lineage::JoinFilterSpec,
    scan: Option<&Schema>,
    incoming: &[RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> Vec<RuntimeFilter> {
    let Some(scan) = scan else { return Vec::new() };
    let PhysicalPlan::HashJoin {
        right,
        on,
        null_equals_null,
        join_type: JoinType::Inner | JoinType::LeftSemi | JoinType::Left,
        ..
    } = nodes[spec.rev_idx]
    else {
        return Vec::new();
    };
    let build_only = !spec.build_only.is_empty();
    if build_only && ctx.worker_shard.is_some() {
        return Vec::new();
    }
    let schema = right.schema();
    if !on
        .iter()
        .all(|(_, r)| goose_function::expr_is_infallible(r, Some(&schema)))
    {
        return Vec::new();
    }
    let mut filters = Vec::new();
    for (i, name) in spec.keys.iter().chain(&spec.build_only) {
        if null_equals_null.get(*i) == Some(&true) {
            continue;
        }
        let Some(slot) = filter_lineage::column_index(&on[*i].1, &schema) else {
            continue;
        };
        if scan.fields.iter().filter(|f| &f.name == name).count() != 1
            || !scan
                .field_by_name(name)
                .is_some_and(|f| f.data_type == schema.field(slot).data_type)
        {
            continue;
        }
        let Some(dest) = filter_lineage::sibling_column(right, slot, ctx.catalog) else {
            continue;
        };
        for rf in incoming.iter().filter(|rf| {
            !build_only
                && rf.is_advisory()
                && &rf.column_name == name
                && rf.estimated_selectivity < RF_MAX_SELECTIVITY
        }) {
            let mut routed = rf.clone().advisory();
            routed.column_name.clone_from(&dest);
            filters.push(routed);
        }
        for (node, built) in nodes[..spec.rev_idx].iter().zip(built) {
            if !matches!(
                node,
                PhysicalPlan::HashJoin {
                    join_type: JoinType::Inner | JoinType::LeftSemi,
                    ..
                }
            ) {
                continue;
            }
            if build_only
                && (!matches!(
                    built,
                    Some(BuiltJoin::Full {
                        independent_build: true,
                        ..
                    })
                ) || !stable_membership(node, ctx))
            {
                continue;
            }
            let previous = match built {
                Some(BuiltJoin::Full { filters, .. }) => filters.as_slice(),
                Some(BuiltJoin::ElidedExactRf { rf, .. }) => std::slice::from_ref(rf),
                _ => continue,
            };
            for rf in previous.iter().filter(|rf| {
                &rf.column_name == name && rf.estimated_selectivity < RF_MAX_SELECTIVITY
            }) {
                let mut routed = rf.clone().advisory();
                routed.column_name.clone_from(&dest);
                filters.push(routed);
            }
        }
    }
    filters
}

/// Materializes the small preserved side once and derives a probe-side membership filter
/// for the opposite scan (sound for both `LeftSemi` and `LeftAnti`).
pub(crate) fn build_semi_probe_filter(
    plan: &PhysicalPlan,
    keys: &[(usize, String)],
    base: u64,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<
    (
        crate::engine::steps::PipelineSource<'static>,
        Option<crate::engine::steps::StreamStep>,
    ),
    ExecError,
> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        join_type,
        ..
    } = plan
    else {
        unreachable!()
    };
    let (mut probe, lp) = crate::engine::execute_node_stream(left, ctx, &mut None)?;
    if crate::engine::pipeline::decompose::should_short_circuit_empty_join_side(
        *join_type,
        crate::planner::guards::JoinEmptySide::Left,
        right,
        &mut probe,
        ctx,
    )? {
        return Ok((
            crate::engine::steps::PipelineSource::replay(
                crate::spill_buffer::BatchStream::default(),
                plan.schema(),
                lp,
            ),
            None,
        ));
    }
    let left_schema = left.schema();
    let right_schema = right.schema();
    let check_cancelled = || ctx.check_cancelled();
    let filters = crate::operators::hash_join::filter::advisory::build_probe_filters(
        &probe,
        &crate::operators::hash_join::filter::advisory::ProbeFilterSpec {
            keys,
            on,
            left_schema: &left_schema,
            right_schema: &right_schema,
            base,
            is_inner: *join_type == JoinType::Inner,
        },
        &crate::operators::hash_join::filter::advisory::RfBuildContext {
            num_drivers: ctx.config.num_drivers,
            memory_pool: ctx.memory_pool.as_ref(),
            check_cancelled: &check_cancelled,
        },
    )?;
    let source = crate::engine::steps::PipelineSource::replay(probe, left_schema, lp);
    crate::engine::pipeline::join_materialized_probe(plan, source, Some(filters), ctx)
}
