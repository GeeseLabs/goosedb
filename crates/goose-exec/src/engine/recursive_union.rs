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

//! Semi-naive evaluation of recursive CTEs. Each iteration runs the recursive term over the rows
//! added by the previous one and stops when an iteration adds none.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Schema;

use crate::ProfileOperatorKind as Kind;
use crate::distributed::cluster::merge_profile_trees;
use crate::engine::CteResults;
use crate::engine::ExecutionContext;
use crate::engine::execute_node_stream;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::distinct::SetOp;
use crate::operators::distinct::SetOperation;
use crate::operators::distinct::SetResources;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::GenericAggTable;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::ReplayableBatches;
use crate::spill_buffer::SpillableBatchBuffer;

/// A safe filter on the sole external reader can discard intermediate results before
/// storage. The working table and UNION's seen set must still receive every accepted row.
pub(crate) struct OutputFilter {
    schema: Arc<Schema>,
    op: FilterOp,
}

impl OutputFilter {
    pub(crate) fn for_cte(
        cte: &PhysicalCteDef,
        defs: &[PhysicalCteDef],
        mut body: &PhysicalPlan,
    ) -> Option<Self> {
        let PhysicalPlan::RecursiveUnion { id, .. } = &cte.plan else {
            return None;
        };
        while let Some(input) = body.unary_input() {
            if let PhysicalPlan::Filter { predicate, .. } = body
                && let PhysicalPlan::CteRef {
                    id: reader, schema, ..
                } = input
                && reader == id
                && *id == cte.id
            {
                // The unary path excludes other readers in the body. A sibling
                // definition can still need rows that this consumer rejects.
                if defs
                    .iter()
                    .any(|def| def.id != *id && non_self_cte_refs(&def.plan, def.id).contains(id))
                {
                    return None;
                }
                let op = FilterOp::new(predicate.clone(), 0.0, OperatorMetrics::new_arc());
                return op.can_filter_final_groups(schema).then(|| Self {
                    schema: Arc::new(schema.clone()),
                    op,
                });
            }
            body = input;
        }
        None
    }
}

pub(crate) fn execute(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<goose_vector::SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let PhysicalPlan::RecursiveUnion {
        id,
        base,
        step,
        distinct,
        max_iterations,
        schema,
    } = plan
    else {
        return Err(ExecError::internal("Expected a recursive union").into());
    };
    let global = crate::memory_pool::MemoryPool::resolve_host(ctx.memory_pool.as_ref());
    let started_ns = global.monotonic_ns();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let cell = ctx
        .cte_results
        .and_then(|cache| cache.results.lock().get(id).cloned());
    let filter = cell.as_ref().and_then(|cell| cell.output_filter.as_deref());
    let mut fixpoint = Fixpoint::new(*distinct, schema, ctx, Arc::clone(&metrics), filter);

    let base_excluded = HashSet::from([*id]);
    let base_cache = CteResults::scoped_from(ctx.cte_results, &base_excluded);
    let (rows, base_profile) = execute_node_stream(base, &scoped(ctx, &base_cache), sink_summary)?;
    let mut added = fixpoint.absorb(rows)?;
    drop(base_cache);

    let stale = dependent_ctes(step, *id);
    let cache = CteResults::scoped_from(ctx.cte_results, &stale);
    let step_ctx = scoped(ctx, &cache);
    let step_cte_refs = (!step_has_table_scan(step)).then(|| non_self_cte_refs(step, *id));
    let single_driver_config = (ctx.config.num_drivers > 1 && step_cte_refs.is_some()).then(|| {
        let mut config = ctx.config.clone();
        config.num_drivers = 1;
        config
    });
    let mut step_profile: Option<ExecutionProfileNode> = None;
    let mut iterations = 0;
    while added.num_rows() > 0 {
        ctx.check_cancelled()?;
        if *max_iterations != 0 && iterations == *max_iterations {
            exn::bail!(ExecError::new(
                goose_ir::ErrorCode::InvalidRequest,
                format!(
                    "Recursive CTE exceeded the limit of {max_iterations} iterations. Increase it \
                     with SET max_recursion_depth = <N>, add a terminating condition, or use \
                     UNION to drop repeated rows."
                ),
            ));
        }
        iterations += 1;
        let delta_rows = added.num_rows();
        cache.begin_iteration(*id, added, &stale);
        let small_step = delta_rows < ctx.config.batch_size
            && step_cte_refs.as_ref().is_some_and(|refs| {
                refs.iter().all(|&cte_id| {
                    let rows = cache
                        .materialized_rows(cte_id)
                        .or_else(|| ctx.cte_results.and_then(|c| c.materialized_rows(cte_id)));
                    rows.is_none_or(|n| n < ctx.config.batch_size as u64)
                })
            });
        let iter_ctx = match &single_driver_config {
            Some(config) if small_step => ExecutionContext {
                config,
                ..step_ctx.clone()
            },
            _ => step_ctx.clone(),
        };
        let (rows, profile) = execute_node_stream(step, &iter_ctx, sink_summary)?;
        match &mut step_profile {
            Some(total) => merge_profile_trees(total, &profile),
            None => step_profile = Some(profile),
        }
        added = fixpoint.absorb(rows)?;
    }

    let rows = fixpoint.output.finish()?;
    metrics.add_rows_out(rows.num_rows() as u64);
    metrics.add_batches_out(rows.num_batches() as u64);
    metrics.add_wall_ns(global.monotonic_ns().saturating_sub(started_ns));
    Ok((
        rows,
        ExecutionProfileNode {
            kind: Kind::Union,
            rf_meta: Default::default(),
            operator: format!("RecursiveUnionExec (iterations={iterations})"),
            metrics: metrics.snapshot(),
            children: std::iter::once(base_profile).chain(step_profile).collect(),
        },
    ))
}

fn scoped<'a>(ctx: &ExecutionContext<'a>, cache: &'a CteResults) -> ExecutionContext<'a> {
    ExecutionContext {
        cte_results: Some(cache),
        ..ctx.clone()
    }
}

fn step_has_table_scan(plan: &PhysicalPlan) -> bool {
    let mut has_scan = false;
    plan.visit(&mut |node| {
        has_scan |= matches!(node, PhysicalPlan::Scan { .. });
    });
    has_scan
}

fn non_self_cte_refs(plan: &PhysicalPlan, self_id: u64) -> Vec<u64> {
    let mut refs = HashSet::new();
    plan.visit(&mut |node| {
        if let PhysicalPlan::CteRef { id, .. } = node
            && *id != self_id
        {
            refs.insert(*id);
        }
    });
    refs.into_iter().collect()
}

/// CTEs defined in the recursive term that read the working table and change every iteration.
fn dependent_ctes(step: &PhysicalPlan, id: u64) -> HashSet<u64> {
    let mut dependent = HashSet::from([id]);
    loop {
        let known = dependent.len();
        step.visit(&mut |node| {
            let PhysicalPlan::WithCtes { ctes, .. } = node else {
                return;
            };
            for def in ctes {
                let mut reads = false;
                def.plan.visit(&mut |node| {
                    reads |= matches!(node, PhysicalPlan::CteRef { id, .. } if dependent.contains(id));
                });
                if reads {
                    dependent.insert(def.id);
                }
            }
        });
        if dependent.len() == known {
            return dependent;
        }
    }
}

/// Rows accepted so far. The output can spill. The index of distinct rows stays in memory.
struct Fixpoint<'a> {
    ctx: &'a ExecutionContext<'a>,
    schema: Arc<Schema>,
    resources: SetResources,
    seen: Option<(GenericAggTable, MemoryReservation)>,
    output: SpillableBatchBuffer,
    filter: Option<&'a OutputFilter>,
}

impl<'a> Fixpoint<'a> {
    fn new(
        distinct: bool,
        schema: &Schema,
        ctx: &'a ExecutionContext<'a>,
        metrics: Arc<OperatorMetrics>,
        filter: Option<&'a OutputFilter>,
    ) -> Self {
        let resources = SetResources {
            pool: ctx.memory_pool.clone(),
            spill: ctx.spill_runtime.clone(),
            metrics,
        };
        let output = Self::buffer(&resources, "RecursiveUnionOutput", ctx.config.batch_size);
        Self {
            ctx,
            schema: Arc::new(schema.clone()),
            seen: distinct.then(|| (GenericAggTable::for_set(schema), resources.charge())),
            output,
            filter,
            resources,
        }
    }

    fn buffer(
        resources: &SetResources,
        label: &'static str,
        batch_size: usize,
    ) -> SpillableBatchBuffer {
        SpillableBatchBuffer::new(
            resources.pool.clone(),
            resources.spill.clone(),
            Arc::clone(&resources.metrics),
            label,
        )
        .coalesce(batch_size)
    }

    fn materialize(&self, rows: BatchStream) -> exn::Result<ReplayableBatches, ExecError> {
        rows.into_replayable(
            Self::buffer(
                &self.resources,
                "RecursiveWorkingTable",
                self.ctx.config.batch_size,
            ),
            &|| self.ctx.check_cancelled(),
        )
    }

    /// Appends `rows` to the output, without rows already present for UNION, and returns what was
    /// added as the next working table.
    fn absorb(&mut self, rows: BatchStream) -> exn::Result<ReplayableBatches, ExecError> {
        let added = if let Some((seen, charge)) = &mut self.seen {
            let operation = SetOperation {
                resources: self.resources.clone(),
                schema: Arc::clone(&self.schema),
                op: SetOp::Except,
                all: false,
                cancelled: self.ctx.effective_cancelled(),
                parent_cancelled: self.ctx.parent_cancelled,
                batch_size: self.ctx.config.batch_size,
            };
            let mut fresh = Self::buffer(
                &self.resources,
                "RecursiveWorkingTable",
                self.ctx.config.batch_size,
            );
            charge.try_resize(seen.approx_memory_bytes())?;
            operation.visit(&rows, |batch, hashes| {
                let row_ids: Vec<_> = (0..batch.num_rows as u32).collect();
                let mut selected = Vec::new();
                let mut known = seen.num_groups;
                seen.visit_set_keys::<true>(batch, &row_ids, hashes, charge, |row, group| {
                    if group == Some(known) {
                        known += 1;
                        selected.push(row);
                    }
                })?;
                charge.try_resize(seen.approx_memory_bytes())?;
                if selected.is_empty() {
                    return Ok(());
                }
                fresh.push(batch.take(&selected))
            })?;
            self.materialize(fresh.finish()?)?
        } else {
            self.materialize(rows)?
        };
        // Read with the consumer's column IDs when evaluating its predicate.
        let layout = self.filter.map_or(&self.schema, |filter| &filter.schema);
        added
            .reader(Arc::clone(layout))
            .visit_batches(self.resources.pool.as_ref(), |batch| {
                self.ctx.check_cancelled()?;
                if let Some(filter) = self.filter {
                    if let Some(mut selected) = filter.op.process(batch)? {
                        selected.schema = Arc::clone(&self.schema);
                        self.output.push(selected.into_compact())?;
                    }
                    return Ok(());
                }
                self.output.push(batch)
            })?;
        Ok(added)
    }
}
