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

//! Runtime application and post-grouping payload recovery for planner-prepared
//! [`DeferredKeyPlan`] rewrites.

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::grouping::bare_column_index;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::project::ProjectOp;
use crate::planner::grouping::DeferredKeyPlan;
use crate::planner::grouping::DeferredSuffixStep;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub struct DeferredFdRecovery {
    table: Arc<HashJoinTable>,
    anchor_reduced_idx: usize,
    /// For each original group position `0..orig_group_len`:
    /// `Ok(reduced_idx)` for kept group keys, or `Err(orig_right_col)` for deferred FD keys.
    pub(crate) group_slots: Vec<Result<usize, usize>>,
    pub(crate) reduced_group_len: usize,
}

/// Applies the first planner-prepared [`DeferredKeyPlan`] whose runtime pipeline steps,
/// retention memory budget, and integer join-key uniqueness checks succeed.
pub fn apply_deferred_key_plans(
    steps: &mut Vec<StreamStep>,
    plans: &[DeferredKeyPlan],
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    plans
        .iter()
        .find_map(|plan| apply_one_deferred_key_plan(steps, plan, retention_limit))
}

fn suffix_matches(suffix: &[StreamStep], expected: &[DeferredSuffixStep]) -> bool {
    if suffix.len() != expected.len() {
        return false;
    }
    suffix
        .iter()
        .zip(expected)
        .all(|(step, spec)| match (step, spec) {
            (StreamStep::Project { op, .. }, DeferredSuffixStep::Project { output_schema }) => {
                op.output_schema.as_ref() == output_schema
            }
            (
                StreamStep::HashJoinProbe {
                    table,
                    residual_filter: None,
                    probe_schema,
                    output_schema,
                    ..
                },
                DeferredSuffixStep::HashJoinProbe {
                    probe_schema: exp_probe,
                    output_schema: exp_out,
                },
            ) => {
                table.join_type == JoinType::Inner
                    && table.single_integer_key_col().is_some()
                    && probe_schema == exp_probe
                    && output_schema.as_ref() == exp_out
            }
            _ => false,
        })
}

fn apply_one_deferred_key_plan(
    steps: &mut Vec<StreamStep>,
    plan: &DeferredKeyPlan,
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    let index = steps.len().checked_sub(plan.suffix_len)?;
    let (prefix, suffix) = steps.split_at_mut(index + 1);
    let Some(StreamStep::HashJoinProbe {
        table,
        residual_filter: None,
        probe_schema,
        output_schema,
        output_projection,
        ..
    }) = prefix.last_mut()
    else {
        return None;
    };
    if table.retained_bytes() > retention_limit
        || table.join_type != JoinType::Inner
        || probe_schema != &plan.probe_schema
        || output_schema.as_ref() != &plan.join_output_schema
        || table
            .single_integer_key_col()
            .is_none_or(|(col, _)| col != plan.orig_build_key_col)
        || !suffix_matches(suffix, &plan.suffix_steps)
    {
        return None;
    }

    // Verify integer key uniqueness only after runtime shape and retention checks pass.
    // Check smaller builds first so duplicate small tables fail before large ones.
    let mut tables_to_verify = Vec::with_capacity(1 + plan.suffix_join_offsets.len());
    tables_to_verify.push((table.build_batch.num_rows, table.as_ref()));
    for &suffix_offset in &plan.suffix_join_offsets {
        if let StreamStep::HashJoinProbe { table: t, .. } = &suffix[suffix_offset] {
            tables_to_verify.push((t.build_batch.num_rows, t.as_ref()));
        } else {
            return None;
        }
    }
    tables_to_verify.sort_unstable_by_key(|(rows, _)| *rows);
    for (_, t) in tables_to_verify {
        t.unique_integer_key_col()?;
    }

    let restore = plan
        .restore_exprs
        .as_ref()
        .map(|exprs| StreamStep::Project {
            op: ProjectOp::new_compiled(
                exprs.clone(),
                &plan.new_join_out_schema,
                Arc::clone(output_schema),
                OperatorMetrics::new_arc(),
            ),
            name: "ProjectExec (deferred payload)".into(),
        });
    *output_projection = Some((plan.left_idxs.clone(), plan.new_right_idxs.clone()));
    *output_schema = Arc::new(plan.new_join_out_schema.clone());
    let recovery = DeferredFdRecovery {
        table: Arc::clone(table),
        anchor_reduced_idx: plan.anchor_reduced_idx,
        group_slots: plan.group_slots.clone(),
        reduced_group_len: plan.reduced_group_len,
    };
    if let Some(restore) = restore {
        steps.insert(index + 1, restore);
    }
    Some((
        plan.kept_group_exprs.clone(),
        plan.effective_input.clone(),
        plan.reduced_agg_schema.clone(),
        recovery,
    ))
}

impl DeferredFdRecovery {
    pub(crate) fn rank_order(
        &self,
        reduced: &Schema,
        order: &[SortExpr],
        slots: &[usize],
    ) -> Option<Vec<SortExpr>> {
        order
            .iter()
            .zip(slots)
            .map(|(s, &i)| {
                let slot = if i < self.group_slots.len() {
                    self.group_slots[i].ok()?
                } else {
                    i - self.group_slots.len() + self.reduced_group_len
                };
                let field = reduced.fields.get(slot)?;
                let column = goose_ir::col_with_id(
                    field.column_id(),
                    field.qualifier.clone(),
                    field.name.clone(),
                    field.data_type.clone(),
                );
                (bare_column_index(&column, reduced) == Some(slot))
                    .then(|| SortExpr::new(column, s.asc, s.nulls_first))
            })
            .collect()
    }
}

pub(crate) fn rank_before_recovery(
    batches: BatchStream,
    schema: Arc<Schema>,
    order: Vec<SortExpr>,
    fetch: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let metrics = OperatorMetrics::new_arc();
    let order = crate::operators::sort::SortPrograms::new(Arc::new(order));
    let mut heap = crate::engine::pipeline::topn_state(fetch, &schema, &order, &metrics, ctx);
    while let Some(batch) = batches.next_batch()? {
        ctx.check_cancelled()?;
        heap.ingest(&batch)?;
    }
    crate::engine::merge_topn_states(
        vec![heap],
        crate::engine::FinishSortParams {
            schema,
            sort_exprs: &order.exprs,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            skip: 0,
            fetch: Some(fetch),
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
    )
}

pub(crate) fn reconstruct_deferred_fd_batches(
    fd: &DeferredFdRecovery,
    schema: &Schema,
    needed_output_cols: Option<&[bool]>,
    out_batches: BatchStream,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
) -> exn::Result<BatchStream, ExecError> {
    let out_schema = Arc::new(schema.clone());
    let reconstruct = |batch: RowVector| -> exn::Result<RowVector, ExecError> {
        let mut cols = Vec::with_capacity(schema.len());
        let mut build_rows = None;
        for (gi, slot) in fd.group_slots.iter().enumerate() {
            match *slot {
                Ok(reduced_idx) => cols.push(batch.columns[reduced_idx].clone()),
                Err(orig_right_col) => {
                    if needed_output_cols.is_some_and(|need| !need[gi]) {
                        cols.push(Vector::new_null(
                            schema.field(gi).data_type.clone(),
                            batch.num_rows,
                        ));
                    } else {
                        let rows = build_rows.get_or_insert_with(|| {
                            fd.table
                                .unique_build_rows(&batch.columns[fd.anchor_reduced_idx])
                        });
                        cols.push(fd.table.gather_build_rows(rows, orig_right_col)?);
                    }
                }
            }
        }
        for agg_col in &batch.columns[fd.reduced_group_len..] {
            cols.push(agg_col.clone());
        }
        RowVector::new_with_rows(Arc::clone(&out_schema), cols, batch.num_rows)
            .map_err(ExecError::from_vector)
    };
    map_group_output(out_batches, ctx, metrics, reconstruct)
}

pub(crate) fn map_group_output(
    out_batches: BatchStream,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    reconstruct: impl Fn(RowVector) -> exn::Result<RowVector, ExecError>,
) -> exn::Result<BatchStream, ExecError> {
    let mut out = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "HashAggRecoveredOutput",
    );
    while let Some(batch) = out_batches.next_batch()? {
        ctx.check_cancelled()?;
        out.push(reconstruct(batch)?)?;
    }
    out.finish()
}
