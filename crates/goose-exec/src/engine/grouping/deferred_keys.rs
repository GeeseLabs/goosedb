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

//! Defer group keys that a unique single-integer join build determines, then recover
//! them from the retained build table after grouping.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::GroupingRequest;
use super::bare_column_index;
use crate::engine::ExecutionContext;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::project::ProjectOp;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub struct DeferredFdRecovery {
    table: Arc<HashJoinTable>,
    anchor_reduced_idx: usize,
    /// For each original group position `0..orig_group_len`:
    /// `Ok(reduced_idx)` for kept group keys, or `Err(orig_right_col)` for deferred FD keys.
    pub(super) group_slots: Vec<Result<usize, usize>>,
    pub(super) reduced_group_len: usize,
}

/// O(1) structural check for a single-integer inner join whose build key can
/// stand in for an equal, losslessly comparable probe column once verified unique.
pub(super) fn single_integer_inner_keys(
    table: &HashJoinTable,
    probe_keys: &[Expr],
    probe_schema: &Schema,
) -> Option<(usize, Option<usize>)> {
    let [probe] = probe_keys else { return None };
    if table.join_type != JoinType::Inner {
        return None;
    }
    let (build, build_type) = table.single_integer_key_col()?;
    let probe = bare_column_index(probe, probe_schema).filter(|&i| {
        let ty = &probe_schema.field(i).data_type;
        *ty == build_type
            || matches!(
                (ty, &build_type),
                (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
            )
    });
    Some((build, probe))
}

pub(super) struct BuildLineage<'a> {
    pub(super) group_input: &'a Schema,
    pub(super) columns: Vec<Option<usize>>,
    pub(super) protected: HashSet<usize>,
    pub(super) suffix_joins: Vec<usize>,
}

/// Trace a build's columns structurally through direct projections and subsequent
/// single-integer inner probes. Records suffix join indices whose uniqueness must
/// be verified before committing deferral.
pub(super) fn through_single_int_probes<'a>(
    steps: &'a [StreamStep],
    mut schema: &'a Schema,
) -> Option<BuildLineage<'a>> {
    let mut columns: Vec<_> = (0..schema.len()).map(Some).collect();
    let mut protected = HashSet::new();
    let mut suffix_joins = Vec::new();
    for (step_idx, step) in steps.iter().enumerate() {
        match step {
            StreamStep::Project { op, .. } => {
                columns = op
                    .exprs
                    .iter()
                    .map(|e| columns.get(bare_column_index(e, schema)?).copied())
                    .collect::<Option<_>>()?;
                schema = &op.output_schema;
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } if probe_schema == schema => {
                let (_, probe) = single_integer_inner_keys(table, probe_keys, schema)?;
                suffix_joins.push(step_idx);
                if let Some(slot) = *columns.get(probe?)? {
                    protected.insert(slot);
                }
                columns = (0..output_schema.len())
                    .map(|i| {
                        let (left, _) = crate::planner::properties::join_input_slots(
                            i,
                            schema.len(),
                            output_projection.as_ref(),
                        );
                        left.and_then(|j| columns[j])
                    })
                    .collect();
                schema = output_schema;
            }
            _ => return None,
        }
    }
    Some(BuildLineage {
        group_input: schema,
        columns,
        protected,
        suffix_joins,
    })
}

pub fn try_defer_unique_join_group_keys(
    steps: &mut Vec<StreamStep>,
    req: &GroupingRequest<'_, '_>,
    rank_slots: &[usize],
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    if req.mode != HashAggMode::Single
        || !req.default_groups.is_empty()
        || req.group_exprs.len() < 2
    {
        return None;
    }
    (0..steps.len())
        .rev()
        .find_map(|i| defer_build_keys(steps, i, req, rank_slots, retention_limit))
}

fn defer_build_keys(
    steps: &mut Vec<StreamStep>,
    index: usize,
    req: &GroupingRequest<'_, '_>,
    rank_slots: &[usize],
    retention_limit: usize,
) -> Option<(Vec<Expr>, Schema, Schema, DeferredFdRecovery)> {
    let (schema, group_exprs, aggr_exprs) = (req.schema, &req.group_exprs, req.aggr_exprs);
    let (prefix, suffix) = steps.split_at_mut(index + 1);
    let Some(StreamStep::HashJoinProbe {
        table,
        probe_keys,
        residual_filter: None,
        probe_schema,
        output_schema,
        output_projection,
        ..
    }) = prefix.last_mut()
    else {
        return None;
    };
    if table.retained_bytes() > retention_limit {
        return None;
    }
    let (orig_build_key_col, probe_key_col) =
        single_integer_inner_keys(table, probe_keys, probe_schema)?;
    let join_out_schema = output_schema.as_ref();
    let (left_idxs, right_idxs): (Vec<usize>, Vec<usize>) = match output_projection {
        Some((l, r)) => (l.clone(), r.clone()),
        None => (
            (0..probe_schema.len()).collect(),
            (0..table.build_batch.schema.len()).collect(),
        ),
    };
    if left_idxs.len() + right_idxs.len() != join_out_schema.len() {
        return None;
    }
    let BuildLineage {
        group_input,
        columns,
        mut protected,
        suffix_joins,
    } = through_single_int_probes(suffix, join_out_schema)?;
    let mut referenced = HashSet::new();
    for expr in aggr_exprs.iter().chain(
        group_exprs
            .iter()
            .filter(|e| bare_column_index(e, group_input).is_none()),
    ) {
        expr.referenced_ids_in(group_input, &mut referenced);
    }
    for key in referenced {
        group_input.index_of_id(key)?;
        for (field, &slot) in group_input.fields.iter().zip(&columns) {
            if field.column_id() == key {
                protected.extend(slot);
            }
        }
    }
    let group_join_cols: Vec<_> = group_exprs
        .iter()
        .map(|e| bare_column_index(e, group_input).and_then(|i| columns[i]))
        .collect();
    let anchor_group_idx = group_join_cols.iter().position(|slot| {
        slot.is_some_and(|i| {
            left_idxs.get(i).map_or_else(
                || right_idxs[i - left_idxs.len()] == orig_build_key_col,
                |&left| Some(left) == probe_key_col,
            )
        })
    })?;

    // Keep secondary sort keys if another payload can still be recovered. When
    // every dependent field participates in ordering, favor narrow aggregation.
    let order_columns: HashSet<_> = rank_slots
        .iter()
        .filter_map(|&i| *group_join_cols.get(i)?)
        .collect();
    if group_join_cols.iter().flatten().any(|i| {
        let right = i
            .checked_sub(left_idxs.len())
            .and_then(|r| right_idxs.get(r));
        right.is_some_and(|&r| r != orig_build_key_col)
            && !protected.contains(i)
            && !order_columns.contains(i)
    }) {
        protected.extend(order_columns);
    }
    // Every other bare build-side group column (not referenced by aggregates) is functionally
    // determined by the anchor key and can be deferred until after aggregation.
    let mut kept_group_exprs = Vec::with_capacity(group_exprs.len());
    let mut kept_agg_fields = Vec::with_capacity(schema.len());
    let mut group_slots = Vec::with_capacity(group_exprs.len());
    let mut deferred_join_outs = HashSet::new();
    for (gi, (g, slot)) in group_exprs.iter().zip(group_join_cols).enumerate() {
        let deferred = slot.and_then(|i| {
            let right = *right_idxs.get(i.checked_sub(left_idxs.len())?)?;
            (right != orig_build_key_col && !protected.contains(&i)).then_some((i, right))
        });
        if let Some((i, right)) = deferred {
            deferred_join_outs.insert(i);
            group_slots.push(Err(right));
        } else {
            group_slots.push(Ok(kept_group_exprs.len()));
            kept_group_exprs.push(g.clone());
            kept_agg_fields.push(schema.field(gi).clone());
        }
    }
    if deferred_join_outs.is_empty() {
        return None;
    }
    let anchor_reduced_idx = group_slots[anchor_group_idx].ok()?;

    // Verify integer key uniqueness only after structural deferral checks succeed.
    // Check smaller builds first so duplicate small tables fail before large ones.
    let mut tables_to_verify = Vec::with_capacity(1 + suffix_joins.len());
    tables_to_verify.push((table.build_batch.num_rows, table.as_ref()));
    for &suffix_idx in &suffix_joins {
        if let StreamStep::HashJoinProbe { table: t, .. } = &suffix[suffix_idx] {
            tables_to_verify.push((t.build_batch.num_rows, t.as_ref()));
        }
    }
    tables_to_verify.sort_unstable_by_key(|(rows, _)| *rows);
    for (_, t) in tables_to_verify {
        t.unique_integer_key_col()?;
    }

    // Prune deferred right-side columns out of the HashJoinProbe step so they are never gathered
    // across raw probe rows.
    let new_right_idxs = right_idxs
        .into_iter()
        .enumerate()
        .filter_map(|(i, right)| {
            (!deferred_join_outs.contains(&(left_idxs.len() + i))).then_some(right)
        })
        .collect();
    let new_join_out_schema = Schema::new(
        join_out_schema
            .fields
            .iter()
            .enumerate()
            .filter(|(i, _)| !deferred_join_outs.contains(i))
            .map(|(_, field)| field.clone())
            .collect(),
    );
    // Intermediate operators retain their bound positions. Restore elided slots
    // with typed constants; the proof above excludes all uses except passthroughs.
    let restore = if suffix.is_empty() {
        None
    } else {
        let exprs = join_out_schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if deferred_join_outs.contains(&i) {
                    Some(goose_ir::lit(ScalarValue::Null(f.data_type.clone())))
                } else {
                    let e = goose_ir::col_ref(f);
                    bare_column_index(&e, &new_join_out_schema)?;
                    Some(e)
                }
            })
            .collect::<Option<_>>()?;
        Some(StreamStep::Project {
            op: ProjectOp::new_compiled(
                exprs,
                &new_join_out_schema,
                Arc::clone(output_schema),
                OperatorMetrics::new_arc(),
            ),
            name: "ProjectExec (deferred payload)".into(),
        })
    };
    let effective_input = if restore.is_some() {
        group_input.clone()
    } else {
        new_join_out_schema.clone()
    };
    *output_projection = Some((left_idxs, new_right_idxs));
    *output_schema = Arc::new(new_join_out_schema);
    let reduced_group_len = kept_group_exprs.len();
    kept_agg_fields.extend_from_slice(&schema.fields[group_exprs.len()..]);
    let reduced_agg_schema = Schema::new(kept_agg_fields);

    let recovery = DeferredFdRecovery {
        table: Arc::clone(table),
        anchor_reduced_idx,
        group_slots,
        reduced_group_len,
    };
    if let Some(restore) = restore {
        steps.insert(index + 1, restore);
    }
    Some((
        kept_group_exprs,
        effective_input,
        reduced_agg_schema,
        recovery,
    ))
}

impl DeferredFdRecovery {
    pub(super) fn rank_order(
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

pub(super) fn rank_before_recovery(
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

pub(super) fn reconstruct_deferred_fd_batches(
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

pub(super) fn map_group_output(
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
