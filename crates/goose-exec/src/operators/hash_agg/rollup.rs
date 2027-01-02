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

//! Prefix-chain detection and crate-internal cascading rollup execution.

pub(crate) use self::exec::RollupCancel;
pub(crate) use self::exec::RollupPlan;
pub(crate) use self::exec::RollupResources;
pub(crate) use self::exec::execute;
pub use self::exec::prefix_chain;

pub(crate) mod exec {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::Field;
    use goose_ir::hash::TableSet;

    use crate::HashAggMode;
    use crate::OperatorMetrics;
    use crate::config::ExecutionConfig;
    use crate::engine::grouping::sink::AggregateSink;
    use crate::error::ExecError;
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;
    use crate::operators::hash_agg::AggSlot;
    use crate::operators::hash_agg::Arc;
    use crate::operators::hash_agg::DataType;
    use crate::operators::hash_agg::Expr;
    use crate::operators::hash_agg::HashAggExec;
    use crate::operators::hash_agg::RollupPruneSpec;
    use crate::operators::hash_agg::RowVector;
    use crate::operators::hash_agg::ScalarValue;
    use crate::operators::hash_agg::Schema;
    use crate::operators::hash_agg::Vector;
    use crate::operators::hash_agg::run_partition_merge_tasks;
    use crate::operators::hash_agg::spill;
    use crate::spill_buffer::BatchStream;
    use crate::spill_buffer::PrechargedBatch;
    use crate::spill_buffer::SpillableBatchBuffer;
    use crate::spill_buffer::try_precharge_batch;

    pub fn prefix_chain(sets: &[Vec<Expr>], n: usize) -> bool {
        let Some(first) = sets.first() else {
            return false;
        };
        if sets.len() < 2 || first.len() <= n || sets.iter().any(|s| s.len() != first.len()) {
            return false;
        }
        let positions: Vec<_> = (0..n)
            .filter(|&i| matches!(first[i], Expr::Column { .. }))
            .collect();
        if positions.is_empty() {
            return false;
        }
        // Different levels must remain distinguishable even when real keys are NULL.
        let tagged = (0..n).any(|i| {
            let mut seen = TableSet::default();
            sets.iter()
                .all(|s| matches!(&s[i],Expr::Literal(v) if !v.is_null() && seen.insert(v)))
        });
        let mut prev = positions.len() + 1;
        tagged
            && sets.iter().all(|s| {
                if s[n..] != first[n..] || !s[n..].iter().all(|e| matches!(e, Expr::Column { .. }))
                {
                    return false;
                }
                let width = positions.iter().take_while(|&&i| s[i] == first[i]).count();
                let ok = width < prev
                    && positions[width..]
                        .iter()
                        .all(|&i| matches!(&s[i],Expr::Literal(v) if v.is_null()))
                    && (0..n).all(|i| positions.contains(&i) || matches!(s[i], Expr::Literal(_)));
                prev = width;
                ok
            })
    }
    /// Prepare the swaps once for all batches at the finest level. The suffix of
    /// `order` contains exactly the input columns not yet used by the projection.
    pub fn permutation_swaps(indices: &[usize], width: usize) -> Option<Vec<(usize, usize)>> {
        if indices.len() != width {
            return None;
        }
        let mut order: Vec<_> = (0..width).collect();
        let mut swaps = Vec::new();
        for (target, source) in indices.iter().enumerate() {
            let from = target + order[target..].iter().position(|i| i == source)?;
            if from != target {
                order.swap(target, from);
                swaps.push((target, from));
            }
        }
        Some(swaps)
    }

    pub fn rollup_memory_limit(
        pool: Option<&Arc<MemoryPool>>,
        config: &ExecutionConfig,
    ) -> Option<usize> {
        pool.filter(|p| p.is_bounded())
            .map(|p| p.limit_bytes())
            .or(config.memory_limit_bytes)
    }

    /// Cancellation flags observed between batches, levels and emitted windows.
    #[derive(Clone, Copy, Default)]
    pub struct RollupCancel<'a> {
        pub cancelled: Option<&'a AtomicBool>,
        pub parent_cancelled: Option<&'a AtomicBool>,
    }

    impl RollupCancel<'_> {
        fn check(&self) -> exn::Result<(), ExecError> {
            spill::check_cancelled(self.cancelled, self.parent_cancelled)
        }
    }

    /// Each driver claims batches from the shared input, so at most one input batch per
    /// driver is resident next to its table and every claimed batch is released after use.
    pub fn ingest_rollup_driver(
        sink: &mut AggregateSink,
        partial_schema: &Arc<Schema>,
        indices: &[usize],
        input: &BatchStream,
        pool: Option<&Arc<MemoryPool>>,
        cancel: RollupCancel<'_>,
        rows: &AtomicUsize,
    ) -> exn::Result<(), ExecError> {
        // Claim the frame outside the sink lock so replay can evict this driver's groups.
        let check = || cancel.check();
        while let Some((b, input_charge)) =
            input.next_charged_batch_checking(pool.cloned(), "CascadingRollupInput", &check)?
        {
            rows.fetch_add(b.active_rows(), Ordering::Relaxed);
            let mut projected = RowVector::new_with_rows(
                Arc::clone(partial_schema),
                indices.iter().map(|&i| b.column(i).clone()).collect(),
                b.num_rows,
            )
            .map_err(ExecError::from_vector)?;
            projected.selection = b.selection.clone();
            drop(b);
            sink.ingest_with_cancel(projected, None, &check)?;
            drop(input_charge);
        }
        Ok(())
    }

    /// Input already grouped on the finest keys is that level's partial state. Project it
    /// into a spillable buffer instead of rebuilding a hash table.
    fn project_grouped_level(
        input: BatchStream,
        partial_schema: &Arc<Schema>,
        indices: &[usize],
        width: usize,
        mut out: SpillableBatchBuffer,
        cancel: RollupCancel<'_>,
    ) -> exn::Result<(BatchStream, usize), ExecError> {
        let swaps = permutation_swaps(indices, width);
        let check = || cancel.check();
        let mut rows = 0usize;
        while let Some((b, mut charge)) =
            input.next_charged_batch_checking(out.pool(), "CascadingRollupInput", &check)?
        {
            if b.active_rows() == 0 {
                continue;
            }
            rows += b.active_rows();
            let b = if b.selection.is_some() {
                b.compact()
            } else {
                b
            };
            let columns = match &swaps {
                Some(swaps) => {
                    let mut columns = b.columns;
                    for &(left, right) in swaps {
                        columns.swap(left, right);
                    }
                    columns
                }
                None => indices.iter().map(|&i| b.column(i).clone()).collect(),
            };
            let projected = RowVector::new_with_rows(partial_schema.clone(), columns, b.num_rows)
                .map_err(ExecError::from_vector)?;
            out.push_with_charge(projected, Some(&mut charge))?;
        }
        Ok((out.finish()?, rows))
    }

    /// Execution resources shared across all levels of a cascading rollup.
    #[derive(Clone, Copy)]
    pub struct RollupResources<'a> {
        pub config: &'a ExecutionConfig,
        pub shard: Option<(usize, usize)>,
        pub pool: Option<&'a Arc<MemoryPool>>,
        pub spill_runtime: Option<&'a Arc<dyn goose_vector::SpillRuntime>>,
        pub cancel: RollupCancel<'a>,
    }

    /// Logical layout and expression metadata for a cascading prefix rollup.
    pub struct RollupPlan<'a> {
        pub sets: &'a [Vec<Expr>],
        pub groups: &'a [Expr],
        pub args: &'a [Expr],
        pub schema: &'a Schema,
        pub defaults: &'a [Vec<ScalarValue>],
        pub partial_result_types: Option<&'a [DataType]>,
        pub prune: Option<&'a RollupPruneSpec>,
        pub decode_slots: &'a [Option<Vector>],
        pub level0_grouped: bool,
    }

    /// Merges one level's input states into combined partial states for the next level and
    /// this level's output. Under a bounded pool with a spill runtime, drivers flush their
    /// tables to radix partitions whenever a batch would exceed the budget.
    fn aggregate_level(
        mut agg: HashAggExec,
        input: BatchStream,
        partial_schema: &Arc<Schema>,
        indices: &[usize],
        count: usize,
        res: RollupResources<'_>,
    ) -> exn::Result<(BatchStream, usize), ExecError> {
        let RollupResources {
            config,
            pool,
            spill_runtime,
            cancel,
            ..
        } = res;
        agg.enable_shared_partitions(
            partial_schema,
            config.num_drivers,
            rollup_memory_limit(pool, config),
            spill_runtime.is_some(),
        );
        if input.num_rows() > 0 {
            agg.size_rollup_partitions(input.num_rows(), count);
        }
        let batch_size = config.batch_size.max(1);
        // Ingestion uses Final to merge state columns. Both the next level and this
        // level's output consume the combined states without evaluating raw arguments.
        let mut combine = agg.clone();
        combine.mode = HashAggMode::Partial;
        combine.output_schema = partial_schema.clone();
        let combine = Arc::new(combine);
        let spill = spill_runtime
            .filter(|_| agg.memory_limit().is_some() && agg.can_spill())
            .map(|runtime| {
                Arc::new(spill::AggSpillCoordinator::new(
                    Arc::clone(&combine),
                    runtime.clone(),
                    batch_size,
                    pool.map(Arc::as_ref),
                    count,
                ))
            });
        let rows = AtomicUsize::new(0);
        let agg = Arc::new(agg);
        let sinks = run_partition_merge_tasks((0..count).collect(), count, |_| {
            let mut sink = AggregateSink::ordinary(agg.clone(), spill.clone(), pool.cloned());
            ingest_rollup_driver(
                &mut sink,
                partial_schema,
                indices,
                &input,
                pool,
                cancel,
                &rows,
            )?;
            Ok(vec![sink])
        })?;
        drop(input);
        cancel.check()?;
        // Keep every driver registered until the last claimed frame has been read.
        let states = sinks
            .into_iter()
            .map(AggregateSink::finish_ordinary)
            .collect::<exn::Result<Vec<_>, _>>()?;
        let partials = if let Some(coord) = &spill {
            coord.finalize(
                states,
                None,
                pool.cloned(),
                cancel.cancelled,
                cancel.parent_cancelled,
            )?
        } else {
            let (states, charges): (Vec<_>, Vec<_>) = states.into_iter().unzip();
            let batches = combine.finalize_parallel(states, count, batch_size)?;
            drop(charges);
            let mut out = SpillableBatchBuffer::new(
                pool.cloned(),
                spill_runtime.cloned(),
                combine.metrics.clone(),
                "CascadingRollupPartial",
            );
            for batch in batches {
                cancel.check()?;
                out.push(batch)?;
            }
            out.finish()?
        };
        Ok((partials, rows.into_inner()))
    }

    pub fn execute(
        mut current: BatchStream,
        mut input: Schema,
        plan: RollupPlan<'_>,
        res: RollupResources<'_>,
        output: &mut SpillableBatchBuffer,
    ) -> exn::Result<(), ExecError> {
        let RollupPlan {
            sets,
            groups,
            args,
            schema,
            defaults,
            partial_result_types,
            prune,
            decode_slots,
            level0_grouped,
        } = plan;
        let RollupResources {
            config,
            shard,
            pool,
            spill_runtime,
            cancel,
        } = res;
        let n = groups.len();
        if !prefix_chain(sets, n)
            || partial_result_types.map_or(schema.len() != n + args.len(), |ts| {
                ts.len() != args.len() || schema.len() != sets[0].len()
            })
        {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Invalid prefix rollup layout",
            )));
        }
        if let Some(spec) = prune
            && (partial_result_types.is_none()
                || spec.final_schema.len() != n + args.len()
                || spec.complete_levels == 0
                || spec.complete_levels >= sets.len()
                || spec.partition_limit == 0)
        {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Invalid pruned prefix rollup specification",
            )));
        }
        let state_fields = sets[0][n..]
            .iter()
            .map(|e| e.to_field(&input))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ExecError::from)?;
        let metrics = OperatorMetrics::new_arc();
        let out_schema = Arc::new(schema.clone());
        // Reducing each complete-level batch to its rank prefix avoids materializing
        // lower-level rows into `output`.
        let prune_state = if let Some(spec) = prune {
            let rank_prefix = crate::operators::window::RankPrefix::new(
                &spec.window_exprs,
                Some(spec.partition_limit),
            )
            .ok_or_else(|| ExecError::invalid_sql("Invalid pruned rollup window expression"))?;
            let mut eval_fields = Vec::with_capacity(n + args.len() + state_fields.len());
            eval_fields.extend(spec.final_schema.fields.iter().cloned());
            for (i, f) in out_schema.fields[n..].iter().enumerate() {
                eval_fields.push(Field::new(
                    format!("__prune_state_{i}"),
                    f.data_type.clone(),
                    f.nullable,
                ));
            }
            let eval_schema = Arc::new(Schema::new(eval_fields));
            let win_names: Vec<String> = (0..spec.window_exprs.len())
                .map(|i| format!("__rollup_rank_prefix_{i}"))
                .collect();
            let win_out_schema = goose_ir::WindowExpr::stage_schema(
                &spec.window_exprs,
                &win_names,
                Some(spec.partition_limit),
                &eval_schema,
            )
            .map_err(ExecError::from)?;
            Some((
                spec,
                eval_schema,
                win_out_schema,
                rank_prefix,
                Vec::<RowVector>::new(),
                0usize,
                0usize,
                MemoryReservation::new(pool.cloned(), "RollupPruneCandidates"),
            ))
        } else {
            None
        };
        let mut prune_state = prune_state;
        for (level_idx, set) in sets.iter().enumerate() {
            cancel.check()?;
            let keys: Vec<_> = set[..n]
                .iter()
                .filter(|e| matches!(e, Expr::Column { .. }))
                .cloned()
                .collect();
            let key_fields = keys
                .iter()
                .map(|e| e.to_field(&input))
                .collect::<Result<Vec<Field>, _>>()
                .map_err(ExecError::from)?;
            let key_count = keys.len();
            let mut partial_fields = key_fields.clone();
            partial_fields.extend(state_fields.clone());
            let partial_schema = Arc::new(Schema::new(partial_fields));
            let mut output_fields = key_fields;
            if let Some(types) = partial_result_types {
                output_fields.extend(
                    types
                        .iter()
                        .zip(args)
                        .map(|(t, a)| Field::new(a.output_name(), t.clone(), true)),
                );
            } else {
                output_fields.extend_from_slice(&schema.fields[n..]);
            }
            let agg = HashAggExec::new(
                keys.clone(),
                args,
                &partial_schema,
                HashAggMode::Final,
                Arc::new(Schema::new(output_fields)),
                config.aggregate_partitions(),
                metrics.clone(),
            )?
            .with_memory_pool(pool)
            .with_fast_paths(&config.fast_paths);
            let specs = agg.agg_specs.clone();
            let indices = keys
                .iter()
                .chain(&set[n..])
                .map(|e| {
                    let Expr::Column {
                        id,
                        name,
                        qualifier,
                        ..
                    } = e
                    else {
                        return Err(ExecError::invalid_sql("Invalid rollup state expression"));
                    };
                    input
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .ok_or_else(|| ExecError::internal(format!("Missing rollup input {name}")))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let count = config.num_drivers.max(1).min(current.num_batches().max(1));
            let (partials, rows) = if level_idx == 0 && level0_grouped {
                let out = SpillableBatchBuffer::new(
                    pool.cloned(),
                    spill_runtime.cloned(),
                    metrics.clone(),
                    "CascadingRollupPartial",
                );
                project_grouped_level(current, &partial_schema, &indices, input.len(), out, cancel)?
            } else {
                aggregate_level(agg, current, &partial_schema, &indices, count, res)?
            };
            if rows == 0 {
                if partial_result_types.is_some() || shard.is_some_and(|(id, _)| id != 0) {
                    return Ok(());
                }
                for default in defaults {
                    let mut cols = default
                        .iter()
                        .cloned()
                        .map(|v| Vector::new_constant(v, 1))
                        .collect::<Vec<_>>();
                    for spec in specs.iter() {
                        cols.push(Vector::new_constant(
                            AggSlot::new(spec).finalize(&spec.output_type)?,
                            1,
                        ));
                    }
                    output.push(
                        RowVector::new_with_rows(Arc::new(schema.clone()), cols, 1)
                            .map_err(ExecError::from_vector)?,
                    )?;
                }
                return Ok(());
            }
            let widths = specs
                .iter()
                .map(|s| s.partial_fields(0).len())
                .collect::<Vec<_>>();
            if let Some((
                spec,
                eval_schema,
                win_out_schema,
                rank_prefix,
                candidates,
                candidate_rows,
                candidate_bytes,
                candidate_charge,
            )) = prune_state
                .as_mut()
                .filter(|(s, ..)| level_idx < s.complete_levels)
            {
                let emit_eval = |b: &RowVector| -> exn::Result<RowVector, ExecError> {
                    let mut next = 0;
                    let mut cols = Vec::with_capacity(eval_schema.len());
                    for (slot, e) in set[..n].iter().enumerate() {
                        cols.push(match e {
                            Expr::Column { .. } => {
                                next += 1;
                                let col = b.column(next - 1);
                                if let Some(labels) =
                                    decode_slots.get(slot).and_then(Option::as_ref)
                                {
                                    crate::operators::hash_agg::decode_dict_column(col, labels)?
                                } else {
                                    col.clone()
                                }
                            }
                            Expr::Literal(v) => Vector::new_constant(v.clone(), b.num_rows),
                            _ => unreachable!(),
                        });
                    }
                    let mut offset = key_count;
                    for (agg_spec, &width) in specs.iter().zip(&widths) {
                        cols.push(
                            agg_spec.finalize_partial_column(&b.columns[offset..offset + width])?,
                        );
                        offset += width;
                    }
                    cols.extend_from_slice(&b.columns[key_count..]);
                    RowVector::new_with_rows(Arc::clone(eval_schema), cols, b.num_rows)
                        .map_err(ExecError::from_vector)
                };
                if let Some(batches) = partials.memory_batches() {
                    if !batches.is_empty() {
                        let tasks = count.min(batches.len()).max(1);
                        let chunk_size = batches.len().div_ceil(tasks);
                        let chunks: Vec<&[RowVector]> = batches.chunks(chunk_size).collect();
                        let kept_lists = run_partition_merge_tasks(chunks, tasks, |chunk| {
                            let mut kept = Vec::new();
                            let mut local_prefix =
                                rank_prefix.driver_state(pool.cloned(), &config.fast_paths);
                            for batch in chunk {
                                cancel.check()?;
                                let reduced = local_prefix.reduce(emit_eval(batch)?, pool)?;
                                if reduced.active_rows() > 0 {
                                    kept.push(if reduced.selection.is_some() {
                                        reduced.compact()
                                    } else {
                                        reduced
                                    });
                                }
                            }
                            Ok(kept)
                        })?;
                        for batch in kept_lists {
                            *candidate_rows += batch.active_rows();
                            *candidate_bytes += batch.approx_memory_bytes();
                            candidate_charge.try_resize(*candidate_bytes)?;
                            candidates.push(batch);
                        }
                    }
                    drop(batches);
                } else {
                    let mut local_prefix =
                        rank_prefix.driver_state(pool.cloned(), &config.fast_paths);
                    partials.visit_batches(pool, |b| {
                        cancel.check()?;
                        let reduced = local_prefix.reduce(emit_eval(&b)?, pool)?;
                        if reduced.active_rows() > 0 {
                            let compact = if reduced.selection.is_some() {
                                reduced.compact()
                            } else {
                                reduced
                            };
                            *candidate_rows += compact.active_rows();
                            *candidate_bytes += compact.approx_memory_bytes();
                            candidate_charge.try_resize(*candidate_bytes)?;
                            candidates.push(compact);
                        }
                        Ok(())
                    })?;
                }
                const CANDIDATE_COMPACT_ROWS: usize = 131_072;
                const CANDIDATE_COMPACT_BYTES: usize = 16 << 20;
                let is_last_complete = level_idx + 1 == spec.complete_levels;
                let need_compact = !candidates.is_empty()
                    && (is_last_complete
                        || *candidate_rows >= CANDIDATE_COMPACT_ROWS
                        || *candidate_bytes >= CANDIDATE_COMPACT_BYTES);
                if need_compact {
                    let compacted = crate::operators::window::execute_batches_with_cancel(
                        candidates,
                        crate::operators::window::WindowBatchSpec {
                            input: eval_schema,
                            exprs: &spec.window_exprs,
                            limit: Some(spec.partition_limit),
                            schema: win_out_schema,
                            config,
                            memory_pool: pool.cloned(),
                        },
                        &|| cancel.check(),
                    )?;
                    candidates.clear();
                    *candidate_rows = 0;
                    *candidate_bytes = 0;
                    candidate_charge.try_resize(0)?;
                    let state_start = n + args.len();
                    let state_end = eval_schema.len();
                    if is_last_complete {
                        for b in compacted {
                            if b.active_rows() == 0 {
                                continue;
                            }
                            let b = if b.selection.is_some() {
                                b.compact()
                            } else {
                                b
                            };
                            let mut cols = Vec::with_capacity(out_schema.len());
                            cols.extend_from_slice(&b.columns[..n]);
                            cols.extend_from_slice(&b.columns[state_start..state_end]);
                            let row_batch =
                                RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                                    .map_err(ExecError::from_vector)?;
                            output.push(row_batch)?;
                        }
                    } else {
                        for b in compacted {
                            if b.active_rows() == 0 {
                                continue;
                            }
                            let b = if b.selection.is_some() {
                                b.compact()
                            } else {
                                b
                            };
                            let cols = b.columns[..state_end].to_vec();
                            let row_batch =
                                RowVector::new_with_rows(Arc::clone(eval_schema), cols, b.num_rows)
                                    .map_err(ExecError::from_vector)?;
                            *candidate_rows += row_batch.active_rows();
                            *candidate_bytes += row_batch.approx_memory_bytes();
                            candidate_charge.try_resize(*candidate_bytes)?;
                            candidates.push(row_batch);
                        }
                    }
                }
                if is_last_complete {
                    prune_state = None;
                }
                current = partials;
                input = (*partial_schema).clone();
                continue;
            }
            let emit = |b: &RowVector| -> exn::Result<RowVector, ExecError> {
                let mut next = 0;
                let mut cols = Vec::with_capacity(out_schema.len());
                for (slot, e) in set[..n].iter().enumerate() {
                    cols.push(match e {
                        Expr::Column { .. } => {
                            next += 1;
                            let col = b.column(next - 1);
                            if let Some(labels) = decode_slots.get(slot).and_then(Option::as_ref) {
                                crate::operators::hash_agg::decode_dict_column(col, labels)?
                            } else {
                                col.clone()
                            }
                        }
                        Expr::Literal(v) => Vector::new_constant(v.clone(), b.num_rows),
                        _ => unreachable!(),
                    });
                }
                if partial_result_types.is_some() {
                    cols.extend_from_slice(&b.columns[key_count..]);
                    return RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                        .map_err(ExecError::from_vector);
                }
                let mut offset = key_count;
                for (spec, &width) in specs.iter().zip(&widths) {
                    cols.push(spec.finalize_partial_column(&b.columns[offset..offset + width])?);
                    offset += width;
                }
                RowVector::new_with_rows(Arc::clone(&out_schema), cols, b.num_rows)
                    .map_err(ExecError::from_vector)
            };
            // The partial states stay in their buffer for the next level, so emission replays
            // resident batches in parallel and spilled batches one frame at a time.
            let Some(batches) = partials.memory_batches() else {
                partials.visit_batches(pool, |b| {
                    cancel.check()?;
                    output.push(emit(&b)?)
                })?;
                current = partials;
                input = (*partial_schema).clone();
                continue;
            };
            let out_pool = output.pool();
            let out_label = output.label();
            let out_allow_spill = output.has_spill_runtime();
            let mut offset = 0usize;
            while offset < batches.len() {
                cancel.check()?;
                let precharge = !output.is_spilling();
                let emit_window = if precharge && count > 1 {
                    count.saturating_mul(16).max(64)
                } else {
                    count
                };
                let end = (offset + emit_window).min(batches.len());
                let window = &batches[offset..end];
                let headroom = output.soft_limit_headroom();
                let wave_budget = (precharge && headroom < usize::MAX)
                    .then(|| std::sync::atomic::AtomicUsize::new(headroom));
                let emitted = run_partition_merge_tasks(window.iter().collect(), count, |batch| {
                    cancel.check()?;
                    let row_batch = emit(batch)?;
                    let precharged = if precharge && row_batch.active_rows() > 0 {
                        try_precharge_batch(
                            row_batch,
                            out_pool.clone(),
                            out_label,
                            out_allow_spill,
                            wave_budget.as_ref(),
                        )?
                    } else {
                        PrechargedBatch::uncharged(row_batch)
                    };
                    Ok(vec![precharged])
                })?;
                for precharged in emitted {
                    output.push_precharged(precharged)?;
                }
                offset = end;
            }
            drop(batches);
            current = partials;
            input = (*partial_schema).clone();
        }
        Ok(())
    }
}
