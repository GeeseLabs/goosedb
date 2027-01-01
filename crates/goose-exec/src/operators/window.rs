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

pub(crate) mod frames;
pub(crate) mod keys;
pub(crate) mod ordered_prefix;
mod ordered_prefix_packed;
mod partition_sort;
mod prefilter;
mod segtree;
pub(crate) mod spill;
pub(crate) mod unordered;

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::FrameBound;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use partition_sort::OrderPartitionOpts;
pub use partition_sort::PackedCol;
use partition_sort::PackedOrder;
use partition_sort::order_partition;
pub use prefilter::RankPrefix;
pub use prefilter::RankPrefixState;
use prefilter::competing_partition_keys;
pub use prefilter::prefilter_with_keys;
pub(crate) use prefilter::slice_selectivity;
pub use prefilter::streaming_bounded_rank_prefilter;
pub use spill::WindowStage;

use crate::config::ExecutionConfig;
use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::operators::exchange::CompiledKeys;
use crate::operators::exchange::PreparedFilter;
use crate::operators::exchange::PreparedValue;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::AggSlot;
use crate::operators::hash_agg::AggSpec;
use crate::operators::ordering::comparator;
use crate::operators::ordering::concat_batches;
use crate::pool::MorselThreadPool;
pub use crate::primitives::workspace::concat_workspace_bytes;
pub use crate::primitives::workspace::flatten_workspace_bytes;
pub(crate) use crate::primitives::workspace::slice_referenced_columns;

pub struct PreparedWindow<'a> {
    expr: &'a WindowExpr,
    aggregate: Option<AggSpec>,
    values: Option<FlatVector>,
    offsets: Option<FlatVector>,
    selected: Option<SelectivityVector>,
}

// Bounded windows can leave the wide payload in its source batches. Gather
// survivors by source and restore their shard-local order before appending results.
struct DeferredInput<'a> {
    batches: &'a [RowVector],
    ends: Vec<usize>,
    selections: Vec<Option<Vec<u32>>>,
    schema: Arc<Schema>,
}

impl DeferredInput<'_> {
    fn gather(&self, rows: &[u32]) -> exn::Result<RowVector, ExecError> {
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_unstable_by_key(|&i| rows[i]);
        let mut inverse = vec![0u32; rows.len()];
        let mut pieces = Vec::new();
        let mut pos = 0;
        while pos < rows.len() {
            let index = self
                .ends
                .partition_point(|&end| end <= rows[order[pos]] as usize);
            let start = if index == 0 { 0 } else { self.ends[index - 1] };
            let count = order[pos..].partition_point(|&i| (rows[i] as usize) < self.ends[index]);
            let take = order[pos..pos + count]
                .iter()
                .enumerate()
                .map(|(j, &i)| {
                    inverse[i] = (pos + j) as u32;
                    let local = rows[i] as usize - start;
                    self.selections[index]
                        .as_ref()
                        .map_or(local as u32, |s| s[local])
                })
                .collect::<Vec<_>>();
            pieces.push(self.batches[index].take(&take));
            pos += count;
        }
        let gathered =
            RowVector::concat(self.schema.clone(), &pieces).map_err(ExecError::from_vector)?;
        Ok(gathered.take(&inverse))
    }
}

#[cfg(feature = "test-utils")]
pub fn execute_batches(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_pool(batches, input, exprs, limit, schema, config, None)
}

#[derive(Default)]
pub struct WindowKeys(OnceLock<Vec<PreparedValue>>);

impl WindowKeys {
    fn key_expr(expr: &WindowExpr, index: usize) -> &Expr {
        let partitions = expr.partition_by.len();
        if index < partitions {
            &expr.partition_by[index]
        } else {
            &expr.order_by[index - partitions].expr
        }
    }

    pub fn get(&self, expr: &WindowExpr) -> &[PreparedValue] {
        self.0.get_or_init(|| {
            let count = expr.partition_by.len() + expr.order_by.len();
            (0..count).map(|_| PreparedValue::default()).collect()
        })
    }

    pub fn eval_value(
        &self,
        expr: &WindowExpr,
        index: usize,
        batch: &RowVector,
    ) -> exn::Result<Vector, ExecError> {
        self.get(expr)[index].eval(Self::key_expr(expr, index), batch, batch.selection.as_ref())
    }

    #[cfg(feature = "test-utils")]
    pub fn eval(
        &self,
        expr: &WindowExpr,
        batch: &RowVector,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let count = expr.partition_by.len() + expr.order_by.len();
        (0..count)
            .map(|i| self.eval_value(expr, i, batch))
            .collect()
    }

    pub fn eval_one(
        &self,
        expr: &WindowExpr,
        index: usize,
        batch: &RowVector,
    ) -> exn::Result<FlatVector, ExecError> {
        Ok(self.eval_value(expr, index, batch)?.to_flat())
    }

    pub fn evaluate(
        &self,
        first: &WindowExpr,
        parallel: Option<(&MorselThreadPool, usize)>,
        evaluate: impl Fn(usize) -> exn::Result<FlatVector, ExecError> + Sync,
        mut admit: impl FnMut(&FlatVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(Vec<FlatVector>, Vec<FlatVector>), ExecError> {
        let partitions = first.partition_by.len();
        let count = partitions + first.order_by.len();
        if count == 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let Some((pool, workers)) = parallel else {
            let mut keys = Vec::with_capacity(count);
            for i in 0..count {
                let col = evaluate(i)?;
                admit(&col)?;
                keys.push(col);
            }
            let ordering = keys.split_off(partitions);
            return Ok((keys, ordering));
        };
        // Map preserves input order. Each key also collects its chunks in order,
        // so scheduling cannot change which key or chunk reports an error.
        let mut keys = if count == 1 {
            vec![evaluate(0)?]
        } else {
            pool.map(count, workers, evaluate)
                .into_iter()
                .collect::<exn::Result<Vec<_>, _>>()?
        };
        for col in &keys {
            admit(col)?;
        }
        let ordering = keys.split_off(partitions);
        Ok((keys, ordering))
    }
}

// A local rank prefix may evaluate later partition operations before
// earlier ones have seen rows owned by other batches or drivers.
#[cfg(feature = "test-utils")]
pub fn execute_batches_with_pool(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_cancel(
        batches,
        WindowBatchSpec {
            input,
            exprs,
            limit,
            schema,
            config,
            memory_pool,
        },
        &|| {
            config
                .query_deadline
                .remaining_ms()
                .is_some_and(|ms| ms == 0)
                .then(|| ExecError::cancelled("Query deadline expired"))
                .map_or(Ok(()), |error| Err(error.into()))
        },
    )
}

/// Shared schema, expression, and memory configuration for evaluating a window stage.
pub struct WindowBatchSpec<'a> {
    pub input: &'a Schema,
    pub exprs: &'a [WindowExpr],
    pub limit: Option<usize>,
    pub schema: &'a Schema,
    pub config: &'a ExecutionConfig,
    pub memory_pool: Option<Arc<MemoryPool>>,
}

pub fn execute_batches_with_cancel(
    batches: &[RowVector],
    spec: WindowBatchSpec<'_>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(spec.memory_pool.clone(), "WindowExec");
    let mut owned = batches.to_vec();
    Ok(execute_charged(
        (&mut owned, 0, false),
        &spec,
        &mut reservation,
        0,
        None,
        check_cancelled,
    )?
    .batches)
}

pub(crate) struct WindowOutput {
    pub(crate) batches: Vec<RowVector>,
    pub(crate) pre_filter_rows: u64,
    pub(crate) pre_filter_batches: u64,
}

fn apply_post_filter(
    result: Vec<RowVector>,
    post_filter: Option<&FilterOp>,
    workers: usize,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<WindowOutput, ExecError> {
    let pre_filter_rows: u64 = result.iter().map(|b| b.active_rows() as u64).sum();
    let pre_filter_batches = result.len() as u64;
    let batches = if let Some(filter) = post_filter {
        if workers > 1 && result.len() >= 2 && pre_filter_rows >= 32_768 {
            let eff = MorselThreadPool::effective_workers(pre_filter_rows as usize, 16, workers)
                .min(result.len());
            let num_chunks = eff.saturating_mul(4).min(result.len()).max(1);
            let chunk_size = result.len().div_ceil(num_chunks);
            let mut chunks: Vec<parking_lot::Mutex<Vec<RowVector>>> =
                Vec::with_capacity(num_chunks);
            let mut iter = result.into_iter();
            loop {
                let piece: Vec<RowVector> = iter.by_ref().take(chunk_size).collect();
                if piece.is_empty() {
                    break;
                }
                chunks.push(parking_lot::Mutex::new(piece));
            }
            let filtered = MorselThreadPool::current().map(chunks.len(), eff, |ci| {
                let piece = std::mem::take(&mut *chunks[ci].lock());
                let mut out = Vec::with_capacity(piece.len());
                for batch in piece {
                    check_cancelled()?;
                    if let Some(f) = filter.process(batch)? {
                        out.push(f);
                    }
                }
                Ok::<Vec<RowVector>, exn::Exn<ExecError>>(out)
            });
            let mut kept = Vec::new();
            for chunk in filtered {
                kept.extend(chunk?);
            }
            kept
        } else {
            let mut kept = Vec::with_capacity(result.len());
            for b in result {
                check_cancelled()?;
                if let Some(f) = filter.process(b)? {
                    kept.push(f);
                }
            }
            kept
        }
    } else {
        result
    };
    Ok(WindowOutput {
        batches,
        pre_filter_rows,
        pre_filter_batches,
    })
}

/// Estimates the in-memory working-set reservation required by `execute_charged` for a window
/// stage operating on `total_rows` rows occupying `input_bytes` of decoded input.
pub(crate) fn window_work_bytes(
    input_bytes: usize,
    total_rows: usize,
    input: &Schema,
    first: &WindowExpr,
    schema: &Schema,
) -> usize {
    let output_width = schema.fields[input.len()..]
        .iter()
        .fold(0usize, |total, field| {
            // Frame state, result validity, winners and the materialized result may coexist.
            total.saturating_add(
                field
                    .data_type
                    .nominal_byte_width()
                    .max(8)
                    .saturating_mul(3),
            )
        });
    // Row order, survivors, and peer ranges remain live while the shard
    // computes its frames. Partitioned input retains u32 scatter indices,
    // compact u32 collision chains while grouping the shard, and a global u64
    // hash array unless the partition key is a single fixed-width integer
    // (whose shard grouping looks up the integer directly without hashes).
    let single_int_partition = first.partition_by.len() == 1
        && first.partition_by[0].data_type(input).is_ok_and(|dt| {
            matches!(
                dt,
                goose_ir::DataType::Int8
                    | goose_ir::DataType::Int16
                    | goose_ir::DataType::Int32
                    | goose_ir::DataType::Date32
                    | goose_ir::DataType::Int64
                    | goose_ir::DataType::TimestampMicros
                    | goose_ir::DataType::UInt8
                    | goose_ir::DataType::UInt16
                    | goose_ir::DataType::UInt32
                    | goose_ir::DataType::UInt64
            )
        });
    let row_scratch = size_of::<u32>() + size_of::<u32>() + 2 * size_of::<std::ops::Range<usize>>();
    let grouping_width = if first.partition_by.is_empty() {
        row_scratch
    } else {
        row_scratch
            + if single_int_partition {
                0
            } else {
                size_of::<u64>()
            }
            + 3 * size_of::<u32>()
            + 2 * size_of::<(u32, u32, u32)>()
            + 3 * (size_of::<(u64, u32)>() + 1)
    };
    input_bytes
        .saturating_mul(3)
        .saturating_add(total_rows.saturating_mul(grouping_width.saturating_add(output_width)))
}

fn execute_charged(
    (input_batches, input_bytes, drop_input_early): (&mut Vec<RowVector>, usize, bool),
    spec: &WindowBatchSpec<'_>,
    reservation: &mut MemoryReservation,
    spill_headroom: usize,
    post_filter: Option<&FilterOp>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<WindowOutput, ExecError> {
    let WindowBatchSpec {
        input,
        exprs,
        limit,
        schema,
        config,
        ..
    } = *spec;
    let memory_pool = spec.memory_pool.clone();
    check_cancelled()?;
    let first = exprs
        .first()
        .ok_or_else(|| ExecError::internal("Window stage has no functions"))?;
    let dense = if input_batches.iter().any(|b| b.selection.is_some()) {
        let mut out = Vec::with_capacity(input_batches.len());
        for batch in input_batches.iter() {
            check_cancelled()?;
            if batch.selection.is_some() {
                reservation.try_grow(estimate_batches_bytes(std::slice::from_ref(batch)))?;
                out.push(batch.compact());
            } else {
                out.push(batch.clone());
            }
        }
        Some(out)
    } else {
        None
    };
    let bound_func = WindowExpr::prefix_function(exprs);
    let workers = config.num_drivers.max(1);
    let raw_rows: usize = dense
        .as_deref()
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    let programs = WindowKeys::default();
    let mut prefiltered = if let (
        Some(k),
        Some(bf @ (WindowFunc::Rank | WindowFunc::RowNumber | WindowFunc::DenseRank)),
    ) = (limit, bound_func)
    {
        let src = dense.as_deref().unwrap_or(input_batches.as_slice());
        if src.len() >= 2
            && raw_rows >= k.saturating_mul(16).max(8_192)
            && !competing_partition_keys(&first.partition_by, input)
        {
            prefilter_with_keys(
                src,
                (first, &programs),
                exprs,
                k,
                bf,
                workers,
                memory_pool.as_ref(),
            )?
        } else {
            None
        }
    } else {
        None
    };
    let mut dense = if prefiltered.is_some() { None } else { dense };
    let total_rows: usize = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::overflow(
            "Window stage exceeds the row index limit"
        ));
    }
    if limit.is_none() {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if exprs.len() == 1
            && let Some(result) = unordered::decimal_window(
                src,
                input,
                first,
                schema,
                workers,
                reservation,
                check_cancelled,
            )?
        {
            return apply_post_filter(result, post_filter, workers, check_cancelled);
        }
        if config.fast_paths.enabled(FastPath::WindowPrefixScan)
            && let Some(result) = ordered_prefix::try_execute_ordered_batches(
                src,
                spec,
                reservation,
                spill_headroom,
                check_cancelled,
            )?
        {
            config.fast_paths.record(FastPath::WindowPrefixScan);
            return apply_post_filter(result, post_filter, workers, check_cancelled);
        }
    }
    let work_bytes = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        window_work_bytes(
            estimate_batches_bytes(src),
            total_rows,
            input,
            first,
            schema,
        )
    };
    reservation.try_grow_with_headroom(work_bytes, spill_headroom)?;
    // A bounded ranking stage needs the payload only for surviving rows.
    let mut names = std::collections::HashSet::new();
    for w in exprs {
        for e in w.expressions() {
            e.referenced_column_ids(&mut names);
        }
    }
    let indices: Vec<_> = input
        .fields
        .iter()
        .enumerate()
        .filter_map(|(i, f)| names.contains(&f.column_id()).then_some(i))
        .collect();
    let deferred = limit.is_some() && indices.len() < input.len();
    let workers = config.num_drivers.max(1);
    let pool = MorselThreadPool::current();
    let input_schema = Arc::new(input.clone());
    let batch = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if deferred {
            let narrow = Arc::new(input.project(&indices).map_err(ExecError::from)?);
            let inputs = pool.map(src.len(), workers, |i| {
                let b = &src[i];
                RowVector {
                    schema: narrow.clone(),
                    columns: indices.iter().map(|&c| b.column(c).clone()).collect(),
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                }
            });
            concat_batches(narrow, &inputs, workers)?
        } else {
            concat_batches(input_schema.clone(), src, workers)?
        }
    };
    let mut dropped_input = false;
    if !deferred {
        prefiltered = None;
        dense = None;
        // A frame reservation can fail after expression preparation. Retain
        // the original batches until success whenever the caller may retry.
        if drop_input_early && !input_batches.is_empty() {
            input_batches.clear();
            input_batches.shrink_to_fit();
            reservation.shrink(input_bytes.min(reservation.bytes()));
            dropped_input = true;
        }
    }
    let n = batch.num_rows;
    if n == 0 || limit == Some(0) {
        return Ok(WindowOutput {
            batches: vec![],
            pre_filter_rows: 0,
            pre_filter_batches: 0,
        });
    }
    u32::try_from(n).map_err(|_| ExecError::internal("Window input exceeds vector row limit"))?;
    let eval_workers = MorselThreadPool::effective_workers(n, 16, workers);
    let bounded = reservation.pool().is_some_and(|p| p.is_bounded());
    let mut allocations = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        allocations.insert(id);
    });
    let eval_chunked_unbounded =
        |e: &Expr, program: &PreparedValue| -> exn::Result<FlatVector, ExecError> {
            if eval_workers <= 1
                || matches!(e, Expr::Column { .. } | Expr::Literal(_))
                || crate::operators::sort::count_fallible_ops(e, &batch.schema) > 1
            {
                return Ok(program.eval(e, &batch, None)?.to_flat());
            }
            let chunk = n.div_ceil(eval_workers).max(8192);
            let chunks = n.div_ceil(chunk);
            let eval_chunk =
                |i: usize| program.eval(e, &batch.slice(i * chunk, chunk.min(n - i * chunk)), None);
            let parts = pool
                .map(chunks, eval_workers, eval_chunk)
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
            Ok(
                Vector::concat(&parts[0].data_type(), &parts.iter().collect::<Vec<_>>())
                    .map_err(ExecError::from_vector)?
                    .to_flat(),
            )
        };
    let eval_chunked_bounded = |e: &Expr,
                                program: &PreparedValue,
                                active: Option<&goose_vector::SelectivityVector>,
                                reservation: &mut MemoryReservation,
                                allocations: &mut goose_ir::hash::TableSet<usize>|
     -> exn::Result<FlatVector, ExecError> {
        let base = reservation.bytes();
        let referenced =
            crate::operators::sort::exprs_referenced_columns(std::iter::once(e), &batch.schema);
        let mut temp_seen = allocations.clone();
        let can_slice = crate::operators::sort::count_fallible_ops(e, &batch.schema) <= 1;
        let out = if matches!(e, Expr::Column { .. } | Expr::Literal(_)) || n <= 1 || !can_slice {
            let compacted = crate::operators::sort::compact_dictionary_columns(
                &batch,
                active,
                &referenced,
                reservation,
                &mut temp_seen,
                None,
            )?;
            let eval_scope = reservation
                .pool()
                .and_then(MemoryPool::enter_eval_memory_scope);
            let val = program.eval_preserving_dictionaries(e, &compacted, active)?;
            let mut extra = 0usize;
            val.visit_allocations(&mut |id, bytes| {
                if temp_seen.insert(id) {
                    extra = extra.saturating_add(bytes);
                }
            });
            reservation.absorb_eval_scope(eval_scope, extra)?;
            reservation.try_grow(flatten_workspace_bytes(&val))?;
            val.try_to_flat_shared().map_err(ExecError::from_vector)?
        } else {
            let mut parts: Vec<Vector> = Vec::new();
            let mut start = 0usize;
            let mut step = if eval_workers <= 1 {
                n.clamp(1, 8192)
            } else {
                n.div_ceil(eval_workers).max(8192)
            };
            let mut compacted_added = Vec::new();
            let mut part_added = Vec::new();
            while start < n {
                check_cancelled()?;
                let len = step.min(n - start);
                let slice_base = reservation.bytes();
                let slice = slice_referenced_columns(&batch, start, len, &referenced, reservation)?;
                let slice_active_owned = active.map(|sel| slice_selectivity(sel, start, len));
                let slice_active = slice_active_owned.as_ref();
                compacted_added.clear();
                let compacted = match crate::operators::sort::compact_dictionary_columns(
                    &slice,
                    slice_active,
                    &referenced,
                    reservation,
                    &mut temp_seen,
                    Some(&mut compacted_added),
                ) {
                    Ok(c) => c,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let part = match program.eval_preserving_dictionaries(e, &compacted, slice_active) {
                    Ok(v) => v,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        drop(eval_scope);
                        drop(compacted);
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                drop(compacted);
                for id in compacted_added.drain(..) {
                    temp_seen.remove(&id);
                }
                part_added.clear();
                let mut part_retained = 0usize;
                part.visit_allocations(&mut |id, bytes| {
                    if !temp_seen.contains(&id) && !part_added.contains(&id) {
                        part_added.push(id);
                        part_retained = part_retained.saturating_add(bytes);
                    }
                });
                if let Err(err) = reservation
                    .absorb_eval_scope_resize(eval_scope, slice_base.saturating_add(part_retained))
                {
                    if can_slice && err.code == goose_ir::ErrorCode::MemoryLimitExceeded && len > 1
                    {
                        drop(part);
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    return Err(err);
                }
                temp_seen.extend(part_added.drain(..));
                parts.push(part);
                start += len;
                step = len;
            }
            if parts.len() == 1 {
                let only = parts.pop().unwrap();
                reservation.try_grow(flatten_workspace_bytes(&only))?;
                only.try_to_flat_shared().map_err(ExecError::from_vector)?
            } else {
                reservation.try_grow(concat_workspace_bytes(&parts))?;
                let refs: Vec<&Vector> = parts.iter().collect();
                let joined =
                    Vector::concat(&parts[0].data_type(), &refs).map_err(ExecError::from_vector)?;
                drop(parts);
                reservation.try_grow(flatten_workspace_bytes(&joined))?;
                joined
                    .try_to_flat_shared()
                    .map_err(ExecError::from_vector)?
            }
        };
        let mut retained = 0usize;
        out.visit_allocations(&mut |id, bytes| {
            if allocations.insert(id) {
                retained = retained.saturating_add(bytes);
            }
        });
        reservation.try_resize(base.saturating_add(retained))?;
        Ok(out)
    };
    let (keys, ordering) = if bounded {
        let partitions = first.partition_by.len();
        let count = partitions + first.order_by.len();
        let mut all_keys = Vec::with_capacity(count);
        for index in 0..count {
            let col = eval_chunked_bounded(
                WindowKeys::key_expr(first, index),
                &programs.get(first)[index],
                None,
                reservation,
                &mut allocations,
            )?;
            all_keys.push(col);
        }
        let ordering = all_keys.split_off(partitions);
        (all_keys, ordering)
    } else {
        let evaluate_key = |index: usize| -> exn::Result<FlatVector, ExecError> {
            eval_chunked_unbounded(
                WindowKeys::key_expr(first, index),
                &programs.get(first)[index],
            )
        };
        let mut charge_vector = |column: &FlatVector| -> exn::Result<(), ExecError> {
            let mut new_bytes = 0usize;
            column.visit_allocations(&mut |id, bytes| {
                if allocations.insert(id) {
                    new_bytes = new_bytes.saturating_add(bytes);
                }
            });
            reservation.try_grow(new_bytes)
        };
        let parallel = (workers > 1)
            .then(|| pool.as_pool().map(|p| (p, workers)))
            .flatten();
        programs.evaluate(first, parallel, evaluate_key, &mut charge_vector)?
    };
    let eval_filter_chunked_bounded = |pred: &Expr,
                                       program: &PreparedFilter,
                                       reservation: &mut MemoryReservation,
                                       allocations: &goose_ir::hash::TableSet<usize>|
     -> exn::Result<
        goose_vector::SelectivityVector,
        ExecError,
    > {
        let base = reservation.bytes();
        let can_slice = crate::operators::sort::count_fallible_ops(pred, &batch.schema) <= 1;
        let referenced =
            crate::operators::sort::exprs_referenced_columns(std::iter::once(pred), &batch.schema);
        let mut temp_seen = allocations.clone();
        if n <= 1 || !can_slice {
            let compacted = crate::operators::sort::compact_dictionary_columns(
                &batch,
                None,
                &referenced,
                reservation,
                &mut temp_seen,
                None,
            )?;
            let eval_scope = reservation
                .pool()
                .and_then(MemoryPool::enter_eval_memory_scope);
            let sel = program.eval(pred, &compacted)?;
            drop(compacted);
            reservation.absorb_eval_scope_resize(eval_scope, base.saturating_add(n.div_ceil(8)))?;
            return Ok(sel);
        }
        let mut bits = goose_vector::MutableBitmap::with_capacity(n);
        let bitmap_bytes = n.div_ceil(8);
        reservation.try_grow(bitmap_bytes)?;
        let out_base = reservation.bytes();
        let mut start = 0usize;
        let mut step = if eval_workers <= 1 {
            n.clamp(1, 8192)
        } else {
            n.div_ceil(eval_workers).max(8192)
        };
        let mut compacted_added = Vec::new();
        while start < n {
            check_cancelled()?;
            let len = step.min(n - start);
            let slice_base = reservation.bytes();
            let slice = slice_referenced_columns(&batch, start, len, &referenced, reservation)?;
            compacted_added.clear();
            let compacted = match crate::operators::sort::compact_dictionary_columns(
                &slice,
                None,
                &referenced,
                reservation,
                &mut temp_seen,
                Some(&mut compacted_added),
            ) {
                Ok(c) => c,
                Err(err)
                    if can_slice
                        && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                        && len > 1 =>
                {
                    for id in compacted_added.drain(..) {
                        temp_seen.remove(&id);
                    }
                    reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                    step = (len / 2).max(1);
                    continue;
                }
                Err(err) => return Err(err),
            };
            let eval_scope = reservation
                .pool()
                .and_then(MemoryPool::enter_eval_memory_scope);
            let sel = match program.eval(pred, &compacted) {
                Ok(s) => s,
                Err(err)
                    if can_slice
                        && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                        && len > 1 =>
                {
                    drop(eval_scope);
                    drop(compacted);
                    for id in compacted_added.drain(..) {
                        temp_seen.remove(&id);
                    }
                    reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                    step = (len / 2).max(1);
                    continue;
                }
                Err(err) => return Err(err),
            };
            drop(eval_scope);
            drop(compacted);
            for id in compacted_added.drain(..) {
                temp_seen.remove(&id);
            }
            reservation.shrink(reservation.bytes().saturating_sub(out_base));
            for i in 0..len {
                bits.push(sel.is_selected(i));
            }
            start += len;
            step = len;
        }
        Ok(goose_vector::SelectivityVector::from_bitmap(bits.freeze()))
    };
    let compare = comparator(&ordering, &first.order_by);
    let mut prepared = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let aggregate = expr
            .func
            .aggregate()
            .map(|func| {
                AggSpec::from_expr(
                    &Expr::Aggregate {
                        func,
                        args: expr.args.clone(),
                        order_by: Vec::new(),
                        distinct: false,
                        ignore_nulls: false,
                        limit: None,
                        filter: None,
                        data_type: expr.get_type(),
                    },
                    &batch.schema,
                )
            })
            .transpose()?;
        let selected = expr
            .filter
            .as_ref()
            .map(|pred| {
                if bounded {
                    eval_filter_chunked_bounded(
                        pred,
                        &PreparedFilter::default(),
                        reservation,
                        &allocations,
                    )
                } else {
                    PreparedFilter::default().eval(pred, &batch)
                }
            })
            .transpose()?;
        let values = expr
            .args
            .first()
            .map(|arg| {
                if bounded {
                    eval_chunked_bounded(
                        arg,
                        &PreparedValue::default(),
                        selected.as_ref(),
                        reservation,
                        &mut allocations,
                    )
                } else if let Some(selected) = &selected {
                    PreparedValue::default()
                        .eval(arg, &batch, Some(selected))
                        .map(|v| v.to_flat())
                } else {
                    eval_chunked_unbounded(arg, &PreparedValue::default())
                }
            })
            .transpose()?;
        let offsets = expr
            .args
            .get(1)
            .map(|arg| {
                if bounded {
                    eval_chunked_bounded(
                        arg,
                        &PreparedValue::default(),
                        None,
                        reservation,
                        &mut allocations,
                    )
                } else {
                    eval_chunked_unbounded(arg, &PreparedValue::default())
                }
            })
            .transpose()?;
        if !bounded {
            for column in values.iter().chain(&offsets) {
                let mut new_bytes = 0usize;
                column.visit_allocations(&mut |id, bytes| {
                    if allocations.insert(id) {
                        new_bytes = new_bytes.saturating_add(bytes);
                    }
                });
                reservation.try_grow(new_bytes)?;
            }
        }
        prepared.push(PreparedWindow {
            expr,
            aggregate,
            values,
            offsets,
            selected,
        });
    }
    let fields = &schema.fields[input.len()..];
    if fields.len() != prepared.len() {
        return Err(exn::Exn::new(ExecError::internal(
            "Window output schema mismatch",
        )));
    }
    // Once all input and prepared expression vectors are charged and no window column
    // can grow dynamic output or frame scratch reservations, no further MemoryLimitExceeded
    // can occur — drop the caller's raw input batches before allocating hash/scatter/output.
    let may_grow_memory = fields
        .iter()
        .zip(&prepared)
        .any(|(f, w)| frames::Column::may_grow_memory(&f.data_type, w));
    if !deferred && !dropped_input && !may_grow_memory && !input_batches.is_empty() {
        input_batches.clear();
        input_batches.shrink_to_fit();
        reservation.shrink(input_bytes.min(reservation.bytes()));
    }
    let nshards = if keys.is_empty() {
        1
    } else {
        n.div_ceil(4096)
            .min(workers.min(64) * 4)
            .next_power_of_two()
    };
    let chunk = n.div_ceil(workers).max(8192);
    let retain_hashes = !keys.is_empty() && !keys::is_single_int(&keys);
    let partitions = if keys.is_empty() {
        vec![]
    } else {
        pool.map(n.div_ceil(chunk), workers, |i| {
            let start = i * chunk;
            let len = chunk.min(n - start);
            let mut hashes = vec![0; len];
            for (k, v) in keys.iter().enumerate() {
                goose_function::hash_key_column(
                    &Vector::Flat(v.slice(start, len)),
                    &mut hashes,
                    k,
                    keys.len(),
                );
            }
            let mut ends = vec![0; nshards + 1];
            for &h in &hashes {
                ends[(h as usize & (nshards - 1)) + 1] += 1;
            }
            for j in 1..ends.len() {
                ends[j] += ends[j - 1];
            }
            let mut cursor = ends[..nshards].to_vec();
            let mut rows = vec![0u32; len];
            for (r, &h) in hashes.iter().enumerate() {
                let shard = h as usize & (nshards - 1);
                rows[cursor[shard]] = (start + r) as u32;
                cursor[shard] += 1;
            }
            let saved_hashes = if retain_hashes { hashes } else { Vec::new() };
            (saved_hashes, ends, rows)
        })
    };
    let mut hashes = Vec::with_capacity(if retain_hashes { n } else { 0 });
    let scatter = partitions
        .into_iter()
        .map(|(mut part, ends, rows)| {
            if retain_hashes {
                hashes.append(&mut part);
            }
            (ends, rows)
        })
        .collect::<Vec<_>>();

    let bound_func = WindowExpr::prefix_function(exprs);
    let deferred_src = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice());
    let deferred = deferred.then(|| {
        let mut end = 0;
        DeferredInput {
            batches: deferred_src,
            ends: deferred_src
                .iter()
                .map(|b| {
                    end += b.active_rows();
                    end
                })
                .collect(),
            selections: deferred_src
                .iter()
                .map(|b| b.selection.as_ref().map(|s| s.to_indices()))
                .collect(),
            schema: input_schema,
        }
    });
    let schema = Arc::new(schema.clone());
    let packed = PackedOrder::try_new(&ordering, &first.order_by);
    let prefix_specs_enabled = config.fast_paths.enabled(FastPath::WindowPrefixScan);
    let prefix_specs: Option<Vec<ordered_prefix::PrefixSpec>> = (limit.is_none()
        && prefix_specs_enabled)
        .then(|| {
            prepared
                .iter()
                .zip(fields)
                .map(|(w, f)| ordered_prefix::PrefixSpec::from_prepared(w, &f.data_type))
                .collect::<Option<Vec<_>>>()
        })
        .flatten();
    let process_shard = |i: usize, shard_workers: usize| -> exn::Result<_, ExecError> {
        let rows: Vec<u32> = if keys.is_empty() {
            (0..n as u32).collect()
        } else {
            scatter
                .iter()
                .flat_map(|(ends, rows)| rows[ends[i]..ends[i + 1]].iter().copied())
                .collect()
        };
        let mut output_charge = MemoryReservation::new(memory_pool.clone(), "WindowExec");
        if rows.is_empty() {
            return Ok((Vec::new(), output_charge, 0u64, 0u64));
        }
        let (mut rows, offsets) = keys::groups(rows, &hashes, &keys);
        let init_cap = if limit.is_some() {
            rows.len().min(4096)
        } else {
            rows.len()
        };
        let mut cols = fields
            .iter()
            .zip(&prepared)
            .map(|(f, w)| frames::Column::new(&f.data_type, w.expr, memory_pool.clone(), init_cap))
            .collect::<Vec<_>>();
        let mut bounded_survivors = limit
            .is_some()
            .then(|| Vec::with_capacity(rows.len().min(4096)));
        let mut peers = Vec::new();
        let mut packed_scratch =
            MemoryReservation::new(memory_pool.clone(), "WindowExec packed order");
        for span in offsets.windows(2) {
            check_cancelled()?;
            let group = &mut rows[span[0]..span[1]];
            if group.len() >= 512
                && !first.order_by.is_empty()
                && let (Some(specs), Some(order)) = (prefix_specs.as_deref(), packed.as_ref())
            {
                let scratch_factor = if shard_workers > 1 { 2 } else { 1 };
                match order {
                    PackedOrder::One(c0) => {
                        let bytes = group
                            .len()
                            .saturating_mul(size_of::<(u64, u32)>())
                            .saturating_mul(scratch_factor);
                        if let Some(_scratch) =
                            partition_sort::acquire_packed_scratch(&mut packed_scratch, bytes)
                        {
                            config.fast_paths.record(FastPath::WindowPrefixScan);
                            let (buf, min_key, max_key, is_sorted, rows_asc) =
                                ordered_prefix::build_packed_one(group, c0, shard_workers);
                            let sorted = ordered_prefix::radix_sort_packed(
                                buf,
                                min_key,
                                max_key,
                                is_sorted,
                                rows_asc,
                                shard_workers,
                            );
                            ordered_prefix::compute_packed_prefix(
                                &sorted,
                                &prepared,
                                specs,
                                &mut cols,
                                shard_workers,
                                check_cancelled,
                            )?;
                            ordered_prefix::scatter_packed_rows(&sorted, group, shard_workers);
                            continue;
                        }
                    }
                    PackedOrder::Two(c0, c1) => {
                        let bytes = group
                            .len()
                            .saturating_mul(size_of::<((u64, u64), u32)>())
                            .saturating_mul(scratch_factor);
                        if let Some(_scratch) =
                            partition_sort::acquire_packed_scratch(&mut packed_scratch, bytes)
                        {
                            config.fast_paths.record(FastPath::WindowPrefixScan);
                            let mut buf = Vec::with_capacity(group.len());
                            for &r in group.iter() {
                                let ru = r as usize;
                                buf.push(((c0.key(ru), c1.key(ru)), r));
                            }
                            crate::operators::ordering::sort_row_indices(
                                &mut buf,
                                shard_workers,
                                |a, b| a.cmp(b),
                            );
                            ordered_prefix::compute_packed_prefix(
                                &buf,
                                &prepared,
                                specs,
                                &mut cols,
                                shard_workers,
                                check_cancelled,
                            )?;
                            ordered_prefix::scatter_packed_rows(&buf, group, shard_workers);
                            continue;
                        }
                    }
                }
            }
            let len = order_partition(
                group,
                OrderPartitionOpts {
                    first,
                    bound_func,
                    limit,
                    packed: packed.as_ref(),
                    workers: shard_workers,
                    radix_sort: prefix_specs_enabled,
                },
                &compare,
                &mut peers,
                &mut packed_scratch,
            );
            let kept = &group[..len];
            for (w, col) in prepared.iter().zip(&mut cols) {
                frames::compute(w, &batch, kept, &peers, &ordering, col)?;
            }
            if let Some(surv) = &mut bounded_survivors {
                surv.extend_from_slice(kept);
            }
        }
        drop(packed_scratch);
        drop(offsets);
        drop(peers);
        let survivors = match bounded_survivors {
            Some(surv) => {
                drop(rows);
                surv
            }
            None => rows,
        };
        let columns = cols
            .into_iter()
            .zip(&prepared)
            .map(|(c, w)| {
                let (vector, mut charge) = c.finish(w.values.as_ref())?;
                let bytes = charge.bytes();
                output_charge.take_charge(&mut charge, bytes)?;
                Ok(vector)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let size = config.batch_size.max(1);
        let num_chunks = survivors.len().div_ceil(size);
        let identity_order = deferred.is_none()
            && survivors.len() == n
            && ordered_prefix::is_identity_order(&survivors);
        let chunk_results = pool
            .map(num_chunks, shard_workers, |j| {
                let start = j * size;
                let kept = &survivors[start..(start + size).min(survivors.len())];
                let mut out = if let Some(source) = &deferred {
                    source.gather(kept)?
                } else if identity_order {
                    batch.slice(start, kept.len())
                } else {
                    batch.take(kept)
                };
                out.columns
                    .extend(columns.iter().map(|v| v.slice(start, kept.len())));
                out.schema = schema.clone();
                let pre_rows = out.active_rows() as u64;
                let filtered = match post_filter {
                    Some(filter) => filter.process(out)?,
                    None => Some(out),
                };
                Ok((filtered, pre_rows))
            })
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let mut batches = Vec::with_capacity(chunk_results.len());
        let mut pre_rows = 0u64;
        let pre_batches = chunk_results.len() as u64;
        for (batch_opt, r) in chunk_results {
            pre_rows += r;
            if let Some(b) = batch_opt {
                batches.push(b);
            }
        }
        Ok((batches, output_charge, pre_rows, pre_batches))
    };

    // Under skewed partition distributions (e.g. Zipf), a single shard can carry a large
    // fraction of all rows. Run light shards in parallel across workers first, then run any
    // heavy shard sequentially with full intra-shard parallelism (zero nested pool contention).
    let mut light_shards = Vec::with_capacity(nshards);
    let mut heavy_shards = Vec::new();
    if nshards > 1 && workers > 1 {
        for i in 0..nshards {
            let shard_len: usize = scatter.iter().map(|(ends, _)| ends[i + 1] - ends[i]).sum();
            if shard_len >= 8192 && shard_len.saturating_mul(workers) >= n {
                heavy_shards.push(i);
            } else {
                light_shards.push(i);
            }
        }
    } else {
        light_shards.extend(0..nshards);
    }

    let light_workers = workers.div_ceil(light_shards.len().max(1));
    let mut ordered_results: Vec<Option<_>> = (0..nshards).map(|_| None).collect();
    if !light_shards.is_empty() {
        let light_out = pool
            .map(light_shards.len(), workers, |idx| {
                let shard_idx = light_shards[idx];
                Ok::<_, exn::Exn<ExecError>>((shard_idx, process_shard(shard_idx, light_workers)?))
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        for (shard_idx, res) in light_out {
            ordered_results[shard_idx] = Some(res);
        }
    }
    for shard_idx in heavy_shards {
        ordered_results[shard_idx] = Some(process_shard(shard_idx, workers)?);
    }
    let results = ordered_results.into_iter().flatten();
    let mut output = Vec::new();
    let mut pre_filter_rows = 0u64;
    let mut pre_filter_batches = 0u64;
    for (batches, mut charge, r, b) in results {
        let bytes = charge.bytes();
        reservation.take_charge(&mut charge, bytes)?;
        output.extend(batches);
        pre_filter_rows += r;
        pre_filter_batches += b;
    }
    Ok(WindowOutput {
        batches: output,
        pre_filter_rows,
        pre_filter_batches,
    })
}

fn endpoint(bound: FrameBound<u64>, row: usize, len: usize, end: bool) -> usize {
    let adjust = usize::from(end);
    match bound {
        FrameBound::UnboundedPreceding => 0,
        FrameBound::UnboundedFollowing => len,
        FrameBound::CurrentRow => row + adjust,
        FrameBound::Preceding(n) => {
            (row + adjust).saturating_sub(usize::try_from(n).unwrap_or(usize::MAX))
        }
        FrameBound::Following(n) => (row + adjust)
            .saturating_add(usize::try_from(n).unwrap_or(usize::MAX))
            .min(len),
    }
}
