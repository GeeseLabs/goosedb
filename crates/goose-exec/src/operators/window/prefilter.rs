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

//! Bounded rank prefiltering and workspace/slicing helpers for window execution.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::super::ordering::comparator;
use super::WindowKeys;
use super::keys;
use super::partition_sort::OrderPartitionOpts;
use super::partition_sort::order_partition;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;

pub(super) fn competing_partition_keys(keys: &[Expr], schema: &Schema) -> bool {
    keys.iter()
        .map(|key| super::super::sort::count_fallible_ops(key, schema))
        .sum::<usize>()
        > 1
}

/// Reduces each driver's output before the window input buffer takes ownership.
#[derive(Clone)]
pub struct RankPrefix {
    keys: Arc<WindowKeys>,
    exprs: Arc<[WindowExpr]>,
    limit: usize,
    function: WindowFunc,
}

impl RankPrefix {
    pub fn new(exprs: &[WindowExpr], limit: Option<usize>) -> Option<Self> {
        let limit = limit.filter(|&k| k > 0)?;
        if exprs.is_empty() || !exprs.iter().all(|w| w.func.is_rank()) {
            return None;
        }
        Some(Self {
            limit,
            keys: Default::default(),
            function: WindowExpr::prefix_function(exprs)?,
            exprs: exprs.into(),
        })
    }

    pub(crate) fn driver(&self) -> DriverRankPrefix {
        DriverRankPrefix {
            prefix: self.clone(),
            cutoffs: None,
        }
    }
}

pub struct DriverRankPrefix {
    prefix: RankPrefix,
    cutoffs: Option<Box<super::rank_cutoffs::GeneralPartitionCutoffs>>,
}

impl DriverRankPrefix {
    pub(crate) fn reduce(
        &mut self,
        batch: RowVector,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<RowVector, ExecError> {
        let prefix = &self.prefix;
        if competing_partition_keys(&prefix.exprs[0].partition_by, &batch.schema) {
            return Ok(batch);
        }
        let shared_spec = prefix.exprs.iter().all(|w| {
            w.partition_by == prefix.exprs[0].partition_by && w.order_by == prefix.exprs[0].order_by
        });
        let (batch, all_tracked) = if shared_spec {
            super::rank_cutoffs::filter_general(
                batch,
                &prefix.exprs[0],
                &prefix.keys,
                prefix.limit,
                prefix.function,
                pool,
                &mut self.cutoffs,
            )?
        } else {
            (batch, false)
        };
        // When every partition in this batch was pruned against its persistent top-K cutoff,
        // the batch already holds at most K (or K + ties) rows per partition.
        if all_tracked || batch.active_rows() <= prefix.limit {
            return Ok(batch);
        }
        let candidates = prefilter_with_keys(
            std::slice::from_ref(&batch),
            (&prefix.exprs[0], &prefix.keys),
            &prefix.exprs,
            prefix.limit,
            prefix.function,
            1,
            pool,
        )?;
        Ok(candidates
            .and_then(|mut batches| batches.pop())
            .unwrap_or(batch))
    }
}

/// A row outside a batch's partition prefix cannot enter the global prefix. Keep
/// only local candidates and let the exact window combine them across batches.
pub fn streaming_bounded_rank_prefilter(
    batches: &[RowVector],
    first: &WindowExpr,
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    prefilter_with_keys(
        batches,
        (first, &WindowKeys::default()),
        exprs,
        k,
        bound_func,
        workers,
        memory_pool,
    )
}

fn constant_payload_bytes(vec: &Vector) -> usize {
    let Vector::Constant(c) = vec else {
        return 0;
    };
    match c.value() {
        ScalarValue::Utf8(s) if s.len() > 12 => s.len(),
        ScalarValue::Binary(b) if b.len() > 12 => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn peeled_constant_payload_bytes(vec: &Vector) -> usize {
    constant_payload_bytes(vec)
}

pub fn flatten_workspace_bytes(vec: &Vector) -> usize {
    match vec {
        Vector::Flat(_) => 0,
        Vector::Constant(c) => {
            let desc = super::super::sort::descriptor_bytes(&c.value().data_type(), c.len);
            let nulls = if c.value().is_null() {
                c.len.div_ceil(8)
            } else {
                0
            };
            desc.saturating_add(nulls)
                .saturating_add(constant_payload_bytes(vec))
        }
        Vector::Dictionary(_) => vec.dictionary_decode_bytes(vec.len().div_ceil(8)),
    }
}

pub fn concat_workspace_bytes(parts: &[Vector]) -> usize {
    if parts.is_empty() {
        return 0;
    }
    let total_len: usize = parts.iter().map(|p| p.len()).sum();
    let ty = parts[0].data_type();
    if let Vector::Constant(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Constant(c) if first.same_value(c)))
    {
        return 0;
    }
    if let Vector::Dictionary(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Dictionary(d) if Arc::ptr_eq(&first.values, &d.values)))
    {
        return total_len
            .saturating_mul(size_of::<u32>())
            .saturating_add(total_len.div_ceil(8));
    }
    let desc = super::super::sort::descriptor_bytes(&ty, total_len);
    let any_null = parts.iter().any(|p| p.may_have_nulls());
    let nulls = if any_null { total_len.div_ceil(8) } else { 0 };
    let peak_part_flat = parts
        .iter()
        .map(|p| {
            let flat = flatten_workspace_bytes(p);
            // Byte-view concat retains these copies in the output slabs
            // accounted for below. Only descriptors are temporary.
            if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
                flat.saturating_sub(peeled_constant_payload_bytes(p))
            } else {
                flat
            }
        })
        .max()
        .unwrap_or(0);
    if ty == goose_ir::DataType::Variant {
        // `VariantVectorBuilder::finish` copies its arena once during finalization.
        let variant_payload = parts
            .iter()
            .fold(0usize, |n, p| n.saturating_add(p.decoded_bytes()));
        return desc
            .saturating_add(nulls)
            .saturating_add(variant_payload.saturating_mul(3))
            .saturating_add(peak_part_flat);
    }
    // Byte-view concatenation remaps every source buffer, even if only
    // one view in the branch is selected. Include mapping, backing Vec
    // growth and the identity table with spare buckets during a rehash.
    let mut remap = 0usize;
    if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
        let per_buffer = size_of::<u32>()
            + 4 * size_of::<goose_vector::StringBuffer>()
            + 4 * (size_of::<((usize, usize), u32)>() + 1);
        for part in parts {
            let count = match part {
                Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) => buffers.len(),
                Vector::Dictionary(dict) => match dict.values.as_ref() {
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. } => {
                        buffers.len()
                    }
                    _ => 0,
                },
                Vector::Constant(_) => usize::from(constant_payload_bytes(part) != 0),
                _ => 0,
            };
            remap = remap.saturating_add(count.saturating_mul(per_buffer));
        }
    }
    let const_payload: usize = parts.iter().map(peeled_constant_payload_bytes).sum();
    desc.saturating_add(nulls)
        .saturating_add(remap)
        .saturating_add(const_payload)
        .saturating_add(peak_part_flat)
}

// Keep physical column indices stable without cloning unrelated broadcasts.
pub(crate) fn slice_referenced_columns(
    batch: &RowVector,
    start: usize,
    len: usize,
    referenced: &[bool],
    memory: &mut MemoryReservation,
) -> exn::Result<RowVector, ExecError> {
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (idx, col) in batch.columns.iter().enumerate() {
        let used = referenced.get(idx).copied().unwrap_or(false);
        columns.push(if used {
            memory.try_grow(constant_payload_bytes(col))?;
            col.slice(start, len)
        } else {
            Vector::new_null(col.data_type(), len)
        });
    }
    Ok(RowVector {
        schema: batch.schema.clone(),
        columns,
        num_rows: len,
        selection: batch
            .selection
            .as_ref()
            .map(|s| s.slice(start, len))
            .filter(|s| !s.is_all_selected()),
    })
}

pub(crate) fn slice_selectivity(
    sel: &goose_vector::SelectivityVector,
    start: usize,
    len: usize,
) -> goose_vector::SelectivityVector {
    if sel.is_all_selected() {
        return goose_vector::SelectivityVector::all(len);
    }
    let mut bits = goose_vector::MutableBitmap::new_all_unset(len);
    for i in 0..len {
        if sel.is_selected(start + i) {
            bits.set(i);
        }
    }
    goose_vector::SelectivityVector::from_bitmap(bits.freeze())
}

pub fn prefilter_with_keys(
    batches: &[RowVector],
    (first, programs): (&WindowExpr, &WindowKeys),
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if k == 0
        || batches.is_empty()
        || !exprs.iter().all(|w| {
            matches!(
                w.func,
                WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
            ) && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(None);
    }
    let fallback = std::sync::atomic::AtomicBool::new(false);
    let candidates = MorselThreadPool::global()
        .map(
            batches.len(),
            workers,
            |i| -> exn::Result<Option<_>, ExecError> {
                if fallback.load(Relaxed) {
                    return Ok(None);
                }
                let batch = &batches[i];
                let n = batch.num_rows;
                // Hashes, collision chains, group offsets, scatter indices, peers, and candidates.
                let mut scratch =
                    MemoryReservation::new(memory_pool.cloned(), "WindowExec top-k candidates");
                if scratch.try_grow(n.saturating_mul(128)).is_err() {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                let mut allocations = goose_ir::hash::TableSet::default();
                batch.visit_allocations(|id, _| {
                    allocations.insert(id);
                });
                let bounded = memory_pool.is_some_and(|p| p.is_bounded());
                let (partition, ordering) = if bounded {
                    let count = first.partition_by.len() + first.order_by.len();
                    let mut all_keys = Vec::with_capacity(count);
                    let mut oom = false;
                    for index in 0..count {
                        let key_expr = WindowKeys::key_expr(first, index);
                        let referenced = super::super::sort::exprs_referenced_columns(
                            std::iter::once(key_expr),
                            &batch.schema,
                        );
                        let base = scratch.bytes();
                        let mut temp_seen = allocations.clone();
                        let compacted = match super::super::sort::compact_dictionary_columns(
                            batch,
                            batch.selection.as_ref(),
                            &referenced,
                            &mut scratch,
                            &mut temp_seen,
                            None,
                        ) {
                            Ok(c) => c,
                            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                                oom = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        };
                        let eval_scope =
                            scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
                        let val = match programs.get(first)[index].eval_preserving_dictionaries(
                            key_expr,
                            &compacted,
                            compacted.selection.as_ref(),
                        ) {
                            Ok(v) => v,
                            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                                oom = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        };
                        let mut extra = 0usize;
                        val.visit_allocations(&mut |id, bytes| {
                            if temp_seen.insert(id) {
                                extra = extra.saturating_add(bytes);
                            }
                        });
                        if let Err(err) = scratch.absorb_eval_scope(eval_scope, extra) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        if let Err(err) = scratch.try_grow(flatten_workspace_bytes(&val)) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        let flat = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
                        let mut retained = 0usize;
                        flat.visit_allocations(&mut |id, bytes| {
                            if allocations.insert(id) {
                                retained = retained.saturating_add(bytes);
                            }
                        });
                        if let Err(err) = scratch.try_resize(base.saturating_add(retained)) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        all_keys.push(flat);
                    }
                    if oom {
                        fallback.store(true, Relaxed);
                        return Ok(None);
                    }
                    let ordering = all_keys.split_off(first.partition_by.len());
                    (all_keys, ordering)
                } else {
                    match programs.evaluate(
                        first,
                        None,
                        |index| programs.eval_one(first, index, batch),
                        |col| {
                            let mut new_bytes = 0usize;
                            col.visit_allocations(&mut |id, bytes| {
                                if allocations.insert(id) {
                                    new_bytes = new_bytes.saturating_add(bytes);
                                }
                            });
                            scratch.try_grow(new_bytes)
                        },
                    ) {
                        Ok(pair) => pair,
                        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                            fallback.store(true, Relaxed);
                            return Ok(None);
                        }
                        Err(err) => return Err(err),
                    }
                };
                let hashes = if keys::is_single_int(&partition) {
                    Vec::new()
                } else {
                    let mut h = vec![0; n];
                    for (i, v) in partition.iter().enumerate() {
                        goose_function::hash_key_column(
                            &Vector::Flat(v.clone()),
                            &mut h,
                            i,
                            partition.len(),
                        );
                    }
                    h
                };
                let (mut rows, offsets) =
                    keys::groups((0..n as u32).collect(), &hashes, &partition);
                let compare = comparator(&ordering, &first.order_by);
                let mut peers = Vec::new();
                let mut kept = Vec::new();
                let mut no_scratch = MemoryReservation::new(None, "WindowExec prefilter");
                for part in offsets.windows(2) {
                    let group = &mut rows[part[0]..part[1]];
                    let count = order_partition(
                        group,
                        OrderPartitionOpts {
                            first,
                            bound_func: Some(bound_func),
                            limit: Some(k),
                            packed: None,
                            workers: 1,
                            radix_sort: false,
                        },
                        &compare,
                        &mut peers,
                        &mut no_scratch,
                    );
                    kept.extend_from_slice(&group[..count]);
                }
                if n >= 256 && kept.len() >= n - n / 4 {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                kept.sort_unstable();
                scratch.try_resize(kept.capacity() * size_of::<u32>())?;
                Ok(Some((kept, scratch)))
            },
        )
        .into_iter()
        .collect::<exn::Result<Option<Vec<_>>, ExecError>>()?;
    let Some(candidates) = candidates else {
        return Ok(None);
    };
    let kept = candidates.iter().map(|(rows, _)| rows.len()).sum::<usize>();
    let total = batches.iter().map(|b| b.num_rows).sum::<usize>();
    if kept >= total - total / 4 {
        return Ok(None);
    }
    Ok(Some(
        batches
            .iter()
            .zip(candidates)
            .filter(|(_, (rows, _))| !rows.is_empty())
            .map(|(batch, (rows, _charge))| batch.take(&rows))
            .collect(),
    ))
}
