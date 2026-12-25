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

use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SetOp;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use super::hash_agg::GenericAggTable;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[derive(Clone)]
pub struct SetResources {
    pub pool: Option<Arc<MemoryPool>>,
    pub spill: Option<Arc<dyn SpillRuntime>>,
    pub metrics: Arc<OperatorMetrics>,
}

impl SetResources {
    pub fn collector(&self, drivers: usize) -> SpillableBatchBuffer {
        SpillableBatchBuffer::new(
            self.pool.clone(),
            self.spill.clone(),
            self.metrics.clone(),
            "SetOperationExec",
        )
        .split_budget(drivers.saturating_mul(2))
    }

    pub fn charge(&self) -> MemoryReservation {
        MemoryReservation::new(self.pool.clone(), "SetOperationExec")
    }
}

pub struct SetOperation<'a> {
    pub cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub parent_cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub resources: SetResources,
    pub schema: Arc<Schema>,
    pub op: SetOp,
    pub all: bool,
    pub batch_size: usize,
}

impl SetOperation<'_> {
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            || [self.cancelled, self.parent_cancelled]
                .into_iter()
                .flatten()
                .any(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            exn::bail!(ExecError::cancelled("Set operation cancelled"));
        }
        Ok(())
    }

    pub fn visit(
        &self,
        input: &BatchStream,
        mut visit: impl FnMut(&RowVector, &[u64]) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = self.resources.charge();
        input.visit_batches(self.resources.pool.as_ref(), |b| {
            let rows = b.active_rows();
            if rows == 0 {
                return Ok(());
            }
            let byte_width = b.decoded_bytes().div_ceil(rows).saturating_add(24);
            let cap = self.resources.pool.as_ref().map_or(usize::MAX, |p| {
                (p.limit_bytes() / 12 / byte_width.max(1)).max(1)
            });
            // Work on bounded physical slices even when a producer returns a large selected batch.
            for start in (0..b.num_rows).step_by(cap.min(u32::MAX as usize)) {
                self.check_cancelled()?;
                let slice = b.slice(start, cap.min(u32::MAX as usize).min(b.num_rows - start));
                let n = slice.active_rows();
                if n == 0 {
                    continue;
                }
                scratch.try_resize(slice.decoded_bytes().saturating_add(n.saturating_mul(24)))?;
                let dense = slice.compact();
                let mut hashes = vec![0; dense.num_rows];
                let width = dense.columns.len();
                for (i, col) in dense.columns.iter().enumerate() {
                    goose_function::hash_key_column(col, &mut hashes, i, width);
                }
                visit(&dense, &hashes)?;
            }
            Ok(())
        })
    }

    fn in_memory(
        &self,
        left: &BatchStream,
        right: &BatchStream,
    ) -> exn::Result<BatchStream, ExecError> {
        let mut keys = GenericAggTable::for_set(&self.schema);
        let mut counts = Vec::<usize>::new();
        let mut table = self.resources.charge();
        table.try_resize(keys.approx_memory_bytes())?;
        self.visit(right, |b, h| {
            if b.columns.len() == 1
                && let Vector::Dictionary(dict) = &b.columns[0]
                && dict.values.len() < b.num_rows
            {
                let (code_gids, null_gid) =
                    probe_single_dict_entries::<true>(&mut keys, &b.schema, dict);
                let indices = dict.indices.as_slice();
                for (row, &code) in indices.iter().enumerate() {
                    let gid = if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                        null_gid.expect("inserted null key")
                    } else {
                        code_gids[code as usize].expect("inserted dict key")
                    };
                    if gid >= counts.len() {
                        counts.resize(gid + 1, 0);
                    }
                    counts[gid] += 1;
                }
            } else {
                let rows: Vec<_> = (0..b.num_rows as u32).collect();
                keys.visit_set_keys::<true>(b, &rows, h, |_, g| {
                    let id = g.expect("inserted key");
                    if id == counts.len() {
                        counts.push(0);
                    }
                    counts[id] += 1;
                });
            }
            table.try_resize(
                keys.approx_memory_bytes()
                    .saturating_add(counts.capacity() * std::mem::size_of::<usize>()),
            )
        })?;
        let mut out = self.resources.collector(1);
        self.visit(left, |b, h| {
            let mut selected = Vec::new();
            if b.columns.len() == 1
                && let Vector::Dictionary(dict) = &b.columns[0]
                && dict.values.len() < b.num_rows
            {
                let indices = dict.indices.as_slice();
                if self.op == SetOp::Except && !self.all {
                    let (code_gids, null_gid) =
                        probe_single_dict_entries::<true>(&mut keys, &b.schema, dict);
                    if counts.len() < keys.num_groups {
                        counts.resize(keys.num_groups, 0);
                    }
                    for (row, &code) in indices.iter().enumerate() {
                        let gid = if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                            null_gid.expect("inserted null key")
                        } else {
                            code_gids[code as usize].expect("inserted dict key")
                        };
                        if counts[gid] == 0 {
                            counts[gid] = 1;
                            selected.push(row as u32);
                        }
                    }
                    table.try_resize(
                        keys.approx_memory_bytes()
                            .saturating_add(counts.capacity() * std::mem::size_of::<usize>()),
                    )?;
                } else {
                    let (code_gids, null_gid) =
                        probe_single_dict_entries::<false>(&mut keys, &b.schema, dict);
                    for (row, &code) in indices.iter().enumerate() {
                        let g = if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                            null_gid
                        } else {
                            code_gids[code as usize]
                        };
                        let matched = g.is_some_and(|i| {
                            if i >= counts.len() || counts[i] == 0 {
                                return false;
                            }
                            if self.all {
                                counts[i] -= 1;
                            } else {
                                counts[i] = 0;
                            }
                            true
                        });
                        if matched == (self.op == SetOp::Intersect) {
                            selected.push(row as u32);
                        }
                    }
                }
            } else {
                let rows: Vec<_> = (0..b.num_rows as u32).collect();
                if self.op == SetOp::Except && !self.all {
                    keys.visit_set_keys::<true>(b, &rows, h, |r, g| {
                        if g == Some(counts.len()) {
                            counts.push(1);
                            selected.push(r);
                        }
                    });
                    table.try_resize(
                        keys.approx_memory_bytes()
                            .saturating_add(counts.capacity() * std::mem::size_of::<usize>()),
                    )?;
                } else {
                    keys.visit_set_keys::<false>(b, &rows, h, |r, g| {
                        let matched = g.is_some_and(|i| {
                            if counts[i] == 0 {
                                return false;
                            }
                            if self.all {
                                counts[i] -= 1;
                            } else {
                                counts[i] = 0;
                            }
                            true
                        });
                        if matched == (self.op == SetOp::Intersect) {
                            selected.push(r);
                        }
                    });
                }
            }
            for chunk in selected.chunks(self.batch_size.max(1)) {
                let mut batch = b.take(chunk);
                batch.schema = self.schema.clone();
                out.push(batch)?;
            }
            Ok(())
        })?;
        out.finish()
    }

    #[cfg(feature = "test-utils")]
    pub fn partition(
        &self,
        input: &BatchStream,
        depth: u32,
    ) -> exn::Result<Vec<BatchStream>, ExecError> {
        let mut parts: Vec<_> = (0..8)
            .map(|_| self.resources.collector(1).spill_output(true))
            .collect();
        self.visit(input, |b, h| {
            let mut ids: [Vec<u32>; 8] = Default::default();
            for (i, &hash) in h.iter().enumerate() {
                let part = (goose_ir::hash::hash_u64(hash ^ u64::from(depth)) & 7) as usize;
                ids[part].push(i as u32);
            }
            for (part, rows) in parts.iter_mut().zip(ids) {
                if !rows.is_empty() {
                    part.push(b.take(&rows))?;
                }
            }
            Ok(())
        })?;
        parts
            .into_iter()
            .map(SpillableBatchBuffer::finish)
            .collect()
    }

    fn partition_consuming(
        &self,
        input: BatchStream,
        depth: u32,
    ) -> exn::Result<Vec<BatchStream>, ExecError> {
        let mut parts: Vec<_> = (0..8)
            .map(|_| self.resources.collector(1).spill_output(true))
            .collect();
        let mut scratch = self.resources.charge();
        while let Some((b, existing_charge)) =
            input.next_batch_preserving_charge(&|| self.check_cancelled())?
        {
            let rows = b.active_rows();
            if rows == 0 {
                drop(b);
                drop(existing_charge);
                continue;
            }
            let byte_width = b.decoded_bytes().div_ceil(rows).saturating_add(24);
            let cap = self.resources.pool.as_ref().map_or(usize::MAX, |p| {
                (p.limit_bytes() / 12 / byte_width.max(1)).max(1)
            });
            for start in (0..b.num_rows).step_by(cap.min(u32::MAX as usize)) {
                self.check_cancelled()?;
                let slice = b.slice(start, cap.min(u32::MAX as usize).min(b.num_rows - start));
                let n = slice.active_rows();
                if n == 0 {
                    continue;
                }
                scratch.try_resize(slice.decoded_bytes().saturating_add(n.saturating_mul(24)))?;
                let dense = slice.compact();
                let mut hashes = vec![0; dense.num_rows];
                let width = dense.columns.len();
                for (i, col) in dense.columns.iter().enumerate() {
                    goose_function::hash_key_column(col, &mut hashes, i, width);
                }
                let mut ids: [Vec<u32>; 8] = Default::default();
                for (i, &hash) in hashes.iter().enumerate() {
                    let part = (goose_ir::hash::hash_u64(hash ^ u64::from(depth)) & 7) as usize;
                    ids[part].push(i as u32);
                }
                for (part, rows) in parts.iter_mut().zip(ids) {
                    if !rows.is_empty() {
                        part.push(dense.take(&rows))?;
                    }
                }
            }
            // Drop each batch and its upstream charge immediately so input memory drains
            // incrementally instead of remaining pinned across all 8 partitions.
            drop(b);
            drop(existing_charge);
        }
        drop(scratch);
        parts
            .into_iter()
            .map(SpillableBatchBuffer::finish)
            .collect()
    }

    pub fn evaluate(
        &self,
        left: BatchStream,
        right: BatchStream,
        depth: u32,
    ) -> exn::Result<BatchStream, ExecError> {
        let headroom = self.resources.spill.is_some().then(|| {
            crate::spill_buffer::SpillHeadroomGuard::acquire(
                self.resources.pool.clone(),
                "SetOpSpillHeadroom",
            )
        });
        match self.in_memory(&left, &right) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && self.resources.spill.is_some()
                    && depth < 8 => {}
            result => return result,
        }
        if let Some(guard) = headroom {
            guard.release();
        }
        let lhs = self.partition_consuming(left, depth)?;
        let rhs = self.partition_consuming(right, depth)?;
        let mut out = self.resources.collector(1);
        for (l, r) in lhs.into_iter().zip(rhs) {
            self.evaluate(l, r, depth + 1)?
                .visit_batches(None, |b| out.push(b))?;
        }
        out.finish()
    }
}

/// Probes or inserts only the distinct dictionary entries referenced by `dict` in
/// `keys`, returning `(code_to_gid, outer_null_gid)` without flattening `dict` into
/// a full-length `FlatVector`.
fn probe_single_dict_entries<const INSERT: bool>(
    keys: &mut GenericAggTable,
    schema: &Arc<Schema>,
    dict: &goose_vector::DictionaryVector,
) -> (Vec<Option<usize>>, Option<usize>) {
    let dict_len = dict.values.len();
    let mut seen = vec![0u64; dict_len.div_ceil(64)];
    let mut used_codes = Vec::new();
    let mut has_outer_null = false;
    let indices = dict.indices.as_slice();
    for (row, &code) in indices.iter().enumerate() {
        if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
            has_outer_null = true;
            continue;
        }
        let c = code as usize;
        if c < dict_len {
            let bit = 1u64 << (c & 63);
            if (seen[c >> 6] & bit) == 0 {
                seen[c >> 6] |= bit;
                used_codes.push(code);
            }
        }
    }

    let mut code_gids = vec![None; dict_len];
    if !used_codes.is_empty() {
        let dict_vec = Vector::Flat((*dict.values).clone());
        let mut dict_hashes = vec![0u64; dict_len];
        goose_function::hash_key_column(&dict_vec, &mut dict_hashes, 0, 1);
        let dict_batch = RowVector::new_with_rows(Arc::clone(schema), vec![dict_vec], dict_len)
            .expect("single-column dictionary values batch");
        keys.visit_set_keys::<INSERT>(&dict_batch, &used_codes, &dict_hashes, |code, g| {
            code_gids[code as usize] = g;
        });
    }

    let mut null_gid = None;
    if has_outer_null {
        let null_vec = Vector::new_null(dict.values.data_type(), 1);
        let mut null_hash = [0u64; 1];
        goose_function::hash_key_column(&null_vec, &mut null_hash, 0, 1);
        let null_batch = RowVector::new_with_rows(Arc::clone(schema), vec![null_vec], 1)
            .expect("single-row null batch");
        keys.visit_set_keys::<INSERT>(&null_batch, &[0], &null_hash, |_, g| {
            null_gid = g;
        });
    }

    (code_gids, null_gid)
}
