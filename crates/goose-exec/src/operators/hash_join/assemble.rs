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
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::tuple_store::TupleContainer;
use crate::pool::MorselThreadPool;

pub(crate) enum BuildPayload<'a> {
    Columnar(&'a RowVector),
    Tuple(&'a TupleContainer),
}

impl HashJoinTable {
    #[inline]
    pub(crate) fn build_payload(&self) -> BuildPayload<'_> {
        match &self.tuple_store {
            Some(tc) => BuildPayload::Tuple(tc),
            None => BuildPayload::Columnar(&self.build_batch),
        }
    }
}

pub(crate) struct AssembleSpec<'a> {
    pub(crate) probe_is_identity: bool,
    pub(crate) build_schema: &'a Schema,
    pub(crate) output_schema: &'a Arc<Schema>,
    pub(crate) left_only: bool,
    pub(crate) can_have_null_build: bool,
    pub(crate) output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub(crate) right_col_map: Option<&'a [usize]>,
}

#[inline]
fn take_vector(v: &Vector, rows: &[u32], share_slabs: bool) -> Vector {
    if share_slabs {
        v.take_shared(rows)
    } else {
        v.take(rows)
    }
}

/// Resolve requested physical columns before gathering either side. Missing
/// sides can synthesize nulls without allocating or taking an input vector.
pub(crate) fn projected_batch(
    schema: &Arc<Schema>,
    rows: usize,
    projection: Option<&(Vec<usize>, Vec<usize>)>,
    left_width: usize,
    right_width: Option<usize>,
    left: impl FnMut(usize) -> Vector,
    right: impl FnMut(usize) -> Vector,
) -> exn::Result<RowVector, ExecError> {
    let mut columns = Vec::with_capacity(schema.len());
    match projection {
        Some((l, r)) => {
            columns.extend(l.iter().copied().map(left));
            if right_width.is_some() {
                columns.extend(r.iter().copied().map(right));
            }
        }
        None => {
            columns.extend((0..left_width).map(left));
            columns.extend((0..right_width.unwrap_or(0)).map(right));
        }
    }
    RowVector::new_with_rows(Arc::clone(schema), columns, rows).map_err(ExecError::from_vector)
}

pub(crate) fn assemble_join_batch(
    probe: &RowVector,
    build: BuildPayload<'_>,
    probe_indices: &[u32],
    build_indices: &[u32],
    spec: &AssembleSpec<'_>,
) -> exn::Result<RowVector, ExecError> {
    let n = if spec.probe_is_identity {
        probe.num_rows
    } else {
        probe_indices.len()
    };
    // Streaming join batches (n >= 128) share build/probe UTF-8 string slabs and Variant arenas
    // without per-batch repacking; retaining operators call `RowVector::compact()` to repack.
    let share_slabs = n >= 128;
    let right_map = spec.output_projection.and(spec.right_col_map);
    match build {
        BuildPayload::Columnar(build_rv) => {
            let gather = (!spec.left_only
                && spec.can_have_null_build
                && build_indices.contains(&NULL_ROW_SENTINEL))
            .then(|| NullableGather::new(build_indices));
            projected_batch(
                spec.output_schema,
                n,
                spec.output_projection,
                probe.columns.len(),
                (!spec.left_only).then_some(build_rv.columns.len()),
                |i| {
                    let c = &probe.columns[i];
                    if spec.probe_is_identity {
                        c.clone()
                    } else {
                        take_vector(c, probe_indices, share_slabs)
                    }
                },
                |i| {
                    let slot = right_map.map_or(i, |map| map[i]);
                    let c = &build_rv.columns[slot];
                    match &gather {
                        Some(g) => g.take_with_sharing(
                            c,
                            &spec.build_schema.field(slot).data_type,
                            share_slabs,
                        ),
                        None => take_vector(c, build_indices, share_slabs),
                    }
                },
            )
        }
        BuildPayload::Tuple(tc) => {
            let mut columns = Vec::with_capacity(spec.output_schema.len());
            let mut gather_left = |i: usize| {
                let c = &probe.columns[i];
                if spec.probe_is_identity {
                    c.clone()
                } else {
                    take_vector(c, probe_indices, share_slabs)
                }
            };
            let right_slots: Vec<usize> = match spec.output_projection {
                Some((l, r)) => {
                    columns.extend(l.iter().copied().map(&mut gather_left));
                    if spec.left_only {
                        Vec::new()
                    } else {
                        r.iter()
                            .copied()
                            .map(|i| right_map.map_or(i, |map| map[i]))
                            .collect()
                    }
                }
                None => {
                    columns.extend((0..probe.columns.len()).map(&mut gather_left));
                    if spec.left_only {
                        Vec::new()
                    } else {
                        (0..tc.layout.kinds.len()).collect()
                    }
                }
            };
            if !right_slots.is_empty() {
                let has_null_sentinel =
                    spec.can_have_null_build && build_indices.contains(&NULL_ROW_SENTINEL);
                columns.extend(tc.gather_columns(
                    &right_slots,
                    build_indices,
                    has_null_sentinel,
                    share_slabs,
                )?);
            }
            RowVector::new_with_rows(Arc::clone(spec.output_schema), columns, n)
                .map_err(ExecError::from_vector)
        }
    }
}

struct NullableGather {
    indices: Vec<u32>,
    valid: Bitmap,
    len: usize,
    all_null: bool,
}

impl NullableGather {
    pub fn new(rows: &[u32]) -> Self {
        if rows.iter().all(|&r| r == NULL_ROW_SENTINEL) {
            return Self {
                indices: Vec::new(),
                valid: Bitmap::new_all_unset(0),
                len: rows.len(),
                all_null: true,
            };
        }
        let mut valid = MutableBitmap::with_capacity(rows.len());
        let indices = rows
            .iter()
            .map(|&r| {
                let keep = r != NULL_ROW_SENTINEL;
                valid.push(keep);
                if keep { r } else { 0 }
            })
            .collect();
        Self {
            indices,
            valid: valid.freeze(),
            len: rows.len(),
            all_null: false,
        }
    }

    fn take(&self, v: &Vector, dt: &DataType) -> Vector {
        self.take_impl(v, dt, true)
    }

    fn take_with_sharing(&self, v: &Vector, dt: &DataType, share_slabs: bool) -> Vector {
        self.take_impl(v, dt, !share_slabs)
    }

    fn take_impl(&self, v: &Vector, dt: &DataType, repack: bool) -> Vector {
        if self.all_null || v.is_empty() || *dt == DataType::Null || v.data_type() == DataType::Null
        {
            return Vector::new_null(dt.clone(), self.len);
        }
        if let Vector::Dictionary(dict) = v {
            let indices = self
                .indices
                .iter()
                .enumerate()
                .map(|(i, &r)| {
                    if !self.valid.is_set(i)
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(r as usize))
                    {
                        NULL_ROW_SENTINEL
                    } else {
                        dict.indices[r as usize]
                    }
                })
                .collect::<Vec<_>>();
            return Self::new(&indices).take_impl(&dict.values.to_vector(), dt, repack);
        }
        let flat = take_vector(v, &self.indices, !repack).to_flat();
        let valid = flat
            .nulls()
            .map_or_else(|| self.valid.clone(), |n| n.bitwise_and(&self.valid));
        Vector::Flat(flat.with_validity(Some(valid)))
    }
}

pub fn take_with_null_sentinel(v: &Vector, rows: &[u32], dt: &DataType) -> Vector {
    NullableGather::new(rows).take(v, dt)
}

impl HashJoinTable {
    /// Resolve the group's verified unique anchor once for every deferred column.
    pub(crate) fn unique_build_rows(&self, keys: &Vector) -> Vec<u32> {
        let key = keys.to_flat();
        let (mut narrow, mut wide) = (Vec::new(), Vec::new());
        let probe = self
            .index
            .as_ref()
            .expect("verified unique build index")
            .probe(
                std::slice::from_ref(&key),
                key.len(),
                (&mut narrow, &mut wide),
            );
        (0..key.len())
            .map(|row| {
                let mut found = NULL_ROW_SENTINEL;
                probe.visit(row, |i| {
                    found = i;
                    false
                });
                found
            })
            .collect()
    }

    pub(crate) fn gather_build_rows(
        &self,
        rows: &[u32],
        original_col: usize,
    ) -> exn::Result<Vector, ExecError> {
        let slot = self
            .right_col_map
            .as_deref()
            .map_or(original_col, |m| m[original_col]);
        let share = rows.len() >= 128;
        if let Some(tc) = &self.tuple_store {
            return tc.gather_column(slot, rows, rows.contains(&NULL_ROW_SENTINEL), share);
        }
        let col = &self.build_batch.columns[slot];
        Ok(if rows.contains(&NULL_ROW_SENTINEL) {
            NullableGather::new(rows).take_with_sharing(
                col,
                &self.build_batch.schema.field(slot).data_type,
                share,
            )
        } else {
            take_vector(col, rows, share)
        })
    }

    /// Gather bounded waves in build-row order, so a streaming sink can release
    /// or spill a wave before materializing more unmatched payload. A right semi
    /// join emits its matched build rows instead.
    pub fn for_each_unmatched_right(
        &self,
        probe_schema: &Schema,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
        check: impl Fn() -> exn::Result<(), ExecError> + Sync,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if !crate::operators::hash_join::emits_build_after_probe(self.join_type) {
            return Ok(());
        }
        let rows = self.matched_build.len();
        let size = batch_size.max(1);
        let count = rows.div_ceil(size);
        let workers = MorselThreadPool::effective_workers(rows, 8, self.drivers);
        for start in (0..count).step_by(workers) {
            check()?;
            let n = workers.min(count - start);
            let gather = |i: usize| {
                let offset = (start + i) * size;
                self.unmatched_right_batch(
                    offset..(offset + size).min(rows),
                    probe_schema,
                    output_schema,
                    output_projection,
                )
            };
            if n == 1 {
                if let Some(batch) = gather(0)? {
                    emit(batch)?;
                }
            } else {
                for batch in MorselThreadPool::current().map(n, n, gather) {
                    if let Some(batch) = batch? {
                        emit(batch)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn unmatched_right_batch(
        &self,
        rows: std::ops::Range<usize>,
        probe_schema: &Schema,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        // A right semi join outputs only build columns, from the rows that matched.
        let semi = self.join_type == JoinType::RightSemi;
        let unmatched: Vec<_> = rows
            .filter(|&r| self.matched_build[r].load(Ordering::Relaxed) == semi)
            .map(|r| r as u32)
            .collect();
        if unmatched.is_empty() {
            return Ok(None);
        }
        let map = output_projection.and(self.right_col_map.as_deref());
        let combined = if let Some(tc) = &self.tuple_store {
            let mut columns = Vec::with_capacity(output_schema.len());
            let left_width = if semi { 0 } else { probe_schema.len() };
            let right_slots: Vec<usize> = match output_projection {
                Some((l, r)) => {
                    for &i in l {
                        columns.push(Vector::new_null(
                            probe_schema.field(i).data_type.clone(),
                            unmatched.len(),
                        ));
                    }
                    r.iter().copied().map(|i| map.map_or(i, |m| m[i])).collect()
                }
                None => {
                    for i in 0..left_width {
                        columns.push(Vector::new_null(
                            probe_schema.field(i).data_type.clone(),
                            unmatched.len(),
                        ));
                    }
                    (0..tc.layout.kinds.len()).collect()
                }
            };
            columns.extend(tc.gather_columns(&right_slots, &unmatched, false, false)?);
            RowVector::new_with_rows(Arc::clone(output_schema), columns, unmatched.len())
                .map_err(ExecError::from_vector)?
        } else {
            projected_batch(
                output_schema,
                unmatched.len(),
                output_projection,
                if semi { 0 } else { probe_schema.len() },
                Some(self.build_batch.columns.len()),
                |i| Vector::new_null(probe_schema.field(i).data_type.clone(), unmatched.len()),
                |i| self.build_batch.columns[map.map_or(i, |m| m[i])].take(&unmatched),
            )?
        };
        self.metrics.add_rows_out(unmatched.len() as u64);
        Ok(Some(combined))
    }
}
