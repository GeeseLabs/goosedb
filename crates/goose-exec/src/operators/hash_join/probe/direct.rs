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

//! Direct-mapped integer, existence-bitset, and keyless semi/anti residual probe fast paths.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::DirectIntKey;
use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::ProbeSpec;
use crate::operators::hash_join::probe::IntBitsetView;
use crate::operators::hash_join::probe::ProbeEmitter;
use crate::operators::hash_join::probe::residual_inputs;

fn probe_bitset_slice<const ANTI: bool, const NULL_MATCHES: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    (min, span): (i64, u64),
    words: &[u64],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let contains = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(min as u64);
        offset <= span && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
    };
    let mut emit = |row: usize, hit: bool| {
        if hit != ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                let hit = if valid.is_set(row) {
                    contains(values[row])
                } else {
                    NULL_MATCHES
                };
                emit(row, hit);
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, contains(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                let hit = if valid.is_set(row) {
                    contains(value)
                } else {
                    NULL_MATCHES
                };
                emit(row, hit);
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, contains(value));
            }
        }
    }
}

fn probe_direct_slice<const LEFT: bool, const ANTI: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    lo: u64,
    buckets: &[u32],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let lookup = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(lo);
        if offset < buckets.len() as u64 {
            buckets[offset as usize]
        } else {
            EMPTY_BUCKET
        }
    };
    let mut emit = |row: usize, hit: u32| {
        if hit != EMPTY_BUCKET {
            if !ANTI {
                probe.push(row as u32);
                build.push(hit);
            }
        } else if LEFT || ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(values[row])
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, lookup(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(value)
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, lookup(value));
            }
        }
    }
}

impl HashJoinTable {
    pub(crate) fn probe_int_bitset<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        (dkey, sel): (DirectIntKey<'_>, Option<&SelectivityVector>),
        bitset: IntBitsetView<'_>,
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let IntBitsetView {
            min,
            span,
            words,
            null_matches,
        } = bitset;
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match (self.join_type, null_matches) {
                    (JoinType::LeftAnti, false) => {
                        probe_bitset_slice::<true, false, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (JoinType::LeftAnti, true) => {
                        probe_bitset_slice::<true, true, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (_, false) => {
                        probe_bitset_slice::<false, false, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (_, true) => {
                        probe_bitset_slice::<false, true, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                }
            };
        }
        match dkey {
            DirectIntKey::I8(values, valid) => probe_as!(values, valid),
            DirectIntKey::I16(values, valid) => probe_as!(values, valid),
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
            DirectIntKey::U8(values, valid) => probe_as!(values, valid),
            DirectIntKey::U16(values, valid) => probe_as!(values, valid),
            DirectIntKey::U32(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    pub(crate) fn probe_direct_unique<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        (dkey, sel): (DirectIntKey<'_>, Option<&SelectivityVector>),
        (lo, buckets): (u64, &[u32]),
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match self.join_type {
                    JoinType::Left => probe_direct_slice::<true, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    JoinType::LeftAnti => probe_direct_slice::<false, true, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    _ => probe_direct_slice::<false, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                }
            };
        }
        match dkey {
            DirectIntKey::I8(values, valid) => probe_as!(values, valid),
            DirectIntKey::I16(values, valid) => probe_as!(values, valid),
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
            DirectIntKey::U8(values, valid) => probe_as!(values, valid),
            DirectIntKey::U16(values, valid) => probe_as!(values, valid),
            DirectIntKey::U32(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    pub(crate) fn probe_keyless_semi_anti_residual(
        &self,
        (probe_batch, build_batch, flt): (&RowVector, &RowVector, &Expr),
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let compact_probe = probe_batch.compact();
        let probe_rows = compact_probe.num_rows;
        let bn = build_batch.num_rows;
        debug_assert!(bn > 0);
        if probe_rows == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        let (candidate_schema, (probe_cols, build_cols)) =
            residual_inputs(flt, &compact_probe.schema, &build_batch.schema);
        let candidate_schema = Arc::new(candidate_schema);
        let mut probe_vecs: Vec<Vector> = probe_cols
            .iter()
            .map(|&col| compact_probe.columns[col].clone())
            .collect();

        let mut unmatched = vec![true; probe_rows];
        let mut orig_rows: Vec<u32> = (0..probe_rows as u32).collect();
        let mut keep_local: Vec<u32> = Vec::new();
        let mut columns = Vec::with_capacity(probe_vecs.len() + build_cols.len());
        let mut compact_charge =
            MemoryReservation::new(self.probe_pool.clone(), "HashJoin semi/anti compact");
        let constant_across_build = build_cols.is_empty() && flt.is_deterministic_scalar();

        for b_row in 0..bn {
            let cur_rows = orig_rows.len();
            if cur_rows == 0 || stop() {
                break;
            }
            columns.clear();
            columns.extend(probe_vecs.iter().cloned());
            for &b_col in &build_cols {
                columns.push(Vector::new_constant(
                    build_batch.columns[b_col].get_scalar(b_row),
                    cur_rows,
                ));
            }
            let cand_batch = RowVector::new_with_rows(
                Arc::clone(&candidate_schema),
                std::mem::take(&mut columns),
                cur_rows,
            )
            .map_err(ExecError::from_vector)?;
            let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
            columns = cand_batch.columns;
            let mut any_matched = false;
            for local_row in sel.iter_selected() {
                let orig_row = orig_rows[local_row] as usize;
                if unmatched[orig_row] {
                    unmatched[orig_row] = false;
                    any_matched = true;
                }
            }
            if constant_across_build {
                break;
            }
            if any_matched && b_row + 1 < bn {
                keep_local.clear();
                let mut write = 0;
                for local_idx in 0..cur_rows {
                    let orig_row = orig_rows[local_idx];
                    if unmatched[orig_row as usize] {
                        keep_local.push(local_idx as u32);
                        orig_rows[write] = orig_row;
                        write += 1;
                    }
                }
                orig_rows.truncate(write);
                if orig_rows.is_empty() {
                    break;
                }
                let next_bytes = probe_vecs.iter().fold(0usize, |acc, v| {
                    acc.saturating_add(
                        orig_rows
                            .len()
                            .saturating_mul(v.data_type().nominal_byte_width()),
                    )
                });
                let peak_bytes = compact_charge.bytes().max(next_bytes);
                compact_charge.try_resize(peak_bytes)?;
                for vec in &mut probe_vecs {
                    *vec = vec.take_shared(&keep_local);
                }
                compact_charge.try_resize(next_bytes)?;
            }
        }

        if stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        let chunk_limit = spec.batch_size.max(1);
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        out_p.clear();
        out_b.clear();
        let mut emitter = ProbeEmitter::new(self, &compact_probe, spec, emit_batch);
        let emit_unmatched = self.join_type == JoinType::LeftAnti;
        let mut stopped = false;
        for (row, &is_unmatched) in unmatched.iter().enumerate() {
            if is_unmatched == emit_unmatched {
                out_p.push(row as u32);
                out_b.push(NULL_ROW_SENTINEL);
                if out_p.len() >= chunk_limit {
                    emitter.flush(out_p, out_b, false)?;
                    if stop() {
                        stopped = true;
                        break;
                    }
                }
            }
        }
        if !stopped {
            emitter.flush(out_p, out_b, out_p.len() == probe_rows)?;
        }
        emitter.finish_wall(t0);
        Ok(())
    }
}
