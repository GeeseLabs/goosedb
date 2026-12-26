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

mod direct;
mod salted;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use self::salted::GenericSaltedRows;
use self::salted::PACKED_BLOCK_SIZE;
use self::salted::PackedU128Rows;
pub use self::salted::SALTED_BLOCK_MIN_BUCKETS;
pub(crate) use self::salted::SaltedU64Rows;
use self::salted::Utf8SaltedRows;
use self::salted::mark_salted_batched;
use super::DirectIntKey;
use super::HashJoinTable;
use super::JoinProbeScratch;
use super::NULL_ROW_SENTINEL;
use super::ProbeSpec;
use super::assemble::AssembleSpec;
use super::assemble::BuildPayload;
use super::assemble::assemble_join_batch;
use super::lookup::Lookup;
use super::lookup::Probe;
use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::KeyPrograms;

/// Select physical inputs used by the residual, keeping their original binding order.
fn residual_inputs(
    filter: &Expr,
    left: &Schema,
    right: &Schema,
) -> (Schema, (Vec<usize>, Vec<usize>)) {
    let combined = left.merge(right);
    let mut needed = vec![false; combined.len()];
    let unresolved = filter.any_expr(&mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = e
        {
            let Some(slot) = combined.resolve_column(*id, qualifier.as_deref(), name) else {
                return true;
            };
            needed[slot] = true;
        }
        false
    });
    // Preserve evaluation order and original diagnostics for unresolved expressions.
    let slots = (0..combined.len()).filter(|&i| unresolved || needed[i]);
    let fields = slots.clone().map(|i| combined.field(i).clone()).collect();
    let (probe, build) = slots.partition::<Vec<_>, _>(|&i| i < left.len());
    let build = build.into_iter().map(|i| i - left.len()).collect();
    (Schema::new(fields), (probe, build))
}

/// The lookup is specialized once per batch. A visitor can stop on a first
/// witness or downstream error before walking more duplicates.
pub trait MatchRows {
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool);
}

struct LookupRows<'a, 'b> {
    probe: &'a Probe<'b>,
    dictionary: Option<&'a goose_vector::DictionaryVector>,
}

impl MatchRows for LookupRows<'_, '_> {
    #[inline]
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool) {
        let slot = match self.dictionary {
            Some(d) if d.nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) => return,
            Some(d) => d.indices[row] as usize,
            None => row,
        };
        self.probe.visit(slot, next);
    }
}

pub struct ProbeEmitter<'a, F> {
    pub(super) table: &'a HashJoinTable,
    pub(super) probe: &'a RowVector,
    pub(super) assemble: AssembleSpec<'a>,
    pub(super) chunk_limit: usize,
    pub(super) emit_batch: F,
    pub(super) downstream_ns: u64,
    pub(super) flushed_any: bool,
}

struct IntBitsetView<'a> {
    pub(super) min: i64,
    pub(super) span: u64,
    pub(super) words: &'a [u64],
    pub(super) null_matches: bool,
}

impl<'a, F: FnMut(RowVector) -> exn::Result<(), ExecError>> ProbeEmitter<'a, F> {
    pub fn new(
        table: &'a HashJoinTable,
        probe: &'a RowVector,
        spec: &'a ProbeSpec<'_>,
        emit_batch: F,
    ) -> Self {
        Self {
            table,
            probe,
            assemble: AssembleSpec {
                probe_is_identity: false,
                build_schema: &table.build_batch.schema,
                output_schema: spec.output_schema,
                left_only: matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti),
                can_have_null_build: matches!(table.join_type, JoinType::Left | JoinType::Full),
                output_projection: spec.output_projection,
                right_col_map: table.right_col_map.as_deref(),
            },
            chunk_limit: spec.batch_size.max(1),
            emit_batch,
            downstream_ns: 0,
            flushed_any: false,
        }
    }

    pub fn flush(
        &mut self,
        p_idxs: &mut Vec<u32>,
        b_idxs: &mut Vec<u32>,
        probe_is_identity: bool,
    ) -> exn::Result<(), ExecError> {
        if p_idxs.is_empty() {
            return Ok(());
        }
        // A semi/anti join emits each probe row at most once, in input order.
        // Bound bitmap size to a normal output batch for heavily fragmented input.
        let masked = self.assemble.left_only
            && !probe_is_identity
            && self.probe.num_rows <= self.chunk_limit;
        self.assemble.probe_is_identity = probe_is_identity || masked;
        let mut batch = assemble_join_batch(
            self.probe,
            self.table.build_payload(),
            p_idxs,
            b_idxs,
            &self.assemble,
        )?;
        if masked {
            batch = batch.with_selection(SelectivityVector::from_sorted_u32_indices(
                self.probe.num_rows,
                p_idxs,
            ));
        }
        let _output_charge = self.table.charge_range_batch(&batch)?;
        self.table.metrics.add_rows_out(batch.active_rows() as u64);
        self.table.metrics.add_batches_out(1);
        p_idxs.clear();
        b_idxs.clear();
        let d0 = Instant::now();
        let res = (self.emit_batch)(batch);
        self.downstream_ns = self
            .downstream_ns
            .saturating_add(d0.elapsed().as_nanos() as u64);
        res
    }

    #[inline]
    pub(super) fn push_pair(
        &mut self,
        row: usize,
        hit: u32,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<(), ExecError> {
        probe.push(row as u32);
        build.push(hit);
        if probe.len() >= self.chunk_limit {
            self.flushed_any = true;
            self.flush(probe, build, false)?;
        }
        Ok(())
    }

    pub fn probe_matches(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        macro_rules! emit_as {
            ($kind:ident) => {
                self.emit_rows::<
                    { matches!(JoinType::$kind, JoinType::Right | JoinType::Full) },
                    { matches!(JoinType::$kind, JoinType::Left | JoinType::Full | JoinType::LeftAnti) },
                    { matches!(JoinType::$kind, JoinType::LeftSemi) },
                    { matches!(JoinType::$kind, JoinType::LeftAnti) },
                >(keys, probe, build)
            };
        }
        match self.table.join_type {
            JoinType::Inner | JoinType::Cross => emit_as!(Inner),
            JoinType::Left => emit_as!(Left),
            JoinType::Right => emit_as!(Right),
            JoinType::Full => emit_as!(Full),
            JoinType::LeftSemi => emit_as!(LeftSemi),
            JoinType::LeftAnti => emit_as!(LeftAnti),
            JoinType::RightSemi => self.mark_build_rows(keys),
            _ => unreachable!("subquery joins have dedicated probes"),
        }
    }

    /// A right semi join emits matched build rows once, after the last probe.
    /// Probing only sets their flags and skips the store for a flag already set.
    fn mark_build_rows(&self, keys: &impl MatchRows) -> exn::Result<bool, ExecError> {
        if self.table.is_right_semi_exhausted() {
            return Ok(false);
        }
        let mark = |row| {
            keys.visit(row, |hit| {
                self.table.mark_right_semi_row(hit as usize);
                true
            })
        };
        match &self.probe.selection {
            Some(sel) => sel.iter_selected().for_each(mark),
            None => (0..self.probe.num_rows).for_each(mark),
        }
        Ok(false)
    }

    fn emit_rows<const MARK: bool, const UNMATCHED: bool, const SEMI: bool, const ANTI: bool>(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut identity = batch.selection.is_none();
        let mut emit_row = |row| -> exn::Result<(), ExecError> {
            let start = probe.len();
            let mut matched = false;
            let mut result = Ok(());
            keys.visit(row, |hit| {
                matched = true;
                if ANTI {
                    return false;
                }
                if MARK {
                    let flag = &self.table.matched_build[hit as usize];
                    if !flag.load(Ordering::Relaxed) {
                        flag.store(true, Ordering::Relaxed);
                    }
                }
                result = self.push_pair(row, hit, probe, build);
                !SEMI && result.is_ok()
            });
            result?;
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, probe, build)?;
            }
            identity &= !self.flushed_any && probe.len() == start + 1;
            Ok(())
        };
        if let Some(sel) = &batch.selection {
            sel.iter_selected().try_for_each(emit_row)?;
        } else {
            (0..batch.num_rows).try_for_each(&mut emit_row)?;
        }
        Ok(identity)
    }
}

impl HashJoinTable {
    // Detach the thread-local scope before invoking any downstream callback.
    fn eval_probe_keys(
        &self,
        keys: &[Expr],
        batch: &RowVector,
    ) -> exn::Result<(Vec<Vector>, MemoryReservation), ExecError> {
        let mut charge = MemoryReservation::new(self.probe_pool.clone(), "HashJoin probe");
        let scope = charge.pool().and_then(MemoryPool::enter_eval_memory_scope);
        let values = self
            .probe_programs
            .get_or_init(|| {
                KeyPrograms::new(keys, &batch.schema).with_pool(self.probe_pool.as_ref())
            })
            .eval(keys, batch)?;
        if scope.is_some() {
            let retained = super::build::retained_key_bytes(batch, &values)?;
            charge.absorb_eval_scope(scope, retained)?;
        }
        Ok((values, charge))
    }

    fn flatten_probe_keys(
        keys: &[Vector],
        charge: &mut MemoryReservation,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        keys.iter()
            .map(|key| {
                charge.try_grow(crate::operators::window::flatten_workspace_bytes(key))?;
                key.try_to_flat_shared().map_err(ExecError::from_vector)
            })
            .collect()
    }

    fn eval_residual(
        &self,
        filter: &Expr,
        batch: &RowVector,
    ) -> exn::Result<(SelectivityVector, MemoryReservation), ExecError> {
        let mut charge = MemoryReservation::new(self.probe_pool.clone(), "HashJoin residual");
        let scope = charge.pool().and_then(MemoryPool::enter_eval_memory_scope);
        let sel = self.residual.eval(filter, batch)?;
        let mut retained = 0;
        if let Some(bitmap) = sel.bitmap() {
            bitmap.visit_allocation(&mut |_, bytes| retained = bytes);
        }
        charge.absorb_eval_scope(scope, retained)?;
        Ok((sel, charge))
    }

    #[inline]
    fn mark_right_semi_row(&self, build_row: usize) {
        let flag = &self.matched_build[build_row];
        if !flag.load(Ordering::Relaxed)
            && !flag.swap(true, Ordering::AcqRel)
            && let Some(rem) = &self.unmatched_build
        {
            let prev = rem.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev > 0, "RightSemi unmatched_build underflow");
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn probe(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let chunks = self.probe_chunks(
            probe_batch,
            probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            4_096,
        )?;
        match chunks.len() {
            0 => Ok(None),
            1 => Ok(chunks.into_iter().next()),
            _ => RowVector::concat(Arc::clone(output_schema), &chunks)
                .map(Some)
                .map_err(ExecError::from_vector),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn probe_chunks(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut scratch = JoinProbeScratch::default();
        let mut out = Vec::new();
        let spec = ProbeSpec {
            probe_keys: probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            batch_size,
        };
        self.probe_with_scratch(probe_batch, &spec, &mut scratch, |batch| {
            out.push(batch);
            Ok(())
        })?;
        Ok(out)
    }

    pub fn probe_with_scratch(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        self.probe_with_scratch_until(probe_batch, spec, scratch, || false, emit_batch)
    }

    pub fn probe_with_scratch_until(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let t0 = Instant::now();
        let active_in = probe_batch.active_rows();
        self.metrics.add_rows_in(active_in as u64);
        self.metrics.add_batches_in(1);

        if probe_batch.num_rows == 0 || active_in == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        if let Some(range) = &self.range {
            let cap = spec.batch_size.max(1);
            let mut charge = MemoryReservation::new(self.probe_pool.clone(), "RangeJoin probe");
            charge.try_grow(cap.saturating_mul(size_of::<[u32; 2]>()))?;
            let mut p = Vec::with_capacity(cap);
            let mut b = Vec::with_capacity(cap);
            let rows = range.matches(probe_batch, &self.build_batch, stop);
            if range.has_residual() {
                charge.try_grow(
                    cap.saturating_mul(size_of::<[u32; 2]>())
                        .saturating_add(probe_batch.num_rows),
                )?;
                return self.probe_candidates(
                    probe_batch,
                    &rows,
                    spec,
                    (&mut p, &mut b),
                    t0,
                    emit_batch,
                );
            }
            let mut emitter = ProbeEmitter::new(self, probe_batch, spec, emit_batch);
            emitter.probe_matches(&rows, &mut p, &mut b)?;
            emitter.flush(&mut p, &mut b, false)?;
            emitter.finish_wall(t0);
            return Ok(());
        }

        if self.join_type == JoinType::Cross
            || (self.join_type == JoinType::Inner && spec.probe_keys.is_empty())
        {
            let compact_probe = probe_batch.compact();
            return self.probe_cross(&compact_probe, spec, t0, stop, emit_batch);
        }

        let Some(index) = &self.index else {
            return self.probe_empty_build(probe_batch, spec, scratch, t0, emit_batch);
        };

        if let Some(flt) = spec.residual_filter {
            if spec.probe_keys.is_empty()
                && matches!(self.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                && let BuildPayload::Columnar(build_batch) = self.build_payload()
                && build_batch.selection.is_none()
                && build_batch.num_rows > 0
                && (build_batch.num_rows <= 256 || build_batch.num_rows <= active_in)
            {
                return self.probe_keyless_semi_anti_residual(
                    (probe_batch, build_batch, flt),
                    spec,
                    scratch,
                    t0,
                    stop,
                    emit_batch,
                );
            }
            return self.probe_with_residual(probe_batch, index, spec, scratch, t0, emit_batch);
        }

        self.probe_equijoin(
            (probe_batch, active_in, t0),
            index,
            spec,
            scratch,
            emit_batch,
        )
    }

    fn probe_empty_build(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self.join_type {
            JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                unreachable!("subquery join uses its own probe")
            }
            JoinType::Inner | JoinType::Right | JoinType::LeftSemi | JoinType::RightSemi => {
                self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                Ok(())
            }
            JoinType::Full | JoinType::Left | JoinType::LeftAnti => {
                let compact = probe_batch.compact();
                let probe_rows = compact.num_rows;
                let mut emitter = ProbeEmitter::new(self, &compact, spec, emit_batch);
                let mut off = 0usize;
                while off < probe_rows {
                    let end = (off + emitter.chunk_limit).min(probe_rows);
                    scratch.out_probe_indices.clear();
                    scratch.out_probe_indices.extend(off as u32..end as u32);
                    scratch.out_build_indices.clear();
                    scratch
                        .out_build_indices
                        .resize(end - off, NULL_ROW_SENTINEL);
                    emitter.flush(
                        &mut scratch.out_probe_indices,
                        &mut scratch.out_build_indices,
                        off == 0 && end == probe_rows,
                    )?;
                    off = end;
                }
                emitter.finish_wall(t0);
                Ok(())
            }
            JoinType::Cross => unreachable!(),
        }
    }

    fn probe_equijoin(
        &self,
        (probe_batch, active_in, t0): (&RowVector, usize, Instant),
        index: &Lookup,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let (probe_keys, mut keys_charge) = self.eval_probe_keys(spec.probe_keys, probe_batch)?;

        let probe_rows = probe_batch.num_rows;
        let sel = probe_batch.selection.as_ref();
        let chunk_limit = spec.batch_size.max(1);
        let reserve_cap = active_in.min(chunk_limit);
        if scratch.out_probe_indices.capacity() < reserve_cap {
            scratch.out_probe_indices.reserve(reserve_cap);
        }
        if scratch.out_build_indices.capacity() < reserve_cap {
            scratch.out_build_indices.reserve(reserve_cap);
        }
        scratch.out_probe_indices.clear();
        scratch.out_build_indices.clear();

        let mut emitter = ProbeEmitter::new(self, probe_batch, spec, emit_batch);

        // Hash and pack each dictionary value once. The row's validity is distinct from
        // dictionary-value validity; null-safe probes with null indices use the general path.
        let dictionary = match probe_keys.as_slice() {
            [key] => match key {
                Vector::Dictionary(d)
                    if d.values.len() < active_in
                        && (!index.is_null_safe_key(0) || d.nulls.is_none())
                        && self.fast_paths.select(FastPath::JoinDictionaryProbe) =>
                {
                    Some(d)
                }
                _ => None,
            },
            _ => None,
        };

        let dict_val_vec;
        let inputs = if let Some(d) = dictionary {
            dict_val_vec = d.values.to_vector();
            std::slice::from_ref(&dict_val_vec)
        } else {
            probe_keys.as_slice()
        };
        let flat = Self::flatten_probe_keys(inputs, &mut keys_charge)?;

        // Tight vectorized batch fast path for unique direct-mapped integer build tables
        // and existence-only integer bitsets (LeftSemi / LeftAnti).
        if dictionary.is_none()
            && probe_keys.len() == 1
            && active_in <= chunk_limit
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            )
        {
            if let Some((min, span, words, build_dt)) = index.int_bitset_info()
                && let Some(dkey) = DirectIntKey::from_flat(&flat[0], &build_dt)
            {
                return self.probe_int_bitset(
                    probe_batch,
                    (dkey, sel),
                    IntBitsetView {
                        min,
                        span,
                        words,
                        null_matches: index.int_bitset_null_matches(),
                    },
                    scratch,
                    &mut emitter,
                    t0,
                );
            }
            if self.fast_paths.enabled(FastPath::JoinDirectProbe)
                && let Some((lo, buckets, build_dt)) = index.unique_direct_info()
                && let Some(dkey) = DirectIntKey::from_flat(&flat[0], &build_dt)
            {
                self.fast_paths.record(FastPath::JoinDirectProbe);
                return self.probe_direct_unique(
                    probe_batch,
                    (dkey, sel),
                    (lo, buckets),
                    scratch,
                    &mut emitter,
                    t0,
                );
            }
        }

        let probe = index.probe(
            &flat,
            dictionary.map_or(probe_rows, |d| d.values.len()),
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        let out_probe_indices = &mut scratch.out_probe_indices;
        let out_build_indices = &mut scratch.out_build_indices;

        let active_bloom = self.composite_bloom.as_ref().filter(|b| !b.is_bypassed());
        let matches = if dictionary.is_none() {
            if let (Some((entries, directory, overflow)), Some((values, valid))) =
                (index.salted_u64_info(), probe.hashed_u64_slices())
            {
                let salted = SaltedU64Rows {
                    entries,
                    directory,
                    overflow,
                    probe: values,
                    valid,
                };
                if active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe))
                {
                    emitter.probe_salted_block(
                        &salted,
                        active_bloom,
                        out_probe_indices,
                        out_build_indices,
                    )
                } else {
                    emitter.probe_matches(&salted, out_probe_indices, out_build_indices)
                }
            } else if let (Some((entries, directory, overflow)), Some((values, valid))) =
                (index.salted_u128_info(), probe.hashed_u128_slices())
                && (active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe)))
            {
                let wide = PackedU128Rows {
                    entries,
                    directory,
                    overflow,
                    probe: values,
                    valid,
                };
                emitter.probe_salted_block(
                    &wide,
                    active_bloom,
                    out_probe_indices,
                    out_build_indices,
                )
            } else if let (
                Some((entries, directory, overflow, build_keys, null_eq)),
                Some((probe_hashes, probe_flat_keys, valid)),
            ) = (index.salted_generic_info(), probe.hashed_generic_slices())
                && (active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe)))
            {
                if null_eq.is_empty()
                    && let (
                        [
                            FlatVector::Utf8 {
                                views: probe_views,
                                buffers: probe_bufs,
                                ..
                            },
                        ],
                        [
                            FlatVector::Utf8 {
                                views: build_views,
                                buffers: build_bufs,
                                ..
                            },
                        ],
                    ) = (probe_flat_keys, build_keys)
                {
                    let utf8 = Utf8SaltedRows {
                        entries,
                        directory,
                        overflow,
                        probe_hashes,
                        probe_views: probe_views.as_slice(),
                        probe_bufs: probe_bufs.as_slice(),
                        build_views: build_views.as_slice(),
                        build_bufs: build_bufs.as_slice(),
                        valid,
                    };
                    emitter.probe_salted_block(&utf8, None, out_probe_indices, out_build_indices)
                } else {
                    let generic = GenericSaltedRows {
                        entries,
                        directory,
                        overflow,
                        probe_hashes,
                        probe_keys: probe_flat_keys,
                        build_keys,
                        null_equals_null: null_eq,
                        valid,
                    };
                    emitter.probe_salted_block(
                        &generic,
                        active_bloom,
                        out_probe_indices,
                        out_build_indices,
                    )
                }
            } else {
                emitter.probe_matches(
                    &LookupRows {
                        probe: &probe,
                        dictionary,
                    },
                    out_probe_indices,
                    out_build_indices,
                )
            }
        } else {
            emitter.probe_matches(
                &LookupRows {
                    probe: &probe,
                    dictionary,
                },
                out_probe_indices,
                out_build_indices,
            )
        };
        let result = matches.and_then(|identity| {
            emitter.flush(
                out_probe_indices,
                out_build_indices,
                identity && out_probe_indices.len() == probe_rows,
            )
        });
        emitter.finish_wall(t0);
        result
    }

    fn probe_with_residual(
        &self,
        probe_batch: &RowVector,
        index: &Lookup,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let compact_probe = probe_batch.compact();
        let probe_rows = compact_probe.num_rows;
        let (probe_keys, mut keys_charge) =
            self.eval_probe_keys(spec.probe_keys, &compact_probe)?;
        let flat = Self::flatten_probe_keys(&probe_keys, &mut keys_charge)?;
        let probe = index.probe(
            &flat,
            probe_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );

        self.probe_candidates(
            &compact_probe,
            &LookupRows {
                probe: &probe,
                dictionary: None,
            },
            spec,
            (
                &mut scratch.out_probe_indices,
                &mut scratch.out_build_indices,
            ),
            t0,
            emit_batch,
        )
    }

    fn probe_candidates(
        &self,
        compact_probe: &RowVector,
        probe: &impl MatchRows,
        spec: &ProbeSpec<'_>,
        (out_p, out_b): (&mut Vec<u32>, &mut Vec<u32>),
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let flt = spec.residual_filter.expect("candidate filter");
        let probe_rows = compact_probe.num_rows;
        let chunk_limit = spec.batch_size.max(1);
        let (candidate_schema, inputs) =
            residual_inputs(flt, &compact_probe.schema, &self.build_batch.schema);
        let candidate_schema = Arc::new(candidate_schema);
        let capacity = if self.range.is_some() {
            chunk_limit
        } else {
            chunk_limit.min(probe_rows.saturating_mul(2).max(16))
        };
        let mut cand_p = Vec::with_capacity(capacity);
        let mut cand_b = Vec::with_capacity(cand_p.capacity());
        let mut matched_probe = vec![false; probe_rows];
        out_p.clear();
        out_b.clear();

        let mut emitter = ProbeEmitter::new(self, compact_probe, spec, emit_batch);
        let cand_assemble = AssembleSpec {
            probe_is_identity: false,
            build_schema: &self.build_batch.schema,
            output_schema: &candidate_schema,
            left_only: false,
            can_have_null_build: false,
            output_projection: Some(&inputs),
            right_col_map: None,
        };

        let mut eval_candidates = |cp: &mut Vec<u32>,
                                   cb: &mut Vec<u32>,
                                   matched: &mut [bool],
                                   out_p: &mut Vec<u32>,
                                   out_b: &mut Vec<u32>|
         -> exn::Result<(), ExecError> {
            if cp.is_empty() {
                return Ok(());
            }
            let cand_batch =
                assemble_join_batch(compact_probe, self.build_payload(), cp, cb, &cand_assemble)?;
            let _candidate_charge = self.charge_range_batch(&cand_batch)?;
            let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
            for i in sel.iter_selected() {
                let p_row = cp[i];
                let b_row = cb[i];
                let already_matched = matched[p_row as usize];
                matched[p_row as usize] = true;
                match self.join_type {
                    JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                        unreachable!("subquery join uses its own probe")
                    }
                    JoinType::Inner | JoinType::Left | JoinType::Cross => {
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::Right | JoinType::Full => {
                        let mb = &self.matched_build[b_row as usize];
                        if !mb.load(Ordering::Relaxed) {
                            mb.store(true, Ordering::Relaxed);
                        }
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::LeftSemi => {
                        if !already_matched {
                            out_p.push(p_row);
                            out_b.push(NULL_ROW_SENTINEL);
                        }
                    }
                    JoinType::RightSemi => {
                        self.mark_right_semi_row(b_row as usize);
                    }
                    JoinType::LeftAnti => {}
                }
                if out_p.len() >= chunk_limit {
                    emitter.flush(out_p, out_b, false)?;
                }
            }
            cp.clear();
            cb.clear();
            Ok(())
        };

        // A build row marked by an earlier probe row needs no further residual evaluation.
        let marks_build = self.join_type == JoinType::RightSemi;
        let mut visit_err: Option<exn::Exn<ExecError>> = None;
        for p_row in 0..probe_rows {
            if compact_probe
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(p_row))
            {
                matched_probe[p_row] = true;
                continue;
            }
            probe.visit(p_row, |br| {
                if marks_build && self.matched_build[br as usize].load(Ordering::Relaxed) {
                    return true;
                }
                cand_p.push(p_row as u32);
                cand_b.push(br);
                if cand_p.len() >= chunk_limit
                    && let Err(e) =
                        eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b)
                {
                    visit_err = Some(e);
                    return false;
                }
                true
            });
            if let Some(err) = visit_err {
                emitter.finish_wall(t0);
                return Err(err);
            }
        }
        eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b)?;

        if matches!(
            self.join_type,
            JoinType::Full | JoinType::Left | JoinType::LeftAnti
        ) {
            for (p_row, &was_matched) in matched_probe.iter().enumerate() {
                if !was_matched {
                    out_p.push(p_row as u32);
                    out_b.push(NULL_ROW_SENTINEL);
                    if out_p.len() >= chunk_limit {
                        emitter.flush(out_p, out_b, false)?;
                    }
                }
            }
        }

        emitter.flush(out_p, out_b, false)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    /// Probes a contiguous linear sub-range `pair_range` of the Cartesian product
    /// `0..(compact_probe.num_rows * self.build_batch.num_rows)`.
    /// Probes a flat `[start, end)` pair range of a keyless cross join, stopping
    /// early if `stop()` becomes true.
    ///
    /// Callers must pass a compacted `compact_probe` (`selection.is_none()`) and
    /// account for `rows_in` / `batches_in` once per input batch before fanning out.
    pub fn probe_cross_range(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        pair_range: std::ops::Range<usize>,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(compact_probe.selection.is_none());
        let start_ns = GlobalContext::current().monotonic_ns();
        self.probe_cross_pairs(compact_probe, spec, pair_range, stop, emit_batch, || {
            GlobalContext::current()
                .monotonic_ns()
                .saturating_sub(start_ns)
        })
    }

    fn probe_cross(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        t0: Instant,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = compact_probe.num_rows;
        let bn = self.build_batch.num_rows;
        if probe_rows == 0 || bn == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }
        // Both counts are below `u32::MAX`, so their product fits in a 64-bit `usize`.
        self.probe_cross_pairs(
            compact_probe,
            spec,
            0..probe_rows * bn,
            stop,
            emit_batch,
            || t0.elapsed().as_nanos() as u64,
        )
    }

    fn probe_cross_pairs(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        pair_range: std::ops::Range<usize>,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
        elapsed_ns: impl Fn() -> u64,
    ) -> exn::Result<(), ExecError> {
        let chunk_limit = spec.batch_size.max(1);
        let probe_rows = compact_probe.num_rows;
        let bn = self.build_batch.num_rows;
        let max_pairs = probe_rows.saturating_mul(bn);
        let start = pair_range.start.min(max_pairs);
        let end = pair_range.end.min(max_pairs);
        if probe_rows == 0 || bn == 0 || start >= end || stop() {
            self.metrics.add_wall_ns(elapsed_ns());
            return Ok(());
        }
        let range_len = end - start;
        let cap = range_len.min(chunk_limit);
        let mut emitter = ProbeEmitter::new(self, compact_probe, spec, emit_batch);
        let mut out_p = Vec::with_capacity(cap);
        let mut out_b = Vec::with_capacity(cap);

        if let Some(flt) = spec.residual_filter {
            // Materialize only columns referenced by the residual predicate before
            // gathering full output columns for surviving pairs.
            let (candidate_schema, inputs) =
                residual_inputs(flt, &compact_probe.schema, &self.build_batch.schema);
            let candidate_schema = Arc::new(candidate_schema);
            let cand_assemble = AssembleSpec {
                probe_is_identity: false,
                build_schema: &self.build_batch.schema,
                output_schema: &candidate_schema,
                left_only: false,
                can_have_null_build: false,
                output_projection: Some(&inputs),
                right_col_map: None,
            };
            let mut cand_p = Vec::with_capacity(cap);
            let mut cand_b = Vec::with_capacity(cap);
            let mut eval_candidates = |cp: &mut Vec<u32>,
                                       cb: &mut Vec<u32>,
                                       out_p: &mut Vec<u32>,
                                       out_b: &mut Vec<u32>|
             -> exn::Result<bool, ExecError> {
                if cp.is_empty() {
                    return Ok(stop());
                }
                let cand_batch = assemble_join_batch(
                    compact_probe,
                    self.build_payload(),
                    cp,
                    cb,
                    &cand_assemble,
                )?;
                let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
                for i in sel.iter_selected() {
                    out_p.push(cp[i]);
                    out_b.push(cb[i]);
                    if out_p.len() >= chunk_limit {
                        emitter.flush(out_p, out_b, false)?;
                        if stop() {
                            cp.clear();
                            cb.clear();
                            return Ok(true);
                        }
                    }
                }
                cp.clear();
                cb.clear();
                Ok(stop())
            };
            let mut pr = start / bn;
            let mut br = start % bn;
            let mut remaining = range_len;
            let mut stopped = false;
            'residual: while remaining > 0 {
                let row_rem = remaining.min(bn - br);
                let pr_u32 = pr as u32;
                let mut b = br;
                let b_end = br + row_rem;
                while b < b_end {
                    let step = (b_end - b).min(chunk_limit - cand_p.len());
                    cand_p.resize(cand_p.len() + step, pr_u32);
                    cand_b.extend(b as u32..(b + step) as u32);
                    b += step;
                    if cand_p.len() >= chunk_limit
                        && eval_candidates(&mut cand_p, &mut cand_b, &mut out_p, &mut out_b)?
                    {
                        stopped = true;
                        break 'residual;
                    }
                }
                remaining -= row_rem;
                pr += 1;
                br = 0;
            }
            if !stopped && !eval_candidates(&mut cand_p, &mut cand_b, &mut out_p, &mut out_b)? {
                emitter.flush(&mut out_p, &mut out_b, false)?;
            }
        } else {
            let mut pr = start / bn;
            let mut br = start % bn;
            let mut remaining = range_len;
            let mut stopped = false;
            'cross: while remaining > 0 {
                let row_rem = remaining.min(bn - br);
                let pr_u32 = pr as u32;
                let mut b = br;
                let b_end = br + row_rem;
                while b < b_end {
                    let step = (b_end - b).min(chunk_limit - out_p.len());
                    out_p.resize(out_p.len() + step, pr_u32);
                    out_b.extend(b as u32..(b + step) as u32);
                    b += step;
                    if out_p.len() >= chunk_limit {
                        emitter.flush(&mut out_p, &mut out_b, false)?;
                        if stop() {
                            stopped = true;
                            break 'cross;
                        }
                    }
                }
                remaining -= row_rem;
                pr += 1;
                br = 0;
            }
            if !stopped {
                emitter.flush(&mut out_p, &mut out_b, false)?;
            }
        }
        emitter.finish_wall_ns(elapsed_ns());
        Ok(())
    }

    /// Marks `keep[row] = true` for every active row (still `false` in `keep`) whose
    /// `flat_keys` match at least one row in this join table's index.
    pub fn mark_matching_rows(
        &self,
        flat_keys: &[FlatVector],
        num_rows: usize,
        sel: Option<&SelectivityVector>,
        keep: &mut [bool],
        scratch: &mut JoinProbeScratch,
    ) {
        let Some(index) = &self.index else {
            return;
        };
        let probe = index.probe(
            flat_keys,
            num_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        if let (Some((entries, directory, overflow)), Some((values, valid))) =
            (index.salted_u64_info(), probe.hashed_u64_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            let salted = SaltedU64Rows {
                entries,
                directory,
                overflow,
                probe: values,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&salted, num_rows, sel, keep);
            return;
        }
        if let (Some((entries, directory, overflow)), Some((values, valid))) =
            (index.salted_u128_info(), probe.hashed_u128_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            let wide = PackedU128Rows {
                entries,
                directory,
                overflow,
                probe: values,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&wide, num_rows, sel, keep);
            return;
        }
        if let (
            Some((entries, directory, overflow, build_keys, null_eq)),
            Some((probe_hashes, probe_flat_keys, valid)),
        ) = (index.salted_generic_info(), probe.hashed_generic_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            if null_eq.is_empty()
                && let (
                    [
                        FlatVector::Utf8 {
                            views: probe_views,
                            buffers: probe_bufs,
                            ..
                        },
                    ],
                    [
                        FlatVector::Utf8 {
                            views: build_views,
                            buffers: build_bufs,
                            ..
                        },
                    ],
                ) = (probe_flat_keys, build_keys)
            {
                let utf8 = Utf8SaltedRows {
                    entries,
                    directory,
                    overflow,
                    probe_hashes,
                    probe_views: probe_views.as_slice(),
                    probe_bufs: probe_bufs.as_slice(),
                    build_views: build_views.as_slice(),
                    build_bufs: build_bufs.as_slice(),
                    valid,
                };
                mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&utf8, num_rows, sel, keep);
                return;
            }
            let generic = GenericSaltedRows {
                entries,
                directory,
                overflow,
                probe_hashes,
                probe_keys: probe_flat_keys,
                build_keys,
                null_equals_null: null_eq,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&generic, num_rows, sel, keep);
            return;
        }
        if let Some(sel) = sel {
            for row in sel.iter_selected() {
                if !keep[row] && probe.contains(row) {
                    keep[row] = true;
                }
            }
        } else {
            for (row, kept) in keep.iter_mut().enumerate().take(num_rows) {
                if !*kept && probe.contains(row) {
                    *kept = true;
                }
            }
        }
    }
}
