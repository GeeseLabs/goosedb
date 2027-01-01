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

//! Probe adapters for partition replay and the range index. In-memory
//! equi and Cartesian joins run in the tile program. Both paths use
//! the same key packing, prefilter, and resumable match cursor.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::KeyPrograms;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::ProbeSpec;
use crate::operators::hash_join::lookup::BoundProbe;
use crate::pool::monotonic_ns;

/// Select physical inputs used by the residual, keeping their original binding order.
fn residual_inputs(
    filter: &Expr,
    left: &Schema,
    right: &Schema,
) -> (Schema, (Vec<usize>, Vec<usize>)) {
    let combined = left.merge(right);
    let mut needed = vec![false; combined.len()];
    let unresolved = filter.any_expr(&mut |e| {
        if let Expr::Column { id, .. } = e {
            let Some(slot) = combined.index_of_id(*id) else {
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

enum ReplayRows<'a> {
    Lookup(BoundProbe<'a>),
    Cartesian(usize),
}

impl MatchRows for ReplayRows<'_> {
    #[inline]
    fn visit(&self, row: usize, mut next: impl FnMut(u32) -> bool) {
        let mut cursor = match self {
            Self::Lookup(probe) => probe.cursor(row),
            Self::Cartesian(rows) => {
                crate::operators::hash_join::lookup::MatchCursor::rows(0..*rows)
            }
        };
        for hit in &mut cursor {
            if !next(hit) {
                break;
            }
        }
    }
}

/// Explicit row pairs only exist at the partition replay and range
/// boundaries. Reuse the same physical-field gather as the tile sink.
struct ReplayProjection<'a> {
    probe_is_identity: bool,
    output_schema: &'a Arc<Schema>,
    left_only: bool,
    output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    right_col_map: Option<&'a [usize]>,
}

impl ReplayProjection<'_> {
    fn gather(
        &self,
        table: &HashJoinTable,
        probe: &RowVector,
        left: &[u32],
        right: &[u32],
    ) -> exn::Result<RowVector, ExecError> {
        let rows = if self.probe_is_identity {
            probe.num_rows
        } else {
            left.len()
        };
        let mut columns = Vec::with_capacity(self.output_schema.len());
        let read = |i: usize| {
            let col = &probe.columns[i];
            if self.probe_is_identity {
                col.clone()
            } else if rows >= 128 {
                col.take_shared(left)
            } else {
                col.take(left)
            }
        };
        match self.output_projection {
            Some((l, r)) => {
                columns.extend(l.iter().copied().map(read));
                if !self.left_only {
                    for &i in r {
                        let field = self.right_col_map.map_or(i, |m| m[i]);
                        columns.push(table.gather_physical(field, right, rows >= 128)?);
                    }
                }
            }
            None => {
                columns.extend((0..probe.columns.len()).map(read));
                if !self.left_only {
                    for field in 0..table.build_batch.schema.len() {
                        columns.push(table.gather_physical(field, right, rows >= 128)?);
                    }
                }
            }
        }
        RowVector::new_with_rows(self.output_schema.clone(), columns, rows)
            .map_err(ExecError::from_vector)
    }
}

struct ProbeOutput<'a, F> {
    emit: F,
    stop: &'a dyn Fn() -> bool,
}

pub struct ProbeEmitter<'a, F> {
    pub(crate) table: &'a HashJoinTable,
    pub(crate) probe: &'a RowVector,
    projection: ReplayProjection<'a>,
    pub(crate) chunk_limit: usize,
    output: ProbeOutput<'a, F>,
    stopped: bool,
    pub(crate) downstream_ns: u64,
    pub(crate) flushed_any: bool,
}

impl<'a, F: FnMut(RowVector) -> exn::Result<(), ExecError>> ProbeEmitter<'a, F> {
    pub(crate) fn finish_wall(&self, t0: u64) {
        self.finish_wall_ns(monotonic_ns(self.table.host.as_deref()).saturating_sub(t0));
    }

    pub(crate) fn finish_wall_ns(&self, total_ns: u64) {
        self.table
            .metrics
            .add_wall_ns(total_ns.saturating_sub(self.downstream_ns));
    }

    #[cfg(feature = "test-utils")]
    pub fn new(
        table: &'a HashJoinTable,
        probe: &'a RowVector,
        spec: &'a ProbeSpec<'_>,
        emit_batch: F,
    ) -> Self {
        Self::with_output(
            table,
            probe,
            spec,
            ProbeOutput {
                emit: emit_batch,
                stop: &|| false,
            },
        )
    }

    fn with_output(
        table: &'a HashJoinTable,
        probe: &'a RowVector,
        spec: &'a ProbeSpec<'_>,
        output: ProbeOutput<'a, F>,
    ) -> Self {
        Self {
            table,
            probe,
            projection: ReplayProjection {
                probe_is_identity: false,
                output_schema: spec.output_schema,
                left_only: matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti),
                output_projection: spec.output_projection,
                right_col_map: table.right_col_map.as_deref(),
            },
            chunk_limit: spec.batch_size.max(1),
            output,
            stopped: false,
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
        let masked = self.projection.left_only
            && !probe_is_identity
            && self.probe.num_rows <= self.chunk_limit;
        self.projection.probe_is_identity = probe_is_identity || masked;
        let mut batch = self
            .projection
            .gather(self.table, self.probe, p_idxs, b_idxs)?;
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
        let d0 = monotonic_ns(self.table.host.as_deref());
        let res = (self.output.emit)(batch);
        self.downstream_ns = self
            .downstream_ns
            .saturating_add(monotonic_ns(self.table.host.as_deref()).saturating_sub(d0));
        res?;
        // Sample downstream demand only after it has consumed a complete chunk.
        self.stopped = (self.output.stop)();
        Ok(())
    }

    #[inline]
    pub(crate) fn push_pair(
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
        for row in batch.active_indices() {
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
                !SEMI && result.is_ok() && !self.stopped
            });
            result?;
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, probe, build)?;
            }
            if self.stopped {
                return Ok(false);
            }
            identity &= !self.flushed_any && probe.len() == start + 1;
        }
        Ok(identity)
    }
}

impl HashJoinTable {
    // Detach the thread-local scope before invoking any downstream callback.
    pub(crate) fn eval_probe_keys(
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
            let retained = crate::operators::hash_join::build::retained_key_bytes(batch, &values)?;
            charge.absorb_eval_scope(scope, retained)?;
        }
        Ok((values, charge))
    }

    pub(crate) fn flatten_probe_keys(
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
        self.claim_first_build_visit(build_row);
    }

    /// Publish exactly one copy of a right-semi match across drivers.
    #[inline]
    pub(crate) fn claim_first_build_visit(&self, build_row: usize) -> bool {
        let flag = &self.matched_build[build_row];
        if flag.load(Ordering::Relaxed) || flag.swap(true, Ordering::AcqRel) {
            return false;
        }
        if let Some(rem) = &self.unmatched_build {
            let prev = rem.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev > 0, "RightSemi unmatched_build underflow");
        }
        true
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
        let _phase = self
            .metrics
            .phase(crate::metrics::phase::Phase::Probe, self.host.as_ref());
        let t0 = monotonic_ns(self.host.as_deref());
        let active_in = probe_batch.active_rows();
        self.metrics.add_rows_in(active_in as u64);
        self.metrics.add_batches_in(1);

        if probe_batch.num_rows == 0 || active_in == 0 || stop() {
            self.metrics
                .add_wall_ns(monotonic_ns(self.host.as_deref()).saturating_sub(t0));
            return Ok(());
        }

        let mut emit_batch = emit_batch;
        let output = ProbeOutput {
            emit: |batch| {
                let _pause = goose_ir::task_path::OperatorTimer::suspend();
                emit_batch(batch)
            },
            stop: &stop,
        };
        if let Some(range) = &self.range {
            let cap = spec.batch_size.max(1);
            let mut charge = MemoryReservation::new(self.probe_pool.clone(), "RangeJoin probe");
            charge.try_grow(cap.saturating_mul(size_of::<[u32; 2]>()))?;
            let mut p = Vec::with_capacity(cap);
            let mut b = Vec::with_capacity(cap);
            let rows = range.matches(probe_batch, &self.build_batch, &stop);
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
                    output,
                );
            }
            let mut emitter = ProbeEmitter::with_output(self, probe_batch, spec, output);
            emitter.probe_matches(&rows, &mut p, &mut b)?;
            emitter.flush(&mut p, &mut b, false)?;
            emitter.finish_wall(t0);
            return Ok(());
        }

        // Grace replay shares the bucket cursor with ExpandMultiJoin.
        // The range index above and spilled partitions are the only
        // batch-oriented consumers of the row-pair adapter.
        let keys;
        let mut charge;
        let flat;
        let source = if spec.probe_keys.is_empty() {
            ReplayRows::Cartesian(self.build_batch.num_rows)
        } else if let Some(index) = &self.index {
            (keys, charge) = self.eval_probe_keys(spec.probe_keys, probe_batch)?;
            let dictionary = match keys.as_slice() {
                [Vector::Dictionary(d)]
                    if d.values.len() < active_in
                        && (!index.is_null_safe_key(0) || d.nulls.is_none())
                        && self.fast_paths.select(FastPath::JoinDictionaryProbe) =>
                {
                    Some(d)
                }
                _ => None,
            };
            flat = if let Some(dict) = dictionary {
                vec![(*dict.values).clone()]
            } else {
                Self::flatten_probe_keys(&keys, &mut charge)?
            };
            let probe = index.probe(
                &flat,
                dictionary.map_or(probe_batch.num_rows, |d| d.values.len()),
                (&mut scratch.probe_hashes, &mut scratch.packed_wide),
            );
            ReplayRows::Lookup(BoundProbe::new(
                probe,
                dictionary,
                self.composite_bloom.as_ref(),
            ))
        } else {
            ReplayRows::Cartesian(0)
        };
        let p = &mut scratch.out_probe_indices;
        let b = &mut scratch.out_build_indices;
        if spec.residual_filter.is_some() {
            return self.probe_candidates(probe_batch, &source, spec, (p, b), t0, output);
        }
        p.clear();
        b.clear();
        let reserve = active_in.min(spec.batch_size.max(1));
        p.reserve(reserve);
        b.reserve(reserve);
        let mut emitter = ProbeEmitter::with_output(self, probe_batch, spec, output);
        let identity = emitter.probe_matches(&source, p, b)?;
        emitter.flush(p, b, identity && p.len() == probe_batch.num_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    fn probe_candidates(
        &self,
        probe_batch: &RowVector,
        probe: &impl MatchRows,
        spec: &ProbeSpec<'_>,
        (out_p, out_b): (&mut Vec<u32>, &mut Vec<u32>),
        t0: u64,
        output: ProbeOutput<'_, impl FnMut(RowVector) -> exn::Result<(), ExecError>>,
    ) -> exn::Result<(), ExecError> {
        let flt = spec.residual_filter.expect("candidate filter");
        let probe_rows = probe_batch.num_rows;
        let chunk_limit = spec.batch_size.max(1);
        let (candidate_schema, inputs) =
            residual_inputs(flt, &probe_batch.schema, &self.build_batch.schema);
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

        let mut emitter = ProbeEmitter::with_output(self, probe_batch, spec, output);
        let candidates = ReplayProjection {
            probe_is_identity: false,
            output_schema: &candidate_schema,
            left_only: false,
            output_projection: Some(&inputs),
            right_col_map: None,
        };

        let mut eval_candidates = |cp: &mut Vec<u32>,
                                   cb: &mut Vec<u32>,
                                   matched: &mut [bool],
                                   out_p: &mut Vec<u32>,
                                   out_b: &mut Vec<u32>|
         -> exn::Result<bool, ExecError> {
            if cp.is_empty() {
                return Ok(false);
            }
            let cand_batch = candidates.gather(self, probe_batch, cp, cb)?;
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
                    if emitter.stopped {
                        return Ok(true);
                    }
                }
            }
            cp.clear();
            cb.clear();
            Ok(false)
        };

        // A build row marked by an earlier probe row needs no further residual evaluation.
        let marks_build = self.join_type == JoinType::RightSemi;
        let mut stopped = Ok(false);
        for p_row in 0..probe_rows {
            if probe_batch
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
                if cand_p.len() >= chunk_limit {
                    stopped =
                        eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b);
                    return matches!(stopped, Ok(false));
                }
                true
            });
            if !matches!(stopped, Ok(false)) {
                emitter.finish_wall(t0);
                return stopped.map(|_| ());
            }
        }
        if eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b)? {
            emitter.finish_wall(t0);
            return Ok(());
        }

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
                        if emitter.stopped {
                            break;
                        }
                    }
                }
            }
        }

        emitter.flush(out_p, out_b, false)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    /// Marks `keep[row] = true` for every active row (still `false` in `keep`) whose
    /// `flat_keys` match at least one row in this join table's index.
    #[cfg(feature = "test-utils")]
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
