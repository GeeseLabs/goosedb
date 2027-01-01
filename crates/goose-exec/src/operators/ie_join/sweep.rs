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

//! Fenwick-tree sweep and secondary-index range execution for IEJoin.

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::ie_join::plan::IeJoinPlan;
use crate::operators::ie_join::plan::IePredicate;
use crate::operators::ie_join::plan::InequalityOp;
use crate::operators::join_emit::JoinEmitSpec;
use crate::operators::join_emit::JoinPairEmitter;
use crate::operators::ordering::cmp_flat_nonnull;
use crate::operators::sort::radix;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// 3-level 64-ary hierarchical bitset supporting `O(1)` bit activation and `O(log_64 M + hits)`
/// range iteration over active positions in `[lo, hi)`.
struct BitTree {
    len: usize,
    l0: Vec<u64>,
    l1: Vec<u64>,
    l2: Vec<u64>,
}

impl BitTree {
    fn try_new(len: usize, reservation: &mut MemoryReservation) -> exn::Result<Self, ExecError> {
        let n0 = len.div_ceil(64).max(1);
        let n1 = n0.div_ceil(64).max(1);
        let n2 = n1.div_ceil(64).max(1);
        reservation.try_grow((n0 + n1 + n2) * size_of::<u64>())?;
        Ok(Self {
            len,
            l0: vec![0u64; n0],
            l1: vec![0u64; n1],
            l2: vec![0u64; n2],
        })
    }

    #[inline]
    fn set(&mut self, pos: usize) {
        debug_assert!(pos < self.len);
        let w0 = pos >> 6;
        let b0 = pos & 63;
        let prev = self.l0[w0];
        self.l0[w0] = prev | (1u64 << b0);
        if prev == 0 {
            let w1 = w0 >> 6;
            let b1 = w0 & 63;
            let prev1 = self.l1[w1];
            self.l1[w1] = prev1 | (1u64 << b1);
            if prev1 == 0 {
                let w2 = w1 >> 6;
                let b2 = w1 & 63;
                self.l2[w2] |= 1u64 << b2;
            }
        }
    }

    /// Visits every set bit in `[lo, hi)` in ascending order. Stops early if `visit` returns
    /// `false`.
    #[inline]
    fn for_each_in_range(&self, lo: usize, hi: usize, mut visit: impl FnMut(usize) -> bool) {
        let hi = hi.min(self.len);
        if lo >= hi {
            return;
        }
        let first_w0 = lo >> 6;
        let last_w0 = (hi - 1) >> 6;
        let first_mask = !0u64 << (lo & 63);
        let last_mask = !0u64 >> (63 - ((hi - 1) & 63));

        if first_w0 == last_w0 {
            let mut word = self.l0[first_w0] & first_mask & last_mask;
            let base = first_w0 << 6;
            while word != 0 {
                let tz = word.trailing_zeros() as usize;
                if !visit(base + tz) {
                    return;
                }
                word &= word - 1;
            }
            return;
        }

        let first_w2 = first_w0 >> 12;
        let last_w2 = last_w0 >> 12;
        for w2 in first_w2..=last_w2 {
            let mut m2 = self.l2[w2];
            if m2 == 0 {
                continue;
            }
            let min_w1 = (w2 << 6).max(first_w0 >> 6);
            let max_w1 = ((w2 << 6) + 63).min(last_w0 >> 6);
            let lo_b2 = min_w1 & 63;
            let hi_b2 = max_w1 & 63;
            m2 &= (!0u64 << lo_b2) & (!0u64 >> (63 - hi_b2));
            while m2 != 0 {
                let tz2 = m2.trailing_zeros() as usize;
                m2 &= m2 - 1;
                let w1 = (w2 << 6) + tz2;
                let mut m1 = self.l1[w1];
                if m1 == 0 {
                    continue;
                }
                let min_w0 = (w1 << 6).max(first_w0);
                let max_w0 = ((w1 << 6) + 63).min(last_w0);
                let lo_b1 = min_w0 & 63;
                let hi_b1 = max_w0 & 63;
                m1 &= (!0u64 << lo_b1) & (!0u64 >> (63 - hi_b1));
                while m1 != 0 {
                    let tz1 = m1.trailing_zeros() as usize;
                    m1 &= m1 - 1;
                    let w0 = (w1 << 6) + tz1;
                    let mut word = self.l0[w0];
                    if w0 == first_w0 {
                        word &= first_mask;
                    }
                    if w0 == last_w0 {
                        word &= last_mask;
                    }
                    let base = w0 << 6;
                    while word != 0 {
                        let tz0 = word.trailing_zeros() as usize;
                        if !visit(base + tz0) {
                            return;
                        }
                        word &= word - 1;
                    }
                }
            }
        }
    }
}

// =============================================================================
// Zero-Allocation Typed Cell Comparison
// =============================================================================

#[inline]
fn is_null_at(v: &FlatVector, r: usize) -> bool {
    v.nulls().is_some_and(|bm| !bm.is_set(r))
}

#[inline]
fn cmp_key_tuple_nonnull(a: &[FlatVector], ra: usize, b: &[FlatVector], rb: usize) -> Ordering {
    for (va, vb) in a.iter().zip(b.iter()) {
        let ord = cmp_flat_nonnull(va, ra, vb, rb);
        if !ord.is_eq() {
            return ord;
        }
    }
    Ordering::Equal
}

#[inline]
fn any_null_in_tuple(vecs: &[FlatVector], row: usize) -> bool {
    vecs.iter().any(|v| is_null_at(v, row))
}

// =============================================================================
// Execution Engine
// =============================================================================

pub(crate) struct IeJoinExecSpec {
    pub(crate) plan: IeJoinPlan,
    pub(crate) sorted_left: BatchStream,
    pub(crate) sorted_right: BatchStream,
    pub(crate) left_schema: Arc<Schema>,
    pub(crate) right_schema: Arc<Schema>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub(crate) join_type: JoinType,
    pub(crate) batch_size: usize,
    pub(crate) drivers: usize,
    pub(crate) pool: Option<Arc<MemoryPool>>,
    pub(crate) spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    pub(crate) metrics: Arc<crate::metrics::OperatorMetrics>,
}

fn charge_prepared_side(
    batch: &RowVector,
    equi_keys: &[FlatVector],
    ineq_keys: &[FlatVector],
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<(usize, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(pool.clone(), label);
    let mut slabs = crate::memory_pool::SharedSlabs::default();
    batch.visit_allocations(|id, size| {
        slabs.insert((id, size), size);
    });
    let mut key_bytes = 0usize;
    for k in equi_keys.iter().chain(ineq_keys.iter()) {
        k.visit_allocations(&mut |id, size| {
            if slabs.insert((id, size), size).is_none() {
                key_bytes = key_bytes.saturating_add(size);
            }
        });
    }
    let bytes = batch
        .decoded_bytes()
        .max(batch.num_rows.saturating_mul(8))
        .saturating_add(key_bytes);
    if pool.is_some() {
        let private = batch.num_rows.saturating_mul(8).min(bytes);
        charge.charge_batch(private, slabs, donor)?;
    }
    Ok((bytes, charge))
}

struct PreparedSide {
    batch: RowVector,
    equi_keys: Vec<FlatVector>,
    ineq_keys: Vec<FlatVector>,
    bytes: usize,
    _charge: MemoryReservation,
}

impl PreparedSide {
    fn into_batch(self) -> RowVector {
        self.batch
    }

    fn from_batch(
        batch: RowVector,
        equi_exprs: &[Expr],
        ineq_exprs: &[&Expr],
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Self, ExecError> {
        // Reserve the incoming batch's deduplicated slabs before compacting or evaluating keys.
        let mut pre_charge = crate::spill_buffer::charge_batch(&batch, pool.clone(), label, None)?;
        let dense = if batch.selection.is_some()
            || batch.approx_memory_bytes() > batch.decoded_bytes().saturating_mul(2)
        {
            let compacted = batch.into_compact();
            drop(pre_charge);
            pre_charge = crate::spill_buffer::charge_batch(&compacted, pool.clone(), label, None)?;
            compacted
        } else {
            batch
        };
        let mut equi_keys = Vec::with_capacity(equi_exprs.len());
        for e in equi_exprs {
            equi_keys.push(ExprCompiler::eval_expr(e, &dense)?.to_flat());
        }
        let mut ineq_keys = Vec::with_capacity(ineq_exprs.len());
        for e in ineq_exprs {
            ineq_keys.push(ExprCompiler::eval_expr(e, &dense)?.to_flat());
        }
        let (bytes, charge) = charge_prepared_side(
            &dense,
            &equi_keys,
            &ineq_keys,
            pool,
            label,
            Some(&mut pre_charge),
        )?;
        drop(pre_charge);
        Ok(Self {
            batch: dense,
            equi_keys,
            ineq_keys,
            bytes,
            _charge: charge,
        })
    }

    fn slice(
        &self,
        start: usize,
        len: usize,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Self, ExecError> {
        let batch = self.batch.slice(start, len);
        let equi_keys: Vec<FlatVector> =
            self.equi_keys.iter().map(|v| v.slice(start, len)).collect();
        let ineq_keys: Vec<FlatVector> =
            self.ineq_keys.iter().map(|v| v.slice(start, len)).collect();
        // `SharedSlabs` deduplicates parent slabs against `self._charge`, so zero-copy slicing
        // costs ~0 extra reservation even when `self.batch` exceeds `pool_limit / 2`.
        let (bytes, charge) =
            charge_prepared_side(&batch, &equi_keys, &ineq_keys, pool, label, None)?;
        Ok(Self {
            batch,
            equi_keys,
            ineq_keys,
            bytes,
            _charge: charge,
        })
    }
}

/// Detached single-row equi-key anchor that identifies a logical equi-group across batch
/// boundaries without pinning any parent batch slabs or peeking the next batch ahead of time.
enum EquiGroupAnchor {
    Global,
    Null,
    Keys(Vec<FlatVector>),
}

impl EquiGroupAnchor {
    fn from_side(side: &PreparedSide, row: usize) -> exn::Result<Self, ExecError> {
        if side.equi_keys.is_empty() {
            return Ok(Self::Global);
        }
        if any_null_in_tuple(&side.equi_keys, row) {
            return Ok(Self::Null);
        }
        let mut keys = Vec::with_capacity(side.equi_keys.len());
        for k in &side.equi_keys {
            let one = Vector::from_scalars(&k.data_type(), &[k.get_scalar(row)])
                .map_err(ExecError::from_vector)?
                .to_flat();
            keys.push(one);
        }
        Ok(Self::Keys(keys))
    }

    fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    fn matches(&self, side: &PreparedSide, row: usize) -> bool {
        match self {
            Self::Global => true,
            Self::Null => any_null_in_tuple(&side.equi_keys, row),
            Self::Keys(anchor) => {
                !any_null_in_tuple(&side.equi_keys, row)
                    && cmp_key_tuple_nonnull(anchor, 0, &side.equi_keys, row).is_eq()
            }
        }
    }
}

/// Cursor over a sorted `BatchStream` exposing contiguous equi-key groups (or bounded pieces).
struct SortedSideCursor {
    stream: BatchStream,
    equi_exprs: Vec<Expr>,
    ineq_exprs: Vec<Expr>,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    current: Option<PreparedSide>,
    offset: usize,
    exhausted: bool,
}

impl SortedSideCursor {
    fn new(
        stream: BatchStream,
        equi_exprs: Vec<Expr>,
        ineq_exprs: Vec<Expr>,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> Self {
        Self {
            stream,
            equi_exprs,
            ineq_exprs,
            pool,
            label,
            current: None,
            offset: 0,
            exhausted: false,
        }
    }

    fn ensure_current(
        &mut self,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<bool, ExecError> {
        loop {
            if let Some(cur) = &self.current
                && self.offset < cur.batch.num_rows
            {
                return Ok(true);
            }
            self.current = None;
            if self.exhausted {
                return Ok(false);
            }
            check()?;
            match self.stream.next_batch()? {
                Some(b) if b.active_rows() > 0 => {
                    let ineq_refs: Vec<&Expr> = self.ineq_exprs.iter().collect();
                    let prep = PreparedSide::from_batch(
                        b,
                        &self.equi_exprs,
                        &ineq_refs,
                        self.pool.clone(),
                        self.label,
                    )?;
                    if prep.batch.num_rows > 0 {
                        self.current = Some(prep);
                        self.offset = 0;
                        return Ok(true);
                    }
                }
                Some(_) => continue,
                None => {
                    self.exhausted = true;
                    self.current = None;
                    return Ok(false);
                }
            }
        }
    }

    /// Takes one bounded slice from `self.current` belonging to `anchor` without peeking or
    /// concatenating subsequent batches.
    fn take_piece_from_current(
        &mut self,
        anchor: &EquiGroupAnchor,
        budget_bytes: usize,
    ) -> exn::Result<(PreparedSide, bool), ExecError> {
        let cur = self.current.as_ref().unwrap();
        let n = cur.batch.num_rows;
        let start = self.offset;
        let mut end = start;
        if matches!(anchor, EquiGroupAnchor::Global) {
            end = n;
        } else {
            while end < n && anchor.matches(cur, end) {
                end += 1;
            }
        }
        let slice_len = end - start;
        let est_row_bytes = (cur.bytes / n.max(1)).max(16);
        let max_rows_fit = (budget_bytes / est_row_bytes).max(1);
        let take_len = slice_len.min(max_rows_fit);
        let piece = if start == 0 && take_len == n {
            // Zero-copy ownership transfer of the whole current batch (0 extra reservation).
            self.offset = n;
            self.current.take().unwrap()
        } else {
            let sliced = cur.slice(start, take_len, self.pool.clone(), self.label)?;
            self.offset = start + take_len;
            if self.offset >= n {
                self.current = None;
            }
            sliced
        };
        let more_in_group = take_len < slice_len || (end == n && !self.exhausted);
        Ok((piece, more_in_group))
    }

    /// Reads the first bounded slice of the next equi-group (or global group when
    /// `equi_exprs.is_empty()`), returning `(piece, anchor, may_have_more_in_group)`.
    fn next_group_piece(
        &mut self,
        budget_bytes: usize,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<(PreparedSide, EquiGroupAnchor, bool)>, ExecError> {
        if !self.ensure_current(check)? {
            return Ok(None);
        }
        let anchor = EquiGroupAnchor::from_side(self.current.as_ref().unwrap(), self.offset)?;
        let (piece, more) = self.take_piece_from_current(&anchor, budget_bytes)?;
        Ok(Some((piece, anchor, more)))
    }

    /// Reads the next bounded slice belonging to `anchor`, returning `Ok(None)` without advancing
    /// past the next group if the following batch begins a different equi-key.
    fn next_continuation_piece(
        &mut self,
        anchor: &EquiGroupAnchor,
        budget_bytes: usize,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<(PreparedSide, bool)>, ExecError> {
        if !self.ensure_current(check)? {
            return Ok(None);
        }
        if !anchor.matches(self.current.as_ref().unwrap(), self.offset) {
            return Ok(None);
        }
        Ok(Some(self.take_piece_from_current(anchor, budget_bytes)?))
    }
}

/// Right rows in secondary-key order, reverse positions, and active positions for one sweep.
pub struct SecondaryIndex {
    order: Vec<u32>,
    positions: Vec<u32>,
    active: BitTree,
    _reservation: MemoryReservation,
}

pub fn build_r2_index(
    r2: &FlatVector,
    drivers: usize,
    pool: Option<Arc<MemoryPool>>,
) -> exn::Result<SecondaryIndex, ExecError> {
    let mut reservation = MemoryReservation::new(pool, "IEJoinWorkspace");
    let m = r2.len();
    reservation.try_grow(m.saturating_mul(2 * size_of::<u32>()))?;
    let mut valid_rows = Vec::with_capacity(m);
    for r in 0..m {
        if !is_null_at(r2, r) {
            valid_rows.push(r as u32);
        }
    }
    let mv = valid_rows.len();
    let order = if mv <= 1 {
        valid_rows
    } else if mv == m {
        let spec = [SortExpr::new(goose_ir::col("__r2"), true, false)];
        let tie = |a: u32, b: u32| cmp_flat_nonnull(r2, a as usize, r2, b as usize);
        match radix::try_radix_sort_single_batch(
            std::slice::from_ref(r2),
            &spec,
            m,
            radix::RadixSortRange {
                start: 0,
                end: m,
                drivers,
            },
            &mut reservation,
            &tie,
        ) {
            Some(sorted) => {
                drop(valid_rows);
                sorted
            }
            None => {
                crate::operators::ordering::sort_row_indices(&mut valid_rows, drivers, |a, b| {
                    cmp_flat_nonnull(r2, *a as usize, r2, *b as usize).then_with(|| a.cmp(b))
                });
                valid_rows
            }
        }
    } else {
        crate::operators::ordering::sort_row_indices(&mut valid_rows, drivers, |a, b| {
            cmp_flat_nonnull(r2, *a as usize, r2, *b as usize).then_with(|| a.cmp(b))
        });
        valid_rows
    };

    let mut r2_pos = vec![u32::MAX; m];
    for (pos, &r) in order.iter().enumerate() {
        r2_pos[r as usize] = pos as u32;
    }
    let active = BitTree::try_new(order.len(), &mut reservation)?;
    Ok(SecondaryIndex {
        order,
        positions: r2_pos,
        active,
        _reservation: reservation,
    })
}

/// Computes the half-open index range `[lo, hi)` in `r2_order` (sorted ASC, non-null) satisfying
/// `L2[l_row] <op2> R2[r2_order[pos]]`.
#[inline]
fn r2_matching_range(
    l2: &FlatVector,
    l_row: usize,
    r2: &FlatVector,
    r2_order: &[u32],
    op2: InequalityOp,
) -> (usize, usize) {
    let mv = r2_order.len();
    match op2 {
        // L2 < R2  <=>  R2 > L2  (suffix strictly greater than L2)
        InequalityOp::Lt => {
            let lo =
                r2_order.partition_point(|&r| cmp_flat_nonnull(r2, r as usize, l2, l_row).is_le());
            (lo, mv)
        }
        // L2 <= R2  <=>  R2 >= L2  (suffix >= L2)
        InequalityOp::LtEq => {
            let lo =
                r2_order.partition_point(|&r| cmp_flat_nonnull(r2, r as usize, l2, l_row).is_lt());
            (lo, mv)
        }
        // L2 > R2  <=>  R2 < L2  (prefix strictly less than L2)
        InequalityOp::Gt => {
            let hi =
                r2_order.partition_point(|&r| cmp_flat_nonnull(r2, r as usize, l2, l_row).is_lt());
            (0, hi)
        }
        // L2 >= R2  <=>  R2 <= L2  (prefix <= L2)
        InequalityOp::GtEq => {
            let hi =
                r2_order.partition_point(|&r| cmp_flat_nonnull(r2, r as usize, l2, l_row).is_le());
            (0, hi)
        }
    }
}

struct IeSweepCtx<'a> {
    ineqs: &'a [IePredicate],
    drivers: usize,
    pool: &'a Option<Arc<MemoryPool>>,
    check: &'a dyn Fn() -> exn::Result<(), ExecError>,
}

/// Evaluates `left` against one `right` piece (both sorted on `ineq[0]` in `dir1` order),
/// emitting matching pairs (for `Inner`/`Left`) and updating `matched` (for `Left`/`Semi`/`Anti`).
fn sweep_piece(
    left: &PreparedSide,
    right: &PreparedSide,
    ctx: &IeSweepCtx<'_>,
    emitter: &mut JoinPairEmitter<'_>,
    mut matched: Option<&mut MutableBitmap>,
) -> exn::Result<(), ExecError> {
    let n = left.batch.num_rows;
    let m = right.batch.num_rows;
    if n == 0 || m == 0 {
        return Ok(());
    }
    let ineqs = ctx.ineqs;
    let op1 = ineqs[0].op;
    let l1 = &left.ineq_keys[0];
    let r1 = &right.ineq_keys[0];
    let has_second = ineqs.len() >= 2;
    let short_circuit_single_hit =
        matches!(emitter.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && !emitter.has_residual()
            && ineqs.len() <= 2;

    let mut l_buf: Vec<u32> = Vec::with_capacity(emitter.batch_size);
    let mut r_buf: Vec<u32> = Vec::with_capacity(emitter.batch_size);

    if has_second {
        let op2 = ineqs[1].op;
        let l2 = &left.ineq_keys[1];
        let r2 = &right.ineq_keys[1];
        let SecondaryIndex {
            order: r2_order,
            positions: r2_pos,
            mut active,
            _reservation,
        } = build_r2_index(r2, ctx.drivers, ctx.pool.clone())?;

        let mut r_ptr = 0usize;
        let mut r_valid_end = m;
        while r_valid_end > 0 && is_null_at(r1, r_valid_end - 1) {
            r_valid_end -= 1;
        }

        for l_row in 0..n {
            if (l_row & 1023) == 0 {
                (ctx.check)()?;
            }
            if is_null_at(l1, l_row) {
                // `NULLS LAST`: all remaining left rows also have NULL `L1`.
                break;
            }
            // Advance `r_ptr` while `L1[l_row] op1 R1[r_ptr]` holds.
            while r_ptr < r_valid_end {
                let ord = cmp_flat_nonnull(l1, l_row, r1, r_ptr);
                if op1.matches(ord) {
                    let pos = r2_pos[r_ptr];
                    if pos != u32::MAX {
                        active.set(pos as usize);
                    }
                    r_ptr += 1;
                } else {
                    break;
                }
            }
            if r_ptr == 0 || is_null_at(l2, l_row) {
                continue;
            }
            if short_circuit_single_hit && matched.as_ref().is_some_and(|bm| bm.is_set(l_row)) {
                continue;
            }
            let (lo, hi) = r2_matching_range(l2, l_row, r2, &r2_order, op2);
            if lo >= hi {
                continue;
            }
            if short_circuit_single_hit {
                let mut found = false;
                active.for_each_in_range(lo, hi, |_| {
                    found = true;
                    false
                });
                if found && let Some(bm) = matched.as_mut() {
                    bm.set(l_row);
                }
            } else {
                active.for_each_in_range(lo, hi, |pos| {
                    let r_row = r2_order[pos] as usize;
                    // Check any extra inequalities `ineqs[2..]` inline before buffering.
                    for (k, extra) in ineqs.iter().enumerate().skip(2) {
                        let lk = &left.ineq_keys[k];
                        let rk = &right.ineq_keys[k];
                        if is_null_at(lk, l_row) || is_null_at(rk, r_row) {
                            return true;
                        }
                        if !extra.op.matches(cmp_flat_nonnull(lk, l_row, rk, r_row)) {
                            return true;
                        }
                    }
                    l_buf.push(l_row as u32);
                    r_buf.push(r_row as u32);
                    true
                });
                if l_buf.len() >= emitter.batch_size {
                    emitter.flush_pairs(
                        &left.batch,
                        &right.batch,
                        &mut l_buf,
                        &mut r_buf,
                        matched.as_deref_mut(),
                        None,
                    )?;
                }
            }
        }
        emitter.flush_pairs(
            &left.batch,
            &right.batch,
            &mut l_buf,
            &mut r_buf,
            matched,
            None,
        )?;
    } else {
        // Single-inequality range join (`on.is_empty()`, `ineqs.len() == 1`).
        let mut r_ptr = 0usize;
        let mut r_valid_end = m;
        while r_valid_end > 0 && is_null_at(r1, r_valid_end - 1) {
            r_valid_end -= 1;
        }
        for l_row in 0..n {
            if (l_row & 1023) == 0 {
                (ctx.check)()?;
            }
            if is_null_at(l1, l_row) {
                break;
            }
            while r_ptr < r_valid_end && op1.matches(cmp_flat_nonnull(l1, l_row, r1, r_ptr)) {
                r_ptr += 1;
            }
            if r_ptr == 0 {
                continue;
            }
            if short_circuit_single_hit {
                if let Some(bm) = matched.as_mut() {
                    bm.set(l_row);
                }
                continue;
            }
            for r_row in 0..r_ptr {
                l_buf.push(l_row as u32);
                r_buf.push(r_row as u32);
                if l_buf.len() >= emitter.batch_size {
                    emitter.flush_pairs(
                        &left.batch,
                        &right.batch,
                        &mut l_buf,
                        &mut r_buf,
                        matched.as_deref_mut(),
                        None,
                    )?;
                }
            }
        }
        emitter.flush_pairs(
            &left.batch,
            &right.batch,
            &mut l_buf,
            &mut r_buf,
            matched,
            None,
        )?;
    }

    Ok(())
}

/// Executes an `IEJoin` / `PiecewiseMergeJoin` over externally sorted inputs under `MemoryPool`.
pub(crate) fn execute_ie_join(
    spec: IeJoinExecSpec,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<BatchStream, ExecError> {
    let mut out = SpillableBatchBuffer::new(
        spec.pool.clone(),
        spec.spill.clone(),
        Arc::clone(&spec.metrics),
        "IEJoinOutput",
    )
    .split_budget(4);
    let piece_budget = spec
        .pool
        .as_ref()
        .filter(|p| p.is_bounded())
        .map_or(usize::MAX / 4, |p| {
            (p.limit_bytes() / 6)
                .min(p.available_bytes() / 3)
                .max(8 << 10)
        });

    let left_ineq_exprs: Vec<Expr> = spec
        .plan
        .inequalities
        .iter()
        .map(|p| p.left_expr.clone())
        .collect();
    let right_ineq_exprs: Vec<Expr> = spec
        .plan
        .inequalities
        .iter()
        .map(|p| p.right_expr.clone())
        .collect();
    let mut l_cur = SortedSideCursor::new(
        spec.sorted_left,
        spec.plan.equi_left.clone(),
        left_ineq_exprs,
        spec.pool.clone(),
        "IEJoinLeft",
    );
    let mut r_cur = SortedSideCursor::new(
        spec.sorted_right,
        spec.plan.equi_right.clone(),
        right_ineq_exprs,
        spec.pool.clone(),
        "IEJoinRight",
    );
    let has_equi = !spec.plan.equi_left.is_empty();
    let need_matched_bitmap = matches!(
        spec.join_type,
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
    );
    let mut emitter = JoinPairEmitter::new(
        JoinEmitSpec {
            join_type: spec.join_type,
            left_schema: &spec.left_schema,
            right_schema: &spec.right_schema,
            output_schema: &spec.output_schema,
            output_projection: spec.output_projection.as_ref(),
            residual: spec.plan.residual.as_ref(),
            batch_size: spec.batch_size,
        },
        &mut out,
    )?;
    let sweep_ctx = IeSweepCtx {
        ineqs: &spec.plan.inequalities,
        drivers: spec.drivers,
        pool: &spec.pool,
        check,
    };

    // Collect the first group piece from each side and merge equi-groups in sorted order.
    let mut l_state = l_cur.next_group_piece(piece_budget, check)?;
    let mut r_state = r_cur.next_group_piece(piece_budget, check)?;

    loop {
        check()?;
        let Some((l_first, l_anchor, l_more)) = l_state.take() else {
            break;
        };

        // Left rows with NULL equi-keys never match any right row.
        if l_anchor.is_null() {
            if matches!(spec.join_type, JoinType::Left | JoinType::LeftAnti) {
                let all: Vec<u32> = (0..l_first.batch.num_rows as u32).collect();
                emitter.emit_left_only_indices(&l_first.batch, &all)?;
            }
            drop(l_first);
            l_state = l_cur.next_group_piece(piece_budget, check)?;
            continue;
        }

        // Advance right cursor past any equi-keys strictly smaller than `l_first`.
        if has_equi {
            loop {
                let action = match &r_state {
                    None => None,
                    Some((r_piece, r_anchor, _)) if r_anchor.is_null() => {
                        if spec.plan.equi_right.len() == 1 || is_null_at(&r_piece.equi_keys[0], 0) {
                            Some(false) // done with right side
                        } else {
                            Some(true) // drain this NULL group and advance
                        }
                    }
                    Some((r_piece, _, _)) => {
                        match cmp_key_tuple_nonnull(&l_first.equi_keys, 0, &r_piece.equi_keys, 0) {
                            Ordering::Greater => Some(true),
                            Ordering::Equal | Ordering::Less => None,
                        }
                    }
                };
                match action {
                    None => break,
                    Some(false) => {
                        r_state = None;
                        break;
                    }
                    Some(true) => {
                        let (r_piece, r_anchor, mut more) = r_state.take().unwrap();
                        drop(r_piece);
                        while more {
                            match r_cur.next_continuation_piece(&r_anchor, piece_budget, check)? {
                                Some((rp, m)) => {
                                    drop(rp);
                                    more = m;
                                }
                                None => break,
                            }
                        }
                        r_state = r_cur.next_group_piece(piece_budget, check)?;
                    }
                }
            }
        }

        // Check whether right currently matches `l_first`'s equi-key.
        let right_matches = match &r_state {
            None => false,
            Some((_, r_anchor, _)) if r_anchor.is_null() => false,
            Some((r_piece, _, _)) => {
                !has_equi
                    || cmp_key_tuple_nonnull(&l_first.equi_keys, 0, &r_piece.equi_keys, 0).is_eq()
            }
        };

        if !right_matches {
            if matches!(spec.join_type, JoinType::Left | JoinType::LeftAnti) {
                let all: Vec<u32> = (0..l_first.batch.num_rows as u32).collect();
                emitter.emit_left_only_indices(&l_first.batch, &all)?;
                drop(l_first);
                let mut more = l_more;
                while more {
                    if let Some((lp, m)) =
                        l_cur.next_continuation_piece(&l_anchor, piece_budget, check)?
                    {
                        let rows: Vec<u32> = (0..lp.batch.num_rows as u32).collect();
                        emitter.emit_left_only_indices(&lp.batch, &rows)?;
                        drop(lp);
                        more = m;
                    } else {
                        break;
                    }
                }
            } else {
                drop(l_first);
                let mut more = l_more;
                while more {
                    match l_cur.next_continuation_piece(&l_anchor, piece_budget, check)? {
                        Some((lp, m)) => {
                            drop(lp);
                            more = m;
                        }
                        None => break,
                    }
                }
            }
            l_state = l_cur.next_group_piece(piece_budget, check)?;
            continue;
        }

        // Matching equi-group (or full join when `on.is_empty()`).
        let (r_first, r_anchor, mut more_r) = r_state.take().unwrap();
        if !more_r {
            // Fast streaming path: entire right group fits in one piece, so stream each left
            // piece one by one without buffering the whole left group in memory.
            let mut cur_l = Some((l_first, l_more));
            while let Some((lp, more_l)) = cur_l.take() {
                let mut mb =
                    need_matched_bitmap.then(|| MutableBitmap::new_all_unset(lp.batch.num_rows));
                sweep_piece(&lp, &r_first, &sweep_ctx, &mut emitter, mb.as_mut())?;
                emit_post_group_left(spec.join_type, &lp.batch, mb, &mut emitter)?;
                drop(lp);
                if more_l {
                    cur_l = l_cur.next_continuation_piece(&l_anchor, piece_budget, check)?;
                }
            }
            drop(r_first);
        } else {
            // Multi-piece right group: spill/buffer left group batches so they can replay
            // against each bounded right piece with only a 1-bit-per-row matched bitmap in RAM.
            let mut left_spill = SpillableBatchBuffer::new(
                spec.pool.clone(),
                spec.spill.clone(),
                Arc::clone(&spec.metrics),
                "IEJoinLeftReplay",
            )
            .spill_output(true);
            let compact_for_spill = |b: RowVector| {
                // Compact slices whose backing slabs (e.g. StringView buffers) exceed their
                // active decoded payload, preventing both RAM pinning and bloated disk frames.
                if b.approx_memory_bytes() > b.decoded_bytes().saturating_mul(2) {
                    b.into_compact()
                } else {
                    b
                }
            };
            let mut left_piece_lens = vec![l_first.batch.num_rows];
            // Consume `l_first` by value so `l_first._charge` is released immediately before
            // `left_spill` reserves the compacted batch.
            left_spill.push(compact_for_spill(l_first.into_batch()))?;
            let mut more_l = l_more;
            while more_l {
                if let Some((lp, m)) =
                    l_cur.next_continuation_piece(&l_anchor, piece_budget, check)?
                {
                    left_piece_lens.push(lp.batch.num_rows);
                    left_spill.push(compact_for_spill(lp.into_batch()))?;
                    more_l = m;
                } else {
                    break;
                }
            }
            let left_replay = left_spill.finish()?.into_replayable(
                SpillableBatchBuffer::new(
                    spec.pool.clone(),
                    spec.spill.clone(),
                    Arc::clone(&spec.metrics),
                    "IEJoinLeftReplayMat",
                )
                .spill_output(true),
                check,
            )?;
            let mut matched_per_left: Vec<Option<MutableBitmap>> = left_piece_lens
                .iter()
                .map(|&len| need_matched_bitmap.then(|| MutableBitmap::new_all_unset(len)))
                .collect();
            let left_ineq_refs: Vec<&Expr> = spec
                .plan
                .inequalities
                .iter()
                .map(|p| &p.left_expr)
                .collect();

            let mut current_r = Some(r_first);
            while let Some(r_piece) = current_r.take() {
                let reader = left_replay.reader(Arc::clone(&spec.left_schema));
                let mut bi = 0usize;
                while let Some(batch) = reader.next_batch()? {
                    let lp = PreparedSide::from_batch(
                        batch,
                        &spec.plan.equi_left,
                        &left_ineq_refs,
                        spec.pool.clone(),
                        "IEJoinLeftReplay",
                    )?;
                    sweep_piece(
                        &lp,
                        &r_piece,
                        &sweep_ctx,
                        &mut emitter,
                        matched_per_left[bi].as_mut(),
                    )?;
                    bi += 1;
                }
                drop(r_piece);
                if more_r {
                    match r_cur.next_continuation_piece(&r_anchor, piece_budget, check)? {
                        Some((rp, m)) => {
                            current_r = Some(rp);
                            more_r = m;
                        }
                        None => more_r = false,
                    }
                }
            }
            if need_matched_bitmap {
                let reader = left_replay.reader(Arc::clone(&spec.left_schema));
                let mut bi = 0usize;
                while let Some(batch) = reader.next_batch()? {
                    let mb = matched_per_left[bi].take();
                    emit_post_group_left(spec.join_type, &batch, mb, &mut emitter)?;
                    bi += 1;
                }
            }
            drop(left_replay);
        }

        l_state = l_cur.next_group_piece(piece_budget, check)?;
        r_state = r_cur.next_group_piece(piece_budget, check)?;
    }

    drop(emitter);
    out.finish()
}

fn emit_post_group_left(
    join_type: JoinType,
    batch: &RowVector,
    matched: Option<MutableBitmap>,
    emitter: &mut JoinPairEmitter<'_>,
) -> exn::Result<(), ExecError> {
    let Some(mb) = matched else {
        return Ok(());
    };
    let bm: Bitmap = mb.freeze();
    match join_type {
        JoinType::Left | JoinType::LeftAnti => {
            let unmatched: Vec<u32> = (0..batch.num_rows)
                .filter(|&r| !bm.is_set(r))
                .map(|r| r as u32)
                .collect();
            emitter.emit_left_only_indices(batch, &unmatched)?;
        }
        JoinType::LeftSemi => {
            let matched_rows: Vec<u32> = (0..batch.num_rows)
                .filter(|&r| bm.is_set(r))
                .map(|r| r as u32)
                .collect();
            emitter.emit_left_only_indices(batch, &matched_rows)?;
        }
        _ => {}
    }
    Ok(())
}
