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

//! Inequality and interval-overlap join (`IEJoin` / `PiecewiseMergeJoin`).
//!
//! Replaces `O(N * M)` nested-loop evaluation for non-equi or equi-partitioned range/interval
//! joins (`a.ts BETWEEN b.start AND b.end`, `a.x < b.y AND a.p > b.q`, `a.start <= b.end AND
//! a.end >= b.start`) across `Inner`, `Left`, `LeftSemi`, and `LeftAnti` joins.
//!
//! Both inputs are externally sorted by `(equi_keys ASC NULLS LAST, ineq1 dir1 NULLS LAST)` under
//! the query's `MemoryPool` budget. For two-inequality joins, each right-hand group (or
//! memory-bounded piece when a group exceeds available pool headroom) is indexed in ascending
//! `ineq2` order alongside a 3-level 64-ary hierarchical bitset (`BitTree`). As left rows sweep
//! monotonically forward, newly eligible right rows activate their bit in `O(1)` and matching
//! rows in the active `ineq2` range are visited directly via `trailing_zeros()`, yielding
//! `O((N + M) log(N + M) + K)` time with exact SQL `<` / `<=` / `>` / `>=`, `NULL`, and
//! canonical float (`OrderedF32` / `OrderedF64`) semantics.

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::ordering::sql_cmp_f32;
use crate::operators::ordering::sql_cmp_f64;
use crate::operators::sort::radix;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// Comparison operator for a normalized cross-side inequality `left_expr <op> right_expr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InequalityOp {
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl InequalityOp {
    #[inline]
    pub fn flip(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    /// Sort direction for primary inequality `L1 op1 R1` so that as `L1` advances in sorted
    /// order, the set of eligible right rows `R1` is a monotonically growing prefix `0..r_ptr`.
    /// - `L1 > R1` / `L1 >= R1`: sort ASC (`R1 < L1` / `R1 <= L1` grows as `L1` rises).
    /// - `L1 < R1` / `L1 <= R1`: sort DESC (`R1 > L1` / `R1 >= L1` grows as `L1` falls).
    #[inline]
    pub fn primary_sort_asc(self) -> bool {
        matches!(self, Self::Gt | Self::GtEq)
    }

    /// Returns true if `cmp(left_val, right_val) == ord` satisfies `left_val <self> right_val`.
    #[inline]
    pub fn matches(self, ord: Ordering) -> bool {
        match self {
            Self::Lt => ord.is_lt(),
            Self::LtEq => ord.is_le(),
            Self::Gt => ord.is_gt(),
            Self::GtEq => ord.is_ge(),
        }
    }
}

/// One extracted cross-side inequality predicate `left_expr <op> right_expr`.
#[derive(Debug, Clone)]
pub struct IePredicate {
    pub left_expr: Expr,
    pub right_expr: Expr,
    pub op: InequalityOp,
}

/// Extracted `IEJoin` plan metadata for an eligible `PhysicalPlan::HashJoin`.
#[derive(Debug, Clone)]
pub struct IeJoinPlan {
    pub equi_left: Vec<Expr>,
    pub equi_right: Vec<Expr>,
    pub inequalities: Vec<IePredicate>,
    pub residual: Option<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprSide {
    None,
    Left,
    Right,
    Mixed,
}

fn classify_expr_side(expr: &Expr, left_schema: &Schema, right_schema: &Schema) -> ExprSide {
    if !expr.is_deterministic_scalar() {
        return ExprSide::Mixed;
    }
    let mut has_left = false;
    let mut has_right = false;
    let mut ambiguous = false;
    expr.any_expr(&mut |node| {
        match node {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let in_left = left_schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_some();
                let in_right = right_schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_some();
                match (in_left, in_right) {
                    (true, false) => has_left = true,
                    (false, true) => has_right = true,
                    _ => ambiguous = true,
                }
            }
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::InSubquery { .. }
            | Expr::Exists { .. } => ambiguous = true,
            _ => {}
        }
        ambiguous
    });
    if ambiguous {
        return ExprSide::Mixed;
    }
    match (has_left, has_right) {
        (false, false) => ExprSide::None,
        (true, false) => ExprSide::Left,
        (false, true) => ExprSide::Right,
        (true, true) => ExprSide::Mixed,
    }
}

fn is_supported_ie_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

fn split_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        split_conjuncts(left, out);
        split_conjuncts(right, out);
    } else {
        out.push(expr);
    }
}

fn try_extract_binary_ineq(
    lhs: &Expr,
    op: InequalityOp,
    rhs: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<IePredicate> {
    let l_dt = lhs.get_type();
    let r_dt = rhs.get_type();
    if l_dt != r_dt || !is_supported_ie_type(&l_dt) {
        return None;
    }
    let ls = classify_expr_side(lhs, left_schema, right_schema);
    let rs = classify_expr_side(rhs, left_schema, right_schema);
    match (ls, rs) {
        (ExprSide::Left, ExprSide::Right) => Some(IePredicate {
            left_expr: lhs.clone(),
            right_expr: rhs.clone(),
            op,
        }),
        (ExprSide::Right, ExprSide::Left) => Some(IePredicate {
            left_expr: rhs.clone(),
            right_expr: lhs.clone(),
            op: op.flip(),
        }),
        _ => None,
    }
}

impl IeJoinPlan {
    /// Inspects a join's equi-keys and filter predicate to decide whether `IEJoin` applies.
    ///
    /// Activates for `Inner | Left | LeftSemi | LeftAnti` joins when:
    /// - `on.is_empty()` and at least 1 cross-side inequality is present (eliminating `O(N*M)`
    ///   nested-loop scans), OR
    /// - `!on.is_empty()` and at least 2 cross-side inequalities are present (equi-partitioned
    ///   interval overlap / range joins).
    pub fn try_extract(
        left_schema: &Schema,
        right_schema: &Schema,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        null_equals_null: &[bool],
        filter: Option<&Expr>,
    ) -> Option<Self> {
        if !matches!(
            join_type,
            JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
        ) {
            return None;
        }
        if null_equals_null.iter().any(|&v| v) {
            return None;
        }
        for (l, r) in on {
            let l_dt = l.get_type();
            if l_dt != r.get_type() || !is_supported_ie_type(&l_dt) {
                return None;
            }
            if !l.is_deterministic_scalar() || !r.is_deterministic_scalar() {
                return None;
            }
        }
        let filter = filter?;
        let (inequalities, residuals) = Self::predicates(left_schema, right_schema, filter);
        let eligible = if on.is_empty() {
            !inequalities.is_empty()
        } else {
            inequalities.len() >= 2
        };
        if !eligible {
            return None;
        }
        let (equi_left, equi_right): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        Some(Self {
            equi_left,
            equi_right,
            inequalities,
            residual: goose_ir::combine_conjunction(residuals),
        })
    }

    pub(super) fn predicates(
        left_schema: &Schema,
        right_schema: &Schema,
        filter: &Expr,
    ) -> (Vec<IePredicate>, Vec<Expr>) {
        let mut conjuncts = Vec::new();
        split_conjuncts(filter, &mut conjuncts);

        let mut inequalities = Vec::new();
        let mut residuals = Vec::new();
        for c in conjuncts {
            match c {
                Expr::BinaryExpr {
                    left, op, right, ..
                } => {
                    let ie_op = match op {
                        BinaryOp::Lt => Some(InequalityOp::Lt),
                        BinaryOp::LtEq => Some(InequalityOp::LtEq),
                        BinaryOp::Gt => Some(InequalityOp::Gt),
                        BinaryOp::GtEq => Some(InequalityOp::GtEq),
                        _ => None,
                    };
                    if let Some(ie_op) = ie_op
                        && let Some(pred) =
                            try_extract_binary_ineq(left, ie_op, right, left_schema, right_schema)
                    {
                        inequalities.push(pred);
                        continue;
                    }
                    residuals.push(c.clone());
                }
                Expr::Between {
                    expr,
                    negated: false,
                    low,
                    high,
                } => {
                    let p1 = try_extract_binary_ineq(
                        expr,
                        InequalityOp::GtEq,
                        low,
                        left_schema,
                        right_schema,
                    );
                    let p2 = try_extract_binary_ineq(
                        expr,
                        InequalityOp::LtEq,
                        high,
                        left_schema,
                        right_schema,
                    );
                    match (p1, p2) {
                        (Some(a), Some(b)) => {
                            inequalities.push(a);
                            inequalities.push(b);
                        }
                        (Some(a), None) => {
                            inequalities.push(a);
                            residuals.push(Expr::BinaryExpr {
                                left: expr.clone(),
                                op: BinaryOp::LtEq,
                                right: high.clone(),
                                data_type: DataType::Boolean,
                            });
                        }
                        (None, Some(b)) => {
                            inequalities.push(b);
                            residuals.push(Expr::BinaryExpr {
                                left: expr.clone(),
                                op: BinaryOp::GtEq,
                                right: low.clone(),
                                data_type: DataType::Boolean,
                            });
                        }
                        (None, None) => residuals.push(c.clone()),
                    }
                }
                _ => residuals.push(c.clone()),
            }
        }

        (inequalities, residuals)
    }

    /// Sort order required on the left input: `(equi_left ASC NULLS LAST, ineq[0].left dir1 NULLS
    /// LAST)`.
    pub fn left_sort_order(&self) -> Vec<SortExpr> {
        let mut out: Vec<SortExpr> = self
            .equi_left
            .iter()
            .cloned()
            .map(|e| SortExpr::new(e, true, false))
            .collect();
        out.push(SortExpr::new(
            self.inequalities[0].left_expr.clone(),
            self.inequalities[0].op.primary_sort_asc(),
            false,
        ));
        out
    }

    /// Sort order required on the right input: `(equi_right ASC NULLS LAST, ineq[0].right dir1
    /// NULLS LAST)`.
    pub fn right_sort_order(&self) -> Vec<SortExpr> {
        let mut out: Vec<SortExpr> = self
            .equi_right
            .iter()
            .cloned()
            .map(|e| SortExpr::new(e, true, false))
            .collect();
        out.push(SortExpr::new(
            self.inequalities[0].right_expr.clone(),
            self.inequalities[0].op.primary_sort_asc(),
            false,
        ));
        out
    }
}

// =============================================================================
// 3-Level 64-ary Hierarchical Bitset (`BitTree`)
// =============================================================================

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

/// Compares two non-null cells across identically typed `FlatVector` columns using GooseDB's
/// canonical SQL total order (`OrderedF32` / `OrderedF64` with `-0.0 == +0.0` and `NaN > +inf`).
#[inline]
pub(crate) fn cmp_flat_nonnull(a: &FlatVector, ra: usize, b: &FlatVector, rb: usize) -> Ordering {
    match (a, b) {
        (FlatVector::Boolean { values: va, .. }, FlatVector::Boolean { values: vb, .. }) => {
            va.is_set(ra).cmp(&vb.is_set(rb))
        }
        (FlatVector::Int8 { values: va, .. }, FlatVector::Int8 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::Int16 { values: va, .. }, FlatVector::Int16 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::Int32 { values: va, .. }, FlatVector::Int32 { values: vb, .. })
        | (FlatVector::Date32 { values: va, .. }, FlatVector::Date32 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::Int64 { values: va, .. }, FlatVector::Int64 { values: vb, .. })
        | (
            FlatVector::TimestampMicros { values: va, .. },
            FlatVector::TimestampMicros { values: vb, .. },
        ) => va[ra].cmp(&vb[rb]),
        (FlatVector::UInt8 { values: va, .. }, FlatVector::UInt8 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::UInt16 { values: va, .. }, FlatVector::UInt16 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::UInt32 { values: va, .. }, FlatVector::UInt32 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::UInt64 { values: va, .. }, FlatVector::UInt64 { values: vb, .. }) => {
            va[ra].cmp(&vb[rb])
        }
        (FlatVector::Float32 { values: va, .. }, FlatVector::Float32 { values: vb, .. }) => {
            sql_cmp_f32(va[ra], vb[rb])
        }
        (FlatVector::Float64 { values: va, .. }, FlatVector::Float64 { values: vb, .. }) => {
            sql_cmp_f64(va[ra], vb[rb])
        }
        (
            FlatVector::Decimal128 {
                values: va,
                scale: sa,
                ..
            },
            FlatVector::Decimal128 {
                values: vb,
                scale: sb,
                ..
            },
        ) => {
            if sa == sb {
                va[ra].cmp(&vb[rb])
            } else {
                goose_ir::decimal::compare(va[ra], *sa, vb[rb], *sb)
            }
        }
        (
            FlatVector::Utf8 {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Utf8 {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[ra].as_bytes(bufs_a).cmp(vb[rb].as_bytes(bufs_b)),
        (
            FlatVector::Binary {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Binary {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[ra].0.as_bytes(bufs_a).cmp(vb[rb].0.as_bytes(bufs_b)),
        _ => a.get_scalar(ra).cmp(&b.get_scalar(rb)),
    }
}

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
    fn from_batch(
        batch: RowVector,
        equi_exprs: &[Expr],
        ineq_exprs: &[&Expr],
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Self, ExecError> {
        // Reserve the incoming batch's deduplicated slabs before compacting or evaluating keys.
        let mut pre_charge = crate::spill_buffer::charge_batch(&batch, pool.clone(), label, None)?;
        let dense = if batch.selection.is_some() {
            let compacted = batch.compact();
            drop(pre_charge);
            pre_charge = crate::spill_buffer::charge_batch(&compacted, pool.clone(), label, None)?;
            compacted
        } else {
            batch
        };
        let mut equi_keys = Vec::with_capacity(equi_exprs.len());
        for e in equi_exprs {
            equi_keys.push(eval_expr(e, &dense)?.to_flat());
        }
        let mut ineq_keys = Vec::with_capacity(ineq_exprs.len());
        for e in ineq_exprs {
            ineq_keys.push(eval_expr(e, &dense)?.to_flat());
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

    fn concat(
        schema: &Arc<Schema>,
        pieces: Vec<PreparedSide>,
        pool: Option<Arc<MemoryPool>>,
        label: &'static str,
    ) -> exn::Result<Option<Self>, ExecError> {
        if pieces.is_empty() {
            return Ok(None);
        }
        if pieces.len() == 1 {
            return Ok(pieces.into_iter().next());
        }
        let eq_n = pieces[0].equi_keys.len();
        let iq_n = pieces[0].ineq_keys.len();
        let est_bytes: usize = pieces.iter().map(|p| p.bytes).sum();
        let mut pre_charge = MemoryReservation::new(pool.clone(), label);
        pre_charge.try_grow(est_bytes)?;
        let batches: Vec<RowVector> = pieces.iter().map(|p| p.batch.clone()).collect();
        let batch = RowVector::concat(Arc::clone(schema), &batches)
            .map_err(ExecError::from_vector)?
            .into_compact();
        let mut equi_keys = Vec::with_capacity(eq_n);
        for k in 0..eq_n {
            let dt = pieces[0].equi_keys[k].data_type();
            let vecs: Vec<Vector> = pieces
                .iter()
                .map(|p| Vector::Flat(p.equi_keys[k].clone()))
                .collect();
            let refs: Vec<&Vector> = vecs.iter().collect();
            equi_keys.push(
                Vector::concat(&dt, &refs)
                    .map_err(ExecError::from_vector)?
                    .to_flat(),
            );
        }
        let mut ineq_keys = Vec::with_capacity(iq_n);
        for k in 0..iq_n {
            let dt = pieces[0].ineq_keys[k].data_type();
            let vecs: Vec<Vector> = pieces
                .iter()
                .map(|p| Vector::Flat(p.ineq_keys[k].clone()))
                .collect();
            let refs: Vec<&Vector> = vecs.iter().collect();
            ineq_keys.push(
                Vector::concat(&dt, &refs)
                    .map_err(ExecError::from_vector)?
                    .to_flat(),
            );
        }
        drop(pieces);
        let (bytes, charge) = charge_prepared_side(
            &batch,
            &equi_keys,
            &ineq_keys,
            pool,
            label,
            Some(&mut pre_charge),
        )?;
        drop(pre_charge);
        Ok(Some(Self {
            batch,
            equi_keys,
            ineq_keys,
            bytes,
            _charge: charge,
        }))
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

    /// Reads up to `budget_bytes` of rows sharing the current equi-key (or all rows when
    /// `equi_exprs.is_empty()`), returning `(piece, more_in_same_group)`.
    /// Rows with any NULL in `equi_exprs` are returned in their own slice with `is_null_key =
    /// true`.
    fn next_group_piece(
        &mut self,
        schema: &Arc<Schema>,
        budget_bytes: usize,
        check: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<(PreparedSide, bool, bool)>, ExecError> {
        if !self.ensure_current(check)? {
            return Ok(None);
        }
        let has_equi = !self.equi_exprs.is_empty();
        let first_is_null = has_equi && {
            let cur = self.current.as_ref().unwrap();
            any_null_in_tuple(&cur.equi_keys, self.offset)
        };
        let mut pieces: Vec<PreparedSide> = Vec::new();
        let mut acc_bytes = 0usize;
        let mut more_in_group = false;

        // Anchor first row's equi-key (stored in first piece) to detect group boundaries across
        // batch transitions.
        loop {
            if !pieces.is_empty()
                && !has_equi
                && let Some(pool) = &self.pool
                && pool.is_bounded()
                && pool.available_bytes() < acc_bytes.saturating_mul(2)
            {
                more_in_group = !self.exhausted;
                break;
            }
            if !self.ensure_current(check)? {
                break;
            }
            let cur = self.current.as_ref().unwrap();
            let n = cur.batch.num_rows;
            let start = self.offset;
            let mut end = start;
            if !has_equi {
                end = n;
            } else if first_is_null {
                while end < n && any_null_in_tuple(&cur.equi_keys, end) {
                    end += 1;
                }
            } else {
                let (anchor_keys, anchor_row) = match pieces.first() {
                    Some(first) => (&first.equi_keys, 0usize),
                    None => (&cur.equi_keys, start),
                };
                while end < n
                    && !any_null_in_tuple(&cur.equi_keys, end)
                    && cmp_key_tuple_nonnull(anchor_keys, anchor_row, &cur.equi_keys, end).is_eq()
                {
                    end += 1;
                }
            }
            if end == start {
                break;
            }
            let slice_len = end - start;
            let est_row_bytes = (cur.bytes / n.max(1)).max(16);
            let max_rows_fit = if acc_bytes == 0 {
                // Always take at least 1 row (up to budget) so forward progress is guaranteed.
                (budget_bytes / est_row_bytes).max(1)
            } else {
                budget_bytes.saturating_sub(acc_bytes) / est_row_bytes
            };
            if max_rows_fit == 0 {
                more_in_group = true;
                break;
            }
            let take_len = slice_len.min(max_rows_fit);
            let slice_est = est_row_bytes.saturating_mul(take_len);
            // When we already hold >= 1 piece, ensure the pool has headroom both for this
            // piece AND for `PreparedSide::concat` (which allocates `acc_bytes + slice_est`
            // before dropping `pieces`), otherwise stop cleanly and emit what we already have.
            if !pieces.is_empty()
                && let Some(pool) = &self.pool
                && pool.is_bounded()
            {
                let concat_need = acc_bytes.saturating_add(slice_est);
                let total_need = if start == 0 && take_len == n {
                    concat_need
                } else {
                    concat_need.saturating_add(slice_est)
                };
                if pool.available_bytes() < total_need {
                    more_in_group = true;
                    break;
                }
            }
            let piece = if start == 0 && take_len == n {
                // Zero-copy ownership transfer of the whole current batch (0 extra reservation).
                self.offset = n;
                self.current.take().unwrap()
            } else {
                match cur.slice(start, take_len, self.pool.clone(), self.label) {
                    Ok(piece) => {
                        self.offset = start + take_len;
                        if self.offset >= n {
                            self.current = None;
                        }
                        piece
                    }
                    Err(err)
                        if !pieces.is_empty()
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded =>
                    {
                        more_in_group = true;
                        break;
                    }
                    Err(err) => return Err(err),
                }
            };
            acc_bytes = acc_bytes.saturating_add(piece.bytes);
            pieces.push(piece);
            if take_len < slice_len {
                more_in_group = true;
                break;
            }
            if end < n {
                // Hit a new equi-key inside the same batch.
                break;
            }
            // Reached end of current batch; peek next batch to see if group continues.
            if acc_bytes >= budget_bytes {
                if !has_equi {
                    // Single global group: defer reading the next batch until this piece is
                    // consumed/spilled so `pieces` and `self.current` do not overlap in RAM.
                    more_in_group = !self.exhausted;
                } else if self.ensure_current(check)? {
                    let next = self.current.as_ref().unwrap();
                    let continues = if first_is_null {
                        any_null_in_tuple(&next.equi_keys, self.offset)
                    } else {
                        let first = pieces.first().unwrap();
                        !any_null_in_tuple(&next.equi_keys, self.offset)
                            && cmp_key_tuple_nonnull(
                                &first.equi_keys,
                                0,
                                &next.equi_keys,
                                self.offset,
                            )
                            .is_eq()
                    };
                    more_in_group = continues;
                }
                break;
            }
        }
        let Some(merged) = PreparedSide::concat(schema, pieces, self.pool.clone(), self.label)?
        else {
            return Ok(None);
        };
        Ok(Some((merged, first_is_null, more_in_group)))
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
            0,
            m,
            drivers,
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

struct OutputEmitter<'a> {
    join_type: JoinType,
    left_cols: Vec<usize>,
    right_cols: Vec<usize>,
    right_null_types: Vec<DataType>,
    joined_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    residual: Option<&'a Expr>,
    batch_size: usize,
    out: &'a mut SpillableBatchBuffer,
}

impl<'a> OutputEmitter<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Output emitter threads join type, schemas, projection, residual predicate, and output buffer"
    )]
    fn new(
        join_type: JoinType,
        left_schema: &Arc<Schema>,
        right_schema: &Arc<Schema>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        residual: Option<&'a Expr>,
        batch_size: usize,
        out: &'a mut SpillableBatchBuffer,
    ) -> Self {
        let (left_cols, right_cols) = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => {
                let l = output_projection
                    .map_or_else(|| (0..left_schema.len()).collect(), |(l, _)| l.clone());
                (l, Vec::new())
            }
            _ => output_projection.cloned().unwrap_or_else(|| {
                (
                    (0..left_schema.len()).collect(),
                    (0..right_schema.len()).collect(),
                )
            }),
        };
        let right_null_types = right_cols
            .iter()
            .map(|&i| right_schema.field(i).data_type.clone())
            .collect();
        let mut joined_fields = left_schema.fields.clone();
        joined_fields.extend(right_schema.fields.iter().cloned());
        let joined_schema = Arc::new(Schema::new(joined_fields));
        Self {
            join_type,
            left_cols,
            right_cols,
            right_null_types,
            joined_schema,
            output_schema: Arc::clone(output_schema),
            residual,
            batch_size: batch_size.max(1),
            out,
        }
    }

    fn emit_unmatched_left_rows(
        &mut self,
        left: &RowVector,
        l_indices: &[u32],
    ) -> exn::Result<(), ExecError> {
        if l_indices.is_empty() {
            return Ok(());
        }
        for chunk in l_indices.chunks(self.batch_size) {
            let n = chunk.len();
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for &ci in &self.left_cols {
                cols.push(left.column(ci).take(chunk));
            }
            for dt in &self.right_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), n));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
        }
        Ok(())
    }

    /// Evaluates optional `residual` on candidate `(l_idx, r_idx)` pairs, marks `matched` for
    /// surviving left rows, and emits output batches for `Inner` / `Left`.
    fn flush_candidate_pairs(
        &mut self,
        left: &RowVector,
        right: &RowVector,
        l_indices: &mut Vec<u32>,
        r_indices: &mut Vec<u32>,
        mut matched: Option<&mut MutableBitmap>,
    ) -> exn::Result<(), ExecError> {
        if l_indices.is_empty() {
            return Ok(());
        }
        let surviving: Option<Vec<u32>> = if let Some(res_expr) = self.residual {
            let n = l_indices.len();
            let mut jcols = Vec::with_capacity(self.joined_schema.len());
            for ci in 0..left.columns.len() {
                jcols.push(left.column(ci).take_shared(l_indices));
            }
            for ci in 0..right.columns.len() {
                jcols.push(right.column(ci).take_shared(r_indices));
            }
            let joined = RowVector::new_with_rows(Arc::clone(&self.joined_schema), jcols, n)
                .map_err(ExecError::from_vector)?;
            let pred_vec = eval_expr(res_expr, &joined)?;
            let flat = pred_vec.to_flat();
            let FlatVector::Boolean { values, nulls, .. } = flat else {
                exn::bail!(ExecError::type_mismatch(
                    "IEJoin residual predicate must evaluate to Boolean"
                ));
            };
            let mut keep = Vec::new();
            for i in 0..n {
                if nulls.as_ref().is_none_or(|bm| bm.is_set(i)) && values.is_set(i) {
                    keep.push(i as u32);
                }
            }
            Some(keep)
        } else {
            None
        };

        let (final_l, final_r): (Vec<u32>, Vec<u32>) = match surviving {
            None => (std::mem::take(l_indices), std::mem::take(r_indices)),
            Some(keep) => {
                let mut fl = Vec::with_capacity(keep.len());
                let mut fr = Vec::with_capacity(keep.len());
                for &k in &keep {
                    fl.push(l_indices[k as usize]);
                    fr.push(r_indices[k as usize]);
                }
                l_indices.clear();
                r_indices.clear();
                (fl, fr)
            }
        };

        if let Some(bm) = matched.as_mut() {
            for &lr in &final_l {
                bm.set(lr as usize);
            }
        }
        if matches!(self.join_type, JoinType::Inner | JoinType::Left) && !final_l.is_empty() {
            for (lc, rc) in final_l
                .chunks(self.batch_size)
                .zip(final_r.chunks(self.batch_size))
            {
                let n = lc.len();
                let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
                for &ci in &self.left_cols {
                    cols.push(left.column(ci).take(lc));
                }
                for &ci in &self.right_cols {
                    cols.push(right.column(ci).take(rc));
                }
                let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                    .map_err(ExecError::from_vector)?;
                self.out.push(batch)?;
            }
        }
        Ok(())
    }
}

/// Evaluates `left` against one `right` piece (both sorted on `ineq[0]` in `dir1` order),
/// emitting matching pairs (for `Inner`/`Left`) and updating `matched` (for `Left`/`Semi`/`Anti`).
#[expect(
    clippy::too_many_arguments,
    reason = "Piecewise sweep threads left/right pieces, predicates, memory pool, emitter, match bitmap, and cancellation check"
)]
fn sweep_piece(
    left: &PreparedSide,
    right: &PreparedSide,
    ineqs: &[IePredicate],
    drivers: usize,
    pool: &Option<Arc<MemoryPool>>,
    emitter: &mut OutputEmitter<'_>,
    mut matched: Option<&mut MutableBitmap>,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let n = left.batch.num_rows;
    let m = right.batch.num_rows;
    if n == 0 || m == 0 {
        return Ok(());
    }
    let op1 = ineqs[0].op;
    let l1 = &left.ineq_keys[0];
    let r1 = &right.ineq_keys[0];
    let has_second = ineqs.len() >= 2;
    let short_circuit_single_hit =
        matches!(emitter.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && emitter.residual.is_none()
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
        } = build_r2_index(r2, drivers, pool.clone())?;

        let mut r_ptr = 0usize;
        let mut r_valid_end = m;
        while r_valid_end > 0 && is_null_at(r1, r_valid_end - 1) {
            r_valid_end -= 1;
        }

        for l_row in 0..n {
            if (l_row & 1023) == 0 {
                check()?;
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
                    emitter.flush_candidate_pairs(
                        &left.batch,
                        &right.batch,
                        &mut l_buf,
                        &mut r_buf,
                        matched.as_deref_mut(),
                    )?;
                }
            }
        }
        emitter.flush_candidate_pairs(
            &left.batch,
            &right.batch,
            &mut l_buf,
            &mut r_buf,
            matched,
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
                check()?;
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
                    emitter.flush_candidate_pairs(
                        &left.batch,
                        &right.batch,
                        &mut l_buf,
                        &mut r_buf,
                        matched.as_deref_mut(),
                    )?;
                }
            }
        }
        emitter.flush_candidate_pairs(
            &left.batch,
            &right.batch,
            &mut l_buf,
            &mut r_buf,
            matched,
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
    let mut emitter = OutputEmitter::new(
        spec.join_type,
        &spec.left_schema,
        &spec.right_schema,
        &spec.output_schema,
        spec.output_projection.as_ref(),
        spec.plan.residual.as_ref(),
        spec.batch_size,
        &mut out,
    );

    // Collect the first group piece from each side and merge equi-groups in sorted order.
    let mut l_state = l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?;
    let mut r_state = r_cur.next_group_piece(&spec.right_schema, piece_budget, check)?;

    loop {
        check()?;
        let Some((l_first, l_is_null, l_more)) = l_state.take() else {
            break;
        };

        // Left rows with NULL equi-keys never match any right row.
        if l_is_null {
            if matches!(spec.join_type, JoinType::Left | JoinType::LeftAnti) {
                let all: Vec<u32> = (0..l_first.batch.num_rows as u32).collect();
                emitter.emit_unmatched_left_rows(&l_first.batch, &all)?;
            }
            l_state = l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?;
            continue;
        }

        // Advance right cursor past any equi-keys strictly smaller than `l_first`.
        if has_equi {
            loop {
                let Some((ref r_piece, r_is_null, r_more)) = r_state else {
                    break;
                };
                if r_is_null {
                    // Only when there is a single equi-key column (or the first equi-key column
                    // itself is NULL) does `ASC NULLS LAST` guarantee no further non-null right
                    // equi-keys exist. For multi-column equi-keys, `(k1=1, k2=NULL)` precedes
                    // `(k1=2, k2=10)`, so drain the current NULL group and keep advancing.
                    if spec.plan.equi_right.len() == 1 || is_null_at(&r_piece.equi_keys[0], 0) {
                        r_state = None;
                        break;
                    }
                    let mut more = r_more;
                    while more {
                        match r_cur.next_group_piece(&spec.right_schema, piece_budget, check)? {
                            Some((_, _, m)) => more = m,
                            None => break,
                        }
                    }
                    r_state = r_cur.next_group_piece(&spec.right_schema, piece_budget, check)?;
                    continue;
                }
                match cmp_key_tuple_nonnull(&l_first.equi_keys, 0, &r_piece.equi_keys, 0) {
                    Ordering::Greater => {
                        // Drain all remaining pieces of this smaller right equi-group.
                        let mut more = r_more;
                        while more {
                            match r_cur.next_group_piece(&spec.right_schema, piece_budget, check)? {
                                Some((_, _, m)) => more = m,
                                None => break,
                            }
                        }
                        r_state =
                            r_cur.next_group_piece(&spec.right_schema, piece_budget, check)?;
                    }
                    Ordering::Equal | Ordering::Less => break,
                }
            }
        }

        // Check whether right currently matches `l_first`'s equi-key.
        let right_matches = match &r_state {
            None => false,
            Some((_, true, _)) => false,
            Some((r_piece, false, _)) => {
                !has_equi
                    || cmp_key_tuple_nonnull(&l_first.equi_keys, 0, &r_piece.equi_keys, 0).is_eq()
            }
        };

        if !right_matches {
            if matches!(spec.join_type, JoinType::Left | JoinType::LeftAnti) {
                let all: Vec<u32> = (0..l_first.batch.num_rows as u32).collect();
                emitter.emit_unmatched_left_rows(&l_first.batch, &all)?;
                let mut more = l_more;
                while more {
                    if let Some((lp, _, m)) =
                        l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?
                    {
                        let rows: Vec<u32> = (0..lp.batch.num_rows as u32).collect();
                        emitter.emit_unmatched_left_rows(&lp.batch, &rows)?;
                        more = m;
                    } else {
                        break;
                    }
                }
            } else {
                let mut more = l_more;
                while more {
                    match l_cur.next_group_piece(&spec.left_schema, piece_budget, check)? {
                        Some((_, _, m)) => more = m,
                        None => break,
                    }
                }
            }
            l_state = l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?;
            continue;
        }

        // Matching equi-group (or full join when `on.is_empty()`).
        let (r_first, _, mut more_r) = r_state.take().unwrap();
        if !more_r {
            // Fast streaming path: entire right group fits in one piece, so stream each left
            // piece one by one without buffering the whole left group in memory.
            let mut cur_l = Some((l_first, l_more));
            while let Some((lp, more_l)) = cur_l.take() {
                let mut mb =
                    need_matched_bitmap.then(|| MutableBitmap::new_all_unset(lp.batch.num_rows));
                sweep_piece(
                    &lp,
                    &r_first,
                    &spec.plan.inequalities,
                    spec.drivers,
                    &spec.pool,
                    &mut emitter,
                    mb.as_mut(),
                    check,
                )?;
                emit_post_group_left(spec.join_type, &lp.batch, mb, &mut emitter)?;
                drop(lp);
                if more_l
                    && let Some((next_lp, _, next_more)) =
                        l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?
                {
                    cur_l = Some((next_lp, next_more));
                }
            }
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
            let PreparedSide {
                batch: l_first_batch,
                ..
            } = l_first;
            left_spill.push(compact_for_spill(l_first_batch))?;
            let mut more_l = l_more;
            while more_l {
                if let Some((lp, _, m)) =
                    l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?
                {
                    left_piece_lens.push(lp.batch.num_rows);
                    let PreparedSide {
                        batch: lp_batch, ..
                    } = lp;
                    left_spill.push(compact_for_spill(lp_batch))?;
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
                        &spec.plan.inequalities,
                        spec.drivers,
                        &spec.pool,
                        &mut emitter,
                        matched_per_left[bi].as_mut(),
                        check,
                    )?;
                    bi += 1;
                }
                drop(r_piece);
                if more_r {
                    match r_cur.next_group_piece(&spec.right_schema, piece_budget, check)? {
                        Some((rp, _, m)) => {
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
        }

        l_state = l_cur.next_group_piece(&spec.left_schema, piece_budget, check)?;
        r_state = r_cur.next_group_piece(&spec.right_schema, piece_budget, check)?;
    }

    drop(emitter);
    out.finish()
}

fn emit_post_group_left(
    join_type: JoinType,
    batch: &RowVector,
    matched: Option<MutableBitmap>,
    emitter: &mut OutputEmitter<'_>,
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
            emitter.emit_unmatched_left_rows(batch, &unmatched)?;
        }
        JoinType::LeftSemi => {
            let matched_rows: Vec<u32> = (0..batch.num_rows)
                .filter(|&r| bm.is_set(r))
                .map(|r| r as u32)
                .collect();
            emitter.emit_unmatched_left_rows(batch, &matched_rows)?;
        }
        _ => {}
    }
    Ok(())
}
