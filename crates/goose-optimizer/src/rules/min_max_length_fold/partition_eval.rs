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

//! Partition-level filter truth evaluation and length bound tightening for
//! [`crate::rules::MinMaxLengthFold`].

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarValue;
use goose_ir::TableScanSpec;
use stacksafe::stacksafe;

use crate::rules::min_max_length_fold::LenMetric;
use crate::rules::min_max_length_fold::extract_length_call;
use crate::rules::min_max_length_fold::resolve_scan_col;
use crate::rules::min_max_length_fold::resolve_scan_col_with_index;

/// Partition-level evaluation of a predicate over surviving rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionTruth {
    /// Zero rows in this partition can satisfy the predicate.
    Disjoint,
    /// Every row in this partition satisfies the predicate.
    Tautology,
    /// Every non-NULL row of base scan column `spec.schema[base_col]` satisfies the predicate
    /// (NULL rows of that column may be dropped, which leaves `MIN`/`MAX`/`COUNT` over that
    /// column unchanged but does not preserve `COUNT(*)` or aggregates over other columns).
    TautologyOnNonNull(usize),
    /// Some subset of rows may satisfy the predicate.
    Partial,
}

pub(crate) struct PartitionFilterOutcome {
    pub(crate) disjoint: bool,
    pub(crate) all_rows_tautology: bool,
    pub(crate) non_null_len_tautology: Vec<bool>,
    pub(crate) non_null_flt_tautology: Vec<bool>,
    /// Optional tightened `(lo, hi)` bounds per `length_columns` index for `Byte` and `Char`.
    byte_bounds: Vec<(u32, u32)>,
    char_bounds: Vec<(u32, u32)>,
    /// Optional tightened inclusive `(lo, hi)` value bounds per `filter_columns` index.
    val_bounds: Vec<(Option<ScalarValue>, Option<ScalarValue>)>,
}

impl PartitionFilterOutcome {
    pub(crate) fn tightened_bounds(
        &self,
        col_idx: usize,
        metric: LenMetric,
        all_ascii: bool,
        base_lo: u32,
        base_hi: u32,
    ) -> (u32, u32) {
        let (mut lo, mut hi) = (base_lo, base_hi);
        let (b_lo, b_hi) = self.byte_bounds[col_idx];
        let (c_lo, c_hi) = self.char_bounds[col_idx];
        match metric {
            LenMetric::Byte => {
                lo = lo.max(b_lo);
                hi = hi.min(b_hi);
                if all_ascii {
                    lo = lo.max(c_lo);
                    hi = hi.min(c_hi);
                }
            }
            LenMetric::Char => {
                lo = lo.max(c_lo);
                hi = hi.min(c_hi);
                if all_ascii {
                    lo = lo.max(b_lo);
                    hi = hi.min(b_hi);
                }
            }
        }
        (lo, hi)
    }

    /// Intersects partition value bounds `[base_lo, base_hi]` with filter-derived bounds on
    /// `flt_idx`. Returns `None` when the intersection is provably empty (`lo > hi`).
    pub(crate) fn tightened_val_bounds(
        &self,
        flt_idx: usize,
        base_lo: &ScalarValue,
        base_hi: &ScalarValue,
    ) -> Option<(ScalarValue, ScalarValue)> {
        let mut lo = base_lo.clone();
        let mut hi = base_hi.clone();
        if let Some((f_lo, f_hi)) = self.val_bounds.get(flt_idx) {
            if let Some(bound_lo) = f_lo
                && bound_lo.data_type() == lo.data_type()
                && !scalar_is_nan(bound_lo)
                && bound_lo.sql_partial_cmp(&lo) == Some(Ordering::Greater)
            {
                lo = bound_lo.clone();
            }
            if let Some(bound_hi) = f_hi
                && bound_hi.data_type() == hi.data_type()
                && !scalar_is_nan(bound_hi)
                && bound_hi.sql_partial_cmp(&hi) == Some(Ordering::Less)
            {
                hi = bound_hi.clone();
            }
        }
        if lo.sql_partial_cmp(&hi)? == Ordering::Greater {
            return None;
        }
        Some((lo, hi))
    }
}

pub(crate) struct PartitionEvalCtx<'a> {
    pub(crate) spec: &'a TableScanSpec,
    pub(crate) len_cols: &'a [String],
    pub(crate) flt_cols: &'a [String],
}

impl<'a> PartitionEvalCtx<'a> {
    fn len_col_index(&self, name: &str) -> Option<usize> {
        self.len_cols.iter().position(|c| c == name)
    }

    fn flt_col_index(&self, name: &str) -> Option<usize> {
        self.flt_cols.iter().position(|c| c == name)
    }

    fn base_col_index(&self, name: &str) -> Option<usize> {
        self.spec.schema.index_of(name)
    }

    pub(crate) fn eval_partition_filters(
        &self,
        part: &PartitionLengthSummary,
        filters: &[Expr],
    ) -> PartitionFilterOutcome {
        let n_len = self.len_cols.len();
        let n_flt = self.flt_cols.len();
        let len_base_indices: Vec<Option<usize>> = self
            .len_cols
            .iter()
            .map(|c| self.base_col_index(c))
            .collect();
        let flt_base_indices: Vec<Option<usize>> = self
            .flt_cols
            .iter()
            .map(|c| self.base_col_index(c))
            .collect();
        let mut all_taut = true;
        let mut non_null_len_taut = vec![true; n_len];
        let mut non_null_flt_taut = vec![true; n_flt];
        let mut byte_bounds = vec![(0u32, u32::MAX); n_len];
        let mut char_bounds = vec![(0u32, u32::MAX); n_len];
        let mut val_bounds: Vec<(Option<ScalarValue>, Option<ScalarValue>)> =
            vec![(None, None); n_flt];

        for atom in filters {
            self.tighten_from_atom(atom, &mut byte_bounds, &mut char_bounds, &mut val_bounds);
            match self.eval_expr(part, atom) {
                PartitionTruth::Disjoint => {
                    return PartitionFilterOutcome {
                        disjoint: true,
                        all_rows_tautology: false,
                        non_null_len_tautology: vec![false; n_len],
                        non_null_flt_tautology: vec![false; n_flt],
                        byte_bounds,
                        char_bounds,
                        val_bounds,
                    };
                }
                PartitionTruth::Tautology => {}
                PartitionTruth::TautologyOnNonNull(target_base) => {
                    all_taut = false;
                    for (flag, base) in non_null_len_taut.iter_mut().zip(&len_base_indices) {
                        if *base != Some(target_base) {
                            *flag = false;
                        }
                    }
                    for (flag, base) in non_null_flt_taut.iter_mut().zip(&flt_base_indices) {
                        if *base != Some(target_base) {
                            *flag = false;
                        }
                    }
                }
                PartitionTruth::Partial => {
                    all_taut = false;
                    non_null_len_taut.fill(false);
                    non_null_flt_taut.fill(false);
                }
            }
        }

        PartitionFilterOutcome {
            disjoint: false,
            all_rows_tautology: all_taut,
            non_null_len_tautology: non_null_len_taut,
            non_null_flt_tautology: non_null_flt_taut,
            byte_bounds,
            char_bounds,
            val_bounds,
        }
    }

    fn tighten_from_atom(
        &self,
        atom: &Expr,
        byte_bounds: &mut [(u32, u32)],
        char_bounds: &mut [(u32, u32)],
        val_bounds: &mut [(Option<ScalarValue>, Option<ScalarValue>)],
    ) {
        let mut apply_len = |col_idx: usize, metric: LenMetric, lo: u32, hi: u32| {
            let slot = match metric {
                LenMetric::Byte => &mut byte_bounds[col_idx],
                LenMetric::Char => &mut char_bounds[col_idx],
            };
            slot.0 = slot.0.max(lo);
            slot.1 = slot.1.min(hi);
        };

        match atom {
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if let Some((col_idx, metric, cmp_op, lit_i128)) =
                    self.match_len_cmp(left, *op, right)
                    && let Some((lo, hi)) = tighten_range_for_cmp(cmp_op, lit_i128)
                {
                    apply_len(col_idx, metric, lo, hi);
                } else if let Some((col_idx, cmp_op)) =
                    self.match_empty_string_cmp(left, *op, right)
                    && let Some((lo, hi)) = tighten_range_for_empty_cmp(cmp_op)
                {
                    apply_len(col_idx, LenMetric::Byte, lo, hi);
                    apply_len(col_idx, LenMetric::Char, lo, hi);
                } else if let Some((flt_idx, _base_idx, cmp_op, lit)) =
                    self.match_col_cmp(left, *op, right)
                {
                    tighten_val_bound(&mut val_bounds[flt_idx], cmp_op, lit);
                }
            }
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } => {
                if let Some((name, metric)) = extract_length_call(expr, self.spec)
                    && let Some(col_idx) = self.len_col_index(name)
                    && let (Some(lo), Some(hi)) = (expr_as_i128(low), expr_as_i128(high))
                {
                    let lo32 = u32::try_from(lo.max(0)).unwrap_or(u32::MAX);
                    let hi32 = if hi < 0 {
                        0
                    } else {
                        u32::try_from(hi).unwrap_or(u32::MAX)
                    };
                    if hi < 0 {
                        apply_len(col_idx, metric, 1, 0);
                    } else {
                        apply_len(col_idx, metric, lo32, hi32);
                    }
                } else if let Some((_, name, dt)) = resolve_scan_col_with_index(expr, self.spec)
                    && let Some(flt_idx) = self.flt_col_index(name)
                {
                    if let Expr::Literal(lo) = low.as_ref()
                        && lo.data_type() == *dt
                    {
                        tighten_val_bound(&mut val_bounds[flt_idx], BinaryOp::GtEq, lo);
                    }
                    if let Expr::Literal(hi) = high.as_ref()
                        && hi.data_type() == *dt
                    {
                        tighten_val_bound(&mut val_bounds[flt_idx], BinaryOp::LtEq, hi);
                    }
                }
            }
            _ => {}
        }
    }

    #[stacksafe]
    fn eval_expr(&self, part: &PartitionLengthSummary, expr: &Expr) -> PartitionTruth {
        match expr {
            Expr::Literal(ScalarValue::Boolean(true)) => PartitionTruth::Tautology,
            Expr::Literal(ScalarValue::Boolean(false)) | Expr::Literal(ScalarValue::Null(_)) => {
                PartitionTruth::Disjoint
            }
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => combine_and(self.eval_expr(part, left), self.eval_expr(part, right)),
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => combine_or(self.eval_expr(part, left), self.eval_expr(part, right)),
            Expr::IsNull(inner) => self.eval_is_null(part, inner, false),
            Expr::IsNotNull(inner) => self.eval_is_null(part, inner, true),
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if let Some((col_idx, metric, cmp_op, v)) = self.match_len_cmp(left, *op, right) {
                    return self.eval_len_cmp(part, col_idx, metric, cmp_op, v);
                }
                if let Some((col_idx, cmp_op)) = self.match_empty_string_cmp(left, *op, right) {
                    return self.eval_empty_string_cmp(part, col_idx, cmp_op);
                }
                if let Some((flt_idx, base_idx, cmp_op, lit)) = self.match_col_cmp(left, *op, right)
                {
                    return self.eval_col_cmp(part, flt_idx, base_idx, cmp_op, lit);
                }
                PartitionTruth::Partial
            }
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                if *negated {
                    let lt = Expr::BinaryExpr {
                        left: inner.clone(),
                        op: BinaryOp::Lt,
                        right: low.clone(),
                        data_type: DataType::Boolean,
                    };
                    let gt = Expr::BinaryExpr {
                        left: inner.clone(),
                        op: BinaryOp::Gt,
                        right: high.clone(),
                        data_type: DataType::Boolean,
                    };
                    combine_or(self.eval_expr(part, &lt), self.eval_expr(part, &gt))
                } else {
                    let gte = Expr::BinaryExpr {
                        left: inner.clone(),
                        op: BinaryOp::GtEq,
                        right: low.clone(),
                        data_type: DataType::Boolean,
                    };
                    let lte = Expr::BinaryExpr {
                        left: inner.clone(),
                        op: BinaryOp::LtEq,
                        right: high.clone(),
                        data_type: DataType::Boolean,
                    };
                    combine_and(self.eval_expr(part, &gte), self.eval_expr(part, &lte))
                }
            }
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                if list.is_empty() {
                    return if *negated {
                        PartitionTruth::Tautology
                    } else {
                        PartitionTruth::Disjoint
                    };
                }
                if *negated {
                    let mut acc = PartitionTruth::Tautology;
                    for item in list {
                        let ne = Expr::BinaryExpr {
                            left: inner.clone(),
                            op: BinaryOp::NotEq,
                            right: Box::new(item.clone()),
                            data_type: DataType::Boolean,
                        };
                        acc = combine_and(acc, self.eval_expr(part, &ne));
                        if acc == PartitionTruth::Disjoint {
                            return PartitionTruth::Disjoint;
                        }
                    }
                    acc
                } else {
                    let mut acc = PartitionTruth::Disjoint;
                    for item in list {
                        let eq = Expr::BinaryExpr {
                            left: inner.clone(),
                            op: BinaryOp::Eq,
                            right: Box::new(item.clone()),
                            data_type: DataType::Boolean,
                        };
                        acc = combine_or(acc, self.eval_expr(part, &eq));
                        if acc == PartitionTruth::Tautology {
                            return PartitionTruth::Tautology;
                        }
                    }
                    acc
                }
            }
            _ => PartitionTruth::Partial,
        }
    }

    fn eval_is_null(
        &self,
        part: &PartitionLengthSummary,
        inner: &Expr,
        is_not_null: bool,
    ) -> PartitionTruth {
        if let Some((name, _)) = extract_length_call(inner, self.spec)
            && let Some(col_idx) = self.len_col_index(name)
            && let Some(base_col) = self.base_col_index(name)
            && let Some(Some(ls)) = part.length_stats.get(col_idx)
            && ls.exact
        {
            let all_null = !ls.has_non_null || ls.null_count == part.num_rows;
            let no_null = ls.null_count == 0;
            return match (is_not_null, all_null, no_null) {
                (false, true, _) | (true, _, true) => PartitionTruth::Tautology,
                (false, _, true) | (true, true, _) => PartitionTruth::Disjoint,
                (true, false, false) => PartitionTruth::TautologyOnNonNull(base_col),
                (false, false, false) => PartitionTruth::Partial,
            };
        }
        if let Some((base_col, name, _)) = resolve_scan_col_with_index(inner, self.spec) {
            if let Some(col_idx) = self.len_col_index(name)
                && let Some(Some(ls)) = part.length_stats.get(col_idx)
                && ls.exact
            {
                let all_null = !ls.has_non_null || ls.null_count == part.num_rows;
                let no_null = ls.null_count == 0;
                return match (is_not_null, all_null, no_null) {
                    (false, true, _) | (true, _, true) => PartitionTruth::Tautology,
                    (false, _, true) | (true, true, _) => PartitionTruth::Disjoint,
                    (true, false, false) => PartitionTruth::TautologyOnNonNull(base_col),
                    (false, false, false) => PartitionTruth::Partial,
                };
            }
            if let Some(flt_idx) = self.flt_col_index(name)
                && let Some(Some(cs)) = part.filter_stats.get(flt_idx)
                && let Some(nc) = cs.null_count
            {
                let all_null = nc == part.num_rows;
                let no_null = nc == 0;
                return match (is_not_null, all_null, no_null) {
                    (false, true, _) | (true, _, true) => PartitionTruth::Tautology,
                    (false, _, true) | (true, true, _) => PartitionTruth::Disjoint,
                    (true, false, false) => PartitionTruth::TautologyOnNonNull(base_col),
                    (false, false, false) => PartitionTruth::Partial,
                };
            }
        }
        PartitionTruth::Partial
    }

    fn match_len_cmp(
        &self,
        left: &Expr,
        op: BinaryOp,
        right: &Expr,
    ) -> Option<(usize, LenMetric, BinaryOp, i128)> {
        if !is_ordering_cmp(op) {
            return None;
        }
        if let Some((name, metric)) = extract_length_call(left, self.spec)
            && let Some(v) = expr_as_i128(right)
        {
            return Some((self.len_col_index(name)?, metric, op, v));
        }
        if let Some((name, metric)) = extract_length_call(right, self.spec)
            && let Some(v) = expr_as_i128(left)
        {
            return Some((self.len_col_index(name)?, metric, flip_cmp(op)?, v));
        }
        None
    }

    fn match_empty_string_cmp(
        &self,
        left: &Expr,
        op: BinaryOp,
        right: &Expr,
    ) -> Option<(usize, BinaryOp)> {
        if !is_ordering_cmp(op) {
            return None;
        }
        if let Some((name, dt)) = resolve_scan_col(left, self.spec)
            && matches!(dt, DataType::Utf8 | DataType::Binary)
            && is_empty_bytes_lit(right)
        {
            return Some((self.len_col_index(name)?, op));
        }
        if let Some((name, dt)) = resolve_scan_col(right, self.spec)
            && matches!(dt, DataType::Utf8 | DataType::Binary)
            && is_empty_bytes_lit(left)
        {
            return Some((self.len_col_index(name)?, flip_cmp(op)?));
        }
        None
    }

    fn match_col_cmp<'b>(
        &self,
        left: &'b Expr,
        op: BinaryOp,
        right: &'b Expr,
    ) -> Option<(usize, usize, BinaryOp, &'b ScalarValue)> {
        if !is_ordering_cmp(op) {
            return None;
        }
        if let Some((base_idx, name, _)) = resolve_scan_col_with_index(left, self.spec)
            && let Expr::Literal(v) = right
        {
            return Some((self.flt_col_index(name)?, base_idx, op, v));
        }
        if let Some((base_idx, name, _)) = resolve_scan_col_with_index(right, self.spec)
            && let Expr::Literal(v) = left
        {
            return Some((self.flt_col_index(name)?, base_idx, flip_cmp(op)?, v));
        }
        None
    }

    fn eval_len_cmp(
        &self,
        part: &PartitionLengthSummary,
        col_idx: usize,
        metric: LenMetric,
        op: BinaryOp,
        v: i128,
    ) -> PartitionTruth {
        let Some(Some(ls)) = part.length_stats.get(col_idx) else {
            return PartitionTruth::Partial;
        };
        if !ls.exact {
            return PartitionTruth::Partial;
        }
        if !ls.has_non_null || ls.null_count == part.num_rows {
            return PartitionTruth::Disjoint;
        }
        let (lo, hi) = match metric {
            LenMetric::Byte => (i128::from(ls.min_byte_len), i128::from(ls.max_byte_len)),
            LenMetric::Char => (i128::from(ls.min_char_len), i128::from(ls.max_char_len)),
        };
        if cmp_i128_disjoint(lo, hi, op, v) {
            PartitionTruth::Disjoint
        } else if cmp_i128_tautology(lo, hi, op, v) {
            if ls.null_count == 0 {
                PartitionTruth::Tautology
            } else if let Some(base_col) = self
                .len_cols
                .get(col_idx)
                .and_then(|name| self.base_col_index(name))
            {
                PartitionTruth::TautologyOnNonNull(base_col)
            } else {
                PartitionTruth::Partial
            }
        } else {
            PartitionTruth::Partial
        }
    }

    fn eval_empty_string_cmp(
        &self,
        part: &PartitionLengthSummary,
        col_idx: usize,
        op: BinaryOp,
    ) -> PartitionTruth {
        match op {
            BinaryOp::Lt => PartitionTruth::Disjoint,
            BinaryOp::Eq | BinaryOp::LtEq => {
                self.eval_len_cmp(part, col_idx, LenMetric::Byte, BinaryOp::Eq, 0)
            }
            BinaryOp::NotEq | BinaryOp::Gt => {
                self.eval_len_cmp(part, col_idx, LenMetric::Byte, BinaryOp::Gt, 0)
            }
            BinaryOp::GtEq => self.eval_len_cmp(part, col_idx, LenMetric::Byte, BinaryOp::GtEq, 0),
            _ => PartitionTruth::Partial,
        }
    }

    fn eval_col_cmp(
        &self,
        part: &PartitionLengthSummary,
        flt_idx: usize,
        base_idx: usize,
        op: BinaryOp,
        lit: &ScalarValue,
    ) -> PartitionTruth {
        if lit.is_null() {
            return PartitionTruth::Disjoint;
        }
        let Some(Some(cs)) = part.filter_stats.get(flt_idx) else {
            return PartitionTruth::Partial;
        };
        if cs.null_count == Some(part.num_rows) {
            return PartitionTruth::Disjoint;
        }
        let (Some(lo), Some(hi)) = (&cs.min_value, &cs.max_value) else {
            return PartitionTruth::Partial;
        };
        if lo.data_type() != lit.data_type() || hi.data_type() != lit.data_type() {
            return PartitionTruth::Partial;
        }
        if lo.data_type().is_float()
            && (cs.nan_count != Some(0)
                || scalar_is_nan(lo)
                || scalar_is_nan(hi)
                || scalar_is_nan(lit))
        {
            return PartitionTruth::Partial;
        }
        let (Some(cmp_lo), Some(cmp_hi)) = (lit.sql_partial_cmp(lo), lit.sql_partial_cmp(hi))
        else {
            return PartitionTruth::Partial;
        };
        let disjoint = match op {
            BinaryOp::Eq => cmp_lo == Ordering::Less || cmp_hi == Ordering::Greater,
            BinaryOp::NotEq => cmp_lo == Ordering::Equal && cmp_hi == Ordering::Equal,
            BinaryOp::Lt => cmp_lo != Ordering::Greater,
            BinaryOp::LtEq => cmp_lo == Ordering::Less,
            BinaryOp::Gt => cmp_hi != Ordering::Less,
            BinaryOp::GtEq => cmp_hi == Ordering::Greater,
            _ => false,
        };
        if disjoint {
            return PartitionTruth::Disjoint;
        }
        let Some(nc) = cs.null_count else {
            return PartitionTruth::Partial;
        };
        let tautology = match op {
            BinaryOp::Eq => cmp_lo == Ordering::Equal && cmp_hi == Ordering::Equal,
            BinaryOp::NotEq => cmp_lo == Ordering::Less || cmp_hi == Ordering::Greater,
            BinaryOp::Lt => cmp_hi == Ordering::Greater,
            BinaryOp::LtEq => cmp_hi != Ordering::Less,
            BinaryOp::Gt => cmp_lo == Ordering::Less,
            BinaryOp::GtEq => cmp_lo != Ordering::Greater,
            _ => false,
        };
        if tautology {
            if nc == 0 {
                PartitionTruth::Tautology
            } else {
                PartitionTruth::TautologyOnNonNull(base_idx)
            }
        } else {
            PartitionTruth::Partial
        }
    }
}

#[stacksafe]
pub(crate) fn collect_filter_columns(
    expr: &Expr,
    spec: &TableScanSpec,
    intern_len: &mut impl FnMut(&str) -> usize,
    intern_flt: &mut impl FnMut(&str) -> usize,
) {
    if let Some((name, _)) = extract_length_call(expr, spec) {
        intern_len(name);
        return;
    }
    if let Some((name, dt)) = resolve_scan_col(expr, spec) {
        if matches!(dt, DataType::Utf8 | DataType::Binary) {
            intern_len(name);
        }
        intern_flt(name);
        return;
    }
    match expr {
        Expr::BinaryExpr { left, right, .. } => {
            collect_filter_columns(left, spec, intern_len, intern_flt);
            collect_filter_columns(right, spec, intern_len, intern_flt);
        }
        Expr::IsNull(inner) | Expr::IsNotNull(inner) | Expr::UnaryExpr { expr: inner, .. } => {
            collect_filter_columns(inner, spec, intern_len, intern_flt);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_filter_columns(expr, spec, intern_len, intern_flt);
            collect_filter_columns(low, spec, intern_len, intern_flt);
            collect_filter_columns(high, spec, intern_len, intern_flt);
        }
        Expr::InList { expr, list, .. } => {
            collect_filter_columns(expr, spec, intern_len, intern_flt);
            for item in list {
                collect_filter_columns(item, spec, intern_len, intern_flt);
            }
        }
        _ => {}
    }
}

#[inline]
fn combine_and(a: PartitionTruth, b: PartitionTruth) -> PartitionTruth {
    match (a, b) {
        (PartitionTruth::Disjoint, _) | (_, PartitionTruth::Disjoint) => PartitionTruth::Disjoint,
        (PartitionTruth::Tautology, other) | (other, PartitionTruth::Tautology) => other,
        (PartitionTruth::TautologyOnNonNull(x), PartitionTruth::TautologyOnNonNull(y))
            if x == y =>
        {
            PartitionTruth::TautologyOnNonNull(x)
        }
        _ => PartitionTruth::Partial,
    }
}

#[inline]
fn combine_or(a: PartitionTruth, b: PartitionTruth) -> PartitionTruth {
    match (a, b) {
        (PartitionTruth::Tautology, _) | (_, PartitionTruth::Tautology) => {
            PartitionTruth::Tautology
        }
        (PartitionTruth::Disjoint, other) | (other, PartitionTruth::Disjoint) => other,
        (PartitionTruth::TautologyOnNonNull(x), _) | (_, PartitionTruth::TautologyOnNonNull(x)) => {
            PartitionTruth::TautologyOnNonNull(x)
        }
        _ => PartitionTruth::Partial,
    }
}

#[inline]
fn is_ordering_cmp(op: BinaryOp) -> bool {
    matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    )
}

#[inline]
fn flip_cmp(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => return None,
    })
}

#[inline]
fn expr_as_i128(expr: &Expr) -> Option<i128> {
    let Expr::Literal(v) = expr else {
        return None;
    };
    match *v {
        ScalarValue::Int8(n) => Some(i128::from(n)),
        ScalarValue::Int16(n) => Some(i128::from(n)),
        ScalarValue::Int32(n) => Some(i128::from(n)),
        ScalarValue::Int64(n) => Some(i128::from(n)),
        ScalarValue::UInt8(n) => Some(i128::from(n)),
        ScalarValue::UInt16(n) => Some(i128::from(n)),
        ScalarValue::UInt32(n) => Some(i128::from(n)),
        ScalarValue::UInt64(n) => Some(i128::from(n)),
        _ => None,
    }
}

#[inline]
fn is_empty_bytes_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Utf8(s)) if s.is_empty()
    ) || matches!(
        expr,
        Expr::Literal(ScalarValue::Binary(b)) if b.is_empty()
    )
}

#[inline]
pub(crate) fn scalar_is_nan(v: &ScalarValue) -> bool {
    match *v {
        ScalarValue::Float32(f) => f.is_nan(),
        ScalarValue::Float64(f) => f.is_nan(),
        _ => false,
    }
}

fn tighten_val_bound(
    slot: &mut (Option<ScalarValue>, Option<ScalarValue>),
    op: BinaryOp,
    lit: &ScalarValue,
) {
    if lit.is_null() || scalar_is_nan(lit) {
        return;
    }
    let update_lo = |cur: &mut Option<ScalarValue>, cand: ScalarValue| match cur {
        Some(existing)
            if existing.data_type() == cand.data_type()
                && cand.sql_partial_cmp(existing) == Some(Ordering::Greater) =>
        {
            *existing = cand;
        }
        None => *cur = Some(cand),
        _ => {}
    };
    let update_hi = |cur: &mut Option<ScalarValue>, cand: ScalarValue| match cur {
        Some(existing)
            if existing.data_type() == cand.data_type()
                && cand.sql_partial_cmp(existing) == Some(Ordering::Less) =>
        {
            *existing = cand;
        }
        None => *cur = Some(cand),
        _ => {}
    };
    match op {
        BinaryOp::Eq => {
            update_lo(&mut slot.0, lit.clone());
            update_hi(&mut slot.1, lit.clone());
        }
        BinaryOp::GtEq => update_lo(&mut slot.0, lit.clone()),
        BinaryOp::Gt => update_lo(&mut slot.0, next_up_discrete_or_self(lit)),
        BinaryOp::LtEq => update_hi(&mut slot.1, lit.clone()),
        BinaryOp::Lt => update_hi(&mut slot.1, next_down_discrete_or_self(lit)),
        _ => {}
    }
}

fn next_up_discrete_or_self(v: &ScalarValue) -> ScalarValue {
    match *v {
        ScalarValue::Boolean(false) => ScalarValue::Boolean(true),
        ScalarValue::Int8(n) => ScalarValue::Int8(n.checked_add(1).unwrap_or(n)),
        ScalarValue::Int16(n) => ScalarValue::Int16(n.checked_add(1).unwrap_or(n)),
        ScalarValue::Int32(n) => ScalarValue::Int32(n.checked_add(1).unwrap_or(n)),
        ScalarValue::Int64(n) => ScalarValue::Int64(n.checked_add(1).unwrap_or(n)),
        ScalarValue::UInt8(n) => ScalarValue::UInt8(n.checked_add(1).unwrap_or(n)),
        ScalarValue::UInt16(n) => ScalarValue::UInt16(n.checked_add(1).unwrap_or(n)),
        ScalarValue::UInt32(n) => ScalarValue::UInt32(n.checked_add(1).unwrap_or(n)),
        ScalarValue::UInt64(n) => ScalarValue::UInt64(n.checked_add(1).unwrap_or(n)),
        ScalarValue::Date32(n) => ScalarValue::Date32(n.checked_add(1).unwrap_or(n)),
        ScalarValue::TimestampMicros(n) => {
            ScalarValue::TimestampMicros(n.checked_add(1).unwrap_or(n))
        }
        _ => v.clone(),
    }
}

fn next_down_discrete_or_self(v: &ScalarValue) -> ScalarValue {
    match *v {
        ScalarValue::Boolean(true) => ScalarValue::Boolean(false),
        ScalarValue::Int8(n) => ScalarValue::Int8(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::Int16(n) => ScalarValue::Int16(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::Int32(n) => ScalarValue::Int32(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::Int64(n) => ScalarValue::Int64(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::UInt8(n) => ScalarValue::UInt8(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::UInt16(n) => ScalarValue::UInt16(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::UInt32(n) => ScalarValue::UInt32(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::UInt64(n) => ScalarValue::UInt64(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::Date32(n) => ScalarValue::Date32(n.checked_sub(1).unwrap_or(n)),
        ScalarValue::TimestampMicros(n) => {
            ScalarValue::TimestampMicros(n.checked_sub(1).unwrap_or(n))
        }
        _ => v.clone(),
    }
}

#[inline]
fn cmp_i128_disjoint(lo: i128, hi: i128, op: BinaryOp, lit: i128) -> bool {
    match op {
        BinaryOp::Eq => lit < lo || lit > hi,
        BinaryOp::NotEq => lo == hi && lo == lit,
        BinaryOp::Lt => lit <= lo,
        BinaryOp::LtEq => lit < lo,
        BinaryOp::Gt => lit >= hi,
        BinaryOp::GtEq => lit > hi,
        _ => false,
    }
}

#[inline]
fn cmp_i128_tautology(lo: i128, hi: i128, op: BinaryOp, lit: i128) -> bool {
    match op {
        BinaryOp::Eq => lo == hi && lo == lit,
        BinaryOp::NotEq => lit < lo || lit > hi,
        BinaryOp::Lt => hi < lit,
        BinaryOp::LtEq => hi <= lit,
        BinaryOp::Gt => lo > lit,
        BinaryOp::GtEq => lo >= lit,
        _ => false,
    }
}

fn tighten_range_for_cmp(op: BinaryOp, lit: i128) -> Option<(u32, u32)> {
    Some(match op {
        BinaryOp::Eq => {
            if lit < 0 || lit > i128::from(u32::MAX) {
                (1, 0)
            } else {
                let v = lit as u32;
                (v, v)
            }
        }
        BinaryOp::GtEq => {
            if lit > i128::from(u32::MAX) {
                (1, 0)
            } else {
                (lit.max(0) as u32, u32::MAX)
            }
        }
        BinaryOp::Gt => {
            let lo = lit.saturating_add(1);
            if lo > i128::from(u32::MAX) {
                (1, 0)
            } else {
                (lo.max(0) as u32, u32::MAX)
            }
        }
        BinaryOp::LtEq => {
            if lit < 0 {
                (1, 0)
            } else {
                (0, lit.min(i128::from(u32::MAX)) as u32)
            }
        }
        BinaryOp::Lt => {
            let hi = lit.saturating_sub(1);
            if hi < 0 {
                (1, 0)
            } else {
                (0, hi.min(i128::from(u32::MAX)) as u32)
            }
        }
        BinaryOp::NotEq => return None,
        _ => return None,
    })
}

fn tighten_range_for_empty_cmp(op: BinaryOp) -> Option<(u32, u32)> {
    Some(match op {
        BinaryOp::Eq | BinaryOp::LtEq => (0, 0),
        BinaryOp::NotEq | BinaryOp::Gt => (1, u32::MAX),
        BinaryOp::Lt => (1, 0),
        BinaryOp::GtEq => (0, u32::MAX),
        _ => return None,
    })
}
