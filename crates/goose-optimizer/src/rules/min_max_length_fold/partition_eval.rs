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

//! Partition-level filter truth evaluation (backed by [`goose_function::eval_expr_range_with`]
//! and [`goose_function::stats::ColumnStats::to_data_range`]) and length/value bound tightening
//! for [`crate::rules::MinMaxLengthFold`].

use std::cmp::Ordering;
use std::collections::HashSet;

use goose_function::eval_expr_range_with;
use goose_function::stats::ColumnStats;
use goose_function::stats::DataRange;
use goose_function::stats::column_length_to_range;
use goose_function::stats::nullability_range;
use goose_function::stats::range_is_always_true;
use goose_function::stats::range_without_nulls;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::transform_expr_up_infallible;
use stacksafe::stacksafe;

use crate::rules::min_max_length_fold::LenMetric;
use crate::rules::min_max_length_fold::extract_length_call;
use crate::rules::min_max_length_fold::resolve_scan_col;
use crate::rules::min_max_length_fold::resolve_scan_col_with_index;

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

#[derive(Clone, Copy)]
enum EvalSlot {
    Base {
        base_idx: usize,
        flt_idx: Option<usize>,
    },
    Length {
        base_idx: Option<usize>,
        len_idx: usize,
        metric: LenMetric,
    },
    Nullability {
        base_idx: usize,
        len_idx: Option<usize>,
        flt_idx: Option<usize>,
    },
}

impl EvalSlot {
    fn base_idx(self) -> Option<usize> {
        match self {
            Self::Base { base_idx, .. } | Self::Nullability { base_idx, .. } => Some(base_idx),
            Self::Length { base_idx, .. } => base_idx,
        }
    }
}

pub(crate) struct PartitionEvalCtx<'a> {
    spec: &'a TableScanSpec,
    len_cols: &'a [String],
    flt_cols: &'a [String],
    len_base_indices: Vec<Option<usize>>,
    flt_base_indices: Vec<Option<usize>>,
    eval_schema: Schema,
    slots: Vec<EvalSlot>,
    byte_len_fields: Vec<Field>,
    char_len_fields: Vec<Field>,
    null_fields: Vec<Option<Field>>,
}

impl<'a> PartitionEvalCtx<'a> {
    pub(crate) fn new(
        spec: &'a TableScanSpec,
        len_cols: &'a [String],
        flt_cols: &'a [String],
    ) -> Self {
        let len_base_indices: Vec<Option<usize>> =
            len_cols.iter().map(|c| spec.schema.index_of(c)).collect();
        let flt_base_indices: Vec<Option<usize>> =
            flt_cols.iter().map(|c| spec.schema.index_of(c)).collect();

        let base_len = spec.schema.len();
        let mut fields = spec.schema.fields.to_vec();
        let mut slots: Vec<EvalSlot> = (0..base_len)
            .map(|base_idx| {
                let name = &spec.schema.fields[base_idx].name;
                EvalSlot::Base {
                    base_idx,
                    flt_idx: flt_cols.iter().position(|c| c == name),
                }
            })
            .collect();

        let mut byte_len_fields = Vec::with_capacity(len_cols.len());
        let mut char_len_fields = Vec::with_capacity(len_cols.len());
        for (len_idx, &base_idx) in len_base_indices.iter().enumerate() {
            let byte_f = Field::new(format!("__goose_byte_len_{len_idx}"), DataType::Int32, true)
                .with_id(next_column_id());
            fields.push(byte_f.clone());
            slots.push(EvalSlot::Length {
                base_idx,
                len_idx,
                metric: LenMetric::Byte,
            });
            byte_len_fields.push(byte_f);

            let char_f = Field::new(format!("__goose_char_len_{len_idx}"), DataType::Int32, true)
                .with_id(next_column_id());
            fields.push(char_f.clone());
            slots.push(EvalSlot::Length {
                base_idx,
                len_idx,
                metric: LenMetric::Char,
            });
            char_len_fields.push(char_f);
        }

        let mut null_fields = vec![None; base_len];
        for (base_idx, slot) in null_fields.iter_mut().enumerate() {
            let name = &spec.schema.fields[base_idx].name;
            let len_idx = len_cols.iter().position(|c| c == name);
            let flt_idx = flt_cols.iter().position(|c| c == name);
            if len_idx.is_some() || flt_idx.is_some() {
                let f = Field::new(format!("__goose_null_{base_idx}"), DataType::Boolean, true)
                    .with_id(next_column_id());
                fields.push(f.clone());
                slots.push(EvalSlot::Nullability {
                    base_idx,
                    len_idx,
                    flt_idx,
                });
                *slot = Some(f);
            }
        }

        Self {
            spec,
            len_cols,
            flt_cols,
            len_base_indices,
            flt_base_indices,
            eval_schema: Schema::new(fields),
            slots,
            byte_len_fields,
            char_len_fields,
            null_fields,
        }
    }

    fn len_col_index(&self, name: &str) -> Option<usize> {
        self.len_cols.iter().position(|c| c == name)
    }

    fn flt_col_index(&self, name: &str) -> Option<usize> {
        self.flt_cols.iter().position(|c| c == name)
    }

    fn slot_range(
        &self,
        slot_idx: usize,
        part: &PartitionLengthSummary,
        assume_non_null: Option<usize>,
    ) -> Option<DataRange> {
        let slot = *self.slots.get(slot_idx)?;
        let raw = match slot {
            EvalSlot::Base { base_idx, flt_idx } => {
                let cs = part.filter_stats.get(flt_idx?)?.as_ref()?;
                let dt = &self.spec.schema.fields.get(base_idx)?.data_type;
                ColumnStats::from_ir(cs).to_partition_range(dt, part.num_rows)?
            }
            EvalSlot::Length {
                len_idx, metric, ..
            } => {
                let ls = part.length_stats.get(len_idx).copied().flatten()?;
                column_length_to_range(&ls, metric == LenMetric::Byte, part.num_rows)?
            }
            EvalSlot::Nullability {
                len_idx, flt_idx, ..
            } => {
                if let Some(ls) = len_idx
                    .and_then(|i| part.length_stats.get(i).copied().flatten())
                    .filter(|s| s.exact)
                {
                    let has_non_null = ls.has_non_null && ls.null_count < part.num_rows;
                    nullability_range(has_non_null, ls.null_count > 0)
                } else {
                    let nc = flt_idx
                        .and_then(|i| part.filter_stats.get(i)?.as_ref())
                        .and_then(|cs| cs.null_count)
                        .filter(|&nc| nc <= part.num_rows)?;
                    nullability_range(nc < part.num_rows, nc > 0)
                }
            }
        };
        if assume_non_null.is_some() && slot.base_idx() == assume_non_null {
            range_without_nulls(&raw)
        } else {
            Some(raw)
        }
    }

    /// Rewrites `LENGTH`/`OCTET_LENGTH`, exact empty-string comparisons, and direct scan-column
    /// `IS [NOT] NULL` tests onto virtual fields in `self.eval_schema` so a single
    /// [`eval_expr_range_with`] pass handles value, length, and nullability statistics uniformly.
    fn lower_for_range_eval(&self, expr: &Expr, part: &PartitionLengthSummary) -> Expr {
        transform_expr_up_infallible(expr.clone(), &mut |e| {
            if let Some((name, metric)) = extract_length_call(&e, self.spec)
                && let Some(len_idx) = self.len_col_index(name)
            {
                let field = match metric {
                    LenMetric::Byte => &self.byte_len_fields[len_idx],
                    LenMetric::Char => &self.char_len_fields[len_idx],
                };
                return Transformed::yes(col_ref(field));
            }
            match &e {
                Expr::IsNull(inner) => {
                    if let Some((base_idx, _, _)) = resolve_scan_col_with_index(inner, self.spec)
                        && let Some(field) = &self.null_fields[base_idx]
                    {
                        return Transformed::yes(Expr::IsNull(Box::new(col_ref(field))));
                    }
                }
                Expr::IsNotNull(inner) => {
                    if let Some((base_idx, _, _)) = resolve_scan_col_with_index(inner, self.spec)
                        && let Some(field) = &self.null_fields[base_idx]
                    {
                        return Transformed::yes(Expr::IsNotNull(Box::new(col_ref(field))));
                    }
                }
                Expr::BinaryExpr {
                    left, op, right, ..
                } => {
                    if let Some((len_idx, cmp_op)) = self.match_empty_string_cmp(left, *op, right)
                        && part
                            .length_stats
                            .get(len_idx)
                            .copied()
                            .flatten()
                            .is_some_and(|ls| ls.exact)
                    {
                        let mapped_op = match cmp_op {
                            BinaryOp::Eq | BinaryOp::LtEq => BinaryOp::Eq,
                            BinaryOp::NotEq | BinaryOp::Gt => BinaryOp::Gt,
                            BinaryOp::GtEq => BinaryOp::GtEq,
                            BinaryOp::Lt => BinaryOp::Lt,
                            _ => return Transformed::no(e),
                        };
                        return Transformed::yes(Expr::BinaryExpr {
                            left: Box::new(col_ref(&self.byte_len_fields[len_idx])),
                            op: mapped_op,
                            right: Box::new(Expr::Literal(ScalarValue::Int32(0))),
                            data_type: DataType::Boolean,
                        });
                    }
                }
                _ => {}
            }
            Transformed::no(e)
        })
        .data
    }

    pub(crate) fn eval_partition_filters(
        &self,
        part: &PartitionLengthSummary,
        filters: &[Expr],
    ) -> PartitionFilterOutcome {
        let n_len = self.len_cols.len();
        let n_flt = self.flt_cols.len();
        let mut all_taut = true;
        let mut non_null_len_taut = vec![true; n_len];
        let mut non_null_flt_taut = vec![true; n_flt];
        let mut byte_bounds = vec![(0u32, u32::MAX); n_len];
        let mut char_bounds = vec![(0u32, u32::MAX); n_len];
        let mut val_bounds: Vec<(Option<ScalarValue>, Option<ScalarValue>)> =
            vec![(None, None); n_flt];

        for atom in filters {
            self.tighten_from_atom(atom, &mut byte_bounds, &mut char_bounds, &mut val_bounds);
            let lowered = self.lower_for_range_eval(atom, part);
            let range = eval_expr_range_with(&lowered, &self.eval_schema, &|slot| {
                self.slot_range(slot, part, None)
            });
            if range
                .as_ref()
                .is_some_and(DataRange::is_always_false_or_null)
            {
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
            if range.as_ref().is_some_and(range_is_always_true) {
                continue;
            }
            all_taut = false;

            // Collect base columns referenced by `lowered` so only candidate targets whose
            // non-null assumption can actually affect `lowered` are re-evaluated.
            let mut ref_ids = HashSet::<ColumnId>::new();
            lowered.referenced_column_ids(&mut ref_ids);
            let ref_bases: Vec<usize> = ref_ids
                .into_iter()
                .filter_map(|id| self.eval_schema.index_of_id(id))
                .filter_map(|slot| self.slots.get(slot)?.base_idx())
                .collect();

            let mut checked: Vec<(usize, bool)> = Vec::new();
            let mut check_target = |base_idx: Option<usize>| -> bool {
                let Some(base_idx) = base_idx else {
                    return false;
                };
                if !ref_bases.contains(&base_idx) {
                    return false;
                }
                if let Some(&(_, ok)) = checked.iter().find(|&&(b, _)| b == base_idx) {
                    return ok;
                }
                let ok = eval_expr_range_with(&lowered, &self.eval_schema, &|slot| {
                    self.slot_range(slot, part, Some(base_idx))
                })
                .as_ref()
                .is_some_and(range_is_always_true);
                checked.push((base_idx, ok));
                ok
            };

            for (flag, &base) in non_null_len_taut.iter_mut().zip(&self.len_base_indices) {
                if *flag && !check_target(base) {
                    *flag = false;
                }
            }
            for (flag, &base) in non_null_flt_taut.iter_mut().zip(&self.flt_base_indices) {
                if *flag && !check_target(base) {
                    *flag = false;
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
                } else if let Some((flt_idx, cmp_op, lit)) = self.match_col_cmp(left, *op, right) {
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
    ) -> Option<(usize, BinaryOp, &'b ScalarValue)> {
        if !is_ordering_cmp(op) {
            return None;
        }
        if let Some((_, name, _)) = resolve_scan_col_with_index(left, self.spec)
            && let Expr::Literal(v) = right
        {
            return Some((self.flt_col_index(name)?, op, v));
        }
        if let Some((_, name, _)) = resolve_scan_col_with_index(right, self.spec)
            && let Expr::Literal(v) = left
        {
            return Some((self.flt_col_index(name)?, flip_cmp(op)?, v));
        }
        None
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
        Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::UnaryExpr { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::TryCast { expr: inner, .. } => {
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
        Expr::ScalarFunction { args, .. } => {
            for arg in args {
                collect_filter_columns(arg, spec, intern_len, intern_flt);
            }
        }
        _ => {}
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
