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

//! Portable `.goose` page zone-map pruning, offsets-only predicate checks, and encoded-domain
//! PFOR / FSST predicate evaluation (zero internal `goose-*` dependencies).

use exn::Result;

use crate::FormatError;
use crate::fsst::FsstTable;
use crate::fsst::eval_fsst_eq_words;
use crate::fsst::eval_fsst_prefix_words;
use crate::fsst::literal_like_prefix;
use crate::length_stats::LengthRange;
use crate::paged::BitSlice;
use crate::paged::FlCmp;
use crate::paged::FlPredicate;
use crate::paged::IntKind;
use crate::paged::PageEntry;
use crate::paged::PageMinMax;
use crate::paged::PforPage;
use crate::paged::SelectionWords;
use crate::paged::eval_pfor_predicate_words;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;
use crate::schema::micros_to_nanos;
use crate::schema::micros_to_nanos_i128;

/// Portable comparison operator mirrored from SQL/IR binary comparisons.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatCmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl FormatCmpOp {
    #[inline]
    pub const fn to_fl_cmp(self) -> FlCmp {
        match self {
            Self::Eq => FlCmp::Eq,
            Self::NotEq => FlCmp::NotEq,
            Self::Lt => FlCmp::Lt,
            Self::LtEq => FlCmp::LtEq,
            Self::Gt => FlCmp::Gt,
            Self::GtEq => FlCmp::GtEq,
        }
    }
}

/// Borrowed literal scalar used by portable `.goose` pruning and encoded-domain evaluators.
#[derive(Clone, Copy, Debug)]
pub enum FormatScalarRef<'a> {
    Null,
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Date32(i32),
    TimestampMicros(i64),
    Decimal128(i128, u8, i8),
    Utf8(&'a str),
    Binary(&'a [u8]),
    Other,
}

impl FormatScalarRef<'_> {
    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

/// Borrowed runtime-filter descriptor used for page zone-map pruning.
#[derive(Clone, Copy, Debug)]
pub enum FormatRuntimeFilter<'a> {
    Empty,
    Int {
        min: i64,
        max: i64,
        is_int64_width: bool,
        is_timestamp_micros: bool,
        decimal_scale: Option<i8>,
        sorted_keys: Option<&'a [i64]>,
    },
    Utf8 {
        min: &'a str,
        max: &'a str,
    },
    Range {
        low: FormatScalarRef<'a>,
        high: FormatScalarRef<'a>,
    },
    Other,
}

/// Borrowed predicate translated from engine `EarlyPredicate` for `.goose` format pruning and
/// encoded-domain filtering.
#[derive(Clone, Debug)]
pub enum FormatPredicate<'a> {
    IsNull,
    IsNotNull,
    Cmp {
        op: FormatCmpOp,
        lit: FormatScalarRef<'a>,
    },
    Between {
        low: FormatScalarRef<'a>,
        high: FormatScalarRef<'a>,
    },
    InSet(Vec<FormatScalarRef<'a>>),
    Like(&'a str),
    NotLike(&'a str),
    Runtime(FormatRuntimeFilter<'a>),
    /// Non-comparison or distinct predicate that may select NULL rows (`is_null_rejecting = false`)
    /// or rejects NULLs (`is_null_rejecting = true`).
    Opaque {
        rejects_nulls: bool,
    },
}

/// Returns `true` when every predicate evaluates to false on NULL, so NULL rows can never match.
pub fn predicates_reject_nulls(preds: &[FormatPredicate<'_>]) -> bool {
    !preds.is_empty()
        && preds.iter().all(|p| match p {
            FormatPredicate::IsNull => false,
            FormatPredicate::Opaque { rejects_nulls } => *rejects_nulls,
            FormatPredicate::IsNotNull
            | FormatPredicate::Cmp { .. }
            | FormatPredicate::Between { .. }
            | FormatPredicate::InSet(_)
            | FormatPredicate::Like(_)
            | FormatPredicate::NotLike(_)
            | FormatPredicate::Runtime(_) => true,
        })
}

#[inline]
fn is_empty_bytes_lit(lit: FormatScalarRef<'_>, is_utf8: bool) -> bool {
    match (is_utf8, lit) {
        (true, FormatScalarRef::Utf8(s)) => s.is_empty(),
        (false, FormatScalarRef::Binary(b)) => b.is_empty(),
        _ => false,
    }
}

/// Returns `true` when every predicate in `preds` can be evaluated strictly from a `GOF1`
/// offsets block without reading or decompressing variable-width payload pages.
pub fn predicates_supported_by_offsets(preds: &[FormatPredicate<'_>], field: &GooseField) -> bool {
    let is_utf8 = match (field.physical_type, &field.logical_type) {
        (PhysicalType::Binary, GooseLogicalType::Utf8) => true,
        (PhysicalType::Binary, GooseLogicalType::None) => false,
        _ => return false,
    };
    !preds.is_empty()
        && preds.iter().all(|pred| match pred {
            FormatPredicate::IsNull | FormatPredicate::IsNotNull => true,
            FormatPredicate::Cmp { lit, .. } => is_empty_bytes_lit(*lit, is_utf8),
            FormatPredicate::InSet(vals) => {
                !vals.is_empty()
                    && vals
                        .iter()
                        .all(|v| v.is_null() || is_empty_bytes_lit(*v, is_utf8))
            }
            _ => false,
        })
}

#[inline]
fn scalar_as_i64(s: FormatScalarRef<'_>, field: &GooseField) -> Option<i64> {
    let is_ts = matches!(field.logical_type, GooseLogicalType::Timestamp { .. });
    match (s, is_ts) {
        (FormatScalarRef::TimestampMicros(v), true) => micros_to_nanos(v).ok(),
        (FormatScalarRef::TimestampMicros(_), false) | (_, true) => None,
        (FormatScalarRef::Int8(v), false) => Some(i64::from(v)),
        (FormatScalarRef::Int16(v), false) => Some(i64::from(v)),
        (FormatScalarRef::Int32(v) | FormatScalarRef::Date32(v), false) => Some(i64::from(v)),
        (FormatScalarRef::Int64(v), false) => Some(v),
        (FormatScalarRef::UInt8(v), false) => Some(i64::from(v)),
        (FormatScalarRef::UInt16(v), false) => Some(i64::from(v)),
        (FormatScalarRef::UInt32(v), false) => Some(i64::from(v)),
        _ => None,
    }
}

#[inline]
fn scalar_as_f64(s: FormatScalarRef<'_>) -> Option<f64> {
    match s {
        FormatScalarRef::Float32(v) if !v.is_nan() => Some(f64::from(v)),
        FormatScalarRef::Float64(v) if !v.is_nan() => Some(v),
        _ => None,
    }
}

#[inline]
fn cmp_range_pruned<T: PartialOrd>(lo: T, hi: T, op: FormatCmpOp, lit: T) -> bool {
    match op {
        FormatCmpOp::Eq => lit < lo || lit > hi,
        FormatCmpOp::NotEq => lo == hi && lo == lit,
        FormatCmpOp::Lt => lo >= lit,
        FormatCmpOp::LtEq => lo > lit,
        FormatCmpOp::Gt => hi <= lit,
        FormatCmpOp::GtEq => hi < lit,
    }
}

#[inline]
fn sparse_keys_exclude(keys: &[i64], lo: i64, hi: i64) -> bool {
    if lo > hi {
        return true;
    }
    let idx = keys.partition_point(|&k| k < lo);
    idx >= keys.len() || keys[idx] > hi
}

fn single_pred_prunes_page(
    entry: &PageEntry,
    field: &GooseField,
    pred: &FormatPredicate<'_>,
) -> bool {
    let all_null = entry.null_count == entry.num_rows;
    let col_dec_scale = match field.logical_type {
        GooseLogicalType::Decimal { scale, .. } => Some(scale),
        _ => None,
    };
    let is_ts = matches!(field.logical_type, GooseLogicalType::Timestamp { .. });
    match pred {
        FormatPredicate::IsNull => entry.null_count == 0,
        FormatPredicate::IsNotNull => all_null,
        FormatPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            match (&entry.min_max, *lit) {
                (PageMinMax::I64(lo, hi), s) if col_dec_scale.is_none() => {
                    scalar_as_i64(s, field).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::U64(lo, hi), FormatScalarRef::UInt64(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, v)
                }
                (PageMinMax::I128(lo, hi), FormatScalarRef::Decimal128(v, _, s))
                    if col_dec_scale == Some(s) =>
                {
                    cmp_range_pruned(*lo, *hi, *op, v)
                }
                (PageMinMax::I128(lo, hi), FormatScalarRef::TimestampMicros(v)) if is_ts => {
                    cmp_range_pruned(*lo, *hi, *op, micros_to_nanos_i128(v))
                }
                (PageMinMax::F64(lo, hi), s) => {
                    scalar_as_f64(s).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::Bool(lo, hi), FormatScalarRef::Boolean(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, v)
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    FormatScalarRef::Utf8(s),
                ) if *truncated_flags == 0 => {
                    cmp_range_pruned(lo.as_slice(), hi.as_slice(), *op, s.as_bytes())
                }
                _ => false,
            }
        }
        FormatPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            match (&entry.min_max, *low, *high) {
                (PageMinMax::I64(lo, hi), a, b) if col_dec_scale.is_none() => {
                    match (scalar_as_i64(a, field), scalar_as_i64(b, field)) {
                        (Some(al), Some(bh)) => *hi < al || *lo > bh,
                        _ => false,
                    }
                }
                (
                    PageMinMax::U64(lo, hi),
                    FormatScalarRef::UInt64(al),
                    FormatScalarRef::UInt64(bh),
                ) => *hi < al || *lo > bh,
                (
                    PageMinMax::I128(lo, hi),
                    FormatScalarRef::Decimal128(al, _, sl),
                    FormatScalarRef::Decimal128(bh, _, sh),
                ) if col_dec_scale == Some(sl) && col_dec_scale == Some(sh) => *hi < al || *lo > bh,
                (
                    PageMinMax::I128(lo, hi),
                    FormatScalarRef::TimestampMicros(al),
                    FormatScalarRef::TimestampMicros(bh),
                ) if is_ts => *hi < micros_to_nanos_i128(al) || *lo > micros_to_nanos_i128(bh),
                (PageMinMax::F64(lo, hi), a, b) => scalar_as_f64(a)
                    .zip(scalar_as_f64(b))
                    .is_some_and(|(al, bh)| *hi < al || *lo > bh),
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    FormatScalarRef::Utf8(al),
                    FormatScalarRef::Utf8(bh),
                ) if *truncated_flags == 0 => {
                    hi.as_slice() < al.as_bytes() || lo.as_slice() > bh.as_bytes()
                }
                _ => false,
            }
        }
        FormatPredicate::InSet(values) => {
            all_null
                || values.is_empty()
                || values.iter().all(|v| {
                    single_pred_prunes_page(
                        entry,
                        field,
                        &FormatPredicate::Cmp {
                            op: FormatCmpOp::Eq,
                            lit: *v,
                        },
                    )
                })
        }
        FormatPredicate::Like(pattern) => {
            if all_null {
                return true;
            }
            if let (
                PageMinMax::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                },
                Some(prefix),
            ) = (&entry.min_max, literal_like_prefix(pattern))
                && !prefix.is_empty()
                && *truncated_flags == 0
            {
                if hi.as_slice() < prefix {
                    return true;
                }
                let mut upper = prefix.to_vec();
                while let Some(&last) = upper.last() {
                    if last < 0xFF {
                        *upper.last_mut().unwrap() = last + 1;
                        return lo.as_slice() >= upper.as_slice();
                    }
                    upper.pop();
                }
            }
            false
        }
        FormatPredicate::NotLike(_) => all_null,
        FormatPredicate::Runtime(rf) => runtime_filter_prunes_page(entry, field, *rf),
        FormatPredicate::Opaque { .. } => false,
    }
}

fn runtime_filter_prunes_page(
    entry: &PageEntry,
    field: &GooseField,
    rf: FormatRuntimeFilter<'_>,
) -> bool {
    if entry.null_count == entry.num_rows {
        return true;
    }
    let col_dec_scale = match field.logical_type {
        GooseLogicalType::Decimal { scale, .. } => Some(scale),
        _ => None,
    };
    let col_is_ts = matches!(field.logical_type, GooseLogicalType::Timestamp { .. });
    match (&entry.min_max, rf) {
        (_, FormatRuntimeFilter::Empty) => true,
        (
            PageMinMax::I64(lo, hi),
            FormatRuntimeFilter::Int {
                min,
                max,
                is_int64_width,
                is_timestamp_micros,
                decimal_scale,
                sorted_keys,
            },
        ) => {
            if let Some(keys) = sorted_keys
                && sparse_keys_exclude(keys, *lo, *hi)
            {
                return true;
            }
            if col_is_ts && is_timestamp_micros && is_int64_width {
                match (micros_to_nanos(min).ok(), micros_to_nanos(max).ok()) {
                    (Some(min_ns), Some(max_ns)) => *hi < min_ns || *lo > max_ns,
                    _ => false,
                }
            } else if col_dec_scale.is_none()
                && !col_is_ts
                && decimal_scale.is_none()
                && !is_timestamp_micros
            {
                *hi < min || *lo > max
            } else {
                false
            }
        }
        (
            PageMinMax::I128(lo, hi),
            FormatRuntimeFilter::Int {
                min,
                max,
                is_int64_width,
                is_timestamp_micros,
                decimal_scale,
                ..
            },
        ) => {
            if col_is_ts && is_timestamp_micros && is_int64_width {
                *hi < micros_to_nanos_i128(min) || *lo > micros_to_nanos_i128(max)
            } else if col_dec_scale.is_some() && col_dec_scale == decimal_scale {
                *hi < i128::from(min) || *lo > i128::from(max)
            } else {
                false
            }
        }
        (
            PageMinMax::Bytes {
                lo,
                hi,
                truncated_flags,
            },
            FormatRuntimeFilter::Utf8 { min, max },
        ) if *truncated_flags == 0 => {
            hi.as_slice() < min.as_bytes() || lo.as_slice() > max.as_bytes()
        }
        (_, FormatRuntimeFilter::Range { low, high }) => {
            single_pred_prunes_page(entry, field, &FormatPredicate::Between { low, high })
        }
        _ => false,
    }
}

#[inline]
fn scalar_as_length_i128(s: FormatScalarRef<'_>) -> Option<i128> {
    Some(match s {
        FormatScalarRef::Int8(v) => i128::from(v),
        FormatScalarRef::Int16(v) => i128::from(v),
        FormatScalarRef::Int32(v) => i128::from(v),
        FormatScalarRef::Int64(v) => i128::from(v),
        FormatScalarRef::UInt8(v) => i128::from(v),
        FormatScalarRef::UInt16(v) => i128::from(v),
        FormatScalarRef::UInt32(v) => i128::from(v),
        FormatScalarRef::UInt64(v) => i128::from(v),
        _ => return None,
    })
}

fn single_pred_prunes_length_range(
    range: LengthRange,
    null_count: u64,
    num_rows: u64,
    char_length: bool,
    pred: &FormatPredicate<'_>,
) -> bool {
    let all_null = null_count == num_rows;
    match pred {
        FormatPredicate::IsNull => null_count == 0,
        FormatPredicate::IsNotNull => all_null,
        FormatPredicate::Opaque { rejects_nulls } => *rejects_nulls && all_null,
        FormatPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            if !range.exact || !range.has_non_null {
                return false;
            }
            let (lo, hi) = if char_length {
                (
                    i128::from(range.min_char_len),
                    i128::from(range.max_char_len),
                )
            } else {
                (
                    i128::from(range.min_byte_len),
                    i128::from(range.max_byte_len),
                )
            };
            scalar_as_length_i128(*lit).is_some_and(|v| cmp_range_pruned(lo, hi, *op, v))
        }
        FormatPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            if !range.exact || !range.has_non_null {
                return false;
            }
            let (lo, hi) = if char_length {
                (
                    i128::from(range.min_char_len),
                    i128::from(range.max_char_len),
                )
            } else {
                (
                    i128::from(range.min_byte_len),
                    i128::from(range.max_byte_len),
                )
            };
            scalar_as_length_i128(*low)
                .zip(scalar_as_length_i128(*high))
                .is_some_and(|(al, bh)| hi < al || lo > bh)
        }
        FormatPredicate::InSet(values) => {
            all_null
                || values.is_empty()
                || values.iter().all(|v| {
                    single_pred_prunes_length_range(
                        range,
                        null_count,
                        num_rows,
                        char_length,
                        &FormatPredicate::Cmp {
                            op: FormatCmpOp::Eq,
                            lit: *v,
                        },
                    )
                })
        }
        FormatPredicate::Runtime(rf) => {
            if all_null {
                return true;
            }
            if !range.exact || !range.has_non_null {
                return matches!(rf, FormatRuntimeFilter::Empty);
            }
            let (lo, hi) = if char_length {
                (
                    i128::from(range.min_char_len),
                    i128::from(range.max_char_len),
                )
            } else {
                (
                    i128::from(range.min_byte_len),
                    i128::from(range.max_byte_len),
                )
            };
            match rf {
                FormatRuntimeFilter::Empty => true,
                FormatRuntimeFilter::Int {
                    min,
                    max,
                    is_timestamp_micros: false,
                    decimal_scale: None,
                    sorted_keys,
                    ..
                } => {
                    if hi < i128::from(*min) || lo > i128::from(*max) {
                        return true;
                    }
                    sorted_keys.is_some_and(|keys| {
                        let lo64 = i64::try_from(lo).unwrap_or(i64::MAX);
                        let hi64 = i64::try_from(hi).unwrap_or(i64::MAX);
                        sparse_keys_exclude(keys, lo64, hi64)
                    })
                }
                FormatRuntimeFilter::Range { low, high } => single_pred_prunes_length_range(
                    range,
                    null_count,
                    num_rows,
                    char_length,
                    &FormatPredicate::Between {
                        low: *low,
                        high: *high,
                    },
                ),
                _ => false,
            }
        }
        FormatPredicate::Like(_) | FormatPredicate::NotLike(_) => all_null,
    }
}

/// Returns `true` when `preds` over a `ByteLen` (`char_length == false`) or `CharLen`
/// (`char_length == true`) sub-column prove that zero rows in a stripe or page with `range`
/// can match. Conservative (`false`) whenever `range.exact` is `false`.
pub fn length_range_pruned_by_predicates(
    range: LengthRange,
    null_count: u64,
    num_rows: u64,
    char_length: bool,
    preds: &[FormatPredicate<'_>],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_length_range(range, null_count, num_rows, char_length, p))
}

/// Returns `true` when `preds` over a `ByteLen`/`CharLen` sub-column prove zero rows in `entry`
/// can match. Falls back cleanly to `null_count` checks when `entry.length_range` is `None`.
pub fn page_pruned_by_length_predicates(
    entry: &PageEntry,
    char_length: bool,
    preds: &[FormatPredicate<'_>],
) -> bool {
    if let Some(range) = entry.length_range {
        return length_range_pruned_by_predicates(
            range,
            u64::from(entry.null_count),
            u64::from(entry.num_rows),
            char_length,
            preds,
        );
    }
    let all_null = entry.null_count == entry.num_rows;
    preds.iter().any(|p| match p {
        FormatPredicate::IsNull => entry.null_count == 0,
        FormatPredicate::IsNotNull => all_null,
        FormatPredicate::Opaque { rejects_nulls } => *rejects_nulls && all_null,
        _ => all_null,
    })
}

fn single_pred_prunes_empty_string_by_length(
    range: LengthRange,
    null_count: u64,
    num_rows: u64,
    pred: &FormatPredicate<'_>,
) -> bool {
    if !range.exact {
        return false;
    }
    let all_null = null_count == num_rows;
    match pred {
        FormatPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            let is_empty_lit = matches!(
                lit,
                FormatScalarRef::Utf8("") | FormatScalarRef::Binary(b"")
            );
            if !is_empty_lit || !range.has_non_null {
                return false;
            }
            match op {
                FormatCmpOp::Eq | FormatCmpOp::LtEq => range.min_byte_len > 0,
                FormatCmpOp::Lt => true,
                FormatCmpOp::NotEq | FormatCmpOp::Gt => range.max_byte_len == 0,
                FormatCmpOp::GtEq => false,
            }
        }
        FormatPredicate::InSet(vals) => {
            !vals.is_empty()
                && vals.iter().all(|v| {
                    single_pred_prunes_empty_string_by_length(
                        range,
                        null_count,
                        num_rows,
                        &FormatPredicate::Cmp {
                            op: FormatCmpOp::Eq,
                            lit: *v,
                        },
                    )
                })
        }
        FormatPredicate::Like("") => all_null || (range.has_non_null && range.min_byte_len > 0),
        FormatPredicate::NotLike("") => all_null || (range.has_non_null && range.max_byte_len == 0),
        _ => false,
    }
}

/// Returns `true` when `preds` on a `Full` `Utf8`/`Binary` column (such as `= ''`, `<> ''`,
/// `> ''`) can be refuted solely from exact persisted `range` (even when lexicographic
/// `PageMinMax::Bytes` bounds are truncated past 64 bytes).
pub fn empty_string_pruned_by_length_range(
    range: LengthRange,
    null_count: u64,
    num_rows: u64,
    preds: &[FormatPredicate<'_>],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_empty_string_by_length(range, null_count, num_rows, p))
}

/// Returns `true` when page zone-map bounds prove no row in `entry` can satisfy all `preds`.
pub fn page_pruned_by_predicates(
    entry: &PageEntry,
    field: &GooseField,
    preds: &[FormatPredicate<'_>],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_page(entry, field, p))
        || entry.length_range.is_some_and(|range| {
            empty_string_pruned_by_length_range(
                range,
                u64::from(entry.null_count),
                u64::from(entry.num_rows),
                preds,
            )
        })
}

// =============================================================================
// Encoded-domain PFOR & FSST predicate evaluators
// =============================================================================

fn stored_pfor_literal(kind: IntKind, lit: FormatScalarRef<'_>) -> Option<i64> {
    match (kind, lit) {
        (IntKind::Int8, FormatScalarRef::Int8(v)) => Some(i64::from(v)),
        (IntKind::Int16, FormatScalarRef::Int16(v)) => Some(i64::from(v)),
        (IntKind::Int32, FormatScalarRef::Int32(v))
        | (IntKind::Date32, FormatScalarRef::Date32(v)) => Some(i64::from(v)),
        (IntKind::Int64, FormatScalarRef::Int64(v)) => Some(v),
        (IntKind::UInt8, FormatScalarRef::UInt8(v)) => Some(i64::from(v)),
        (IntKind::UInt16, FormatScalarRef::UInt16(v)) => Some(i64::from(v)),
        (IntKind::UInt32, FormatScalarRef::UInt32(v)) => Some(i64::from(v)),
        (IntKind::NarrowDecimal { scale, .. }, FormatScalarRef::Decimal128(v, _, lit_scale))
            if scale == lit_scale =>
        {
            i64::try_from(v).ok()
        }
        _ => None,
    }
}

enum PforTest {
    Values(Vec<(FlCmp, i64)>),
    InSet(Vec<i64>),
    IsNull,
    IsNotNull,
}

impl PforTest {
    fn of(kind: IntKind, pred: &FormatPredicate<'_>) -> Option<Self> {
        Some(match pred {
            FormatPredicate::IsNull => Self::IsNull,
            FormatPredicate::IsNotNull => Self::IsNotNull,
            FormatPredicate::Cmp { op, lit } => {
                Self::Values(vec![(op.to_fl_cmp(), stored_pfor_literal(kind, *lit)?)])
            }
            FormatPredicate::Between { low, high } => Self::Values(vec![
                (FlCmp::GtEq, stored_pfor_literal(kind, *low)?),
                (FlCmp::LtEq, stored_pfor_literal(kind, *high)?),
            ]),
            FormatPredicate::InSet(vals) => Self::InSet(
                vals.iter()
                    .map(|v| stored_pfor_literal(kind, *v))
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }

    fn eval_words(&self, page: &PforPage<'_>, nulls: Option<BitSlice<'_>>) -> Vec<u64> {
        let n = page.len();
        let nwords = n.div_ceil(64);
        let mask_nulls = |mut words: Vec<u64>| {
            if let Some(bm) = nulls {
                for (w, dst) in words.iter_mut().enumerate() {
                    *dst &= bm.get_word(w);
                }
            }
            words
        };
        match self {
            Self::IsNull => match nulls {
                None => vec![0u64; nwords],
                Some(bm) => {
                    let mut words = Vec::with_capacity(nwords);
                    for w in 0..nwords {
                        let mut v = !bm.get_word(w);
                        let rem = n - w * 64;
                        if rem < 64 {
                            v &= (1u64 << rem) - 1;
                        }
                        words.push(v);
                    }
                    words
                }
            },
            Self::IsNotNull => match nulls {
                None => {
                    let mut words = vec![u64::MAX; nwords];
                    let rem = n & 63;
                    if rem != 0 && nwords > 0 {
                        words[nwords - 1] = (1u64 << rem) - 1;
                    }
                    words
                }
                Some(bm) => (0..nwords).map(|w| bm.get_word(w)).collect(),
            },
            Self::InSet(set) => {
                mask_nulls(eval_pfor_predicate_words(page, &FlPredicate::InSet(set)))
            }
            Self::Values(cmps) => {
                let mut acc: Option<Vec<u64>> = None;
                for &(op, threshold) in cmps {
                    let next = eval_pfor_predicate_words(page, &FlPredicate::Cmp(op, threshold));
                    acc = Some(match acc {
                        None => next,
                        Some(mut cur) => {
                            for (a, b) in cur.iter_mut().zip(next) {
                                *a &= b;
                            }
                            cur
                        }
                    });
                }
                let words = acc.unwrap_or_else(|| {
                    let mut w = vec![u64::MAX; nwords];
                    let rem = n & 63;
                    if rem != 0 && nwords > 0 {
                        w[nwords - 1] = (1u64 << rem) - 1;
                    }
                    w
                });
                mask_nulls(words)
            }
        }
    }
}

/// Returns `true` when `eval_pfor_predicates_words` answers `pred` on packed PFOR lanes.
pub fn pfor_supports_predicate(kind: IntKind, pred: &FormatPredicate<'_>) -> bool {
    matches!(
        PforTest::of(kind, pred),
        Some(PforTest::Values(_) | PforTest::InSet(_))
    )
}

/// Evaluates all PFOR-supported predicates directly on packed FastLanes words, returning the
/// resulting selection and the indexes of any residual predicates that require decoded evaluation.
pub fn eval_pfor_predicates_words(
    body: &[u8],
    num_rows: usize,
    kind: IntKind,
    nulls: Option<BitSlice<'_>>,
    preds: &[FormatPredicate<'_>],
    initial_active: Option<BitSlice<'_>>,
) -> Result<(SelectionWords, Vec<usize>), FormatError> {
    let page = PforPage::parse(body, num_rows)?;
    let nwords = num_rows.div_ceil(64);
    let mut selected: Option<Vec<u64>> =
        initial_active.map(|a| (0..nwords).map(|w| a.get_word(w)).collect());
    let mut residual = Vec::new();
    for (idx, pred) in preds.iter().enumerate() {
        let Some(test) = PforTest::of(kind, pred) else {
            residual.push(idx);
            continue;
        };
        let mut bits = test.eval_words(&page, nulls);
        if let Some(prev) = &selected {
            for (b, &p) in bits.iter_mut().zip(prev) {
                *b &= p;
            }
        }
        if bits.iter().all(|&w| w == 0) {
            return Ok((SelectionWords::Empty { len: num_rows }, Vec::new()));
        }
        selected = Some(bits);
    }
    let sel = match selected {
        None => SelectionWords::All { len: num_rows },
        Some(words) => SelectionWords::from_words(words, num_rows),
    };
    Ok((sel, residual))
}

/// Evaluates FSST encoded-domain `Eq` and `prefix%` LIKE predicates, returning the narrowed
/// selection and the indexes of residual predicates (including non-prefix LIKE/NOT LIKE).
pub fn eval_fsst_encoded_predicates(
    body: &[u8],
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    initial_active: Option<BitSlice<'_>>,
    fsst: &FsstTable,
    preds: &[FormatPredicate<'_>],
    tmp_u64: &mut Vec<u64>,
) -> Result<(SelectionWords, Vec<usize>), FormatError> {
    let nwords = num_rows.div_ceil(64);
    let mut cur_words: Option<Vec<u64>> =
        initial_active.map(|a| (0..nwords).map(|w| a.get_word(w)).collect());
    let mut residual = Vec::new();
    for (idx, pred) in preds.iter().enumerate() {
        let active_slice = cur_words
            .as_deref()
            .map(|w| BitSlice::from_raw_parts(w, 0, num_rows));
        let next = match pred {
            FormatPredicate::Cmp {
                op: FormatCmpOp::Eq,
                lit: FormatScalarRef::Utf8(target),
            } => eval_fsst_eq_words(
                body,
                num_rows,
                nulls,
                active_slice,
                fsst,
                target.as_bytes(),
                tmp_u64,
            )?,
            FormatPredicate::Like(pat) => {
                if let Some(prefix) = literal_like_prefix(pat) {
                    eval_fsst_prefix_words(
                        body,
                        num_rows,
                        nulls,
                        active_slice,
                        fsst,
                        prefix,
                        tmp_u64,
                    )?
                } else {
                    residual.push(idx);
                    continue;
                }
            }
            _ => {
                residual.push(idx);
                continue;
            }
        };
        match next {
            SelectionWords::Empty { .. } => {
                return Ok((SelectionWords::Empty { len: num_rows }, Vec::new()));
            }
            SelectionWords::All { .. } => {
                cur_words = None;
            }
            SelectionWords::Words { words, .. } => {
                cur_words = Some(words);
            }
        }
    }
    let sel = match cur_words {
        None => SelectionWords::All { len: num_rows },
        Some(words) => SelectionWords::from_words(words, num_rows),
    };
    Ok((sel, residual))
}
