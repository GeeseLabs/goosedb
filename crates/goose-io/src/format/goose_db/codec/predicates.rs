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

//! Thin `EarlyPredicate` -> `goose_format::pruning::FormatPredicate` bridge for zone-map pruning,
//! Bloom probing, and encoded-domain page predicate evaluation.

use std::borrow::Cow;

#[cfg(feature = "test-utils")]
use bytes::Bytes;
use exn::Result;
use goose_format::fsst::FsstTable;
use goose_format::fsst::decode_fsst_active_slab;
#[cfg(feature = "test-utils")]
use goose_format::fsst::eval_fsst_eq_words;
#[cfg(feature = "test-utils")]
use goose_format::fsst::eval_fsst_prefix_words;
use goose_format::paged::IntKind;
use goose_format::paged::PageDecodeScratch;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageMinMax;
use goose_format::paged::select_unpacked_dict_codes_words;
use goose_format::pruning::FormatCmpOp;
use goose_format::pruning::FormatPredicate;
use goose_format::pruning::FormatRuntimeFilter;
use goose_format::pruning::FormatScalarRef;
use goose_format::pruning::eval_fsst_encoded_predicates;
use goose_format::pruning::eval_pfor_predicates_words;
use goose_format::skip_index::bloom_excludes_probe_sets;
use goose_format::skip_index::bloom_supported_field;
#[cfg(feature = "test-utils")]
use goose_format::skip_index::build_column_bloom;
use goose_format::skip_index::hash_format_scalar;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::MAX_BLOOM_PROBES;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_function::predicate::eval_early_predicates;
use goose_function::stats::ColumnStats;
use goose_function::stats::ColumnStatsUnit;
use goose_function::stats::eval_predicates_on_stats;
use goose_function::string::LiteralLikeMatcher;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
#[cfg(feature = "test-utils")]
use goose_vector::FlatVector;
use goose_vector::IntFilterWidth;
use goose_vector::MutableBitmap;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::ColumnDecodeContext;
use crate::goose_db::codec::decode::DecodedPageOffsetsExt as _;
use crate::goose_db::codec::decode::SharedDict;
use crate::goose_db::codec::decode::bitmap_from_validity_mask;
use crate::goose_db::codec::decode::decode_dict_codes;
use crate::goose_db::codec::decode::decode_dict_rle_codes;
use crate::goose_db::codec::decode::decode_dict_sub_column_page;
use crate::goose_db::codec::decode::decode_null_header;
use crate::goose_db::codec::decode::decode_page;
use crate::goose_db::codec::decode::decode_page_selected;
use crate::goose_db::codec::decode::decode_pfor_to_vector;
use crate::goose_db::codec::decode::decode_utf8_fsst_to_vector;
use crate::goose_db::codec::decode::int_like_kind;
use crate::goose_db::codec::decode::materialize_dict_vector;
use crate::goose_db::codec::decode::select_dict_codes;
use crate::goose_db::codec::decode::select_dict_rle_codes;
use crate::goose_db::codec::decode::selection_from_words;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::goose_field_from_ir;

fn to_format_cmp(op: BinaryOp) -> Option<FormatCmpOp> {
    Some(match op {
        BinaryOp::Eq => FormatCmpOp::Eq,
        BinaryOp::NotEq => FormatCmpOp::NotEq,
        BinaryOp::Lt => FormatCmpOp::Lt,
        BinaryOp::LtEq => FormatCmpOp::LtEq,
        BinaryOp::Gt => FormatCmpOp::Gt,
        BinaryOp::GtEq => FormatCmpOp::GtEq,
        _ => return None,
    })
}

fn to_format_scalar(s: &ScalarValue) -> FormatScalarRef<'_> {
    match s {
        ScalarValue::Null(_) => FormatScalarRef::Null,
        ScalarValue::Boolean(v) => FormatScalarRef::Boolean(*v),
        ScalarValue::Int8(v) => FormatScalarRef::Int8(*v),
        ScalarValue::Int16(v) => FormatScalarRef::Int16(*v),
        ScalarValue::Int32(v) => FormatScalarRef::Int32(*v),
        ScalarValue::Int64(v) => FormatScalarRef::Int64(*v),
        ScalarValue::UInt8(v) => FormatScalarRef::UInt8(*v),
        ScalarValue::UInt16(v) => FormatScalarRef::UInt16(*v),
        ScalarValue::UInt32(v) => FormatScalarRef::UInt32(*v),
        ScalarValue::UInt64(v) => FormatScalarRef::UInt64(*v),
        ScalarValue::Float32(v) => FormatScalarRef::Float32(*v),
        ScalarValue::Float64(v) => FormatScalarRef::Float64(*v),
        ScalarValue::Date32(v) => FormatScalarRef::Date32(*v),
        ScalarValue::TimestampMicros(v) => FormatScalarRef::TimestampMicros(*v),
        ScalarValue::Decimal128(v, p, sc) => FormatScalarRef::Decimal128(*v, *p, *sc),
        ScalarValue::Utf8(v) => FormatScalarRef::Utf8(v.as_str()),
        ScalarValue::Binary(v) => FormatScalarRef::Binary(v.as_slice()),
        _ => FormatScalarRef::Other,
    }
}

fn to_format_runtime_filter<'a>(
    rf: &'a RuntimeFilter,
    data_type: &DataType,
) -> FormatRuntimeFilter<'a> {
    match &rf.kind {
        RuntimeFilterKind::Empty => FormatRuntimeFilter::Empty,
        RuntimeFilterKind::Int {
            width, min, max, ..
        } => {
            let decimal_scale = match rf.logical_type() {
                Some(DataType::Decimal(_, s)) => Some(*s),
                _ => None,
            };
            FormatRuntimeFilter::Int {
                min: *min,
                max: *max,
                is_int64_width: *width == IntFilterWidth::Int64,
                is_timestamp_micros: rf.logical_type() == Some(&DataType::TimestampMicros),
                decimal_scale,
                sorted_keys: rf.sorted_integer_keys(data_type),
            }
        }
        RuntimeFilterKind::Utf8 { min, max, .. } => FormatRuntimeFilter::Utf8 {
            min: min.as_str(),
            max: max.as_str(),
        },
        RuntimeFilterKind::Range { min, max } => FormatRuntimeFilter::Range {
            low: to_format_scalar(min),
            high: to_format_scalar(max),
        },
    }
}

fn to_format_predicate<'a>(pred: &'a EarlyPredicate, data_type: &DataType) -> FormatPredicate<'a> {
    match pred {
        EarlyPredicate::IsNull => FormatPredicate::IsNull,
        EarlyPredicate::IsNotNull => FormatPredicate::IsNotNull,
        EarlyPredicate::Cmp { op, lit } => match to_format_cmp(*op) {
            Some(cmp) => FormatPredicate::Cmp {
                op: cmp,
                lit: to_format_scalar(lit),
            },
            None => FormatPredicate::Opaque {
                rejects_nulls: op.is_comparison(),
            },
        },
        EarlyPredicate::Between { low, high } => FormatPredicate::Between {
            low: to_format_scalar(low),
            high: to_format_scalar(high),
        },
        EarlyPredicate::InSet(vals) => {
            FormatPredicate::InSet(vals.iter().map(to_format_scalar).collect())
        }
        EarlyPredicate::Like(p) => FormatPredicate::Like(p.as_str()),
        EarlyPredicate::NotLike(p) => FormatPredicate::NotLike(p.as_str()),
        EarlyPredicate::Runtime(rf) => {
            FormatPredicate::Runtime(to_format_runtime_filter(rf, data_type))
        }
    }
}

pub(crate) fn to_format_predicates<'a>(
    preds: &'a [EarlyPredicate],
    data_type: &DataType,
) -> Vec<FormatPredicate<'a>> {
    preds
        .iter()
        .map(|p| to_format_predicate(p, data_type))
        .collect()
}

pub fn predicates_reject_nulls(preds: &[EarlyPredicate]) -> bool {
    let fmt = to_format_predicates(preds, &DataType::Null);
    goose_format::pruning::predicates_reject_nulls(&fmt)
}

pub fn predicates_supported_by_offsets(preds: &[EarlyPredicate], data_type: &DataType) -> bool {
    let field = goose_field_from_ir(1, &Field::new("x", data_type.clone(), true));
    let fmt = to_format_predicates(preds, data_type);
    goose_format::pruning::predicates_supported_by_offsets(&fmt, &field)
}

/// Converts a `.goose` `PGI1` [`PageEntry`]'s zone-map bounds and null count into a format-agnostic
/// [`ColumnStats`] for unified tri-state predicate evaluation.
pub(crate) fn page_entry_to_column_stats(entry: &PageEntry, data_type: &DataType) -> ColumnStats {
    let (min, max, nan_count) = match &entry.min_max {
        PageMinMax::None => (None, None, None),
        PageMinMax::Bool(lo, hi) if *data_type == DataType::Boolean => (
            Some(ScalarValue::Boolean(*lo)),
            Some(ScalarValue::Boolean(*hi)),
            Some(0),
        ),
        PageMinMax::I64(lo, hi) => match data_type {
            DataType::Int8 => (
                i8::try_from(*lo).ok().map(ScalarValue::Int8),
                i8::try_from(*hi).ok().map(ScalarValue::Int8),
                Some(0),
            ),
            DataType::Int16 => (
                i16::try_from(*lo).ok().map(ScalarValue::Int16),
                i16::try_from(*hi).ok().map(ScalarValue::Int16),
                Some(0),
            ),
            DataType::Int32 => (
                i32::try_from(*lo).ok().map(ScalarValue::Int32),
                i32::try_from(*hi).ok().map(ScalarValue::Int32),
                Some(0),
            ),
            DataType::Int64 => (
                Some(ScalarValue::Int64(*lo)),
                Some(ScalarValue::Int64(*hi)),
                Some(0),
            ),
            DataType::UInt8 => (
                u8::try_from(*lo).ok().map(ScalarValue::UInt8),
                u8::try_from(*hi).ok().map(ScalarValue::UInt8),
                Some(0),
            ),
            DataType::UInt16 => (
                u16::try_from(*lo).ok().map(ScalarValue::UInt16),
                u16::try_from(*hi).ok().map(ScalarValue::UInt16),
                Some(0),
            ),
            DataType::UInt32 => (
                u32::try_from(*lo).ok().map(ScalarValue::UInt32),
                u32::try_from(*hi).ok().map(ScalarValue::UInt32),
                Some(0),
            ),
            DataType::Date32 => (
                i32::try_from(*lo).ok().map(ScalarValue::Date32),
                i32::try_from(*hi).ok().map(ScalarValue::Date32),
                Some(0),
            ),
            DataType::TimestampMicros => {
                let lo_us = lo.div_euclid(1_000);
                let hi_us = hi
                    .div_euclid(1_000)
                    .checked_add(i64::from(hi.rem_euclid(1_000) != 0));
                (
                    Some(ScalarValue::TimestampMicros(lo_us)),
                    hi_us.map(ScalarValue::TimestampMicros),
                    Some(0),
                )
            }
            DataType::Decimal(p, s) => (
                Some(ScalarValue::Decimal128(i128::from(*lo), *p, *s)),
                Some(ScalarValue::Decimal128(i128::from(*hi), *p, *s)),
                Some(0),
            ),
            _ => (None, None, None),
        },
        PageMinMax::U64(lo, hi) if *data_type == DataType::UInt64 => (
            Some(ScalarValue::UInt64(*lo)),
            Some(ScalarValue::UInt64(*hi)),
            Some(0),
        ),
        PageMinMax::I128(lo, hi) => match data_type {
            DataType::Decimal(p, s) => (
                Some(ScalarValue::Decimal128(*lo, *p, *s)),
                Some(ScalarValue::Decimal128(*hi, *p, *s)),
                Some(0),
            ),
            DataType::TimestampMicros => {
                let lo_us = i64::try_from(lo.div_euclid(1_000)).ok();
                let hi_us = hi
                    .div_euclid(1_000)
                    .checked_add(i128::from(hi.rem_euclid(1_000) != 0))
                    .and_then(|v| i64::try_from(v).ok());
                (
                    lo_us.map(ScalarValue::TimestampMicros),
                    hi_us.map(ScalarValue::TimestampMicros),
                    Some(0),
                )
            }
            _ => (None, None, None),
        },
        PageMinMax::F64(lo, hi) if !lo.is_nan() && !hi.is_nan() => match data_type {
            DataType::Float32 => (
                Some(ScalarValue::Float32(*lo as f32)),
                Some(ScalarValue::Float32(*hi as f32)),
                // `.goose` only emits `PageMinMax::F64` on pages containing zero NaN values.
                Some(0),
            ),
            DataType::Float64 => (
                Some(ScalarValue::Float64(*lo)),
                Some(ScalarValue::Float64(*hi)),
                Some(0),
            ),
            _ => (None, None, None),
        },
        PageMinMax::Bytes {
            lo,
            hi,
            truncated_flags,
        } if *truncated_flags == 0 => match data_type {
            DataType::Utf8 => (
                std::str::from_utf8(lo)
                    .ok()
                    .map(|s| ScalarValue::Utf8(s.to_owned())),
                std::str::from_utf8(hi)
                    .ok()
                    .map(|s| ScalarValue::Utf8(s.to_owned())),
                Some(0),
            ),
            DataType::Binary => (
                Some(ScalarValue::Binary(lo.clone())),
                Some(ScalarValue::Binary(hi.clone())),
                Some(0),
            ),
            _ => (None, None, None),
        },
        _ => (None, None, None),
    };
    ColumnStats {
        min,
        max,
        null_count: Some(u64::from(entry.null_count)),
        nan_count,
    }
}

pub fn page_pruned_by_predicates(
    entry: &PageEntry,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    let stats = page_entry_to_column_stats(entry, data_type);
    let unit = ColumnStatsUnit::from_stats(&stats, Some(u64::from(entry.num_rows)));
    eval_predicates_on_stats(preds, unit, data_type).is_pruned()
}

pub(crate) fn page_pruned_by_length_predicates(
    entry: &PageEntry,
    char_length: bool,
    preds: &[EarlyPredicate],
) -> bool {
    let fmt = to_format_predicates(preds, &DataType::Int32);
    goose_format::pruning::page_pruned_by_length_predicates(entry, char_length, &fmt)
}

pub(crate) fn length_range_pruned_by_predicates(
    range: goose_format::LengthRange,
    null_count: u64,
    num_rows: u64,
    char_length: bool,
    preds: &[EarlyPredicate],
) -> bool {
    let fmt = to_format_predicates(preds, &DataType::Int32);
    goose_format::pruning::length_range_pruned_by_predicates(
        range,
        null_count,
        num_rows,
        char_length,
        &fmt,
    )
}

pub(crate) fn empty_string_pruned_by_length_range(
    range: goose_format::LengthRange,
    null_count: u64,
    num_rows: u64,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    let fmt = to_format_predicates(preds, data_type);
    goose_format::pruning::empty_string_pruned_by_length_range(range, null_count, num_rows, &fmt)
}

fn bloom_candidates<'a>(
    data_type: &'a DataType,
    preds: &'a [EarlyPredicate],
) -> impl Iterator<Item = Cow<'a, [ScalarValue]>> {
    let field = goose_field_from_ir(1, &Field::new("x", data_type.clone(), true));
    let eligible = bloom_supported_field(&field) && predicates_reject_nulls(preds);
    let candidates = if eligible { preds } else { &[] };
    candidates
        .iter()
        .filter_map(move |pred| pred.bloom_probes(data_type, MAX_BLOOM_PROBES))
}

pub fn bloom_can_prune(data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_candidates(data_type, preds).next().is_some()
}

pub fn bloom_excludes(filter: &[u8], data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_excludes_probe_sets(
        filter,
        bloom_candidates(data_type, preds).map(|vals| {
            vals.iter()
                .map(|v| hash_format_scalar(to_format_scalar(v)))
                .collect::<Vec<_>>()
        }),
    )
}

#[derive(Clone, Copy)]
pub struct FsstPageRef<'a> {
    pub body: &'a [u8],
    pub num_rows: usize,
    pub nulls: Option<&'a Bitmap>,
    pub initial_active: Option<&'a SelectivityVector>,
    pub fsst: &'a FsstTable,
}

#[derive(Clone, Copy)]
pub struct PagePredicates<'a> {
    pub preds: &'a [EarlyPredicate],
    pub dict_match_mask: Option<&'a [bool]>,
    pub initial_active: Option<&'a SelectivityVector>,
    pub need_output_vector: bool,
}

pub fn eval_fsst_like_page(
    page: FsstPageRef<'_>,
    pattern: &str,
    negated: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<SelectivityVector, IoError> {
    let active_bm = page.initial_active.and_then(SelectivityVector::bitmap);
    let out_pos = decode_fsst_active_slab(
        page.body,
        page.num_rows,
        page.nulls.map(bit_slice),
        active_bm.map(bit_slice),
        page.fsst,
        &mut scratch.tmp_u64,
        &mut scratch.fsst_slab,
        &mut scratch.fsst_spans,
    )
    .into_io()?;
    let mut bits = MutableBitmap::new_all_unset(page.num_rows);
    let mut matcher = LiteralLikeMatcher::new(pattern, scratch.fsst_spans.len());
    let slab_str = std::str::from_utf8(&scratch.fsst_slab[..out_pos])
        .map_err(|_| IoError::data_corruption("Decoded FSST string is not valid UTF-8"))?;
    let mut slab_match = matcher.slab_matcher(slab_str.as_bytes());
    for &(row_idx, start, end) in &scratch.fsst_spans {
        if !slab_str.is_char_boundary(start) || !slab_str.is_char_boundary(end) {
            exn::bail!(IoError::data_corruption(
                "Decoded FSST string is not valid UTF-8"
            ));
        }
        let matched = slab_match(start, &slab_str[start..end])
            .map_err(|e| IoError::internal(format!("FSST LIKE evaluation failed: {e}")))?;
        if matched != negated {
            bits.set(row_idx);
        }
    }
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

pub fn pfor_supports_predicate(kind: IntKind, pred: &EarlyPredicate) -> bool {
    let fmt = to_format_predicate(pred, &DataType::Null);
    goose_format::pruning::pfor_supports_predicate(kind, &fmt)
}

pub fn eval_pfor_predicates(
    body: &[u8],
    num_rows: usize,
    kind: IntKind,
    nulls: Option<Bitmap>,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let fmt_preds = to_format_predicates(preds, &DataType::Null);
    let active_bm = initial_active.and_then(SelectivityVector::bitmap);
    let (sel_words, residual_idx) = eval_pfor_predicates_words(
        body,
        num_rows,
        kind,
        nulls.as_ref().map(bit_slice),
        &fmt_preds,
        active_bm.map(bit_slice),
    )
    .into_io()?;
    let sel = selection_from_words(sel_words);
    if sel.active_count() == 0 || (residual_idx.is_empty() && !need_output_vector) {
        return Ok((sel, None));
    }
    let vec = decode_pfor_to_vector(body, num_rows, kind, nulls)?;
    let sel = if residual_idx.is_empty() {
        sel
    } else {
        let residual = compile_early_predicates(
            residual_idx.into_iter().map(|i| &preds[i]),
            &vec.data_type(),
        );
        eval_compiled_early_predicates(&residual, &vec, Some(&sel))?
    };
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

pub fn eval_page_predicates(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    eval: PagePredicates<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    if ctx.is_narrow_decimal() && ctx.emit_narrow_i64 {
        let logical = ColumnDecodeContext {
            emit_narrow_i64: false,
            ..ctx
        };
        let (sel, output) = eval_page_predicates(raw, entry, logical, eval, scratch)?;
        let output = output
            .map(|v| v.try_narrow_decimal_to_i64())
            .transpose()
            .map_err(IoError::from_vector)?;
        return Ok((sel, output));
    }
    let num_rows = entry.num_rows as usize;
    let encoding = entry.encoding();
    let PagePredicates {
        preds,
        dict_match_mask,
        initial_active,
        need_output_vector,
    } = eval;

    if let Some(page_offsets) = ctx.page_offsets
        && predicates_supported_by_offsets(preds, &ctx.field.data_type)
        && let Some(sel) = page_offsets.eval_predicates(preds, &ctx.field.data_type, initial_active)
    {
        let vec = if need_output_vector && sel.active_count() > 0 {
            Some(decode_page(raw, entry, ctx, scratch)?)
        } else {
            None
        };
        return Ok((sel, vec));
    }

    if encoding == PageEncoding::Fsst
        && ctx.field.data_type == DataType::Utf8
        && let Some(tbl) = ctx.fsst
    {
        let (nulls, body, all_null) = if let Some(po) = ctx.page_offsets {
            (
                po.nulls.as_ref().map(bitmap_from_validity_mask),
                raw,
                po.all_null,
            )
        } else {
            let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
            (nulls, &raw[body_start..], all_null)
        };
        if !all_null {
            let fmt_preds = to_format_predicates(preds, &DataType::Utf8);
            let active_bm = initial_active.and_then(SelectivityVector::bitmap);
            let (sel_words, residual_idx) = eval_fsst_encoded_predicates(
                body,
                num_rows,
                nulls.as_ref().map(bit_slice),
                active_bm.map(bit_slice),
                tbl,
                &fmt_preds,
                &mut scratch.tmp_u64,
            )
            .into_io()?;
            let mut cur_sel = selection_from_words(sel_words);
            if cur_sel.active_count() == 0 {
                return Ok((cur_sel, None));
            }
            let mut residual = Vec::new();
            for idx in residual_idx {
                let pred = &preds[idx];
                let page = FsstPageRef {
                    body,
                    num_rows,
                    nulls: nulls.as_ref(),
                    initial_active: Some(&cur_sel),
                    fsst: tbl,
                };
                match pred {
                    EarlyPredicate::Like(pat) if !need_output_vector => {
                        cur_sel = eval_fsst_like_page(page, pat, false, scratch)?;
                        if cur_sel.active_count() == 0 {
                            return Ok((cur_sel, None));
                        }
                    }
                    EarlyPredicate::NotLike(pat) if !need_output_vector => {
                        cur_sel = eval_fsst_like_page(page, pat, true, scratch)?;
                        if cur_sel.active_count() == 0 {
                            return Ok((cur_sel, None));
                        }
                    }
                    _ => residual.push(pred),
                }
            }
            if residual.is_empty() {
                let vec = if need_output_vector {
                    Some(decode_utf8_fsst_to_vector(
                        body,
                        num_rows,
                        nulls,
                        tbl,
                        &mut scratch.tmp_u64,
                    )?)
                } else {
                    None
                };
                return Ok((cur_sel, vec));
            }
            let vec = decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)?;
            let residual = compile_early_predicates(residual, &vec.data_type());
            let sel = eval_compiled_early_predicates(&residual, &vec, Some(&cur_sel))?;
            return Ok((sel, need_output_vector.then_some(vec)));
        }
    }

    if matches!(encoding, PageEncoding::DictBitPack | PageEncoding::DictRle)
        && let (Some(dict_vec), Some(mask)) = (ctx.dict, dict_match_mask)
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            let body = &raw[body_start..];
            let sel = if encoding == PageEncoding::DictRle {
                select_dict_rle_codes(
                    body,
                    num_rows,
                    dict_vec.len(),
                    mask,
                    nulls.as_ref(),
                    initial_active,
                )?
            } else {
                select_dict_codes(
                    body,
                    num_rows,
                    dict_vec.len(),
                    mask,
                    nulls.as_ref(),
                    initial_active,
                    &mut scratch.tmp_u64,
                )?
            };
            let vec = if need_output_vector && sel.active_count() > 0 {
                let indices = if encoding == PageEncoding::DictRle {
                    decode_dict_rle_codes(body, num_rows, dict_vec.len())?
                } else {
                    decode_dict_codes(body, num_rows, dict_vec.len())?
                };
                Some(materialize_dict_vector(dict_vec, indices, nulls, false))
            } else {
                None
            };
            return Ok((sel, vec));
        }
    }

    if encoding == PageEncoding::PforFastLanes1024
        && let Some(kind) = int_like_kind(ctx.field, ctx.physical_type)
            .filter(|&kind| preds.iter().any(|p| pfor_supports_predicate(kind, p)))
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            return eval_pfor_predicates(
                &raw[body_start..],
                num_rows,
                kind,
                nulls,
                preds,
                initial_active,
                need_output_vector,
            );
        }
    }

    if !need_output_vector && let Some(active) = initial_active {
        let active_cnt = active.active_count();
        if active_cnt == 0 {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        if active_cnt.saturating_mul(4) < num_rows {
            let active_rows = active.to_indices();
            let dense_vec = decode_page_selected(raw, entry, ctx, &active_rows, scratch)?;
            let dense_sel = eval_early_predicates(preds, &dense_vec, None)?;
            let mut bits = MutableBitmap::new_all_unset(num_rows);
            for (slot, &row_idx) in active_rows.iter().enumerate() {
                if dense_sel.is_selected(slot) {
                    bits.set(row_idx as usize);
                }
            }
            return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
        }
    }

    let vec = decode_page(raw, entry, ctx, scratch)?;
    let sel = eval_early_predicates(preds, &vec, initial_active)?;
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

pub(crate) fn eval_dict_sub_column_predicates(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    eval: PagePredicates<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let num_rows = entry.num_rows as usize;
    let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
    if all_null {
        let vec = Vector::new_null(DataType::Int32, num_rows);
        let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
        let keep = eval.need_output_vector && sel.active_count() > 0;
        return Ok((sel, keep.then_some(vec)));
    }
    if let Some(mask) = eval.dict_match_mask {
        let body = &raw[body_start..];
        let is_rle = entry.encoding() == PageEncoding::DictRle;
        if !eval.need_output_vector {
            let sel = if is_rle {
                select_dict_rle_codes(
                    body,
                    num_rows,
                    dict.len(),
                    mask,
                    nulls.as_ref(),
                    eval.initial_active,
                )?
            } else {
                select_dict_codes(
                    body,
                    num_rows,
                    dict.len(),
                    mask,
                    nulls.as_ref(),
                    eval.initial_active,
                    &mut scratch.tmp_u64,
                )?
            };
            return Ok((sel, None));
        }
        let codes = if is_rle {
            decode_dict_rle_codes(body, num_rows, dict.len())?
        } else {
            decode_dict_codes(body, num_rows, dict.len())?
        };
        let active_bits = eval.initial_active.and_then(SelectivityVector::bitmap);
        let sel = selection_from_words(select_unpacked_dict_codes_words(
            codes.as_slice(),
            num_rows,
            mask,
            nulls.as_ref().map(bit_slice),
            active_bits.map(bit_slice),
        ));
        let vec = if sel.active_count() > 0 {
            let len_flat = dict.length_values(char_length)?.ok_or_else(|| {
                IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict")
            })?;
            Some(Vector::Dictionary(DictionaryVector {
                indices: codes,
                values: len_flat,
                nulls: nulls.filter(|bits| !bits.all_set()),
            }))
        } else {
            None
        };
        return Ok((sel, vec));
    }
    let vec = decode_dict_sub_column_page(raw, entry, dict, char_length, None)?;
    let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
    let keep = eval.need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

pub fn precompute_dict_pred_mask(
    dict_vec: &Vector,
    preds: &[EarlyPredicate],
) -> Result<Option<Vec<bool>>, IoError> {
    if !predicates_reject_nulls(preds) {
        return Ok(None);
    }
    let non_null_preds = compile_early_predicates(
        preds
            .iter()
            .filter(|p| !matches!(p, EarlyPredicate::IsNotNull)),
        &dict_vec.data_type(),
    );
    if non_null_preds.is_empty() {
        return Ok(Some(vec![true; dict_vec.len()]));
    }
    let sel = eval_compiled_early_predicates(&non_null_preds, dict_vec, None)?;
    Ok(Some(
        (0..dict_vec.len()).map(|i| sel.is_selected(i)).collect(),
    ))
}

// =============================================================================
// Test-only predicate & skip-index shims
// =============================================================================

#[cfg(feature = "test-utils")]
pub fn eval_fsst_eq_page(
    page: FsstPageRef<'_>,
    target: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let active_bm = page.initial_active.and_then(SelectivityVector::bitmap);
    let words = eval_fsst_eq_words(
        page.body,
        page.num_rows,
        page.nulls.map(bit_slice),
        active_bm.map(bit_slice),
        page.fsst,
        target,
        tmp_u64,
    )
    .into_io()?;
    Ok(selection_from_words(words))
}

#[cfg(feature = "test-utils")]
pub fn eval_fsst_prefix_page(
    page: FsstPageRef<'_>,
    prefix: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let active_bm = page.initial_active.and_then(SelectivityVector::bitmap);
    let words = eval_fsst_prefix_words(
        page.body,
        page.num_rows,
        page.nulls.map(bit_slice),
        active_bm.map(bit_slice),
        page.fsst,
        prefix,
        tmp_u64,
    )
    .into_io()?;
    Ok(selection_from_words(words))
}

#[cfg(feature = "test-utils")]
pub fn build_flat_bloom(
    data_type: &DataType,
    flat: &FlatVector,
    nulls: Option<&Bitmap>,
) -> Option<Bytes> {
    let field = goose_field_from_ir(1, &Field::new("x", data_type.clone(), true));
    if !bloom_supported_field(&field) || flat.data_type() != *data_type {
        return None;
    }
    let (getter, _) = crate::goose_db::codec::encode::flat_column_closures(flat, None);
    let input = crate::goose_db::codec::encode::build_column_input_with_nulls(
        flat,
        data_type,
        nulls.or_else(|| flat.nulls()),
        getter
            .as_ref()
            .map(|g| g as &dyn goose_format::paged::ByteSliceAccessor),
        None,
    );
    build_column_bloom(&input)
}
