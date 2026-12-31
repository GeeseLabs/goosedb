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

use exn::Result;
use goose_format::fsst::FsstTable;
use goose_format::fsst::decode_fsst_active_slab;
use goose_format::fsst::eval_fsst_eq_words;
use goose_format::fsst::eval_fsst_prefix_words;
use goose_format::fsst::literal_like_prefix;
use goose_format::paged::FlCmp;
use goose_format::paged::FlPredicate;
use goose_format::paged::IntKind;
use goose_format::paged::PageDecodeScratch;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageMinMax;
use goose_format::paged::PforPage;
use goose_format::paged::eval_pfor_predicate_words;
use goose_format::schema::micros_to_nanos;
use goose_format::schema::micros_to_nanos_i128;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_function::predicate::eval_early_predicates;
use goose_function::predicate::sparse_keys_exclude;
use goose_function::string::LiteralLikeMatcher;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::IntFilterWidth;
use goose_vector::MutableBitmap;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::ColumnDecodeContext;
use crate::goose_db::codec::decode::bitmap_from_validity_mask;
use crate::goose_db::codec::decode::bitmap_from_words;
use crate::goose_db::codec::decode::decode_null_header;
use crate::goose_db::codec::decode::decode_page;
use crate::goose_db::codec::decode::decode_page_selected;
use crate::goose_db::codec::decode::decode_pfor_to_vector;
use crate::goose_db::codec::decode::decode_utf8_fsst_to_vector;
use crate::goose_db::codec::decode::int_like_kind;
use crate::goose_db::codec::decode::selection_from_words;
use crate::goose_db::codec::decode_bytes::decode_dict_codes;
use crate::goose_db::codec::decode_bytes::materialize_dict_vector;
use crate::goose_db::codec::decode_bytes::select_dict_codes;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::offsets::DecodedPageOffsetsExt as _;
use crate::goose_db::codec::offsets::predicates_supported_by_offsets;
use crate::goose_db::codec::skip_index::predicates_reject_nulls;

#[inline]
fn scalar_as_i64(s: &ScalarValue, data_type: &DataType) -> Option<i64> {
    match (s, data_type) {
        (ScalarValue::TimestampMicros(v), DataType::TimestampMicros) => micros_to_nanos(*v).ok(),
        (ScalarValue::TimestampMicros(_), _) | (_, DataType::TimestampMicros) => None,
        (ScalarValue::Int8(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int16(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int32(v) | ScalarValue::Date32(v), _) => Some(i64::from(*v)),
        (ScalarValue::Int64(v), _) => Some(*v),
        (ScalarValue::UInt8(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt16(v), _) => Some(i64::from(*v)),
        (ScalarValue::UInt32(v), _) => Some(i64::from(*v)),
        _ => None,
    }
}

#[inline]
fn scalar_as_f64(s: &ScalarValue) -> Option<f64> {
    match s {
        ScalarValue::Float32(v) if !v.is_nan() => Some(f64::from(*v)),
        ScalarValue::Float64(v) if !v.is_nan() => Some(*v),
        _ => None,
    }
}

#[inline]
fn cmp_range_pruned<T: PartialOrd>(lo: T, hi: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => lit < lo || lit > hi,
        BinaryOp::NotEq => lo == hi && lo == lit,
        BinaryOp::Lt => lo >= lit,
        BinaryOp::LtEq => lo > lit,
        BinaryOp::Gt => hi <= lit,
        BinaryOp::GtEq => hi < lit,
        _ => false,
    }
}

fn single_pred_prunes_page(entry: &PageEntry, data_type: &DataType, pred: &EarlyPredicate) -> bool {
    let all_null = entry.null_count == entry.num_rows;
    let col_dec_scale = match data_type {
        DataType::Decimal(_, s) => Some(*s),
        _ => None,
    };
    match pred {
        EarlyPredicate::IsNull => entry.null_count == 0,
        EarlyPredicate::IsNotNull => all_null,
        EarlyPredicate::Cmp { op, lit } => {
            if all_null || lit.is_null() {
                return true;
            }
            match (&entry.min_max, lit) {
                (PageMinMax::I64(lo, hi), s) if col_dec_scale.is_none() => {
                    scalar_as_i64(s, data_type).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::Decimal128(v, _, s))
                    if col_dec_scale == Some(*s) =>
                {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (PageMinMax::I128(lo, hi), ScalarValue::TimestampMicros(v))
                    if *data_type == DataType::TimestampMicros =>
                {
                    cmp_range_pruned(*lo, *hi, *op, micros_to_nanos_i128(*v))
                }
                (PageMinMax::F64(lo, hi), s) => {
                    scalar_as_f64(s).is_some_and(|v| cmp_range_pruned(*lo, *hi, *op, v))
                }
                (PageMinMax::Bool(lo, hi), ScalarValue::Boolean(v)) => {
                    cmp_range_pruned(*lo, *hi, *op, *v)
                }
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(s),
                ) if *truncated_flags == 0 => {
                    cmp_range_pruned(lo.as_slice(), hi.as_slice(), *op, s.as_bytes())
                }
                _ => false,
            }
        }
        EarlyPredicate::Between { low, high } => {
            if all_null || low.is_null() || high.is_null() {
                return true;
            }
            match (&entry.min_max, low, high) {
                (PageMinMax::I64(lo, hi), a, b) if col_dec_scale.is_none() => {
                    match (scalar_as_i64(a, data_type), scalar_as_i64(b, data_type)) {
                        (Some(al), Some(bh)) => *hi < al || *lo > bh,
                        _ => false,
                    }
                }
                (PageMinMax::U64(lo, hi), ScalarValue::UInt64(al), ScalarValue::UInt64(bh)) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::Decimal128(al, _, sl),
                    ScalarValue::Decimal128(bh, _, sh),
                ) if col_dec_scale == Some(*sl) && col_dec_scale == Some(*sh) => {
                    *hi < *al || *lo > *bh
                }
                (
                    PageMinMax::I128(lo, hi),
                    ScalarValue::TimestampMicros(al),
                    ScalarValue::TimestampMicros(bh),
                ) if *data_type == DataType::TimestampMicros => {
                    *hi < micros_to_nanos_i128(*al) || *lo > micros_to_nanos_i128(*bh)
                }
                (PageMinMax::F64(lo, hi), a, b) => scalar_as_f64(a)
                    .zip(scalar_as_f64(b))
                    .is_some_and(|(al, bh)| *hi < al || *lo > bh),
                (
                    PageMinMax::Bytes {
                        lo,
                        hi,
                        truncated_flags,
                    },
                    ScalarValue::Utf8(al),
                    ScalarValue::Utf8(bh),
                ) if *truncated_flags == 0 => {
                    hi.as_slice() < al.as_bytes() || lo.as_slice() > bh.as_bytes()
                }
                _ => false,
            }
        }
        EarlyPredicate::InSet(values) => {
            if all_null {
                return true;
            }
            if values.is_empty() {
                return true;
            }
            values.iter().all(|v| {
                single_pred_prunes_page(
                    entry,
                    data_type,
                    &EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: v.clone(),
                    },
                )
            })
        }
        EarlyPredicate::Like(pattern) => {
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
                // Upper bound: increment prefix lexically.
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
        EarlyPredicate::NotLike(_) => all_null,
        EarlyPredicate::Runtime(rf) => runtime_filter_prunes_page(entry, data_type, rf),
    }
}

fn runtime_filter_prunes_page(entry: &PageEntry, data_type: &DataType, rf: &RuntimeFilter) -> bool {
    if entry.null_count == entry.num_rows {
        return true;
    }
    if let (PageMinMax::I64(lo, hi), Some(keys)) =
        (&entry.min_max, rf.sorted_integer_keys(data_type))
        && sparse_keys_exclude(keys, *lo, *hi)
    {
        return true;
    }
    let rf_type_matches = |expected_dec: bool| -> bool {
        if expected_dec {
            matches!(
                (data_type, rf.logical_type()),
                (DataType::Decimal(_, s1), Some(DataType::Decimal(_, s2))) if s1 == s2
            )
        } else {
            !matches!(data_type, DataType::Decimal(..) | DataType::TimestampMicros)
                && rf.logical_type().is_none_or(|lt| {
                    !matches!(lt, DataType::Decimal(..) | DataType::TimestampMicros)
                })
        }
    };
    match (&entry.min_max, &rf.kind) {
        (_, RuntimeFilterKind::Empty) => true,
        (
            PageMinMax::I64(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if *data_type == DataType::TimestampMicros
            && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            match (micros_to_nanos(*min).ok(), micros_to_nanos(*max).ok()) {
                (Some(min_ns), Some(max_ns)) => *hi < min_ns || *lo > max_ns,
                _ => false,
            }
        }
        (PageMinMax::I64(lo, hi), RuntimeFilterKind::Int { min, max, .. })
            if rf_type_matches(false) =>
        {
            *hi < *min || *lo > *max
        }
        (
            PageMinMax::I128(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if *data_type == DataType::TimestampMicros
            && rf.logical_type() == Some(&DataType::TimestampMicros) =>
        {
            *hi < micros_to_nanos_i128(*min) || *lo > micros_to_nanos_i128(*max)
        }
        (
            PageMinMax::I128(lo, hi),
            RuntimeFilterKind::Int {
                width: IntFilterWidth::Int64,
                min,
                max,
                ..
            },
        ) if rf_type_matches(true) => *hi < i128::from(*min) || *lo > i128::from(*max),
        (
            PageMinMax::Bytes {
                lo,
                hi,
                truncated_flags,
            },
            RuntimeFilterKind::Utf8 { min, max, .. },
        ) if *truncated_flags == 0 => {
            hi.as_slice() < min.as_bytes() || lo.as_slice() > max.as_bytes()
        }
        (_, RuntimeFilterKind::Range { min, max }) => single_pred_prunes_page(
            entry,
            data_type,
            &EarlyPredicate::Between {
                low: min.clone(),
                high: max.clone(),
            },
        ),
        _ => false,
    }
}

pub fn page_pruned_by_predicates(
    entry: &PageEntry,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    preds
        .iter()
        .any(|p| single_pred_prunes_page(entry, data_type, p))
}

// =============================================================================
// Encoded-domain FSST, PFOR, DictBitPack, and general page predicate evaluation
// =============================================================================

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

fn fl_cmp_from_binary_op(op: BinaryOp) -> Option<FlCmp> {
    Some(match op {
        BinaryOp::Eq => FlCmp::Eq,
        BinaryOp::NotEq => FlCmp::NotEq,
        BinaryOp::Lt => FlCmp::Lt,
        BinaryOp::LtEq => FlCmp::LtEq,
        BinaryOp::Gt => FlCmp::Gt,
        BinaryOp::GtEq => FlCmp::GtEq,
        _ => return None,
    })
}

fn stored_pfor_literal(kind: IntKind, lit: &ScalarValue) -> Option<i64> {
    match (kind, lit) {
        (IntKind::Int8, ScalarValue::Int8(v)) => Some(i64::from(*v)),
        (IntKind::Int16, ScalarValue::Int16(v)) => Some(i64::from(*v)),
        (IntKind::Int32, ScalarValue::Int32(v)) | (IntKind::Date32, ScalarValue::Date32(v)) => {
            Some(i64::from(*v))
        }
        (IntKind::Int64, ScalarValue::Int64(v)) => Some(*v),
        (IntKind::UInt8, ScalarValue::UInt8(v)) => Some(i64::from(*v)),
        (IntKind::UInt16, ScalarValue::UInt16(v)) => Some(i64::from(*v)),
        (IntKind::UInt32, ScalarValue::UInt32(v)) => Some(i64::from(*v)),
        (IntKind::NarrowDecimal { scale, .. }, ScalarValue::Decimal128(v, _, lit_scale))
            if scale == *lit_scale =>
        {
            i64::try_from(*v).ok()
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
    fn of(kind: IntKind, pred: &EarlyPredicate) -> Option<Self> {
        Some(match pred {
            EarlyPredicate::IsNull => Self::IsNull,
            EarlyPredicate::IsNotNull => Self::IsNotNull,
            EarlyPredicate::Cmp { op, lit } => Self::Values(vec![(
                fl_cmp_from_binary_op(*op)?,
                stored_pfor_literal(kind, lit)?,
            )]),
            EarlyPredicate::Between { low, high } => Self::Values(vec![
                (FlCmp::GtEq, stored_pfor_literal(kind, low)?),
                (FlCmp::LtEq, stored_pfor_literal(kind, high)?),
            ]),
            EarlyPredicate::InSet(vals) => Self::InSet(
                vals.iter()
                    .map(|v| stored_pfor_literal(kind, v))
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }

    fn eval(&self, page: &PforPage<'_>, nulls: Option<&Bitmap>) -> Bitmap {
        let n = page.len();
        let valid = |bits: Bitmap| match nulls {
            Some(v) => bits.bitwise_and(v),
            None => bits,
        };
        match self {
            Self::IsNull => nulls.map_or_else(|| Bitmap::new_all_unset(n), Bitmap::bitwise_not),
            Self::IsNotNull => nulls.cloned().unwrap_or_else(|| Bitmap::new_all_set(n)),
            Self::InSet(set) => valid(bitmap_from_words(
                eval_pfor_predicate_words(page, &FlPredicate::InSet(set)),
                n,
            )),
            Self::Values(cmps) => {
                let mut bits: Option<Bitmap> = None;
                for &(op, threshold) in cmps {
                    let next = bitmap_from_words(
                        eval_pfor_predicate_words(page, &FlPredicate::Cmp(op, threshold)),
                        n,
                    );
                    bits = Some(match bits {
                        Some(b) => b.bitwise_and(&next),
                        None => next,
                    });
                }
                valid(bits.unwrap_or_else(|| Bitmap::new_all_set(n)))
            }
        }
    }
}

pub fn pfor_supports_predicate(kind: IntKind, pred: &EarlyPredicate) -> bool {
    matches!(
        PforTest::of(kind, pred),
        Some(PforTest::Values(_) | PforTest::InSet(_))
    )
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
    let page = PforPage::parse(body, num_rows).into_io()?;
    let mut selected: Option<Bitmap> = initial_active.and_then(|s| s.bitmap().cloned());
    let mut residual = Vec::new();
    for pred in preds {
        let Some(test) = PforTest::of(kind, pred) else {
            residual.push(pred);
            continue;
        };
        let bits = test.eval(&page, nulls.as_ref());
        let bits = match selected {
            Some(s) => s.bitwise_and(&bits),
            None => bits,
        };
        if !bits.any_set() {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        selected = Some(bits);
    }
    let sel = selected.map_or_else(
        || SelectivityVector::all(num_rows),
        SelectivityVector::from_bitmap,
    );
    if residual.is_empty() && !need_output_vector {
        return Ok((sel, None));
    }
    let vec = decode_pfor_to_vector(body, num_rows, kind, nulls)?;
    let sel = if residual.is_empty() {
        sel
    } else {
        let residual = compile_early_predicates(residual, &vec.data_type());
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
            let mut cur_sel: Option<SelectivityVector> = initial_active.cloned();
            let mut residual: Vec<&EarlyPredicate> = Vec::new();
            for pred in preds {
                let page = FsstPageRef {
                    body,
                    num_rows,
                    nulls: nulls.as_ref(),
                    initial_active: cur_sel.as_ref(),
                    fsst: tbl,
                };
                match pred {
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: ScalarValue::Utf8(target),
                    } => {
                        let next =
                            eval_fsst_eq_page(page, target.as_bytes(), &mut scratch.tmp_u64)?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    EarlyPredicate::Like(pat) => {
                        if let Some(prefix) = literal_like_prefix(pat) {
                            let next = eval_fsst_prefix_page(page, prefix, &mut scratch.tmp_u64)?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else if !need_output_vector {
                            let next = eval_fsst_like_page(page, pat, false, scratch)?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else {
                            residual.push(pred);
                        }
                    }
                    EarlyPredicate::NotLike(pat) if !need_output_vector => {
                        let next = eval_fsst_like_page(page, pat, true, scratch)?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    _ => residual.push(pred),
                }
            }
            if residual.is_empty() {
                let sel = cur_sel.unwrap_or_else(|| SelectivityVector::all(num_rows));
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
                return Ok((sel, vec));
            }
            let vec = decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)?;
            let residual = compile_early_predicates(residual, &vec.data_type());
            let sel = eval_compiled_early_predicates(&residual, &vec, cur_sel.as_ref())?;
            return Ok((sel, need_output_vector.then_some(vec)));
        }
    }

    if encoding == PageEncoding::DictBitPack
        && let (Some(dict_vec), Some(mask)) = (ctx.dict, dict_match_mask)
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            let body = &raw[body_start..];
            let sel = select_dict_codes(
                body,
                num_rows,
                dict_vec.len(),
                mask,
                nulls.as_ref(),
                initial_active,
                &mut scratch.tmp_u64,
            )?;
            let vec = if need_output_vector && sel.active_count() > 0 {
                let indices = decode_dict_codes(body, num_rows, dict_vec.len())?;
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
