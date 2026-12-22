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

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::MutableBitmap;
use goose_vector::bitmap::SelectivityVector;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringView;
use goose_vector::vector::Vector;

use crate::kernels::arith::Coefficients;
use crate::kernels::arith::flatten_dictionary;
use crate::kernels::cast::cast_vector_with_active;

/// Selects active rows that equal `expected`; SQL NULL matches neither truth value.
pub fn select_boolean(
    input: &Vector,
    expected: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let all = SelectivityVector::all(input.len());
    let rows = active.unwrap_or(&all);
    if rows.len() != input.len() {
        exn::bail!(VectorError::internal(
            "Boolean selection and input lengths differ"
        ));
    }
    if input.data_type() == DataType::Null
        || matches!(input, Vector::Constant(c) if c.value().is_null())
    {
        return Ok(SelectivityVector::empty(input.len()));
    }
    if let Vector::Dictionary(d) = input
        && d.values.data_type() == DataType::Boolean
        && !d.values.is_empty()
        && d.values.len() <= rows.active_count()
    {
        let selected = select_boolean(&d.values.to_vector(), expected, None)?;
        return Ok(map_dictionary_selection(d, rows.as_bitmap(), &selected));
    }
    let Some(input) = input.view::<goose_vector::BooleanType>() else {
        exn::bail!(VectorError::type_mismatch(format!(
            "Expected Boolean predicate, got {:?}",
            input.data_type()
        )));
    };
    match input {
        goose_vector::VectorView::Const { value, len, .. } => Ok(if value == Some(expected) {
            rows.clone()
        } else {
            SelectivityVector::empty(len)
        }),
        goose_vector::VectorView::Flat(flat) => {
            let bits = if expected {
                flat.values.clone()
            } else {
                flat.values.bitwise_not()
            };
            let bits = match flat.nulls {
                Some(valid) => valid.bitwise_and(&bits),
                None => bits,
            };
            Ok(rows.intersect(&SelectivityVector::from_bitmap(bits)))
        }
        goose_vector::VectorView::Dictionary { .. } => {
            let mut matches = MutableBitmap::new_all_unset(input.len());
            for row in rows.iter_selected() {
                if input.get(row) == Some(expected) {
                    matches.set(row);
                }
            }
            Ok(SelectivityVector::from_bitmap(matches.freeze()))
        }
    }
}

#[inline]
fn op_matches_ord(op: BinaryOp, ord: Ordering) -> bool {
    match op {
        BinaryOp::Eq => ord.is_eq(),
        BinaryOp::NotEq => ord.is_ne(),
        BinaryOp::Lt => ord.is_lt(),
        BinaryOp::LtEq => ord.is_le(),
        BinaryOp::Gt => ord.is_gt(),
        BinaryOp::GtEq => ord.is_ge(),
        _ => false,
    }
}

pub(super) fn eval_logical(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<Vector, VectorError> {
    let len = lhs.len();
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        let parse = |s: &ScalarValue| -> exn::Result<Option<bool>, VectorError> {
            match s {
                ScalarValue::Boolean(b) => Ok(Some(*b)),
                ScalarValue::Null(DataType::Boolean | DataType::Null) => Ok(None),
                _ => exn::bail!(VectorError::type_mismatch(format!(
                    "Logical operator {op} requires Boolean inputs, got {:?} and {:?}",
                    lhs.data_type(),
                    rhs.data_type()
                ))),
            }
        };
        let (l, r) = (parse(lc.value())?, parse(rc.value())?);
        let res = match op {
            BinaryOp::And => match (l, r) {
                (Some(false), _) | (_, Some(false)) => ScalarValue::Boolean(false),
                (Some(true), Some(true)) => ScalarValue::Boolean(true),
                _ => ScalarValue::Null(DataType::Boolean),
            },
            BinaryOp::Or => match (l, r) {
                (Some(true), _) | (_, Some(true)) => ScalarValue::Boolean(true),
                (Some(false), Some(false)) => ScalarValue::Boolean(false),
                _ => ScalarValue::Null(DataType::Boolean),
            },
            _ => unreachable!(),
        };
        return Ok(Vector::new_constant(res, len));
    }
    let l_flat = lhs.to_flat();
    let r_flat = rhs.to_flat();
    let (
        FlatVector::Boolean {
            values: lv,
            nulls: ln,
            ..
        },
        FlatVector::Boolean {
            values: rv,
            nulls: rn,
            ..
        },
    ) = (l_flat, r_flat)
    else {
        exn::bail!(VectorError::type_mismatch(format!(
            "Logical operator {op} requires Boolean inputs, got {:?} and {:?}",
            lhs.data_type(),
            rhs.data_type()
        )));
    };

    let (values, nulls) = if ln.is_none() && rn.is_none() {
        (
            match op {
                BinaryOp::And => lv.bitwise_and(&rv),
                BinaryOp::Or => lv.bitwise_or(&rv),
                _ => unreachable!(),
            },
            None,
        )
    } else {
        let mut values = MutableBuffer::with_capacity(lv.num_words());
        let mut validity = MutableBuffer::with_capacity(lv.num_words());
        for word in 0..lv.num_words() {
            let left_valid = ln.as_ref().map_or(u64::MAX, |bits| bits.get_word(word));
            let right_valid = rn.as_ref().map_or(u64::MAX, |bits| bits.get_word(word));
            let left = lv.get_word(word);
            let right = rv.get_word(word);
            let both_valid = left_valid & right_valid;
            let (value, valid) = match op {
                BinaryOp::And => (
                    left & right & both_valid,
                    both_valid | (left_valid & !left) | (right_valid & !right),
                ),
                BinaryOp::Or => {
                    let truth = (left_valid & left) | (right_valid & right);
                    (truth, both_valid | truth)
                }
                _ => unreachable!(),
            };
            values.push(value);
            validity.push(valid);
        }
        let valid = Bitmap::from_raw_words(validity.freeze(), len);
        (
            Bitmap::from_raw_words(values.freeze(), len),
            (!valid.all_set()).then_some(valid),
        )
    };
    Ok(Vector::Flat(FlatVector::Boolean { values, nulls, len }))
}

fn compare_constants(
    lhs: &ScalarValue,
    op: BinaryOp,
    rhs: &ScalarValue,
) -> Result<bool, VectorError> {
    if let Some(order) = lhs.sql_partial_cmp(rhs) {
        return Ok(op_matches_ord(op, order));
    }
    Err(VectorError::type_mismatch(format!(
        "Cannot compare {lhs:?} and {rhs:?}"
    )))
}

pub fn eval_comparison(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<Vector, VectorError> {
    eval_comparison_with_active(lhs, op, rhs, None)
}

pub fn eval_comparison_with_active(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    let len = lhs.len();
    if active.is_some_and(|mask| !mask.any_set()) {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        if lc.value().is_null() || rc.value().is_null() {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        return Vector::new_constant(
            ScalarValue::Boolean(compare_constants(lc.value(), op, rc.value())?),
            len,
        )
        .with_active_rows(active);
    }

    let (bm, nulls) = eval_cmp_bitmaps_inner(lhs, op, rhs, active, false)?;
    Ok(Vector::Flat(FlatVector::Boolean {
        values: bm,
        nulls,
        len,
    }))
}

/// Evaluates comparison directly into a `SelectivityVector` without allocating a Boolean Vector.
pub fn eval_cmp_selection(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<SelectivityVector, VectorError> {
    eval_cmp_selection_with_active(lhs, op, rhs, None)
}

/// Evaluates comparison into a `SelectivityVector`, skipping 64-row blocks that are all-zero in
/// `active` and fusing null + active masks into the resulting selection bitmap in one pass.
pub fn eval_cmp_selection_with_active(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let len = lhs.len();
    if len == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Some(act) = active {
        assert_eq!(act.len(), len);
        if act.is_empty_selection() {
            return Ok(SelectivityVector::empty(len));
        }
    }
    let active_bm = active.and_then(|s| s.as_bitmap());

    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        if lc.value().is_null() || rc.value().is_null() {
            return Ok(SelectivityVector::empty(len));
        }
        return if !compare_constants(lc.value(), op, rc.value())? {
            Ok(SelectivityVector::empty(len))
        } else if let Some(act) = active {
            Ok(act.clone())
        } else {
            Ok(SelectivityVector::all(len))
        };
    }
    let null_other = match (lhs, rhs) {
        (Vector::Constant(c), other) | (other, Vector::Constant(c)) if c.value().is_null() => {
            Some(other)
        }
        _ => None,
    };
    if let Some(other) = null_other {
        let lt = lhs.data_type();
        let rt = rhs.data_type();
        let dt = DataType::coerce(&lt, &rt).ok_or_else(|| {
            VectorError::type_mismatch(format!("Cannot compare {lt:?} and {rt:?}"))
        })?;
        let other_ty = other.data_type();
        if other_ty == dt
            || lt.is_wide_integer_float_pair(&rt)
            || matches!(dt, DataType::Decimal(..))
            || other_ty.widens_to(&dt)
        {
            return Ok(SelectivityVector::empty(len));
        }
    }

    let (bm, nulls) = eval_cmp_bitmaps_inner(lhs, op, rhs, active_bm, true)?;
    let selected = match (nulls, active_bm) {
        (Some(n), Some(a)) => bm.bitwise_and(&n).bitwise_and(a),
        (Some(n), None) => bm.bitwise_and(&n),
        (None, _) => bm,
    };
    Ok(SelectivityVector::from_bitmap(selected))
}

fn map_dictionary_bits(d: &DictionaryVector, active: Option<&Bitmap>, bits: &Bitmap) -> Bitmap {
    let indices = d.indices.as_slice();
    eval_masked_words(
        indices.len(),
        active,
        d.nulls.as_ref(),
        None,
        |start, _, mask| {
            eval_sparse_mask_bits(mask, |bit| bits.is_set(indices[start + bit] as usize))
        },
    )
}

fn map_dictionary_selection(
    d: &DictionaryVector,
    active: Option<&Bitmap>,
    selected: &SelectivityVector,
) -> SelectivityVector {
    let len = d.indices.len();
    if selected.is_empty_selection() {
        return SelectivityVector::empty(len);
    }
    match selected.as_bitmap() {
        None => combine_nulls(active, d.nulls.as_ref()).map_or_else(
            || SelectivityVector::all(len),
            SelectivityVector::from_bitmap,
        ),
        Some(bits) => SelectivityVector::from_bitmap(map_dictionary_bits(d, active, bits)),
    }
}

// Fixed-point and wide integer/float comparisons read the original operands directly.
fn comparison_codes(
    d: &DictionaryVector,
    active: Option<&Bitmap>,
    target: &DataType,
    exact_float_mix: bool,
) -> Option<Bitmap> {
    if exact_float_mix
        || matches!(target, DataType::Decimal(..))
        || d.values.data_type().widens_to(target)
    {
        None
    } else {
        Some(d.active_codes(active).1)
    }
}

/// Evaluate a scalar BETWEEN predicate before allocating a filter selection.
pub fn constant_matches_between(
    c: &goose_vector::ConstantVector,
    low: &ScalarValue,
    high: &ScalarValue,
) -> exn::Result<bool, VectorError> {
    if c.value().is_null() || low.is_null() || high.is_null() {
        return Ok(false);
    }
    let ge = compare_constants(c.value(), BinaryOp::GtEq, low)?;
    let le = compare_constants(c.value(), BinaryOp::LtEq, high)?;
    Ok(ge && le)
}

fn between_entries(bytes: usize) -> exn::Result<Option<EvalScratchGuard>, VectorError> {
    let mut entries = EvalScratchGuard::default();
    match entries.try_reserve_total(bytes) {
        Ok(()) => Ok(Some(entries)),
        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(None),
        Err(err) => Err(err),
    }
}

/// Fused single-pass `vec BETWEEN low AND high` selection evaluation using 64-bit word loops
/// and active-word short-circuiting.
pub fn eval_between_selection(
    vec: &Vector,
    low: &ScalarValue,
    high: &ScalarValue,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, VectorError> {
    let len = vec.len();
    if len == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Some(act) = active {
        assert_eq!(act.len(), len);
        if act.is_empty_selection() {
            return Ok(SelectivityVector::empty(len));
        }
    }
    if low.is_null() || high.is_null() {
        return Ok(SelectivityVector::empty(len));
    }

    if let Vector::Constant(c) = vec {
        return if !constant_matches_between(c, low, high)? {
            Ok(SelectivityVector::empty(len))
        } else if let Some(act) = active {
            Ok(act.clone())
        } else {
            Ok(SelectivityVector::all(len))
        };
    }

    // Compare in the stored coefficient domain only if both bounds are exactly representable.
    if let Vector::Flat(FlatVector::Decimal128 { values, nulls, .. }) = vec {
        let bound = |v: &ScalarValue| {
            goose_ir::decimal::coefficient(v)?;
            let cast = v.cast_to(&vec.data_type()).ok()?;
            if v.sql_partial_cmp(&cast)? != Ordering::Equal {
                return None;
            }
            if let ScalarValue::Decimal128(x, ..) = cast {
                Some(x)
            } else {
                None
            }
        };
        if let (Some(lo), Some(hi)) = (bound(low), bound(high)) {
            let mask = eval_prim_slice_words(
                values.as_slice(),
                active.and_then(|s| s.as_bitmap()),
                nulls.as_ref(),
                true,
                |v| v >= lo && v <= hi,
            );
            return Ok(SelectivityVector::from_bitmap(mask));
        }
    }

    let norm_i32 = |v: &ScalarValue| match (vec.data_type(), v) {
        (DataType::Int32, ScalarValue::Int64(x)) => i32::try_from(*x).ok().map(ScalarValue::Int32),
        _ => None,
    };
    let (lo, hi) = (norm_i32(low), norm_i32(high));
    let (lo_norm, hi_norm) = (lo.as_ref().unwrap_or(low), hi.as_ref().unwrap_or(high));

    let dt1 = DataType::coerce(&vec.data_type(), &lo_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            vec.data_type(),
            lo_norm.data_type()
        ))
    })?;
    let dt = DataType::coerce(&dt1, &hi_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            dt1,
            hi_norm.data_type()
        ))
    })?;

    // Preserve exact Int64 vs Float comparison (avoid lossy Int64 -> Float64 cast for |k| > 2^53).
    let int64_float_mix = vec.data_type().is_wide_integer_float_pair(&low.data_type())
        || vec
            .data_type()
            .is_wide_integer_float_pair(&high.data_type());
    let is_fast_prim = !int64_float_mix
        && matches!(
            dt,
            DataType::Int32
                | DataType::Date32
                | DataType::Int64
                | DataType::TimestampMicros
                | DataType::Float32
                | DataType::Float64
        );

    if !is_fast_prim {
        if let Vector::Dictionary(d) = vec
            && d.values.data_type() == dt
            && low.data_type() == dt
            && high.data_type() == dt
        {
            let mask = active.and_then(SelectivityVector::as_bitmap);
            if !d.values.is_empty()
                && d.values.len() <= active.map_or(len, SelectivityVector::active_count)
                && let Some(_entries) =
                    between_entries(d.values.len().div_ceil(64) * size_of::<u64>())?
                && let Ok(selected) = eval_between_selection(&d.values.to_vector(), low, high, None)
            {
                return Ok(map_dictionary_selection(d, mask, &selected));
            }
            // Same-type lanes need no coercion. Check both bounds while the
            // lane is borrowed so a second full selection is unnecessary.
            let in_range =
                |row| match (low, high) {
                    (ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) => byte_lane(vec, row)
                        .is_some_and(|v| lo.as_bytes() <= v && v <= hi.as_bytes()),
                    (ScalarValue::Binary(lo), ScalarValue::Binary(hi)) => byte_lane(vec, row)
                        .is_some_and(|v| lo.as_slice() <= v && v <= hi.as_slice()),
                    (ScalarValue::Variant(lo), ScalarValue::Variant(hi)) => vec
                        .variant_at(row)
                        .is_some_and(|v| lo.as_ref() <= v && v <= hi.as_ref()),
                    _ => {
                        let value = vec.get_scalar(row);
                        value.sql_partial_cmp(low).is_some_and(Ordering::is_ge)
                            && value.sql_partial_cmp(high).is_some_and(Ordering::is_le)
                    }
                };
            let hits = eval_masked_words(len, mask, None, None, |start, _, bits| {
                eval_sparse_mask_bits(bits, |bit| in_range(start + bit))
            });
            return Ok(SelectivityVector::from_bitmap(hits));
        }
        // The lower selection stays live while the upper predicate runs.
        let mut scratch = EvalScratchGuard::default();
        scratch.try_reserve_total(len.div_ceil(64) * size_of::<u64>())?;
        let s1 = eval_cmp_selection_with_active(
            vec,
            BinaryOp::GtEq,
            &Vector::new_constant(low.clone(), len),
            active,
        )?;
        if s1.active_count() == 0 {
            return Ok(s1);
        }
        return eval_cmp_selection_with_active(
            vec,
            BinaryOp::LtEq,
            &Vector::new_constant(high.clone(), len),
            Some(&s1),
        );
    }

    let lo_cast = lo_norm.cast_to(&dt).map_err(VectorError::from)?;
    let hi_cast = hi_norm.cast_to(&dt).map_err(VectorError::from)?;
    if let Vector::Dictionary(d) = vec
        && !d.values.is_empty()
        && d.values.len() <= active.map_or(len, SelectivityVector::active_count)
    {
        let mask = active.and_then(SelectivityVector::as_bitmap);
        let entry_bits = d.values.len().div_ceil(64) * size_of::<u64>();
        let needs_codes = !d.values.data_type().widens_to(&dt);
        let mut bytes = entry_bits * (1 + usize::from(needs_codes));
        if needs_codes && d.nulls.is_some() && mask.is_some() {
            bytes = bytes.saturating_add(len.div_ceil(64) * size_of::<u64>());
        }
        if let Some(_entries) = between_entries(bytes)? {
            let codes = comparison_codes(d, mask, &dt, false).map(SelectivityVector::from_bitmap);
            let values_vec = d.values.to_vector();
            if let Ok(selected) =
                eval_between_selection(&values_vec, &lo_cast, &hi_cast, codes.as_ref())
            {
                return Ok(map_dictionary_selection(d, mask, &selected));
            }
        }
        // Borrow lanes if the entry masks did not fit, or retry a failed
        // conversion in row order to report the first failing input.
    }
    let active_bm = active.and_then(SelectivityVector::as_bitmap);
    let mut cast_scratch = EvalScratchGuard::default();
    let casted;
    let input = if vec.data_type() == dt {
        vec
    } else {
        cast_scratch.try_reserve_total(vec.cast_workspace(&dt, active_bm.is_some()))?;
        casted = cast_vector_with_active(vec, active_bm, &dt, false)?;
        &casted
    };
    let (v_flat, dictionary) = match input {
        Vector::Flat(f) => (f, None),
        Vector::Dictionary(d) => (d.values.as_ref(), Some(d)),
        Vector::Constant(c) if c.value().is_null() => return Ok(SelectivityVector::empty(len)),
        Vector::Constant(_) => unreachable!("non-null broadcast handled before coercion"),
    };
    macro_rules! between_prim {
        ($vals:expr, $nulls:expr, $ty:ty, $lo:expr, $hi:expr, $key:path) => {{
            let lo: $ty = $lo;
            let hi: $ty = $hi;
            let (lo, hi) = ($key(lo), $key(hi));
            if lo > hi {
                return Ok(SelectivityVector::empty(len));
            }
            let in_range = |v| {
                let value = $key(v);
                value >= lo && value <= hi
            };
            let bm = if let Some(d) = dictionary {
                eval_masked_words(len, active_bm, d.nulls.as_ref(), None, |start, _, mask| {
                    eval_sparse_mask_bits(mask, |bit| {
                        let code = d.indices[start + bit] as usize;
                        $nulls.as_ref().is_none_or(|valid| valid.is_set(code))
                            && in_range($vals[code])
                    })
                })
            } else {
                eval_prim_slice_words($vals.as_slice(), active_bm, $nulls.as_ref(), true, in_range)
            };
            Ok(SelectivityVector::from_bitmap(bm))
        }};
    }

    macroweave::splice!(
        (Variant, Prim, Key) in [
            (Int32, i32, std::convert::identity),
            (Date32, i32, std::convert::identity),
            (Int64, i64, std::convert::identity),
            (TimestampMicros, i64, std::convert::identity),
            (Float32, f32, goose_vector::OrderedF32),
            (Float64, f64, goose_vector::OrderedF64),
        ] {
            match (v_flat, &lo_cast, &hi_cast) {
                #(
                    (
                        FlatVector::Variant { values, nulls },
                        ScalarValue::Variant(lo),
                        ScalarValue::Variant(hi),
                    ) => between_prim!(values, nulls, Prim, *lo, *hi, Key),
                )*
                _ => unreachable!(),
            }
        }
    )
}

#[inline]
fn eval_masked_words(
    len: usize,
    active_bm: Option<&Bitmap>,
    left: Option<&Bitmap>,
    right: Option<&Bitmap>,
    mut eval_chunk: impl FnMut(usize, usize, u64) -> u64,
) -> Bitmap {
    let num_words = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(num_words);
    for w_idx in 0..num_words {
        let start = w_idx * 64;
        let end = (start + 64).min(len);
        let bits = end - start;
        let full_mask = if bits == 64 {
            u64::MAX
        } else {
            (1u64 << bits) - 1
        };
        let base_mask = full_mask
            & active_bm.map_or(u64::MAX, |m| m.get_word(w_idx))
            & left.map_or(u64::MAX, |m| m.get_word(w_idx))
            & right.map_or(u64::MAX, |m| m.get_word(w_idx));
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        words.push(eval_chunk(start, end, base_mask) & base_mask);
    }
    Bitmap::from_raw_words(words.freeze(), len)
}

#[inline]
fn eval_sparse_mask_bits(mut mask: u64, mut pred: impl FnMut(usize) -> bool) -> u64 {
    let mut out = 0u64;
    while mask != 0 {
        let bit = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        out |= u64::from(pred(bit)) << bit;
    }
    out
}

/// Packs 64 `{0, 1}` bytes into a 64-bit word (lane `i` -> bit `i`) without branches or
/// variable shifts, allowing LLVM to auto-vectorize the upstream 64-lane comparison loop.
#[inline(always)]
fn pack_bool64(flags: &[u8; 64]) -> u64 {
    const PACK_MUL: u64 = 0x0102_0408_1020_4080;
    let chunks = flags.as_chunks::<8>().0;
    let b0 = u64::from_le_bytes(chunks[0]).wrapping_mul(PACK_MUL) >> 56;
    let b1 = u64::from_le_bytes(chunks[1]).wrapping_mul(PACK_MUL) >> 56;
    let b2 = u64::from_le_bytes(chunks[2]).wrapping_mul(PACK_MUL) >> 56;
    let b3 = u64::from_le_bytes(chunks[3]).wrapping_mul(PACK_MUL) >> 56;
    let b4 = u64::from_le_bytes(chunks[4]).wrapping_mul(PACK_MUL) >> 56;
    let b5 = u64::from_le_bytes(chunks[5]).wrapping_mul(PACK_MUL) >> 56;
    let b6 = u64::from_le_bytes(chunks[6]).wrapping_mul(PACK_MUL) >> 56;
    let b7 = u64::from_le_bytes(chunks[7]).wrapping_mul(PACK_MUL) >> 56;
    b0 | (b1 << 8) | (b2 << 16) | (b3 << 24) | (b4 << 32) | (b5 << 40) | (b6 << 48) | (b7 << 56)
}

#[inline]
fn eval_prim_slice_words<T: Copy>(
    vals: &[T],
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    fuse_nulls: bool,
    mut pred: impl FnMut(T) -> bool,
) -> Bitmap {
    eval_masked_words(
        vals.len(),
        active_bm,
        if fuse_nulls { nulls_bm } else { None },
        None,
        |start, end, _| {
            let slice = &vals[start..end];
            if let Ok(chunk) = <&[T; 64]>::try_from(slice) {
                let mut flags = [0u8; 64];
                for i in 0..64 {
                    flags[i] = u8::from(pred(chunk[i]));
                }
                return pack_bool64(&flags);
            }
            let mut word = 0u64;
            for (bit, &v) in slice.iter().enumerate() {
                word |= u64::from(pred(v)) << bit;
            }
            word
        },
    )
}

#[inline]
fn eval_prim_pair_words<T: Copy>(
    l_vals: &[T],
    r_vals: &[T],
    active_bm: Option<&Bitmap>,
    left: Option<&Bitmap>,
    right: Option<&Bitmap>,
    mut pred: impl FnMut(T, T) -> bool,
) -> Bitmap {
    eval_masked_words(l_vals.len(), active_bm, left, right, |start, end, _| {
        let ls = &l_vals[start..end];
        let rs = &r_vals[start..end];
        if let (Ok(lc), Ok(rc)) = (<&[T; 64]>::try_from(ls), <&[T; 64]>::try_from(rs)) {
            let mut flags = [0u8; 64];
            for i in 0..64 {
                flags[i] = u8::from(pred(lc[i], rc[i]));
            }
            return pack_bool64(&flags);
        }
        let mut word = 0u64;
        for (bit, (&lv, &rv)) in ls.iter().zip(rs.iter()).enumerate() {
            word |= u64::from(pred(lv, rv)) << bit;
        }
        word
    })
}

pub(super) enum FloatValues<'a> {
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Constant(f64),
}

impl<'a> FloatValues<'a> {
    pub(super) fn new(vector: &'a Vector) -> Option<Self> {
        match vector {
            Vector::Flat(FlatVector::Float32 { values, .. }) => {
                Some(Self::Float32(values.as_slice()))
            }
            Vector::Flat(FlatVector::Float64 { values, .. }) => {
                Some(Self::Float64(values.as_slice()))
            }
            Vector::Constant(c) => match *c.value() {
                ScalarValue::Float32(v) => Some(Self::Constant(f64::from(v))),
                ScalarValue::Float64(v) => Some(Self::Constant(v)),
                _ => None,
            },
            _ => None,
        }
    }

    pub(super) fn get(&self, row: usize) -> f64 {
        match self {
            Self::Float32(values) => f64::from(values[row]),
            Self::Float64(values) => values[row],
            Self::Constant(value) => *value,
        }
    }
}

fn eval_order_words(
    len: usize,
    active: Option<&Bitmap>,
    left: Option<&Bitmap>,
    right: Option<&Bitmap>,
    op: BinaryOp,
    mut compare: impl FnMut(usize) -> Option<Ordering>,
) -> Bitmap {
    eval_masked_words(len, active, left, right, |start, _, mask| {
        eval_sparse_mask_bits(mask, |i| {
            compare(start + i).is_some_and(|o| op_matches_ord(op, o))
        })
    })
}

pub(super) fn byte_lane(input: &Vector, row: usize) -> Option<&[u8]> {
    Some(match input.decoded_row(row)? {
        goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i) => {
            views[i].as_bytes(buffers)
        }
        goose_vector::DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, i) => {
            views[i].0.as_bytes(buffers)
        }
        goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s)) => s.as_bytes(),
        goose_vector::DecodedRow::Constant(ScalarValue::Binary(b)) => b.as_slice(),
        _ => unreachable!(),
    })
}

// Only a projected Boolean needs a separate validity bitmap. Selection
// loops intersect the active and operand words directly in eval_masked_words.
fn combine_three_nulls(
    a: Option<&Bitmap>,
    b: Option<&Bitmap>,
    c: Option<&Bitmap>,
) -> Option<Bitmap> {
    match (a, b, c) {
        (None, None, None) => None,
        (Some(x), None, None) | (None, Some(x), None) | (None, None, Some(x)) => Some(x.clone()),
        (Some(x), Some(y), None) | (Some(x), None, Some(y)) | (None, Some(x), Some(y)) => {
            Some(x.bitwise_and(y))
        }
        (Some(x), Some(y), Some(z)) => {
            let len = x.len();
            let nw = x.num_words();
            let mut words = MutableBuffer::<u64>::with_capacity(nw);
            for i in 0..nw {
                words.push(x.get_word(i) & y.get_word(i) & z.get_word(i));
            }
            Some(Bitmap::from_raw_words(words.freeze(), len))
        }
    }
}

fn eval_encoded_order(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&Bitmap>,
    fuse_nulls_and_active: bool,
    compare: impl FnMut(usize) -> Option<Ordering>,
) -> (Bitmap, Option<Bitmap>) {
    let len = lhs.len();
    let bits = eval_order_words(len, active, None, None, op, compare);
    let valid = if fuse_nulls_and_active {
        None
    } else if !lhs.may_have_nulls() && !rhs.may_have_nulls() {
        active.cloned()
    } else {
        // Construct combined validity (including active selection) in a single bitmap
        // directly from borrowed lanes so encoded operands never allocate extra bitmaps
        // alongside `bits` and the combined result.
        let mut out = MutableBitmap::with_capacity(len);
        let mut any_null = false;
        for row in 0..len {
            let v = active.is_none_or(|mask| mask.is_set(row))
                && lhs.decoded_row(row).is_some()
                && rhs.decoded_row(row).is_some();
            if !v {
                any_null = true;
            }
            out.push(v);
        }
        any_null.then(|| out.freeze())
    };
    (bits, valid)
}

fn eval_cmp_bitmaps_inner(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active_bm: Option<&Bitmap>,
    fuse_nulls_and_active: bool,
) -> exn::Result<(Bitmap, Option<Bitmap>), VectorError> {
    let len = lhs.len();
    let output_validity = |left: Option<&Bitmap>, right: Option<&Bitmap>| {
        if fuse_nulls_and_active {
            None
        } else {
            combine_three_nulls(left, right, active_bm)
        }
    };
    let rhs_norm_holder;
    let rhs_eff = match (lhs.data_type(), rhs) {
        (DataType::Int32, Vector::Constant(c)) => {
            if let ScalarValue::Int64(x) = *c.value() {
                if let Ok(x32) = i32::try_from(x) {
                    rhs_norm_holder = Vector::new_constant(ScalarValue::Int32(x32), len);
                    &rhs_norm_holder
                } else {
                    rhs
                }
            } else {
                rhs
            }
        }
        _ => rhs,
    };

    let dt = DataType::coerce(&lhs.data_type(), &rhs_eff.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            lhs.data_type(),
            rhs_eff.data_type()
        ))
    })?;
    let lhs_type = lhs.data_type();
    let rhs_type = rhs_eff.data_type();
    let exact_float_mix = lhs_type.is_wide_integer_float_pair(&rhs_type);
    let dictionary = match (lhs, rhs_eff) {
        (Vector::Dictionary(d), Vector::Constant(c)) => Some((d, c, op)),
        (Vector::Constant(c), Vector::Dictionary(d)) => {
            op.flip_comparison().map(|flipped| (d, c, flipped))
        }
        _ => None,
    };
    if let Some((d, c, effective_op)) = dictionary {
        if c.value().is_null() {
            if exact_float_mix
                || matches!(dt, DataType::Decimal(..))
                || d.values.data_type().widens_to(&dt)
            {
                return Ok((
                    Bitmap::new_all_unset(len),
                    (!fuse_nulls_and_active).then(|| Bitmap::new_all_unset(len)),
                ));
            }
        } else {
            let n = d.values.len();
            if n > 0 && n <= active_bm.map_or(len, Bitmap::count_ones) {
                let scalar_payload = match c.value() {
                    ScalarValue::Utf8(s) => s.len(),
                    ScalarValue::Binary(b) => b.len(),
                    _ => 0,
                };
                let needs_codes = !exact_float_mix
                    && !matches!(dt, DataType::Decimal(..))
                    && !d.values.data_type().widens_to(&dt);
                let entry_bits = n.div_ceil(8);
                let entry_nulls = usize::from(
                    d.values.may_have_nulls() || (!fuse_nulls_and_active && needs_codes),
                );
                let entry_scratch =
                    entry_bits.saturating_mul(1 + usize::from(needs_codes) + entry_nulls);
                let mut payload = goose_vector::eval_memory::EvalScratchGuard::default();
                let admitted = payload
                    .try_reserve_total(scalar_payload.saturating_add(entry_scratch))
                    .is_ok();
                if admitted {
                    let codes = comparison_codes(d, active_bm, &dt, exact_float_mix);
                    let constant = Vector::Constant(c.with_len(n));
                    let values_vec = d.values.to_vector();
                    // On a cast error, fall through to report the first failure in input order.
                    let dict_cmp = eval_cmp_bitmaps_inner(
                        &values_vec,
                        effective_op,
                        &constant,
                        codes.as_ref(),
                        fuse_nulls_and_active,
                    );
                    drop(codes);
                    drop(constant);
                    if let Ok((bits, nulls)) = dict_cmp {
                        if fuse_nulls_and_active {
                            let matches = match nulls {
                                Some(valid) => bits.bitwise_and(&valid),
                                None => bits,
                            };
                            let out = if !matches.any_set() {
                                Bitmap::new_all_unset(len)
                            } else if matches.all_set() {
                                combine_nulls(active_bm, d.nulls.as_ref())
                                    .unwrap_or_else(|| Bitmap::new_all_set(len))
                            } else {
                                map_dictionary_bits(d, active_bm, &matches)
                            };
                            return Ok((out, None));
                        }
                        let out = map_dictionary_bits(d, active_bm, &bits);
                        drop(bits);
                        let valid = match nulls {
                            Some(valid) => {
                                let mapped = map_dictionary_bits(d, active_bm, &valid);
                                (!mapped.all_set()).then_some(mapped)
                            }
                            None => combine_nulls(d.nulls.as_ref(), active_bm),
                        };
                        return Ok((out, valid));
                    }
                }
            }
        }
    }
    // Same-type encoded inputs need no coercion. Primitive comparisons
    // use the typed readers below after broadcast normalization.
    if lhs_type == rhs_type
        && (matches!(lhs, Vector::Dictionary(_)) || matches!(rhs_eff, Vector::Dictionary(_)))
        && (dt.is_variable_width() || matches!(dt, DataType::Boolean | DataType::Decimal(..)))
    {
        return Ok(eval_encoded_order(
            lhs,
            op,
            rhs_eff,
            active_bm,
            fuse_nulls_and_active,
            |i| match dt {
                DataType::Utf8 | DataType::Binary => {
                    Some(byte_lane(lhs, i)?.cmp(byte_lane(rhs_eff, i)?))
                }
                DataType::Variant => Some(lhs.variant_at(i)?.cmp(&rhs_eff.variant_at(i)?)),
                DataType::Boolean | DataType::Decimal(..) => {
                    lhs.get_scalar(i).sql_partial_cmp(&rhs_eff.get_scalar(i))
                }
                _ => unreachable!(),
            },
        ));
    }
    if matches!(dt, DataType::Decimal(..)) || exact_float_mix {
        if matches!(lhs, Vector::Dictionary(_)) || matches!(rhs_eff, Vector::Dictionary(_)) {
            if exact_float_mix {
                let (ints, floats, int_type, reverse) = if lhs_type.is_float() {
                    (rhs_eff, lhs, &rhs_type, true)
                } else {
                    (lhs, rhs_eff, &lhs_type, false)
                };
                let is_signed = *int_type == DataType::Int64;
                return Ok(eval_encoded_order(
                    lhs,
                    op,
                    rhs_eff,
                    active_bm,
                    fuse_nulls_and_active,
                    |row| {
                        let int_row = ints.decoded_row(row)?;
                        let flt_row = floats.decoded_row(row)?;
                        let float = match flt_row {
                            goose_vector::DecodedRow::Flat(
                                FlatVector::Float32 { values, .. },
                                fi,
                            ) => f64::from(values[fi]),
                            goose_vector::DecodedRow::Flat(
                                FlatVector::Float64 { values, .. },
                                fi,
                            ) => values[fi],
                            goose_vector::DecodedRow::Constant(ScalarValue::Float32(x)) => {
                                f64::from(*x)
                            }
                            goose_vector::DecodedRow::Constant(ScalarValue::Float64(x)) => *x,
                            _ => return None,
                        };
                        let cmp = if is_signed {
                            let value = match int_row {
                                goose_vector::DecodedRow::Flat(
                                    FlatVector::Int64 { values, .. },
                                    ii,
                                ) => values[ii],
                                goose_vector::DecodedRow::Constant(ScalarValue::Int64(x)) => *x,
                                _ => return None,
                            };
                            goose_ir::types::cmp_i64_f64(value, float)
                        } else {
                            let value = match int_row {
                                goose_vector::DecodedRow::Flat(
                                    FlatVector::UInt64 { values, .. },
                                    ii,
                                ) => values[ii],
                                goose_vector::DecodedRow::Constant(ScalarValue::UInt64(x)) => *x,
                                _ => return None,
                            };
                            goose_ir::types::cmp_u64_f64(value, float)
                        };
                        cmp.map(|ord| if reverse { ord.reverse() } else { ord })
                    },
                ));
            }
            let is_fixed_point = |ty: &DataType| {
                matches!(
                    ty,
                    DataType::Null
                        | DataType::Decimal(..)
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                )
            };
            if !is_fixed_point(&lhs_type) || !is_fixed_point(&rhs_type) {
                exn::bail!(VectorError::type_mismatch("Expected fixed-point operand"));
            }
            let coeff = |v: &Vector, row: usize| -> Option<(i128, i8)> {
                Some(match v.decoded_row(row)? {
                    goose_vector::DecodedRow::Flat(
                        FlatVector::Decimal128 { values, scale, .. },
                        i,
                    ) => (values[i], *scale),
                    goose_vector::DecodedRow::Flat(FlatVector::Int8 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::Int16 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::Int32 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::Int64 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::UInt8 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::UInt16 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::UInt32 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Flat(FlatVector::UInt64 { values, .. }, i) => {
                        (i128::from(values[i]), 0)
                    }
                    goose_vector::DecodedRow::Constant(sv) => goose_ir::decimal::coefficient(sv)?,
                    _ => return None,
                })
            };
            return Ok(eval_encoded_order(
                lhs,
                op,
                rhs_eff,
                active_bm,
                fuse_nulls_and_active,
                |row| {
                    let (lc, ls) = coeff(lhs, row)?;
                    let (rc, rs) = coeff(rhs_eff, row)?;
                    Some(if ls == rs {
                        lc.cmp(&rc)
                    } else {
                        goose_ir::decimal::compare(lc, ls, rc, rs)
                    })
                },
            ));
        }
        let lhs = flatten_dictionary(lhs)?;
        let rhs = flatten_dictionary(rhs_eff)?;
        if matches!(lhs.as_ref(), Vector::Constant(c) if c.value().is_null())
            || matches!(rhs.as_ref(), Vector::Constant(c) if c.value().is_null())
        {
            return Ok((
                Bitmap::new_all_unset(len),
                (!fuse_nulls_and_active).then(|| Bitmap::new_all_unset(len)),
            ));
        }
        let left = lhs.null_bitmap();
        let right = rhs.null_bitmap();
        let bits = if exact_float_mix {
            let (ints, floats, int_type, reverse) = if lhs_type.is_float() {
                (&*rhs, &*lhs, &rhs_type, true)
            } else {
                (&*lhs, &*rhs, &lhs_type, false)
            };
            let (ints, _) = Coefficients::from_vector(ints).expect("integer operands");
            let floats = FloatValues::new(floats).expect("float operands");
            eval_order_words(len, active_bm, left.as_ref(), right.as_ref(), op, |i| {
                let value = ints.get(i);
                let float = floats.get(i);
                let cmp = if *int_type == DataType::Int64 {
                    goose_ir::types::cmp_i64_f64(value as i64, float)
                } else {
                    goose_ir::types::cmp_u64_f64(value as u64, float)
                };
                cmp.map(|ord| if reverse { ord.reverse() } else { ord })
            })
        } else {
            let (lhs, ls) = Coefficients::from_vector(&lhs)
                .ok_or_else(|| VectorError::type_mismatch("Expected fixed-point operand"))?;
            let (rhs, rs) = Coefficients::from_vector(&rhs)
                .ok_or_else(|| VectorError::type_mismatch("Expected fixed-point operand"))?;
            if ls == rs {
                eval_order_words(len, active_bm, left.as_ref(), right.as_ref(), op, |i| {
                    Some(lhs.get(i).cmp(&rhs.get(i)))
                })
            } else {
                eval_order_words(len, active_bm, left.as_ref(), right.as_ref(), op, |i| {
                    Some(goose_ir::decimal::compare(lhs.get(i), ls, rhs.get(i), rs))
                })
            }
        };
        return Ok((bits, output_validity(left.as_ref(), right.as_ref())));
    }
    if dt == DataType::Null {
        return Ok((
            Bitmap::new_all_unset(len),
            (!fuse_nulls_and_active).then(|| Bitmap::new_all_unset(len)),
        ));
    }

    let (left, right);
    let lhs_cast = if lhs_type != dt {
        left = cast_vector_with_active(lhs, active_bm, &dt, false)?;
        &left
    } else {
        lhs
    };
    let rhs_cast = if rhs_type != dt {
        right = cast_vector_with_active(rhs_eff, active_bm, &dt, false)?;
        &right
    } else {
        rhs_eff
    };
    // Preserve coercion order, then put the broadcast on the scalar side
    // of the typed loop. DISTINCT also uses this equality path.
    let (lhs_cast, op, rhs_cast) = if matches!(lhs_cast, Vector::Constant(_)) {
        (
            rhs_cast,
            op.flip_comparison().expect("comparison operator"),
            lhs_cast,
        )
    } else {
        (lhs_cast, op, rhs_cast)
    };
    if let Vector::Constant(c) = rhs_cast {
        if c.value().is_null() {
            return Ok((
                Bitmap::new_all_unset(len),
                (!fuse_nulls_and_active).then(|| Bitmap::new_all_unset(len)),
            ));
        }
        let bytes = match c.value() {
            ScalarValue::Utf8(s) => Some(s.as_bytes()),
            ScalarValue::Binary(b) => Some(b.as_slice()),
            _ => None,
        };
        if let Some(bytes) = bytes {
            let nulls = lhs_cast.null_bitmap();
            let compare = |value: &[u8]| match op {
                BinaryOp::Eq => value == bytes,
                BinaryOp::NotEq => value != bytes,
                _ => op_matches_ord(op, value.cmp(bytes)),
            };
            let bits = match lhs_cast {
                Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls: None,
                }) if active_bm.is_none() => {
                    eval_prim_slice_words(views.as_slice(), None, None, true, |view| {
                        compare(view.as_bytes(buffers))
                    })
                }
                Vector::Flat(FlatVector::Binary {
                    views,
                    buffers,
                    nulls: None,
                }) if active_bm.is_none() => {
                    eval_prim_slice_words(views.as_slice(), None, None, true, |view| {
                        compare(view.0.as_bytes(buffers))
                    })
                }
                _ => eval_masked_words(len, active_bm, nulls.as_ref(), None, |start, _, mask| {
                    eval_sparse_mask_bits(mask, |bit| {
                        byte_lane(lhs_cast, start + bit).is_some_and(compare)
                    })
                }),
            };
            return Ok((bits, output_validity(nulls.as_ref(), None)));
        }
    }

    macro_rules! cmp_prim {
        ($variant:ident, $ty:ty, $lvec:expr, $rvec:expr) => {
            cmp_prim!($variant, $ty, $lvec, $rvec, std::convert::identity)
        };
        ($variant:ident, $ty:ty, $lvec:expr, $rvec:expr, $key:path) => {{
            if !matches!($lvec, Vector::Flat(_)) || matches!($rvec, Vector::Dictionary(_)) {
                let read = |v: &Vector, row| {
                    Some($key(match v.decoded_row(row)? {
                        goose_vector::DecodedRow::Flat(FlatVector::$variant { values, .. }, i) => {
                            values[i]
                        }
                        goose_vector::DecodedRow::Constant(sv) => extract_prim::<$ty>(sv),
                        _ => unreachable!(),
                    }))
                };
                return Ok(eval_encoded_order(
                    $lvec,
                    op,
                    $rvec,
                    active_bm,
                    fuse_nulls_and_active,
                    |row| Some(read($lvec, row)?.cmp(&read($rvec, row)?)),
                ));
            }
            let Vector::Flat(FlatVector::$variant {
                values: l_vals_buf,
                nulls: l_nulls,
            }) = $lvec
            else {
                unreachable!()
            };
            let l_vals = l_vals_buf.as_slice();
            match $rvec {
                Vector::Constant(c) => {
                    let rv = $key(extract_prim::<$ty>(c.value()));
                    macro_rules! slice_op {
                        ($cmp_fn:expr) => {
                            eval_prim_slice_words(
                                l_vals,
                                active_bm,
                                l_nulls.as_ref(),
                                fuse_nulls_and_active,
                                $cmp_fn,
                            )
                        };
                    }
                    let bm = match op {
                        BinaryOp::Eq => slice_op!(|lv| $key(lv) == rv),
                        BinaryOp::NotEq => slice_op!(|lv| $key(lv) != rv),
                        BinaryOp::Lt => slice_op!(|lv| $key(lv) < rv),
                        BinaryOp::LtEq => slice_op!(|lv| $key(lv) <= rv),
                        BinaryOp::Gt => slice_op!(|lv| $key(lv) > rv),
                        BinaryOp::GtEq => slice_op!(|lv| $key(lv) >= rv),
                        _ => unreachable!(),
                    };
                    let ret_nulls = if fuse_nulls_and_active {
                        None
                    } else {
                        combine_nulls(l_nulls.as_ref(), active_bm)
                    };
                    (bm, ret_nulls)
                }
                Vector::Flat(FlatVector::$variant {
                    values: r_vals_buf,
                    nulls: r_nulls,
                }) => {
                    let r_vals = r_vals_buf.as_slice();
                    macro_rules! pair_op {
                        ($cmp_fn:expr) => {
                            eval_prim_pair_words(
                                l_vals,
                                r_vals,
                                active_bm,
                                l_nulls.as_ref(),
                                r_nulls.as_ref(),
                                $cmp_fn,
                            )
                        };
                    }
                    let bm = match op {
                        BinaryOp::Eq => pair_op!(|lv, rv| $key(lv) == $key(rv)),
                        BinaryOp::NotEq => pair_op!(|lv, rv| $key(lv) != $key(rv)),
                        BinaryOp::Lt => pair_op!(|lv, rv| $key(lv) < $key(rv)),
                        BinaryOp::LtEq => pair_op!(|lv, rv| $key(lv) <= $key(rv)),
                        BinaryOp::Gt => pair_op!(|lv, rv| $key(lv) > $key(rv)),
                        BinaryOp::GtEq => pair_op!(|lv, rv| $key(lv) >= $key(rv)),
                        _ => unreachable!(),
                    };
                    (bm, output_validity(l_nulls.as_ref(), r_nulls.as_ref()))
                }
                _ => unreachable!(),
            }
        }};
    }

    let res = match dt {
        DataType::Decimal(..) | DataType::Null => unreachable!(),
        DataType::Int32 => cmp_prim!(Int32, i32, lhs_cast, rhs_cast),
        DataType::Int8 => cmp_prim!(Int8, i8, lhs_cast, rhs_cast),
        DataType::Int16 => cmp_prim!(Int16, i16, lhs_cast, rhs_cast),
        DataType::UInt8 => cmp_prim!(UInt8, u8, lhs_cast, rhs_cast),
        DataType::UInt16 => cmp_prim!(UInt16, u16, lhs_cast, rhs_cast),
        DataType::UInt32 => cmp_prim!(UInt32, u32, lhs_cast, rhs_cast),
        DataType::UInt64 => cmp_prim!(UInt64, u64, lhs_cast, rhs_cast),
        DataType::Date32 => cmp_prim!(Date32, i32, lhs_cast, rhs_cast),
        DataType::Int64 => cmp_prim!(Int64, i64, lhs_cast, rhs_cast),
        DataType::TimestampMicros => cmp_prim!(TimestampMicros, i64, lhs_cast, rhs_cast),
        DataType::Float32 => cmp_prim!(Float32, f32, lhs_cast, rhs_cast, goose_vector::OrderedF32),
        DataType::Float64 => cmp_prim!(Float64, f64, lhs_cast, rhs_cast, goose_vector::OrderedF64),
        DataType::Boolean => {
            let FlatVector::Boolean {
                values: lv,
                nulls: ln,
                ..
            } = lhs_cast.to_flat()
            else {
                unreachable!()
            };
            let right;
            let (rv, broadcast, rn) = match rhs_cast {
                Vector::Constant(c) => {
                    let ScalarValue::Boolean(value) = *c.value() else {
                        unreachable!()
                    };
                    (None, if value { u64::MAX } else { 0 }, None)
                }
                _ => {
                    right = rhs_cast.to_flat();
                    let FlatVector::Boolean { values, nulls, .. } = &right else {
                        unreachable!()
                    };
                    (Some(values), 0, nulls.as_ref())
                }
            };
            let bits = eval_masked_words(len, active_bm, ln.as_ref(), rn, |start, _, _| {
                let lw = lv.get_word(start / 64);
                let rw = rv.map_or(broadcast, |values| values.get_word(start / 64));
                match op {
                    BinaryOp::Eq => !(lw ^ rw),
                    BinaryOp::NotEq => lw ^ rw,
                    BinaryOp::Lt => (!lw) & rw,
                    BinaryOp::LtEq => (!lw) | rw,
                    BinaryOp::Gt => lw & (!rw),
                    BinaryOp::GtEq => lw | (!rw),
                    _ => unreachable!(),
                }
            });
            (bits, output_validity(ln.as_ref(), rn))
        }
        DataType::Binary => {
            let (
                FlatVector::Binary {
                    views: left,
                    buffers: lb,
                    nulls: ln,
                },
                FlatVector::Binary {
                    views: right,
                    buffers: rb,
                    nulls: rn,
                },
            ) = (lhs_cast.try_to_flat()?, rhs_cast.try_to_flat()?)
            else {
                unreachable!()
            };
            let bits = eval_masked_words(
                len,
                active_bm,
                ln.as_ref(),
                rn.as_ref(),
                |start, _, mask| {
                    eval_sparse_mask_bits(mask, |i| {
                        let row = start + i;
                        op_matches_ord(op, left[row].0.cmp_view(&right[row].0, &lb, &rb))
                    })
                },
            );
            (bits, output_validity(ln.as_ref(), rn.as_ref()))
        }
        DataType::Utf8 => {
            let l_holder;
            let (l_views, l_bufs, l_nulls) = match lhs_cast {
                Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                }) => (views, buffers, nulls),
                _ => {
                    l_holder = lhs_cast.to_flat();
                    let FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } = &l_holder
                    else {
                        unreachable!()
                    };
                    (views, buffers, nulls)
                }
            };
            let l_views_slice = l_views.as_slice();
            let cmp_view =
                |lv: &StringView,
                 rv: &StringView,
                 r_bufs: &[goose_vector::vector::StringBuffer]| match op {
                    BinaryOp::Eq => lv.eq_view(rv, l_bufs, r_bufs),
                    BinaryOp::NotEq => !lv.eq_view(rv, l_bufs, r_bufs),
                    _ => op_matches_ord(op, lv.cmp_view(rv, l_bufs, r_bufs)),
                };
            let r_holder;
            let (r_views, r_bufs, r_nulls) = match rhs_cast {
                Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                }) => (views, buffers, nulls),
                _ => {
                    r_holder = rhs_cast.to_flat();
                    let FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } = &r_holder
                    else {
                        unreachable!()
                    };
                    (views, buffers, nulls)
                }
            };
            let r_views_slice = r_views.as_slice();
            let bm = eval_masked_words(
                len,
                active_bm,
                l_nulls.as_ref(),
                r_nulls.as_ref(),
                |start, _end, valid_mask| {
                    eval_sparse_mask_bits(valid_mask, |bit| {
                        cmp_view(
                            &l_views_slice[start + bit],
                            &r_views_slice[start + bit],
                            r_bufs,
                        )
                    })
                },
            );
            (bm, output_validity(l_nulls.as_ref(), r_nulls.as_ref()))
        }
        DataType::Variant => {
            let l_holder;
            let (l_slices, l_arena, l_nulls) = match lhs_cast {
                Vector::Flat(FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                }) => (slices, arena, nulls),
                _ => {
                    l_holder = lhs_cast.to_flat();
                    let FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } = &l_holder
                    else {
                        unreachable!()
                    };
                    (slices, arena, nulls)
                }
            };
            let l_slices_s = l_slices.as_slice();
            let l_arena_s = l_arena.as_slice();
            let cmp_variant = |lv: goose_ir::VariantRef<'_>, rv: goose_ir::VariantRef<'_>| match op
            {
                BinaryOp::Eq => lv == rv,
                BinaryOp::NotEq => lv != rv,
                _ => op_matches_ord(op, lv.cmp(&rv)),
            };
            match rhs_cast {
                Vector::Constant(c) => {
                    let ScalarValue::Variant(rv_val) = c.value() else {
                        unreachable!()
                    };
                    let rv = rv_val.as_ref();
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        l_nulls.as_ref(),
                        None,
                        |start, _end, valid_mask| {
                            eval_sparse_mask_bits(valid_mask, |bit| {
                                cmp_variant(l_slices_s[start + bit].as_variant(l_arena_s), rv)
                            })
                        },
                    );
                    (
                        bm,
                        if fuse_nulls_and_active {
                            None
                        } else {
                            combine_nulls(l_nulls.as_ref(), active_bm)
                        },
                    )
                }
                _ => {
                    let r_holder;
                    let (r_slices, r_arena, r_nulls) = match rhs_cast {
                        Vector::Flat(FlatVector::Variant {
                            slices,
                            arena,
                            nulls,
                        }) => (slices, arena, nulls),
                        _ => {
                            r_holder = rhs_cast.to_flat();
                            let FlatVector::Variant {
                                slices,
                                arena,
                                nulls,
                            } = &r_holder
                            else {
                                unreachable!()
                            };
                            (slices, arena, nulls)
                        }
                    };
                    let r_slices_s = r_slices.as_slice();
                    let r_arena_s = r_arena.as_slice();
                    let bm = eval_masked_words(
                        len,
                        active_bm,
                        l_nulls.as_ref(),
                        r_nulls.as_ref(),
                        |start, _end, valid_mask| {
                            eval_sparse_mask_bits(valid_mask, |bit| {
                                cmp_variant(
                                    l_slices_s[start + bit].as_variant(l_arena_s),
                                    r_slices_s[start + bit].as_variant(r_arena_s),
                                )
                            })
                        },
                    );
                    (bm, output_validity(l_nulls.as_ref(), r_nulls.as_ref()))
                }
            }
        }
        _ => exn::bail!(VectorError::type_mismatch(format!(
            "Unsupported comparison type: {dt:?}"
        ))),
    };
    Ok(res)
}

trait FromScalarPrim {
    fn from_scalar(s: &ScalarValue) -> Self;
}

impl FromScalarPrim for i8 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int8(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i16 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int16(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u8 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt8(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u16 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt16(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt32(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for u64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::UInt64(x) => *x,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x,
            ScalarValue::Int64(x) => *x as i32,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for i64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for f32 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Float32(x) => *x,
            ScalarValue::Float64(x) => *x as f32,
            ScalarValue::Int32(x) => *x as f32,
            ScalarValue::Int64(x) => *x as f32,
            _ => unreachable!(),
        }
    }
}

impl FromScalarPrim for f64 {
    fn from_scalar(s: &ScalarValue) -> Self {
        match s {
            ScalarValue::Float64(x) => *x,
            ScalarValue::Float32(x) => *x as f64,
            ScalarValue::Int32(x) => *x as f64,
            ScalarValue::Int64(x) => *x as f64,
            _ => unreachable!(),
        }
    }
}

fn extract_prim<T: FromScalarPrim>(s: &ScalarValue) -> T {
    T::from_scalar(s)
}

pub fn eval_is_null(vec: &Vector, negated: bool) -> Vector {
    let len = vec.len();
    match vec.null_bitmap() {
        None => Vector::new_constant(ScalarValue::Boolean(negated), len),
        Some(nulls) => {
            let bm = if negated { nulls } else { nulls.bitwise_not() };
            Vector::Flat(FlatVector::Boolean {
                values: bm,
                nulls: None,
                len,
            })
        }
    }
}
