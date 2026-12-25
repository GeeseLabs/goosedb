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

//! Fused single-pass `BETWEEN` selection kernels.

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::bitmap::SelectivityVector;
use goose_vector::error::VectorError;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::kernels::cast::cast_vector_with_active;
use crate::kernels::cmp::eval_cmp_selection_with_active;
use crate::kernels::cmp_words::byte_lane;
use crate::kernels::cmp_words::compare_constants;
use crate::kernels::cmp_words::comparison_codes;
use crate::kernels::cmp_words::eval_masked_words;
use crate::kernels::cmp_words::eval_prim_slice_words;
use crate::kernels::cmp_words::eval_sparse_mask_bits;
use crate::kernels::cmp_words::map_dictionary_selection;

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
                active.and_then(|s| s.bitmap()),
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

    let dt1 = DataType::super_type(&vec.data_type(), &lo_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            vec.data_type(),
            lo_norm.data_type()
        ))
    })?;
    let dt = DataType::super_type(&dt1, &hi_norm.data_type()).ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot compare {:?} and {:?}",
            dt1,
            hi_norm.data_type()
        ))
    })?;

    let is_fast_prim = !crate::common_type::needs_exact_bounds(
        &dt,
        [&vec.data_type(), &lo_norm.data_type(), &hi_norm.data_type()],
    ) && matches!(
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
            let mask = active.and_then(SelectivityVector::bitmap);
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
        let mask = active.and_then(SelectivityVector::bitmap);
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
    let active_bm = active.and_then(SelectivityVector::bitmap);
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
