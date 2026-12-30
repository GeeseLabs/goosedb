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

//! Word-level bitmap packing, masked chunk loops, and borrowed lane readers for comparisons.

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
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

#[inline]
pub(crate) fn op_matches_ord(op: BinaryOp, ord: Ordering) -> bool {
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

pub(crate) fn compare_constants(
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

pub(crate) fn map_dictionary_bits(
    d: &DictionaryVector,
    active: Option<&Bitmap>,
    bits: &Bitmap,
) -> Bitmap {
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

pub(crate) fn map_dictionary_selection(
    d: &DictionaryVector,
    active: Option<&Bitmap>,
    selected: &SelectivityVector,
) -> SelectivityVector {
    let len = d.indices.len();
    if selected.is_empty_selection() {
        return SelectivityVector::empty(len);
    }
    match selected.bitmap() {
        None => combine_nulls(active, d.nulls.as_ref()).map_or_else(
            || SelectivityVector::all(len),
            SelectivityVector::from_bitmap,
        ),
        Some(bits) => SelectivityVector::from_bitmap(map_dictionary_bits(d, active, bits)),
    }
}

// Fixed-point and wide integer/float comparisons read the original operands directly.
pub(crate) fn comparison_codes(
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

#[inline]
pub(crate) fn eval_masked_words(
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
pub(crate) fn eval_sparse_mask_bits(mut mask: u64, mut pred: impl FnMut(usize) -> bool) -> u64 {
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
pub(crate) fn eval_prim_slice_words<T: Copy>(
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
        |start, end, mask| {
            if active_bm.is_some() && mask != u64::MAX {
                return eval_sparse_mask_bits(mask, |i| pred(vals[start + i]));
            }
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
pub(crate) fn eval_prim_pair_words<T: Copy>(
    l_vals: &[T],
    r_vals: &[T],
    active_bm: Option<&Bitmap>,
    left: Option<&Bitmap>,
    right: Option<&Bitmap>,
    mut pred: impl FnMut(T, T) -> bool,
) -> Bitmap {
    eval_masked_words(l_vals.len(), active_bm, left, right, |start, end, mask| {
        if active_bm.is_some() && mask != u64::MAX {
            return eval_sparse_mask_bits(mask, |i| pred(l_vals[start + i], r_vals[start + i]));
        }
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

pub(crate) enum FloatValues<'a> {
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Constant(f64),
}

impl<'a> FloatValues<'a> {
    pub(crate) fn new(vector: &'a Vector) -> Option<Self> {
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

    pub(crate) fn get(&self, row: usize) -> f64 {
        match self {
            Self::Float32(values) => f64::from(values[row]),
            Self::Float64(values) => values[row],
            Self::Constant(value) => *value,
        }
    }
}

pub(crate) fn eval_order_words(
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

pub(crate) fn byte_lane(input: &Vector, row: usize) -> Option<&[u8]> {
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
pub(crate) fn combine_three_nulls(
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

pub(crate) fn eval_encoded_order(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&Bitmap>,
    fuse_nulls_and_active: bool,
    mut compare: impl FnMut(usize) -> Option<Ordering>,
) -> (Bitmap, Option<Bitmap>) {
    let len = lhs.len();
    if fuse_nulls_and_active || !(lhs.may_have_nulls() || rhs.may_have_nulls()) {
        let valid = if fuse_nulls_and_active {
            None
        } else {
            active.cloned()
        };
        return (
            eval_order_words(len, active, None, None, op, compare),
            valid,
        );
    }
    // A missing ordering denotes a NULL operand. Record validity while the
    // decoded lanes are live, including when the comparison itself is false.
    let mut valid = MutableBitmap::new_all_unset(len);
    let bits = eval_order_words(len, active, None, None, op, |row| {
        let order = compare(row)?;
        valid.set(row);
        Some(order)
    });
    let valid = valid.freeze();
    (bits, (!valid.all_set()).then_some(valid))
}
