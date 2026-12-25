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

use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_ir::hash::hash_bytes_with_seed;
use goose_ir::hash::hash_u64;
use goose_ir::hash::hash_value;
use goose_ir::types::canonical_f64_bits;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringView;
use goose_vector::vector::Vector;

// Give boolean keys a separate domain from integer keys.
const BOOLEAN_HASH_DOMAIN: u64 = 0x9e37_79b9_7f4a_7c15;
const NULL_HASH: u64 = 0xd6e8_feb8_6659_fd93;

#[inline]
fn combine_hash(prefix: u64, next: u64) -> u64 {
    hash_bytes_with_seed(&next.to_le_bytes(), prefix)
}

/// Vectorized XXH3 over canonical key bytes for scalar and vector encodings.
pub fn hash_vector(vec: &Vector, hashes: &mut [u64], combine: bool) {
    if combine {
        fill_hashes::<false, true>(vec, hashes);
    } else {
        fill_hashes::<false, false>(vec, hashes);
    }
}

/// Feed one column of a known-width key in order, reusing the row hash buffer.
/// For two columns the first pass stores canonical words. The second hashes both
/// words together, so two integer keys cost one XXH3 over exactly 16 bytes.
/// For three or more columns, subsequent passes feed canonical fixed-width words
/// directly into the seeded combiner instead of hashing each word twice.
/// Fixed-width values use their normalized bits. Variable-width components use
/// their content digest, preserving field boundaries and bounding scratch space.
pub fn hash_key_column(vec: &Vector, hashes: &mut [u64], index: usize, width: usize) {
    assert!(index < width);
    if width == 2 {
        if index == 0 {
            fill_hashes::<true, false>(vec, hashes);
        } else {
            fill_hashes::<true, true>(vec, hashes);
        }
    } else {
        hash_vector(vec, hashes, index != 0);
    }
}

fn component<const RAW_INT: bool>(column: &Vector, row: usize) -> u64 {
    match column.decoded_row(row) {
        None => NULL_HASH,
        Some(goose_vector::DecodedRow::Constant(v)) => hash_scalar::<RAW_INT>(v),
        Some(goose_vector::DecodedRow::Flat(flat, i)) => match flat {
            FlatVector::Utf8 { views, buffers, .. } => hash_bytes(views[i].as_bytes(buffers)),
            FlatVector::Binary { views, buffers, .. } => hash_bytes(views[i].0.as_bytes(buffers)),
            FlatVector::Variant { slices, arena, .. } => hash_value(slices[i].as_variant(arena)),
            fixed => hash_scalar::<RAW_INT>(&fixed.get_scalar(i)),
        },
    }
}

/// Hash one selected row with the same key encoding as `hash_key_column`.
/// Dictionary indices and variable-width values are borrowed in place.
pub fn hash_key_row(columns: &[Vector], row: usize) -> u64 {
    if let [a, b] = columns {
        return extend::<true>(component::<true>(a, row), component::<true>(b, row));
    }
    let (first, rest) = columns.split_first().expect("a grouping key has columns");
    rest.iter().fold(component::<false>(first, row), |h, c| {
        extend::<false>(h, component::<true>(c, row))
    })
}

#[inline]
fn integer_word<const RAW_INT: bool>(bits: u64) -> u64 {
    if RAW_INT { bits } else { hash_u64(bits) }
}

#[inline]
fn extend<const PAIR: bool>(first: u64, next: u64) -> u64 {
    if PAIR {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&first.to_le_bytes());
        bytes[8..].copy_from_slice(&next.to_le_bytes());
        hash_bytes(&bytes)
    } else {
        combine_hash(first, next)
    }
}

fn fill_hashes<const PAIR: bool, const COMBINE: bool>(vec: &Vector, hashes: &mut [u64]) {
    assert_eq!(vec.len(), hashes.len());
    let mut scratch = goose_vector::eval_memory::EvalScratchGuard::default();
    let flat = match vec {
        Vector::Flat(f) => f,
        Vector::Constant(c) => {
            let h = if PAIR || COMBINE {
                hash_scalar::<true>(c.value())
            } else {
                hash_scalar::<false>(c.value())
            };
            if COMBINE {
                for dst in hashes.iter_mut() {
                    *dst = extend::<PAIR>(*dst, h);
                }
            } else {
                hashes.fill(h);
            }
            return;
        }
        Vector::Dictionary(dict)
            if dict.values.len() < hashes.len()
                // The code table is optional. If it does not fit, the indexed
                // flat kernel below borrows the same entries directly.
                && scratch
                    .try_reserve_total(dict.values.len().saturating_mul(size_of::<u64>()))
                    .is_ok() =>
        {
            let mut values = vec![0; dict.values.len()];
            if PAIR || COMBINE {
                fill_hashes::<true, false>(&dict.values.to_vector(), &mut values);
            } else {
                fill_hashes::<false, false>(&dict.values.to_vector(), &mut values);
            }
            for (row, (dst, &index)) in hashes.iter_mut().zip(dict.indices.as_slice()).enumerate() {
                let h = if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                    NULL_HASH
                } else {
                    values[index as usize]
                };
                *dst = if COMBINE { extend::<PAIR>(*dst, h) } else { h };
            }
            return;
        }
        Vector::Dictionary(dict) => {
            fill_dict_flat_hashes::<PAIR, COMBINE>(
                &dict.values,
                dict.indices.as_slice(),
                dict.nulls.as_ref(),
                hashes,
            );
            return;
        }
    };

    macro_rules! hash_slice_items {
        ($slice:expr, $nulls:expr, $hash_item:expr) => {{
            let slice = $slice;
            match ($nulls, COMBINE) {
                (None, false) => {
                    for (dst, item) in hashes.iter_mut().zip(slice.iter()) {
                        *dst = $hash_item(item);
                    }
                }
                (None, true) => {
                    for (dst, item) in hashes.iter_mut().zip(slice.iter()) {
                        *dst = extend::<PAIR>(*dst, $hash_item(item));
                    }
                }
                (Some(n), false) => {
                    for (i, (dst, item)) in hashes.iter_mut().zip(slice.iter()).enumerate() {
                        *dst = if n.is_set(i) {
                            $hash_item(item)
                        } else {
                            NULL_HASH
                        };
                    }
                }
                (Some(n), true) => {
                    for (i, (dst, item)) in hashes.iter_mut().zip(slice.iter()).enumerate() {
                        let h = if n.is_set(i) {
                            $hash_item(item)
                        } else {
                            NULL_HASH
                        };
                        *dst = extend::<PAIR>(*dst, h);
                    }
                }
            }
        }};
    }

    macro_rules! word {
        ($bits:expr) => {
            if PAIR || COMBINE {
                integer_word::<true>($bits)
            } else {
                integer_word::<false>($bits)
            }
        };
    }

    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            for (i, dst) in hashes.iter_mut().enumerate() {
                let h = if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    NULL_HASH
                } else {
                    word!(u64::from(values.is_set(i)) ^ BOOLEAN_HASH_DOMAIN)
                };
                *dst = if COMBINE { extend::<PAIR>(*dst, h) } else { h };
            }
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i32| word!(
                val as i64 as u64
            ));
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i64| word!(val as u64));
        }
        FlatVector::Int8 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i8| word!(val as u64));
        }
        FlatVector::Int16 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i16| word!(val as u64));
        }
        FlatVector::UInt8 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u8| word!(u64::from(val)));
        }
        FlatVector::UInt16 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u16| word!(u64::from(val)));
        }
        FlatVector::UInt32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u32| word!(u64::from(val)));
        }
        FlatVector::UInt64 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &u64| word!(val));
        }
        FlatVector::Float32 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &f32| word!(
                float_hash_bits(f64::from(val))
            ));
        }
        FlatVector::Decimal128 {
            values,
            nulls,
            scale,
            ..
        } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &i128| word!(
                decimal_hash_bits(val, *scale)
            ));
        }
        FlatVector::Float64 { values, nulls } => {
            hash_slice_items!(values.as_slice(), nulls, |&val: &f64| word!(
                float_hash_bits(val)
            ));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            hash_slice_items!(views.as_slice(), nulls, |view: &StringView| {
                hash_bytes(view.as_bytes(buffers))
            });
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            hash_slice_items!(
                views.as_slice(),
                nulls,
                |view: &goose_vector::vector::BinaryView| { hash_bytes(view.0.as_bytes(buffers)) }
            );
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } => {
            let arena_bytes = arena.as_slice();
            hash_slice_items!(
                slices.as_slice(),
                nulls,
                |s: &goose_vector::vector::VariantSlice| { hash_value(s.as_variant(arena_bytes)) }
            );
        }
    }
}

fn float_hash_bits(f: f64) -> u64 {
    if f.fract() == 0.0 && (-9_223_372_036_854_775_808.0..18_446_744_073_709_551_616.0).contains(&f)
    {
        return (f as i128) as u64;
    }
    canonical_f64_bits(f)
}

fn decimal_hash_bits(v: i128, s: i8) -> u64 {
    let (v, s) = goose_ir::decimal::normalize(v, s);
    if s == 0 && (i64::try_from(v).is_ok() || u64::try_from(v).is_ok()) {
        return v as u64;
    }
    // Only exactly representable dyadics can match a floating key.
    if let Some(f) = crate::common_type::exact_float(v, s, f64::MANTISSA_DIGITS) {
        return canonical_f64_bits(f);
    }
    combine_hash(v as u64, combine_hash((v >> 64) as u64, s as u64))
}

fn hash_scalar<const PAIR: bool>(v: &ScalarValue) -> u64 {
    match v {
        ScalarValue::Null(_) => NULL_HASH,
        ScalarValue::Boolean(b) => integer_word::<PAIR>(u64::from(*b) ^ BOOLEAN_HASH_DOMAIN),
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => integer_word::<PAIR>(*x as i64 as u64),
        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::Int8(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::Int16(x) => integer_word::<PAIR>(*x as u64),
        ScalarValue::UInt8(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt16(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt32(x) => integer_word::<PAIR>(u64::from(*x)),
        ScalarValue::UInt64(x) => integer_word::<PAIR>(*x),
        ScalarValue::Float32(x) => integer_word::<PAIR>(float_hash_bits(f64::from(*x))),
        ScalarValue::Decimal128(v, _, s) => integer_word::<PAIR>(decimal_hash_bits(*v, *s)),
        ScalarValue::Float64(x) => integer_word::<PAIR>(float_hash_bits(*x)),
        ScalarValue::Utf8(s) => hash_bytes(s.as_bytes()),
        ScalarValue::Binary(b) => hash_bytes(b),
        ScalarValue::Variant(v) => hash_value(v.as_ref()),
        _ => unreachable!("unsupported ScalarValue: {v:?}"),
    }
}

/// Directly hashes a `Vector::Dictionary` backed by a `FlatVector` without flattening or
/// repacking variable-width string/binary/variant buffers.
fn fill_dict_flat_hashes<const PAIR: bool, const COMBINE: bool>(
    flat: &FlatVector,
    indices: &[u32],
    dict_nulls: Option<&goose_vector::bitmap::Bitmap>,
    hashes: &mut [u64],
) {
    macro_rules! hash_indexed {
        ($slice:expr, $val_nulls:expr, $hash_item:expr) => {{
            let slice = $slice;
            let val_nulls = $val_nulls.as_ref();
            match (dict_nulls, val_nulls, COMBINE) {
                (None, None, false) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        *dst = $hash_item(&slice[idx as usize]);
                    }
                }
                (None, None, true) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        *dst = extend::<PAIR>(*dst, $hash_item(&slice[idx as usize]));
                    }
                }
                (None, Some(vn), false) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        let i = idx as usize;
                        *dst = if vn.is_set(i) {
                            $hash_item(&slice[i])
                        } else {
                            NULL_HASH
                        };
                    }
                }
                (None, Some(vn), true) => {
                    for (dst, &idx) in hashes.iter_mut().zip(indices) {
                        let i = idx as usize;
                        let h = if vn.is_set(i) {
                            $hash_item(&slice[i])
                        } else {
                            NULL_HASH
                        };
                        *dst = extend::<PAIR>(*dst, h);
                    }
                }
                _ => {
                    for (row, (dst, &idx)) in hashes.iter_mut().zip(indices).enumerate() {
                        let h = if dict_nulls.is_some_and(|n| !n.is_set(row)) {
                            NULL_HASH
                        } else {
                            let i = idx as usize;
                            if val_nulls.is_some_and(|n| !n.is_set(i)) {
                                NULL_HASH
                            } else {
                                $hash_item(&slice[i])
                            }
                        };
                        *dst = if COMBINE { extend::<PAIR>(*dst, h) } else { h };
                    }
                }
            }
        }};
    }

    macro_rules! word {
        ($bits:expr) => {
            if PAIR || COMBINE {
                integer_word::<true>($bits)
            } else {
                integer_word::<false>($bits)
            }
        };
    }

    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            let val_nulls = nulls.as_ref();
            for (row, (dst, &idx)) in hashes.iter_mut().zip(indices).enumerate() {
                let h = if dict_nulls.is_some_and(|n| !n.is_set(row)) {
                    NULL_HASH
                } else {
                    let i = idx as usize;
                    if val_nulls.is_some_and(|n| !n.is_set(i)) {
                        NULL_HASH
                    } else {
                        word!(u64::from(values.is_set(i)) ^ BOOLEAN_HASH_DOMAIN)
                    }
                };
                *dst = if COMBINE { extend::<PAIR>(*dst, h) } else { h };
            }
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i32| word!(
                val as i64 as u64
            ));
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i64| word!(val as u64));
        }
        FlatVector::Int8 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i8| word!(val as u64));
        }
        FlatVector::Int16 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i16| word!(val as u64));
        }
        FlatVector::UInt8 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u8| word!(u64::from(val)));
        }
        FlatVector::UInt16 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u16| word!(u64::from(val)));
        }
        FlatVector::UInt32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u32| word!(u64::from(val)));
        }
        FlatVector::UInt64 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &u64| word!(val));
        }
        FlatVector::Float32 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &f32| word!(
                float_hash_bits(f64::from(val))
            ));
        }
        FlatVector::Decimal128 {
            values,
            nulls,
            scale,
            ..
        } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &i128| word!(
                decimal_hash_bits(val, *scale)
            ));
        }
        FlatVector::Float64 { values, nulls } => {
            hash_indexed!(values.as_slice(), nulls, |&val: &f64| word!(
                float_hash_bits(val)
            ));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            hash_indexed!(views.as_slice(), nulls, |view: &StringView| {
                hash_bytes(view.as_bytes(buffers))
            });
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            hash_indexed!(
                views.as_slice(),
                nulls,
                |view: &goose_vector::vector::BinaryView| hash_bytes(view.0.as_bytes(buffers))
            );
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } => {
            let arena_bytes = arena.as_slice();
            hash_indexed!(
                slices.as_slice(),
                nulls,
                |s: &goose_vector::vector::VariantSlice| hash_value(s.as_variant(arena_bytes))
            );
        }
    }
}
