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

//! `IN`-list literals compiled into the physical domain of one column type.
//!
//! A set selects the rows that `column = literal` selects for any of its literals, so numbers
//! match by exact value across widths and scales, `-0.0` equals `0.0`, and NaN equals NaN.

use std::hash::Hash;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableSet;
use goose_ir::types::MICROS_PER_DAY_I64;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::types::parse_date32;
use goose_ir::variant::VariantValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::VectorError;

use crate::kernels::eval_masked_words;
use crate::kernels::eval_prim_slice_words;
use crate::kernels::eval_sparse_mask_bits;
use crate::kernels::map_dictionary_selection;

/// Lists up to this length are compared directly, which vectorizes and never hashes.
const MAX_LINEAR_VALUES: usize = 8;

#[derive(Clone, Debug)]
enum Values<T> {
    Linear(Vec<T>),
    Hashed(TableSet<T>),
}

/// Distinct lane values with constant-time membership tests.
#[derive(Clone, Debug)]
pub struct ValueSet<T>(Values<T>);

impl<T: Copy + Eq + Hash> ValueSet<T> {
    pub fn new(mut values: Vec<T>) -> Self {
        if values.len() > MAX_LINEAR_VALUES {
            let set: TableSet<T> = values.iter().copied().collect();
            if set.len() > MAX_LINEAR_VALUES {
                return Self(Values::Hashed(set));
            }
            values = set.into_iter().collect();
        }
        Self(Values::Linear(values))
    }

    #[inline]
    pub fn contains(&self, value: T) -> bool {
        match &self.0 {
            Values::Linear(values) => values.contains(&value),
            Values::Hashed(set) => set.contains(&value),
        }
    }

    fn select<S: Copy>(
        &self,
        lanes: &[S],
        active: Option<&Bitmap>,
        nulls: Option<&Bitmap>,
        key: impl Fn(S) -> T,
    ) -> Bitmap {
        match &self.0 {
            Values::Linear(values) => eval_prim_slice_words(lanes, active, nulls, true, |lane| {
                let lane = key(lane);
                values
                    .iter()
                    .fold(false, |hit, value| hit | (*value == lane))
            }),
            Values::Hashed(set) => select_lanes(lanes.len(), active, nulls, |row| {
                set.contains(&key(lanes[row]))
            }),
        }
    }
}

/// Literals in the physical representation of the column.
#[derive(Clone, Debug)]
enum Targets<'a> {
    /// A `NULL` column holds no value that equals a literal.
    Null,
    Boolean {
        on_true: bool,
        on_false: bool,
    },
    Int8(ValueSet<i8>),
    Int16(ValueSet<i16>),
    /// `Int32` and `Date32` lanes.
    Int32(ValueSet<i32>),
    /// `Int64` and `TimestampMicros` lanes.
    Int64(ValueSet<i64>),
    UInt8(ValueSet<u8>),
    UInt16(ValueSet<u16>),
    UInt32(ValueSet<u32>),
    UInt64(ValueSet<u64>),
    /// Canonical bit patterns.
    Float32(ValueSet<u32>),
    Float64(ValueSet<u64>),
    /// Coefficients at the scale of the column.
    Decimal(ValueSet<i128>),
    /// `Utf8` and `Binary` lanes.
    Bytes(ValueSet<&'a [u8]>),
    /// Sorted by the canonical `Variant` order.
    Variant(Vec<&'a VariantValue>),
}

/// An `IN` list compiled for a column of one type.
#[derive(Clone, Debug)]
pub struct MembershipSet<'a> {
    column: DataType,
    values: &'a [ScalarValue],
    targets: Targets<'a>,
    /// Literals that convert the column rather than themselves (`varchar_column = DATE '...'`) or
    /// that cannot be compared with it. They keep the behavior and errors of `=`.
    residual: Vec<&'a ScalarValue>,
}

impl<'a> MembershipSet<'a> {
    /// Compiles `values` for lanes of type `column`. SQL `NULL` literals never match.
    pub fn new(values: &'a [ScalarValue], column: &DataType) -> Self {
        let mut residual = Vec::new();
        let literals = || values.iter().filter(|value| !value.is_null());
        macro_rules! targets {
            (|$value:ident| $convert:expr) => {{
                let mut targets = Vec::with_capacity(values.len());
                for $value in literals() {
                    match $convert {
                        Target::Lane(lane) => targets.push(lane),
                        Target::Unmatched => {}
                        Target::Residual => residual.push($value),
                    }
                }
                ValueSet::new(targets)
            }};
        }
        macro_rules! integers {
            ($variant:ident, $ty:ty) => {
                Targets::$variant(targets!(
                    |value| integer_target(value, column).and_then(|n| <$ty>::try_from(n).ok())
                ))
            };
        }
        let targets = match column {
            DataType::Null => Targets::Null,
            DataType::Boolean => {
                let (mut on_true, mut on_false) = (false, false);
                for value in literals() {
                    match value {
                        ScalarValue::Boolean(true) => on_true = true,
                        ScalarValue::Boolean(false) => on_false = true,
                        _ => residual.push(value),
                    }
                }
                Targets::Boolean { on_true, on_false }
            }
            DataType::Int8 => integers!(Int8, i8),
            DataType::Int16 => integers!(Int16, i16),
            DataType::Int32 => integers!(Int32, i32),
            DataType::Int64 => integers!(Int64, i64),
            DataType::UInt8 => integers!(UInt8, u8),
            DataType::UInt16 => integers!(UInt16, u16),
            DataType::UInt32 => integers!(UInt32, u32),
            DataType::UInt64 => integers!(UInt64, u64),
            DataType::Date32 => Targets::Int32(targets!(|value| date_target(value))),
            DataType::TimestampMicros => Targets::Int64(targets!(|value| timestamp_target(value))),
            DataType::Float32 => {
                Targets::Float32(targets!(|value| float_target(value).and_then(|v| {
                    let narrow = v as f32;
                    (v.is_nan() || f64::from(narrow) == v).then(|| canonical_f32_bits(narrow))
                })))
            }
            DataType::Float64 => Targets::Float64(targets!(
                |value| float_target(value).and_then(|v| Some(canonical_f64_bits(v)))
            )),
            DataType::Decimal(_, scale) => Targets::Decimal(targets!(|value| {
                numeric_target(value, |value| exact_coefficient(value, *scale))
            })),
            DataType::Utf8 => Targets::Bytes(targets!(|value| match value {
                ScalarValue::Utf8(text) => Target::Lane(text.as_bytes()),
                _ => Target::Residual,
            })),
            DataType::Binary => Targets::Bytes(targets!(|value| match value {
                ScalarValue::Binary(bytes) => Target::Lane(bytes.as_slice()),
                _ => Target::Residual,
            })),
            DataType::Variant => {
                let mut targets = Vec::with_capacity(values.len());
                for value in literals() {
                    match value {
                        ScalarValue::Variant(v) => targets.push(v),
                        _ => residual.push(value),
                    }
                }
                targets.sort_unstable();
                targets.dedup();
                Targets::Variant(targets)
            }
            _ => {
                residual.extend(literals());
                Targets::Null
            }
        };
        Self {
            column: column.clone(),
            values,
            targets,
            residual,
        }
    }

    /// Selects the active rows of `vec` that equal a member of the set.
    ///
    /// Dictionary entries and broadcast values are tested once, not once per row.
    pub fn select(
        &self,
        vec: &Vector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, VectorError> {
        let len = vec.len();
        if self.values.is_empty()
            || active.is_some_and(SelectivityVector::is_empty_selection)
            || matches!(vec, Vector::Constant(c) if c.value().is_null())
        {
            return Ok(SelectivityVector::empty(len));
        }
        let column = vec.data_type();
        if column != self.column {
            return Self::new(self.values, &column).select(vec, active);
        }
        let mut hits = self.select_targets(vec, active);
        for value in &self.residual {
            let part = crate::eval_cmp_selection_with_active(
                vec,
                BinaryOp::Eq,
                &Vector::new_constant((*value).clone(), len),
                active,
            )?;
            if !part.is_empty_selection() {
                hits = hits.union(&part);
            }
        }
        Ok(hits)
    }

    fn select_targets(
        &self,
        vec: &Vector,
        active: Option<&SelectivityVector>,
    ) -> SelectivityVector {
        let len = vec.len();
        let mask = active.and_then(SelectivityVector::bitmap);
        match vec {
            Vector::Flat(flat) => SelectivityVector::from_bitmap(self.select_flat(flat, mask)),
            Vector::Constant(constant) => {
                if !self.contains(&Vector::Constant(constant.with_len(1)).to_flat(), 0) {
                    SelectivityVector::empty(len)
                } else {
                    active
                        .cloned()
                        .unwrap_or_else(|| SelectivityVector::all(len))
                }
            }
            Vector::Dictionary(dict)
                if dict.values.len() <= active.map_or(len, SelectivityVector::active_count) =>
            {
                let entries = SelectivityVector::from_bitmap(self.select_flat(&dict.values, None));
                map_dictionary_selection(dict, mask, &entries)
            }
            // Fewer selected rows than entries: test only the entries those rows reference.
            Vector::Dictionary(dict) => {
                let valid = dict.values.nulls();
                SelectivityVector::from_bitmap(select_lanes(
                    len,
                    mask,
                    dict.nulls.as_ref(),
                    |row| {
                        let entry = dict.indices[row] as usize;
                        valid.is_none_or(|v| v.is_set(entry)) && self.contains(&dict.values, entry)
                    },
                ))
            }
        }
    }

    fn select_flat(&self, flat: &FlatVector, active: Option<&Bitmap>) -> Bitmap {
        let nulls = flat.nulls();
        macro_rules! lanes {
            ($set:ident, $values:ident, $key:expr) => {
                $set.select($values.as_slice(), active, nulls, $key)
            };
        }
        match (&self.targets, flat) {
            (Targets::Boolean { on_true, on_false }, FlatVector::Boolean { values, .. }) => {
                let (on_true, on_false) = (word_if(*on_true), word_if(*on_false));
                eval_masked_words(flat.len(), active, nulls, None, |start, _, _| {
                    let word = values.get_word(start / 64);
                    (word & on_true) | (!word & on_false)
                })
            }
            (Targets::Int8(set), FlatVector::Int8 { values, .. }) => lanes!(set, values, |v| v),
            (Targets::Int16(set), FlatVector::Int16 { values, .. }) => lanes!(set, values, |v| v),
            (
                Targets::Int32(set),
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. },
            ) => lanes!(set, values, |v| v),
            (
                Targets::Int64(set),
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => lanes!(set, values, |v| v),
            (Targets::UInt8(set), FlatVector::UInt8 { values, .. }) => lanes!(set, values, |v| v),
            (Targets::UInt16(set), FlatVector::UInt16 { values, .. }) => lanes!(set, values, |v| v),
            (Targets::UInt32(set), FlatVector::UInt32 { values, .. }) => lanes!(set, values, |v| v),
            (Targets::UInt64(set), FlatVector::UInt64 { values, .. }) => lanes!(set, values, |v| v),
            (Targets::Float32(set), FlatVector::Float32 { values, .. }) => {
                lanes!(set, values, canonical_f32_bits)
            }
            (Targets::Float64(set), FlatVector::Float64 { values, .. }) => {
                lanes!(set, values, canonical_f64_bits)
            }
            (Targets::Decimal(set), FlatVector::Decimal128 { values, .. }) => {
                lanes!(set, values, |v| v)
            }
            _ => select_lanes(flat.len(), active, nulls, |row| self.contains(flat, row)),
        }
    }

    /// Whether the non-null lane `row` of `flat` is a member.
    fn contains(&self, flat: &FlatVector, row: usize) -> bool {
        match (&self.targets, flat) {
            (Targets::Boolean { on_true, on_false }, FlatVector::Boolean { values, .. }) => {
                if values.is_set(row) {
                    *on_true
                } else {
                    *on_false
                }
            }
            (Targets::Int8(set), FlatVector::Int8 { values, .. }) => set.contains(values[row]),
            (Targets::Int16(set), FlatVector::Int16 { values, .. }) => set.contains(values[row]),
            (
                Targets::Int32(set),
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. },
            ) => set.contains(values[row]),
            (
                Targets::Int64(set),
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => set.contains(values[row]),
            (Targets::UInt8(set), FlatVector::UInt8 { values, .. }) => set.contains(values[row]),
            (Targets::UInt16(set), FlatVector::UInt16 { values, .. }) => set.contains(values[row]),
            (Targets::UInt32(set), FlatVector::UInt32 { values, .. }) => set.contains(values[row]),
            (Targets::UInt64(set), FlatVector::UInt64 { values, .. }) => set.contains(values[row]),
            (Targets::Float32(set), FlatVector::Float32 { values, .. }) => {
                set.contains(canonical_f32_bits(values[row]))
            }
            (Targets::Float64(set), FlatVector::Float64 { values, .. }) => {
                set.contains(canonical_f64_bits(values[row]))
            }
            (Targets::Decimal(set), FlatVector::Decimal128 { values, .. }) => {
                set.contains(values[row])
            }
            (Targets::Bytes(set), FlatVector::Utf8 { views, buffers, .. }) => {
                set.contains(views[row].as_bytes(buffers))
            }
            (Targets::Bytes(set), FlatVector::Binary { views, buffers, .. }) => {
                set.contains(views[row].0.as_bytes(buffers))
            }
            (Targets::Variant(sorted), FlatVector::Variant { slices, arena, .. }) => {
                let value = slices[row].as_variant(arena.as_slice());
                sorted.binary_search_by(|v| v.as_ref().cmp(&value)).is_ok()
            }
            _ => false,
        }
    }
}

/// Outcome of converting one literal to the lane type of the column.
enum Target<T> {
    Lane(T),
    /// The literal is comparable but equals no value of the column type.
    Unmatched,
    Residual,
}

impl<T> Target<T> {
    fn and_then<U>(self, convert: impl FnOnce(T) -> Option<U>) -> Target<U> {
        match self {
            Self::Lane(value) => convert(value).map_or(Target::Unmatched, Target::Lane),
            Self::Unmatched => Target::Unmatched,
            Self::Residual => Target::Residual,
        }
    }
}

fn numeric_target<T>(
    value: &ScalarValue,
    convert: impl FnOnce(&ScalarValue) -> Option<T>,
) -> Target<T> {
    if value.data_type().is_numeric() {
        convert(value).map_or(Target::Unmatched, Target::Lane)
    } else {
        Target::Residual
    }
}

fn integer_target(value: &ScalarValue, column: &DataType) -> Target<i128> {
    match (value, column) {
        // Storage lanes of dates and timestamps can be exposed as plain integers.
        (ScalarValue::Date32(days), DataType::Int32 | DataType::Int64) => {
            Target::Lane(i128::from(*days))
        }
        (ScalarValue::TimestampMicros(us), DataType::Int64) => Target::Lane(i128::from(*us)),
        _ => numeric_target(value, |value| exact_coefficient(value, 0)),
    }
}

fn date_target(value: &ScalarValue) -> Target<i32> {
    let days = match value {
        ScalarValue::Date32(days) => return Target::Lane(*days),
        // Timestamp literals widen Date32 lanes to TimestampMicros in `=`, which overflows
        // extreme dates (`Date32(i32::MAX)`), so route through `Residual` to keep exact `=` parity.
        ScalarValue::TimestampMicros(_) => return Target::Residual,
        ScalarValue::Utf8(text) => {
            return parse_date32(text).map_or(Target::Residual, Target::Lane);
        }
        _ => match value.as_integer() {
            Some(days) => days,
            None => return Target::Residual,
        },
    };
    i32::try_from(days).map_or(Target::Unmatched, Target::Lane)
}

fn timestamp_target(value: &ScalarValue) -> Target<i64> {
    match value {
        ScalarValue::TimestampMicros(us) => Target::Lane(*us),
        ScalarValue::Date32(days) => i64::from(*days)
            .checked_mul(MICROS_PER_DAY_I64)
            .map_or(Target::Residual, Target::Lane),
        _ => match value.as_integer() {
            Some(us) => i64::try_from(us).map_or(Target::Unmatched, Target::Lane),
            None => Target::Residual,
        },
    }
}

/// The double that equals a numeric literal exactly.
fn float_target(value: &ScalarValue) -> Target<f64> {
    numeric_target(value, |value| match value {
        ScalarValue::Float32(v) => Some(f64::from(*v)),
        ScalarValue::Float64(v) => Some(*v),
        _ => {
            let (coefficient, scale) = goose_ir::decimal::coefficient(value)?;
            let rounded = goose_ir::decimal::to_f64(coefficient, scale);
            (exact_float_coefficient(rounded, scale) == Some(coefficient)).then_some(rounded)
        }
    })
}

/// The coefficient `c` with `c / 10^scale` exactly equal to a numeric literal.
fn exact_coefficient(value: &ScalarValue, scale: i8) -> Option<i128> {
    match value {
        ScalarValue::Float32(v) => exact_float_coefficient(f64::from(*v), scale),
        ScalarValue::Float64(v) => exact_float_coefficient(*v, scale),
        _ => {
            let (coefficient, from) = goose_ir::decimal::coefficient(value)?;
            let factor = 10i128.checked_pow(u32::from(from.abs_diff(scale)))?;
            if from <= scale {
                coefficient.checked_mul(factor)
            } else {
                (coefficient % factor == 0).then(|| coefficient / factor)
            }
        }
    }
}

/// The coefficient `c` with `c / 10^scale == value`, if one exists. The shortest decimal text of
/// a float is not its exact value, so this works on the binary representation.
fn exact_float_coefficient(value: f64, scale: i8) -> Option<i128> {
    if !value.is_finite() {
        return None;
    }
    if value == 0.0 {
        return Some(0);
    }
    let bits = value.to_bits();
    let biased = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1 << 52) - 1);
    let (mantissa, exponent) = if biased == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), biased - 1075)
    };
    // `odd * 2^exponent` with an odd significand.
    let zeros = mantissa.trailing_zeros();
    let odd = i128::from(mantissa >> zeros);
    let exponent = exponent + zeros as i32;
    let scale = u32::try_from(scale).ok()?;
    let magnitude = if exponent >= 0 {
        let power = 2i128.checked_pow(exponent as u32)?;
        odd.checked_mul(power)?
            .checked_mul(10i128.checked_pow(scale)?)?
    } else {
        // Dividing by `2^k` stays integral only when `10^scale` supplies the `k` factors of two.
        let k = exponent.unsigned_abs();
        let tens = scale.checked_sub(k)?;
        odd.checked_mul(5i128.checked_pow(k)?)?
            .checked_mul(10i128.checked_pow(tens)?)?
    };
    Some(if value < 0.0 { -magnitude } else { magnitude })
}

fn word_if(condition: bool) -> u64 {
    if condition { u64::MAX } else { 0 }
}

fn select_lanes(
    len: usize,
    active: Option<&Bitmap>,
    nulls: Option<&Bitmap>,
    mut hit: impl FnMut(usize) -> bool,
) -> Bitmap {
    eval_masked_words(len, active, nulls, None, |start, _, mask| {
        eval_sparse_mask_bits(mask, |bit| hit(start + bit))
    })
}
