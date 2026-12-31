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

//! Typed scalar literals (`ScalarValue`) with SQL comparison, hashing, display, and casts
//! between Goose types, including `Variant`.

pub mod decimal;

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use goose_common::IrError;
use goose_types::DataType;
use goose_types::temporal::MICROS_PER_DAY_I64;
use goose_types::temporal::MICROS_PER_DAY_I128;
use goose_types::temporal::format_date32;
use goose_types::temporal::parse_date32;
use goose_types::temporal::parse_iso_timestamp_micros;
use goose_types::temporal::write_timestamp_micros;
use goose_types::types::OrderedF32;
use goose_types::types::OrderedF64;
use goose_types::types::canonical_f32_bits;
use goose_types::types::canonical_f64_bits;
use goose_types::types::cmp_integer_f64;
use goose_variant::VariantBuilder;
use goose_variant::VariantRef;

/// Typed scalar literal value used in IR expressions, tests, and constants.
#[non_exhaustive]
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum ScalarValue {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Decimal128(#[rkyv(with = rkyv::with::AsBox)] i128, u8, i8),
    Utf8(String),
    Date32(i32),
    TimestampMicros(i64),
    Variant(goose_variant::VariantValue),
    Null(DataType),
    Int8(i8),
    Int16(i16),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Binary(Vec<u8>),
}

impl ScalarValue {
    /// Whether two scalar values have the exact same logical type and physical representation,
    /// preserving `-0.0` vs `+0.0`, distinct `NaN` bit patterns, decimal `(precision, scale)`,
    /// and raw `Variant` bytes.
    pub fn bitwise_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float32(a), Self::Float32(b)) => a.to_bits() == b.to_bits(),
            (Self::Float64(a), Self::Float64(b)) => a.to_bits() == b.to_bits(),
            (Self::Decimal128(a, p, s), Self::Decimal128(b, q, t)) => (a, p, s) == (b, q, t),
            (Self::Variant(a), Self::Variant(b)) => a.as_bytes() == b.as_bytes(),
            _ => self == other,
        }
    }

    /// Hashes the exact logical type and physical representation, matching [`Self::bitwise_eq`].
    pub fn bitwise_hash<H: Hasher>(&self, state: &mut H) {
        self.discriminant().hash(state);
        match self {
            Self::Null(dt) => dt.hash(state),
            Self::Boolean(v) => v.hash(state),
            Self::Int8(v) => v.hash(state),
            Self::Int16(v) => v.hash(state),
            Self::Int32(v) => v.hash(state),
            Self::Int64(v) => v.hash(state),
            Self::UInt8(v) => v.hash(state),
            Self::UInt16(v) => v.hash(state),
            Self::UInt32(v) => v.hash(state),
            Self::UInt64(v) => v.hash(state),
            Self::Float32(v) => v.to_bits().hash(state),
            Self::Float64(v) => v.to_bits().hash(state),
            Self::Decimal128(v, p, s) => {
                v.hash(state);
                p.hash(state);
                s.hash(state);
            }
            Self::Utf8(v) => v.hash(state),
            Self::Binary(v) => v.hash(state),
            Self::Date32(v) => v.hash(state),
            Self::TimestampMicros(v) => v.hash(state),
            Self::Variant(v) => v.as_bytes().hash(state),
        }
    }

    /// Whether substitution preserves the exact type and representation, including
    /// signed zeros, NaN payloads, decimal metadata and Variant encodings.
    #[inline]
    pub fn structural_eq(&self, other: &Self) -> bool {
        self.bitwise_eq(other)
    }

    pub fn data_type(&self) -> DataType {
        match self {
            Self::Decimal128(_, p, s) => DataType::Decimal(*p, *s),
            Self::Boolean(_) => DataType::Boolean,
            Self::Int8(_) => DataType::Int8,
            Self::Int16(_) => DataType::Int16,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::UInt8(_) => DataType::UInt8,
            Self::UInt16(_) => DataType::UInt16,
            Self::UInt32(_) => DataType::UInt32,
            Self::UInt64(_) => DataType::UInt64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
            Self::Binary(_) => DataType::Binary,
            Self::Date32(_) => DataType::Date32,
            Self::TimestampMicros(_) => DataType::TimestampMicros,
            Self::Variant(_) => DataType::Variant,
            Self::Null(dt) => dt.clone(),
        }
    }

    /// Exact mathematical value of any signed or unsigned integer.
    pub fn as_integer(&self) -> Option<i128> {
        Some(match self {
            Self::Int32(v) => i128::from(*v),
            Self::Int64(v) => i128::from(*v),
            Self::Int8(v) => i128::from(*v),
            Self::Int16(v) => i128::from(*v),
            Self::UInt8(v) => i128::from(*v),
            Self::UInt16(v) => i128::from(*v),
            Self::UInt32(v) => i128::from(*v),
            Self::UInt64(v) => i128::from(*v),
            _ => return None,
        })
    }

    pub fn from_integer(value: i128, target: &DataType) -> Result<Self, IrError> {
        let overflow = |_| IrError::overflow(format!("Integer {value} overflows {target}"));
        match target {
            DataType::Int32 => i32::try_from(value).map(Self::Int32).map_err(overflow),
            DataType::Int64 => i64::try_from(value).map(Self::Int64).map_err(overflow),
            DataType::Int8 => i8::try_from(value).map(Self::Int8).map_err(overflow),
            DataType::Int16 => i16::try_from(value).map(Self::Int16).map_err(overflow),
            DataType::UInt8 => u8::try_from(value).map(Self::UInt8).map_err(overflow),
            DataType::UInt16 => u16::try_from(value).map(Self::UInt16).map_err(overflow),
            DataType::UInt32 => u32::try_from(value).map(Self::UInt32).map_err(overflow),
            DataType::UInt64 => u64::try_from(value).map(Self::UInt64).map_err(overflow),
            _ => Err(IrError::type_mismatch(format!(
                "{target} is not an integer type"
            ))),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null(_))
    }

    fn discriminant(&self) -> u8 {
        match self {
            Self::Null(_) => 0,
            Self::Boolean(_) => 1,
            Self::Int32(_) => 2,
            Self::Int64(_) => 3,
            Self::Float32(_) => 4,
            Self::Float64(_) => 5,
            Self::Utf8(_) => 6,
            Self::Date32(_) => 7,
            Self::TimestampMicros(_) => 8,
            Self::Decimal128(..) => 9,
            Self::Variant(_) => 10,
            Self::Int8(_) => 11,
            Self::Int16(_) => 12,
            Self::UInt8(_) => 13,
            Self::UInt16(_) => 14,
            Self::UInt32(_) => 15,
            Self::UInt64(_) => 16,
            Self::Binary(_) => 17,
        }
    }

    // Borrow the same exact numeric order and hash used for Variant keys.
    fn numeric_ref(&self) -> Option<VariantRef<'_>> {
        Some(match self {
            Self::Decimal128(c, _, s) => VariantRef::Decimal(*c, *s),
            Self::Float32(f) => VariantRef::Float(f64::from(*f)),
            Self::Float64(f) => VariantRef::Float(*f),
            _ => VariantRef::Decimal(self.as_integer()?, 0),
        })
    }

    /// SQL comparison ordering between non-null values (coercing numeric types if needed).
    /// Returns `None` if either side is null or types are incompatible.
    pub fn sql_partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.is_null() || other.is_null() {
            return None;
        }
        if matches!(self, Self::Decimal128(..)) || matches!(other, Self::Decimal128(..)) {
            if let (Some((a, s)), Some((b, t))) = (
                crate::decimal::coefficient(self),
                crate::decimal::coefficient(other),
            ) {
                return Some(goose_types::decimal::compare(a, s, b, t));
            }
            return Some(self.numeric_ref()?.cmp(&other.numeric_ref()?));
        }
        match (self, other) {
            (Self::Boolean(a), Self::Boolean(b)) => Some(a.cmp(b)),
            (Self::Float32(a), Self::Float32(b)) => Some(OrderedF32(*a).cmp(&OrderedF32(*b))),
            (Self::Float32(a), Self::Float64(b)) => {
                Some(OrderedF64(f64::from(*a)).cmp(&OrderedF64(*b)))
            }
            (Self::Float64(a), Self::Float32(b)) => {
                Some(OrderedF64(*a).cmp(&OrderedF64(f64::from(*b))))
            }
            (Self::Float64(a), Self::Float64(b)) => Some(OrderedF64(*a).cmp(&OrderedF64(*b))),
            (Self::Float64(a), b) => Some(cmp_integer_f64(b.as_integer()?, *a).reverse()),
            (Self::Float32(a), b) => {
                Some(cmp_integer_f64(b.as_integer()?, f64::from(*a)).reverse())
            }
            (a, Self::Float64(b)) => Some(cmp_integer_f64(a.as_integer()?, *b)),
            (a, Self::Float32(b)) => Some(cmp_integer_f64(a.as_integer()?, f64::from(*b))),
            (Self::Binary(a), Self::Binary(b)) => Some(a.cmp(b)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Date32(days), Self::TimestampMicros(us)) => {
                Some((i128::from(*days) * MICROS_PER_DAY_I128).cmp(&i128::from(*us)))
            }
            (Self::TimestampMicros(us), Self::Date32(days)) => {
                Some(i128::from(*us).cmp(&(i128::from(*days) * MICROS_PER_DAY_I128)))
            }
            (Self::Date32(a), Self::Date32(b)) => Some(a.cmp(b)),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => Some(a.cmp(b)),
            (Self::Date32(a), Self::Utf8(b)) => parse_date32(b).ok().map(|b_days| a.cmp(&b_days)),
            (Self::Utf8(a), Self::Date32(b)) => parse_date32(a).ok().map(|a_days| a_days.cmp(b)),
            (Self::Variant(a), Self::Variant(b)) => Some(a.cmp(b)),
            (a, b) => Some(a.as_integer()?.cmp(&b.as_integer()?)),
        }
    }

    /// Binary casts accept hex byte pairs after a \x prefix and otherwise preserve UTF-8.
    pub fn binary_from_text(text: &str) -> Result<Cow<'_, [u8]>, IrError> {
        let Some(hex) = text
            .strip_prefix("\\x")
            .or_else(|| text.strip_prefix("\\X"))
        else {
            return Ok(Cow::Borrowed(text.as_bytes()));
        };
        let mut bytes = Vec::new();
        for group in hex.split_ascii_whitespace() {
            append_hex(group, &mut bytes)?;
        }
        Ok(Cow::Owned(bytes))
    }

    /// Text of a binary value for `CAST(... AS VARCHAR)`: the bytes themselves as UTF-8.
    pub fn text_from_binary(bytes: &[u8]) -> Result<&str, IrError> {
        std::str::from_utf8(bytes)
            .map_err(|_| IrError::type_mismatch("Binary value is not valid UTF-8"))
    }

    pub fn cast_to(&self, target: &DataType) -> Result<ScalarValue, IrError> {
        if let DataType::Decimal(precision, scale) = target {
            goose_types::decimal::decimal_type((*precision).into(), (*scale).into())?;
        }
        if &self.data_type() == target {
            return Ok(self.clone());
        }
        if !is_cast_supported(&self.data_type(), target) {
            return Err(IrError::type_mismatch(format!(
                "Unsupported cast from {:?} to {:?}",
                self.data_type(),
                target
            )));
        }
        if self.is_null() {
            return Ok(Self::Null(target.clone()));
        }
        if let Self::Variant(v) = self {
            return cast_variant_ref(v.as_ref(), target);
        }
        if matches!(target, DataType::Variant) {
            let mut builder = VariantBuilder::with_capacity(16);
            builder.add_scalar(self)?;
            return builder.finish().map(Self::Variant);
        }
        match (self, target) {
            (val, DataType::Decimal(p, s)) => {
                if let Some((v, t)) = crate::decimal::coefficient(val).or_else(|| match val {
                    Self::Boolean(value) => Some((i128::from(*value), 0)),
                    _ => None,
                }) {
                    crate::decimal::checked(goose_types::decimal::rescale(v, t, *s)?, *p, *s)
                } else {
                    match val {
                        Self::Utf8(text) => crate::decimal::parse(text, *p, *s),
                        Self::Float32(f) => crate::decimal::float(f64::from(*f), *p, *s),
                        Self::Float64(f) => crate::decimal::float(*f, *p, *s),
                        _ => Err(IrError::type_mismatch(format!(
                            "Unsupported cast from {:?} to {:?}",
                            val.data_type(),
                            target
                        ))),
                    }
                }
            }
            (Self::Decimal128(v, _, s), DataType::Float64) => {
                Ok(Self::Float64(goose_types::decimal::to_f64(*v, *s)))
            }
            (Self::Decimal128(v, _, s), DataType::Float32) => {
                Ok(Self::Float32(goose_types::decimal::to_f32(*v, *s)))
            }
            (Self::Binary(bytes), DataType::Utf8) => {
                ScalarValue::text_from_binary(bytes).map(|s| Self::Utf8(s.to_owned()))
            }
            (Self::Utf8(text), DataType::Binary) => {
                Ok(Self::Binary(Self::binary_from_text(text)?.into_owned()))
            }
            (_, DataType::Null) => Ok(Self::Null(DataType::Null)),
            (_, DataType::Utf8) => Ok(Self::Utf8(self.to_string())),
            (Self::Decimal128(v, _, s), dst) if dst.is_integer() => {
                Self::from_integer(goose_types::decimal::rescale(*v, *s, 0)?, dst)
            }
            (Self::Boolean(v), dst) if dst.is_integer() => Self::from_integer(i128::from(*v), dst),
            (Self::Float32(v), dst) if dst.is_integer() => cast_float_integer(f64::from(*v), dst),
            (Self::Float64(v), dst) if dst.is_integer() => cast_float_integer(*v, dst),
            (Self::Utf8(s), dst) if dst.is_integer() => parse_integer(s, "Utf8", dst),
            (v, dst)
                if let Some(n) = v.as_integer()
                    && dst.is_integer() =>
            {
                Self::from_integer(n, dst)
            }
            (v, DataType::Boolean) if let Some(n) = v.as_integer() => Ok(Self::Boolean(n != 0)),
            (v, DataType::Float32) if let Some(n) = v.as_integer() => Ok(Self::Float32(n as f32)),
            (v, DataType::Float64) if let Some(n) = v.as_integer() => Ok(Self::Float64(n as f64)),
            (Self::Boolean(v), DataType::Float32) => Ok(Self::Float32(f32::from(u8::from(*v)))),
            (Self::Boolean(v), DataType::Float64) => Ok(Self::Float64(f64::from(u8::from(*v)))),
            (Self::Float32(v), DataType::Boolean) => {
                float_to_bool(f64::from(*v)).map(Self::Boolean)
            }
            (Self::Float64(v), DataType::Boolean) => float_to_bool(*v).map(Self::Boolean),
            (Self::Decimal128(v, ..), DataType::Boolean) => Ok(Self::Boolean(*v != 0)),
            (Self::Int32(v), DataType::Date32) => Ok(Self::Date32(*v)),
            (Self::Int64(v), DataType::Date32) => integer_to_date(*v),
            (Self::Int64(v), DataType::TimestampMicros) => Ok(Self::TimestampMicros(*v)),
            (Self::Float32(v), DataType::Float64) => Ok(Self::Float64(f64::from(*v))),
            (Self::Float64(v), DataType::Float32) => Ok(Self::Float32(*v as f32)),
            (Self::Date32(v), DataType::Int32) => Ok(Self::Int32(*v)),
            (Self::Date32(v), DataType::Int64) => Ok(Self::Int64(i64::from(*v))),
            (Self::Date32(v), DataType::TimestampMicros) => {
                date_to_timestamp_micros(*v, "Date exceeds timestamp range")
            }
            (Self::TimestampMicros(v), DataType::Int64) => Ok(Self::Int64(*v)),
            (Self::TimestampMicros(v), DataType::Date32) => {
                timestamp_micros_to_date(*v, || format!("Timestamp {v} overflows Date32"))
            }
            (Self::Utf8(s), DataType::Boolean) => parse_bool_str(s, "Utf8"),
            (Self::Utf8(s), DataType::Float32) => {
                parse_float_str::<f32>(s, "Utf8", "Float32", Self::Float32)
            }
            (Self::Utf8(s), DataType::Float64) => {
                parse_float_str::<f64>(s, "Utf8", "Float64", Self::Float64)
            }
            (Self::Utf8(s), DataType::Date32) => parse_date32(s).map(Self::Date32),
            (Self::Utf8(s), DataType::TimestampMicros) => {
                parse_iso_timestamp_micros(s).map(Self::TimestampMicros)
            }
            (src, dst) => Err(IrError::type_mismatch(format!(
                "Unsupported cast from {:?} to {:?}",
                src.data_type(),
                dst
            ))),
        }
    }
}

/// Borrowed wrapper whose [`PartialEq`], [`Eq`], and [`Hash`] implementations delegate to
/// [`ScalarValue::bitwise_eq`] and [`ScalarValue::bitwise_hash`].
#[derive(Clone, Copy, Debug)]
pub struct BitwiseScalar<'a>(pub &'a ScalarValue);

impl PartialEq for BitwiseScalar<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.bitwise_eq(other.0)
    }
}

impl Eq for BitwiseScalar<'_> {}

impl Hash for BitwiseScalar<'_> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.bitwise_hash(state);
    }
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Decimal128(a, _, s), Self::Decimal128(b, _, t)) => {
                goose_types::decimal::compare(*a, *s, *b, *t).is_eq()
            }
            (Self::Null(a), Self::Null(b)) => a == b,
            (Self::Boolean(a), Self::Boolean(b)) => a == b,
            (Self::Int8(a), Self::Int8(b)) => a == b,
            (Self::Int16(a), Self::Int16(b)) => a == b,
            (Self::Int32(a), Self::Int32(b)) => a == b,
            (Self::Int64(a), Self::Int64(b)) => a == b,
            (Self::UInt8(a), Self::UInt8(b)) => a == b,
            (Self::UInt16(a), Self::UInt16(b)) => a == b,
            (Self::UInt32(a), Self::UInt32(b)) => a == b,
            (Self::UInt64(a), Self::UInt64(b)) => a == b,
            (Self::Float32(a), Self::Float32(b)) => {
                canonical_f32_bits(*a) == canonical_f32_bits(*b)
            }
            (Self::Float64(a), Self::Float64(b)) => {
                canonical_f64_bits(*a) == canonical_f64_bits(*b)
            }
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            (Self::Date32(a), Self::Date32(b)) => a == b,
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => a == b,
            (Self::Variant(a), Self::Variant(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ScalarValue {}

impl Hash for ScalarValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        if let Some(number) = self.numeric_ref() {
            return number.hash(state);
        }
        self.discriminant().hash(state);
        match self {
            Self::Null(dt) => dt.hash(state),
            Self::Boolean(v) => v.hash(state),
            Self::Binary(v) => v.hash(state),
            Self::Utf8(v) => v.hash(state),
            Self::Date32(v) => v.hash(state),
            Self::TimestampMicros(v) => v.hash(state),
            Self::Variant(v) => v.hash(state),
            _ => unreachable!("numeric keys handled above"),
        }
    }
}

impl PartialOrd for ScalarValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScalarValue {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Decimal128(a, _, s), Self::Decimal128(b, _, t)) => {
                goose_types::decimal::compare(*a, *s, *b, *t)
            }
            (Self::Null(a), Self::Null(b)) => a.cmp(b),
            (Self::Boolean(a), Self::Boolean(b)) => a.cmp(b),
            (Self::Int8(a), Self::Int8(b)) => a.cmp(b),
            (Self::Int16(a), Self::Int16(b)) => a.cmp(b),
            (Self::Int32(a), Self::Int32(b)) => a.cmp(b),
            (Self::Int64(a), Self::Int64(b)) => a.cmp(b),
            (Self::UInt8(a), Self::UInt8(b)) => a.cmp(b),
            (Self::UInt16(a), Self::UInt16(b)) => a.cmp(b),
            (Self::UInt32(a), Self::UInt32(b)) => a.cmp(b),
            (Self::UInt64(a), Self::UInt64(b)) => a.cmp(b),
            (Self::Float32(a), Self::Float32(b)) => OrderedF32(*a).cmp(&OrderedF32(*b)),
            (Self::Float64(a), Self::Float64(b)) => OrderedF64(*a).cmp(&OrderedF64(*b)),
            (Self::Utf8(a), Self::Utf8(b)) => a.cmp(b),
            (Self::Binary(a), Self::Binary(b)) => a.cmp(b),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(b),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => a.cmp(b),
            (Self::Variant(a), Self::Variant(b)) => a.cmp(b),
            _ => self.discriminant().cmp(&other.discriminant()),
        }
    }
}

impl fmt::Display for ScalarValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decimal128(v, _, s) => f.write_str(&goose_types::decimal::format(*v, *s)),
            Self::Boolean(v) => v.fmt(f),
            Self::Int8(v) => v.fmt(f),
            Self::Int16(v) => v.fmt(f),
            Self::Int32(v) => v.fmt(f),
            Self::Int64(v) => v.fmt(f),
            Self::UInt8(v) => v.fmt(f),
            Self::UInt16(v) => v.fmt(f),
            Self::UInt32(v) => v.fmt(f),
            Self::UInt64(v) => v.fmt(f),
            Self::Float32(v) => v.fmt(f),
            Self::Float64(v) => v.fmt(f),
            Self::Utf8(v) => f.write_str(v),
            Self::Binary(bytes) => {
                f.write_str("\\x")?;
                for byte in bytes {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
            Self::Date32(days) => f.write_str(&format_date32(*days)),
            Self::TimestampMicros(us) => write_timestamp_micros(*us, f),
            Self::Variant(v) => v.fmt(f),
            Self::Null(_) => f.write_str("NULL"),
        }
    }
}

/// Parses SQL integer text: surrounding whitespace, an optional sign and ASCII digits.
///
/// Text of any other form is a type mismatch, even when its leading digits already exceed
/// `T`, and so is a minus sign for an unsigned `T`, including on zero. A well-formed number
/// outside `T` is an overflow.
pub fn parse_int_text<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    text: &str,
    message: impl FnOnce() -> String,
) -> Result<T, IrError> {
    let trimmed = text.trim();
    let digits = trimmed.strip_prefix(['+', '-']).unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(IrError::type_mismatch(message()));
    }
    match trimmed.parse() {
        Ok(value) => Ok(value),
        // Only an unsigned type rejects `-1`; its text has no minus sign at all.
        Err(_) if trimmed.starts_with('-') && "-1".parse::<T>().is_err() => {
            Err(IrError::type_mismatch(message()))
        }
        Err(_) => Err(IrError::overflow(message())),
    }
}

pub fn parse_cast_bool(s: &str, src_label: &str) -> Result<bool, IrError> {
    let value = s.trim();
    if ["true", "t", "1"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(true)
    } else if ["false", "f", "0"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(false)
    } else {
        Err(IrError::type_mismatch(format!(
            "Cannot cast {src_label} '{s}' to Boolean"
        )))
    }
}

fn parse_bool_str(s: &str, src_label: &str) -> Result<ScalarValue, IrError> {
    parse_cast_bool(s, src_label).map(ScalarValue::Boolean)
}

fn parse_int_str<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    s: &str,
    src_label: &str,
    dst_label: &str,
    wrap: fn(T) -> ScalarValue,
) -> Result<ScalarValue, IrError> {
    parse_int_text(s, || {
        format!("Cannot cast {src_label} '{s}' to {dst_label}")
    })
    .map(wrap)
}

pub fn float_to_bool(value: f64) -> Result<bool, IrError> {
    if !value.is_finite() {
        return Err(IrError::overflow(format!(
            "Float {value} overflows Boolean"
        )));
    }
    Ok(value != 0.0)
}

/// Round a finite floating-point value to the nearest integer, with ties away from zero.
pub fn rounded_integer(value: f64, target: &DataType) -> Result<i128, IrError> {
    if !value.is_finite() {
        return Err(IrError::overflow(format!(
            "Float {value} overflows {target}"
        )));
    }
    // All SQL integer targets are at most 64 bits. Saturation to an i128 endpoint
    // still lies outside every target and is rejected by the checked narrowing.
    Ok(value.round() as i128)
}

fn cast_float_integer(value: f64, target: &DataType) -> Result<ScalarValue, IrError> {
    ScalarValue::from_integer(rounded_integer(value, target)?, target)
}

fn parse_integer(s: &str, src: &str, target: &DataType) -> Result<ScalarValue, IrError> {
    match target {
        DataType::Int32 => parse_int_str::<i32>(s, src, "Int32", ScalarValue::Int32),
        DataType::Int64 => parse_int_str::<i64>(s, src, "Int64", ScalarValue::Int64),
        DataType::Int8 => parse_int_str::<i8>(s, src, "Int8", ScalarValue::Int8),
        DataType::Int16 => parse_int_str::<i16>(s, src, "Int16", ScalarValue::Int16),
        DataType::UInt8 => parse_int_str::<u8>(s, src, "UInt8", ScalarValue::UInt8),
        DataType::UInt16 => parse_int_str::<u16>(s, src, "UInt16", ScalarValue::UInt16),
        DataType::UInt32 => parse_int_str::<u32>(s, src, "UInt32", ScalarValue::UInt32),
        DataType::UInt64 => parse_int_str::<u64>(s, src, "UInt64", ScalarValue::UInt64),
        _ => Err(IrError::type_mismatch(format!(
            "{target} is not an integer type"
        ))),
    }
}

/// Decodes an ASCII hex string without a prefix.
pub fn decode_hex(text: &str) -> Result<Vec<u8>, IrError> {
    let mut bytes = Vec::new();
    decode_hex_into(text, &mut bytes)?;
    Ok(bytes)
}

pub fn decode_hex_into(text: &str, bytes: &mut Vec<u8>) -> Result<(), IrError> {
    bytes.clear();
    append_hex(text, bytes)
}

fn append_hex(text: &str, bytes: &mut Vec<u8>) -> Result<(), IrError> {
    const NIBBLES: [u8; 256] = {
        let mut values = [u8::MAX; 256];
        let mut digit = 0;
        while digit < 16 {
            values[b"0123456789abcdef"[digit] as usize] = digit as u8;
            values[b"0123456789ABCDEF"[digit] as usize] = digit as u8;
            digit += 1;
        }
        values
    };
    if !text.len().is_multiple_of(2) {
        return Err(IrError::invalid_sql(
            "Hex requires an even number of digits",
        ));
    }
    bytes
        .try_reserve(text.len() / 2)
        .map_err(|_| IrError::overflow("Could not reserve hex result"))?;
    for &[high, low] in text.as_bytes().as_chunks::<2>().0 {
        let hi = NIBBLES[high as usize];
        let lo = NIBBLES[low as usize];
        if hi | lo == u8::MAX {
            return Err(IrError::invalid_sql("Invalid hex digit"));
        }
        bytes.push((hi << 4) | lo);
    }
    Ok(())
}

fn parse_float_str<T: std::str::FromStr>(
    s: &str,
    src_label: &str,
    dst_label: &str,
    wrap: fn(T) -> ScalarValue,
) -> Result<ScalarValue, IrError>
where
    T::Err: fmt::Display,
{
    s.trim().parse::<T>().map(wrap).map_err(|e| {
        IrError::type_mismatch(format!("Cannot cast {src_label} '{s}' to {dst_label}: {e}"))
    })
}

fn date_to_timestamp_micros(days: i32, overflow_msg: &str) -> Result<ScalarValue, IrError> {
    i64::from(days)
        .checked_mul(MICROS_PER_DAY_I64)
        .map(ScalarValue::TimestampMicros)
        .ok_or_else(|| IrError::overflow(overflow_msg))
}

fn timestamp_micros_to_date(
    us: i64,
    overflow_msg: impl FnOnce() -> String,
) -> Result<ScalarValue, IrError> {
    i32::try_from(us.div_euclid(MICROS_PER_DAY_I64))
        .map(ScalarValue::Date32)
        .map_err(|_| IrError::overflow(overflow_msg()))
}

fn integer_to_date(days: i64) -> Result<ScalarValue, IrError> {
    i32::try_from(days)
        .map(ScalarValue::Date32)
        .map_err(|_| IrError::overflow("Integer exceeds Date32 range"))
}

/// Returns whether SQL `CAST` / `TRY_CAST` supports converting `source` to `target`.
///
/// Value-level failures (such as overflow or malformed UTF-8/numeric text) remain runtime errors
/// recoverable by `TRY_CAST`; structurally invalid pairs (such as `DATE -> BOOLEAN` or
/// `BINARY -> DECIMAL`) are rejected unconditionally.
pub fn is_cast_supported(source: &DataType, target: &DataType) -> bool {
    if source == target
        || matches!(
            (source, target),
            (DataType::Null, _)
                | (_, DataType::Null)
                | (DataType::Variant, _)
                | (_, DataType::Variant)
                | (_, DataType::Utf8)
                | (DataType::Utf8, _)
        )
    {
        return true;
    }
    match target {
        DataType::Boolean => {
            source.is_integer()
                || matches!(
                    source,
                    DataType::Float32 | DataType::Float64 | DataType::Decimal(_, _)
                )
        }
        t if t.is_integer() => {
            source.is_integer()
                || matches!(
                    source,
                    DataType::Boolean
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal(_, _)
                )
                || matches!(
                    (source, t),
                    (DataType::Date32, DataType::Int32 | DataType::Int64)
                        | (DataType::TimestampMicros, DataType::Int64)
                )
        }
        DataType::Float32 | DataType::Float64 | DataType::Decimal(_, _) => {
            source.is_integer()
                || matches!(
                    source,
                    DataType::Boolean
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal(_, _)
                )
        }
        DataType::Date32 => matches!(
            source,
            DataType::TimestampMicros | DataType::Int32 | DataType::Int64
        ),
        DataType::TimestampMicros => matches!(source, DataType::Date32 | DataType::Int64),
        DataType::Binary => false,
        _ => false,
    }
}

/// Casts a [`goose_variant::VariantRef`] to a target Goose [`DataType`].
///
/// `JsonNull` maps to SQL `NULL` (`ScalarValue::Null(target.clone())`). Every other value converts
/// exactly as [`ScalarValue::cast_to`] converts the scalar it was built from. A `Variant` records
/// signedness but not integer width, so `Int` accepts any target that `BIGINT` accepts.
pub fn cast_variant_ref(value: VariantRef<'_>, target: &DataType) -> Result<ScalarValue, IrError> {
    if let DataType::Decimal(precision, scale) = target {
        goose_types::decimal::decimal_type((*precision).into(), (*scale).into())?;
    }
    if matches!(value, VariantRef::JsonNull) {
        return Ok(ScalarValue::Null(target.clone()));
    }
    let mismatch = |other: &VariantRef<'_>, dst: &dyn fmt::Display| {
        IrError::type_mismatch(format!(
            "Cannot cast Variant {} to {dst}",
            other.type_name()
        ))
    };
    match target {
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
        DataType::Variant => Ok(ScalarValue::Variant(value.to_owned())),
        DataType::Binary => match value {
            VariantRef::Binary(bytes) => Ok(ScalarValue::Binary(bytes.to_vec())),
            VariantRef::String(s) => Ok(ScalarValue::Binary(
                ScalarValue::binary_from_text(s)?.into_owned(),
            )),
            ref other => Err(mismatch(other, &"Binary")),
        },
        t if t.is_integer() => {
            let integer = match value {
                VariantRef::Int(v) => i128::from(v),
                VariantRef::UInt(v) => i128::from(v),
                VariantRef::Boolean(v) => i128::from(v),
                VariantRef::Float(v) => return cast_float_integer(v, target),
                VariantRef::Decimal(v, s) => goose_types::decimal::rescale(v, s, 0)?,
                VariantRef::Date32(d) if matches!(target, DataType::Int32 | DataType::Int64) => {
                    i128::from(d)
                }
                VariantRef::TimestampMicros(us) if matches!(target, DataType::Int64) => {
                    i128::from(us)
                }
                VariantRef::String(s) => return parse_integer(s, "Variant string", target),
                ref other => return Err(mismatch(other, target)),
            };
            ScalarValue::from_integer(integer, target)
        }
        DataType::Utf8 => Ok(match value.to_display_string() {
            Some(s) => ScalarValue::Utf8(s),
            None => ScalarValue::Null(DataType::Utf8),
        }),
        DataType::Boolean => match value {
            VariantRef::Boolean(b) => Ok(ScalarValue::Boolean(b)),
            VariantRef::Int(i) => Ok(ScalarValue::Boolean(i != 0)),
            VariantRef::UInt(u) => Ok(ScalarValue::Boolean(u != 0)),
            VariantRef::Float(f) => float_to_bool(f).map(ScalarValue::Boolean),
            VariantRef::Decimal(d, _) => Ok(ScalarValue::Boolean(d != 0)),
            VariantRef::String(s) => parse_bool_str(s, "Variant string"),
            ref other => Err(mismatch(other, &"Boolean")),
        },
        DataType::Float32 => match value {
            VariantRef::Boolean(b) => Ok(ScalarValue::Float32(f32::from(u8::from(b)))),
            VariantRef::Int(i) => Ok(ScalarValue::Float32(i as f32)),
            VariantRef::UInt(u) => Ok(ScalarValue::Float32(u as f32)),
            VariantRef::Float(f) => Ok(ScalarValue::Float32(f as f32)),
            VariantRef::Decimal(d, s) => {
                Ok(ScalarValue::Float32(goose_types::decimal::to_f32(d, s)))
            }
            VariantRef::String(s) => {
                parse_float_str::<f32>(s, "Variant string", "Float32", ScalarValue::Float32)
            }
            ref other => Err(mismatch(other, &"Float32")),
        },
        DataType::Float64 => match value {
            VariantRef::Boolean(b) => Ok(ScalarValue::Float64(f64::from(u8::from(b)))),
            VariantRef::Int(i) => Ok(ScalarValue::Float64(i as f64)),
            VariantRef::UInt(u) => Ok(ScalarValue::Float64(u as f64)),
            VariantRef::Float(f) => Ok(ScalarValue::Float64(f)),
            VariantRef::Decimal(d, s) => {
                Ok(ScalarValue::Float64(goose_types::decimal::to_f64(d, s)))
            }
            VariantRef::String(s) => {
                parse_float_str::<f64>(s, "Variant string", "Float64", ScalarValue::Float64)
            }
            ref other => Err(mismatch(other, &"Float64")),
        },
        DataType::Decimal(p, s) => {
            let (coefficient, scale) = match value {
                VariantRef::Boolean(b) => (i128::from(b), 0),
                VariantRef::Int(i) => (i128::from(i), 0),
                VariantRef::UInt(u) => (i128::from(u), 0),
                VariantRef::Decimal(d, ds) => (d, ds),
                VariantRef::Float(f) => return crate::decimal::float(f, *p, *s),
                VariantRef::String(st) => return crate::decimal::parse(st, *p, *s),
                ref other => return Err(mismatch(other, &format_args!("Decimal({p},{s})"))),
            };
            crate::decimal::checked(
                goose_types::decimal::rescale(coefficient, scale, *s)?,
                *p,
                *s,
            )
        }
        DataType::Date32 => match value {
            VariantRef::Date32(d) => Ok(ScalarValue::Date32(d)),
            VariantRef::Int(i) => integer_to_date(i),
            VariantRef::TimestampMicros(us) => {
                timestamp_micros_to_date(us, || format!("Variant timestamp {us} overflows Date32"))
            }
            VariantRef::String(s) => parse_date32(s).map(ScalarValue::Date32),
            ref other => Err(mismatch(other, &"Date32")),
        },
        DataType::TimestampMicros => match value {
            VariantRef::TimestampMicros(us) => Ok(ScalarValue::TimestampMicros(us)),
            VariantRef::Date32(d) => {
                date_to_timestamp_micros(d, "Variant date overflows TimestampMicros")
            }
            VariantRef::Int(i) => Ok(ScalarValue::TimestampMicros(i)),
            VariantRef::String(s) => {
                parse_iso_timestamp_micros(s).map(ScalarValue::TimestampMicros)
            }
            ref other => Err(mismatch(other, &"TimestampMicros")),
        },
        _ => Err(mismatch(&value, target)),
    }
}

macro_rules! scalar_from {
    ($($ty:ty => $variant:ident),* $(,)?) => {
        $(
            impl From<$ty> for ScalarValue {
                fn from(v: $ty) -> Self {
                    ScalarValue::$variant(v)
                }
            }
        )*
    };
}

scalar_from! {
    bool => Boolean,
    i32 => Int32,
    i64 => Int64,
    i8 => Int8,
    i16 => Int16,
    u8 => UInt8,
    u16 => UInt16,
    u32 => UInt32,
    u64 => UInt64,
    Vec<u8> => Binary,
    f32 => Float32,
    f64 => Float64,
    String => Utf8,
}

impl From<&str> for ScalarValue {
    fn from(v: &str) -> Self {
        ScalarValue::Utf8(v.to_string())
    }
}

/// Appends [`ScalarValue`]s to a [`VariantBuilder`].
pub trait VariantBuilderExt {
    /// Appends a scalar, preserving its value type and representing SQL NULL as JSON null.
    fn add_scalar(&mut self, value: &ScalarValue) -> Result<(), IrError>;
}

impl VariantBuilderExt for VariantBuilder {
    fn add_scalar(&mut self, value: &ScalarValue) -> Result<(), IrError> {
        match value {
            ScalarValue::Null(_) => self.add_json_null(),
            ScalarValue::Boolean(v) => self.add_bool(*v),
            ScalarValue::Int32(v) => self.add_i64(i64::from(*v)),
            ScalarValue::Int64(v) => self.add_i64(*v),
            ScalarValue::Int8(v) => self.add_i64(i64::from(*v)),
            ScalarValue::Int16(v) => self.add_i64(i64::from(*v)),
            ScalarValue::UInt8(v) => self.add_u64(u64::from(*v)),
            ScalarValue::UInt16(v) => self.add_u64(u64::from(*v)),
            ScalarValue::UInt32(v) => self.add_u64(u64::from(*v)),
            ScalarValue::UInt64(v) => self.add_u64(*v),
            ScalarValue::Binary(v) => self.add_binary(v)?,
            ScalarValue::Float32(v) => self.add_f32(*v),
            ScalarValue::Float64(v) => self.add_f64(*v),
            ScalarValue::Decimal128(v, _, s) => self.add_decimal128(*v, *s),
            ScalarValue::Utf8(v) => self.add_string(v)?,
            ScalarValue::Date32(v) => self.add_date32(*v),
            ScalarValue::TimestampMicros(v) => self.add_timestamp_micros(*v),
            ScalarValue::Variant(v) => self.add_value(v.as_ref())?,
        }
        Ok(())
    }
}
