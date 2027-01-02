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

//! Dedicated on-disk type system, compact binary scalar encoding, and table-level
//! 1024-register HyperLogLog sketches for `.goose` files.
//!
//! Decoupled from engine IR and RPC wire types so engine changes never alter disk format.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashSet;

use exn::Result;

use crate::FormatError;

/// Largest supported fixed-point decimal precision on `.goose` disk.
const MAX_DECIMAL_PRECISION: u8 = 38;
/// Largest decimal precision whose coefficients fit in physical `Int64`.
const MAX_NARROW_DECIMAL_PRECISION: u8 = 18;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhysicalType {
    Null,
    Boolean,
    Int64,
    UInt64,
    Float64,
    Int128,
    Binary,
}

const NANOS_PER_MICRO: i64 = 1_000;
pub(crate) const HLL_P: u32 = 10;
pub(crate) const HLL_REGISTERS: usize = 1 << HLL_P;
/// Maximum byte length stored in stripe/table string or binary min/max bounds (matches `PGI1`).
pub const MAX_SCALAR_BYTES_LEN: usize = 64;

#[inline]
pub(crate) fn micros_to_nanos(micros: i64) -> Result<i64, FormatError> {
    micros.checked_mul(NANOS_PER_MICRO).ok_or_else(|| {
        FormatError::overflow(format!(
            "Timestamp {micros} us exceeds i64 Unix nanosecond range"
        ))
        .into()
    })
}

#[inline]
pub(crate) const fn micros_to_nanos_i128(micros: i64) -> i128 {
    (micros as i128) * (NANOS_PER_MICRO as i128)
}

#[inline]
pub fn nanos_to_micros(nanos: i64) -> i64 {
    nanos.div_euclid(NANOS_PER_MICRO)
}

#[inline]
pub fn nanos_i128_to_micros(nanos: i128) -> Result<i64, FormatError> {
    i64::try_from(nanos.div_euclid(i128::from(NANOS_PER_MICRO))).map_err(|_| {
        FormatError::data_corruption(format!(
            "Timestamp {nanos} ns exceeds i64 microsecond range"
        ))
        .into()
    })
}

/// Validates `(precision, scale)` against SQL decimal bounds (`1..=38`, `0..=precision`).
#[inline]
fn validate_decimal_type(precision: u8, scale: i8) -> Result<(), FormatError> {
    if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) || !(0..=precision as i8).contains(&scale)
    {
        exn::bail!(FormatError::data_corruption(format!(
            "Invalid DECIMAL({precision},{scale})"
        )));
    }
    Ok(())
}

/// Format-native typed scalar value stored in `.goose` stripe and table zone-map bounds.
#[derive(Clone, Debug, PartialEq)]
pub enum FormatScalar {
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
    Utf8(String),
    Binary(Vec<u8>),
}

impl FormatScalar {
    #[inline]
    pub(crate) fn is_nan(&self) -> bool {
        match self {
            Self::Float32(x) => x.is_nan(),
            Self::Float64(x) => x.is_nan(),
            _ => false,
        }
    }

    #[inline]
    pub fn is_float(&self) -> bool {
        matches!(self, Self::Float32(_) | Self::Float64(_))
    }

    #[inline]
    pub fn as_integer(&self) -> Option<i128> {
        Some(match *self {
            Self::Int8(v) => i128::from(v),
            Self::Int16(v) => i128::from(v),
            Self::Int32(v) => i128::from(v),
            Self::Int64(v) => i128::from(v),
            Self::UInt8(v) => i128::from(v),
            Self::UInt16(v) => i128::from(v),
            Self::UInt32(v) => i128::from(v),
            Self::UInt64(v) => i128::from(v),
            _ => return None,
        })
    }

    pub fn partial_cmp_bound(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Boolean(a), Self::Boolean(b)) => Some(a.cmp(b)),
            (Self::Int8(a), Self::Int8(b)) => Some(a.cmp(b)),
            (Self::Int16(a), Self::Int16(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int32(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::UInt8(a), Self::UInt8(b)) => Some(a.cmp(b)),
            (Self::UInt16(a), Self::UInt16(b)) => Some(a.cmp(b)),
            (Self::UInt32(a), Self::UInt32(b)) => Some(a.cmp(b)),
            (Self::UInt64(a), Self::UInt64(b)) => Some(a.cmp(b)),
            (Self::Float32(a), Self::Float32(b)) => a.partial_cmp(b),
            (Self::Float64(a), Self::Float64(b)) => a.partial_cmp(b),
            (Self::Date32(a), Self::Date32(b)) => Some(a.cmp(b)),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => Some(a.cmp(b)),
            (Self::Decimal128(a, p1, s1), Self::Decimal128(b, p2, s2)) if p1 == p2 && s1 == s2 => {
                Some(a.cmp(b))
            }
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Binary(a), Self::Binary(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    /// Whether this scalar matches the logical and physical type declared by `field`.
    pub(crate) fn matches_field(&self, field: &GooseField) -> bool {
        match &field.logical_type {
            GooseLogicalType::None | GooseLogicalType::Extension { .. } => matches!(
                (self, field.physical_type),
                (Self::Boolean(_), PhysicalType::Boolean)
                    | (Self::Int64(_), PhysicalType::Int64)
                    | (Self::UInt64(_), PhysicalType::UInt64)
                    | (Self::Float64(_), PhysicalType::Float64)
                    | (Self::Binary(_), PhysicalType::Binary)
            ),
            GooseLogicalType::Int {
                bit_width,
                is_signed,
            } => matches!(
                (self, *bit_width, *is_signed),
                (Self::Int8(_), 8, true)
                    | (Self::Int16(_), 16, true)
                    | (Self::Int32(_), 32, true)
                    | (Self::Int64(_), 64, true)
                    | (Self::UInt8(_), 8, false)
                    | (Self::UInt16(_), 16, false)
                    | (Self::UInt32(_), 32, false)
                    | (Self::UInt64(_), 64, false)
            ),
            GooseLogicalType::Float { bit_width } => matches!(
                (self, *bit_width),
                (Self::Float32(_), 32) | (Self::Float64(_), 64)
            ),
            GooseLogicalType::Utf8 => matches!(self, Self::Utf8(_)),
            GooseLogicalType::Date => matches!(self, Self::Date32(_)),
            GooseLogicalType::Timestamp { .. } => matches!(self, Self::TimestampMicros(_)),
            GooseLogicalType::Decimal { precision, scale } => {
                matches!(self, Self::Decimal128(_, p, s) if p == precision && s == scale)
            }
            GooseLogicalType::Variant
            | GooseLogicalType::List
            | GooseLogicalType::Struct
            | GooseLogicalType::Map => false,
        }
    }
}

fn validate_plain_physical(pt: PhysicalType) -> Result<(), FormatError> {
    if pt == PhysicalType::Int128 {
        exn::bail!(FormatError::data_corruption(
            "Unsupported standalone Goose physical type Int128 without Decimal logical type"
        ));
    }
    Ok(())
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GooseLogicalType {
    None,
    Int {
        bit_width: u8,
        is_signed: bool,
    },
    Float {
        bit_width: u8,
    },
    Utf8,
    Date,
    Timestamp {
        timezone: Option<String>,
    },
    Decimal {
        precision: u8,
        scale: i8,
    },
    Variant,
    Extension {
        name: String,
        metadata: Option<String>,
    },
    // Reserved tags. Nested schemas are unsupported, so the wire type cannot recurse.
    List,
    Struct,
    Map,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GooseField {
    pub id: u32,
    pub name: String,
    pub physical_type: PhysicalType,
    pub logical_type: GooseLogicalType,
    pub nullable: bool,
    #[rkyv(with = rkyv::with::AsVec)]
    pub metadata: BTreeMap<String, String>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GooseSchema {
    pub fields: Vec<GooseField>,
    #[rkyv(with = rkyv::with::AsVec)]
    pub metadata: BTreeMap<String, String>,
}

impl GooseSchema {
    pub(crate) fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Whether this schema contains any nested (`Struct`, `List`, or `Map`) columns.
    #[inline]
    pub fn has_nested_types(&self) -> bool {
        self.fields.iter().any(|f| {
            matches!(
                f.logical_type,
                GooseLogicalType::List | GooseLogicalType::Struct | GooseLogicalType::Map
            )
        })
    }

    /// Validates unique non-zero field IDs and every field's logical/physical type pairing.
    pub fn validate(&self) -> Result<(), FormatError> {
        let mut ids = HashSet::with_capacity(self.fields.len());
        for f in &self.fields {
            if f.id == 0 || !ids.insert(f.id) {
                exn::bail!(FormatError::data_corruption(format!(
                    "Invalid or duplicate Goose field id {}",
                    f.id
                )));
            }
            f.validate()?;
        }
        Ok(())
    }
}

impl GooseField {
    /// Validates that `self.logical_type` is supported and pairs legally with `self.physical_type`.
    pub fn validate(&self) -> Result<(), FormatError> {
        match &self.logical_type {
            GooseLogicalType::None | GooseLogicalType::Extension { .. } => {
                validate_plain_physical(self.physical_type)?;
            }
            GooseLogicalType::Int {
                bit_width,
                is_signed,
            } => match (*bit_width, *is_signed) {
                (8 | 16 | 32 | 64, true) | (8 | 16 | 32, false) => {
                    if self.physical_type != PhysicalType::Int64 {
                        let prefix = if *is_signed { "Int" } else { "UInt" };
                        exn::bail!(FormatError::data_corruption(format!(
                            "Goose {prefix}{bit_width} logical type requires Int64 physical storage"
                        )));
                    }
                }
                (64, false) => {
                    if self.physical_type != PhysicalType::UInt64 {
                        exn::bail!(FormatError::data_corruption(
                            "Goose UInt64 logical type requires UInt64 physical storage"
                        ));
                    }
                }
                (w, s) => exn::bail!(FormatError::data_corruption(format!(
                    "Unsupported Goose LogicalInt width={w} signed={s}"
                ))),
            },
            GooseLogicalType::Float { bit_width } => match *bit_width {
                32 | 64 => {
                    if self.physical_type != PhysicalType::Float64 {
                        exn::bail!(FormatError::data_corruption(format!(
                            "Goose Float{bit_width} logical type requires Float64 physical storage"
                        )));
                    }
                }
                w => exn::bail!(FormatError::data_corruption(format!(
                    "Unsupported Goose LogicalFloat width={w}"
                ))),
            },
            GooseLogicalType::Utf8 => {
                if self.physical_type != PhysicalType::Binary {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Utf8 logical type requires Binary physical storage"
                    ));
                }
            }
            GooseLogicalType::Date => {
                if self.physical_type != PhysicalType::Int64 {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Date logical type requires Int64 physical storage"
                    ));
                }
            }
            GooseLogicalType::Timestamp { timezone } => {
                if !matches!(
                    self.physical_type,
                    PhysicalType::Int64 | PhysicalType::Int128
                ) {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Timestamp logical type requires Int64 or Int128 physical storage"
                    ));
                }
                if let Some(tz) = timezone {
                    exn::bail!(FormatError::data_corruption(format!(
                        "Unsupported Goose Timestamp timezone '{tz}'"
                    )));
                }
            }
            GooseLogicalType::Decimal { precision, scale } => {
                validate_decimal_type(*precision, *scale).map_err(|e| {
                    exn::Exn::new(FormatError::data_corruption(format!(
                        "Invalid Goose Decimal({precision}, {scale}): {e}"
                    )))
                })?;
                let canonical = if *precision <= MAX_NARROW_DECIMAL_PRECISION {
                    PhysicalType::Int64
                } else {
                    PhysicalType::Int128
                };
                // A field declares the canonical type for its precision, or `Int128`; only
                // its chunks narrow wider decimals to `Int64`.
                if self.physical_type != canonical && self.physical_type != PhysicalType::Int128 {
                    exn::bail!(FormatError::data_corruption(format!(
                        "Incompatible physical type {:?} for Goose Decimal({precision}, {scale})",
                        self.physical_type
                    )));
                }
            }
            GooseLogicalType::Variant => {
                if self.physical_type != PhysicalType::Binary {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Variant logical type requires Binary physical storage"
                    ));
                }
            }
            GooseLogicalType::List => {
                if self.physical_type != PhysicalType::UInt64 {
                    exn::bail!(FormatError::data_corruption(
                        "Goose List logical type requires UInt64 physical storage"
                    ));
                }
            }
            GooseLogicalType::Struct => {
                if self.physical_type != PhysicalType::Boolean {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Struct logical type requires Boolean physical storage"
                    ));
                }
            }
            GooseLogicalType::Map => {
                if self.physical_type != PhysicalType::UInt64 {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Map logical type requires UInt64 physical storage"
                    ));
                }
            }
        }
        Ok(())
    }

    #[inline]
    fn is_narrow_decimal(&self) -> bool {
        matches!(
            self.logical_type,
            GooseLogicalType::Decimal { precision, .. }
                if (1..=MAX_NARROW_DECIMAL_PRECISION).contains(&precision)
        )
    }

    #[inline]
    pub(crate) fn is_int64_backed(&self) -> bool {
        matches!(
            self.logical_type,
            GooseLogicalType::Int {
                bit_width: 8 | 16 | 32 | 64,
                is_signed: true,
            } | GooseLogicalType::Int {
                bit_width: 8 | 16 | 32,
                is_signed: false,
            } | GooseLogicalType::Date
                | GooseLogicalType::Timestamp { .. }
        ) || self.is_narrow_decimal()
            || (matches!(
                self.logical_type,
                GooseLogicalType::None | GooseLogicalType::Extension { .. }
            ) && self.physical_type == PhysicalType::Int64)
    }

    /// Whether a column chunk of this field may store physical type `pt`. Decimal and timestamp
    /// chunks store `Int64` when all values fit and widen to `Int128` otherwise.
    #[inline]
    pub(crate) fn physical_type_compatible(&self, pt: PhysicalType) -> bool {
        match self.logical_type {
            GooseLogicalType::Decimal { .. } | GooseLogicalType::Timestamp { .. } => {
                pt == PhysicalType::Int128 || pt == PhysicalType::Int64
            }
            _ => pt == self.physical_type,
        }
    }

    /// Minimum uncompressed logical byte footprint for `rows` values of this field.
    pub fn fixed_bytes(&self, rows: usize) -> usize {
        match &self.logical_type {
            GooseLogicalType::None | GooseLogicalType::Extension { .. } => {
                match self.physical_type {
                    PhysicalType::Null => 0,
                    PhysicalType::Boolean => rows.div_ceil(8),
                    PhysicalType::Int64 | PhysicalType::UInt64 | PhysicalType::Float64 => {
                        rows.saturating_mul(8)
                    }
                    PhysicalType::Int128 | PhysicalType::Binary => rows.saturating_mul(16),
                }
            }
            GooseLogicalType::Int { bit_width, .. } => match *bit_width {
                8 => rows,
                16 => rows.saturating_mul(2),
                32 => rows.saturating_mul(4),
                _ => rows.saturating_mul(8),
            },
            GooseLogicalType::Float { bit_width } => match *bit_width {
                32 => rows.saturating_mul(4),
                _ => rows.saturating_mul(8),
            },
            GooseLogicalType::Date => rows.saturating_mul(4),
            GooseLogicalType::Timestamp { .. } | GooseLogicalType::Variant => {
                rows.saturating_mul(8)
            }
            GooseLogicalType::Utf8 | GooseLogicalType::Decimal { .. } => rows.saturating_mul(16),
            GooseLogicalType::List | GooseLogicalType::Struct | GooseLogicalType::Map => 0,
        }
    }

    pub(crate) fn type_name(&self) -> String {
        match &self.logical_type {
            GooseLogicalType::None | GooseLogicalType::Extension { .. } => {
                format!("{:?}", self.physical_type)
            }
            GooseLogicalType::Int {
                bit_width,
                is_signed,
            } => {
                let prefix = if *is_signed { "Int" } else { "UInt" };
                format!("{prefix}{bit_width}")
            }
            GooseLogicalType::Float { bit_width } => format!("Float{bit_width}"),
            GooseLogicalType::Utf8 => "Utf8".to_owned(),
            GooseLogicalType::Date => "Date32".to_owned(),
            GooseLogicalType::Timestamp { .. } => "Timestamp".to_owned(),
            GooseLogicalType::Decimal { precision, scale } => {
                format!("Decimal({precision}, {scale})")
            }
            GooseLogicalType::Variant => "Variant".to_owned(),
            GooseLogicalType::List => "List".to_owned(),
            GooseLogicalType::Struct => "Struct".to_owned(),
            GooseLogicalType::Map => "Map".to_owned(),
        }
    }
}

// =============================================================================
// Compact binary scalar encoding for stripe/table min & max bounds
// =============================================================================

const SCALAR_BOOL: u8 = 1;
const SCALAR_I8: u8 = 2;
const SCALAR_I16: u8 = 3;
const SCALAR_I32: u8 = 4;
const SCALAR_I64: u8 = 5;
const SCALAR_U8: u8 = 6;
const SCALAR_U16: u8 = 7;
const SCALAR_U32: u8 = 8;
const SCALAR_U64: u8 = 9;
const SCALAR_F32: u8 = 10;
const SCALAR_F64: u8 = 11;
const SCALAR_UTF8: u8 = 12;
const SCALAR_BINARY: u8 = 13;
const SCALAR_DATE32: u8 = 14;
const SCALAR_TIMESTAMP_NANOS: u8 = 15;
const SCALAR_DECIMAL128: u8 = 16;
const SCALAR_UTF8_TRUNC_LOWER: u8 = 17;
const SCALAR_BINARY_TRUNC_LOWER: u8 = 18;
const SCALAR_UTF8_TRUNC_UPPER: u8 = 19;
const SCALAR_BINARY_TRUNC_UPPER: u8 = 20;
const SCALAR_TIMESTAMP_NANOS_I128: u8 = 21;

pub(crate) fn truncate_utf8_prefix(s: &str, max_bytes: usize) -> &str {
    &s[..s.floor_char_boundary(max_bytes)]
}

pub(crate) fn utf8_prefix_upper(s: &str) -> Option<String> {
    let prefix = truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN);
    for (i, c) in prefix.char_indices().rev() {
        let next = match c {
            char::MAX => continue,
            '\u{d7ff}' => '\u{e000}',
            _ => char::from_u32(u32::from(c) + 1)?,
        };
        if i + next.len_utf8() <= MAX_SCALAR_BYTES_LEN {
            let mut upper = prefix[..i].to_owned();
            upper.push(next);
            return Some(upper);
        }
    }
    None
}

pub(crate) fn binary_prefix_upper(bytes: &[u8]) -> Option<Vec<u8>> {
    let prefix = &bytes[..MAX_SCALAR_BYTES_LEN];
    let i = prefix.iter().rposition(|&b| b != u8::MAX)?;
    let mut upper = prefix[..=i].to_vec();
    upper[i] += 1;
    Some(upper)
}

/// Encode a stripe/table bound using at most 64 payload bytes for byte strings.
/// A shortened upper bound uses the ordinary scalar tag so readers can also prune with it.
pub(crate) fn encode_scalar_bound(
    val: &FormatScalar,
    is_upper: bool,
) -> Result<Vec<u8>, FormatError> {
    let mut out = Vec::new();
    match val {
        FormatScalar::Boolean(v) => {
            out.push(SCALAR_BOOL);
            out.push(u8::from(*v));
        }
        FormatScalar::Int8(v) => {
            out.push(SCALAR_I8);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::Int16(v) => {
            out.push(SCALAR_I16);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::Int32(v) => {
            out.push(SCALAR_I32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::Int64(v) => {
            out.push(SCALAR_I64);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::UInt8(v) => {
            out.push(SCALAR_U8);
            out.push(*v);
        }
        FormatScalar::UInt16(v) => {
            out.push(SCALAR_U16);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::UInt32(v) => {
            out.push(SCALAR_U32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::UInt64(v) => {
            out.push(SCALAR_U64);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::Float32(v) => {
            out.push(SCALAR_F32);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        FormatScalar::Float64(v) => {
            out.push(SCALAR_F64);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        FormatScalar::Utf8(s) => {
            if s.len() <= MAX_SCALAR_BYTES_LEN {
                out.reserve(1 + s.len());
                out.push(SCALAR_UTF8);
                out.extend_from_slice(s.as_bytes());
            } else if is_upper {
                if let Some(upper) = utf8_prefix_upper(s) {
                    out.push(SCALAR_UTF8);
                    out.extend_from_slice(upper.as_bytes());
                }
            } else {
                out.push(SCALAR_UTF8_TRUNC_LOWER);
                out.extend_from_slice(truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN).as_bytes());
            }
        }
        FormatScalar::Binary(b) => {
            if b.len() <= MAX_SCALAR_BYTES_LEN {
                out.push(SCALAR_BINARY);
                out.extend_from_slice(b);
            } else if is_upper {
                if let Some(upper) = binary_prefix_upper(b) {
                    out.push(SCALAR_BINARY);
                    out.extend_from_slice(&upper);
                }
            } else {
                out.push(SCALAR_BINARY_TRUNC_LOWER);
                out.extend_from_slice(&b[..MAX_SCALAR_BYTES_LEN]);
            }
        }
        FormatScalar::Date32(v) => {
            out.push(SCALAR_DATE32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        FormatScalar::TimestampMicros(v) => {
            if let Ok(nanos) = micros_to_nanos(*v) {
                out.push(SCALAR_TIMESTAMP_NANOS);
                out.extend_from_slice(&nanos.to_le_bytes());
            } else {
                let nanos = micros_to_nanos_i128(*v);
                out.push(SCALAR_TIMESTAMP_NANOS_I128);
                out.extend_from_slice(&nanos.to_le_bytes());
            }
        }
        FormatScalar::Decimal128(v, p, s) => {
            out.reserve(19);
            out.push(SCALAR_DECIMAL128);
            out.extend_from_slice(&v.to_le_bytes());
            out.push(*p);
            out.push(*s as u8);
        }
    }
    Ok(out)
}

/// Decode a compact binary scalar bound (`is_upper = false` for min, `true` for max).
///
/// Returns `Ok(None)` for empty slices, truncated upper bounds, or unknown future scalar tags
/// (forward-compatible conservative pruning degradation).
pub(crate) fn decode_scalar_bound(
    bytes: &[u8],
    is_upper: bool,
) -> Result<Option<FormatScalar>, FormatError> {
    let Some((&tag, rest)) = bytes.split_first() else {
        return Ok(None);
    };
    let expect_len = |n: usize| -> Result<&[u8], FormatError> {
        if rest.len() != n {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose scalar statistic length"
            ));
        }
        Ok(rest)
    };
    Ok(match tag {
        SCALAR_BOOL => {
            let b = expect_len(1)?;
            Some(FormatScalar::Boolean(b[0] != 0))
        }
        SCALAR_I8 => {
            let b = expect_len(1)?;
            Some(FormatScalar::Int8(b[0] as i8))
        }
        SCALAR_I16 => {
            let b = expect_len(2)?;
            Some(FormatScalar::Int16(i16::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_I32 => {
            let b = expect_len(4)?;
            Some(FormatScalar::Int32(i32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_I64 => {
            let b = expect_len(8)?;
            Some(FormatScalar::Int64(i64::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U8 => {
            let b = expect_len(1)?;
            Some(FormatScalar::UInt8(b[0]))
        }
        SCALAR_U16 => {
            let b = expect_len(2)?;
            Some(FormatScalar::UInt16(u16::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U32 => {
            let b = expect_len(4)?;
            Some(FormatScalar::UInt32(u32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U64 => {
            let b = expect_len(8)?;
            Some(FormatScalar::UInt64(u64::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_F32 => {
            let b = expect_len(4)?;
            Some(FormatScalar::Float32(f32::from_bits(u32::from_le_bytes(
                b.try_into().unwrap(),
            ))))
        }
        SCALAR_F64 => {
            let b = expect_len(8)?;
            Some(FormatScalar::Float64(f64::from_bits(u64::from_le_bytes(
                b.try_into().unwrap(),
            ))))
        }
        SCALAR_UTF8 => {
            let s = std::str::from_utf8(rest)
                .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            Some(FormatScalar::Utf8(s.to_owned()))
        }
        SCALAR_BINARY => Some(FormatScalar::Binary(rest.to_vec())),
        SCALAR_UTF8_TRUNC_LOWER => {
            let s = std::str::from_utf8(rest)
                .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            if is_upper {
                None
            } else {
                Some(FormatScalar::Utf8(s.to_owned()))
            }
        }
        SCALAR_BINARY_TRUNC_LOWER => {
            if is_upper {
                None
            } else {
                Some(FormatScalar::Binary(rest.to_vec()))
            }
        }
        SCALAR_UTF8_TRUNC_UPPER => {
            let _ = std::str::from_utf8(rest)
                .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            None
        }
        SCALAR_BINARY_TRUNC_UPPER => None,
        SCALAR_DATE32 => {
            let b = expect_len(4)?;
            Some(FormatScalar::Date32(i32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_TIMESTAMP_NANOS => {
            let b = expect_len(8)?;
            let nanos = i64::from_le_bytes(b.try_into().unwrap());
            Some(FormatScalar::TimestampMicros(nanos_to_micros(nanos)))
        }
        SCALAR_TIMESTAMP_NANOS_I128 => {
            let b = expect_len(16)?;
            let nanos = i128::from_le_bytes(b.try_into().unwrap());
            Some(FormatScalar::TimestampMicros(nanos_i128_to_micros(nanos)?))
        }
        SCALAR_DECIMAL128 => {
            let b = expect_len(18)?;
            let v = i128::from_le_bytes(b[0..16].try_into().unwrap());
            let p = b[16];
            let s = b[17] as i8;
            validate_decimal_type(p, s).map_err(|e| {
                exn::Exn::new(FormatError::data_corruption(format!(
                    "Invalid Goose decimal scalar stat: {e}"
                )))
            })?;
            Some(FormatScalar::Decimal128(v, p, s))
        }
        _ => None,
    })
}

// =============================================================================
// 1024-register HyperLogLog (p = 10, 1 KiB per column at table level)
// =============================================================================

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableHll {
    pub regs: Vec<u8>,
}

impl Default for TableHll {
    fn default() -> Self {
        Self::new()
    }
}

impl TableHll {
    pub fn new() -> Self {
        Self {
            regs: vec![0u8; HLL_REGISTERS],
        }
    }

    pub(crate) fn from_registers(regs: &[u8]) -> Option<Self> {
        if regs.len() == HLL_REGISTERS {
            Some(Self {
                regs: regs.to_vec(),
            })
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn add_u64(&mut self, value: u64) {
        let mut h = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^= h >> 31;
        let idx = (h >> (64 - HLL_P)) as usize;
        let rem = (h << HLL_P) | (1u64 << (HLL_P - 1));
        let rho = (rem.leading_zeros() as u8) + 1;
        if rho > self.regs[idx] {
            self.regs[idx] = rho;
        }
    }

    #[inline]
    pub fn add_bytes(&mut self, bytes: &[u8]) {
        self.add_u64(hashcrew::xxhash::xxh3_64(bytes));
    }

    pub(crate) fn merge_slice(&mut self, other: &[u8]) {
        if other.len() != HLL_REGISTERS {
            return;
        }
        if self.regs.len() != HLL_REGISTERS {
            self.regs = other.to_vec();
            return;
        }
        for (dst, &src) in self.regs.iter_mut().zip(other) {
            if src > *dst {
                *dst = src;
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.regs.iter().all(|&r| r == 0)
    }

    pub fn estimate_slice(regs: &[u8]) -> Option<u64> {
        if regs.len() != HLL_REGISTERS {
            return None;
        }
        let m = HLL_REGISTERS as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut sum = 0.0f64;
        let mut zeros = 0usize;
        for &r in regs {
            if r == 0 {
                zeros += 1;
                sum += 1.0;
            } else {
                sum += 1.0 / (1u64 << r.min(63)) as f64;
            }
        }
        if zeros == HLL_REGISTERS {
            return Some(0);
        }
        let raw = alpha * m * m / sum;
        let est = if raw <= 2.5 * m && zeros > 0 {
            m * (m / zeros as f64).ln()
        } else {
            raw
        };
        Some(est.round().max(1.0) as u64)
    }
}
