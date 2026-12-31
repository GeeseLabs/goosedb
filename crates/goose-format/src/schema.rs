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
//! Decoupled from RPC `stage_scan::Wire*` types so RPC changes never alter disk format.

use std::collections::BTreeMap;
use std::collections::HashSet;

use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::IoError;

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
pub(crate) const MAX_SCALAR_BYTES_LEN: usize = 64;

#[inline]
pub(crate) fn micros_to_nanos(micros: i64) -> Result<i64, IoError> {
    micros.checked_mul(NANOS_PER_MICRO).ok_or_else(|| {
        IoError::overflow(format!(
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
pub fn nanos_i128_to_micros(nanos: i128) -> Result<i64, IoError> {
    i64::try_from(nanos.div_euclid(i128::from(NANOS_PER_MICRO))).map_err(|_| {
        IoError::data_corruption(format!(
            "Timestamp {nanos} ns exceeds i64 microsecond range"
        ))
        .into()
    })
}

/// Canonical minimal 64-bit physical type chosen for an IR `DataType` on `.goose` disk.
#[inline]
pub(crate) fn physical_type_for_ir(dt: &DataType) -> PhysicalType {
    match dt {
        DataType::Null => PhysicalType::Null,
        DataType::Boolean => PhysicalType::Boolean,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::Date32
        | DataType::TimestampMicros => PhysicalType::Int64,
        DataType::UInt64 => PhysicalType::UInt64,
        DataType::Float32 | DataType::Float64 => PhysicalType::Float64,
        DataType::Decimal(p, _) if *p <= DataType::MAX_NARROW_DECIMAL_PRECISION => {
            PhysicalType::Int64
        }
        DataType::Decimal(_, _) => PhysicalType::Int128,
        DataType::Binary | DataType::Utf8 | DataType::Variant => PhysicalType::Binary,
        _ => unreachable!("unsupported DataType: {dt:?}"),
    }
}

/// Whether a column chunk of IR type `dt` may store physical type `pt`. Decimal and timestamp
/// chunks store `Int64` when all values fit and widen to `Int128` otherwise.
pub(crate) fn physical_type_compatible_with_ir(pt: PhysicalType, dt: &DataType) -> bool {
    match dt {
        DataType::Decimal(..) | DataType::TimestampMicros => {
            pt == PhysicalType::Int128 || pt == PhysicalType::Int64
        }
        _ => pt == physical_type_for_ir(dt),
    }
}

fn plain_physical_into_ir(pt: PhysicalType) -> Result<DataType, IoError> {
    Ok(match pt {
        PhysicalType::Null => DataType::Null,
        PhysicalType::Boolean => DataType::Boolean,
        PhysicalType::Int64 => DataType::Int64,
        PhysicalType::UInt64 => DataType::UInt64,
        PhysicalType::Float64 => DataType::Float64,
        PhysicalType::Binary => DataType::Binary,
        PhysicalType::Int128 => exn::bail!(IoError::data_corruption(
            "Unsupported standalone Goose physical type Int128 without Decimal logical type"
        )),
    })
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
    pub fn from_ir(schema: &Schema) -> Self {
        let fields = schema
            .fields
            .iter()
            .enumerate()
            .map(|(idx, f)| {
                let physical_type = physical_type_for_ir(&f.data_type);
                let logical_type = match f.data_type {
                    DataType::Int8 => GooseLogicalType::Int {
                        bit_width: 8,
                        is_signed: true,
                    },
                    DataType::Int16 => GooseLogicalType::Int {
                        bit_width: 16,
                        is_signed: true,
                    },
                    DataType::Int32 => GooseLogicalType::Int {
                        bit_width: 32,
                        is_signed: true,
                    },
                    DataType::UInt8 => GooseLogicalType::Int {
                        bit_width: 8,
                        is_signed: false,
                    },
                    DataType::UInt16 => GooseLogicalType::Int {
                        bit_width: 16,
                        is_signed: false,
                    },
                    DataType::UInt32 => GooseLogicalType::Int {
                        bit_width: 32,
                        is_signed: false,
                    },
                    DataType::Float32 => GooseLogicalType::Float { bit_width: 32 },
                    DataType::Utf8 => GooseLogicalType::Utf8,
                    DataType::Date32 => GooseLogicalType::Date,
                    DataType::TimestampMicros => GooseLogicalType::Timestamp { timezone: None },
                    DataType::Decimal(precision, scale) => {
                        GooseLogicalType::Decimal { precision, scale }
                    }
                    DataType::Variant => GooseLogicalType::Variant,
                    _ => GooseLogicalType::None,
                };
                GooseField {
                    id: (idx + 1) as u32,
                    name: f.name.clone(),
                    physical_type,
                    logical_type,
                    nullable: f.nullable,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        Self {
            fields,
            metadata: BTreeMap::new(),
        }
    }

    /// Builds the schema of `schema` with caller-assigned field IDs, such as Apache Iceberg
    /// field IDs, so readers can resolve renamed and reordered columns by ID.
    pub fn from_ir_with_field_ids(schema: &Schema, field_ids: &[i32]) -> Result<Self, IoError> {
        if field_ids.len() != schema.len() {
            exn::bail!(IoError::internal(format!(
                "Expected {} Goose field IDs, got {}",
                schema.len(),
                field_ids.len()
            )));
        }
        let mut out = Self::from_ir(schema);
        let mut seen = HashSet::with_capacity(field_ids.len());
        for (field, &id) in out.fields.iter_mut().zip(field_ids) {
            field.id = u32::try_from(id)
                .ok()
                .filter(|&id| id != 0 && seen.insert(id))
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Invalid or duplicate Goose field id {id}"))
                })?;
        }
        Ok(out)
    }

    pub fn to_ir(&self) -> Result<Schema, IoError> {
        let mut fields = Vec::with_capacity(self.fields.len());
        let mut ids = HashSet::with_capacity(self.fields.len());
        for f in &self.fields {
            if f.id == 0 || !ids.insert(f.id) {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid or duplicate Goose field id {}",
                    f.id
                )));
            }
            fields.push(f.to_ir()?);
        }
        Ok(Schema::new(fields))
    }
}

impl GooseField {
    pub fn to_ir(&self) -> Result<Field, IoError> {
        let dt = match &self.logical_type {
            GooseLogicalType::None => plain_physical_into_ir(self.physical_type)?,
            GooseLogicalType::Int {
                bit_width,
                is_signed,
            } => match (*bit_width, *is_signed) {
                (8, true) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Int8 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::Int8
                }
                (16, true) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Int16 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::Int16
                }
                (32, true) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Int32 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::Int32
                }
                (64, true) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Int64 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::Int64
                }
                (8, false) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose UInt8 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::UInt8
                }
                (16, false) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose UInt16 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::UInt16
                }
                (32, false) => {
                    if self.physical_type != PhysicalType::Int64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose UInt32 logical type requires Int64 physical storage"
                        ));
                    }
                    DataType::UInt32
                }
                (64, false) => {
                    if self.physical_type != PhysicalType::UInt64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose UInt64 logical type requires UInt64 physical storage"
                        ));
                    }
                    DataType::UInt64
                }
                (w, s) => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose LogicalInt width={w} signed={s}"
                ))),
            },
            GooseLogicalType::Float { bit_width } => match *bit_width {
                32 => {
                    if self.physical_type != PhysicalType::Float64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Float32 logical type requires Float64 physical storage"
                        ));
                    }
                    DataType::Float32
                }
                64 => {
                    if self.physical_type != PhysicalType::Float64 {
                        exn::bail!(IoError::data_corruption(
                            "Goose Float64 logical type requires Float64 physical storage"
                        ));
                    }
                    DataType::Float64
                }
                w => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Goose LogicalFloat width={w}"
                ))),
            },
            GooseLogicalType::Utf8 => {
                if self.physical_type != PhysicalType::Binary {
                    exn::bail!(IoError::data_corruption(
                        "Goose Utf8 logical type requires Binary physical storage"
                    ));
                }
                DataType::Utf8
            }
            GooseLogicalType::Date => {
                if self.physical_type != PhysicalType::Int64 {
                    exn::bail!(IoError::data_corruption(
                        "Goose Date logical type requires Int64 physical storage"
                    ));
                }
                DataType::Date32
            }
            GooseLogicalType::Timestamp { timezone } => {
                if !matches!(
                    self.physical_type,
                    PhysicalType::Int64 | PhysicalType::Int128
                ) {
                    exn::bail!(IoError::data_corruption(
                        "Goose Timestamp logical type requires Int64 or Int128 physical storage"
                    ));
                }
                if let Some(tz) = timezone {
                    exn::bail!(IoError::data_corruption(format!(
                        "Unsupported Goose Timestamp timezone '{tz}'"
                    )));
                }
                DataType::TimestampMicros
            }
            GooseLogicalType::Decimal { precision, scale } => {
                let dt = goose_ir::decimal::decimal_type(i32::from(*precision), i32::from(*scale))
                    .map_err(|e| {
                        exn::Exn::new(IoError::data_corruption(format!(
                            "Invalid Goose Decimal({precision}, {scale}): {e}"
                        )))
                    })?;
                // A field declares the canonical type for its precision, or `Int128`; only
                // its chunks narrow wider decimals to `Int64`.
                if self.physical_type != physical_type_for_ir(&dt)
                    && self.physical_type != PhysicalType::Int128
                {
                    exn::bail!(IoError::data_corruption(format!(
                        "Incompatible physical type {:?} for Goose Decimal({precision}, {scale})",
                        self.physical_type
                    )));
                }
                dt
            }
            GooseLogicalType::Variant => {
                if self.physical_type != PhysicalType::Binary {
                    exn::bail!(IoError::data_corruption(
                        "Goose Variant logical type requires Binary physical storage"
                    ));
                }
                DataType::Variant
            }
            // Unknown extension types transparently fall back to their underlying storage type.
            GooseLogicalType::Extension { .. } => plain_physical_into_ir(self.physical_type)?,
            GooseLogicalType::List => exn::bail!(IoError::data_corruption(
                "Unsupported Goose nested type List"
            )),
            GooseLogicalType::Struct => exn::bail!(IoError::data_corruption(
                "Unsupported Goose nested type Struct"
            )),
            GooseLogicalType::Map => exn::bail!(IoError::data_corruption(
                "Unsupported Goose nested type Map"
            )),
        };
        Ok(Field::new(self.name.clone(), dt, self.nullable))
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
pub(crate) fn encode_scalar_bound(val: &ScalarValue, is_upper: bool) -> Result<Vec<u8>, IoError> {
    let mut out = Vec::new();
    match val {
        ScalarValue::Boolean(v) => {
            out.push(SCALAR_BOOL);
            out.push(u8::from(*v));
        }
        ScalarValue::Int8(v) => {
            out.push(SCALAR_I8);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int16(v) => {
            out.push(SCALAR_I16);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int32(v) => {
            out.push(SCALAR_I32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int64(v) => {
            out.push(SCALAR_I64);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::UInt8(v) => {
            out.push(SCALAR_U8);
            out.push(*v);
        }
        ScalarValue::UInt16(v) => {
            out.push(SCALAR_U16);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::UInt32(v) => {
            out.push(SCALAR_U32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::UInt64(v) => {
            out.push(SCALAR_U64);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Float32(v) => {
            out.push(SCALAR_F32);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        ScalarValue::Float64(v) => {
            out.push(SCALAR_F64);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        ScalarValue::Utf8(s) => {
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
        ScalarValue::Binary(b) => {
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
        ScalarValue::Date32(v) => {
            out.push(SCALAR_DATE32);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::TimestampMicros(v) => {
            if let Ok(nanos) = micros_to_nanos(*v) {
                out.push(SCALAR_TIMESTAMP_NANOS);
                out.extend_from_slice(&nanos.to_le_bytes());
            } else {
                let nanos = micros_to_nanos_i128(*v);
                out.push(SCALAR_TIMESTAMP_NANOS_I128);
                out.extend_from_slice(&nanos.to_le_bytes());
            }
        }
        ScalarValue::Decimal128(v, p, s) => {
            out.reserve(19);
            out.push(SCALAR_DECIMAL128);
            out.extend_from_slice(&v.to_le_bytes());
            out.push(*p);
            out.push(*s as u8);
        }
        ScalarValue::Null(_) | ScalarValue::Variant(_) => {
            // Null and Variant do not carry ordered min/max bounds.
        }
        _ => {}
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
) -> Result<Option<ScalarValue>, IoError> {
    let Some((&tag, rest)) = bytes.split_first() else {
        return Ok(None);
    };
    let expect_len = |n: usize| -> Result<&[u8], IoError> {
        if rest.len() != n {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose scalar statistic length"
            ));
        }
        Ok(rest)
    };
    Ok(match tag {
        SCALAR_BOOL => {
            let b = expect_len(1)?;
            Some(ScalarValue::Boolean(b[0] != 0))
        }
        SCALAR_I8 => {
            let b = expect_len(1)?;
            Some(ScalarValue::Int8(b[0] as i8))
        }
        SCALAR_I16 => {
            let b = expect_len(2)?;
            Some(ScalarValue::Int16(i16::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_I32 => {
            let b = expect_len(4)?;
            Some(ScalarValue::Int32(i32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_I64 => {
            let b = expect_len(8)?;
            Some(ScalarValue::Int64(i64::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U8 => {
            let b = expect_len(1)?;
            Some(ScalarValue::UInt8(b[0]))
        }
        SCALAR_U16 => {
            let b = expect_len(2)?;
            Some(ScalarValue::UInt16(u16::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U32 => {
            let b = expect_len(4)?;
            Some(ScalarValue::UInt32(u32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_U64 => {
            let b = expect_len(8)?;
            Some(ScalarValue::UInt64(u64::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_F32 => {
            let b = expect_len(4)?;
            Some(ScalarValue::Float32(f32::from_bits(u32::from_le_bytes(
                b.try_into().unwrap(),
            ))))
        }
        SCALAR_F64 => {
            let b = expect_len(8)?;
            Some(ScalarValue::Float64(f64::from_bits(u64::from_le_bytes(
                b.try_into().unwrap(),
            ))))
        }
        SCALAR_UTF8 => {
            let s = std::str::from_utf8(rest)
                .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            Some(ScalarValue::Utf8(s.to_owned()))
        }
        SCALAR_BINARY => Some(ScalarValue::Binary(rest.to_vec())),
        SCALAR_UTF8_TRUNC_LOWER => {
            let s = std::str::from_utf8(rest)
                .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            if is_upper {
                None
            } else {
                Some(ScalarValue::Utf8(s.to_owned()))
            }
        }
        SCALAR_BINARY_TRUNC_LOWER => {
            if is_upper {
                None
            } else {
                Some(ScalarValue::Binary(rest.to_vec()))
            }
        }
        SCALAR_UTF8_TRUNC_UPPER => {
            let _ = std::str::from_utf8(rest)
                .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose scalar stat"))?;
            None
        }
        SCALAR_BINARY_TRUNC_UPPER => None,
        SCALAR_DATE32 => {
            let b = expect_len(4)?;
            Some(ScalarValue::Date32(i32::from_le_bytes(
                b.try_into().unwrap(),
            )))
        }
        SCALAR_TIMESTAMP_NANOS => {
            let b = expect_len(8)?;
            let nanos = i64::from_le_bytes(b.try_into().unwrap());
            Some(ScalarValue::TimestampMicros(nanos_to_micros(nanos)))
        }
        SCALAR_TIMESTAMP_NANOS_I128 => {
            let b = expect_len(16)?;
            let nanos = i128::from_le_bytes(b.try_into().unwrap());
            Some(ScalarValue::TimestampMicros(nanos_i128_to_micros(nanos)?))
        }
        SCALAR_DECIMAL128 => {
            let b = expect_len(18)?;
            let v = i128::from_le_bytes(b[0..16].try_into().unwrap());
            let p = b[16];
            let s = b[17] as i8;
            let _ = goose_ir::decimal::decimal_type(i32::from(p), i32::from(s)).map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Goose decimal scalar stat: {e}"
                )))
            })?;
            Some(ScalarValue::Decimal128(v, p, s))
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

    pub fn from_registers(regs: &[u8]) -> Option<Self> {
        if regs.len() == HLL_REGISTERS {
            Some(Self {
                regs: regs.to_vec(),
            })
        } else {
            None
        }
    }

    #[inline]
    pub fn add_u64(&mut self, value: u64) {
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

    pub fn merge_slice(&mut self, other: &[u8]) {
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
