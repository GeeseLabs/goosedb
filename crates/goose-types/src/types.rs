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

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::num::NonZeroU32;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering as AtomicOrdering;

use goose_common::IrError;

/// Logical data types supported by the Goose IR and execution engine.
#[non_exhaustive]
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum DataType {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal(u8, i8),
    Utf8,
    /// Days since Unix epoch (1970-01-01).
    Date32,
    /// Microseconds since Unix epoch (1970-01-01T00:00:00Z).
    TimestampMicros,
    /// Self-contained binary semi-structured value (trailer-rooted layout).
    Variant,
    Null,
    Int8,
    Int16,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Binary,
}

impl DataType {
    /// Largest `Decimal` precision whose coefficients may be stored and streamed as `Int64`.
    pub const MAX_NARROW_DECIMAL_PRECISION: u8 = 18;

    /// `(precision, scale)` of a decimal whose coefficients fit `Int64`.
    pub const fn narrow_decimal_spec(&self) -> Option<(u8, i8)> {
        match self {
            Self::Decimal(p @ 1..=Self::MAX_NARROW_DECIMAL_PRECISION, s) => Some((*p, *s)),
            _ => None,
        }
    }

    pub const fn is_narrow_decimal(&self) -> bool {
        self.narrow_decimal_spec().is_some()
    }

    /// Whether a column declared as this type may carry `physical` `Int64` coefficients.
    pub fn allows_narrow_i64_physical(&self, physical: &DataType) -> bool {
        *physical == Self::Int64 && self.is_narrow_decimal()
    }

    /// Cold planning estimate for one decoded value.
    pub fn nominal_byte_width(&self) -> usize {
        match self {
            Self::Boolean | Self::Null | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 | Self::TimestampMicros => 8,
            Self::Decimal(..) => 16,
            Self::Utf8 | Self::Binary => 24,
            Self::Variant => 32,
        }
    }

    pub fn is_variable_width(&self) -> bool {
        matches!(self, Self::Utf8 | Self::Binary | Self::Variant)
    }

    pub fn is_signed_integer(&self) -> bool {
        matches!(self, Self::Int8 | Self::Int16 | Self::Int32 | Self::Int64)
    }

    pub fn is_unsigned_integer(&self) -> bool {
        matches!(
            self,
            Self::UInt8 | Self::UInt16 | Self::UInt32 | Self::UInt64
        )
    }

    pub fn is_integer(&self) -> bool {
        self.is_signed_integer() || self.is_unsigned_integer()
    }

    pub fn integer_bits(&self) -> Option<u32> {
        Some(match self {
            Self::Int8 | Self::UInt8 => 8,
            Self::Int16 | Self::UInt16 => 16,
            Self::Int32 | Self::UInt32 => 32,
            Self::Int64 | Self::UInt64 => 64,
            _ => return None,
        })
    }

    /// Every value of this type is exactly representable in the destination.
    pub fn widens_to(&self, dest: &Self) -> bool {
        if self == dest {
            return true;
        }
        match (self, dest) {
            (Self::Float32, Self::Float64) => true,
            (src, Self::Decimal(q, t)) => crate::decimal::parts(src).is_some_and(|(p, s)| {
                *t >= s && i16::from(*q) - i16::from(*t) >= i16::from(p) - i16::from(s)
            }),
            _ => match (self.integer_bits(), dest.integer_bits()) {
                (Some(a), Some(b)) if self.is_signed_integer() == dest.is_signed_integer() => {
                    a <= b
                }
                (Some(a), Some(b)) => self.is_unsigned_integer() && a < b,
                _ => false,
            },
        }
    }

    fn integer_super_type(lhs: &Self, rhs: &Self) -> Option<Self> {
        let l = lhs.integer_bits()?;
        let r = rhs.integer_bits()?;
        let signed = lhs.is_signed_integer() || rhs.is_signed_integer();
        let bits = if lhs.is_signed_integer() != rhs.is_signed_integer() {
            let (s, u) = if lhs.is_signed_integer() {
                (l, r)
            } else {
                (r, l)
            };
            if u >= s { u * 2 } else { s }
        } else {
            l.max(r)
        };
        Some(match (signed, bits) {
            (true, 8) => Self::Int8,
            (true, 16) => Self::Int16,
            (true, 32) => Self::Int32,
            (true, 64) => Self::Int64,
            (true, 128) => Self::Decimal(20, 0),
            (false, 8) => Self::UInt8,
            (false, 16) => Self::UInt16,
            (false, 32) => Self::UInt32,
            (false, 64) => Self::UInt64,
            _ => unreachable!("invalid integer width"),
        })
    }

    pub fn is_float(&self) -> bool {
        matches!(self, DataType::Float32 | DataType::Float64)
    }

    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float() || matches!(self, Self::Decimal(..))
    }

    pub fn is_decimal_float_pair(&self, other: &Self) -> bool {
        (matches!(self, Self::Decimal(..)) && other.is_float())
            || (self.is_float() && matches!(other, Self::Decimal(..)))
    }

    /// A DOUBLE key may only be used as a candidate for this comparison. Adjacent
    /// 64-bit integers can round to the same float, so equality needs the original keys.
    pub fn is_wide_integer_float_pair(&self, other: &Self) -> bool {
        (matches!(self, Self::Int64 | Self::UInt64) && other.is_float())
            || (self.is_float() && matches!(other, Self::Int64 | Self::UInt64))
    }

    /// Computes the canonical common super-type for two data types across binary operations,
    /// comparisons, CASE branches, COALESCE, IN lists, and set operations.
    pub fn super_type(lhs: &DataType, rhs: &DataType) -> Option<DataType> {
        if lhs == rhs {
            return Some(lhs.clone());
        }
        match (lhs, rhs) {
            (DataType::Decimal(..), other) | (other, DataType::Decimal(..))
                if other.is_numeric() =>
            {
                if other.is_float() {
                    return Some(DataType::Float64);
                }
                let (p, s) = crate::decimal::parts(lhs)?;
                let (q, t) = crate::decimal::parts(rhs)?;
                Some(DataType::Decimal(
                    ((p - s as u8).max(q - t as u8) + s.max(t) as u8).min(38),
                    s.max(t),
                ))
            }
            (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
            (a, b) if a.is_integer() && b.is_integer() => Self::integer_super_type(a, b),
            (a, b)
                if (a.is_float() && (b.is_float() || b.is_integer()))
                    || (a.is_integer() && b.is_float()) =>
            {
                Some(Self::Float64)
            }
            (DataType::Date32, DataType::TimestampMicros)
            | (DataType::TimestampMicros, DataType::Date32) => Some(DataType::TimestampMicros),
            (DataType::Date32, DataType::Utf8) | (DataType::Utf8, DataType::Date32) => {
                Some(DataType::Date32)
            }
            (DataType::Variant, _) | (_, DataType::Variant) => Some(DataType::Variant),
            _ => None,
        }
    }
}

/// A SQL type name split into its keywords, parenthesized parameters and trailing qualifier.
struct SqlTypeName {
    /// Uppercase keywords separated by single spaces.
    name: String,
    precision: Option<u64>,
    scale: Option<i64>,
    unsigned: bool,
    has_zone: bool,
}

impl SqlTypeName {
    fn split(raw: &str) -> Option<Self> {
        let upper = raw.to_ascii_uppercase();
        let (head, parameters, tail) = match upper.split_once('(') {
            None => (upper.as_str(), None, ""),
            Some((head, rest)) => {
                let (parameters, tail) = rest.split_once(')')?;
                (head, Some(parameters), tail)
            }
        };
        let mut name: Vec<&str> = head.split_whitespace().collect();
        // A qualifier follows the parameters, or the name when there are none.
        let qualifier = if parameters.is_some() {
            tail.split_whitespace().collect()
        } else if name.last() == Some(&"UNSIGNED") {
            name.split_off(name.len() - 1)
        } else if name.ends_with(&["TIME", "ZONE"]) {
            name.split_off(name.len().saturating_sub(3))
        } else {
            Vec::new()
        };
        let (unsigned, has_zone) = match qualifier.as_slice() {
            [] => (false, false),
            ["UNSIGNED"] => (true, false),
            ["WITH" | "WITHOUT", "TIME", "ZONE"] => (false, true),
            _ => return None,
        };
        let digits = |text: &str| {
            let valid = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
            valid.then(|| text.parse().ok()).flatten()
        };
        let (precision, scale) = match parameters.map(|list| list.split_once(',')) {
            None => (None, None),
            Some(None) => (Some(digits(parameters?.trim())?), None),
            Some(Some((precision, scale))) => {
                let scale = scale.trim();
                let magnitude = i64::try_from(digits(scale.strip_prefix('-').unwrap_or(scale))?);
                let magnitude = magnitude.ok()?;
                (
                    Some(digits(precision.trim())?),
                    Some(if scale.starts_with('-') {
                        -magnitude
                    } else {
                        magnitude
                    }),
                )
            }
        };
        Some(Self {
            name: name.join(" "),
            precision,
            scale,
            unsigned,
            has_zone,
        })
    }
}

impl DataType {
    /// Parses a SQL type name such as `INT UNSIGNED`, `DECIMAL(10, 2)` or
    /// `TIMESTAMP(6) WITH TIME ZONE`, ignoring case and extra whitespace.
    pub fn parse_sql_type(raw: &str) -> Result<Self, IrError> {
        let unsupported = || IrError::invalid_sql(format!("Unsupported SQL type: {}", raw.trim()));
        let SqlTypeName {
            name,
            precision,
            scale,
            unsigned,
            has_zone,
        } = SqlTypeName::split(raw).ok_or_else(unsupported)?;
        let name = name.as_str();

        // Only the standard SQL integer keywords accept a display width or `UNSIGNED`, matching
        // the SQL parser grammar; fixed-width aliases (`INT1`/`INT2`/`INT4`/`INT8`...) are bare.
        let integer = match name {
            "TINYINT" => Some((Self::Int8, Self::UInt8)),
            "SMALLINT" => Some((Self::Int16, Self::UInt16)),
            "INT" | "INTEGER" => Some((Self::Int32, Self::UInt32)),
            "BIGINT" => Some((Self::Int64, Self::UInt64)),
            _ => None,
        };
        let is_decimal = matches!(name, "DEC" | "DECIMAL" | "NUMERIC");
        // An integer display width and a text or binary length are accepted and carry no meaning.
        let takes_precision = is_decimal
            || integer.is_some()
            || matches!(
                name,
                "FLOAT"
                    | "VARCHAR"
                    | "CHAR"
                    | "CHARACTER"
                    | "CHARACTER VARYING"
                    | "BINARY"
                    | "VARBINARY"
                    | "TIMESTAMP"
                    | "TIMESTAMPTZ"
            );
        if (precision.is_some() && !takes_precision)
            || (scale.is_some() && !is_decimal)
            || (unsigned && integer.is_none())
            || (has_zone && name != "TIMESTAMP")
        {
            return Err(unsupported());
        }
        if let Some((signed, unsigned_type)) = integer {
            return Ok(if unsigned { unsigned_type } else { signed });
        }
        Ok(match name {
            "INT1" => Self::Int8,
            "INT2" | "INT16" => Self::Int16,
            "INT4" | "INT32" => Self::Int32,
            "INT8" | "INT64" => Self::Int64,
            "UTINYINT" | "UINT8" => Self::UInt8,
            "USMALLINT" | "UINT16" => Self::UInt16,
            "UINT" | "UINTEGER" | "UINT32" => Self::UInt32,
            "UBIGINT" | "UINT64" => Self::UInt64,
            "BOOL" | "BOOLEAN" => Self::Boolean,
            "FLOAT" => match precision {
                Some(1..=24) => Self::Float32,
                None | Some(25..=53) => Self::Float64,
                Some(p) => {
                    return Err(IrError::invalid_sql(format!(
                        "FLOAT precision must be between 1 and 53 bits, got {p}"
                    )));
                }
            },
            "REAL" | "FLOAT4" | "FLOAT32" => Self::Float32,
            "DOUBLE" | "DOUBLE PRECISION" | "FLOAT8" | "FLOAT64" => Self::Float64,
            _ if is_decimal => crate::decimal::decimal_type(
                i32::try_from(precision.unwrap_or(38))
                    .map_err(|_| IrError::invalid_sql("Invalid decimal precision"))?,
                i32::try_from(scale.unwrap_or(0))
                    .map_err(|_| IrError::invalid_sql("Invalid decimal scale"))?,
            )?,
            "VARCHAR" | "CHAR" | "CHARACTER" | "CHARACTER VARYING" | "TEXT" | "STRING" => {
                Self::Utf8
            }
            "BINARY" | "VARBINARY" | "BYTEA" | "BLOB" => Self::Binary,
            "DATE" => Self::Date32,
            "TIMESTAMP" | "TIMESTAMPTZ" => match precision {
                None | Some(6) => Self::TimestampMicros,
                Some(p) => {
                    return Err(IrError::invalid_sql(format!(
                        "{name} supports only microsecond precision (6), got {p}"
                    )));
                }
            },
            "VARIANT" | "JSON" | "JSONB" => Self::Variant,
            _ => return Err(unsupported()),
        })
    }

    /// Parses exactly the text that `Display` writes, such as `Int64` or `Decimal(10,2)`.
    pub fn parse_canonical(raw: &str) -> Result<Self, IrError> {
        let invalid = || IrError::invalid_sql(format!("Invalid data type name '{raw}'"));
        Ok(match raw {
            "Boolean" => Self::Boolean,
            "Int8" => Self::Int8,
            "Int16" => Self::Int16,
            "Int32" => Self::Int32,
            "Int64" => Self::Int64,
            "UInt8" => Self::UInt8,
            "UInt16" => Self::UInt16,
            "UInt32" => Self::UInt32,
            "UInt64" => Self::UInt64,
            "Float32" => Self::Float32,
            "Float64" => Self::Float64,
            "Utf8" => Self::Utf8,
            "Binary" => Self::Binary,
            "Date32" => Self::Date32,
            "TimestampMicros" => Self::TimestampMicros,
            "Variant" => Self::Variant,
            "Null" => Self::Null,
            _ => {
                let (precision, scale) = raw
                    .strip_prefix("Decimal(")
                    .and_then(|rest| rest.strip_suffix(')'))
                    .and_then(|parameters| parameters.split_once(','))
                    .ok_or_else(invalid)?;
                let precision = precision.parse().map_err(|_| invalid())?;
                let scale = scale.parse().map_err(|_| invalid())?;
                let data_type = crate::decimal::decimal_type(precision, scale)?;
                // Integer parsing also accepts signs and leading zeros.
                if data_type.to_string() != raw {
                    return Err(invalid());
                }
                data_type
            }
        })
    }
}

/// Non-zero logical column identifier proving at the type level that a column is
/// bound to a query plan (`NonZeroU32`, so `Option<BoundColumnId>` stays 4 bytes).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[repr(transparent)]
pub struct BoundColumnId(pub NonZeroU32);

impl BoundColumnId {
    #[inline]
    pub const fn new(raw: u32) -> Option<Self> {
        match NonZeroU32::new(raw) {
            Some(nz) => Some(Self(nz)),
            None => None,
        }
    }

    #[inline]
    pub const fn from_non_zero(raw: NonZeroU32) -> Self {
        Self(raw)
    }

    #[inline]
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    #[inline]
    pub const fn as_column_id(self) -> ColumnId {
        ColumnId(self.0.get())
    }
}

impl From<BoundColumnId> for ColumnId {
    #[inline]
    fn from(id: BoundColumnId) -> Self {
        id.as_column_id()
    }
}

impl PartialEq<ColumnId> for BoundColumnId {
    #[inline]
    fn eq(&self, other: &ColumnId) -> bool {
        self.0.get() == other.0
    }
}

impl PartialEq<BoundColumnId> for ColumnId {
    #[inline]
    fn eq(&self, other: &BoundColumnId) -> bool {
        self.0 == other.0.get()
    }
}

impl fmt::Display for BoundColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// Unique logical column identifier scoped within a bound query plan.
///
/// `ColumnId::UNBOUND` (`ColumnId(0)`) denotes an unbound / hand-constructed expression or field
/// that falls back to `(qualifier, name)` lookup. Bound columns minted by `SqlBinder`,
/// `DataFrame`, and optimizer rules always carry non-zero `ColumnId`s.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct ColumnId(pub u32);

impl ColumnId {
    pub const UNBOUND: Self = Self(0);

    #[inline]
    pub const fn is_bound(self) -> bool {
        self.0 != 0
    }

    #[inline]
    pub const fn bound(self) -> Option<Self> {
        if self.is_bound() { Some(self) } else { None }
    }

    /// Narrow to the non-zero [`BoundColumnId`] typestate when bound.
    #[inline]
    pub const fn to_bound(self) -> Option<BoundColumnId> {
        BoundColumnId::new(self.0)
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

static NEXT_COLUMN_ID: AtomicU32 = AtomicU32::new(1);

/// Allocates a globally unique [`BoundColumnId`].
#[inline]
pub fn next_bound_column_id() -> BoundColumnId {
    loop {
        let id = NEXT_COLUMN_ID.fetch_add(1, AtomicOrdering::Relaxed);
        if let Some(bound) = BoundColumnId::new(id) {
            return bound;
        }
    }
}

/// Allocates a globally unique non-zero [`ColumnId`].
#[inline]
pub fn next_column_id() -> ColumnId {
    next_bound_column_id().as_column_id()
}

/// A column field inside a `Schema`.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Field {
    pub id: ColumnId,
    pub qualifier: Option<String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl PartialEq for Field {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.name == other.name
            && self.data_type == other.data_type
            && self.nullable == other.nullable
    }
}

impl Eq for Field {}

impl Hash for Field {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.name.hash(state);
        self.data_type.hash(state);
        self.nullable.hash(state);
    }
}

impl Field {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name: name.into(),
            data_type,
            nullable,
        }
    }

    /// Creates a nullable column field with no bound `ColumnId` or table qualifier.
    pub fn nullable(name: impl Into<String>, data_type: DataType) -> Self {
        Self::new(name, data_type, true)
    }

    /// Creates a non-nullable column field with no bound `ColumnId` or table qualifier.
    pub fn non_null(name: impl Into<String>, data_type: DataType) -> Self {
        Self::new(name, data_type, false)
    }

    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    #[inline]
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    pub const fn with_id(mut self, id: ColumnId) -> Self {
        self.id = id;
        self
    }

    #[inline]
    pub const fn column_id(&self) -> ColumnId {
        self.id
    }

    pub fn with_qualifier(mut self, qualifier: impl Into<String>) -> Self {
        self.qualifier = Some(qualifier.into());
        self
    }

    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }
}

/// Minimum field count at which [`Schema`] builds an `O(1)` lookup index.
/// Smaller schemas stay allocation-free in L1 cache.
const SCHEMA_INDEX_THRESHOLD: usize = 16;

/// Evaluation uses the first matching slot. A property proof also needs
/// to know whether the reference identifies exactly one output.
#[derive(Clone, Copy, Debug)]
pub struct ColumnMatch {
    pub first: usize,
    pub unique: bool,
}

/// Bound IDs for repeated lookups on a single schema.
#[derive(Clone, Debug, Default)]
pub struct ColumnIdIndex {
    slots: HashMap<BoundColumnId, ColumnMatch>,
    bound: usize,
}

impl ColumnIdIndex {
    fn insert(&mut self, id: ColumnId, first: usize) {
        if let Some(bound) = id.to_bound() {
            self.bound += 1;
            self.slots
                .entry(bound)
                .and_modify(|slot| slot.unique = false)
                .or_insert(ColumnMatch {
                    first,
                    unique: true,
                });
        }
    }

    pub fn get(&self, id: ColumnId) -> Option<ColumnMatch> {
        self.get_bound(id.to_bound()?)
    }

    pub fn get_bound(&self, id: BoundColumnId) -> Option<ColumnMatch> {
        self.slots.get(&id).copied()
    }

    /// Includes duplicate occurrences of a bound ID.
    pub fn bound_count(&self) -> usize {
        self.bound
    }

    fn has_duplicates(&self) -> bool {
        self.bound != self.slots.len()
    }
}

#[derive(Debug)]
struct SchemaIndex {
    by_name: HashMap<Box<str>, usize>,
    by_id: ColumnIdIndex,
    by_qualified: HashMap<Box<str>, HashMap<Box<str>, usize>>,
}

impl SchemaIndex {
    fn build(fields: &[Field]) -> Self {
        let mut by_name = HashMap::with_capacity(fields.len());
        let mut by_id = ColumnIdIndex {
            slots: HashMap::with_capacity(fields.len()),
            bound: 0,
        };
        let mut by_qualified: HashMap<Box<str>, HashMap<Box<str>, usize>> = HashMap::new();
        for (i, field) in fields.iter().enumerate() {
            by_name.entry(field.name.as_str().into()).or_insert(i);
            by_id.insert(field.id, i);
            if let Some(q) = &field.qualifier {
                by_qualified
                    .entry(q.as_str().into())
                    .or_default()
                    .entry(field.name.as_str().into())
                    .or_insert(i);
            }
        }
        Self {
            by_name,
            by_id,
            by_qualified,
        }
    }

    fn index_of(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied()
    }

    fn index_of_bound_id(&self, id: BoundColumnId) -> Option<usize> {
        self.by_id.get_bound(id).map(|slot| slot.first)
    }

    fn index_of_qualified(&self, qualifier: &str, name: &str) -> Option<usize> {
        self.by_qualified.get(qualifier)?.get(name).copied()
    }
}

/// Ordered field storage with a built-in `O(1)` lookup index (for wide schemas `>= 16` columns)
/// that is automatically invalidated on any mutable borrow (`DerefMut`), making stale index state
/// unrepresentable without interior mutability.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IndexedFields {
    inner: Vec<Field>,
    #[rkyv(with = rkyv::with::Skip)]
    index: Option<Arc<SchemaIndex>>,
}

impl IndexedFields {
    pub fn new(fields: Vec<Field>) -> Self {
        let index =
            (fields.len() >= SCHEMA_INDEX_THRESHOLD).then(|| Arc::new(SchemaIndex::build(&fields)));
        Self {
            inner: fields,
            index,
        }
    }

    pub fn into_vec(self) -> Vec<Field> {
        self.inner
    }

    /// Rebuilds the `O(1)` lookup index after bulk in-place mutations on a wide schema.
    pub fn rebuild_index(&mut self) {
        self.index = (self.inner.len() >= SCHEMA_INDEX_THRESHOLD)
            .then(|| Arc::new(SchemaIndex::build(&self.inner)));
    }

    #[inline]
    fn get_index(&self) -> Option<&SchemaIndex> {
        self.index.as_deref()
    }
}

impl fmt::Debug for IndexedFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl Clone for IndexedFields {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            index: self.index.clone(),
        }
    }
}

impl PartialEq for IndexedFields {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl Eq for IndexedFields {}

impl PartialEq<Vec<Field>> for IndexedFields {
    fn eq(&self, other: &Vec<Field>) -> bool {
        self.inner == *other
    }
}

impl PartialEq<[Field]> for IndexedFields {
    fn eq(&self, other: &[Field]) -> bool {
        self.inner.as_slice() == other
    }
}

impl PartialEq<IndexedFields> for [Field] {
    fn eq(&self, other: &IndexedFields) -> bool {
        self == other.inner.as_slice()
    }
}

impl PartialEq<IndexedFields> for &[Field] {
    fn eq(&self, other: &IndexedFields) -> bool {
        *self == other.inner.as_slice()
    }
}

impl PartialEq<IndexedFields> for Vec<Field> {
    fn eq(&self, other: &IndexedFields) -> bool {
        *self == other.inner
    }
}

impl Hash for IndexedFields {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl Deref for IndexedFields {
    type Target = Vec<Field>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for IndexedFields {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        let _ = self.index.take();
        &mut self.inner
    }
}

impl AsRef<[Field]> for IndexedFields {
    #[inline]
    fn as_ref(&self) -> &[Field] {
        &self.inner
    }
}

impl From<Vec<Field>> for IndexedFields {
    fn from(inner: Vec<Field>) -> Self {
        Self::new(inner)
    }
}

impl From<IndexedFields> for Vec<Field> {
    fn from(fields: IndexedFields) -> Self {
        fields.inner
    }
}

impl FromIterator<Field> for IndexedFields {
    fn from_iter<T: IntoIterator<Item = Field>>(iter: T) -> Self {
        Self::new(iter.into_iter().collect())
    }
}

impl IntoIterator for IndexedFields {
    type Item = Field;
    type IntoIter = std::vec::IntoIter<Field>;

    fn into_iter(self) -> Self::IntoIter {
        self.inner.into_iter()
    }
}

impl<'a> IntoIterator for &'a IndexedFields {
    type Item = &'a Field;
    type IntoIter = std::slice::Iter<'a, Field>;

    fn into_iter(self) -> Self::IntoIter {
        self.inner.iter()
    }
}

impl<'a> IntoIterator for &'a mut IndexedFields {
    type Item = &'a mut Field;
    type IntoIter = std::slice::IterMut<'a, Field>;

    fn into_iter(self) -> Self::IntoIter {
        let _ = self.index.take();
        self.inner.iter_mut()
    }
}

/// Ordered collection of column fields describing a relation's rows.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Schema {
    pub fields: IndexedFields,
}

impl Schema {
    pub fn nominal_row_bytes(&self) -> usize {
        self.fields
            .iter()
            .map(|f| f.data_type.nominal_byte_width())
            .sum::<usize>()
            .max(1)
    }

    /// Physical positions of the requested columns in schema order.
    pub fn required_indices(&self, required: &HashSet<ColumnId>) -> Vec<usize> {
        if let Some(index) = self.fields.get_index()
            && required.len() * 4 < self.fields.len()
            // A sparse lookup of first matches covers all positions only
            // when no bound ID occurs more than once.
            && !index.by_id.has_duplicates()
        {
            let mut positions: Vec<usize> = required
                .iter()
                .filter_map(|&id| id.to_bound().and_then(|b| index.index_of_bound_id(b)))
                .collect();
            positions.sort_unstable();
            positions.dedup();
            return positions;
        }
        self.fields
            .iter()
            .enumerate()
            .filter_map(|(index, field)| {
                let id = field.column_id();
                (id.is_bound() && required.contains(&id)).then_some(index)
            })
            .collect()
    }

    pub fn projected_nominal_row_bytes(&self, projection: Option<&[usize]>) -> usize {
        projection.map_or_else(
            || self.nominal_row_bytes(),
            |indices| {
                indices
                    .iter()
                    .filter_map(|&i| self.fields.get(i))
                    .map(|f| f.data_type.nominal_byte_width())
                    .sum::<usize>()
                    .max(1)
            },
        )
    }

    pub fn has_variable_width_fields(&self) -> bool {
        self.fields.iter().any(|f| f.data_type.is_variable_width())
    }

    pub fn empty() -> Self {
        Self {
            fields: IndexedFields::default(),
        }
    }

    pub fn new(fields: Vec<Field>) -> Self {
        Self {
            fields: IndexedFields::new(fields),
        }
    }

    /// Creates a schema from any iterator of [`Field`] definitions.
    pub fn from_fields(fields: impl IntoIterator<Item = Field>) -> Self {
        Self {
            fields: IndexedFields::new(fields.into_iter().collect()),
        }
    }

    /// Appends one [`Field`] to this schema and returns the updated schema.
    pub fn with_field(mut self, field: Field) -> Self {
        self.fields.push(field);
        self
    }

    pub fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    pub fn field(&self, index: usize) -> &Field {
        &self.fields[index]
    }

    /// Returns true when both schemas have identical field names, data types, and nullability
    /// (ignoring logical `ColumnId` and `qualifier` display metadata).
    pub fn same_layout(&self, other: &Schema) -> bool {
        self.fields.len() == other.fields.len()
            && self.fields.iter().zip(&other.fields).all(|(a, b)| {
                a.name == b.name && a.data_type == b.data_type && a.nullable == b.nullable
            })
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        if let Some(index) = self.fields.get_index() {
            return index.index_of(name);
        }
        self.fields.iter().position(|f| f.name == name)
    }

    pub fn index_of_bound_id(&self, id: BoundColumnId) -> Option<usize> {
        if let Some(index) = self.fields.get_index() {
            return index.index_of_bound_id(id);
        }
        let raw = id.as_column_id();
        self.fields.iter().position(|f| f.id == raw)
    }

    pub fn index_of_id(&self, id: ColumnId) -> Option<usize> {
        self.index_of_bound_id(id.to_bound()?)
    }

    /// Reuse the schema's ID index for a batch of lookups. Narrow or
    /// mutated schemas can build a temporary index without cloning fields.
    pub fn column_id_index(&self) -> Cow<'_, ColumnIdIndex> {
        if let Some(index) = self.fields.get_index() {
            return Cow::Borrowed(&index.by_id);
        }
        let mut ids = ColumnIdIndex::default();
        for (i, field) in self.fields.iter().enumerate() {
            ids.insert(field.id, i);
        }
        Cow::Owned(ids)
    }

    /// Return the first matching position for a proven-bound ID and whether it is unambiguous.
    pub fn match_bound_id(&self, id: BoundColumnId) -> Option<ColumnMatch> {
        if let Some(index) = self.fields.get_index() {
            return index.by_id.get_bound(id);
        }
        let first = self.index_of_bound_id(id)?;
        let raw = id.as_column_id();
        let unique = self.fields[first + 1..].iter().all(|f| f.id != raw);
        Some(ColumnMatch { first, unique })
    }

    /// Return the first matching position and whether it is unambiguous.
    pub fn match_id(&self, id: ColumnId) -> Option<ColumnMatch> {
        self.match_bound_id(id.to_bound()?)
    }

    /// Return the unique slot matching a proven-bound ID.
    pub fn unique_index_of_bound_id(&self, id: BoundColumnId) -> Option<usize> {
        let slot = self.match_bound_id(id)?;
        slot.unique.then_some(slot.first)
    }

    /// A physical property can follow a bound ID only when it identifies one slot.
    /// Evaluation can still use the first match via [`Self::index_of_id`].
    pub fn unique_index_of_id(&self, id: ColumnId) -> Option<usize> {
        self.unique_index_of_bound_id(id.to_bound()?)
    }

    /// Resolves a bound reference by [`ColumnId`]. Fields supplied by Arrow and other
    /// physical sources can have no planner ID. Resolve those fields, and unbound
    /// references, by qualifier and name.
    pub fn resolve_column(
        &self,
        id: ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<usize> {
        if id.is_bound() {
            if let Some(idx) = self.index_of_id(id) {
                return Some(idx);
            }
            return self
                .index_of_column(qualifier, name)
                .filter(|&idx| !self.fields[idx].id.is_bound());
        }
        self.index_of_column(qualifier, name)
    }

    /// Position of the first column named `name` whose qualifier is exactly `qualifier`, or of the
    /// first column named `name` when no qualifier is given. A dot in a column name is an
    /// ordinary character: `"a.b"` is never the column `b` of `a`.
    pub fn index_of_column(&self, qualifier: Option<&str>, name: &str) -> Option<usize> {
        if let Some(q) = qualifier {
            if let Some(index) = self.fields.get_index() {
                return index.index_of_qualified(q, name);
            }
            return self
                .fields
                .iter()
                .position(|f| f.qualifier.as_deref() == Some(q) && f.name == name);
        }
        self.index_of(name)
    }

    /// Returns a copy of this schema where every field is stamped with a globally unique
    /// [`ColumnId`].
    pub fn with_global_ids(&self) -> Self {
        Self::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_id(next_column_id()))
                .collect(),
        )
    }

    pub fn field_by_name(&self, name: &str) -> Option<&Field> {
        self.index_of(name).map(|i| &self.fields[i])
    }

    pub fn project(&self, indices: &[usize]) -> Result<Schema, IrError> {
        let mut projected = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = self.fields.get(idx).ok_or_else(|| {
                IrError::invalid_plan(format!(
                    "Column index {idx} out of bounds for schema of len {}",
                    self.fields.len()
                ))
            })?;
            projected.push(field.clone());
        }
        Ok(Schema::new(projected))
    }

    pub fn merge(&self, other: &Schema) -> Schema {
        let mut fields = Vec::with_capacity(self.fields.len() + other.fields.len());
        fields.extend(self.fields.iter().cloned());
        fields.extend(other.fields.iter().cloned());
        Schema::new(fields)
    }

    pub fn with_qualifier(&self, qualifier: impl Into<String>) -> Schema {
        let q = qualifier.into();
        Schema::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_qualifier(q.clone()))
                .collect(),
        )
    }
}

/// Normalize float bits for consistent `Eq`, `Hash`, and `Ord`:
/// `-0.0` is canonicalized to `+0.0`, and any `NaN` to `f32::NAN` / `f64::NAN`.
#[inline]
pub fn canonical_f32_bits(v: f32) -> u32 {
    if v.is_nan() {
        f32::NAN.to_bits()
    } else if v == 0.0 {
        0
    } else {
        v.to_bits()
    }
}

#[inline]
pub fn canonical_f64_bits(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0
    } else {
        v.to_bits()
    }
}

/// Canonicalizes any IEEE-754 `f32` `NaN` sign bit or payload (e.g. `-NaN`) to the single
/// canonical quiet `NaN` (`f32::NAN`), while preserving `-0.0` vs `+0.0` and all finite or
/// infinite values bit-for-bit.
///
/// IEEE-754 leaves the sign bit and payload of `NaN` results unspecified across scalar vs SIMD
/// codegen and commutative operand orderings (e.g. `(-NaN) * NaN` under `-O3`, or `inf / inf`
/// producing `-NaN` on x86_64). Shared by `goose-ir`, `goose-function`, and `goose-exec` `lane_ir`
/// so `ConstEval`, `ConstantFolding`, and vectorized execution agree bit-for-bit.
#[inline(always)]
pub fn canonicalize_f32_nan(value: f32) -> f32 {
    if value.is_nan() { f32::NAN } else { value }
}

/// Canonicalizes any IEEE-754 `f64` `NaN` sign bit or payload (e.g. `-NaN`) to the single
/// canonical quiet `NaN` (`f64::NAN`), while preserving `-0.0` vs `+0.0` and all finite or
/// infinite values bit-for-bit.
#[inline(always)]
pub fn canonicalize_f64_nan(value: f64) -> f64 {
    if value.is_nan() { f64::NAN } else { value }
}

macro_rules! impl_ordered_float {
    ($Name:ident, $Float:ty, $canon:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
        pub struct $Name(pub $Float);

        impl $Name {
            #[inline]
            pub fn into_inner(self) -> $Float {
                self.0
            }
        }

        impl PartialEq for $Name {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                $canon(self.0) == $canon(other.0)
            }
        }
        impl Eq for $Name {}

        impl Hash for $Name {
            #[inline]
            fn hash<H: Hasher>(&self, state: &mut H) {
                $canon(self.0).hash(state);
            }
        }

        impl PartialOrd for $Name {
            #[inline]
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $Name {
            #[inline]
            fn cmp(&self, other: &Self) -> Ordering {
                self.0
                    .partial_cmp(&other.0)
                    .unwrap_or_else(|| self.0.is_nan().cmp(&other.0.is_nan()))
            }
        }
    };
}

impl_ordered_float!(
    OrderedF32,
    f32,
    canonical_f32_bits,
    "Canonical SQL-ordered `f32` wrapper (`-0.0 == +0.0`, `NaN == NaN` and sorts last)."
);
impl_ordered_float!(
    OrderedF64,
    f64,
    canonical_f64_bits,
    "Canonical SQL-ordered `f64` wrapper (`-0.0 == +0.0`, `NaN == NaN` and sorts last)."
);

/// Exact SQL total comparison between an integer (`i128`) and an IEEE-754 `f64`
/// (`-0.0 == 0`, `NaN` sorts last).
#[inline]
pub fn cmp_integer_f64(a: i128, b: f64) -> Ordering {
    if b.is_nan() {
        return Ordering::Less;
    }
    // `-2^127` (`i128::MIN`) and `2^127` are exact powers of 2 in IEEE-754 `f64`.
    const MIN_I128_F64: f64 = -170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    const TWO_127_F64: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    if b < MIN_I128_F64 {
        return Ordering::Greater;
    }
    if b >= TWO_127_F64 {
        return Ordering::Less;
    }
    let trunc = b.trunc() as i128;
    match a.cmp(&trunc) {
        Ordering::Equal => {
            let frac = b.fract();
            if frac == 0.0 {
                Ordering::Equal
            } else if frac > 0.0 {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        ord => ord,
    }
}

impl DataType {
    /// The SQL spelling of this type, as `DESCRIBE`, `SUMMARIZE` and result schemas show it.
    pub fn sql_name(&self) -> String {
        match self {
            DataType::Boolean => "BOOLEAN",
            DataType::Int8 => "TINYINT",
            DataType::Int16 => "SMALLINT",
            DataType::Int32 => "INTEGER",
            DataType::Int64 => "BIGINT",
            DataType::UInt8 => "UINT8",
            DataType::UInt16 => "UINT16",
            DataType::UInt32 => "UINT32",
            DataType::UInt64 => "UINT64",
            DataType::Float32 => "REAL",
            DataType::Float64 => "DOUBLE",
            DataType::Utf8 => "VARCHAR",
            DataType::Binary => "BINARY",
            DataType::Variant => "VARIANT",
            DataType::Decimal(p, s) => return format!("DECIMAL({p},{s})"),
            DataType::Date32 => "DATE",
            DataType::TimestampMicros => "TIMESTAMP",
            DataType::Null => "NULL",
        }
        .to_owned()
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boolean => f.write_str("Boolean"),
            Self::Int8 => f.write_str("Int8"),
            Self::Int16 => f.write_str("Int16"),
            Self::Int32 => f.write_str("Int32"),
            Self::Int64 => f.write_str("Int64"),
            Self::UInt8 => f.write_str("UInt8"),
            Self::UInt16 => f.write_str("UInt16"),
            Self::UInt32 => f.write_str("UInt32"),
            Self::UInt64 => f.write_str("UInt64"),
            Self::Float32 => f.write_str("Float32"),
            Self::Float64 => f.write_str("Float64"),
            Self::Decimal(p, s) => write!(f, "Decimal({p},{s})"),
            Self::Utf8 => f.write_str("Utf8"),
            Self::Binary => f.write_str("Binary"),
            Self::Date32 => f.write_str("Date32"),
            Self::TimestampMicros => f.write_str("TimestampMicros"),
            Self::Variant => f.write_str("Variant"),
            Self::Null => f.write_str("Null"),
        }
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        for (i, col) in self.fields.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}: {}", col.name, col.data_type)?;
        }
        f.write_str("]")
    }
}
