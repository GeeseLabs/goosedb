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
use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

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

    /// Coerce two data types for binary operations or comparisons.
    pub fn coerce(lhs: &DataType, rhs: &DataType) -> Option<DataType> {
        Self::super_type(lhs, rhs)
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
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// Monotonic generator for globally unique [`ColumnId`]s.
///
/// Backed by an atomic counter so independently constructed subqueries, CTEs, DataFrames, and
/// optimizer rewrites never allocate colliding `ColumnId`s.
#[derive(Debug)]
pub struct ColumnIdGenerator {
    next: std::sync::atomic::AtomicU32,
}

impl ColumnIdGenerator {
    pub const fn new() -> Self {
        Self::with_start(1)
    }

    pub const fn with_start(start: u32) -> Self {
        Self {
            next: std::sync::atomic::AtomicU32::new(if start == 0 { 1 } else { start }),
        }
    }

    #[inline]
    pub fn next_id(&self) -> ColumnId {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ColumnId(if id == 0 {
            self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        } else {
            id
        })
    }
}

impl Default for ColumnIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

static GLOBAL_COLUMN_ID_GEN: ColumnIdGenerator = ColumnIdGenerator::new();

/// Allocates a globally unique non-zero [`ColumnId`].
#[inline]
pub fn next_column_id() -> ColumnId {
    GLOBAL_COLUMN_ID_GEN.next_id()
}

/// A column field inside a `Schema`.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Field {
    pub id: Option<ColumnId>,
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
            id: None,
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

    pub fn with_id(mut self, id: ColumnId) -> Self {
        self.id = if id.is_bound() { Some(id) } else { None };
        self
    }

    pub fn with_id_opt(mut self, id: Option<ColumnId>) -> Self {
        self.id = id.filter(|id| id.is_bound());
        self
    }

    #[inline]
    pub fn column_id(&self) -> ColumnId {
        self.id.unwrap_or(ColumnId::UNBOUND)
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

/// Ordered collection of column fields describing a relation's rows.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Schema {
    pub fields: Vec<Field>,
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
        Self { fields: Vec::new() }
    }

    pub fn new(fields: Vec<Field>) -> Self {
        Self { fields }
    }

    /// Creates a schema from any iterator of [`Field`] definitions.
    pub fn from_fields(fields: impl IntoIterator<Item = Field>) -> Self {
        Self {
            fields: fields.into_iter().collect(),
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
        self.fields.iter().position(|f| f.name == name)
    }

    pub fn index_of_id(&self, id: ColumnId) -> Option<usize> {
        if !id.is_bound() {
            return None;
        }
        self.fields.iter().position(|f| f.id == Some(id))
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
                .filter(|&idx| self.fields[idx].id.is_none());
        }
        self.index_of_column(qualifier, name)
    }

    pub fn index_of_column(&self, qualifier: Option<&str>, name: &str) -> Option<usize> {
        if let Some(q) = qualifier {
            return self.fields.iter().position(|f| {
                (f.qualifier.as_deref() == Some(q) && f.name == name)
                    || f.name
                        .strip_prefix(q)
                        .and_then(|rest| rest.strip_prefix('.'))
                        == Some(name)
            });
        }
        self.index_of(name)
    }

    /// Returns a copy of this schema where every field is stamped with a fresh [`ColumnId`] from
    /// `generator`.
    pub fn with_fresh_ids(&self, generator: &ColumnIdGenerator) -> Self {
        Self::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_id(generator.next_id()))
                .collect(),
        )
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

#[inline]
pub fn cmp_i64_f64(a: i64, b: f64) -> Option<Ordering> {
    if b.is_nan() {
        return Some(Ordering::Less);
    }
    // i64::MIN == -2^63 is exactly representable in f64; 2^63 == 9223372036854775808.0 is exact
    // and strictly greater than i64::MAX (2^63 - 1).
    if b < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    if b >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    let trunc = b.trunc() as i64;
    match a.cmp(&trunc) {
        Ordering::Equal => 0.0_f64.partial_cmp(&b.fract()),
        ord => Some(ord),
    }
}

#[inline]
pub fn cmp_u64_f64(a: u64, b: f64) -> Option<Ordering> {
    cmp_integer_f64(i128::from(a), b)
}

#[inline]
pub fn cmp_integer_f64(a: i128, b: f64) -> Option<Ordering> {
    if b.is_nan() {
        return Some(Ordering::Less);
    }
    // Every accepted integer is representable in i128. Saturation of an out-of-range
    // float is still far beyond the range of any signed or unsigned 64-bit operand.
    match a.cmp(&(b.trunc() as i128)) {
        Ordering::Equal => 0.0_f64.partial_cmp(&b.fract()),
        ord => Some(ord),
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
            DataType::Boolean => write!(f, "Boolean"),
            DataType::Int32 => write!(f, "Int32"),
            DataType::Int64 => write!(f, "Int64"),
            DataType::Float32 => write!(f, "Float32"),
            DataType::Decimal(p, s) => write!(f, "Decimal({p},{s})"),
            DataType::Float64 => write!(f, "Float64"),
            DataType::Utf8 => write!(f, "Utf8"),
            DataType::Date32 => write!(f, "Date32"),
            DataType::TimestampMicros => write!(f, "TimestampMicros"),
            DataType::Variant => write!(f, "Variant"),
            DataType::Null => write!(f, "Null"),
            DataType::Int8 => f.write_str("Int8"),
            DataType::Int16 => f.write_str("Int16"),
            DataType::UInt8 => f.write_str("UInt8"),
            DataType::UInt16 => f.write_str("UInt16"),
            DataType::UInt32 => f.write_str("UInt32"),
            DataType::UInt64 => f.write_str("UInt64"),
            DataType::Binary => f.write_str("Binary"),
        }
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cols: Vec<String> = self
            .fields
            .iter()
            .map(|c| format!("{}: {}", c.name, c.data_type))
            .collect();
        write!(f, "[{}]", cols.join(", "))
    }
}
