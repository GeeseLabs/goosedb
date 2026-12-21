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

//! Zero-copy [`VariantRef`], [`ArrayRef`], [`ObjectRef`], owned [`VariantValue`], and canonical
//! `Eq`/`Ord`/`Hash` semantics.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use goose_common::error::IrError;
use goose_types::temporal::write_date32;
use stacksafe::stacksafe;

use super::builder::VariantBuilder;
use super::entry::Entry;
use super::json::write_variant_json;
use super::path::PathSegment;
use super::path::VariantPath;

/// Validates serialized Variant payloads during `rkyv` deserialization so an invalid
/// `VariantValue` cannot be constructed from untrusted wire bytes.
struct ValidatedVariantBytes;

impl rkyv::with::ArchiveWith<Box<[u8]>> for ValidatedVariantBytes {
    type Archived = rkyv::Archived<Box<[u8]>>;
    type Resolver = <Box<[u8]> as rkyv::Archive>::Resolver;

    fn resolve_with(field: &Box<[u8]>, resolver: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        rkyv::Archive::resolve(field, resolver, out);
    }
}

impl<S> rkyv::with::SerializeWith<Box<[u8]>, S> for ValidatedVariantBytes
where
    S: rkyv::rancor::Fallible + rkyv::ser::Allocator + rkyv::ser::Writer + ?Sized,
{
    fn serialize_with(field: &Box<[u8]>, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        rkyv::Serialize::serialize(field, serializer)
    }
}

impl<D> rkyv::with::DeserializeWith<rkyv::Archived<Box<[u8]>>, Box<[u8]>, D>
    for ValidatedVariantBytes
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize_with(
        field: &rkyv::Archived<Box<[u8]>>,
        _: &mut D,
    ) -> Result<Box<[u8]>, D::Error> {
        VariantValue::from_bytes(field.as_ref())
            .map(|value| value.bytes)
            .map_err(|_| {
                <D::Error as rkyv::rancor::Source>::new(goose_common::rkyv_ext::WireDecodeError(
                    "Invalid Variant wire bytes",
                ))
            })
    }
}

/// Self-contained owned binary `Variant` buffer whose trailing 8 bytes store the root [`Entry`].
#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct VariantValue {
    #[rkyv(with = ValidatedVariantBytes)]
    bytes: Box<[u8]>,
}

impl VariantValue {
    /// Validates and wraps a trailer-rooted byte buffer into a [`VariantValue`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, IrError> {
        if u32::try_from(bytes.len()).is_err() {
            return Err(IrError::overflow("Variant exceeds 32-bit size limit"));
        }
        let v = VariantRef::from_bytes(bytes)?;
        v.validate_deep()?;
        Ok(Self {
            bytes: bytes.to_vec().into_boxed_slice(),
        })
    }

    /// Wraps bytes produced internally by [`VariantBuilder`].
    #[inline]
    pub(crate) fn from_trusted_bytes(bytes: Box<[u8]>) -> Self {
        debug_assert!(bytes.len() >= 8);
        Self { bytes }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub fn as_ref(&self) -> VariantRef<'_> {
        VariantRef::from_trusted_bytes(&self.bytes)
    }

    pub fn json_null() -> Self {
        let mut b = VariantBuilder::with_capacity(8);
        b.add_json_null();
        b.finish().expect("fixed-width Variant value")
    }

    pub fn boolean(v: bool) -> Self {
        let mut b = VariantBuilder::with_capacity(8);
        b.add_bool(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn int(v: i64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_i64(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn uint(v: u64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_u64(v);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn float(v: f64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_f64(v);
        b.finish().expect("fixed-width Variant value")
    }

    /// Builds a decimal `Variant` from a typed decimal whose scale and precision are already
    /// valid.
    ///
    /// # Panics
    /// Panics when the scale lies outside `0..=38` or the coefficient has more than 38 digits;
    /// use [`Self::try_decimal128`] for unchecked input.
    pub fn decimal128(v: i128, scale: i8) -> Self {
        Self::try_decimal128(v, scale).expect("decimal Variant requires a valid scale and digits")
    }

    /// Builds a decimal `Variant`, rejecting a scale outside `0..=38` or a coefficient with more
    /// than 38 digits.
    pub fn try_decimal128(v: i128, scale: i8) -> Result<Self, IrError> {
        goose_types::decimal::check_unbounded(v, scale)?;
        let mut b = VariantBuilder::with_capacity(25);
        b.add_decimal128(v, scale);
        b.finish()
    }

    pub fn date32(days: i32) -> Self {
        let mut b = VariantBuilder::with_capacity(12);
        b.add_date32(days);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn timestamp_micros(us: i64) -> Self {
        let mut b = VariantBuilder::with_capacity(16);
        b.add_timestamp_micros(us);
        b.finish().expect("fixed-width Variant value")
    }

    pub fn string(s: &str) -> Result<Self, IrError> {
        let mut b = VariantBuilder::new();
        b.add_string(s)?;
        b.finish()
    }

    pub fn binary(bytes: &[u8]) -> Result<Self, IrError> {
        let mut b = VariantBuilder::new();
        b.add_binary(bytes)?;
        b.finish()
    }

    pub fn to_json_string(&self) -> String {
        self.as_ref().to_json_string()
    }

    /// Keeps numeric timestamp values in JSON used by existing protocols and persisted keys.
    pub fn to_json_with_numeric_timestamps(&self) -> String {
        let mut out = String::new();
        super::json::write_json_with_timestamp_mode(self.as_ref(), &mut out, true)
            .expect("write to String");
        out
    }
}

impl fmt::Debug for VariantValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Variant({})", self.to_json_string())
    }
}

impl fmt::Display for VariantValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        super::json::write_variant_json_to(self.as_ref(), f)
    }
}

impl PartialEq for VariantValue {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for VariantValue {}

impl PartialOrd for VariantValue {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VariantValue {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_ref().cmp(&other.as_ref())
    }
}

impl Hash for VariantValue {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_ref().hash(state);
    }
}

/// Zero-copy view over a binary `Variant` value.
#[derive(Clone, Copy)]
pub enum VariantRef<'a> {
    JsonNull,
    Boolean(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Decimal(i128, i8),
    Date32(i32),
    TimestampMicros(i64),
    String(&'a str),
    Binary(&'a [u8]),
    Array(ArrayRef<'a>),
    Object(ObjectRef<'a>),
}

impl<'a> VariantRef<'a> {
    /// Validates the trailer root entry and immediate bounds in O(1) zero-copy.
    #[inline]
    pub fn from_bytes(bytes: &'a [u8]) -> Result<Self, IrError> {
        if bytes.len() < 8 {
            return Err(IrError::invalid_sql(format!(
                "Truncated variant buffer: expected at least 8 bytes, got {}",
                bytes.len()
            )));
        }
        let body_len = bytes.len() - 8;
        let root = Entry::from_slice(&bytes[body_len..]).expect("8-byte trailer");
        Self::decode_entry(&bytes[..body_len], root)
    }

    /// Decodes a previously validated trailer-rooted buffer.
    #[inline]
    pub fn from_trusted_bytes(bytes: &'a [u8]) -> Self {
        Self::from_bytes(bytes).expect("trusted variant bytes must be valid")
    }

    /// Recursively validates all nested entries, bounds, UTF-8 strings, and sorted object keys.
    pub fn validate_deep(&self) -> Result<(), IrError> {
        let mut budget = match *self {
            Self::Array(arr) => arr.data.len(),
            Self::Object(obj) => obj.data.len(),
            _ => return Ok(()),
        };
        self.validate_with_budget(&mut budget)
    }

    #[stacksafe]
    pub(crate) fn validate_with_budget(&self, budget: &mut usize) -> Result<(), IrError> {
        match *self {
            Self::Array(arr) => {
                let len = arr.len();
                let payload = arr.payload(len);
                for i in 0..len {
                    Self::decode_for_validation(payload, arr.entry_at(len, i), budget)?
                        .validate_with_budget(budget)?;
                }
            }
            Self::Object(obj) => {
                let len = obj.len();
                let payload = obj.payload(len);
                let mut prev: Option<&str> = None;
                for i in 0..len {
                    let (key, value) = obj.pair_at(len, i);
                    let VariantRef::String(k) = Self::decode_for_validation(payload, key, budget)?
                    else {
                        return Err(IrError::invalid_sql("Variant object key must be a string"));
                    };
                    if prev.is_some_and(|p| k <= p) {
                        return Err(IrError::invalid_sql(
                            "Variant object keys must be strictly sorted and unique",
                        ));
                    }
                    prev = Some(k);
                    Self::decode_for_validation(payload, value, budget)?
                        .validate_with_budget(budget)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn decode_for_validation(
        data: &'a [u8],
        entry: Entry,
        budget: &mut usize,
    ) -> Result<Self, IrError> {
        // Charge variable-width data before inspecting it so shared payloads cannot
        // multiply the amount of validation work.
        let bytes = if matches!(entry.tag(), Entry::TAG_STRING | Entry::TAG_BINARY) {
            let header = data
                .get(entry.offset()..)
                .and_then(|tail| tail.first_chunk::<4>())
                .ok_or_else(|| IrError::invalid_sql("Variant payload out of bounds"))?;
            u32::from_le_bytes(*header) as usize
        } else {
            0
        };
        *budget = budget
            .checked_sub(bytes.saturating_add(1))
            .ok_or_else(|| IrError::invalid_sql("Variant exceeds validation budget"))?;
        Self::decode_entry(data, entry)
    }

    #[inline]
    fn decode_string(data: &'a [u8], entry: Entry) -> Result<&'a str, IrError> {
        let (header, tail) = data
            .get(entry.offset()..)
            .and_then(|bytes| bytes.split_first_chunk::<4>())
            .ok_or_else(|| IrError::invalid_sql("Variant payload out of bounds"))?;
        let len = u32::from_le_bytes(*header) as usize;
        let bytes = tail
            .get(..len)
            .ok_or_else(|| IrError::invalid_sql("Variant string out of bounds"))?;
        std::str::from_utf8(bytes)
            .map_err(|_| IrError::invalid_sql("Variant string contains invalid UTF-8"))
    }

    #[inline]
    pub(crate) fn decode_entry(data: &'a [u8], entry: Entry) -> Result<Self, IrError> {
        match entry.tag() {
            Entry::TAG_ARRAY => Ok(Self::Array(ArrayRef::from_slice_checked(
                data,
                entry.offset(),
            )?)),
            Entry::TAG_OBJECT => Ok(Self::Object(ObjectRef::from_slice_checked(
                data,
                entry.offset(),
            )?)),
            _ => Self::decode_scalar(data, entry),
        }
    }

    fn decode_scalar(data: &'a [u8], entry: Entry) -> Result<Self, IrError> {
        let off = entry.offset();
        let need = |n: usize| -> Result<&'a [u8], IrError> {
            let end = off
                .checked_add(n)
                .ok_or_else(|| IrError::invalid_sql("Variant offset overflow"))?;
            data.get(off..end)
                .ok_or_else(|| IrError::invalid_sql("Variant payload out of bounds"))
        };
        match entry.tag() {
            Entry::TAG_JSON_NULL => Ok(Self::JsonNull),
            Entry::TAG_FALSE => Ok(Self::Boolean(false)),
            Entry::TAG_TRUE => Ok(Self::Boolean(true)),
            Entry::TAG_INT8 => Ok(Self::Int((need(1)?[0] as i8) as i64)),
            Entry::TAG_INT16 => Ok(Self::Int(
                i16::from_le_bytes(need(2)?.try_into().unwrap()) as i64
            )),
            Entry::TAG_INT32 => Ok(Self::Int(
                i32::from_le_bytes(need(4)?.try_into().unwrap()) as i64
            )),
            Entry::TAG_INT64 => Ok(Self::Int(i64::from_le_bytes(need(8)?.try_into().unwrap()))),
            Entry::TAG_UINT8 => Ok(Self::UInt(need(1)?[0] as u64)),
            Entry::TAG_UINT16 => Ok(Self::UInt(
                u16::from_le_bytes(need(2)?.try_into().unwrap()) as u64
            )),
            Entry::TAG_UINT32 => Ok(Self::UInt(
                u32::from_le_bytes(need(4)?.try_into().unwrap()) as u64
            )),
            Entry::TAG_UINT64 => Ok(Self::UInt(u64::from_le_bytes(need(8)?.try_into().unwrap()))),
            Entry::TAG_FLOAT32 => Ok(Self::Float(
                f32::from_le_bytes(need(4)?.try_into().unwrap()) as f64,
            )),
            Entry::TAG_FLOAT64 => Ok(Self::Float(f64::from_le_bytes(
                need(8)?.try_into().unwrap(),
            ))),
            Entry::TAG_DECIMAL128 => {
                let raw = need(17)?;
                let scale = raw[0] as i8;
                let value = i128::from_le_bytes(raw[1..17].try_into().unwrap());
                goose_types::decimal::check_unbounded(value, scale).map_err(|e| {
                    IrError::invalid_sql(format!("Invalid Variant decimal payload: {e}"))
                })?;
                Ok(Self::Decimal(value, scale))
            }
            Entry::TAG_DATE32 => Ok(Self::Date32(i32::from_le_bytes(
                need(4)?.try_into().unwrap(),
            ))),
            Entry::TAG_TIMESTAMP_MICROS => Ok(Self::TimestampMicros(i64::from_le_bytes(
                need(8)?.try_into().unwrap(),
            ))),
            Entry::TAG_STRING => Self::decode_string(data, entry).map(Self::String),
            Entry::TAG_BINARY => {
                let len = u32::from_le_bytes(need(4)?.try_into().unwrap()) as usize;
                let start = off + 4;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| IrError::invalid_sql("Variant binary length overflow"))?;
                let slice = data
                    .get(start..end)
                    .ok_or_else(|| IrError::invalid_sql("Variant binary out of bounds"))?;
                Ok(Self::Binary(slice))
            }
            tag => Err(IrError::invalid_sql(format!(
                "Unknown variant tag 0x{tag:02x}"
            ))),
        }
    }

    #[inline]
    pub fn kind_rank(&self) -> u8 {
        match self {
            Self::JsonNull => 0,
            Self::Boolean(_) => 1,
            Self::Int(_) | Self::UInt(_) | Self::Float(_) | Self::Decimal(..) => 2,
            Self::Date32(_) => 3,
            Self::TimestampMicros(_) => 4,
            Self::String(_) => 5,
            Self::Binary(_) => 6,
            Self::Array(_) => 7,
            Self::Object(_) => 8,
        }
    }

    #[inline]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::JsonNull => "null",
            Self::Boolean(_) => "boolean",
            Self::Int(_) | Self::UInt(_) => "integer",
            Self::Float(_) => "float",
            Self::Decimal(..) => "decimal",
            Self::Date32(_) => "date",
            Self::TimestampMicros(_) => "timestamp",
            Self::String(_) => "varchar",
            Self::Binary(_) => "binary",
            Self::Array(_) => "array",
            Self::Object(_) => "object",
        }
    }

    #[inline]
    pub fn is_json_null(&self) -> bool {
        matches!(self, Self::JsonNull)
    }

    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    #[inline]
    pub fn as_array(&self) -> Option<ArrayRef<'a>> {
        match self {
            Self::Array(a) => Some(*a),
            _ => None,
        }
    }

    #[inline]
    pub fn as_object(&self) -> Option<ObjectRef<'a>> {
        match self {
            Self::Object(o) => Some(*o),
            _ => None,
        }
    }

    /// Upper bound on bytes needed to encode this value in a standalone buffer.
    pub fn encoded_size_upper_bound(self) -> usize {
        let payload = match self {
            Self::String(s) => s.len(),
            Self::Binary(s) => s.len(),
            Self::Array(a) => a.as_slice().len(),
            Self::Object(o) => o.as_slice().len(),
            _ => 0,
        };
        payload.saturating_add(32)
    }

    /// Literal object key lookup (never parses dots or brackets).
    #[inline]
    pub fn get_field(&self, key: &str) -> Option<VariantRef<'a>> {
        match self {
            Self::Object(obj) => obj.get(key),
            _ => None,
        }
    }

    /// Array index lookup supporting negative indices (`-1` = last element).
    #[inline]
    pub fn get_index(&self, idx: i64) -> Option<VariantRef<'a>> {
        let Self::Array(arr) = self else {
            return None;
        };
        let len = arr.len() as i64;
        let resolved = if idx < 0 { len.checked_add(idx)? } else { idx };
        if resolved < 0 || resolved >= len {
            return None;
        }
        arr.get(resolved as usize)
    }

    /// Navigates a parsed [`VariantPath`]. Returns `None` if any step misses or hits a wrong type.
    pub fn navigate(&self, path: &VariantPath) -> Option<VariantRef<'a>> {
        let mut cur = *self;
        for seg in path.segments() {
            cur = match seg {
                PathSegment::Field(k) => cur.get_field(k)?,
                PathSegment::Index(i) => cur.get_index(*i)?,
            };
        }
        Some(cur)
    }

    pub fn to_owned(&self) -> VariantValue {
        let mut b = VariantBuilder::new();
        b.add_value(*self).expect("validated Variant payload");
        b.finish().expect("validated Variant value")
    }

    pub fn write_json(&self, out: &mut String) {
        write_variant_json(*self, out);
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    /// Formats this variant as text for `->>` / `VARIANT_GET_STR` / `CAST(v AS VARCHAR)`:
    /// - `JsonNull` -> `None` (SQL `NULL`)
    /// - `String` -> unquoted text
    /// - Scalar -> SQL string formatting
    /// - `Array` / `Object` -> compact JSON string
    pub fn to_display_string(&self) -> Option<String> {
        let mut text = String::new();
        self.write_display(&mut text).then_some(text)
    }

    /// Borrows unquoted strings from the source arena and formats other values
    /// into storage the vector caller can reuse for the next row.
    pub fn display_text<'b>(&self, scratch: &'b mut String) -> Option<&'b str>
    where
        'a: 'b,
    {
        if let Self::String(s) = *self {
            return Some(s);
        }
        scratch.clear();
        self.write_display(scratch).then_some(scratch.as_str())
    }

    fn write_display(&self, out: &mut String) -> bool {
        use std::fmt::Write;
        match *self {
            Self::JsonNull => return false,
            Self::String(s) => out.push_str(s),
            Self::Boolean(b) => out.push_str(if b { "true" } else { "false" }),
            Self::Int(v) => write!(out, "{v}").expect("String write"),
            Self::UInt(v) => write!(out, "{v}").expect("String write"),
            Self::Float(v) => write!(out, "{v}").expect("String write"),
            Self::Decimal(v, s) => {
                goose_types::decimal::write_decimal(v, s, out).expect("String write")
            }
            Self::Date32(d) => write_date32(d, out).expect("String write"),
            Self::TimestampMicros(us) => {
                goose_types::temporal::write_timestamp_micros(us, out).expect("String write")
            }
            Self::Binary(bytes) => {
                for b in bytes {
                    write!(out, "{b:02x}").expect("String write");
                }
            }
            Self::Array(_) | Self::Object(_) => self.write_json(out),
        }
        true
    }

    /// Formats scalar values as unquoted text and returns no text for null or containers.
    pub fn to_scalar_string(&self) -> Option<String> {
        match self {
            Self::Array(_) | Self::Object(_) => None,
            _ => self.to_display_string(),
        }
    }

    fn as_canonical_num(&self) -> Option<CanonicalNum> {
        match *self {
            Self::Int(v) => Some(CanonicalNum::from_i128(i128::from(v))),
            Self::UInt(v) => Some(CanonicalNum::from_i128(i128::from(v))),
            Self::Float(v) => Some(CanonicalNum::from_f64(v)),
            Self::Decimal(v, s) => Some(CanonicalNum::from_decimal(v, s)),
            _ => None,
        }
    }
}

impl fmt::Debug for VariantRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

impl fmt::Display for VariantRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

impl PartialEq for VariantRef<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for VariantRef<'_> {}

impl PartialOrd for VariantRef<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VariantRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        if let (Some(a), Some(b)) = (self.as_canonical_num(), other.as_canonical_num()) {
            return a.cmp(&b);
        }
        match (*self, *other) {
            (Self::JsonNull, Self::JsonNull) => Ordering::Equal,
            (Self::Boolean(a), Self::Boolean(b)) => a.cmp(&b),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(&b),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => a.cmp(&b),
            (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Binary(a), Self::Binary(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => a.cmp(&b),
            (Self::Object(a), Self::Object(b)) => a.cmp(&b),
            (a, b) => a.kind_rank().cmp(&b.kind_rank()),
        }
    }
}

impl Hash for VariantRef<'_> {
    #[stacksafe]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind_rank().hash(state);
        if let Some(num) = self.as_canonical_num() {
            num.hash(state);
            return;
        }
        match *self {
            Self::JsonNull => {}
            Self::Boolean(v) => v.hash(state),
            Self::Date32(v) => v.hash(state),
            Self::TimestampMicros(v) => v.hash(state),
            Self::String(s) => s.hash(state),
            Self::Binary(b) => b.hash(state),
            Self::Array(arr) => {
                arr.len().hash(state);
                for elem in arr.iter() {
                    elem.hash(state);
                }
            }
            Self::Object(obj) => {
                obj.len().hash(state);
                for (k, v) in obj.iter() {
                    k.hash(state);
                    v.hash(state);
                }
            }
            Self::Int(_) | Self::UInt(_) | Self::Float(_) | Self::Decimal(..) => unreachable!(),
        }
    }
}

fn container_slice<'a>(
    parent: &'a [u8],
    end: usize,
    width: usize,
    kind: &str,
) -> Result<&'a [u8], IrError> {
    let Some(trailer) = parent.get(..end).and_then(|data| data.last_chunk::<8>()) else {
        return Err(IrError::invalid_sql(format!(
            "Variant {kind} end out of bounds"
        )));
    };
    let len = u32::from_le_bytes(trailer[..4].try_into().unwrap()) as usize;
    let size = u32::from_le_bytes(trailer[4..].try_into().unwrap()) as usize;
    let required = len
        .checked_mul(width)
        .and_then(|n| n.checked_add(8))
        .ok_or_else(|| IrError::invalid_sql(format!("Variant {kind} size overflow")))?;
    if size < required || size > end {
        return Err(IrError::invalid_sql(format!(
            "Variant {kind} byte_size inconsistent with length/bounds"
        )));
    }
    Ok(&parent[end - size..end])
}

/// Zero-copy suffix-indexed array slice:
/// `| payloads ... | entries: [Entry; len] | len: u32 LE | total_byte_size: u32 LE |`.
#[derive(Clone, Copy)]
pub struct ArrayRef<'a> {
    data: &'a [u8],
}

impl<'a> ArrayRef<'a> {
    pub(crate) fn from_slice_checked(parent: &'a [u8], end: usize) -> Result<Self, IrError> {
        Ok(Self {
            data: container_slice(parent, end, 8, "array")?,
        })
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &'a [u8] {
        self.data
    }

    #[inline]
    pub fn len(&self) -> usize {
        u32::from_le_bytes(
            self.data[self.data.len() - 8..self.data.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn payload(&self, len: usize) -> &'a [u8] {
        &self.data[..self.data.len() - 8 - 8 * len]
    }

    #[inline]
    fn entry_at(&self, len: usize, index: usize) -> Entry {
        let off = self.data.len() - 8 - 8 * (len - index);
        Entry::from_slice(&self.data[off..off + 8]).expect("8-byte entry")
    }

    #[inline]
    pub fn get_checked(&self, index: usize) -> Result<VariantRef<'a>, IrError> {
        let len = self.len();
        if index >= len {
            return Err(IrError::invalid_sql("Variant array index out of bounds"));
        }
        VariantRef::decode_entry(self.payload(len), self.entry_at(len, index))
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<VariantRef<'a>> {
        if index >= self.len() {
            return None;
        }
        self.get_checked(index).ok()
    }

    pub fn iter(&self) -> ArrayIter<'a> {
        ArrayIter {
            arr: *self,
            idx: 0,
            len: self.len(),
        }
    }
}

pub struct ArrayIter<'a> {
    arr: ArrayRef<'a>,
    idx: usize,
    len: usize,
}

impl<'a> Iterator for ArrayIter<'a> {
    type Item = VariantRef<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.len {
            return None;
        }
        let item = self.arr.get(self.idx)?;
        self.idx += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.len.saturating_sub(self.idx);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ArrayIter<'_> {}

impl PartialEq for ArrayRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ArrayRef<'_> {}

impl PartialOrd for ArrayRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArrayRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

/// Zero-copy suffix-indexed sorted object slice:
/// `| payloads ... | pairs: [(key_entry, val_entry); len] | len: u32 LE | total_byte_size: u32 LE
/// |`.
#[derive(Clone, Copy)]
pub struct ObjectRef<'a> {
    data: &'a [u8],
}

impl<'a> ObjectRef<'a> {
    pub(crate) fn from_slice_checked(parent: &'a [u8], end: usize) -> Result<Self, IrError> {
        Ok(Self {
            data: container_slice(parent, end, 16, "object")?,
        })
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &'a [u8] {
        self.data
    }

    #[inline]
    pub fn len(&self) -> usize {
        u32::from_le_bytes(
            self.data[self.data.len() - 8..self.data.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn payload(&self, len: usize) -> &'a [u8] {
        &self.data[..self.data.len() - 8 - 16 * len]
    }

    #[inline]
    fn pair_at(&self, len: usize, index: usize) -> (Entry, Entry) {
        let base = self.data.len() - 8 - 16 * len + 16 * index;
        let k = Entry::from_slice(&self.data[base..base + 8]).expect("key entry");
        let v = Entry::from_slice(&self.data[base + 8..base + 16]).expect("val entry");
        (k, v)
    }

    #[inline]
    fn key_and_entry(&self, len: usize, index: usize) -> Result<(&'a str, Entry), IrError> {
        let (key, value) = self.pair_at(len, index);
        if !key.is_string() {
            // Preserve the decoding error for a malformed entry.
            VariantRef::decode_entry(self.payload(len), key)?;
            return Err(IrError::invalid_sql("Variant object key must be a string"));
        }
        Ok((VariantRef::decode_string(self.payload(len), key)?, value))
    }

    pub fn get_entry_checked(&self, index: usize) -> Result<(&'a str, VariantRef<'a>), IrError> {
        let len = self.len();
        if index >= len {
            return Err(IrError::invalid_sql("Variant object index out of bounds"));
        }
        let (key, v) = self.key_and_entry(len, index)?;
        let val = VariantRef::decode_entry(self.payload(len), v)?;
        Ok((key, val))
    }

    /// O(log N) binary search lookup (linear scan for `len <= 8`).
    pub fn get(&self, key: &str) -> Option<VariantRef<'a>> {
        let len = self.len();
        if len == 0 {
            return None;
        }
        if len <= 8 {
            for i in 0..len {
                let (k, v) = self.key_and_entry(len, i).ok()?;
                match k.cmp(key) {
                    Ordering::Equal => return VariantRef::decode_entry(self.payload(len), v).ok(),
                    Ordering::Greater => return None,
                    Ordering::Less => {}
                }
            }
            return None;
        }
        let mut lo = 0usize;
        let mut hi = len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (k, v) = self.key_and_entry(len, mid).ok()?;
            match k.cmp(key) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return VariantRef::decode_entry(self.payload(len), v).ok(),
            }
        }
        None
    }

    #[inline]
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn iter(&self) -> ObjectIter<'a> {
        ObjectIter {
            obj: *self,
            idx: 0,
            len: self.len(),
        }
    }
}

pub struct ObjectIter<'a> {
    obj: ObjectRef<'a>,
    idx: usize,
    len: usize,
}

impl<'a> Iterator for ObjectIter<'a> {
    type Item = (&'a str, VariantRef<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.len {
            return None;
        }
        let item = self.obj.get_entry_checked(self.idx).ok()?;
        self.idx += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.len.saturating_sub(self.idx);
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ObjectIter<'_> {}

impl PartialEq for ObjectRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ObjectRef<'_> {}

impl PartialOrd for ObjectRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ObjectRef<'_> {
    #[stacksafe]
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

// ---------------------------------------------------------------------------
// Canonical Numeric Equality, Total Ordering & Hashing (`a == b => hash(a) == hash(b)`)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum CanonicalNum {
    NegInf,
    Int(i128),
    /// Finite non-integer `f64` (or `|f| >= 2^127`), with `-0.0` already folded into `Int(0)`.
    Float(f64),
    /// Normalized `(v, s)` with `s > 0`, `v != 0`, `v % 10 != 0`, and NOT equal to any exact
    /// `f64`.
    Decimal(i128, i8),
    PosInf,
    NaN,
}

impl CanonicalNum {
    #[inline]
    fn from_i128(v: i128) -> Self {
        Self::Int(v)
    }

    #[inline]
    fn from_f64(v: f64) -> Self {
        if v.is_nan() {
            return Self::NaN;
        }
        if v.is_infinite() {
            return if v.is_sign_negative() {
                Self::NegInf
            } else {
                Self::PosInf
            };
        }
        if v == 0.0 {
            return Self::Int(0);
        }
        // `i128::MIN` (-2^127) and `2^127` are exact powers of 2 in f64.
        const MIN_I128_F64: f64 = -170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        const TWO_127_F64: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        if v.fract() == 0.0 && (MIN_I128_F64..TWO_127_F64).contains(&v) {
            return Self::Int(v as i128);
        }
        Self::Float(v)
    }

    fn from_decimal(v: i128, s: i8) -> Self {
        let (nv, ns) = goose_types::decimal::normalize(v, s);
        if ns <= 0 {
            if let Some(p10) = 10i128.checked_pow((-ns) as u32)
                && let Some(exact) = nv.checked_mul(p10)
            {
                return Self::Int(exact);
            }
            return Self::Float((nv as f64) * 10f64.powi(-i32::from(ns)));
        }
        // `ns > 0`, `nv % 10 != 0`. Check if `nv / 10^ns` is an exact IEEE-754 `f64`.
        if let Some(f) = decimal_to_exact_f64(nv, ns) {
            return Self::Float(f);
        }
        Self::Decimal(nv, ns)
    }
}

fn decimal_to_exact_f64(nv: i128, ns: i8) -> Option<f64> {
    let p5 = 5i128.checked_pow(ns as u32)?;
    if nv % p5 != 0 {
        return None;
    }
    let num = nv / p5;
    let abs_num = num.unsigned_abs();
    let tz = abs_num.trailing_zeros();
    let odd_mant = abs_num >> tz;
    if odd_mant >= (1u128 << 53) {
        return None;
    }
    let exp = -i32::from(ns) + (tz as i32);
    if !(-1074..=971).contains(&exp) {
        return None;
    }
    let f = (odd_mant as f64) * 2.0_f64.powi(exp);
    if !f.is_finite() {
        return None;
    }
    Some(if nv < 0 { -f } else { f })
}

impl Hash for CanonicalNum {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match *self {
            Self::NegInf => 0u8.hash(state),
            Self::Int(v) => {
                1u8.hash(state);
                v.hash(state);
            }
            Self::Float(v) => {
                2u8.hash(state);
                v.to_bits().hash(state);
            }
            Self::Decimal(v, s) => {
                3u8.hash(state);
                v.hash(state);
                s.hash(state);
            }
            Self::PosInf => 4u8.hash(state),
            Self::NaN => 5u8.hash(state),
        }
    }
}

impl PartialEq for CanonicalNum {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for CanonicalNum {}

impl PartialOrd for CanonicalNum {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CanonicalNum {
    fn cmp(&self, other: &Self) -> Ordering {
        use CanonicalNum::*;
        match (*self, *other) {
            (NaN, NaN) | (NegInf, NegInf) | (PosInf, PosInf) => Ordering::Equal,
            (NaN, _) => Ordering::Greater,
            (_, NaN) => Ordering::Less,
            (NegInf, _) => Ordering::Less,
            (_, NegInf) => Ordering::Greater,
            (PosInf, _) => Ordering::Greater,
            (_, PosInf) => Ordering::Less,
            (Int(a), Int(b)) => a.cmp(&b),
            (Float(a), Float(b)) => a.total_cmp(&b),
            (Decimal(a, s), Decimal(b, t)) => goose_types::decimal::compare(a, s, b, t),
            (Int(a), Float(b)) => cmp_i128_f64(a, b),
            (Float(a), Int(b)) => cmp_i128_f64(b, a).reverse(),
            (Int(a), Decimal(b, s)) => goose_types::decimal::compare(a, 0, b, s),
            (Decimal(a, s), Int(b)) => goose_types::decimal::compare(a, s, b, 0),
            (Decimal(v, s), Float(f)) => cmp_decimal_f64(v, s, f),
            (Float(f), Decimal(v, s)) => cmp_decimal_f64(v, s, f).reverse(),
        }
    }
}

fn cmp_i128_f64(a: i128, b: f64) -> Ordering {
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
        Ordering::Equal => 0.0_f64.total_cmp(&b.fract()),
        ord => ord,
    }
}

/// Exact comparison between a normalized non-dyadic decimal `v / 10^s` (`s > 0`, `v != 0`) and a
/// finite non-integer `f64`.
fn cmp_decimal_f64(v: i128, s: i8, f: f64) -> Ordering {
    let v_neg = v < 0;
    let f_neg = f < 0.0;
    if v_neg != f_neg {
        return if v_neg {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    // Compare absolute values `|v| / 10^s` vs `|f|`, then flip if both negative.
    let abs_ord = cmp_pos_decimal_f64(v.unsigned_abs(), s as u32, f.abs());
    if v_neg { abs_ord.reverse() } else { abs_ord }
}

fn cmp_pos_decimal_f64(abs_v: u128, scale: u32, abs_f: f64) -> Ordering {
    // Decompose positive finite `abs_f` into `mant * 2^exp` (`1 <= mant < 2^53`).
    let bits = abs_f.to_bits();
    let raw_exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (mant, exp): (u64, i32) = if raw_exp == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), raw_exp - 1023 - 52)
    };

    // Fast magnitude bounds: `abs_v < 2^128` and `10^scale <= 10^38 < 2^127`,
    // so `abs_v / 10^scale` lies in `(2^-127, 2^128)`.
    let f_msb = exp + (63 - mant.leading_zeros() as i32);
    if f_msb >= 128 {
        return Ordering::Less;
    }
    if f_msb < -130 {
        return Ordering::Greater;
    }

    // Compare exact `abs_v * 2^(-exp)` vs `mant * 10^scale` (shifting the negative power to the
    // opposite side so both sides are exact unsigned integers in `[u64; 5]`, up to 320 bits!).
    let Some(p10) = 10u128.checked_pow(scale) else {
        // `scale > 38` is tiny (< 10^-38 < 2^-126); approximate cleanly via f64.
        let dec_f = (abs_v as f64) / 10f64.powi(scale as i32);
        return dec_f.total_cmp(&abs_f);
    };
    let mut lhs = u320_from_u128(abs_v);
    let mut rhs = u320_mul_u128_u64(p10, mant);
    if exp >= 0 {
        u320_shl_assign(&mut rhs, exp as u32);
    } else {
        u320_shl_assign(&mut lhs, (-exp) as u32);
    }
    u320_cmp(&lhs, &rhs)
}

#[inline]
fn u320_from_u128(v: u128) -> [u64; 5] {
    [v as u64, (v >> 64) as u64, 0, 0, 0]
}

#[inline]
fn u320_mul_u128_u64(a: u128, b: u64) -> [u64; 5] {
    let lo = (a as u64) as u128 * (b as u128);
    let hi = (a >> 64) * (b as u128) + (lo >> 64);
    [lo as u64, hi as u64, (hi >> 64) as u64, 0, 0]
}

fn u320_shl_assign(limbs: &mut [u64; 5], shift: u32) {
    let word_shift = (shift / 64) as usize;
    let bit_shift = shift % 64;
    if word_shift >= 5 {
        *limbs = [0; 5];
        return;
    }
    if word_shift > 0 {
        for i in (word_shift..5).rev() {
            limbs[i] = limbs[i - word_shift];
        }
        for limb in limbs.iter_mut().take(word_shift) {
            *limb = 0;
        }
    }
    if bit_shift > 0 {
        let mut carry = 0u64;
        for limb in limbs.iter_mut() {
            let next_carry = *limb >> (64 - bit_shift);
            *limb = (*limb << bit_shift) | carry;
            carry = next_carry;
        }
    }
}

#[inline]
fn u320_cmp(a: &[u64; 5], b: &[u64; 5]) -> Ordering {
    for i in (0..5).rev() {
        match a[i].cmp(&b[i]) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    Ordering::Equal
}
