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

//! Column endpoints that footer statistics prove to occur.
//!
//! Parquet `min_value` and `max_value` may be any bounds that enclose a chunk. Only the
//! `is_min_value_exact` and `is_max_value_exact` flags say that a bound is a value of the
//! chunk. The decoded metadata keeps those flags for byte arrays only, so they are read
//! from the serialized `FileMetaData` that the metadata was decoded from.

use std::cmp::Ordering;
use std::convert::Infallible;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::ColumnEndpoints;
use parquet::basic::ColumnOrder;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;

use crate::decoder::thrift_scan::FastPageError;
use crate::decoder::thrift_scan::read_thrift_field_header;
use crate::decoder::thrift_scan::read_thrift_varint_u64;
use crate::decoder::thrift_scan::skip_thrift_value;
use crate::metadata::is_column_order_compatible;
use crate::metadata::stats_bytes_to_scalar;
use crate::schema::ScalarEncoding;
use crate::schema::scalar_encoding;

/// Exactness flags of one column chunk's statistics, `true` only when written as true.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExactFlags {
    pub min: bool,
    pub max: bool,
}

/// The exactness flags of every column chunk of one footer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FooterExactness {
    leaves: usize,
    groups: usize,
    /// `MIN_BIT | MAX_BIT` per chunk, row group major.
    flags: Box<[u8]>,
}

const MIN_BIT: u8 = 1;
const MAX_BIT: u8 = 2;

const BOOL_TRUE: u8 = 1;
const BOOL_FALSE: u8 = 2;
const LIST: u8 = 9;
const STRUCT: u8 = 12;
/// `FileMetaData.row_groups`, `RowGroup.columns`, `ColumnChunk.meta_data`,
/// `ColumnMetaData.statistics`, `Statistics.is_max_value_exact` and `is_min_value_exact`.
const ROW_GROUPS: i16 = 4;
const COLUMNS: i16 = 1;
const META_DATA: i16 = 3;
const STATISTICS: i16 = 12;
const MAX_EXACT: i16 = 7;
const MIN_EXACT: i16 = 8;

type Thrift<T> = Result<T, FastPageError>;

fn malformed<T>(what: &str) -> Thrift<T> {
    Err(FastPageError::Invalid(format!(
        "Malformed Parquet footer: {what}"
    )))
}

/// Visits the fields of a Thrift Compact struct. `visit` returns whether it consumed the
/// value; other values are skipped.
fn fields(
    data: &[u8],
    pos: &mut usize,
    depth: u8,
    mut visit: impl FnMut(&[u8], &mut usize, i16, u8) -> Thrift<bool>,
) -> Thrift<()> {
    let mut last = 0;
    loop {
        let (kind, id) = read_thrift_field_header(data, pos, last)?;
        if kind == 0 {
            return Ok(());
        }
        if !visit(data, pos, id, kind)? {
            skip_thrift_value(data, pos, kind, depth)?;
        }
        last = id;
    }
}

/// Reads a Thrift Compact list header and returns its element count.
fn list_of_structs(data: &[u8], pos: &mut usize) -> Thrift<usize> {
    let Some(&header) = data.get(*pos) else {
        return malformed("truncated list");
    };
    *pos += 1;
    if header & 0x0F != STRUCT {
        return malformed("list of non-structs");
    }
    let count = match header >> 4 {
        15 => usize::try_from(read_thrift_varint_u64(data, pos)?)
            .map_err(|_| FastPageError::Invalid("Thrift list length overflow".into()))?,
        n => usize::from(n),
    };
    // Every struct occupies at least its STOP byte.
    if count > data.len() - *pos {
        return malformed("truncated list");
    }
    Ok(count)
}

/// A Compact boolean field carries its value in the field type.
fn boolean(kind: u8) -> Thrift<bool> {
    match kind {
        BOOL_TRUE => Ok(true),
        BOOL_FALSE => Ok(false),
        _ => malformed("non-boolean exactness flag"),
    }
}

fn statistics_bits(data: &[u8], pos: &mut usize) -> Thrift<u8> {
    let (mut bits, mut seen) = (0, 0);
    fields(data, pos, 5, |_, _, id, kind| {
        let bit = match id {
            MIN_EXACT => MIN_BIT,
            MAX_EXACT => MAX_BIT,
            _ => return Ok(false),
        };
        // A repeated flag could contradict itself.
        if seen & bit != 0 {
            return malformed("repeated exactness flag");
        }
        seen |= bit;
        if boolean(kind)? {
            bits |= bit;
        }
        Ok(true)
    })?;
    Ok(bits)
}

fn chunk_bits(data: &[u8], pos: &mut usize) -> Thrift<u8> {
    let mut bits = 0;
    let mut seen_meta = false;
    fields(data, pos, 3, |data, pos, id, kind| {
        if id != META_DATA || kind != STRUCT {
            return Ok(false);
        }
        if std::mem::replace(&mut seen_meta, true) {
            return malformed("repeated column chunk meta_data");
        }
        let mut seen_stats = false;
        fields(data, pos, 4, |data, pos, id, kind| {
            if id != STATISTICS || kind != STRUCT {
                return Ok(false);
            }
            if std::mem::replace(&mut seen_stats, true) {
                return malformed("repeated column statistics");
            }
            bits = statistics_bits(data, pos)?;
            Ok(true)
        })?;
        Ok(true)
    })?;
    Ok(bits)
}

/// Column chunks read between two interrupt checks within a row group.
const CHUNKS_PER_CHECK: usize = 1024;

/// Appends the bits of every column chunk of one row group.
fn row_group_bits(
    data: &[u8],
    pos: &mut usize,
    out: &mut Vec<u8>,
    check: &mut dyn FnMut() -> Thrift<()>,
) -> Thrift<()> {
    let mut seen = false;
    fields(data, pos, 2, |data, pos, id, kind| {
        if id != COLUMNS || kind != LIST {
            return Ok(false);
        }
        if std::mem::replace(&mut seen, true) {
            return malformed("repeated column list");
        }
        for column in 0..list_of_structs(data, pos)? {
            if column % CHUNKS_PER_CHECK == CHUNKS_PER_CHECK - 1 {
                check()?;
            }
            out.push(chunk_bits(data, pos)?);
        }
        Ok(true)
    })
}

impl FooterExactness {
    /// Reads the flags from a serialized `FileMetaData`, or `None` when it cannot be read
    /// this way, such as when it is malformed or its column metadata is encrypted.
    pub fn decode(file_metadata: &[u8]) -> Option<Self> {
        match Self::decode_interruptible(file_metadata, &|| Ok::<(), Infallible>(())) {
            Ok(flags) => flags,
            Err(never) => match never {},
        }
    }

    /// [`Self::decode`], calling `interrupt` before every row group and periodically within
    /// one. Its error ends the decoding and is returned; a malformed footer is `Ok(None)`.
    pub fn decode_interruptible<E>(
        file_metadata: &[u8],
        interrupt: &dyn Fn() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        let mut stopped = None;
        let mut check = || {
            interrupt().map_err(|error| {
                stopped = Some(error);
                FastPageError::Fallback
            })
        };
        let mut pos = 0;
        let mut found = None;
        let walked = fields(file_metadata, &mut pos, 1, |data, pos, id, kind| {
            if id != ROW_GROUPS || kind != LIST {
                return Ok(false);
            }
            if found.is_some() {
                return malformed("repeated row group list");
            }
            let groups = list_of_structs(data, pos)?;
            let mut flags = Vec::new();
            let mut leaves = None;
            for _ in 0..groups {
                check()?;
                let start = flags.len();
                row_group_bits(data, pos, &mut flags, &mut check)?;
                let columns = flags.len() - start;
                if *leaves.get_or_insert(columns) != columns {
                    return malformed("row groups with different column counts");
                }
            }
            found = Some(Self {
                leaves: leaves.unwrap_or(0),
                groups,
                flags: flags.into_boxed_slice(),
            });
            Ok(true)
        });
        if let Some(error) = stopped {
            return Err(error);
        }
        Ok(walked.ok().and(found))
    }

    pub fn row_groups(&self) -> usize {
        self.groups
    }

    /// The flags of leaf column `leaf` in row group `group`.
    pub fn get(&self, group: usize, leaf: usize) -> Option<ExactFlags> {
        if group >= self.groups || leaf >= self.leaves {
            return None;
        }
        let bits = self.flags[group * self.leaves + leaf];
        Some(ExactFlags {
            min: bits & MIN_BIT != 0,
            max: bits & MAX_BIT != 0,
        })
    }
}

/// Whether statistics can prove endpoints of a column of this type. The decoded value
/// type must match the Parquet sort order the writer used: integers, dates, integer-backed
/// timestamps, decimals, strings and binary qualify. Floating bounds omit NaN, and nested
/// values are not ordered by the statistics of their leaves.
pub(crate) fn provable_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

/// One endpoint of a fold. Strings and binary stay borrowed from the footer until the
/// fold finishes, so only the two winners are ever copied.
#[derive(Debug)]
enum Bound<'a> {
    Value(ScalarValue),
    Bytes(&'a [u8]),
}

impl Bound<'_> {
    fn order(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => a.sql_partial_cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    fn payload(&self) -> usize {
        match self {
            Self::Value(_) => 0,
            Self::Bytes(bytes) => bytes.len(),
        }
    }
}

/// The smallest and largest values that the statistics of primitive column chunks prove.
#[derive(Debug)]
pub struct EndpointFold<'a> {
    data_type: DataType,
    best: Option<(Bound<'a>, Bound<'a>)>,
}

impl<'a> EndpointFold<'a> {
    /// A fold for a column of `data_type`, or `None` when no statistics prove its values.
    pub fn new(data_type: &DataType) -> Option<Self> {
        provable_type(data_type).then(|| Self {
            data_type: data_type.clone(),
            best: None,
        })
    }

    /// Adds a chunk of `rows` rows of a primitive column, or returns `false` when its
    /// statistics do not prove its endpoints.
    ///
    /// A bound proves a value only when flagged exact, except that equal bounds over a
    /// chunk with a known non-NULL row enclose that single value.
    pub fn add(
        &mut self,
        chunk: &'a ColumnChunkMetaData,
        rows: u64,
        order: ColumnOrder,
        flags: ExactFlags,
    ) -> bool {
        let Some(bounds) = self.chunk_bounds(chunk, rows, order, flags) else {
            return false;
        };
        // `None` when every row of the chunk is NULL.
        let Some((min, max)) = bounds else {
            return true;
        };
        self.best = match self.best.take() {
            None => Some((min, max)),
            Some((low, high)) => {
                let (Some(below), Some(above)) = (min.order(&low), max.order(&high)) else {
                    return false;
                };
                Some((
                    if below.is_lt() { min } else { low },
                    if above.is_gt() { max } else { high },
                ))
            }
        };
        true
    }

    /// The chunk's proven bounds, `Some(None)` when it holds no non-NULL value.
    fn chunk_bounds(
        &self,
        chunk: &'a ColumnChunkMetaData,
        rows: u64,
        order: ColumnOrder,
        flags: ExactFlags,
    ) -> Option<Option<(Bound<'a>, Bound<'a>)>> {
        let stats = chunk.statistics()?;
        let descr = chunk.column_descr();
        // Flat primitive columns must have exactly one value per row.
        if chunk.num_values() < 0 || chunk.num_values() as u64 != rows {
            return None;
        }
        let nulls = stats.null_count_opt();
        let bounds = (stats.min_bytes_opt(), stats.max_bytes_opt());
        // Required columns cannot contain NULLs; contradictory null_count must decline.
        if descr.max_def_level() == 0 && nulls.is_some_and(|n| n > 0) {
            return None;
        }
        match nulls {
            // More NULLs than rows contradict the chunk itself.
            Some(nulls) if nulls > rows => return None,
            // Every row is NULL, so no bound may describe a value.
            Some(nulls) if nulls == rows => {
                return (bounds.0.is_none() && bounds.1.is_none()).then_some(None);
            }
            _ => {}
        }
        if !is_column_order_compatible(order, descr) {
            return None;
        }
        let encoding = scalar_encoding(descr).ok()?;
        let physical = descr.physical_type();
        let fixed = matches!(physical, PhysicalType::INT32 | PhysicalType::INT64);
        let bytes = matches!(
            physical,
            PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
        );
        let comparable = match &self.data_type {
            DataType::TimestampMicros => {
                fixed
                    && matches!(
                        encoding,
                        None | Some(
                            ScalarEncoding::TimestampMillis | ScalarEncoding::TimestampNanos
                        )
                    )
            }
            DataType::Decimal(..) => (fixed || bytes) && encoding.is_none(),
            DataType::Utf8 | DataType::Binary => bytes && encoding.is_none(),
            _ => fixed && encoding.is_none(),
        };
        if !comparable {
            return None;
        }
        let (low, high) = (bounds.0?, bounds.1?);
        // When at most one non-NULL value can exist, distinct physical bounds contradict the count.
        if rows.saturating_sub(nulls.unwrap_or(0)) < 2 && low != high {
            return None;
        }
        // Validate fixed-width physical lengths and physical integer ordering before conversion
        // (e.g. reversed TimestampNanos bounds that would truncate to the same microsecond).
        if physical == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && (usize::try_from(descr.type_length()).ok() != Some(low.len())
                || usize::try_from(descr.type_length()).ok() != Some(high.len()))
        {
            return None;
        }
        match physical {
            PhysicalType::INT32 => {
                let lo: [u8; 4] = low.try_into().ok()?;
                let hi: [u8; 4] = high.try_into().ok()?;
                let ordered = if matches!(
                    self.data_type,
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32
                ) {
                    u32::from_le_bytes(lo) <= u32::from_le_bytes(hi)
                } else {
                    i32::from_le_bytes(lo) <= i32::from_le_bytes(hi)
                };
                if !ordered {
                    return None;
                }
            }
            PhysicalType::INT64 => {
                let lo: [u8; 8] = low.try_into().ok()?;
                let hi: [u8; 8] = high.try_into().ok()?;
                let ordered = if matches!(self.data_type, DataType::UInt64) {
                    u64::from_le_bytes(lo) <= u64::from_le_bytes(hi)
                } else {
                    i64::from_le_bytes(lo) <= i64::from_le_bytes(hi)
                };
                if !ordered {
                    return None;
                }
            }
            _ => {}
        }
        let singleton = low == high && nulls.is_some_and(|nulls| nulls < rows);
        if !singleton && !(flags.min && flags.max) {
            return None;
        }
        let (min, max) = match &self.data_type {
            DataType::Utf8 | DataType::Binary => {
                // Legacy byte array bounds used a signed order.
                if stats.is_min_max_deprecated() {
                    return None;
                }
                let valid = |bytes: &[u8]| match self.data_type {
                    DataType::Utf8 => std::str::from_utf8(bytes).is_ok(),
                    _ => true,
                };
                if !valid(low) || !valid(high) {
                    return None;
                }
                (Bound::Bytes(low), Bound::Bytes(high))
            }
            _ => (
                Bound::Value(stats_bytes_to_scalar(stats, true, &self.data_type, descr)?),
                Bound::Value(stats_bytes_to_scalar(stats, false, &self.data_type, descr)?),
            ),
        };
        (min.order(&max)? != Ordering::Greater).then_some(Some((min, max)))
    }

    /// Bytes that [`Self::finish`] copies out of the footer.
    pub fn payload_bytes(&self) -> usize {
        self.best
            .as_ref()
            .map_or(0, |(min, max)| min.payload() + max.payload())
    }

    /// The proven endpoints. Strings and binary are copied only here, after the caller
    /// admitted [`Self::payload_bytes`].
    pub fn finish(self) -> Option<ColumnEndpoints> {
        let Some((min, max)) = self.best else {
            return Some(ColumnEndpoints::NoValue);
        };
        let value = |bound: Bound<'_>| match bound {
            Bound::Value(value) => Some(value),
            Bound::Bytes(bytes) => match self.data_type {
                DataType::Utf8 => std::str::from_utf8(bytes)
                    .ok()
                    .map(|s| ScalarValue::Utf8(s.to_owned())),
                _ => Some(ScalarValue::Binary(bytes.to_vec())),
            },
        };
        Some(ColumnEndpoints::Range {
            min: value(min)?,
            max: value(max)?,
        })
    }
}
