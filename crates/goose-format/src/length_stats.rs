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

//! Persisted exact byte/character length statistics for `Utf8` and `Binary` `.goose` columns.
//!
//! Stored additively at two granularities without breaking `FILE_VERSION = 1` compatibility:
//! - Per-page in `PGI1` TLV stat kind `STAT_KIND_LENGTH_RANGE` (17-byte payload).
//! - Per-column global + per-stripe summary in `GooseFileFooter::extensions` under
//!   [`LENGTH_STATS_EXTENSION_KEY`].

use exn::Result;

use crate::FormatError;
use crate::catalog::Extensions;
use crate::catalog::MergedColumnSummary;
use crate::nested_tree::NestedTree;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::GooseSchema;
use crate::schema::PhysicalType;
use crate::stripe::ArchivedStripeBatch;
use crate::stripe::StripeMeta;

/// Byte length of one serialized [`LengthRange`] record.
pub const LENGTH_RANGE_PAYLOAD_BYTES: usize = 17;

/// Footer extension key storing per-column global and per-stripe [`LengthRange`] summaries.
pub const LENGTH_STATS_EXTENSION_KEY: &str = "goose.length_stats.v1";

const LENGTH_STATS_EXTENSION_VERSION: u8 = 1;
const LENGTH_FLAG_HAS_NON_NULL: u8 = 1 << 0;
const LENGTH_FLAG_ALL_ASCII: u8 = 1 << 1;
const LENGTH_FLAG_EXACT: u8 = 1 << 2;
const LENGTH_FLAGS_MASK: u8 = LENGTH_FLAG_HAS_NON_NULL | LENGTH_FLAG_ALL_ASCII | LENGTH_FLAG_EXACT;

/// Counts UTF-8 continuation bytes (`0b10xxxxxx`) in `bytes` (0 for ASCII).
#[inline]
pub(crate) fn utf8_continuation_bytes(bytes: &[u8]) -> u32 {
    if bytes.is_ascii() {
        return 0;
    }
    bytes.iter().filter(|&&b| (b & 0xC0) == 0x80).count() as u32
}

/// Returns `true` when `field` is a `Utf8` or `Binary` column eligible for persisted length stats.
/// `Variant` and future nested types are explicitly excluded.
#[inline]
fn field_supports_length_stats(field: &GooseField) -> bool {
    field.physical_type == PhysicalType::Binary
        && matches!(
            field.logical_type,
            GooseLogicalType::Utf8 | GooseLogicalType::None
        )
}

#[inline]
fn field_accepts_length_stats_decode(field: &GooseField) -> bool {
    field_supports_length_stats(field)
        || (field.physical_type == PhysicalType::Binary
            && matches!(field.logical_type, GooseLogicalType::Extension { .. }))
}

/// Exact or bounded byte and character length range over a page, stripe, or file of a `Utf8` or
/// `Binary` column.
///
/// For `Binary`, character lengths equal byte lengths and `all_ascii` is `false`.
/// When `has_non_null` is `false`, all four length bounds are `0` and the range acts as the
/// neutral identity element under [`Self::merge`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LengthRange {
    pub min_byte_len: u32,
    pub max_byte_len: u32,
    pub min_char_len: u32,
    pub max_char_len: u32,
    pub has_non_null: bool,
    pub all_ascii: bool,
    pub exact: bool,
}

impl LengthRange {
    /// Exact empty / all-null length range (neutral under [`Self::merge`]).
    #[inline]
    pub const fn all_null(is_utf8: bool) -> Self {
        Self {
            min_byte_len: 0,
            max_byte_len: 0,
            min_char_len: 0,
            max_char_len: 0,
            has_non_null: false,
            all_ascii: is_utf8,
            exact: true,
        }
    }

    /// Exact length range for a single non-null value (e.g. a `Constant` page).
    pub(crate) fn from_single_value(bytes: &[u8], is_utf8: bool) -> Result<Self, FormatError> {
        let byte_len = u32::try_from(bytes.len())
            .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
        let all_ascii = is_utf8 && bytes.is_ascii();
        let char_len = if is_utf8 && !all_ascii {
            byte_len.saturating_sub(utf8_continuation_bytes(bytes))
        } else {
            byte_len
        };
        Ok(Self {
            min_byte_len: byte_len,
            max_byte_len: byte_len,
            min_char_len: char_len,
            max_char_len: char_len,
            has_non_null: true,
            all_ascii,
            exact: true,
        })
    }

    /// Exact length range for a non-empty set of values with precomputed bounds.
    #[inline]
    pub const fn from_bounds(
        min_byte_len: u32,
        max_byte_len: u32,
        min_char_len: u32,
        max_char_len: u32,
        all_ascii: bool,
    ) -> Self {
        Self {
            min_byte_len,
            max_byte_len,
            min_char_len,
            max_char_len,
            has_non_null: true,
            all_ascii,
            exact: true,
        }
    }

    /// Merges two length ranges across pages, stripes, or files.
    ///
    /// All-null/empty ranges are neutral and never widen non-null bounds. Exactness is preserved
    /// only when both inputs are exact.
    #[inline]
    pub const fn merge(self, other: Self) -> Self {
        let exact = self.exact && other.exact;
        match (self.has_non_null, other.has_non_null) {
            (false, false) => Self {
                min_byte_len: 0,
                max_byte_len: 0,
                min_char_len: 0,
                max_char_len: 0,
                has_non_null: false,
                all_ascii: self.all_ascii && other.all_ascii,
                exact,
            },
            (false, true) => Self { exact, ..other },
            (true, false) => Self { exact, ..self },
            (true, true) => Self {
                min_byte_len: if self.min_byte_len < other.min_byte_len {
                    self.min_byte_len
                } else {
                    other.min_byte_len
                },
                max_byte_len: if self.max_byte_len > other.max_byte_len {
                    self.max_byte_len
                } else {
                    other.max_byte_len
                },
                min_char_len: if self.min_char_len < other.min_char_len {
                    self.min_char_len
                } else {
                    other.min_char_len
                },
                max_char_len: if self.max_char_len > other.max_char_len {
                    self.max_char_len
                } else {
                    other.max_char_len
                },
                has_non_null: true,
                all_ascii: self.all_ascii && other.all_ascii,
                exact,
            },
        }
    }

    /// Encodes the 17-byte little-endian payload into `out`.
    pub fn encode_payload(&self, out: &mut Vec<u8>) {
        let mut flags = 0u8;
        if self.has_non_null {
            flags |= LENGTH_FLAG_HAS_NON_NULL;
        }
        if self.all_ascii {
            flags |= LENGTH_FLAG_ALL_ASCII;
        }
        if self.exact {
            flags |= LENGTH_FLAG_EXACT;
        }
        out.push(flags);
        out.extend_from_slice(&self.min_byte_len.to_le_bytes());
        out.extend_from_slice(&self.max_byte_len.to_le_bytes());
        out.extend_from_slice(&self.min_char_len.to_le_bytes());
        out.extend_from_slice(&self.max_char_len.to_le_bytes());
    }

    /// Decodes and validates a 17-byte little-endian length range payload.
    pub fn decode_payload(src: &[u8]) -> Result<Self, FormatError> {
        if src.len() != LENGTH_RANGE_PAYLOAD_BYTES {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose length range payload length"
            ));
        }
        let flags = src[0];
        if flags & !LENGTH_FLAGS_MASK != 0 {
            exn::bail!(FormatError::data_corruption(
                "Invalid reserved flags in Goose length range payload"
            ));
        }
        let has_non_null = (flags & LENGTH_FLAG_HAS_NON_NULL) != 0;
        let all_ascii = (flags & LENGTH_FLAG_ALL_ASCII) != 0;
        let exact = (flags & LENGTH_FLAG_EXACT) != 0;
        let min_byte_len = u32::from_le_bytes(src[1..5].try_into().unwrap());
        let max_byte_len = u32::from_le_bytes(src[5..9].try_into().unwrap());
        let min_char_len = u32::from_le_bytes(src[9..13].try_into().unwrap());
        let max_char_len = u32::from_le_bytes(src[13..17].try_into().unwrap());
        if !has_non_null {
            if min_byte_len != 0 || max_byte_len != 0 || min_char_len != 0 || max_char_len != 0 {
                exn::bail!(FormatError::data_corruption(
                    "Non-zero length bounds on all-null Goose length range"
                ));
            }
        } else if min_byte_len > max_byte_len
            || min_char_len > max_char_len
            || min_char_len > min_byte_len
            || max_char_len > max_byte_len
            || (all_ascii && (min_char_len != min_byte_len || max_char_len != max_byte_len))
        {
            exn::bail!(FormatError::data_corruption(
                "Inconsistent Goose length range bounds"
            ));
        }
        Ok(Self {
            min_byte_len,
            max_byte_len,
            min_char_len,
            max_char_len,
            has_non_null,
            all_ascii,
            exact,
        })
    }
}

/// Tri-state table-level length summary merged across stripes and files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MergedLengthStats {
    /// No stripes or files have contributed yet.
    #[default]
    Unset,
    /// Every contributing stripe/file reported a valid [`LengthRange`].
    Known(LengthRange),
    /// At least one contributing stripe/file lacked length stats (e.g. an older file or a
    /// non-string/binary column), so merged length stats are unknown.
    Unknown,
}

impl MergedLengthStats {
    #[inline]
    pub const fn known(&self) -> Option<LengthRange> {
        match *self {
            Self::Known(r) => Some(r),
            Self::Unset | Self::Unknown => None,
        }
    }

    pub(crate) fn merge_from(&mut self, other: &Self) {
        match (*self, *other) {
            (Self::Unknown, _) | (_, Self::Unset) => {}
            (_, Self::Unknown) => *self = Self::Unknown,
            (Self::Unset, Self::Known(r)) => *self = Self::Known(r),
            (Self::Known(a), Self::Known(b)) => *self = Self::Known(a.merge(b)),
        }
    }

    pub(crate) fn record_stripe(&mut self, range: Option<LengthRange>) {
        match (*self, range) {
            (Self::Unknown, _) => {}
            (_, None) => *self = Self::Unknown,
            (Self::Unset, Some(r)) => *self = Self::Known(r),
            (Self::Known(a), Some(b)) => *self = Self::Known(a.merge(b)),
        }
    }
}

/// Serializes per-column global and per-stripe length ranges for `GooseFileFooter::extensions`.
/// Returns `None` when no column in `schema` carries persisted length stats.
pub(crate) fn encode_length_stats_extension(
    schema: &GooseSchema,
    stripes: &[StripeMeta],
    summaries: &[MergedColumnSummary],
) -> Option<Vec<u8>> {
    let mut cols: Vec<(u32, LengthRange, Vec<LengthRange>)> = Vec::new();
    for (col_idx, field) in schema.fields.iter().enumerate() {
        if !field_supports_length_stats(field) {
            continue;
        }
        let is_utf8 = field.logical_type == GooseLogicalType::Utf8;
        let global = if stripes.is_empty() {
            match summaries.get(col_idx).map(|s| s.length_range) {
                Some(MergedLengthStats::Known(r)) => r,
                Some(MergedLengthStats::Unset) => LengthRange::all_null(is_utf8),
                Some(MergedLengthStats::Unknown) | None => continue,
            }
        } else {
            match summaries.get(col_idx).and_then(|s| s.length_range.known()) {
                Some(r) => r,
                None => continue,
            }
        };
        let mut stripe_ranges = Vec::with_capacity(stripes.len());
        let mut all_present = true;
        for stripe in stripes {
            match stripe.columns.get(col_idx).and_then(|c| c.length_range) {
                Some(r) => stripe_ranges.push(r),
                None => {
                    all_present = false;
                    break;
                }
            }
        }
        if !all_present {
            continue;
        }
        cols.push((col_idx as u32, global, stripe_ranges));
    }
    if cols.is_empty() {
        return None;
    }
    let stripe_count = stripes.len() as u32;
    let est = 5 + cols.len()
        * (4 + LENGTH_RANGE_PAYLOAD_BYTES + 4 + stripes.len() * LENGTH_RANGE_PAYLOAD_BYTES);
    let mut out = Vec::with_capacity(est);
    out.push(LENGTH_STATS_EXTENSION_VERSION);
    out.extend_from_slice(&(cols.len() as u32).to_le_bytes());
    for (col_idx, global, stripe_ranges) in cols {
        out.extend_from_slice(&col_idx.to_le_bytes());
        global.encode_payload(&mut out);
        out.extend_from_slice(&stripe_count.to_le_bytes());
        for sr in stripe_ranges {
            sr.encode_payload(&mut out);
        }
    }
    Some(out)
}

/// Decodes and validates `LENGTH_STATS_EXTENSION_KEY` from footer `extensions`, populating
/// `summaries[col_idx].length_range` and returning per-column per-stripe length ranges indexed by
/// `[col_idx][footer_stripe_pos]`.
pub(crate) fn decode_length_stats_extension(
    extensions: &Extensions,
    schema: &GooseSchema,
    stripes: &ArchivedStripeBatch,
    total_rows: u64,
    nested_tree: Option<&NestedTree>,
    summaries: &mut [MergedColumnSummary],
) -> Result<Vec<Option<Vec<LengthRange>>>, FormatError> {
    let mut payload: Option<&[u8]> = None;
    for (k, v) in extensions {
        if k == LENGTH_STATS_EXTENSION_KEY {
            if payload.is_some() {
                exn::bail!(FormatError::data_corruption(
                    "Duplicate Goose length stats footer extension"
                ));
            }
            payload = Some(v.as_slice());
        }
    }
    for s in summaries.iter_mut() {
        s.length_range = MergedLengthStats::Unknown;
    }
    let mut per_col_stripes: Vec<Option<Vec<LengthRange>>> = vec![None; schema.len()];
    let Some(src) = payload else {
        return Ok(per_col_stripes);
    };
    let mut pos = 0usize;
    let read_exact = |pos: &mut usize, n: usize| -> Result<&[u8], FormatError> {
        let end = pos
            .checked_add(n)
            .filter(|&e| e <= src.len())
            .ok_or_else(|| {
                FormatError::data_corruption("Truncated Goose length stats footer extension")
            })?;
        let slice = &src[*pos..end];
        *pos = end;
        Ok(slice)
    };
    let version = read_exact(&mut pos, 1)?[0];
    if version != LENGTH_STATS_EXTENSION_VERSION {
        exn::bail!(FormatError::data_corruption(format!(
            "Unsupported Goose length stats extension version {version}"
        )));
    }
    let col_count = u32::from_le_bytes(read_exact(&mut pos, 4)?.try_into().unwrap()) as usize;
    if col_count > schema.len() {
        exn::bail!(FormatError::data_corruption(
            "Goose length stats column count exceeds schema width"
        ));
    }
    let expected_stripes = stripes.stripe_ids.len();
    let mut prev_col: Option<usize> = None;
    for _ in 0..col_count {
        let col_idx = u32::from_le_bytes(read_exact(&mut pos, 4)?.try_into().unwrap()) as usize;
        if col_idx >= schema.len() || prev_col.is_some_and(|prev| col_idx <= prev) {
            exn::bail!(FormatError::data_corruption(
                "Invalid or unsorted column index in Goose length stats extension"
            ));
        }
        prev_col = Some(col_idx);
        let field = &schema.fields[col_idx];
        if !field_accepts_length_stats_decode(field) {
            exn::bail!(FormatError::data_corruption(
                "Goose length stats extension references unsupported column type"
            ));
        }
        let global =
            LengthRange::decode_payload(read_exact(&mut pos, LENGTH_RANGE_PAYLOAD_BYTES)?)?;
        let is_varlen = nested_tree.is_some_and(|t| t.is_variable_length_descendant(col_idx));
        if !is_varlen {
            let expected_non_null = total_rows > summaries[col_idx].null_count;
            if global.has_non_null != expected_non_null {
                exn::bail!(FormatError::data_corruption(
                    "Goose global length stats non-null flag disagrees with summary null_count"
                ));
            }
        }
        let stripe_count =
            u32::from_le_bytes(read_exact(&mut pos, 4)?.try_into().unwrap()) as usize;
        if stripe_count != expected_stripes {
            exn::bail!(FormatError::data_corruption(
                "Goose length stats stripe count mismatch"
            ));
        }
        let mut s_ranges = Vec::with_capacity(stripe_count);
        let mut merged: Option<LengthRange> = None;
        for s_idx in 0..stripe_count {
            let sr =
                LengthRange::decode_payload(read_exact(&mut pos, LENGTH_RANGE_PAYLOAD_BYTES)?)?;
            if !is_varlen {
                let chunk_idx = col_idx * expected_stripes + s_idx;
                let stripe_rows = stripes.stripe_rows[s_idx].to_native();
                let chunk_nulls = stripes.null_count[chunk_idx].to_native();
                if sr.has_non_null != (stripe_rows > chunk_nulls) {
                    exn::bail!(FormatError::data_corruption(
                        "Goose stripe length stats non-null flag disagrees with stripe null_count"
                    ));
                }
            }
            merged = Some(match merged {
                None => sr,
                Some(acc) => acc.merge(sr),
            });
            s_ranges.push(sr);
        }
        if global.exact {
            if let Some(m) = merged {
                if m != global {
                    exn::bail!(FormatError::data_corruption(
                        "Goose global length stats disagree with merged stripe length stats"
                    ));
                }
            } else if global.has_non_null {
                exn::bail!(FormatError::data_corruption(
                    "Non-empty Goose length stats on zero-stripe file"
                ));
            }
        }
        summaries[col_idx].length_range = MergedLengthStats::Known(global);
        per_col_stripes[col_idx] = Some(s_ranges);
    }
    if pos != src.len() {
        exn::bail!(FormatError::data_corruption(
            "Trailing bytes in Goose length stats footer extension"
        ));
    }
    Ok(per_col_stripes)
}
