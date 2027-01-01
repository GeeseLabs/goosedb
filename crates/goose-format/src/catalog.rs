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

//! Metadata, stripe/column views, and table summaries for `.goose` files (`FILE_VERSION = 1`).
use std::collections::BTreeMap;

use bytes::Bytes;
use exn::Result;
use rkyv::rancor::Error;

use crate::FormatError;
use crate::encoding::CodecChoice;
use crate::encoding::EncodingChoice;
use crate::length_stats::MergedLengthStats;
use crate::nested_tree::NestedTree;
use crate::paged;
use crate::paged::PagedColumnMeta;
use crate::schema::FormatScalar;
use crate::schema::GooseField;
use crate::schema::GooseSchema;
use crate::schema::MAX_SCALAR_BYTES_LEN;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::decode_scalar_bound;
use crate::schema::encode_scalar_bound;
use crate::skip_index::MAX_BLOOM_FILTER_BYTES;
use crate::skip_index::MAX_PAGE_DICT_MASK_BYTES;
use crate::stripe;
use crate::stripe::ArchivedDistinctKind;
use crate::stripe::ArchivedScalarPool;
use crate::stripe::ArchivedStreamSpan;
use crate::stripe::ArchivedStripeBatch;
use crate::stripe::BlockSpan;
use crate::stripe::ColumnChunkMeta;
use crate::stripe::DistinctCount;
use crate::stripe::DistinctKind;
use crate::stripe::MAX_STRIPE_ROWS;
use crate::stripe::STREAM_FLAG_ADVISORY;
use crate::stripe::STREAM_FLAG_REQUIRED;
use crate::stripe::ScalarPool;
use crate::stripe::StreamKind;
use crate::stripe::StreamSpan;
use crate::stripe::StripeBatch;
use crate::stripe::StripeMeta;
use crate::stripe::StripeOptions;
use crate::stripe::StripeSizing;

/// Compression/encoding effort profile persisted inside `.goose` file footers.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum EncoderProfile {
    FastQuery,
    #[default]
    Balanced,
    CompactArchive,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnWriteOptions {
    pub encoding: Option<String>,
    pub compression: Option<String>,
}

#[derive(
    rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, Default, PartialEq, Eq,
)]
pub struct WriteOptions {
    pub profile: EncoderProfile,
    #[rkyv(with = rkyv::with::AsVec)]
    pub column_options: BTreeMap<String, ColumnWriteOptions>,
    pub compression: Option<String>,
    pub target_stripe_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub stripe_rows: Option<usize>,
    pub page_rows: Option<usize>,
}

impl WriteOptions {
    /// Validates these write options against `schema` without producing internal stripe options.
    pub fn validate(&self, schema: &GooseSchema) -> Result<(), FormatError> {
        self.prepare(schema).map(|_| ())
    }

    /// Validates these write options against `schema`.
    pub fn validate_for_schema(&self, schema: &GooseSchema) -> Result<(), FormatError> {
        self.validate(schema)
    }

    pub fn prepare(&self, schema: &GooseSchema) -> Result<StripeOptions, FormatError> {
        fn dimension(value: u64, key: &str) -> Result<usize, FormatError> {
            usize::try_from(value)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    FormatError::invalid_input(format!(
                        "Goose {key} must be a positive addressable size"
                    ))
                    .into()
                })
        }
        let mut sizing = StripeSizing::default().with_exact_rows(self.stripe_rows)?;
        if let Some(value) = self.target_stripe_bytes {
            sizing.target_stripe_bytes = dimension(value, "target_stripe_bytes")?;
        }
        if let Some(value) = self.target_column_chunk_bytes {
            sizing.target_column_chunk_bytes = dimension(value, "target_column_chunk_bytes")?;
        }
        let codec = CodecChoice::parse(self.compression.as_deref())?;
        let mut column_options = BTreeMap::new();
        for (name, opts) in &self.column_options {
            if opts.encoding.is_none() && opts.compression.is_none() {
                exn::bail!(FormatError::invalid_input(format!(
                    "Goose column '{name}' requires an encoding or compression option"
                )));
            }
            let field = schema
                .fields
                .iter()
                .find(|field| &field.name == name)
                .ok_or_else(|| {
                    FormatError::invalid_input(format!("Unknown Goose column '{name}'"))
                })?;
            let encoding = EncodingChoice::parse(opts.encoding.as_deref())?;
            if !encoding.compatible(field) {
                exn::bail!(FormatError::invalid_input(format!(
                    "Goose encoding {encoding:?} is incompatible with column '{name}' ({})",
                    field.type_name()
                )));
            }
            let compression = match &opts.compression {
                Some(value) => CodecChoice::parse(Some(value))?,
                None => codec,
            };
            column_options.insert(name.clone(), (encoding, compression));
        }
        let page_rows = match self.page_rows {
            Some(n) if (1..=stripe::MAX_STRIPE_ROWS).contains(&n) => n,
            Some(_) => exn::bail!(FormatError::invalid_input(
                "Goose page_rows must be between 1 and 1048576"
            )),
            None => paged::PAGE_ROWS,
        };
        Ok(StripeOptions {
            profile: self.profile,
            codec,
            column_options,
            sizing,
            page_rows,
        })
    }
}

pub(crate) mod internal_types {
    pub type Extensions = Vec<(String, Vec<u8>)>;

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    #[rkyv(derive(Debug))]
    pub struct TableColumnSummary {
        pub null_count: u64,
        pub storage_bytes: u64,
        pub logical_bytes: u64,
        pub min_scalar: Vec<u8>,
        pub max_scalar: Vec<u8>,
        pub hll_registers: Vec<u8>,
        pub exact_distinct: Option<u64>,
    }
}

pub(crate) use internal_types::ArchivedTableColumnSummary;
pub(crate) use internal_types::Extensions;
pub(crate) use internal_types::TableColumnSummary;

pub(crate) const MAX_STRIPES: usize = 1_048_576;
pub(crate) const MAX_FIELDS: usize = 131_072;

pub(crate) fn invalid_archive(e: Error) -> FormatError {
    FormatError::data_corruption(format!("Invalid Goose footer archive: {e}"))
}

fn scalar_exceeds_bound_len(v: &FormatScalar) -> bool {
    match v {
        FormatScalar::Utf8(s) => s.len() > MAX_SCALAR_BYTES_LEN,
        FormatScalar::Binary(b) => b.len() > MAX_SCALAR_BYTES_LEN,
        _ => false,
    }
}

/// Tri-state table-level bound merged across stripes. Prevents the illegal combination of a
/// present bound alongside an incomplete flag.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum SummaryBound {
    /// No non-null values observed yet.
    #[default]
    Unset,
    /// Every non-null stripe contributed a valid bound and this is their extremum.
    Known(FormatScalar),
    /// At least one non-all-null stripe lacked a valid bound (e.g. NaN float, Variant, or
    /// truncated string upper bound), so the merged extremum is unknown.
    Incomplete,
}

impl SummaryBound {
    #[inline]
    pub fn known(&self) -> Option<&FormatScalar> {
        match self {
            Self::Known(v) => Some(v),
            Self::Unset | Self::Incomplete => None,
        }
    }

    fn from_archived(bound: Option<FormatScalar>, has_non_null: bool) -> Self {
        match bound {
            Some(v) => Self::Known(v),
            None if has_non_null => Self::Incomplete,
            None => Self::Unset,
        }
    }

    fn merge_min(&mut self, other: &Self) {
        match (&*self, other) {
            (Self::Incomplete, _) | (_, Self::Unset) => {}
            (_, Self::Incomplete) => *self = Self::Incomplete,
            (Self::Unset, Self::Known(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Self::Known(b)) => {
                if b.partial_cmp_bound(a).is_some_and(|o| o.is_lt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }

    fn merge_max(&mut self, other: &Self) {
        match (&*self, other) {
            (Self::Incomplete, _) | (_, Self::Unset) => {}
            (_, Self::Incomplete) => *self = Self::Incomplete,
            (Self::Unset, Self::Known(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Self::Known(b)) => {
                if b.partial_cmp_bound(a).is_some_and(|o| o.is_gt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }

    fn record_min(&mut self, value: Option<&FormatScalar>) {
        match (&*self, value) {
            (Self::Incomplete, _) => {}
            (_, None) => *self = Self::Incomplete,
            (Self::Unset, Some(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Some(b)) => {
                if b.partial_cmp_bound(a).is_some_and(|o| o.is_lt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }

    fn record_max(&mut self, value: Option<&FormatScalar>) {
        match (&*self, value) {
            (Self::Incomplete, _) => {}
            (_, None) => *self = Self::Incomplete,
            (Self::Unset, Some(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Some(b)) => {
                if b.partial_cmp_bound(a).is_some_and(|o| o.is_gt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }
}

/// Pre-aggregated table-level column summary, merged across stripes and files.
#[derive(Clone, Debug, Default)]
pub struct MergedColumnSummary {
    pub null_count: u64,
    pub storage_bytes: u64,
    pub logical_bytes: u64,
    pub min: SummaryBound,
    pub max: SummaryBound,
    /// True if at least one non-null value exists across merged stripes.
    pub has_non_null: bool,
    pub hll: Option<TableHll>,
    pub exact_distinct: Option<u64>,
    pub recorded_stripes: u32,
    pub length_range: MergedLengthStats,
}

impl MergedColumnSummary {
    #[inline]
    pub fn min_value(&self) -> Option<&FormatScalar> {
        self.min.known()
    }

    #[inline]
    pub fn max_value(&self) -> Option<&FormatScalar> {
        self.max.known()
    }

    fn recompute_exact_distinct(&mut self) {
        self.exact_distinct = if !self.has_non_null {
            Some(0)
        } else {
            match (&self.min, &self.max) {
                (SummaryBound::Known(lo), SummaryBound::Known(hi))
                    if !lo.is_float() && !scalar_exceeds_bound_len(lo) && lo == hi =>
                {
                    Some(1)
                }
                _ => None,
            }
        };
    }

    fn from_archive(
        s: &ArchivedTableColumnSummary,
        field: &GooseField,
        total_rows: u64,
        allow_varlen_rows: bool,
    ) -> Result<Self, FormatError> {
        let null_count = s.null_count.to_native();
        if !allow_varlen_rows && null_count > total_rows {
            exn::bail!(FormatError::data_corruption(
                "Goose table column summary null_count exceeds total_rows"
            ));
        }
        let min = decode_bound(&s.min_scalar, false)?;
        let max = decode_bound(&s.max_scalar, true)?;
        let has_non_null = if allow_varlen_rows {
            min.is_some()
                || max.is_some()
                || s.exact_distinct.as_ref().is_some_and(|v| v.to_native() > 0)
                || !s.hll_registers.is_empty()
                || (s.logical_bytes.to_native() > 0 && null_count == 0)
        } else {
            total_rows > null_count
        };
        validate_minmax_bounds(min.as_ref(), max.as_ref(), field)?;
        let hll = TableHll::from_registers(&s.hll_registers);
        let exact_distinct = s
            .exact_distinct
            .as_ref()
            .map(|v| v.to_native())
            .filter(|&v| v != 0 || !has_non_null);
        Ok(Self {
            null_count,
            storage_bytes: s.storage_bytes.to_native(),
            logical_bytes: s.logical_bytes.to_native(),
            min: SummaryBound::from_archived(min, has_non_null),
            max: SummaryBound::from_archived(max, has_non_null),
            has_non_null,
            hll,
            exact_distinct,
            recorded_stripes: if total_rows > 0 { 1 } else { 0 },
            length_range: MergedLengthStats::Unknown,
        })
    }

    pub fn merge_from(&mut self, other: &Self) {
        let self_was_empty =
            !self.has_non_null && self.null_count == 0 && self.recorded_stripes == 0;
        let other_was_empty =
            !other.has_non_null && other.null_count == 0 && other.recorded_stripes == 0;
        self.null_count = self.null_count.saturating_add(other.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(other.storage_bytes);
        self.logical_bytes = self.logical_bytes.saturating_add(other.logical_bytes);
        self.has_non_null |= other.has_non_null;
        self.recorded_stripes = self.recorded_stripes.saturating_add(other.recorded_stripes);
        self.min.merge_min(&other.min);
        self.max.merge_max(&other.max);
        self.length_range.merge_from(&other.length_range);
        if let Some(other_hll) = &other.hll {
            match &mut self.hll {
                Some(h) => h.merge_slice(&other_hll.regs),
                None => self.hll = Some(other_hll.clone()),
            }
        }
        if self_was_empty {
            self.exact_distinct = other.exact_distinct;
        } else if !other_was_empty {
            self.recompute_exact_distinct();
        }
    }

    pub fn record_stripe_col(
        &mut self,
        col: &ColumnChunkMeta,
        stripe_rows: u64,
        hll_regs: Option<&[u8]>,
    ) {
        let first_stripe = self.recorded_stripes == 0;
        self.recorded_stripes = self.recorded_stripes.saturating_add(1);
        self.null_count = self.null_count.saturating_add(col.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(col.storage_bytes());
        self.logical_bytes = self.logical_bytes.saturating_add(col.logical_bytes);
        let stripe_has_non_null = stripe_rows > col.null_count;
        self.has_non_null |= stripe_has_non_null;
        if stripe_has_non_null {
            self.min.record_min(col.min.as_ref());
            self.max.record_max(col.max.as_ref());
        }
        self.length_range.record_stripe(col.length_range);
        if let Some(regs) = hll_regs {
            match &mut self.hll {
                Some(h) => h.merge_slice(regs),
                None => self.hll = TableHll::from_registers(regs),
            }
        }
        if first_stripe
            && let Some(DistinctCount::Exact(v)) = col.distinct_count
            && (v > 0 || !stripe_has_non_null)
        {
            self.exact_distinct = Some(v);
            return;
        }
        self.recompute_exact_distinct();
    }

    pub(crate) fn encode(&self) -> Result<TableColumnSummary, FormatError> {
        Ok(TableColumnSummary {
            null_count: self.null_count,
            storage_bytes: self.storage_bytes,
            logical_bytes: self.logical_bytes,
            min_scalar: self
                .min
                .known()
                .map(|v| encode_scalar_bound(v, false))
                .transpose()?
                .unwrap_or_default(),
            max_scalar: self
                .max
                .known()
                .map(|v| encode_scalar_bound(v, true))
                .transpose()?
                .unwrap_or_default(),
            hll_registers: self
                .hll
                .as_ref()
                .filter(|h| !h.is_empty())
                .map(|h| h.regs.to_vec())
                .unwrap_or_default(),
            exact_distinct: self.exact_distinct,
        })
    }
}

fn decode_bound(bytes: &[u8], upper: bool) -> Result<Option<FormatScalar>, FormatError> {
    if bytes.len() > MAX_SCALAR_BYTES_LEN + 1 {
        exn::bail!(FormatError::data_corruption("Oversized Goose scalar bound"));
    }
    decode_scalar_bound(bytes, upper)
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SortKey {
    pub field_id: u32,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy)]
pub struct StripeView<'a> {
    batch: &'a ArchivedStripeBatch,
    num_stripes: usize,
    stripe_idx: usize,
    num_columns: usize,
    pub data_start: u64,
    pub committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> StripeView<'a> {
    pub(crate) fn new(
        batch: &'a ArchivedStripeBatch,
        stripe_idx: usize,
        data_start: u64,
        committed_end: u64,
        ordered_skip_indexes: bool,
    ) -> Result<Self, FormatError> {
        let num_stripes = batch.stripe_ids.len();
        if stripe_idx >= num_stripes {
            exn::bail!(FormatError::data_corruption(
                "Goose stripe index out of bounds"
            ));
        }
        Ok(Self {
            batch,
            num_stripes,
            stripe_idx,
            num_columns: batch.num_columns.to_native() as usize,
            data_start,
            committed_end,
            ordered_skip_indexes,
        })
    }

    #[inline]
    pub fn stripe_id(&self) -> u64 {
        self.batch.stripe_ids[self.stripe_idx].to_native()
    }

    pub fn num_rows(&self) -> u64 {
        self.batch.stripe_rows[self.stripe_idx].to_native()
    }
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.num_columns
    }

    pub fn column(&self, col_idx: usize) -> Result<ColumnChunkView<'a>, FormatError> {
        if col_idx >= self.num_columns {
            exn::bail!(FormatError::data_corruption(
                "Goose column index out of stripe bounds"
            ));
        }
        let chunk_idx = col_idx
            .checked_mul(self.num_stripes)
            .and_then(|v| v.checked_add(self.stripe_idx))
            .ok_or_else(|| FormatError::data_corruption("Goose chunk index overflow"))?;
        Ok(ColumnChunkView {
            batch: self.batch,
            chunk_idx,
            stripe_rows: self.num_rows(),
            data_start: self.data_start,
            committed_end: self.committed_end,
            ordered_skip_indexes: self.ordered_skip_indexes,
        })
    }

    pub fn validate_for_schema(&self, schema: &GooseSchema) -> Result<(), FormatError> {
        self.validate_for_schema_with_tree(schema, None)
    }

    pub fn validate_for_schema_with_tree(
        &self,
        schema: &GooseSchema,
        tree: Option<&NestedTree>,
    ) -> Result<(), FormatError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose stripe dimensions"
            ));
        }
        for (idx, field) in schema.fields.iter().enumerate() {
            let col = self.column(idx)?;
            let varlen = tree.is_some_and(|t| t.is_variable_length_descendant(idx));
            col.validate_for_field_with_varlen(field, varlen)?;
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn to_owned_meta(self, schema: &GooseSchema) -> Result<StripeMeta, FormatError> {
        self.to_owned_meta_with_tree(schema, None)
    }

    pub(crate) fn to_owned_meta_with_tree(
        self,
        schema: &GooseSchema,
        tree: Option<&NestedTree>,
    ) -> Result<StripeMeta, FormatError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose stripe dimensions"
            ));
        }
        let mut columns = Vec::with_capacity(schema.len());
        for (idx, field) in schema.fields.iter().enumerate() {
            let cv = self.column(idx)?;
            let varlen = tree.is_some_and(|t| t.is_variable_length_descendant(idx));
            cv.validate_for_field_with_varlen(field, varlen)?;
            columns.push(cv.to_owned_meta_allow_empty(varlen)?);
        }
        Ok(StripeMeta {
            stripe_id: self.stripe_id(),
            num_rows,
            columns,
        })
    }
}

pub(crate) fn batch_skip_indexes_sorted(batch: &ArchivedStripeBatch) -> bool {
    let chunks = batch
        .stripe_ids
        .len()
        .saturating_mul(batch.num_columns.to_native() as usize);
    let mut prev: Option<(u32, u16)> = None;
    batch.streams.iter().all(|s| {
        let idx = s.chunk_idx.to_native();
        let kind = s.kind.to_native();
        (idx as usize) < chunks && prev.replace((idx, kind)).is_none_or(|p| p < (idx, kind))
    })
}

fn find_stream_entry(
    streams: &[ArchivedStreamSpan],
    chunk_idx: u32,
    kind: StreamKind,
    sorted: bool,
) -> Option<&ArchivedStreamSpan> {
    let kind_raw = kind.as_u16();
    if sorted {
        let key = (chunk_idx, kind_raw);
        let idx = streams
            .binary_search_by_key(&key, |s| (s.chunk_idx.to_native(), s.kind.to_native()))
            .ok()?;
        Some(&streams[idx])
    } else {
        streams
            .iter()
            .find(|s| s.chunk_idx.to_native() == chunk_idx && s.kind.to_native() == kind_raw)
    }
}

fn find_required_span(
    streams: &[ArchivedStreamSpan],
    chunk_idx: u32,
    kind: StreamKind,
    sorted: bool,
) -> Option<BlockSpan> {
    let entry = find_stream_entry(streams, chunk_idx, kind, sorted)?;
    ((entry.flags.to_native() & STREAM_FLAG_REQUIRED) != 0).then(|| entry.span.to_native())
}

fn pool_slice(pool: &ArchivedScalarPool, idx: usize) -> Result<&[u8], FormatError> {
    let start = pool.offsets[idx].to_native() as usize;
    let end = pool.offsets[idx + 1].to_native() as usize;
    pool.data.get(start..end).ok_or_else(|| {
        FormatError::data_corruption("Goose scalar pool byte range out of bounds").into()
    })
}

/// Looks up the advisory skip-index span of `chunk_idx` in `streams`. A span that is not stored
/// uncompressed, whose length is outside `1..=max_len`, or that leaves the committed data reads
/// as absent, so a malformed index never fails a scan.
fn advisory_span(
    streams: &[ArchivedStreamSpan],
    chunk_idx: u32,
    kind: StreamKind,
    max_len: usize,
    data_start: u64,
    committed_end: u64,
) -> Option<BlockSpan> {
    let entry = find_stream_entry(streams, chunk_idx, kind, true)?;
    if (entry.flags.to_native() & STREAM_FLAG_ADVISORY) == 0 {
        return None;
    }
    let span = entry.span.to_native();
    let len = span.compressed_len;
    (span.offset >= data_start
        && len == span.uncompressed_len
        && (1..=max_len).contains(&(len as usize))
        && span
            .offset
            .checked_add(u64::from(len))
            .is_some_and(|end| end <= committed_end))
    .then_some(span)
}

#[derive(Clone, Copy)]
pub struct ColumnChunkView<'a> {
    batch: &'a ArchivedStripeBatch,
    chunk_idx: usize,
    stripe_rows: u64,
    data_start: u64,
    committed_end: u64,
    ordered_skip_indexes: bool,
}

impl<'a> ColumnChunkView<'a> {
    #[inline]
    fn chunk_idx_u32(&self) -> u32 {
        self.chunk_idx as u32
    }

    #[inline]
    pub fn uncompressed_len(&self) -> u64 {
        self.batch.uncompressed_len[self.chunk_idx].to_native()
    }
    pub fn logical_bytes(&self) -> u64 {
        self.batch.logical_bytes[self.chunk_idx].to_native()
    }
    pub fn null_count(&self) -> u64 {
        self.batch.null_count[self.chunk_idx].to_native()
    }
    pub fn distinct_count(&self) -> Option<DistinctCount> {
        let value = self.batch.distinct_value[self.chunk_idx].to_native();
        match self.batch.distinct_kind[self.chunk_idx] {
            ArchivedDistinctKind::Exact => Some(DistinctCount::Exact(value)),
            ArchivedDistinctKind::Approximate => Some(DistinctCount::Approximate(value)),
            ArchivedDistinctKind::Unknown => None,
        }
    }

    /// Zone-map bounds for a column of `field`. Bounds of another type, NaN bounds and
    /// `min > max` are rejected so pruning never compares a literal with a misread bound.
    pub fn chunk_stats(&self, field: &GooseField) -> Result<ColumnChunkStats, FormatError> {
        let stats = self.decode_stats()?;
        validate_minmax_bounds(stats.min.as_ref(), stats.max.as_ref(), field)?;
        Ok(stats)
    }

    fn decode_stats(&self) -> Result<ColumnChunkStats, FormatError> {
        let min = decode_bound(pool_slice(&self.batch.min_scalars, self.chunk_idx)?, false)?;
        let max = decode_bound(pool_slice(&self.batch.max_scalars, self.chunk_idx)?, true)?;
        Ok(ColumnChunkStats {
            min,
            max,
            null_count: Some(self.null_count()),
            nan_count: None,
        })
    }

    pub fn storage_bytes(&self) -> u64 {
        let idx = self.chunk_idx_u32();
        let sorted = self.ordered_skip_indexes;
        let mut total = self.batch.paged_data_len[self.chunk_idx]
            .to_native()
            .saturating_add(self.page_index_bytes());
        for kind in [
            StreamKind::Dictionary,
            StreamKind::FsstTable,
            StreamKind::ZstdDict,
            StreamKind::VarlenOffsets,
        ] {
            if let Some(s) = find_required_span(&self.batch.streams, idx, kind, sorted) {
                total = total.saturating_add(u64::from(s.compressed_len));
            }
        }
        if let Some(s) = self.bloom_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.page_dict_mask_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }

    /// Data-area span of this chunk's optional `GOF1` split-stream `VarlenOffsets` block.
    pub fn offsets_span(&self) -> Option<BlockSpan> {
        find_required_span(
            &self.batch.streams,
            self.chunk_idx_u32(),
            StreamKind::VarlenOffsets,
            self.ordered_skip_indexes,
        )
    }

    #[inline]
    pub fn has_offsets(&self) -> bool {
        self.offsets_span().is_some()
    }

    #[inline]
    pub fn has_dict(&self) -> bool {
        find_required_span(
            &self.batch.streams,
            self.chunk_idx_u32(),
            StreamKind::Dictionary,
            self.ordered_skip_indexes,
        )
        .is_some()
    }

    /// Data-area span of this chunk's optional page-level dictionary inverted bitmap. A span with
    /// a length no bitmap can have, or one outside the committed data, reads as absent.
    pub fn page_dict_mask_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            &self.batch.streams,
            self.chunk_idx_u32(),
            StreamKind::PageDictMask,
            MAX_PAGE_DICT_MASK_BYTES,
            self.data_start,
            self.committed_end,
        )
    }

    /// Data-area span of this chunk's optional stripe Bloom filter. A span with a length no
    /// filter can have, or one outside the committed data, reads as absent.
    pub fn bloom_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            &self.batch.streams,
            self.chunk_idx_u32(),
            StreamKind::BloomFilter,
            MAX_BLOOM_FILTER_BYTES,
            self.data_start,
            self.committed_end,
        )
    }

    pub fn page_index_bytes(&self) -> u64 {
        u64::from(
            self.batch.paged_page_index[self.chunk_idx]
                .compressed_len
                .to_native(),
        )
    }

    pub fn paged_meta(&self) -> Result<PagedColumnMeta, FormatError> {
        self.paged_meta_allow_empty(false)
    }

    pub fn paged_meta_allow_empty(
        &self,
        allow_empty: bool,
    ) -> Result<PagedColumnMeta, FormatError> {
        let idx = self.chunk_idx_u32();
        let b = self.batch;
        let i = self.chunk_idx;
        let sorted = self.ordered_skip_indexes;
        let meta = PagedColumnMeta {
            data_offset: b.paged_data_offset[i].to_native(),
            data_len: b.paged_data_len[i].to_native(),
            page_index: b.paged_page_index[i].to_native(),
            dict: find_required_span(&b.streams, idx, StreamKind::Dictionary, sorted),
            fsst: find_required_span(&b.streams, idx, StreamKind::FsstTable, sorted),
            zstd_dict: find_required_span(&b.streams, idx, StreamKind::ZstdDict, sorted),
            offsets: find_required_span(&b.streams, idx, StreamKind::VarlenOffsets, sorted),
            page_count: b.paged_page_count[i].to_native(),
            physical_type: rkyv::deserialize::<PhysicalType, Error>(&b.paged_physical_type[i])
                .map_err(invalid_archive)?,
        };
        meta.validate_range_allow_empty(self.data_start, self.committed_end, allow_empty)?;
        Ok(meta)
    }

    pub fn validate_for_field(&self, field: &GooseField) -> Result<(), FormatError> {
        self.validate_for_field_with_varlen(field, false)
    }

    pub fn validate_for_field_with_varlen(
        &self,
        field: &GooseField,
        allow_varlen_rows: bool,
    ) -> Result<(), FormatError> {
        let null_count = self.null_count();
        if self.stripe_rows == 0
            || self.stripe_rows > MAX_STRIPE_ROWS as u64
            || (!field.nullable && null_count > 0)
        {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        if allow_varlen_rows {
            let p = self.paged_meta_allow_empty(true)?;
            if p.page_count == 0 {
                if self.uncompressed_len() != 0 || null_count != 0 {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid empty nested Goose column chunk"
                    ));
                }
            } else if self.uncompressed_len() == 0 {
                exn::bail!(FormatError::data_corruption(
                    "Invalid Goose column size or nullability"
                ));
            }
            self.chunk_stats(field)?;
            if !field.physical_type_compatible(p.physical_type) {
                exn::bail!(FormatError::data_corruption(format!(
                    "Incompatible Goose physical type {:?} for column '{}'",
                    p.physical_type, field.name
                )));
            }
            return Ok(());
        }
        if self.uncompressed_len() == 0 || null_count > self.stripe_rows {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        let stripe_rows_usize = self.stripe_rows as usize;
        let null_bytes = if null_count > 0 {
            stripe_rows_usize.div_ceil(8)
        } else {
            0
        };
        let minimum = field
            .fixed_bytes(stripe_rows_usize)
            .saturating_add(null_bytes);
        if self.logical_bytes() < minimum as u64 {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose logical column length"
            ));
        }
        self.chunk_stats(field)?;
        let p = self.paged_meta()?;
        if !field.physical_type_compatible(p.physical_type) {
            exn::bail!(FormatError::data_corruption(format!(
                "Incompatible Goose physical type {:?} for column '{}'",
                p.physical_type, field.name
            )));
        }
        Ok(())
    }

    pub fn to_owned_meta(self) -> Result<ColumnChunkMeta, FormatError> {
        self.to_owned_meta_allow_empty(false)
    }

    pub fn to_owned_meta_allow_empty(
        self,
        allow_empty: bool,
    ) -> Result<ColumnChunkMeta, FormatError> {
        let st = self.decode_stats()?;
        let idx = self.chunk_idx_u32();
        let kvs = &self.batch.chunk_metadata;
        let start = kvs.partition_point(|kv| kv.0.to_native() < idx);
        Ok(ColumnChunkMeta {
            uncompressed_len: self.uncompressed_len(),
            logical_bytes: self.logical_bytes(),
            null_count: self.null_count(),
            distinct_count: self.distinct_count(),
            min: st.min,
            max: st.max,
            paged: self.paged_meta_allow_empty(allow_empty)?,
            bloom: self.bloom_span(),
            page_dict_mask: self.page_dict_mask_span(),
            length_range: None,
            metadata: kvs[start..]
                .iter()
                .take_while(|kv| kv.0.to_native() == idx)
                .map(|kv| (kv.1.to_string(), kv.2.to_string()))
                .collect(),
        })
    }
}

pub(crate) fn validate_minmax_bounds(
    min: Option<&FormatScalar>,
    max: Option<&FormatScalar>,
    field: &GooseField,
) -> Result<(), FormatError> {
    if let Some(lo) = min
        && (!lo.matches_field(field) || lo.is_nan())
    {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose zone-map min bound"
        ));
    }
    if let Some(hi) = max
        && (!hi.matches_field(field) || hi.is_nan())
    {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose zone-map max bound"
        ));
    }
    if let (Some(lo), Some(hi)) = (min, max)
        && !lo.partial_cmp_bound(hi).is_some_and(|o| o.is_le())
    {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose zone-map bounds"
        ));
    }
    Ok(())
}

pub(crate) fn validate_stripe_batch(
    b: &ArchivedStripeBatch,
    cols: usize,
) -> Result<(usize, u64), FormatError> {
    let s = b.stripe_ids.len();
    if b.stripe_rows.len() != s || b.num_columns.to_native() as usize != cols {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose stripe batch dimensions"
        ));
    }
    let n = s
        .checked_mul(cols)
        .ok_or_else(|| FormatError::data_corruption("Goose stripe chunk count overflow"))?;
    let mut rows = 0;
    for r in b.stripe_rows.iter() {
        let r = r.to_native();
        if !(1..=MAX_STRIPE_ROWS as u64).contains(&r) {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose stripe row count in StripeBatch"
            ));
        }
        rows += r;
    }
    for len in [
        b.uncompressed_len.len(),
        b.logical_bytes.len(),
        b.null_count.len(),
        b.distinct_kind.len(),
        b.distinct_value.len(),
        b.paged_data_offset.len(),
        b.paged_data_len.len(),
        b.paged_page_index.len(),
        b.paged_page_count.len(),
        b.paged_physical_type.len(),
    ] {
        if len != n {
            exn::bail!(FormatError::data_corruption(
                "Goose chunk array length mismatch"
            ));
        }
    }
    for pool in [&b.min_scalars, &b.max_scalars] {
        if pool.offsets.len() != n + 1
            || pool.offsets[0] != 0
            || pool.offsets[n].to_native() as usize != pool.data.len()
            || !pool.offsets.is_sorted()
        {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose scalar pool offsets"
            ));
        }
    }
    let mut prev_required: Option<(u32, u16)> = None;
    for s in b.streams.iter() {
        let idx = s.chunk_idx.to_native();
        let kind_raw = s.kind.to_native();
        let flags = s.flags.to_native();
        let is_required = (flags & STREAM_FLAG_REQUIRED) != 0;
        let is_advisory = (flags & STREAM_FLAG_ADVISORY) != 0;
        if is_required == is_advisory {
            exn::bail!(FormatError::data_corruption(
                "Goose stream must set exactly one of REQUIRED or ADVISORY"
            ));
        }
        if is_required {
            if StreamKind::from_u16(kind_raw).is_none() {
                exn::bail!(FormatError::data_corruption(format!(
                    "Unknown required Goose stream kind {kind_raw}"
                )));
            }
            if (flags & !(STREAM_FLAG_REQUIRED | STREAM_FLAG_ADVISORY)) != 0 {
                exn::bail!(FormatError::data_corruption(
                    "Unknown flags on required Goose stream"
                ));
            }
            if (idx as usize) >= n {
                exn::bail!(FormatError::data_corruption(
                    "Goose required stream index out of range"
                ));
            }
            let key = (idx, kind_raw);
            if prev_required.replace(key).is_some_and(|prev| prev >= key) {
                exn::bail!(FormatError::data_corruption(
                    "Goose required stream indices out of order or duplicate"
                ));
            }
        }
    }
    if !b.chunk_metadata.is_sorted_by_key(|v| v.0)
        || b.chunk_metadata
            .last()
            .is_some_and(|v| v.0.to_native() as usize >= n)
    {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose chunk metadata index"
        ));
    }
    Ok((s, rows))
}

pub(crate) fn decode_summaries(
    summaries: &[ArchivedTableColumnSummary],
    schema: &GooseSchema,
    rows: u64,
    nested_tree: Option<&NestedTree>,
) -> Result<Vec<MergedColumnSummary>, FormatError> {
    if summaries.len() != schema.len() {
        exn::bail!(FormatError::data_corruption(
            "Goose table column summaries length mismatch"
        ));
    }
    summaries
        .iter()
        .zip(&schema.fields)
        .enumerate()
        .map(|(idx, (s, f))| {
            let varlen = nested_tree.is_some_and(|t| t.is_variable_length_descendant(idx));
            MergedColumnSummary::from_archive(s, f, rows, varlen)
        })
        .collect()
}

#[derive(Clone, Debug)]
pub struct OwnedTableEntry {
    pub schema: GooseSchema,
    pub nested_tree: Option<NestedTree>,
    pub next_stripe_id: u64,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub stripes: Vec<StripeMeta>,
    /// Deferred encoded `PGI1` bytes per stripe/column, flushed contiguously right before footer.
    pub pending_page_indexes: Vec<Vec<Bytes>>,
    pub column_summaries: Vec<MergedColumnSummary>,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
}

impl OwnedTableEntry {
    pub fn new(schema: GooseSchema, options: WriteOptions) -> Self {
        let cols = schema.len();
        Self {
            schema,
            nested_tree: None,
            next_stripe_id: 0,
            total_rows: 0,
            total_storage_bytes: 0,
            stripes: Vec::new(),
            pending_page_indexes: Vec::new(),
            column_summaries: vec![MergedColumnSummary::default(); cols],
            options,
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        }
    }

    pub fn push_stripe(
        &mut self,
        mut stripe: StripeMeta,
        hlls: &[Option<TableHll>],
        page_indexes: Vec<Bytes>,
    ) -> Result<(), FormatError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| FormatError::overflow("Goose stripe ID overflow"))?;
        self.total_rows = self.total_rows.saturating_add(stripe.num_rows);
        for (idx, col) in stripe.columns.iter().enumerate() {
            self.total_storage_bytes = self.total_storage_bytes.saturating_add(col.storage_bytes());
            if let Some(summary) = self.column_summaries.get_mut(idx) {
                let regs = hlls
                    .get(idx)
                    .and_then(|o| o.as_ref())
                    .map(|h| h.regs.as_slice());
                summary.record_stripe_col(col, stripe.num_rows, regs);
            }
        }
        self.stripes.push(stripe);
        self.pending_page_indexes.push(page_indexes);
        Ok(())
    }
}

pub(crate) fn encode_stripes(
    num_columns: usize,
    stripes: &[StripeMeta],
) -> Result<StripeBatch, FormatError> {
    let s = stripes.len();
    let n = s
        .checked_mul(num_columns)
        .ok_or_else(|| FormatError::overflow("Goose stripe chunk count overflow"))?;
    if n > crate::file::MAX_FOOTER_BYTES / size_of::<BlockSpan>() {
        exn::bail!(FormatError::overflow(
            "Goose stripe chunk count exceeds catalog budget"
        ));
    }
    let stripe_ids: Vec<u64> = stripes.iter().map(|st| st.stripe_id).collect();
    let stripe_rows: Vec<u64> = stripes.iter().map(|st| st.num_rows).collect();

    let mut uncompressed_len = Vec::with_capacity(n);
    let mut logical_bytes = Vec::with_capacity(n);
    let mut null_count = Vec::with_capacity(n);
    let mut distinct_kind = Vec::with_capacity(n);
    let mut distinct_value = Vec::with_capacity(n);
    let mut paged_data_offset = Vec::with_capacity(n);
    let mut paged_data_len = Vec::with_capacity(n);
    let mut paged_page_index = Vec::with_capacity(n);
    let mut paged_page_count = Vec::with_capacity(n);
    let mut paged_physical_type = Vec::with_capacity(n);

    let mut min_offsets = Vec::with_capacity(n + 1);
    let mut min_data = Vec::new();
    let mut max_offsets = Vec::with_capacity(n + 1);
    let mut max_data = Vec::new();
    min_offsets.push(0u32);
    max_offsets.push(0u32);

    let mut streams: Vec<StreamSpan> = Vec::new();
    let mut chunk_metadata = Vec::new();

    // Column-major order: `chunk_idx = col_idx * s + stripe_idx`.
    for col_idx in 0..num_columns {
        for (stripe_idx, stripe) in stripes.iter().enumerate() {
            let chunk_idx = (col_idx * s + stripe_idx) as u32;
            let col = stripe
                .columns
                .get(col_idx)
                .ok_or_else(|| FormatError::data_corruption("Goose stripe missing column chunk"))?;
            uncompressed_len.push(col.uncompressed_len);
            logical_bytes.push(col.logical_bytes);
            null_count.push(col.null_count);
            let (dk, dv) = match col.distinct_count {
                Some(DistinctCount::Exact(v)) => (DistinctKind::Exact, v),
                Some(DistinctCount::Approximate(v)) => (DistinctKind::Approximate, v),
                None => (DistinctKind::Unknown, 0),
            };
            distinct_kind.push(dk);
            distinct_value.push(dv);

            if let Some(v) = &col.min {
                let b = encode_scalar_bound(v, false)?;
                min_data.extend_from_slice(&b);
            }
            let min_off = u32::try_from(min_data.len())
                .map_err(|_| FormatError::overflow("Goose min_scalars pool exceeds 4 GiB"))?;
            min_offsets.push(min_off);

            if let Some(v) = &col.max {
                let b = encode_scalar_bound(v, true)?;
                max_data.extend_from_slice(&b);
            }
            let max_off = u32::try_from(max_data.len())
                .map_err(|_| FormatError::overflow("Goose max_scalars pool exceeds 4 GiB"))?;
            max_offsets.push(max_off);

            let p = &col.paged;
            paged_data_offset.push(p.data_offset);
            paged_data_len.push(p.data_len);
            paged_page_index.push(p.page_index);
            paged_page_count.push(p.page_count);
            paged_physical_type.push(p.physical_type);
            // Emit streams in ascending StreamKind discriminant order so `streams` is strictly
            // sorted by `(chunk_idx, kind)`.
            if let Some(span) = p.dict {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::Dictionary.as_u16(),
                    flags: STREAM_FLAG_REQUIRED,
                    span,
                });
            }
            if let Some(span) = p.fsst {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::FsstTable.as_u16(),
                    flags: STREAM_FLAG_REQUIRED,
                    span,
                });
            }
            if let Some(span) = p.zstd_dict {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::ZstdDict.as_u16(),
                    flags: STREAM_FLAG_REQUIRED,
                    span,
                });
            }
            if let Some(span) = col.bloom {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::BloomFilter.as_u16(),
                    flags: STREAM_FLAG_ADVISORY,
                    span,
                });
            }
            if let Some(span) = col.page_dict_mask {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::PageDictMask.as_u16(),
                    flags: STREAM_FLAG_ADVISORY,
                    span,
                });
            }
            if let Some(span) = p.offsets {
                streams.push(StreamSpan {
                    chunk_idx,
                    kind: StreamKind::VarlenOffsets.as_u16(),
                    flags: STREAM_FLAG_REQUIRED,
                    span,
                });
            }

            for (key, value) in &col.metadata {
                chunk_metadata.push((chunk_idx, key.clone(), value.clone()));
            }
        }
    }
    Ok(StripeBatch {
        num_columns: num_columns as u32,
        stripe_ids,
        stripe_rows,
        uncompressed_len,
        logical_bytes,
        null_count,
        distinct_kind,
        distinct_value,
        paged_data_offset,
        paged_data_len,
        paged_page_index,
        paged_page_count,
        paged_physical_type,
        min_scalars: ScalarPool {
            offsets: min_offsets,
            data: min_data,
        },
        max_scalars: ScalarPool {
            offsets: max_offsets,
            data: max_data,
        },
        streams,
        chunk_metadata,
        extensions: Vec::new(),
    })
}

/// Table metadata key marking field IDs a writer assigned from an external schema (such as an
/// Apache Iceberg table's) rather than by column position.
pub const ASSIGNED_FIELD_IDS_KEY: &str = "goose.assigned-field-ids";

/// Format-native column zone-map bounds and null count for a stripe chunk or merged file summary.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnChunkStats {
    pub min: Option<FormatScalar>,
    pub max: Option<FormatScalar>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
}

/// `(field_id, storage_bytes, bounds and null count)` of each column of a table.
pub type RawColumnSummaries = Vec<(u32, u64, ColumnChunkStats)>;

/// File-level statistics of each column, keyed by the field ID the writer stored:
/// `(field_id, storage_bytes, bounds and null count)`. A bound some stripe could not
/// record is omitted, so the remaining bounds always cover every stored value.
fn normalize_summary_bound(bound: &FormatScalar, is_upper: bool) -> Option<FormatScalar> {
    match bound {
        FormatScalar::Utf8(s) if s.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                crate::schema::utf8_prefix_upper(s).map(FormatScalar::Utf8)
            } else {
                Some(FormatScalar::Utf8(
                    crate::schema::truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN).to_owned(),
                ))
            }
        }
        FormatScalar::Binary(b) if b.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                crate::schema::binary_prefix_upper(b).map(FormatScalar::Binary)
            } else {
                Some(FormatScalar::Binary(b[..MAX_SCALAR_BYTES_LEN].to_vec()))
            }
        }
        _ => Some(bound.clone()),
    }
}

pub fn summarize_raw_columns(
    schema: &GooseSchema,
    summaries: &[MergedColumnSummary],
) -> RawColumnSummaries {
    schema
        .fields
        .iter()
        .zip(summaries)
        .map(|(field, summary)| {
            let stats = ColumnChunkStats {
                min: summary
                    .min
                    .known()
                    .and_then(|v| normalize_summary_bound(v, false)),
                max: summary
                    .max
                    .known()
                    .and_then(|v| normalize_summary_bound(v, true)),
                null_count: Some(summary.null_count),
                nan_count: None,
            };
            (field.id, summary.storage_bytes, stats)
        })
        .collect()
}
