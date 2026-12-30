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

use exn::Result;
use goose_function::stats::ColumnStats;
use goose_ir::DataType;
pub use goose_ir::ParquetEncoderProfile as EncoderProfile;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use rkyv::rancor::Error;

use crate::IoError;
use crate::encoding::CodecChoice;
use crate::encoding::EncodingChoice;
use crate::encoding::fixed_bytes;
use crate::paged;
use crate::paged::PagedColumnMeta;
use crate::schema::GooseSchema;
use crate::schema::MAX_SCALAR_BYTES_LEN;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::decode_scalar_bound;
use crate::schema::encode_scalar_bound;
use crate::schema::physical_type_compatible_with_ir;
use crate::skip_index::MAX_BLOOM_FILTER_BYTES;
use crate::skip_index::MAX_PAGE_DICT_MASK_BYTES;
use crate::stripe;
use crate::stripe::ArchivedDistinctKind;
use crate::stripe::ArchivedIndexedBlockSpan;
use crate::stripe::ArchivedScalarPool;
use crate::stripe::ArchivedStripeBatch;
use crate::stripe::BlockSpan;
use crate::stripe::ColumnChunkMeta;
use crate::stripe::DistinctCount;
use crate::stripe::DistinctKind;
use crate::stripe::IndexedBlockSpan;
use crate::stripe::MAX_STRIPE_ROWS;
use crate::stripe::ScalarPool;
use crate::stripe::StripeBatch;
use crate::stripe::StripeMeta;
use crate::stripe::StripeOptions;
use crate::stripe::StripeSizing;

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
    pub fn from_sink_options(options: &SinkOptions) -> Self {
        Self {
            profile: options.profile,
            column_options: options
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        ColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: options.compression.clone(),
            target_stripe_bytes: options.target_row_group_bytes,
            target_column_chunk_bytes: options.target_column_chunk_bytes,
            stripe_rows: options.row_group_rows,
            page_rows: options.page_rows,
        }
    }

    pub fn to_sink_options(&self) -> SinkOptions {
        SinkOptions {
            profile: self.profile,
            column_options: self
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        goose_ir::ColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: self.compression.clone(),
            target_row_group_bytes: self.target_stripe_bytes,
            target_column_chunk_bytes: self.target_column_chunk_bytes,
            row_group_rows: self.stripe_rows,
            page_rows: self.page_rows,
            ..SinkOptions::default()
        }
    }

    /// Validates these write options against `schema` without producing internal stripe options.
    pub fn validate(&self, schema: &Schema) -> Result<(), IoError> {
        self.prepare(schema).map(|_| ())
    }

    /// Validates these write options against `schema`.
    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        self.validate(schema)
    }

    pub(crate) fn prepare(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        fn dimension(value: u64, key: &str) -> Result<usize, IoError> {
            usize::try_from(value)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Goose {key} must be a positive addressable size"))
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
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose column '{name}' requires an encoding or compression option"
                )));
            }
            let field = schema
                .fields
                .iter()
                .find(|field| &field.name == name)
                .ok_or_else(|| IoError::invalid_sql(format!("Unknown Goose column '{name}'")))?;
            let encoding = EncodingChoice::parse(opts.encoding.as_deref())?;
            if !encoding.compatible(&field.data_type) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose encoding {encoding:?} is incompatible with column '{name}' ({})",
                    field.data_type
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
            Some(_) => exn::bail!(IoError::invalid_sql(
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

    /// Stripe-batch extension key holding sparse per-chunk length-region spans.
    pub(crate) const LENGTH_SPANS_EXTENSION: &str = "goose.length_spans";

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
pub(crate) use internal_types::LENGTH_SPANS_EXTENSION;
pub(crate) use internal_types::TableColumnSummary;

pub(crate) const MAX_STRIPES: usize = 1_048_576;
pub(crate) const MAX_FIELDS: usize = 131_072;

pub(crate) fn invalid_archive(e: Error) -> IoError {
    IoError::data_corruption(format!("Invalid Goose footer archive: {e}"))
}

fn scalar_exceeds_bound_len(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Utf8(s) => s.len() > MAX_SCALAR_BYTES_LEN,
        ScalarValue::Binary(b) => b.len() > MAX_SCALAR_BYTES_LEN,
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
    Known(ScalarValue),
    /// At least one non-all-null stripe lacked a valid bound (e.g. NaN float, Variant, or
    /// truncated string upper bound), so the merged extremum is unknown.
    Incomplete,
}

impl SummaryBound {
    #[inline]
    pub fn known(&self) -> Option<&ScalarValue> {
        match self {
            Self::Known(v) => Some(v),
            Self::Unset | Self::Incomplete => None,
        }
    }

    fn from_archived(bound: Option<ScalarValue>, has_non_null: bool) -> Self {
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
                if b.partial_cmp(a).is_some_and(|o| o.is_lt()) {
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
                if b.partial_cmp(a).is_some_and(|o| o.is_gt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }

    fn record_min(&mut self, value: Option<&ScalarValue>) {
        match (&*self, value) {
            (Self::Incomplete, _) => {}
            (_, None) => *self = Self::Incomplete,
            (Self::Unset, Some(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Some(b)) => {
                if b.partial_cmp(a).is_some_and(|o| o.is_lt()) {
                    *self = Self::Known(b.clone());
                }
            }
        }
    }

    fn record_max(&mut self, value: Option<&ScalarValue>) {
        match (&*self, value) {
            (Self::Incomplete, _) => {}
            (_, None) => *self = Self::Incomplete,
            (Self::Unset, Some(b)) => *self = Self::Known(b.clone()),
            (Self::Known(a), Some(b)) => {
                if b.partial_cmp(a).is_some_and(|o| o.is_gt()) {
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
    /// On-disk bytes of the column, including its optional length region.
    pub storage_bytes: u64,
    /// Bytes a normal scan reads for the column, excluding the optional length region.
    pub scan_storage_bytes: u64,
    pub logical_bytes: u64,
    pub min: SummaryBound,
    pub max: SummaryBound,
    /// True if at least one non-null value exists across merged stripes.
    pub has_non_null: bool,
    pub hll: Option<TableHll>,
    pub exact_distinct: Option<u64>,
    pub recorded_stripes: u32,
}

impl MergedColumnSummary {
    #[inline]
    pub fn min_value(&self) -> Option<&ScalarValue> {
        self.min.known()
    }

    #[inline]
    pub fn max_value(&self) -> Option<&ScalarValue> {
        self.max.known()
    }

    fn recompute_exact_distinct(&mut self) {
        self.exact_distinct = if !self.has_non_null {
            Some(0)
        } else {
            match (&self.min, &self.max) {
                (SummaryBound::Known(lo), SummaryBound::Known(hi))
                    if !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                        && !scalar_exceeds_bound_len(lo)
                        && lo == hi =>
                {
                    Some(1)
                }
                _ => None,
            }
        };
    }

    fn from_archive(
        s: &ArchivedTableColumnSummary,
        data_type: &DataType,
        total_rows: u64,
        length_region_bytes: u64,
    ) -> Result<Self, IoError> {
        let null_count = s.null_count.to_native();
        if null_count > total_rows {
            exn::bail!(IoError::data_corruption(
                "Goose table column summary null_count exceeds total_rows"
            ));
        }
        let has_non_null = total_rows > null_count;
        let min = decode_bound(&s.min_scalar, false)?;
        let max = decode_bound(&s.max_scalar, true)?;
        validate_minmax_bounds(min.as_ref(), max.as_ref(), data_type)?;
        let hll = TableHll::from_registers(&s.hll_registers);
        let exact_distinct = s
            .exact_distinct
            .as_ref()
            .map(|v| v.to_native())
            .filter(|&v| v != 0 || !has_non_null);
        let storage_bytes = s.storage_bytes.to_native();
        Ok(Self {
            null_count,
            storage_bytes,
            scan_storage_bytes: storage_bytes.saturating_sub(length_region_bytes),
            logical_bytes: s.logical_bytes.to_native(),
            min: SummaryBound::from_archived(min, has_non_null),
            max: SummaryBound::from_archived(max, has_non_null),
            has_non_null,
            hll,
            exact_distinct,
            recorded_stripes: if total_rows > 0 { 1 } else { 0 },
        })
    }

    pub fn merge_from(&mut self, other: &Self) {
        let self_was_empty =
            !self.has_non_null && self.null_count == 0 && self.recorded_stripes == 0;
        let other_was_empty =
            !other.has_non_null && other.null_count == 0 && other.recorded_stripes == 0;
        self.null_count = self.null_count.saturating_add(other.null_count);
        self.storage_bytes = self.storage_bytes.saturating_add(other.storage_bytes);
        self.scan_storage_bytes = self
            .scan_storage_bytes
            .saturating_add(other.scan_storage_bytes);
        self.logical_bytes = self.logical_bytes.saturating_add(other.logical_bytes);
        self.has_non_null |= other.has_non_null;
        self.recorded_stripes = self.recorded_stripes.saturating_add(other.recorded_stripes);
        self.min.merge_min(&other.min);
        self.max.merge_max(&other.max);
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
        self.scan_storage_bytes = self
            .scan_storage_bytes
            .saturating_add(col.scan_storage_bytes());
        self.logical_bytes = self.logical_bytes.saturating_add(col.logical_bytes);
        let stripe_has_non_null = stripe_rows > col.null_count;
        self.has_non_null |= stripe_has_non_null;
        if stripe_has_non_null {
            self.min.record_min(col.min.as_ref());
            self.max.record_max(col.max.as_ref());
        }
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

    pub(crate) fn encode(&self) -> Result<TableColumnSummary, IoError> {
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

fn decode_bound(bytes: &[u8], upper: bool) -> Result<Option<ScalarValue>, IoError> {
    if bytes.len() > MAX_SCALAR_BYTES_LEN + 1 {
        exn::bail!(IoError::data_corruption("Oversized Goose scalar bound"));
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
    ) -> Result<Self, IoError> {
        let num_stripes = batch.stripe_ids.len();
        if stripe_idx >= num_stripes {
            exn::bail!(IoError::data_corruption("Goose stripe index out of bounds"));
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

    pub fn column(&self, col_idx: usize) -> Result<ColumnChunkView<'a>, IoError> {
        if col_idx >= self.num_columns {
            exn::bail!(IoError::data_corruption(
                "Goose column index out of stripe bounds"
            ));
        }
        let chunk_idx = col_idx
            .checked_mul(self.num_stripes)
            .and_then(|v| v.checked_add(self.stripe_idx))
            .ok_or_else(|| IoError::data_corruption("Goose chunk index overflow"))?;
        Ok(ColumnChunkView {
            batch: self.batch,
            chunk_idx,
            stripe_rows: self.num_rows(),
            data_start: self.data_start,
            committed_end: self.committed_end,
            ordered_skip_indexes: self.ordered_skip_indexes,
        })
    }

    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        for (idx, field) in schema.fields.iter().enumerate() {
            let col = self.column(idx)?;
            col.validate_for_field(field)?;
        }
        Ok(())
    }

    pub(crate) fn to_owned_meta(self, schema: &Schema) -> Result<StripeMeta, IoError> {
        let num_rows = self.num_rows();
        if num_rows == 0 || num_rows > MAX_STRIPE_ROWS as u64 || self.num_columns() != schema.len()
        {
            exn::bail!(IoError::data_corruption("Invalid Goose stripe dimensions"));
        }
        let mut columns = Vec::with_capacity(schema.len());
        for (idx, field) in schema.fields.iter().enumerate() {
            let cv = self.column(idx)?;
            cv.validate_for_field(field)?;
            columns.push(cv.to_owned_meta()?);
        }
        Ok(StripeMeta {
            stripe_id: self.stripe_id(),
            num_rows,
            columns,
        })
    }
}

fn sorted_spans(spans: &[ArchivedIndexedBlockSpan], chunks: usize) -> bool {
    let mut prev = None;
    spans.iter().all(|span| {
        let idx = span.chunk_idx.to_native();
        (idx as usize) < chunks && prev.replace(idx).is_none_or(|p| p < idx)
    })
}

pub(crate) fn batch_skip_indexes_sorted(batch: &ArchivedStripeBatch) -> bool {
    let chunks = batch
        .stripe_ids
        .len()
        .saturating_mul(batch.num_columns.to_native() as usize);
    sorted_spans(&batch.bloom_spans, chunks) && sorted_spans(&batch.page_dict_mask_spans, chunks)
}

fn find_indexed_span(spans: &[ArchivedIndexedBlockSpan], chunk_idx: u32) -> Option<BlockSpan> {
    let idx = spans
        .binary_search_by_key(&chunk_idx, |s| s.chunk_idx.to_native())
        .ok()?;
    Some(spans[idx].span.to_native())
}

fn pool_slice(pool: &ArchivedScalarPool, idx: usize) -> Result<&[u8], IoError> {
    let start = pool.offsets[idx].to_native() as usize;
    let end = pool.offsets[idx + 1].to_native() as usize;
    pool.data.get(start..end).ok_or_else(|| {
        IoError::data_corruption("Goose scalar pool byte range out of bounds").into()
    })
}

/// Looks up the advisory skip-index span of `chunk_idx` in `spans`. A span that is not stored
/// uncompressed, whose length is outside `1..=max_len`, or that leaves the committed data reads
/// as absent, so a malformed index never fails a scan.
fn advisory_span(
    spans: &[ArchivedIndexedBlockSpan],
    chunk_idx: u32,
    max_len: usize,
    data_start: u64,
    committed_end: u64,
) -> Option<BlockSpan> {
    let span = find_indexed_span(spans, chunk_idx)?;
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

    /// Zone-map bounds for a column of `data_type`. Bounds of another type, NaN bounds and
    /// `min > max` are rejected so pruning never compares a literal with a misread bound.
    pub fn stats(&self, data_type: &DataType) -> Result<ColumnStats, IoError> {
        let stats = self.decode_stats()?;
        validate_minmax_bounds(stats.min.as_ref(), stats.max.as_ref(), data_type)?;
        Ok(stats)
    }

    fn decode_stats(&self) -> Result<ColumnStats, IoError> {
        let min = decode_bound(pool_slice(&self.batch.min_scalars, self.chunk_idx)?, false)?;
        let max = decode_bound(pool_slice(&self.batch.max_scalars, self.chunk_idx)?, true)?;
        Ok(ColumnStats {
            min,
            max,
            null_count: Some(self.null_count()),
            nan_count: None,
        })
    }

    /// Bytes a normal scan reads, excluding the optional length region.
    pub fn scan_storage_bytes(&self) -> u64 {
        let length = find_length_span(self.batch, self.chunk_idx_u32())
            .map_or(0, |s| u64::from(s.compressed_len));
        self.storage_bytes().saturating_sub(length)
    }

    pub fn storage_bytes(&self) -> u64 {
        let idx = self.chunk_idx_u32();
        let mut total = self.batch.paged_data_len[self.chunk_idx]
            .to_native()
            .saturating_add(self.page_index_bytes());
        if let Some(s) = find_indexed_span(&self.batch.dict_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(&self.batch.fsst_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_indexed_span(&self.batch.zstd_dict_spans, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = find_length_span(self.batch, idx) {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.bloom_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = self.page_dict_mask_span() {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }

    /// Data-area span of this chunk's optional page-level dictionary inverted bitmap. A span with
    /// a length no bitmap can have, or one outside the committed data, reads as absent.
    pub fn page_dict_mask_span(&self) -> Option<BlockSpan> {
        if !self.ordered_skip_indexes {
            return None;
        }
        advisory_span(
            &self.batch.page_dict_mask_spans,
            self.chunk_idx_u32(),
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
            &self.batch.bloom_spans,
            self.chunk_idx_u32(),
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

    pub fn paged_meta(&self) -> Result<PagedColumnMeta, IoError> {
        let idx = self.chunk_idx_u32();
        let b = self.batch;
        let i = self.chunk_idx;
        let meta = PagedColumnMeta {
            data_offset: b.paged_data_offset[i].to_native(),
            data_len: b.paged_data_len[i].to_native(),
            page_index: b.paged_page_index[i].to_native(),
            dict: find_indexed_span(&b.dict_spans, idx),
            fsst: find_indexed_span(&b.fsst_spans, idx),
            zstd_dict: find_indexed_span(&b.zstd_dict_spans, idx),
            length: find_length_span(b, idx),
            page_count: b.paged_page_count[i].to_native(),
            physical_type: rkyv::deserialize::<PhysicalType, Error>(&b.paged_physical_type[i])
                .map_err(invalid_archive)?,
        };
        meta.validate_range(self.data_start, self.committed_end)?;
        Ok(meta)
    }
    pub fn validate_for_field(&self, field: &goose_ir::Field) -> Result<(), IoError> {
        let null_count = self.null_count();
        if self.stripe_rows == 0
            || self.stripe_rows > MAX_STRIPE_ROWS as u64
            || self.uncompressed_len() == 0
            || null_count > self.stripe_rows
            || (!field.nullable && null_count > 0)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column size or nullability"
            ));
        }
        let stripe_rows_usize = self.stripe_rows as usize;
        let null_bytes = if null_count > 0 {
            stripe_rows_usize.div_ceil(8)
        } else {
            0
        };
        let minimum = fixed_bytes(&field.data_type, stripe_rows_usize).saturating_add(null_bytes);
        if self.logical_bytes() < minimum as u64 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose logical column length"
            ));
        }
        self.stats(&field.data_type)?;
        let p = self.paged_meta()?;
        if !physical_type_compatible_with_ir(p.physical_type, &field.data_type) {
            exn::bail!(IoError::data_corruption(format!(
                "Incompatible Goose physical type {:?} for column '{}'",
                p.physical_type, field.name
            )));
        }
        Ok(())
    }

    pub fn to_owned_meta(self) -> Result<ColumnChunkMeta, IoError> {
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
            paged: self.paged_meta()?,
            bloom: self.bloom_span(),
            page_dict_mask: self.page_dict_mask_span(),
            metadata: kvs[start..]
                .iter()
                .take_while(|kv| kv.0.to_native() == idx)
                .map(|kv| (kv.1.to_string(), kv.2.to_string()))
                .collect(),
        })
    }
}

const LENGTH_SPAN_ENTRY_BYTES: usize = 24;

/// Encodes sorted `(chunk_idx, BlockSpan)` entries for the stripe-batch extension table.
fn encode_length_spans(spans: &[IndexedBlockSpan]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + spans.len() * LENGTH_SPAN_ENTRY_BYTES);
    out.extend_from_slice(&(spans.len() as u32).to_le_bytes());
    for span in spans {
        out.extend_from_slice(&span.chunk_idx.to_le_bytes());
        out.extend_from_slice(&span.span.offset.to_le_bytes());
        out.extend_from_slice(&span.span.compressed_len.to_le_bytes());
        out.extend_from_slice(&span.span.uncompressed_len.to_le_bytes());
        out.extend_from_slice(&span.span.crc32.to_le_bytes());
    }
    out
}

/// Validates the length-span extension table against `chunk_count`.
fn validate_length_spans(bytes: &[u8], chunk_count: usize) -> Result<(), IoError> {
    let Some((&count_bytes, rest)) = bytes.split_first_chunk::<4>() else {
        exn::bail!(IoError::data_corruption(
            "Truncated Goose length span extension"
        ));
    };
    let count = u32::from_le_bytes(count_bytes) as usize;
    if count
        .checked_mul(LENGTH_SPAN_ENTRY_BYTES)
        .map_or(true, |n| n != rest.len())
    {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose length span extension length"
        ));
    }
    let mut prev: Option<u32> = None;
    for i in 0..count {
        let entry = &rest[i * LENGTH_SPAN_ENTRY_BYTES..(i + 1) * LENGTH_SPAN_ENTRY_BYTES];
        let chunk_idx = u32::from_le_bytes(entry[0..4].try_into().unwrap());
        if chunk_idx as usize >= chunk_count || prev.is_some_and(|p| p >= chunk_idx) {
            exn::bail!(IoError::data_corruption(
                "Goose length span indices out of order or range"
            ));
        }
        let compressed_len = u32::from_le_bytes(entry[12..16].try_into().unwrap());
        let uncompressed_len = u32::from_le_bytes(entry[16..20].try_into().unwrap());
        if compressed_len == 0 || uncompressed_len == 0 {
            exn::bail!(IoError::data_corruption("Invalid Goose length span bounds"));
        }
        prev = Some(chunk_idx);
    }
    Ok(())
}

fn find_length_span_bytes(bytes: &[u8], chunk_idx: u32) -> Option<BlockSpan> {
    let count = u32::from_le_bytes(bytes.get(0..4)?.try_into().ok()?) as usize;
    let rest = bytes.get(4..)?;
    if count.checked_mul(LENGTH_SPAN_ENTRY_BYTES)? != rest.len() {
        return None;
    }
    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = (lo + hi) / 2;
        let entry = &rest[mid * LENGTH_SPAN_ENTRY_BYTES..(mid + 1) * LENGTH_SPAN_ENTRY_BYTES];
        let idx = u32::from_le_bytes(entry[0..4].try_into().ok()?);
        match idx.cmp(&chunk_idx) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => {
                return Some(BlockSpan {
                    offset: u64::from_le_bytes(entry[4..12].try_into().ok()?),
                    compressed_len: u32::from_le_bytes(entry[12..16].try_into().ok()?),
                    uncompressed_len: u32::from_le_bytes(entry[16..20].try_into().ok()?),
                    crc32: u32::from_le_bytes(entry[20..24].try_into().ok()?),
                });
            }
        }
    }
    None
}

fn find_length_span(b: &ArchivedStripeBatch, chunk_idx: u32) -> Option<BlockSpan> {
    for kv in b.extensions.iter() {
        if kv.0.as_str() == LENGTH_SPANS_EXTENSION {
            return find_length_span_bytes(kv.1.as_slice(), chunk_idx);
        }
    }
    None
}

pub(crate) fn validate_minmax_bounds(
    min: Option<&ScalarValue>,
    max: Option<&ScalarValue>,
    data_type: &DataType,
) -> Result<(), IoError> {
    let is_nan = |v: &ScalarValue| match v {
        ScalarValue::Float32(x) => x.is_nan(),
        ScalarValue::Float64(x) => x.is_nan(),
        _ => false,
    };
    if let Some(lo) = min
        && (lo.data_type() != *data_type || is_nan(lo))
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map min bound"));
    }
    if let Some(hi) = max
        && (hi.data_type() != *data_type || is_nan(hi))
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map max bound"));
    }
    if let (Some(lo), Some(hi)) = (min, max)
        && !lo.partial_cmp(hi).is_some_and(|o| o.is_le())
    {
        exn::bail!(IoError::data_corruption("Invalid Goose zone-map bounds"));
    }
    Ok(())
}

pub(crate) fn validate_stripe_batch(
    b: &ArchivedStripeBatch,
    cols: usize,
) -> Result<(usize, u64), IoError> {
    let s = b.stripe_ids.len();
    if b.stripe_rows.len() != s || b.num_columns.to_native() as usize != cols {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose stripe batch dimensions"
        ));
    }
    let n = s
        .checked_mul(cols)
        .ok_or_else(|| IoError::data_corruption("Goose stripe chunk count overflow"))?;
    let mut rows = 0;
    for r in b.stripe_rows.iter() {
        let r = r.to_native();
        if !(1..=MAX_STRIPE_ROWS as u64).contains(&r) {
            exn::bail!(IoError::data_corruption(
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
            exn::bail!(IoError::data_corruption(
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
            exn::bail!(IoError::data_corruption(
                "Invalid Goose scalar pool offsets"
            ));
        }
    }
    for spans in [&b.dict_spans, &b.fsst_spans, &b.zstd_dict_spans] {
        if !spans.is_sorted_by(|a, b| a.chunk_idx < b.chunk_idx)
            || spans
                .last()
                .is_some_and(|i| i.chunk_idx.to_native() as usize >= n)
        {
            exn::bail!(IoError::data_corruption(
                "Goose sparse span indices out of order or range"
            ));
        }
    }
    for kv in b.extensions.iter() {
        if kv.0.as_str() == LENGTH_SPANS_EXTENSION {
            validate_length_spans(kv.1.as_slice(), n)?;
        }
    }
    if !b.chunk_metadata.is_sorted_by_key(|v| v.0)
        || b.chunk_metadata
            .last()
            .is_some_and(|v| v.0.to_native() as usize >= n)
    {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose chunk metadata index"
        ));
    }
    Ok((s, rows))
}

/// Length-region bytes per column, derived from a validated archived stripe batch. Chunks are
/// stored column-major (`chunk_idx = column * stripes + stripe`).
fn length_region_bytes_by_column(
    batch: &ArchivedStripeBatch,
    num_columns: usize,
) -> Result<Vec<u64>, IoError> {
    let mut bytes = vec![0u64; num_columns];
    let num_stripes = batch.stripe_ids.len();
    if num_stripes == 0 {
        return Ok(bytes);
    }
    for kv in batch.extensions.iter() {
        if kv.0.as_str() != LENGTH_SPANS_EXTENSION {
            continue;
        }
        let raw = kv.1.as_slice();
        let Some((&count_bytes, rest)) = raw.split_first_chunk::<4>() else {
            exn::bail!(IoError::data_corruption(
                "Truncated Goose length span extension"
            ));
        };
        let count = u32::from_le_bytes(count_bytes) as usize;
        if count
            .checked_mul(LENGTH_SPAN_ENTRY_BYTES)
            .is_none_or(|n| n != rest.len())
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose length span extension length"
            ));
        }
        for entry in rest.chunks_exact(LENGTH_SPAN_ENTRY_BYTES) {
            let chunk_idx = u32::from_le_bytes(entry[0..4].try_into().unwrap()) as usize;
            let col = chunk_idx / num_stripes;
            if col >= num_columns {
                exn::bail!(IoError::data_corruption(
                    "Goose length span chunk index out of range"
                ));
            }
            let compressed_len = u32::from_le_bytes(entry[12..16].try_into().unwrap());
            bytes[col] = bytes[col].saturating_add(u64::from(compressed_len));
        }
    }
    Ok(bytes)
}

pub(crate) fn decode_summaries(
    summaries: &[ArchivedTableColumnSummary],
    batch: &ArchivedStripeBatch,
    schema: &Schema,
    rows: u64,
) -> Result<Vec<MergedColumnSummary>, IoError> {
    if summaries.len() != schema.len() {
        exn::bail!(IoError::data_corruption(
            "Goose table column summaries length mismatch"
        ));
    }
    let length_region_bytes = length_region_bytes_by_column(batch, schema.len())?;
    summaries
        .iter()
        .zip(&schema.fields)
        .zip(length_region_bytes)
        .map(|((s, f), length_region_bytes)| {
            MergedColumnSummary::from_archive(s, &f.data_type, rows, length_region_bytes)
        })
        .collect()
}

#[derive(Clone, Debug)]
pub(crate) struct OwnedTableEntry {
    pub schema: GooseSchema,
    pub next_stripe_id: u64,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub stripes: Vec<StripeMeta>,
    pub column_summaries: Vec<MergedColumnSummary>,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
}

impl OwnedTableEntry {
    pub fn new(schema: &Schema, options: WriteOptions) -> Self {
        Self {
            schema: GooseSchema::from_ir(schema),
            next_stripe_id: 0,
            total_rows: 0,
            total_storage_bytes: 0,
            stripes: Vec::new(),
            column_summaries: vec![MergedColumnSummary::default(); schema.len()],
            options,
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        }
    }

    pub fn push_stripe(
        &mut self,
        mut stripe: StripeMeta,
        hlls: &[Option<TableHll>],
    ) -> Result<(), IoError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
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
        Ok(())
    }
}

pub(crate) fn encode_stripes(
    num_columns: usize,
    stripes: &[StripeMeta],
) -> Result<StripeBatch, IoError> {
    let s = stripes.len();
    let n = s
        .checked_mul(num_columns)
        .ok_or_else(|| IoError::overflow("Goose stripe chunk count overflow"))?;
    if n > crate::file::MAX_FOOTER_BYTES / size_of::<BlockSpan>() {
        exn::bail!(IoError::overflow(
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

    let mut dict_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut fsst_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut zstd_dict_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut length_spans: Vec<IndexedBlockSpan> = Vec::new();
    // Skip indexes live in the data area, so the catalog carries only their spans and its size
    // scales with the schema and stripe count alone.
    let mut bloom_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut page_dict_mask_spans: Vec<IndexedBlockSpan> = Vec::new();
    let mut chunk_metadata = Vec::new();

    // Column-major order: `chunk_idx = col_idx * s + stripe_idx`.
    for col_idx in 0..num_columns {
        for (stripe_idx, stripe) in stripes.iter().enumerate() {
            let chunk_idx = (col_idx * s + stripe_idx) as u32;
            let col = stripe
                .columns
                .get(col_idx)
                .ok_or_else(|| IoError::data_corruption("Goose stripe missing column chunk"))?;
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
                .map_err(|_| IoError::overflow("Goose min_scalars pool exceeds 4 GiB"))?;
            min_offsets.push(min_off);

            if let Some(v) = &col.max {
                let b = encode_scalar_bound(v, true)?;
                max_data.extend_from_slice(&b);
            }
            let max_off = u32::try_from(max_data.len())
                .map_err(|_| IoError::overflow("Goose max_scalars pool exceeds 4 GiB"))?;
            max_offsets.push(max_off);

            let p = &col.paged;
            if let Some(b) = col.bloom {
                bloom_spans.push(IndexedBlockSpan { chunk_idx, span: b });
            }
            if let Some(m) = col.page_dict_mask {
                page_dict_mask_spans.push(IndexedBlockSpan { chunk_idx, span: m });
            }
            paged_data_offset.push(p.data_offset);
            paged_data_len.push(p.data_len);
            paged_page_index.push(p.page_index);
            paged_page_count.push(p.page_count);
            paged_physical_type.push(p.physical_type);
            if let Some(d) = p.dict {
                dict_spans.push(IndexedBlockSpan { chunk_idx, span: d });
            }
            if let Some(f) = p.fsst {
                fsst_spans.push(IndexedBlockSpan { chunk_idx, span: f });
            }
            if let Some(z) = p.zstd_dict {
                zstd_dict_spans.push(IndexedBlockSpan { chunk_idx, span: z });
            }
            if let Some(l) = p.length {
                length_spans.push(IndexedBlockSpan { chunk_idx, span: l });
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
        dict_spans,
        fsst_spans,
        zstd_dict_spans,
        bloom_spans,
        page_dict_mask_spans,
        chunk_metadata,
        extensions: if length_spans.is_empty() {
            Vec::new()
        } else {
            vec![(
                LENGTH_SPANS_EXTENSION.to_owned(),
                encode_length_spans(&length_spans),
            )]
        },
    })
}

/// Table metadata key marking field IDs a writer assigned from an external schema (such as an
/// Apache Iceberg table's) rather than by column position.
pub(crate) const ASSIGNED_FIELD_IDS_KEY: &str = "goose.assigned-field-ids";

/// `(field_id, storage_bytes, bounds and null count)` of each column of a table.
pub type ColumnSummaries = Vec<(u32, u64, ColumnStats)>;

/// File-level statistics of each column, keyed by the field ID the writer stored:
/// `(field_id, storage_bytes, bounds and null count)`. A bound some stripe could not
/// record is omitted, so the remaining bounds always cover every stored value.
fn normalize_summary_bound(bound: &ScalarValue, is_upper: bool) -> Option<ScalarValue> {
    match bound {
        ScalarValue::Utf8(s) if s.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::utf8_prefix_upper(s).map(ScalarValue::Utf8)
            } else {
                Some(ScalarValue::Utf8(
                    super::schema::truncate_utf8_prefix(s, MAX_SCALAR_BYTES_LEN).to_owned(),
                ))
            }
        }
        ScalarValue::Binary(b) if b.len() > MAX_SCALAR_BYTES_LEN => {
            if is_upper {
                super::schema::binary_prefix_upper(b).map(ScalarValue::Binary)
            } else {
                Some(ScalarValue::Binary(b[..MAX_SCALAR_BYTES_LEN].to_vec()))
            }
        }
        _ => Some(bound.clone()),
    }
}

pub fn summarize_columns(
    schema: &GooseSchema,
    summaries: &[MergedColumnSummary],
) -> ColumnSummaries {
    schema
        .fields
        .iter()
        .zip(summaries)
        .map(|(field, summary)| {
            let stats = ColumnStats {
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
