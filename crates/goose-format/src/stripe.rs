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

use std::collections::BTreeMap;
use std::io::Cursor;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::EncoderProfile;
use crate::IoError;
use crate::catalog::OwnedTableEntry;
use crate::encoding::CodecChoice;
use crate::encoding::EncodingChoice;
use crate::encoding::fixed_bytes;
use crate::encoding::lane_payload;
use crate::io_error;
use crate::paged::PagedColumnMeta;
use crate::paged::write_block_span;
use crate::paged::write_paged_column;
use crate::schema::TableHll;

pub(crate) mod internal_types {
    use std::collections::BTreeMap;

    use crate::EncoderProfile;
    use crate::catalog::Extensions;
    use crate::encoding::CodecChoice;
    use crate::encoding::EncodingChoice;
    use crate::schema::PhysicalType;
    use crate::stripe::BlockSpan;
    use crate::stripe::ColumnChunkMeta;

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    #[rkyv(derive(Debug))]
    pub struct ScalarPool {
        pub offsets: Vec<u32>,
        pub data: Vec<u8>,
    }

    /// Stream is required to decode the column chunk; unrecognized or corrupt required streams
    /// fail closed.
    pub const STREAM_FLAG_REQUIRED: u16 = 1 << 0;
    /// Stream is advisory (such as a skip index); corruption or disorder fails open.
    pub const STREAM_FLAG_ADVISORY: u16 = 1 << 1;

    /// Identifies the role of an auxiliary physical stream attached to a column chunk.
    ///
    /// Serialized on the wire as `u16` in [`StreamSpan::kind`] so 1.0 readers can decode unknown
    /// future `STREAM_FLAG_ADVISORY` stream kinds (fail-open) while rejecting unknown
    /// `STREAM_FLAG_REQUIRED` stream kinds (fail-closed) during validation rather than failing
    /// `rkyv` enum discriminant verification.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(u16)]
    pub enum StreamKind {
        Dictionary = 1,
        FsstTable = 2,
        ZstdDict = 3,
        BloomFilter = 4,
        PageDictMask = 5,
        VarlenOffsets = 6,
    }

    impl StreamKind {
        #[inline]
        pub const fn as_u16(self) -> u16 {
            self as u16
        }

        #[inline]
        pub const fn from_u16(v: u16) -> Option<Self> {
            match v {
                1 => Some(Self::Dictionary),
                2 => Some(Self::FsstTable),
                3 => Some(Self::ZstdDict),
                4 => Some(Self::BloomFilter),
                5 => Some(Self::PageDictMask),
                6 => Some(Self::VarlenOffsets),
                _ => None,
            }
        }
    }

    /// Unified directory entry for a column-chunk auxiliary stream (sorted by `(chunk_idx, kind)`).
    #[derive(
        Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
    )]
    #[rkyv(derive(Debug))]
    pub struct StreamSpan {
        pub chunk_idx: u32,
        pub kind: u16,
        pub flags: u16,
        pub span: BlockSpan,
    }

    /// Chunk vectors are column-major. Auxiliary streams are sorted by `(chunk_idx, kind)`.
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    #[rkyv(derive(Debug))]
    pub struct StripeBatch {
        pub num_columns: u32,
        pub stripe_ids: Vec<u64>,
        pub stripe_rows: Vec<u64>,
        pub uncompressed_len: Vec<u64>,
        pub logical_bytes: Vec<u64>,
        pub null_count: Vec<u64>,
        pub distinct_kind: Vec<DistinctKind>,
        pub distinct_value: Vec<u64>,
        pub paged_data_offset: Vec<u64>,
        pub paged_data_len: Vec<u64>,
        pub paged_page_index: Vec<BlockSpan>,
        pub paged_page_count: Vec<u32>,
        pub paged_physical_type: Vec<PhysicalType>,
        pub min_scalars: ScalarPool,
        pub max_scalars: ScalarPool,
        pub streams: Vec<StreamSpan>,
        pub chunk_metadata: Vec<(u32, String, String)>,
        pub extensions: Extensions,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    #[rkyv(derive(Debug))]
    pub enum DistinctKind {
        Unknown,
        Exact,
        Approximate,
    }

    #[derive(Clone, Copy, Debug)]
    pub struct StripeSizing {
        pub target_stripe_bytes: usize,
        pub target_column_chunk_bytes: usize,
        pub(crate) exact_rows: Option<usize>,
    }

    #[derive(Clone)]
    pub struct StripeOptions {
        pub profile: EncoderProfile,
        pub codec: CodecChoice,
        pub column_options: BTreeMap<String, (EncodingChoice, CodecChoice)>,
        pub sizing: StripeSizing,
        pub page_rows: usize,
    }

    #[derive(Clone, Debug)]
    pub struct StripeMeta {
        pub stripe_id: u64,
        pub num_rows: u64,
        pub columns: Vec<ColumnChunkMeta>,
    }
}

pub(crate) use internal_types::ArchivedDistinctKind;
pub(crate) use internal_types::ArchivedScalarPool;
pub(crate) use internal_types::ArchivedStreamSpan;
pub(crate) use internal_types::ArchivedStripeBatch;
pub(crate) use internal_types::DistinctKind;
pub use internal_types::STREAM_FLAG_ADVISORY;
pub use internal_types::STREAM_FLAG_REQUIRED;
pub(crate) use internal_types::ScalarPool;
pub use internal_types::StreamKind;
pub use internal_types::StreamSpan;
pub(crate) use internal_types::StripeBatch;
pub(crate) use internal_types::StripeMeta;
pub(crate) use internal_types::StripeOptions;
pub(crate) use internal_types::StripeSizing;

impl ArchivedBlockSpan {
    pub(crate) fn to_native(&self) -> BlockSpan {
        BlockSpan {
            offset: self.offset.to_native(),
            compressed_len: self.compressed_len.to_native(),
            uncompressed_len: self.uncompressed_len.to_native(),
            crc32: self.crc32.to_native(),
        }
    }
}

pub const READ_BATCH_ROWS: usize = 65_536;
pub(crate) const MAX_STRIPE_ROWS: usize = 1_048_576;
const STRIPE_ALIGNMENT: usize = 4096;
const HARD_MAX_STRIPE_BYTES: usize = 64 << 20;
/// Rows the writer sizes at once when no stripe boundary can fall among them, so buffering a
/// batch costs one pass per column instead of one pass per row.
const SIZING_CHUNK_ROWS: usize = STRIPE_ALIGNMENT;
/// Fewest stripe rows whose column chunks encode on parallel threads; smaller stripes encode
/// faster than threads start.
const MIN_PARALLEL_ENCODE_ROWS: usize = 4096;

impl Default for StripeSizing {
    fn default() -> Self {
        Self {
            target_stripe_bytes: 64 << 20,
            target_column_chunk_bytes: 16 << 20,
            exact_rows: None,
        }
    }
}

impl StripeSizing {
    pub fn with_exact_rows(mut self, rows: Option<usize>) -> Result<Self, IoError> {
        if rows.is_some_and(|n| !(1..=MAX_STRIPE_ROWS).contains(&n)) {
            exn::bail!(IoError::invalid_sql(
                "Goose stripe_rows must be between 1 and 1048576"
            ));
        }
        self.exact_rows = rows;
        Ok(self)
    }

    /// Without `exact_rows`, a stripe closes when its estimated size reaches the stripe or
    /// column chunk byte target, at a row count aligned to `STRIPE_ALIGNMENT`, or at
    /// `MAX_STRIPE_ROWS`. Narrow columns therefore produce up to 1,048,576-row stripes.
    fn should_flush(self, rows: usize, total: usize, largest_column: usize) -> bool {
        const MIN_STRIPE_ROWS: usize = 2048;

        if let Some(exact) = self.exact_rows {
            return rows == exact;
        }
        if rows == MAX_STRIPE_ROWS {
            return true;
        }
        let byte_limit_hit =
            total >= self.target_stripe_bytes || largest_column >= self.target_column_chunk_bytes;
        if !byte_limit_hit {
            return false;
        }
        rows >= MIN_STRIPE_ROWS
            && (rows < STRIPE_ALIGNMENT || rows.is_multiple_of(STRIPE_ALIGNMENT))
    }

    /// Whether `should_flush` or the hard stripe limit could hold at any row count up to `rows`,
    /// given the sizes at `rows`. Sizes never shrink as rows are added, so `false` proves that
    /// buffering every one of those rows closes no stripe.
    fn may_flush_within(self, rows: usize, total: usize, largest_column: usize) -> bool {
        total > HARD_MAX_STRIPE_BYTES
            || match self.exact_rows {
                Some(exact) => rows >= exact,
                None => {
                    rows >= MAX_STRIPE_ROWS
                        || total >= self.target_stripe_bytes
                        || largest_column >= self.target_column_chunk_bytes
                }
            }
    }
}

impl Default for StripeOptions {
    fn default() -> Self {
        Self {
            profile: EncoderProfile::default(),
            codec: CodecChoice::default(),
            column_options: BTreeMap::new(),
            sizing: StripeSizing::default(),
            page_rows: crate::paged::PAGE_ROWS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistinctCount {
    Exact(u64),
    Approximate(u64),
}

#[derive(Clone, Debug)]
pub struct ColumnChunkMeta {
    pub uncompressed_len: u64,
    pub logical_bytes: u64,
    pub null_count: u64,
    pub distinct_count: Option<DistinctCount>,
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub paged: PagedColumnMeta,
    /// Data-area span of the chunk's optional stripe Bloom filter (see `skip_index`).
    pub bloom: Option<BlockSpan>,
    /// Data-area span of the chunk's optional page-level dictionary bitmap (see `skip_index`).
    pub page_dict_mask: Option<BlockSpan>,
    pub metadata: BTreeMap<String, String>,
}

impl ColumnChunkMeta {
    /// Data-area bytes of the chunk, including its skip indexes.
    pub fn storage_bytes(&self) -> u64 {
        let index_bytes = |s: Option<BlockSpan>| s.map_or(0, |b| u64::from(b.compressed_len));
        self.paged
            .storage_bytes()
            .saturating_add(index_bytes(self.bloom))
            .saturating_add(index_bytes(self.page_dict_mask))
    }

    pub fn effective_bytes(&self) -> u64 {
        self.logical_bytes.max(self.uncompressed_len)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(derive(Debug))]
pub struct BlockSpan {
    pub offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub crc32: u32,
}

impl BlockSpan {
    pub fn verify(&self, bytes: &[u8]) -> Result<(), IoError> {
        if bytes.len() != self.compressed_len as usize || crc32fast::hash(bytes) != self.crc32 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose column block checksum"
            ));
        }
        Ok(())
    }
}

/// Threads encoding stripe columns across the process. Concurrent writers, such as the drivers
/// of one sink, share the host's parallelism instead of each spawning a thread per core.
static ACTIVE_STRIPE_ENCODE_THREADS: AtomicUsize = AtomicUsize::new(0);

/// Encoder threads a stripe write holds from a shared count until it is dropped, including
/// during a panic.
struct EncodeThreads<'a> {
    active: &'a AtomicUsize,
    count: usize,
}

impl<'a> EncodeThreads<'a> {
    /// Takes up to `want` threads while at most `budget` are active. A writer that would get
    /// fewer than two takes none and encodes on its own thread.
    fn acquire(active: &'a AtomicUsize, budget: usize, want: usize) -> Self {
        let mut current = active.load(Ordering::Acquire);
        loop {
            let count = want.min(budget.saturating_sub(current));
            if count < 2 {
                return Self { active, count: 0 };
            }
            match active.compare_exchange_weak(
                current,
                current + count,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Self { active, count },
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for EncodeThreads<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.active.fetch_sub(self.count, Ordering::AcqRel);
        }
    }
}

pub(crate) struct WrittenStripe {
    pub(crate) meta: StripeMeta,
    pub(crate) hlls: Vec<Option<TableHll>>,
    pub(crate) page_indexes: Vec<Bytes>,
}

pub(crate) fn write_stripe(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
    parallelism: usize,
) -> Result<WrittenStripe, IoError> {
    let budget = parallelism.max(1);
    let want = if batch.num_rows >= MIN_PARALLEL_ENCODE_ROWS && schema.len() >= 2 {
        budget.min(schema.len())
    } else {
        0
    };
    let threads = EncodeThreads::acquire(&ACTIVE_STRIPE_ENCODE_THREADS, budget, want);
    write_stripe_with_threads(out, schema, batch, options, threads.count.max(1))
}

/// Writes one stripe: its column chunks in column order, then a region holding the chunks'
/// Bloom filters. Encoded `PGI1` page indexes are returned so [`crate::file::GooseFileWriter`]
/// flushes them contiguously right before the footer. With `threads > 1` the chunks encode
/// concurrently into memory and each is written once it and every earlier chunk are ready, so
/// the bytes match a sequential write and the first failing column, in column order, determines
/// the error.
pub(crate) fn write_stripe_with_threads(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
    threads: usize,
) -> Result<WrittenStripe, IoError> {
    let num_cols = schema.len();
    if batch.columns.len() != num_cols {
        exn::bail!(IoError::type_mismatch(
            "Batch schema does not match Goose table"
        ));
    }
    let mut columns = Vec::with_capacity(num_cols);
    let mut hlls = Vec::with_capacity(num_cols);
    let mut pending_blooms: Vec<Option<Bytes>> = Vec::with_capacity(num_cols);
    let mut page_indexes: Vec<Bytes> = Vec::with_capacity(num_cols);
    if threads <= 1 || num_cols <= 1 {
        for (field, vector) in schema.fields.iter().zip(&batch.columns) {
            let (column, hll, bloom, pgi) = encode_column(out, field, vector, options)?;
            columns.push(column);
            hlls.push(hll);
            pending_blooms.push(bloom);
            page_indexes.push(pgi);
        }
    } else {
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            for _ in 0..threads.min(num_cols) {
                let tx = tx.clone();
                let (next, failed) = (&next, &failed);
                scope.spawn(move || {
                    loop {
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= num_cols || failed.load(Ordering::Relaxed) {
                            break;
                        }
                        let mut buf = Cursor::new(Vec::new());
                        let res = encode_column(
                            &mut buf,
                            &schema.fields[idx],
                            &batch.columns[idx],
                            options,
                        );
                        if res.is_err() {
                            failed.store(true, Ordering::Relaxed);
                        }
                        if tx.send((idx, res.map(|r| (buf.into_inner(), r)))).is_err() {
                            break;
                        }
                    }
                });
            }
            drop(tx);
            let mut ready: Vec<Option<_>> = (0..num_cols).map(|_| None).collect();
            let mut written = 0;
            let outcome = (|| -> Result<(), IoError> {
                for (idx, res) in &rx {
                    ready[idx] = Some(res);
                    while let Some(res) = ready.get_mut(written).and_then(Option::take) {
                        let (bytes, (mut column, hll, bloom, pgi)) = res?;
                        let base = out.stream_position().map_err(io_error)?;
                        out.write_all(&bytes).map_err(io_error)?;
                        relocate(&mut column, base);
                        columns.push(column);
                        hlls.push(hll);
                        pending_blooms.push(bloom);
                        page_indexes.push(pgi);
                        written += 1;
                    }
                }
                if written != num_cols {
                    exn::bail!(IoError::internal("A Goose column encoder stopped early"));
                }
                Ok(())
            })();
            if outcome.is_err() {
                failed.store(true, Ordering::Relaxed);
            }
            outcome
        })?;
    }
    // The stripe's Bloom filters follow its column chunks so planning can read them with one
    // request, and only when a predicate probes them.
    for (col, bloom) in columns.iter_mut().zip(pending_blooms) {
        if let Some(bytes) = bloom {
            col.bloom = Some(write_block_span(out, &bytes)?);
        }
    }
    Ok(WrittenStripe {
        meta: StripeMeta {
            stripe_id: 0,
            num_rows: batch.num_rows as u64,
            columns,
        },
        hlls,
        page_indexes,
    })
}

/// Encodes one column chunk at the current position of `out`. Any page-level dictionary bitmap
/// is written immediately after the column's required sidecars (outside the unfiltered
/// whole-column window, yet adjacent for filtered scans). The chunk's Bloom filter and encoded
/// `PGI1` page index bytes are returned so the stripe writes Bloom filters together and the file
/// writer flushes all `PGI1` blocks contiguously right before the footer.
fn encode_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Vector,
    options: &StripeOptions,
) -> Result<(ColumnChunkMeta, Option<TableHll>, Option<Bytes>, Bytes), IoError> {
    if vector.data_type() != field.data_type {
        exn::bail!(IoError::type_mismatch(format!(
            "Invalid type for Goose column '{}'",
            field.name
        )));
    }
    let (encoding_choice, codec_choice) = options
        .column_options
        .get(&field.name)
        .copied()
        .unwrap_or((EncodingChoice::Auto, options.codec));
    let res = write_paged_column(
        out,
        field,
        vector,
        encoding_choice,
        codec_choice,
        options.profile,
        options.page_rows,
    )?;
    let page_dict_mask = res
        .page_dict_masks
        .as_deref()
        .map(|bytes| write_block_span(out, bytes))
        .transpose()?;
    let column = ColumnChunkMeta {
        uncompressed_len: res.uncompressed_len,
        logical_bytes: res.logical_bytes,
        null_count: res.null_count,
        distinct_count: res.distinct_count,
        min: res.min,
        max: res.max,
        paged: res.meta,
        bloom: None,
        page_dict_mask,
        metadata: BTreeMap::new(),
    };
    Ok((
        column,
        res.hll,
        res.bloom_filter,
        Bytes::from(res.page_index_bytes),
    ))
}

/// Moves the in-stripe spans of a chunk encoded at offset zero to start at `base`.
/// `page_index` is deferred to the file's trailing contiguous `PGI1` region and keeps offset 0.
fn relocate(col: &mut ColumnChunkMeta, base: u64) {
    let meta = &mut col.paged;
    meta.data_offset += base;
    for span in [
        &mut meta.dict,
        &mut meta.fsst,
        &mut meta.zstd_dict,
        &mut meta.offsets,
        &mut col.page_dict_mask,
    ]
    .into_iter()
    .flatten()
    {
        span.offset += base;
    }
}

/// Payload bytes of rows `start..end` of `vector` and whether any of them is NULL. Only
/// variable-width values carry payload beyond their fixed lane.
fn range_size(vector: &Vector, start: usize, end: usize) -> (usize, bool) {
    let payload = if matches!(
        vector.data_type(),
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        (start..end)
            .map(|row| lane_payload(vector, row))
            .fold(0usize, usize::saturating_add)
    } else {
        0
    };
    let has_nulls = vector.may_have_nulls() && (start..end).any(|row| vector.is_null(row));
    (payload, has_nulls)
}

#[derive(Clone, Copy, Default)]
struct ColumnSize {
    payload: usize,
    has_nulls: bool,
}

/// Checks whether a physical column vector type is compatible with a Goose table field.
fn column_type_compatible(actual: &DataType, dst: &Field) -> bool {
    *actual == dst.data_type
        || (*actual == DataType::Null && dst.nullable)
        || (dst.data_type.is_narrow_decimal()
            && matches!(actual, DataType::Int32 | DataType::Int64))
}

pub(crate) struct StripeWriter {
    schema: Arc<Schema>,
    pending: Vec<RowVector>,
    pending_rows: usize,
    /// Estimated encoded-input size of the buffered rows, as compared with the size targets.
    pending_bytes: usize,
    widths: Vec<ColumnSize>,
    options: StripeOptions,
    parallelism: usize,
}

impl StripeWriter {
    pub(crate) fn new(schema: &Schema, options: StripeOptions) -> Self {
        Self {
            schema: Arc::new(schema.clone()),
            pending: Vec::new(),
            pending_rows: 0,
            pending_bytes: 0,
            widths: vec![ColumnSize::default(); schema.len()],
            options,
            parallelism: 1,
        }
    }

    pub(crate) fn set_parallelism(&mut self, parallelism: usize) {
        self.parallelism = parallelism.max(1);
    }

    /// Estimated size of the rows buffered for the next stripe.
    pub(crate) fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    pub(crate) fn push_to_table(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut OwnedTableEntry,
        batch: &RowVector,
    ) -> Result<(), IoError> {
        if batch.columns.len() != self.schema.len()
            || batch
                .columns
                .iter()
                .zip(&self.schema.fields)
                .any(|(col, dst)| !column_type_compatible(&col.data_type(), dst))
        {
            exn::bail!(IoError::type_mismatch(
                "Batch schema does not match Goose table"
            ));
        }
        let mut batch = batch.compact();
        // Normalize columns before slicing: concat can return a single input unchanged.
        for (column, field) in batch.columns.iter_mut().zip(&self.schema.fields) {
            if column.data_type() == DataType::Null && field.data_type != DataType::Null {
                *column = Vector::new_null(field.data_type.clone(), column.len());
                continue;
            }
            let Some((precision, scale)) = field.data_type.narrow_decimal_spec() else {
                continue;
            };
            if let Some(wide) = column.widen_narrow_decimal(&field.data_type) {
                *column = wide;
            } else if column.data_type() == DataType::Int32 {
                let FlatVector::Int32 { values, nulls } =
                    column.try_to_flat().map_err(IoError::from_vector)?
                else {
                    unreachable!("Int32 column has Int32 storage")
                };
                *column = Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_fn(values.len(), |i| values[i].into()),
                    precision,
                    scale,
                    nulls,
                });
            }
        }
        batch.schema = Arc::clone(&self.schema);
        let mut start = 0;
        let mut row = 0;
        let mut next_widths = vec![ColumnSize::default(); self.widths.len()];
        while row < batch.num_rows {
            // Buffer a chunk of rows at once when no stripe boundary can fall inside it.
            let chunk_end = row.saturating_add(SIZING_CHUNK_ROWS).min(batch.num_rows);
            let rows = self.pending_rows + (chunk_end - row);
            let (total, largest_column) = self.measure(&batch, row, chunk_end, &mut next_widths);
            if !self
                .options
                .sizing
                .may_flush_within(rows, total, largest_column)
            {
                std::mem::swap(&mut self.widths, &mut next_widths);
                self.pending_rows = rows;
                self.pending_bytes = total;
                row = chunk_end;
                continue;
            }
            // Otherwise find the boundary row by row.
            while row < chunk_end {
                let rows = self.pending_rows + 1;
                let (total, largest_column) = self.measure(&batch, row, row + 1, &mut next_widths);
                if total > HARD_MAX_STRIPE_BYTES {
                    if self.pending_rows == 0 {
                        exn::bail!(IoError::overflow(
                            "A Goose row exceeds the 64 MiB stripe limit"
                        ));
                    }
                    if self.options.sizing.exact_rows.is_some() {
                        exn::bail!(IoError::overflow(
                            "Configured stripe_rows exceeds the 64 MiB stripe limit"
                        ));
                    }
                    if row > start {
                        self.pending.push(batch.slice(start, row - start));
                    }
                    self.flush_to_table(out, table)?;
                    start = row;
                    break;
                }
                std::mem::swap(&mut self.widths, &mut next_widths);
                self.pending_rows = rows;
                self.pending_bytes = total;
                row += 1;
                if self
                    .options
                    .sizing
                    .should_flush(rows, total, largest_column)
                {
                    self.pending.push(batch.slice(start, row - start));
                    self.flush_to_table(out, table)?;
                    start = row;
                    break;
                }
            }
        }
        if row > start {
            self.pending.push(batch.slice(start, row - start));
        }
        Ok(())
    }

    /// Sizes of the buffered rows plus rows `start..end` of `batch`: writes each column's size to
    /// `next` and returns the estimated stripe size and its largest column.
    fn measure(
        &self,
        batch: &RowVector,
        start: usize,
        end: usize,
        next: &mut [ColumnSize],
    ) -> (usize, usize) {
        let rows = self.pending_rows + (end - start);
        let mut total = 0usize;
        let mut largest_column = 0;
        for (((current, next), field), vector) in self
            .widths
            .iter()
            .zip(next)
            .zip(&self.schema.fields)
            .zip(&batch.columns)
        {
            let (payload, has_nulls) = range_size(vector, start, end);
            let payload = current.payload.saturating_add(payload);
            let has_nulls = current.has_nulls || has_nulls;
            *next = ColumnSize { payload, has_nulls };
            let validity = if has_nulls { rows.div_ceil(8) } else { 0 };
            let column = fixed_bytes(&field.data_type, rows)
                .saturating_add(payload)
                .saturating_add(validity);
            total = total.saturating_add(column);
            largest_column = largest_column.max(column);
        }
        (total, largest_column)
    }

    pub(crate) fn flush_to_table(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut OwnedTableEntry,
    ) -> Result<(), IoError> {
        if self.pending_rows > 0 {
            let batch = RowVector::concat(self.schema.clone(), &self.pending)
                .map_err(IoError::from_vector)?;
            let written = write_stripe(out, &self.schema, &batch, &self.options, self.parallelism)?;
            table.push_stripe(written.meta, &written.hlls, written.page_indexes)?;
            self.pending.clear();
            self.pending_rows = 0;
            self.pending_bytes = 0;
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}

#[cfg(feature = "test-utils")]
pub(crate) mod test_utils {
    use std::io::Seek;
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;

    use exn::Result;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::RowVector;

    use crate::IoError;
    use crate::schema::TableHll;
    pub use crate::stripe::internal_types::StripeMeta;
    pub use crate::stripe::internal_types::StripeOptions;
    pub use crate::stripe::internal_types::StripeSizing;

    pub const MAX_STRIPE_ROWS: usize = crate::stripe::MAX_STRIPE_ROWS;

    pub fn write_stripe(
        out: &mut (impl Seek + Write),
        schema: &Schema,
        batch: &RowVector,
        options: &StripeOptions,
    ) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
        write_stripe_with_threads(out, schema, batch, options, 1)
    }

    pub fn write_stripe_with_threads(
        out: &mut (impl Seek + Write),
        schema: &Schema,
        batch: &RowVector,
        options: &StripeOptions,
        threads: usize,
    ) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
        let mut written =
            crate::stripe::write_stripe_with_threads(out, schema, batch, options, threads)?;
        for (col, pgi) in written.meta.columns.iter_mut().zip(written.page_indexes) {
            col.paged.page_index = crate::paged::write_block_span(out, &pgi)?;
        }
        Ok((written.meta, written.hlls))
    }

    pub struct EncodeThreads<'a>(crate::stripe::EncodeThreads<'a>);

    impl<'a> EncodeThreads<'a> {
        pub fn acquire(active: &'a AtomicUsize, budget: usize, want: usize) -> Self {
            Self(crate::stripe::EncodeThreads::acquire(active, budget, want))
        }
        pub fn count(&self) -> usize {
            self.0.count
        }
    }

    pub fn column_type_compatible(actual: &DataType, dst: &Field) -> bool {
        crate::stripe::column_type_compatible(actual, dst)
    }
}
