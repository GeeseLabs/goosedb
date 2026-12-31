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

//! Thin zero-copy `goose_vector::{Vector, RowVector}` -> `goose_format::{ColumnInput, stripe,
//! file}` encoding and streaming container writer bridge.

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use exn::Result;
use goose_format::FormatError;
#[cfg(feature = "test-utils")]
use goose_format::catalog::EncoderProfile;
use goose_format::catalog::OwnedTableEntry;
use goose_format::catalog::SortKey;
#[cfg(feature = "test-utils")]
use goose_format::encoding::CodecChoice;
#[cfg(feature = "test-utils")]
use goose_format::encoding::EncodingChoice;
use goose_format::file::GooseContainerWriter;
use goose_format::file::GooseFileWriteReceipt;
use goose_format::paged::BitSlice;
use goose_format::paged::ByteSliceAccessor;
use goose_format::paged::ColumnInput;
#[cfg(feature = "test-utils")]
pub use goose_format::paged::PagedColumnWriteResult;
use goose_format::paged::ShredScalar;
use goose_format::paged::VARIANT_SHRED_MAX_ROWS;
use goose_format::paged::VariantPageShredder;
use goose_format::paged::encode_shredded_variant_page;
use goose_format::paged::select_frequent_shred_fields;
#[cfg(feature = "test-utils")]
use goose_format::paged::write_block_span;
use goose_format::schema::GooseSchema;
#[cfg(feature = "test-utils")]
use goose_format::schema::TableHll;
use goose_format::stripe::ColumnSize;
#[cfg(feature = "test-utils")]
pub use goose_format::stripe::EncodeThreads;
use goose_format::stripe::HARD_MAX_STRIPE_BYTES;
use goose_format::stripe::SIZING_CHUNK_ROWS;
#[cfg(feature = "test-utils")]
use goose_format::stripe::StripeMeta;
use goose_format::stripe::StripeOptions;
use goose_format::stripe::WrittenStripe;
use goose_format::stripe::measure_stripe_addition;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::schema::FormatResultExt as _;
#[cfg(feature = "test-utils")]
use crate::goose_db::codec::schema::goose_field_from_ir;
use crate::goose_db::codec::schema::goose_schema_from_ir;
use crate::goose_db::codec::schema::goose_schema_from_ir_with_field_ids;
use crate::goose_db::write::GooseWriteOptions;

#[inline]
pub(crate) fn bit_slice(bm: &Bitmap) -> BitSlice<'_> {
    let (words, bit_offset, len) = bm.raw_parts();
    BitSlice::from_raw_parts(words, bit_offset, len)
}

pub(crate) struct FlatBytesAccessor<'a>(&'a FlatVector);

impl ByteSliceAccessor for FlatBytesAccessor<'_> {
    #[inline]
    fn get(&self, row: usize) -> &[u8] {
        match self.0 {
            FlatVector::Utf8 { views, buffers, .. } => views[row].as_bytes(buffers),
            FlatVector::Binary { views, buffers, .. } => views[row].0.as_bytes(buffers),
            FlatVector::Variant { slices, arena, .. } => {
                let s = slices[row];
                let start = s.offset as usize;
                &arena[start..start + s.len as usize]
            }
            _ => unreachable!("FlatBytesAccessor only wraps Utf8/Binary/Variant"),
        }
    }
}

pub(crate) type VariantShredFn<'a> =
    Box<dyn Fn(usize, usize) -> Result<Option<Vec<u8>>, FormatError> + Sync + 'a>;

fn to_shred_scalar(v: VariantRef<'_>) -> Option<ShredScalar<'_>> {
    Some(match v {
        VariantRef::Int(i) => ShredScalar::Int(i),
        VariantRef::UInt(u) => ShredScalar::UInt(u),
        VariantRef::Float(f) => ShredScalar::Float(f),
        VariantRef::Boolean(b) => ShredScalar::Bool(b),
        VariantRef::String(s) => ShredScalar::String(s),
        VariantRef::Decimal(v, s) => ShredScalar::Decimal(v, s),
        _ => return None,
    })
}

fn encode_shredded_variant(vector: &Vector) -> Result<Option<Vec<u8>>, FormatError> {
    let n = vector.len();
    if !(16..=VARIANT_SHRED_MAX_ROWS).contains(&n) {
        return Ok(None);
    }
    let fields = select_frequent_shred_fields(n, |row, emit| {
        if let Some(VariantRef::Object(object)) = vector.variant_at(row) {
            for (key, v) in object.iter().take(64) {
                if let Some(scalar) = to_shred_scalar(v) {
                    emit(key, scalar.tag());
                }
            }
        }
    });
    if fields.is_empty() {
        return Ok(None);
    }

    let mut columns = vec![vec![None; n]; fields.len()];
    let mut residual = VariantVectorBuilder::with_capacity_and_bytes(n, 0);
    let mut rows = Vec::new();
    let mut builder = VariantBuilder::new();
    let mut objects = 0;
    let input = (0..n).map(|i| vector.variant_at(i));
    for (row, value) in input.enumerate() {
        match value {
            Some(VariantRef::Object(object)) => {
                objects += 1;
                let mut cold = false;
                for (key, v) in object.iter() {
                    if let Ok(index) = fields.binary_search_by_key(&key, |&(name, _)| name)
                        && let Some(scalar) = to_shred_scalar(v)
                        && scalar.tag() == fields[index].1
                    {
                        columns[index][row] = Some(scalar);
                        continue;
                    }
                    if !cold {
                        builder.begin_object();
                        cold = true;
                    }
                    builder
                        .add_string(key)
                        .map_err(|e| FormatError::internal(e.to_string()))?;
                    builder
                        .add_value(v)
                        .map_err(|e| FormatError::internal(e.to_string()))?;
                }
                if !cold {
                    continue;
                }
                builder
                    .end_object()
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                residual
                    .try_append_builder(&mut builder)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
            }
            Some(v) => residual
                .try_append_variant(v)
                .map_err(|e| FormatError::internal(e.to_string()))?,
            None => residual.append_null(),
        }
        rows.push(row as u16);
    }
    if objects * 2 <= n {
        return Ok(None);
    }

    let residual_flat = residual.finish();
    let FlatVector::Variant {
        slices,
        arena,
        nulls,
    } = &residual_flat
    else {
        unreachable!("VariantVectorBuilder produces FlatVector::Variant");
    };
    let out = encode_shredded_variant_page(
        &fields,
        &columns,
        &rows,
        nulls.as_ref().map(bit_slice),
        |i| {
            let s = slices[i];
            let start = s.offset as usize;
            &arena[start..start + s.len as usize]
        },
    )?;
    Ok(Some(out))
}

pub(crate) fn flat_column_closures<'a>(
    flat: &'a FlatVector,
    vector: Option<&'a Vector>,
) -> (Option<FlatBytesAccessor<'a>>, Option<VariantShredFn<'a>>) {
    match flat {
        FlatVector::Utf8 { .. } | FlatVector::Binary { .. } => {
            (Some(FlatBytesAccessor(flat)), None)
        }
        FlatVector::Variant { .. } => {
            let shred: Option<VariantShredFn<'a>> = vector.map(|vec| {
                let f: VariantShredFn<'a> =
                    Box::new(move |start, len| encode_shredded_variant(&vec.slice(start, len)));
                f
            });
            (Some(FlatBytesAccessor(flat)), shred)
        }
        _ => (None, None),
    }
}

pub(crate) fn build_column_input_with_nulls<'a>(
    flat: &'a FlatVector,
    data_type: &DataType,
    nulls: Option<&'a Bitmap>,
    getter: Option<&'a dyn ByteSliceAccessor>,
    shredder: Option<VariantPageShredder<'a>>,
) -> ColumnInput<'a> {
    if *data_type == DataType::Null {
        return ColumnInput::Null { len: flat.len() };
    }
    let nulls = nulls.map(bit_slice);
    macro_rules! prim {
        ($($var:ident),+ $(,)?) => {
            match flat {
                $(FlatVector::$var { values, .. } => ColumnInput::$var { values: values.as_slice(), nulls },)+
                FlatVector::Boolean { values, .. } => ColumnInput::Bool { values: bit_slice(values), nulls },
                FlatVector::Decimal128 { values, precision, scale, .. } => ColumnInput::Decimal128 {
                    values: values.as_slice(),
                    precision: *precision,
                    scale: *scale,
                    nulls,
                },
                FlatVector::Utf8 { views, .. } => ColumnInput::Utf8 { len: views.len(), nulls, get: getter.expect("Utf8 getter") },
                FlatVector::Binary { views, .. } => ColumnInput::Binary { len: views.len(), nulls, get: getter.expect("Binary getter") },
                FlatVector::Variant { slices, .. } => ColumnInput::Variant { len: slices.len(), nulls, get: getter.expect("Variant getter"), shred_page: shredder },
            }
        };
    }
    prim!(
        Int8,
        Int16,
        Int32,
        Date32,
        Int64,
        TimestampMicros,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Float32,
        Float64,
    )
}

// =============================================================================
// Streaming RowVector stripe buffering & GooseFileWriter
// =============================================================================

enum StripeConcurrency<'a> {
    #[cfg(feature = "test-utils")]
    Explicit(usize),
    Budget {
        parallelism: usize,
        active_threads: Option<&'a AtomicUsize>,
    },
}

fn write_row_vector_stripe(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    format_schema: &GooseSchema,
    batch: &RowVector,
    options: &StripeOptions,
    concurrency: StripeConcurrency<'_>,
) -> Result<WrittenStripe, IoError> {
    if batch.columns.len() != schema.len() {
        exn::bail!(IoError::type_mismatch(
            "Batch schema does not match Goose table"
        ));
    }
    for (field, vector) in schema.fields.iter().zip(&batch.columns) {
        if vector.data_type() != field.data_type {
            exn::bail!(IoError::type_mismatch(format!(
                "Invalid type for Goose column '{}'",
                field.name
            )));
        }
    }
    let flats: Vec<FlatVector> = batch.columns.iter().map(Vector::to_flat).collect();
    let mut getters = Vec::with_capacity(flats.len());
    let mut shredders = Vec::with_capacity(flats.len());
    for (flat, vector) in flats.iter().zip(&batch.columns) {
        let (g, s) = flat_column_closures(flat, Some(vector));
        getters.push(g);
        shredders.push(s);
    }
    let inputs: Vec<_> = flats
        .iter()
        .enumerate()
        .map(|(i, flat)| {
            build_column_input_with_nulls(
                flat,
                &schema.fields[i].data_type,
                flat.nulls(),
                getters[i].as_ref().map(|g| g as &dyn ByteSliceAccessor),
                shredders[i].as_deref(),
            )
        })
        .collect();
    match concurrency {
        #[cfg(feature = "test-utils")]
        StripeConcurrency::Explicit(t) => goose_format::stripe::write_stripe_with_threads(
            out,
            format_schema,
            batch.num_rows,
            &inputs,
            options,
            t,
        )
        .into_io(),
        StripeConcurrency::Budget {
            parallelism,
            active_threads,
        } => goose_format::stripe::write_stripe_columns(
            out,
            format_schema,
            batch.num_rows,
            &inputs,
            options,
            parallelism,
            active_threads,
        )
        .into_io(),
    }
}

fn range_size(vector: &Vector, start: usize, end: usize) -> (usize, bool) {
    let payload = if matches!(
        vector.data_type(),
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        (start..end)
            .map(|row| match vector.decoded_row(row) {
                None => 0,
                Some(DecodedRow::Constant(ScalarValue::Utf8(s)))
                    if s.len() > StringView::INLINE_MAX =>
                {
                    s.len()
                }
                Some(DecodedRow::Constant(ScalarValue::Binary(b)))
                    if b.len() > StringView::INLINE_MAX =>
                {
                    b.len()
                }
                Some(DecodedRow::Constant(ScalarValue::Variant(v))) => v.as_bytes().len(),
                Some(DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i))
                    if !views[i].is_inline() =>
                {
                    views[i].len as usize
                }
                Some(DecodedRow::Flat(FlatVector::Binary { views, .. }, i))
                    if !views[i].0.is_inline() =>
                {
                    views[i].0.len as usize
                }
                Some(DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
                    slices[i].len as usize
                }
                _ => 0,
            })
            .fold(0usize, usize::saturating_add)
    } else {
        0
    };
    let has_nulls = (start..end).any(|row| vector.is_null(row));
    (payload, has_nulls)
}

pub fn column_type_compatible(actual: &DataType, dst: &Field) -> bool {
    *actual == dst.data_type
        || (*actual == DataType::Null && dst.nullable)
        || (dst.data_type.is_narrow_decimal()
            && matches!(actual, DataType::Int32 | DataType::Int64))
}

struct StripeWriter {
    schema: Arc<Schema>,
    format_schema: GooseSchema,
    pending: Vec<RowVector>,
    pending_rows: usize,
    pending_bytes: usize,
    widths: Vec<ColumnSize>,
    options: StripeOptions,
    parallelism: usize,
    active_threads: Option<Arc<AtomicUsize>>,
}

impl StripeWriter {
    fn new(schema: &Schema, options: StripeOptions) -> Self {
        Self {
            format_schema: goose_schema_from_ir(schema),
            schema: Arc::new(schema.clone()),
            pending: Vec::new(),
            pending_rows: 0,
            pending_bytes: 0,
            widths: vec![ColumnSize::default(); schema.len()],
            options,
            parallelism: 1,
            active_threads: None,
        }
    }

    fn push_to_table(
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
            let chunk_end = row.saturating_add(SIZING_CHUNK_ROWS).min(batch.num_rows);
            let rows = self.pending_rows + (chunk_end - row);
            let (total, largest_column) = measure_stripe_addition(
                &self.format_schema,
                &self.widths,
                &mut next_widths,
                rows,
                batch.columns.iter().map(|v| range_size(v, row, chunk_end)),
            );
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
            while row < chunk_end {
                let rows = self.pending_rows + 1;
                let (total, largest_column) = measure_stripe_addition(
                    &self.format_schema,
                    &self.widths,
                    &mut next_widths,
                    rows,
                    batch.columns.iter().map(|v| range_size(v, row, row + 1)),
                );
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

    fn flush_to_table(
        &mut self,
        out: &mut (impl Seek + Write),
        table: &mut OwnedTableEntry,
    ) -> Result<(), IoError> {
        if self.pending_rows > 0 {
            let batch = RowVector::concat(self.schema.clone(), &self.pending)
                .map_err(IoError::from_vector)?;
            let written = write_row_vector_stripe(
                out,
                &self.schema,
                &self.format_schema,
                &batch,
                &self.options,
                StripeConcurrency::Budget {
                    parallelism: self.parallelism,
                    active_threads: self.active_threads.as_deref(),
                },
            )?;
            table
                .push_stripe(written.meta, &written.hlls, written.page_indexes)
                .into_io()?;
            self.pending.clear();
            self.pending_rows = 0;
            self.pending_bytes = 0;
            self.widths.fill(ColumnSize::default());
        }
        Ok(())
    }
}

pub struct GooseFileWriter<W> {
    container: GooseContainerWriter<W>,
    ir_schema: Schema,
    stripes: StripeWriter,
}

impl<W> GooseFileWriter<W> {
    pub fn pending_bytes(&self) -> usize {
        self.stripes.pending_bytes
    }

    pub fn estimated_bytes_written(&self) -> u64 {
        self.container
            .bytes_written()
            .saturating_add(self.stripes.pending_bytes as u64)
    }

    pub fn stripe_count(&self) -> usize {
        self.container.stripe_count()
    }

    pub fn output(&self) -> &W {
        self.container.output()
    }

    pub fn with_parallelism(
        mut self,
        parallelism: usize,
        active_threads: Option<Arc<AtomicUsize>>,
    ) -> Self {
        self.stripes.parallelism = parallelism.max(1);
        self.stripes.active_threads = active_threads;
        self
    }
}

impl<W: Seek + Write> GooseFileWriter<W> {
    pub fn new(
        out: W,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let format_schema = goose_schema_from_ir(schema);
        let format_options = options.to_format_options();
        let stripe_opts = format_options.prepare(&format_schema).into_io()?;
        let container =
            GooseContainerWriter::new(out, format_schema, format_options, sort_keys, metadata)
                .into_io()?;
        Ok(Self {
            container,
            ir_schema: schema.clone(),
            stripes: StripeWriter::new(schema, stripe_opts),
        })
    }
}

impl<W: Write> GooseFileWriter<W> {
    pub fn new_stream(
        out: W,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let format_schema = goose_schema_from_ir(schema);
        let format_options = options.to_format_options();
        let stripe_opts = format_options.prepare(&format_schema).into_io()?;
        let container = GooseContainerWriter::new_stream(
            out,
            format_schema,
            format_options,
            sort_keys,
            metadata,
        )
        .into_io()?;
        Ok(Self {
            container,
            ir_schema: schema.clone(),
            stripes: StripeWriter::new(schema, stripe_opts),
        })
    }

    pub fn with_assigned_field_ids(mut self, field_ids: &[i32]) -> Result<Self, IoError> {
        let schema = goose_schema_from_ir_with_field_ids(&self.ir_schema, field_ids)?;
        self.container = self.container.with_assigned_schema(schema);
        Ok(self)
    }

    pub fn flush_stripe(&mut self) -> Result<(), IoError> {
        let (out, table) = self.container.parts_mut();
        self.stripes.flush_to_table(out, table)
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        let (out, table) = self.container.parts_mut();
        self.stripes.push_to_table(out, table, batch)
    }

    pub fn finish(mut self) -> Result<(W, GooseFileWriteReceipt), IoError> {
        self.flush_stripe()?;
        self.container.finish().into_io()
    }
}

// =============================================================================
// Test-only codec shims
// =============================================================================

#[cfg(feature = "test-utils")]
pub fn write_paged_column_with_pgi(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Vector,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let flat = vector.to_flat();
    let (getter, shredder) = flat_column_closures(&flat, Some(vector));
    let input = build_column_input_with_nulls(
        &flat,
        &field.data_type,
        flat.nulls(),
        getter.as_ref().map(|g| g as &dyn ByteSliceAccessor),
        shredder.as_deref(),
    );
    let fmt_field = goose_field_from_ir(1, field);
    goose_format::paged::write_paged_column_with_pgi(
        out,
        &fmt_field,
        &input,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    )
    .into_io()
}

#[cfg(feature = "test-utils")]
pub fn write_stripe_with_pgi(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
    write_stripe_with_threads_and_pgi(out, schema, batch, options, 1)
}

#[cfg(feature = "test-utils")]
pub fn write_stripe_with_threads_and_pgi(
    out: &mut (impl Seek + Write),
    schema: &Schema,
    batch: &RowVector,
    options: &StripeOptions,
    threads: usize,
) -> Result<(StripeMeta, Vec<Option<TableHll>>), IoError> {
    let format_schema = goose_schema_from_ir(schema);
    let mut written = write_row_vector_stripe(
        out,
        schema,
        &format_schema,
        batch,
        options,
        StripeConcurrency::Explicit(threads),
    )?;
    for (col, pgi) in written.meta.columns.iter_mut().zip(written.page_indexes) {
        col.paged.page_index = write_block_span(out, &pgi).into_io()?;
    }
    Ok((written.meta, written.hlls))
}
