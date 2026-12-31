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

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;
use parquet::arrow::arrow_writer::ArrowColumnWriter;
use parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::arrow_writer::PageKey;
use parquet::arrow::arrow_writer::PageStore;
use parquet::arrow::arrow_writer::PageStoreArgs;
use parquet::arrow::arrow_writer::PageStoreFactory;
use parquet::arrow::arrow_writer::compute_leaves;
use parquet::column::writer::ColumnCloseResult;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::writer::SerializedFileWriter;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::EncoderProfile;
use crate::arrow_batch::arrow_field;
use crate::opendal_store::upload::ObjectWriter;
use crate::opendal_store::upload::PART_BYTES;
use crate::opendal_store::upload::UPLOAD_CONCURRENCY;

pub(crate) fn storage_error(error: &parquet::errors::ParquetError) -> Option<IoError> {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = cause {
        if let Some(typed) = current
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .and_then(|e| e.downcast_ref::<IoError>())
        {
            return Some(typed.clone());
        }
        cause = current.source();
    }
    None
}

pub(crate) fn write_error(error: parquet::errors::ParquetError) -> IoError {
    storage_error(&error)
        .unwrap_or_else(|| IoError::internal(format!("Parquet write failed: {error}")))
}

// Arrow buffers each compressed page as two blobs, header then payload. Retain
// these boundaries until column close, when we can adjust the chunk and page
// index together. No file seek or second pass over uploaded data is needed.
#[derive(Debug, Default, Clone)]
struct PageBlobs(Arc<Mutex<Vec<Bytes>>>);

impl PageStore for PageBlobs {
    fn put(&mut self, value: Bytes) -> ParquetResult<PageKey> {
        let mut blobs = self.0.lock();
        let key = PageKey::new(blobs.len() as u64);
        blobs.push(value);
        Ok(key)
    }

    fn take(&mut self, key: PageKey) -> ParquetResult<Bytes> {
        Ok(std::mem::take(&mut self.0.lock()[key.get() as usize]))
    }

    fn memory_size(&self) -> usize {
        self.0.lock().iter().map(Bytes::len).sum()
    }
}

#[derive(Debug, Default)]
struct PageStores(Mutex<Vec<PageBlobs>>);

impl PageStoreFactory for PageStores {
    fn create(&self, _: &PageStoreArgs<'_>) -> ParquetResult<Box<dyn PageStore>> {
        let store = PageBlobs::default();
        self.0.lock().push(store.clone());
        Ok(Box::new(store))
    }
}

pub(crate) type EncodedColumn = (Bytes, ColumnCloseResult);

fn checksum_column(mut close: ColumnCloseResult, blobs: PageBlobs) -> ParquetResult<EncodedColumn> {
    let mut blobs = std::mem::take(&mut *blobs.0.lock());
    let invalid = || ParquetError::General("Unexpected Parquet page layout".into());
    if !blobs.len().is_multiple_of(2)
        || blobs.iter().map(Bytes::len).sum::<usize>() as u64 != close.bytes_written
    {
        return Err(invalid());
    }
    // Arrow emits the dictionary at fallback or close. Move that pair first,
    // preserving data page order on both sides of a dictionary fallback.
    let dict = close.metadata.dictionary_page_offset();
    if let Some(offset) = dict {
        let mut pos = 0;
        let page = blobs
            .as_chunks::<2>()
            .0
            .iter()
            .position(|[header, body]| {
                let found = pos == offset;
                pos += (header.len() + body.len()) as i64;
                found
            })
            .ok_or_else(invalid)?;
        blobs[..2 * (page + 1)].rotate_right(2);
    }
    let mut output = Vec::with_capacity(close.bytes_written as usize + 7 * (blobs.len() / 2));
    let mut dictionary_len = 0;
    let mut blobs = blobs.into_iter();
    let mut data_page = 0;
    while let Some(header) = blobs.next() {
        let payload = blobs.next().ok_or_else(invalid)?;
        let start = output.len();
        // Compact Thrift allows non-delta field IDs. Replace the outer STOP
        // with i32 field 4 (zigzag ID 8), the zigzag CRC and a new STOP.
        let Some((&0, fields)) = header.split_last() else {
            return Err(invalid());
        };
        output.extend_from_slice(fields);
        output.extend_from_slice(&[5, 8]);
        let crc = crc32fast::hash(&payload) as i32;
        let mut value = ((crc << 1) ^ (crc >> 31)) as u32;
        while value >= 128 {
            output.push(value as u8 | 128);
            value >>= 7;
        }
        output.extend_from_slice(&[value as u8, 0]);
        output.extend_from_slice(&payload);
        if dict.is_some() && start == 0 {
            dictionary_len = output.len();
        } else if let Some(index) = &mut close.offset_index {
            let loc = index
                .page_locations
                .get_mut(data_page)
                .ok_or_else(invalid)?;
            data_page += 1;
            loc.offset = start as i64;
            loc.compressed_page_size =
                i32::try_from(output.len() - start).map_err(|_| invalid())?;
        }
    }
    let bytes = output.len() as i64;
    let extra = bytes - close.metadata.compressed_size();
    let uncompressed = close.metadata.uncompressed_size() + extra;
    close.bytes_written = bytes as u64;
    close.metadata = close
        .metadata
        .into_builder()
        .set_total_compressed_size(bytes)
        .set_total_uncompressed_size(uncompressed)
        .build()?;
    Ok((
        output.into(),
        close.update_dictionary_location(dictionary_len)?,
    ))
}

pub(crate) struct GroupFactory {
    factory: Mutex<ArrowRowGroupWriterFactory>,
    stores: Arc<PageStores>,
}

impl GroupFactory {
    pub(crate) fn group(&self, index: usize) -> ParquetResult<EncodingGroup> {
        // Only writer allocation shares the factory. Encoding is independent.
        let factory = self.factory.lock();
        let writers = factory.create_column_writers(index);
        let stores = std::mem::take(&mut *self.stores.0.lock());
        Ok(EncodingGroup {
            writers: writers?,
            stores,
            rows: 0,
        })
    }
}

#[derive(Default)]
pub(crate) struct EncodingGroup {
    writers: Vec<ArrowColumnWriter>,
    stores: Vec<PageBlobs>,
    rows: usize,
}

impl EncodingGroup {
    pub(crate) fn write(&mut self, batch: &RecordBatch) -> ParquetResult<()> {
        let mut writers = self.writers.iter_mut();
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            for leaf in compute_leaves(field, array)? {
                writers
                    .next()
                    .ok_or_else(|| ParquetError::General("Parquet leaf count mismatch".into()))?
                    .write(&leaf)?;
            }
        }
        self.rows += batch.num_rows();
        Ok(())
    }

    pub(crate) fn close(self) -> ParquetResult<Vec<EncodedColumn>> {
        self.writers
            .into_iter()
            .zip(self.stores)
            .map(|(writer, blobs)| {
                let close = writer.close()?.close().clone();
                checksum_column(close, blobs)
            })
            .collect()
    }
}

pub(crate) fn append_group<W: Write + Send>(
    file: &mut SerializedFileWriter<W>,
    columns: Vec<EncodedColumn>,
) -> ParquetResult<()> {
    let mut group = file.next_row_group()?;
    for (data, close) in columns {
        group.append_column(&data, close)?;
    }
    group.close()?;
    Ok(())
}

pub(crate) struct CrcWriter<W: Write + Send> {
    file: SerializedFileWriter<W>,
    factory: GroupFactory,
    group: EncodingGroup,
}

impl<W: Write + Send> CrcWriter<W> {
    pub(crate) fn try_new_with_options(
        output: W,
        schema: Arc<ArrowSchema>,
        options: ArrowWriterOptions,
    ) -> ParquetResult<Self> {
        let stores = Arc::new(PageStores::default());
        let (file, factory) = parquet::arrow::ArrowWriter::try_new_with_options(
            output,
            schema,
            options.with_page_store_factory(stores.clone()),
        )?
        .into_serialized_writer()?;
        Ok(Self {
            file,
            factory: GroupFactory {
                factory: Mutex::new(factory),
                stores,
            },
            group: EncodingGroup::default(),
        })
    }

    pub(crate) fn into_serialized_writer(
        mut self,
    ) -> ParquetResult<(SerializedFileWriter<W>, GroupFactory)> {
        self.flush()?;
        Ok((self.file, self.factory))
    }

    pub(crate) fn write(&mut self, batch: &RecordBatch) -> ParquetResult<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rows = self.group.rows;
            if rows == 0 {
                self.group = self.factory.group(self.file.flushed_row_groups().len())?;
            }
            let props = self.file.properties();
            let limit = props.max_row_group_row_count().unwrap_or(usize::MAX);
            let bytes = props.max_row_group_bytes();
            let mut n = (batch.num_rows() - offset).min(limit - rows);
            if let Some(max) = bytes {
                // Measure the first row, then estimate how many more will fit.
                let size = self.in_progress_size();
                n = size.checked_div(rows).map_or(1, |avg| {
                    n.min((max.saturating_sub(size) / avg.max(1)).max(1))
                });
            }
            self.group.write(&batch.slice(offset, n))?;
            offset += n;
            if self.group.rows >= limit || bytes.is_some_and(|max| self.in_progress_size() >= max) {
                self.flush()?;
            }
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> ParquetResult<()> {
        if self.group.rows > 0 {
            append_group(&mut self.file, std::mem::take(&mut self.group).close()?)?;
        }
        Ok(())
    }

    pub fn memory_size(&self) -> usize {
        self.group
            .writers
            .iter()
            .map(ArrowColumnWriter::memory_size)
            .sum()
    }

    pub(crate) fn in_progress_size(&self) -> usize {
        self.group
            .writers
            .iter()
            .map(ArrowColumnWriter::get_estimated_total_bytes)
            .sum()
    }

    pub fn in_progress_rows(&self) -> usize {
        self.group.rows
    }
    pub(crate) fn bytes_written(&self) -> usize {
        self.file.bytes_written()
    }
    pub fn flushed_row_groups(&self) -> &[RowGroupMetaData] {
        self.file.flushed_row_groups()
    }
    pub fn inner(&self) -> &W {
        self.file.inner()
    }
    pub(crate) fn inner_mut(&mut self) -> &mut W {
        self.file.inner_mut()
    }

    pub(crate) fn finish(&mut self) -> ParquetResult<ParquetMetaData> {
        self.flush()?;
        self.file.finish()
    }

    pub(crate) fn into_inner(mut self) -> ParquetResult<W> {
        self.flush()?;
        self.file.into_inner()
    }
}

/// Streaming exports use the same encoding and checksum path as query sinks.
pub struct StreamingParquetWriter(AdaptiveParquetWriter);

impl StreamingParquetWriter {
    fn config(max_row_group_size: usize) -> AdaptiveEncoderConfig {
        AdaptiveEncoderConfig {
            row_group_rows_override: Some(max_row_group_size.max(1)),
            ..AdaptiveEncoderConfig::with_profile(EncoderProfile::FastQuery)
        }
    }

    pub fn new(
        path: &Path,
        schema: &Schema,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        Self::new_with_field_ids(path, schema, None, max_row_group_size)
    }

    pub fn new_remote(
        store: Arc<crate::OpenDalObjectStore>,
        key: String,
        schema: &Schema,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        let st = store.clone();
        let uri = key.clone();
        let writer = crate::run_io(async move {
            st.segment_writer(&uri, PART_BYTES, UPLOAD_CONCURRENCY)
                .await
        })?;
        let upload = ObjectWriter::buffered(store, key, writer, None, None);
        AdaptiveParquetWriter::new_remote(upload, schema, Self::config(max_row_group_size), None)
            .map(AdaptiveParquetWriter::without_sampling)
            .map(Self)
    }

    pub fn new_in_memory(schema: &Schema, max_row_group_size: usize) -> exn::Result<Self, IoError> {
        AdaptiveParquetWriter::new_in_memory(schema, Self::config(max_row_group_size), None)
            .map(AdaptiveParquetWriter::without_sampling)
            .map(Self)
    }

    pub fn new_with_field_ids(
        path: &Path,
        schema: &Schema,
        field_ids: Option<&[i32]>,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        AdaptiveParquetWriter::new_with_field_ids(
            path,
            schema,
            Self::config(max_row_group_size),
            field_ids,
        )
        .map(AdaptiveParquetWriter::without_sampling)
        .map(Self)
    }

    pub fn transform_arrow_schema(
        &mut self,
        transform: impl FnOnce(
            &crate::adaptive_encoder::ParquetEncodePlan,
            &mut ArrowSchema,
        ) -> exn::Result<(), IoError>,
    ) -> exn::Result<(), IoError> {
        self.0.transform_arrow_schema(transform)
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        self.0.write_batch(batch)
    }

    pub fn finish(self) -> exn::Result<(), IoError> {
        self.0.finish().map(|_| ())
    }

    pub fn finish_to_bytes(self) -> exn::Result<Vec<u8>, IoError> {
        self.0.finish_to_vec().map(|(bytes, _)| bytes)
    }
}

/// Writes `RowVector` batches to a Parquet file using `ArrowWriter` (isolated to this file).
pub fn write_parquet_file(
    path: &Path,
    schema: &Schema,
    batches: &[RowVector],
    max_row_group_size: usize,
) -> exn::Result<(), IoError> {
    let mut writer = StreamingParquetWriter::new(path, schema, max_row_group_size)?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}

/// Writes `RowVector` batches to a Parquet file with explicit Iceberg `PARQUET:field_id`
/// metadata.
pub fn write_parquet_file_with_field_ids(
    path: &Path,
    schema: &Schema,
    field_ids: &[i32],
    batches: &[RowVector],
    max_row_group_size: usize,
) -> exn::Result<(), IoError> {
    let mut writer = StreamingParquetWriter::new_with_field_ids(
        path,
        schema,
        Some(field_ids),
        max_row_group_size,
    )?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}

pub(crate) fn to_arrow_schema_with_field_ids(
    schema: &Schema,
    field_ids: Option<&[i32]>,
) -> exn::Result<ArrowSchema, IoError> {
    if let Some(ids) = field_ids
        && ids.len() != schema.fields.len()
    {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet field_id count ({}) does not match schema length ({})",
            ids.len(),
            schema.fields.len()
        ))));
    }
    let fields: exn::Result<Vec<ArrowField>, IoError> = schema
        .fields
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            if f.data_type == DataType::Null {
                exn::bail!(IoError::data_corruption(
                    "Cannot write Null data type to Parquet"
                ));
            }
            let mut field = if field_ids.is_some() && f.data_type == DataType::Variant {
                crate::format::nested_arrow::variant_field(&f.name, f.nullable)
            } else {
                arrow_field(f, "arrow.json")
            };
            if let Some(ids) = field_ids {
                field
                    .metadata_mut()
                    .insert("PARQUET:field_id".to_owned(), ids[idx].to_string());
            }
            Ok(field)
        })
        .collect();
    Ok(ArrowSchema::new(fields?))
}
