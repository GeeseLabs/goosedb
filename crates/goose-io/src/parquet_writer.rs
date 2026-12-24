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

use std::io::BufWriter;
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
use parquet::basic::Compression;
use parquet::column::writer::ColumnCloseResult;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;

use crate::arrow_batch::arrow_field;
use crate::arrow_batch::to_record_batch;
use crate::error::IoError;
use crate::local_io::AdmittedFile;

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

pub(crate) const PART_BYTES: usize = 8 << 20;
const OUTPUT_BUFFER: usize = 64 << 10;
const UPLOAD_CONCURRENCY: usize = 4;
/// In-flight parts, a pending part, the next input slice and the encoder buffer.
pub(crate) const UPLOAD_BYTES: usize = (UPLOAD_CONCURRENCY + 2) * PART_BYTES + OUTPUT_BUFFER;

pub(crate) fn reserve_upload(
    make: &goose_vector::SinkMemoryReservations,
) -> exn::Result<(goose_vector::SinkMemoryReservation, usize), IoError> {
    let mut charge = (make.create)();
    if make.target_work_bytes >= UPLOAD_BYTES {
        match charge(UPLOAD_BYTES) {
            Ok(()) => return Ok((charge, UPLOAD_CONCURRENCY)),
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {}
            Err(err) => return Err(err),
        }
    }
    // A serial writer needs only a pending part and the incoming slice.
    charge(2 * PART_BYTES + OUTPUT_BUFFER)?;
    Ok((charge, 1))
}

/// Dropping an unfinished attempt aborts multipart uploads.
pub(crate) struct ObjectWriter {
    wait: Option<goose_vector::source::SinkIoWait>,
    _reservation: Option<goose_vector::SinkMemoryReservation>,
    store: Arc<crate::OpenDalObjectStore>,
    key: String,
    writer: Option<opendal::Writer>,
}

pub(crate) type Upload = BufWriter<ObjectWriter>;

/// During suspension the upload belongs to the async task. If a sibling
/// fails, the scheduler can retire this driver before it polls the result.
struct InFlight(Option<opendal::Writer>);

// The transport captured the query deadline at open time. Give DELETE
// its own bounded cleanup window even after that deadline has expired.
pub(crate) async fn abort_upload(mut writer: opendal::Writer) {
    let deadline = goose_vector::QueryDeadline::after_ms(Some(15_000));
    let abort = crate::shuffle_store::ABORT_DEADLINE.scope(deadline, writer.abort());
    let _ = crate::object_store::before_deadline(deadline, async {
        Ok(crate::object_store::scope_io(deadline, abort).await)
    })
    .await;
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(writer) = self.0.take() {
            drop(crate::object_store::spawn_io(abort_upload(writer)));
        }
    }
}

impl crate::OpenDalObjectStore {
    /// Stream a new object with the same bounded multipart buffer and abort guard as sinks.
    pub fn upload_from(
        self: &Arc<Self>,
        key: &str,
        mut input: impl std::io::Read,
    ) -> exn::Result<(), IoError> {
        let mut writer = ObjectWriter::open(self.clone(), key.to_owned(), true, None, None, None)?;
        std::io::copy(&mut input, &mut writer).map_err(upload_error)?;
        ObjectWriter::complete(&mut writer)?;
        Ok(())
    }

    pub fn discard_upload(self: &Arc<Self>, key: String) {
        let store = self.clone();
        drop(crate::object_store::spawn_io(async move {
            if let Err(e) = store.delete_object(&key).await {
                log::warn!("Cannot remove staged object: {e}");
            }
        }));
    }
}

impl ObjectWriter {
    pub(crate) fn open(
        store: Arc<crate::OpenDalObjectStore>,
        key: String,
        exclusive: bool,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
        wait: Option<goose_vector::source::SinkIoWait>,
        reservation: Option<(goose_vector::SinkMemoryReservation, usize)>,
    ) -> exn::Result<Upload, IoError> {
        let (reservation, concurrency) = match reservation {
            Some((charge, depth)) => (Some(charge), depth),
            None => (None, UPLOAD_CONCURRENCY),
        };
        let st = store.clone();
        let uri = key.clone();
        let writer = wait_for_upload(wait, async move {
            st.staged_writer(&uri, PART_BYTES, concurrency, exclusive, cancelled)
                .await
        })?;
        Ok(Self::buffered(store, key, writer, wait, reservation))
    }

    fn buffered(
        store: Arc<crate::OpenDalObjectStore>,
        key: String,
        writer: opendal::Writer,
        wait: Option<goose_vector::source::SinkIoWait>,
        reservation: Option<goose_vector::SinkMemoryReservation>,
    ) -> Upload {
        BufWriter::with_capacity(
            OUTPUT_BUFFER,
            Self {
                store,
                key,
                writer: Some(writer),
                wait,
                _reservation: reservation,
            },
        )
    }

    pub(crate) fn complete(upload: &mut Upload) -> exn::Result<String, IoError> {
        upload.flush().map_err(upload_error)?;
        let inner = upload.get_mut();
        inner.send(None)?;
        inner.writer.take();
        Ok(inner.key.clone())
    }

    fn send(&mut self, data: Option<Vec<u8>>) -> exn::Result<(), IoError> {
        let writer = self
            .writer
            .take()
            .ok_or_else(|| IoError::transport("Upload already stopped"))?;
        let store = self.store.clone();
        let key = self.key.clone();
        let mut pending = InFlight(Some(writer));
        let (mut pending, result) = wait_for_upload(self.wait, async move {
            let writer = pending.0.as_mut().expect("active upload");
            let result = async {
                let _permit =
                    crate::object_store::before_deadline(crate::object_store::io_deadline(), {
                        store.admit_segment_part(&key, data.as_ref().map_or(0, Vec::len))
                    })
                    .await?;
                // The transport interrupts each request at the deadline or on cancellation,
                // but lets a dispatched multipart initiation return its upload ID first.
                // Dropping the write here instead could discard that ID and leave an upload
                // that no abort can name.
                match data {
                    Some(bytes) => writer.write(bytes).await,
                    None => writer.close().await.map(|_| ()),
                }
                .map_err(|e| crate::opendal_store::map_opendal_error(e, "write result", &key))
            }
            .await;
            Ok((pending, result))
        })?;
        self.writer = pending.0.take();
        // BufWriter retries buffered bytes on drop. A failed part must
        // never be submitted again by that implicit flush.
        if result.is_err() {
            self.abort();
        }
        result
    }

    fn abort(&mut self) {
        if let Some(writer) = self.writer.take() {
            crate::object_store::run_cleanup_io(abort_upload(writer));
        }
    }
}

pub(crate) fn upload_error(error: std::io::Error) -> IoError {
    error
        .get_ref()
        .and_then(|e| e.downcast_ref::<IoError>())
        .cloned()
        .unwrap_or_else(|| IoError::transport(error.to_string()))
}

// One result slot per writer. A suspended driver retains no compute grant.
// Dropping the slot on retirement cancels the future.
fn wait_for_upload<T: Send + 'static>(
    wait: Option<goose_vector::source::SinkIoWait>,
    future: impl Future<Output = exn::Result<T, IoError>> + Send + 'static,
) -> exn::Result<T, IoError> {
    use crate::io_channel::AsyncIoFutureSlot;
    use crate::io_channel::PollAsyncSlot;
    let Some(wait) = wait else {
        return crate::run_io(future);
    };
    let slot = AsyncIoFutureSlot::spawn(future);
    loop {
        match slot.poll() {
            PollAsyncSlot::Ready(result) => return result,
            PollAsyncSlot::Pending { signal, observed } => wait(signal, observed)?,
        }
    }
}

impl Write for ObjectWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = bytes.len().min(PART_BYTES);
        self.send(Some(bytes[..n].to_vec()))
            .map_err(|e| std::io::Error::other((*e).clone()))?;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for ObjectWriter {
    fn drop(&mut self) {
        self.abort();
    }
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

    pub(crate) fn memory_size(&self) -> usize {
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

    pub(crate) fn in_progress_rows(&self) -> usize {
        self.group.rows
    }
    pub(crate) fn bytes_written(&self) -> usize {
        self.file.bytes_written()
    }
    pub(crate) fn flushed_row_groups(&self) -> &[RowGroupMetaData] {
        self.file.flushed_row_groups()
    }
    pub(crate) fn inner(&self) -> &W {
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

enum StreamingTarget {
    Remote(CrcWriter<BufWriter<ObjectWriter>>),
    File(CrcWriter<AdmittedFile>),
    Memory(CrcWriter<Vec<u8>>),
}

/// Streaming Parquet file writer that bounds memory by writing `RowVector` batches incrementally.
pub struct StreamingParquetWriter {
    arrow_schema: Arc<ArrowSchema>,
    writer: StreamingTarget,
}

impl StreamingParquetWriter {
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
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, None)?);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(max_row_group_size.max(1)))
            .set_max_row_group_bytes(Some(64 << 20))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let st = store.clone();
        let uri = key.clone();
        let writer = crate::run_io(async move {
            st.segment_writer(&uri, PART_BYTES, UPLOAD_CONCURRENCY)
                .await
        })?;
        let upload = ObjectWriter::buffered(store, key, writer, None, None);
        let writer = CrcWriter::try_new_with_options(
            upload,
            arrow_schema.clone(),
            ArrowWriterOptions::new().with_properties(props),
        )
        .map_err(write_error)?;
        Ok(Self {
            arrow_schema,
            writer: StreamingTarget::Remote(writer),
        })
    }

    pub fn new_in_memory(schema: &Schema, max_row_group_size: usize) -> exn::Result<Self, IoError> {
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, None)?);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(max_row_group_size.max(1)))
            .set_max_row_group_bytes(Some(64 << 20))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let writer = CrcWriter::try_new_with_options(
            Vec::new(),
            Arc::clone(&arrow_schema),
            ArrowWriterOptions::new().with_properties(props),
        )
        .map_err(write_error)?;
        Ok(Self {
            arrow_schema,
            writer: StreamingTarget::Memory(writer),
        })
    }

    pub fn new_with_field_ids(
        path: &Path,
        schema: &Schema,
        field_ids: Option<&[i32]>,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                IoError::internal(format!("Failed to create dir {}: {e}", parent.display()))
            })?;
        }
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, field_ids)?);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(max_row_group_size.max(1)))
            .set_max_row_group_bytes(Some(64 << 20))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();

        let file = AdmittedFile::create(path).map_err(|e| crate::local_access_error(path, e))?;
        let writer = CrcWriter::try_new_with_options(
            file,
            Arc::clone(&arrow_schema),
            ArrowWriterOptions::new().with_properties(props),
        )
        .map_err(write_error)?;

        Ok(Self {
            arrow_schema,
            writer: StreamingTarget::File(writer),
        })
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        let compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }
        let rb = to_record_batch(&self.arrow_schema, &compact)?;
        match &mut self.writer {
            StreamingTarget::Remote(w) => w.write(&rb).map_err(write_error)?,
            StreamingTarget::File(w) => w.write(&rb).map_err(write_error)?,
            StreamingTarget::Memory(w) => w.write(&rb).map_err(write_error)?,
        }
        Ok(())
    }

    pub fn finish(self) -> exn::Result<(), IoError> {
        match self.writer {
            StreamingTarget::Remote(w) => {
                let mut upload = w.into_inner().map_err(write_error)?;
                ObjectWriter::complete(&mut upload)?;
                Ok(())
            }
            StreamingTarget::File(w) => {
                w.into_inner().map_err(write_error)?;
                Ok(())
            }
            StreamingTarget::Memory(w) => {
                w.into_inner().map_err(write_error)?;
                Ok(())
            }
        }
    }

    pub fn finish_to_bytes(self) -> exn::Result<Vec<u8>, IoError> {
        match self.writer {
            StreamingTarget::Memory(w) => w.into_inner().map_err(|e| {
                exn::Exn::new(IoError::internal(format!("ArrowWriter close error: {e}")))
            }),
            StreamingTarget::Remote(_) | StreamingTarget::File(_) => Err(exn::Exn::new(
                IoError::internal("finish_to_bytes requires an in-memory StreamingParquetWriter"),
            )),
        }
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
            let mut field = arrow_field(f, "arrow.json");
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
