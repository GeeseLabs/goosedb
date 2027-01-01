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

//! Arrow IPC stream exchange for typed query results.

use std::io::Read;
use std::io::Write;
use std::sync::Arc;

use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::DataType as A;
use arrow_schema::Schema as ArrowSchema;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::IoError;
use crate::arrow_batch::arrow_schema_for_exchange;
use crate::arrow_batch::ipc_array_to_vector;
use crate::arrow_batch::to_record_batch;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::arrow_ffi::VARIANT_EXTENSION_NAME;

const MAX_META: usize = 16 << 20;
const MAX_DATA: usize = i32::MAX as usize;
const MAX_ROWS: i64 = 4_194_304;
const MAX_COLLECT_ROWS: usize = 1 << 27;
const MAX_COLLECT_BATCHES: usize = 65_536;
const COLUMN_OVERHEAD: usize =
    std::mem::size_of::<goose_vector::Vector>() + 3 * std::mem::size_of::<usize>();

fn invalid(error: impl std::fmt::Display) -> IoError {
    IoError::data_corruption(format!("Invalid Arrow IPC stream: {error}"))
}

fn arrow_schema(schema: &Schema) -> ArrowSchema {
    arrow_schema_for_exchange(schema, &[])
}

pub(crate) fn is_json_extension(field: &arrow_schema::Field) -> bool {
    field
        .metadata()
        .get(ARROW_EXTENSION_NAME_KEY)
        .is_some_and(|ext| ext == VARIANT_EXTENSION_NAME || ext == "arrow.json")
}

pub(crate) fn goose_data_type_from_arrow(
    dt: &A,
    is_json_ext: bool,
    depth: usize,
) -> exn::Result<DataType, IoError> {
    if depth > 64 {
        exn::bail!(invalid("Arrow type nesting exceeds maximum depth"));
    }
    Ok(match dt {
        A::Null => DataType::Null,
        A::Boolean => DataType::Boolean,
        A::Int8 => DataType::Int8,
        A::Int16 => DataType::Int16,
        A::Int32 => DataType::Int32,
        A::Int64 | A::Time32(_) | A::Time64(_) | A::Duration(_) => DataType::Int64,
        A::UInt8 => DataType::UInt8,
        A::UInt16 => DataType::UInt16,
        A::UInt32 => DataType::UInt32,
        A::UInt64 => DataType::UInt64,
        A::Float16 | A::Float32 => DataType::Float32,
        A::Float64 => DataType::Float64,
        A::Date32 | A::Date64 => DataType::Date32,
        A::Timestamp(_, _) => DataType::TimestampMicros,
        A::Decimal128(p, s) if *p > 0 && *p <= 38 && *s >= 0 && *s <= *p as i8 => {
            DataType::Decimal(*p, *s)
        }
        A::Binary | A::LargeBinary | A::BinaryView => DataType::Binary,
        A::FixedSizeBinary(width) if *width >= 0 => DataType::Binary,
        A::Utf8 | A::LargeUtf8 | A::Utf8View if is_json_ext => DataType::Variant,
        A::Utf8 | A::LargeUtf8 | A::Utf8View => DataType::Utf8,
        A::Struct(fields) => {
            for f in fields {
                goose_data_type_from_arrow(f.data_type(), is_json_extension(f), depth + 1)?;
            }
            DataType::Variant
        }
        A::List(item) | A::LargeList(item) => {
            goose_data_type_from_arrow(item.data_type(), is_json_extension(item), depth + 1)?;
            DataType::Variant
        }
        A::FixedSizeList(item, size) if *size >= 0 => {
            goose_data_type_from_arrow(item.data_type(), is_json_extension(item), depth + 1)?;
            DataType::Variant
        }
        A::Map(entries, _) => {
            let A::Struct(entry_fields) = entries.data_type() else {
                exn::bail!(invalid("Arrow map entries must be a 2-field struct"));
            };
            if entry_fields.len() != 2 {
                exn::bail!(invalid("Arrow map entries must have key and value fields"));
            }
            goose_data_type_from_arrow(
                entry_fields[0].data_type(),
                is_json_extension(&entry_fields[0]),
                depth + 1,
            )?;
            goose_data_type_from_arrow(
                entry_fields[1].data_type(),
                is_json_extension(&entry_fields[1]),
                depth + 1,
            )?;
            DataType::Variant
        }
        A::Dictionary(key_dt, value_dt) => {
            if !matches!(
                key_dt.as_ref(),
                A::Int8
                    | A::Int16
                    | A::Int32
                    | A::Int64
                    | A::UInt8
                    | A::UInt16
                    | A::UInt32
                    | A::UInt64
            ) {
                exn::bail!(invalid(format!(
                    "unsupported Arrow dictionary index type {key_dt}"
                )));
            }
            goose_data_type_from_arrow(value_dt, is_json_ext, depth + 1)?
        }
        dt => exn::bail!(invalid(format!("unsupported column type {dt}"))),
    })
}

fn goose_schema(schema: &ArrowSchema) -> exn::Result<Schema, IoError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    for f in &schema.fields {
        let dt = goose_data_type_from_arrow(f.data_type(), is_json_extension(f), 0)?;
        fields.push(Field::new(f.name(), dt, f.is_nullable()));
    }
    Ok(Schema::new(fields))
}

/// Converts an Arrow [`ArrowSchema`] into a Goose [`Schema`].
pub fn schema_from_arrow(schema: &ArrowSchema) -> exn::Result<Schema, IoError> {
    goose_schema(schema)
}

/// Converts an Arrow [`arrow_array::RecordBatch`] into a Goose [`RowVector`] matching `schema`.
pub fn record_batch_to_row_vector(
    batch: &arrow_array::RecordBatch,
    schema: &Arc<Schema>,
) -> exn::Result<RowVector, IoError> {
    if batch.num_columns() != schema.len() {
        exn::bail!(invalid(format!(
            "record batch column count {} does not match schema length {}",
            batch.num_columns(),
            schema.len()
        )));
    }
    let cols = batch
        .columns()
        .iter()
        .zip(&schema.fields)
        .map(|(arr, f)| ipc_array_to_vector(arr, &f.data_type))
        .collect::<exn::Result<Vec<_>, _>>()?;
    RowVector::new_with_rows(Arc::clone(schema), cols, batch.num_rows())
        .map_err(IoError::from_vector)
}

pub struct ArrowIpcStreamWriter<W: Write> {
    writer: StreamWriter<W>,
    schema: Arc<ArrowSchema>,
    logical: Schema,
}

impl<W: Write> ArrowIpcStreamWriter<W> {
    pub fn new(writer: W, schema: &Schema) -> exn::Result<Self, IoError> {
        let logical = schema.clone();
        let schema = Arc::new(arrow_schema(schema));
        Ok(Self {
            logical,
            writer: StreamWriter::try_new(writer, &schema).map_err(invalid)?,
            schema,
        })
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        if *batch.schema != self.logical {
            exn::bail!(invalid("record batch schema mismatch"));
        }
        let batch = batch.compact();
        if batch.num_rows > MAX_ROWS as usize {
            exn::bail!(invalid("record batch exceeds row limit"));
        }
        self.writer
            .write(&to_record_batch(&self.schema, &batch)?)
            .map_err(invalid)?;
        Ok(())
    }

    pub fn finish(self) -> exn::Result<W, IoError> {
        Ok(self.writer.into_inner().map_err(invalid)?)
    }
}

pub struct ArrowIpcStreamReader<R: Read> {
    input: R,
    decoder: StreamDecoder,
    schema: Arc<Schema>,
    ended: bool,
    batch_limit: usize,
}

// Bound frame sizes before the decoder allocates any Arrow buffers.
fn read_frame(
    input: &mut impl Read,
    decoder: &mut StreamDecoder,
    batch_limit: usize,
) -> exn::Result<Option<Option<arrow_array::RecordBatch>>, IoError> {
    let mut header = [0; 4];
    let mut prefix = Vec::with_capacity(8);
    loop {
        match input.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(invalid(e).into()),
        }
    }
    input.read_exact(&mut header[1..]).map_err(invalid)?;
    prefix.extend(header);
    if header == [255; 4] {
        input.read_exact(&mut header).map_err(invalid)?;
        prefix.extend(header);
    }
    let len = u32::from_le_bytes(header) as usize;
    if len == 0 {
        return Ok(None);
    }
    if len > MAX_META {
        exn::bail!(invalid("metadata exceeds size limit"));
    }
    let offset = prefix.len();
    prefix.try_reserve_exact(len).map_err(invalid)?;
    prefix.resize(offset + len, 0);
    input.read_exact(&mut prefix[offset..]).map_err(invalid)?;
    let msg = arrow_ipc::root_as_message(&prefix[offset..]).map_err(invalid)?;
    let data_len = usize::try_from(msg.bodyLength()).map_err(invalid)?;
    if data_len > batch_limit {
        exn::bail!(invalid("body exceeds size limit"));
    }
    if let Some(batch) = msg.header_as_record_batch() {
        if !(0..=MAX_ROWS).contains(&batch.length()) {
            exn::bail!(invalid("record batch exceeds row limit"));
        }
        if batch.compression().is_some() {
            exn::bail!(invalid("compressed result streams are unsupported"));
        }
        // Charge each descriptor independently, including overlapping buffers, before the
        // Arrow decoder can align or copy their contents.
        let mut logical = 0usize;
        for buffer in batch.buffers().ok_or_else(|| invalid("missing buffers"))? {
            let offset = usize::try_from(buffer.offset()).map_err(invalid)?;
            let length = usize::try_from(buffer.length()).map_err(invalid)?;
            if offset.saturating_add(length) > data_len {
                exn::bail!(invalid("invalid buffer extent"));
            }
            logical = logical.saturating_add(length);
        }
        if logical > batch_limit {
            exn::bail!(invalid("batch buffers exceed limit"));
        }
    } else if msg.header_as_schema().is_none() || data_len != 0 {
        exn::bail!(invalid("expected a schema without a body"));
    }
    let offset = prefix.len();
    prefix.try_reserve_exact(data_len).map_err(invalid)?;
    // Read incrementally; a truncated body need not physically initialize its declared size.
    input
        .take(data_len as u64)
        .read_to_end(&mut prefix)
        .map_err(invalid)?;
    if prefix.len() != offset + data_len {
        exn::bail!(invalid("truncated body"));
    }
    let batch = decoder
        .decode(&mut Buffer::from_vec(prefix))
        .map_err(invalid)?;
    Ok(Some(batch))
}

impl<R: Read> ArrowIpcStreamReader<R> {
    pub fn new(input: R) -> exn::Result<Self, IoError> {
        Self::with_batch_limit(input, MAX_DATA)
    }
    /// Limit both wire buffers and decoded data per batch independently of stream length.
    pub fn with_batch_limit(mut input: R, limit: usize) -> exn::Result<Self, IoError> {
        let batch_limit = limit.min(MAX_DATA);
        let mut decoder = StreamDecoder::new();
        read_frame(&mut input, &mut decoder, batch_limit)?;
        let schema = decoder.schema().ok_or_else(|| invalid("missing schema"))?;
        Ok(Self {
            input,
            decoder,
            schema: Arc::new(goose_schema(&schema)?),
            ended: false,
            batch_limit,
        })
    }
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
    pub fn next_batch(&mut self) -> exn::Result<Option<RowVector>, IoError> {
        self.next_with_budget(self.batch_limit, MAX_ROWS as usize)
    }
    fn next_with_budget(
        &mut self,
        budget: usize,
        rows_left: usize,
    ) -> exn::Result<Option<RowVector>, IoError> {
        if self.ended {
            return Ok(None);
        }
        match read_frame(&mut self.input, &mut self.decoder, self.batch_limit)? {
            None => {
                self.decoder.finish().map_err(invalid)?;
                self.ended = true;
                Ok(None)
            }
            Some(None) => exn::bail!(invalid("expected record batch")),
            Some(Some(batch)) => {
                let n = batch.num_rows();
                if n > rows_left {
                    exn::bail!(invalid("result exceeds row limit"));
                }
                let mut charge = std::mem::size_of::<RowVector>();
                for (array, field) in batch.columns().iter().zip(&self.schema.fields) {
                    // Binary and text builders allocate descriptors as well as value bytes.
                    // Variant values also materialize a typed JSON representation.
                    let data = array.to_data();
                    let buffer_bytes = data
                        .buffers()
                        .iter()
                        .fold(0usize, |total, buffer| total.saturating_add(buffer.len()));
                    let (stride, multiplier) = match field.data_type {
                        DataType::Variant => (32usize, 16usize),
                        DataType::Binary | DataType::Utf8 => (16, 2),
                        _ => (0, 1),
                    };
                    charge = charge
                        .saturating_add(COLUMN_OVERHEAD)
                        .saturating_add(n.div_ceil(8))
                        .saturating_add(n.saturating_mul(stride))
                        .saturating_add(buffer_bytes.saturating_mul(multiplier));
                }
                if charge > budget {
                    exn::bail!(invalid("materialized batch exceeds byte limit"));
                }
                let cols = batch
                    .columns()
                    .iter()
                    .zip(&self.schema.fields)
                    .map(|(arr, f)| ipc_array_to_vector(arr, &f.data_type))
                    .collect::<exn::Result<Vec<_>, _>>()?;
                Ok(Some(
                    RowVector::new_with_rows(self.schema.clone(), cols, batch.num_rows())
                        .map_err(IoError::from_vector)?,
                ))
            }
        }
    }
}
pub fn encode_batches_to_arrow_ipc(
    schema: &Schema,
    batches: &[RowVector],
) -> exn::Result<Vec<u8>, IoError> {
    let mut writer = ArrowIpcStreamWriter::new(Vec::new(), schema)?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}
pub fn decode_batches_from_arrow_ipc<R: Read>(
    input: R,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    let mut reader = ArrowIpcStreamReader::new(input)?;
    let mut batches = Vec::new();
    let mut bytes = 0usize;
    let mut rows = 0usize;
    while let Some(batch) = reader.next_with_budget(MAX_DATA - bytes, MAX_COLLECT_ROWS - rows)? {
        rows += batch.num_rows;
        bytes = bytes
            .saturating_add(batch.approx_memory_bytes())
            .saturating_add(batch.columns.len().saturating_mul(COLUMN_OVERHEAD));
        if bytes > MAX_DATA || batches.len() >= MAX_COLLECT_BATCHES {
            exn::bail!(invalid("result exceeds collection limit"));
        }
        batches.push(batch);
    }
    Ok((reader.schema().clone(), batches))
}
