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

use std::collections::VecDeque;
use std::os::raw::c_int;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::StructArray;
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi::to_ffi;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;

use crate::IoError;
use crate::arrow_batch::arrow_schema_for_exchange;
use crate::arrow_batch::to_record_batch;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
#[cfg(feature = "test-utils")]
pub use crate::arrow_ffi::raw::ArrayPrivateData;
use crate::arrow_ffi::raw::ExportedStreamSource;
use crate::arrow_ffi::raw::exported_stream_get_next;
use crate::arrow_ffi::raw::ffi_array_into_arrow;
use crate::arrow_ffi::raw::ffi_schema_into_arrow;
use crate::arrow_ffi::raw::into_exported_stream;
#[cfg(feature = "test-utils")]
use crate::arrow_ffi::raw::release_exported_array;

/// # Safety
/// `array` must be null or point to a valid `ArrowArray` produced with [`ArrayPrivateData`].
#[cfg(feature = "test-utils")]
pub unsafe extern "C" fn release_arrow_array(array: *mut ArrowArray) {
    // SAFETY: Caller upholds the Arrow C Data `release` pointer contract for an exported array.
    unsafe { release_exported_array(array) }
}

struct StreamSource {
    schema: Schema,
    pending: VecDeque<RowVector>,
    source: Option<Box<dyn Iterator<Item = exn::Result<RowVector, IoError>> + Send>>,
}

impl ExportedStreamSource for StreamSource {
    fn export_schema(&mut self) -> exn::Result<ArrowSchema, IoError> {
        export_arrow_schema(&self.schema)
    }

    fn export_next(&mut self) -> exn::Result<ArrowArray, IoError> {
        if let Some(batch) = self.pending.pop_front() {
            return export_arrow_array(&batch);
        }
        let Some(batch) = self.source.as_mut().and_then(|source| source.next()) else {
            self.source = None;
            // A released empty array signals end of stream.
            return Ok(ArrowArray::empty());
        };
        let batch = batch?;
        validate_export(&batch, &self.schema)?;
        self.pending = split_arrow_batch(batch, i32::MAX as usize)?;
        let head = self
            .pending
            .pop_front()
            .expect("split retains an empty batch");
        export_arrow_array(&head)
    }

    fn clear_on_error(&mut self) {
        self.source = None;
        self.pending.clear();
    }
}

/// # Safety
/// `stream` and `out` must be null or point to valid Arrow C Stream / `ArrowArray` structs
/// conforming to the Arrow C Stream interface.
pub unsafe extern "C" fn stream_get_next(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowArray,
) -> c_int {
    // SAFETY: Caller upholds the Arrow C Stream `get_next` pointer contract.
    unsafe { exported_stream_get_next(stream, out) }
}

struct JsonByteCount(usize);

impl std::fmt::Write for JsonByteCount {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(s.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

fn arrow_utf8_cell_bytes(flat: &FlatVector, i: usize) -> exn::Result<usize, IoError> {
    match flat {
        FlatVector::Utf8 { views, nulls, .. } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            Ok(views[i].len as usize)
        }
        FlatVector::Binary { views, nulls, .. } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            Ok(views[i].0.len as usize)
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            let mut count = JsonByteCount(0);
            goose_ir::variant::json::write_variant_json_to(
                slices[i].as_variant(arena.as_slice()),
                &mut count,
            )
            .map_err(|_| IoError::overflow("Variant JSON exceeds Arrow offset capacity"))?;
            Ok(count.0)
        }
        _ => Ok(0),
    }
}

fn arrow_utf8_column_bytes(flat: &FlatVector, len: usize) -> exn::Result<usize, IoError> {
    if !flat.data_type().is_variable_width() {
        return Ok(0);
    }
    (0..len).try_fold(0usize, |total, row| {
        let bytes = arrow_utf8_cell_bytes(flat, row)?;
        Ok(total
            .checked_add(bytes)
            .ok_or_else(|| IoError::overflow("Arrow column size exceeds address space"))?)
    })
}

pub fn split_arrow_batch(
    batch: RowVector,
    byte_cap: usize,
) -> exn::Result<VecDeque<RowVector>, IoError> {
    let batch = batch.into_compact();
    let variables: Vec<_> = batch
        .columns
        .iter()
        .filter(|column| column.data_type().is_variable_width())
        .map(|column| column.to_flat())
        .collect();
    if variables.is_empty() {
        return Ok(VecDeque::from([batch]));
    }
    let mut sizes = vec![0usize; variables.len()];
    let mut row_bytes = sizes.clone();
    let mut chunks = VecDeque::new();
    let mut start = 0;
    for row in 0..batch.num_rows {
        let mut split = false;
        for (i, column) in variables.iter().enumerate() {
            let bytes = arrow_utf8_cell_bytes(column, row)?;
            if bytes > byte_cap {
                exn::bail!(IoError::overflow(
                    "One value exceeds Arrow stream UTF-8 offset limit"
                ));
            }
            row_bytes[i] = bytes;
            split |= bytes > byte_cap - sizes[i];
        }
        if split {
            chunks.push_back(batch.slice(start, row - start));
            start = row;
            sizes.fill(0);
        }
        for (total, bytes) in sizes.iter_mut().zip(&row_bytes) {
            *total += *bytes;
        }
    }
    if start == 0 {
        chunks.push_back(batch);
    } else {
        chunks.push_back(batch.slice(start, batch.num_rows - start));
    }
    Ok(chunks)
}

fn validate_export(batch: &RowVector, schema: &Schema) -> exn::Result<(), IoError> {
    batch
        .validate_schema(schema)
        .map_err(IoError::from_vector)?;
    for (field, column) in schema.fields.iter().zip(&batch.columns) {
        if !field.nullable
            && column.may_have_nulls()
            && batch.active_indices().any(|row| column.is_null(row))
        {
            exn::bail!(IoError::data_corruption(format!(
                "Null in non-nullable Arrow field '{}'",
                field.name
            )));
        }
    }
    Ok(())
}

fn export_struct_data(
    batch: &RowVector,
    large_flags: &[bool],
) -> exn::Result<(ArrowSchema, ArrowArray), IoError> {
    let arrow_schema = Arc::new(arrow_schema_for_exchange(&batch.schema, large_flags));
    let record_batch = to_record_batch(&arrow_schema, batch)?;
    let struct_array = if record_batch.num_columns() == 0 {
        StructArray::new_empty_fields(record_batch.num_rows(), None)
    } else {
        StructArray::from(record_batch)
    };
    let (ffi_array, ffi_schema) = to_ffi(&struct_array.into_data())
        .map_err(|e| IoError::data_corruption(format!("Arrow C Data export failed: {e}")))?;
    Ok((
        ffi_schema_into_arrow(ffi_schema),
        ffi_array_into_arrow(ffi_array),
    ))
}

/// Exports a Goose [`Schema`] as an Arrow C Data Interface struct schema (`+s`).
pub fn export_arrow_schema(schema: &Schema) -> exn::Result<ArrowSchema, IoError> {
    let arrow_schema = arrow_schema_for_exchange(schema, &[]);
    let ffi_schema = FFI_ArrowSchema::try_from(&arrow_schema)
        .map_err(|e| IoError::data_corruption(format!("Arrow C Schema export failed: {e}")))?;
    Ok(ffi_schema_into_arrow(ffi_schema))
}

/// Exports a Goose [`RowVector`] as an Apache Arrow C Data Interface struct [`ArrowArray`].
pub fn export_arrow_array(batch: &RowVector) -> exn::Result<ArrowArray, IoError> {
    validate_export(batch, &batch.schema)?;
    let compact = batch.compact();
    let (_, array) = export_struct_data(&compact, &[])?;
    Ok(array)
}

/// Exports both schema and batch into a paired `(ArrowSchema, ArrowArray)`.
pub fn export_arrow_batch(batch: &RowVector) -> exn::Result<(ArrowSchema, ArrowArray), IoError> {
    validate_export(batch, &batch.schema)?;
    let compact = batch.compact();
    let len = compact.num_rows;
    let mut large_flags = vec![false; compact.columns.len()];
    for (idx, col) in compact.columns.iter().enumerate() {
        if compact
            .schema
            .fields
            .get(idx)
            .is_some_and(|f| f.data_type == DataType::Null)
        {
            continue;
        }
        if col.data_type().is_variable_width() {
            let flat = col.to_flat();
            let total = arrow_utf8_column_bytes(&flat, len)?;
            large_flags[idx] = total > i32::MAX as usize;
        }
    }
    export_struct_data(&compact, &large_flags)
}

/// Exports a Goose [`Schema`] and sequence of [`RowVector`] batches as an [`ArrowArrayStream`].
pub fn export_arrow_stream(schema: Schema, batches: Vec<RowVector>) -> ArrowArrayStream {
    export_arrow_stream_from_iter(schema, batches.into_iter().map(Ok))
}

/// Exports a pull-based sequence of result batches. The iterator is released at the first
/// terminal error, at exhaustion, or when the consumer releases the stream.
pub fn export_arrow_stream_from_iter(
    schema: Schema,
    batches: impl Iterator<Item = exn::Result<RowVector, IoError>> + Send + 'static,
) -> ArrowArrayStream {
    into_exported_stream(Box::new(StreamSource {
        schema,
        pending: VecDeque::new(),
        source: Some(Box::new(batches)),
    }))
}
