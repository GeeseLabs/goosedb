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

//! Engine `RowVector` stripe buffering adapter over `goose_format::stripe`.

use std::io::Seek;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use exn::Result;
use goose_format::catalog::OwnedTableEntry;
#[cfg(feature = "test-utils")]
use goose_format::paged::write_block_span;
use goose_format::schema::GooseSchema;
#[cfg(feature = "test-utils")]
use goose_format::schema::TableHll;
#[cfg(feature = "test-utils")]
pub use goose_format::stripe::EncodeThreads;
#[cfg(feature = "test-utils")]
use goose_format::stripe::StripeMeta;
use goose_format::stripe::StripeOptions;
use goose_format::stripe::WrittenStripe;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::encode::build_column_input;
use crate::goose_db::codec::encode::flat_column_closures;
use crate::goose_db::codec::encode::lane_payload;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::schema::fixed_bytes;
use crate::goose_db::codec::schema::goose_schema_from_ir;

const STRIPE_ALIGNMENT: usize = 4096;
const HARD_MAX_STRIPE_BYTES: usize = 64 << 20;
const SIZING_CHUNK_ROWS: usize = STRIPE_ALIGNMENT;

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
            build_column_input(
                flat,
                &schema.fields[i].data_type,
                getters[i]
                    .as_ref()
                    .map(|g| g as &dyn goose_format::paged::ByteSliceAccessor),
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
pub fn column_type_compatible(actual: &DataType, dst: &Field) -> bool {
    *actual == dst.data_type
        || (*actual == DataType::Null && dst.nullable)
        || (dst.data_type.is_narrow_decimal()
            && matches!(actual, DataType::Int32 | DataType::Int64))
}

pub(crate) struct StripeWriter {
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
    pub(crate) fn new(schema: &Schema, options: StripeOptions) -> Self {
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

    pub(crate) fn set_parallelism(
        &mut self,
        parallelism: usize,
        active_threads: Option<Arc<AtomicUsize>>,
    ) {
        self.parallelism = parallelism.max(1);
        self.active_threads = active_threads;
    }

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
