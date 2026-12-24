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

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::bitmap::SelectedIter;
use crate::bitmap::SelectivityVector;
use crate::error::VectorError;
use crate::vector::FlatVector;
use crate::vector::Vector;

/// A columnar batch of rows paired with an optional lazy `SelectivityVector`.
#[derive(Clone, Debug)]
pub struct RowVector {
    pub schema: Arc<Schema>,
    pub columns: Vec<Vector>,
    pub num_rows: usize,
    pub selection: Option<SelectivityVector>,
}

impl PartialEq for RowVector {
    fn eq(&self, other: &Self) -> bool {
        if self.schema != other.schema || self.active_rows() != other.active_rows() {
            return false;
        }
        let a = self.compact();
        let b = other.compact();
        a.columns == b.columns
    }
}

impl Eq for RowVector {}

impl RowVector {
    pub fn new(schema: Arc<Schema>, columns: Vec<Vector>) -> exn::Result<Self, VectorError> {
        let num_rows = columns.first().map_or(0, Vector::len);
        Self::new_with_rows(schema, columns, num_rows)
    }

    pub fn new_with_rows(
        schema: Arc<Schema>,
        mut columns: Vec<Vector>,
        num_rows: usize,
    ) -> exn::Result<Self, VectorError> {
        // Aggregates over an untyped NULL can return a typed all-null result.
        for (column, field) in columns.iter_mut().zip(&schema.fields) {
            if field.data_type == DataType::Null
                && column.data_type() != DataType::Null
                && column.may_have_nulls()
                && (column.broadcast_value().is_some()
                    || (0..column.len()).all(|i| column.is_null(i)))
            {
                *column = Vector::new_null(DataType::Null, column.len());
            }
        }
        let batch = Self {
            schema,
            columns,
            num_rows,
            selection: None,
        };
        batch.validate_columns(&batch.schema, true)?;
        Ok(batch)
    }

    /// Check the physical column layout before exposing buffers under a schema.
    pub fn validate_schema(&self, schema: &Schema) -> exn::Result<(), VectorError> {
        self.validate_columns(schema, false)
    }

    fn validate_columns(
        &self,
        schema: &Schema,
        allow_narrow_decimal: bool,
    ) -> exn::Result<(), VectorError> {
        let num_rows = self.num_rows;
        if schema.len() != self.columns.len() {
            exn::bail!(VectorError::type_mismatch(format!(
                "Schema column count ({}) != vector count ({})",
                schema.len(),
                self.columns.len()
            )));
        }
        for (i, col) in self.columns.iter().enumerate() {
            let physical = col.data_type();
            let declared = &schema.fields[i].data_type;
            // The executor can widen narrow coefficients. Arrow decimals require all 128 bits.
            let narrow = allow_narrow_decimal
                && physical == DataType::Int64
                && matches!(declared, DataType::Decimal(1..=18, _));
            if physical != *declared && !narrow {
                exn::bail!(VectorError::type_mismatch(format!(
                    "Column {i} has type {physical}, expected {declared}"
                )));
            }
            if col.len() != num_rows {
                exn::bail!(VectorError::internal(format!(
                    "Column {i} has {} rows, expected {num_rows}",
                    col.len()
                )));
            }
        }
        Ok(())
    }

    pub fn empty(schema: Arc<Schema>) -> Self {
        let cols = schema
            .fields
            .iter()
            .map(|f| Vector::new_null(f.data_type.clone(), 0))
            .collect();
        Self {
            schema,
            columns: cols,
            num_rows: 0,
            selection: None,
        }
    }

    pub fn with_selection(mut self, selection: SelectivityVector) -> Self {
        assert_eq!(selection.len(), self.num_rows);
        if selection.is_all_selected() {
            self.selection = None;
        } else {
            self.selection = Some(selection);
        }
        self
    }

    /// Indices into the original column buffers, in selected row order.
    pub fn active_indices(&self) -> SelectedIter<'_> {
        self.selection.as_ref().map_or(
            SelectedIter::Range(0..self.num_rows),
            SelectivityVector::iter_selected,
        )
    }

    pub fn active_rows(&self) -> usize {
        match &self.selection {
            None => self.num_rows,
            Some(sel) => sel.active_count(),
        }
    }

    pub fn column(&self, idx: usize) -> &Vector {
        &self.columns[idx]
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(offset.saturating_add(len) <= self.num_rows);
        let columns = self.columns.iter().map(|c| c.slice(offset, len)).collect();
        let selection = self.selection.as_ref().map(|s| s.slice(offset, len));
        Self {
            schema: Arc::clone(&self.schema),
            columns,
            num_rows: len,
            selection: selection.filter(|s| !s.is_all_selected()),
        }
    }

    /// Materializes only active selected rows into a dense `RowVector` with `selection = None`.
    ///
    /// Convention: streaming operators share buffers zero-copy (`slice`/`take_shared`); any
    /// operator retaining batches across batch boundaries calls `compact()` / `into_compact()`,
    /// which shrinks sparse sliced buffers/bitmaps, variable-width slabs, and sparse dictionaries
    /// (`> 64 KiB` and `< 25%` utilized) so small retained slices release oversized backing slabs
    /// while already-compact columns keep zero-copy `Arc` sharing.
    pub fn compact(&self) -> Self {
        if let Some(sel) = self.selection.as_ref().filter(|sel| !sel.is_all_selected()) {
            if sel.is_empty_selection() {
                return Self::empty(Arc::clone(&self.schema));
            }
            return self.take(&sel.to_indices());
        }
        self.clone().into_compact()
    }

    /// Reuse an owned dense batch's column descriptors while compacting its payload.
    pub fn into_compact(mut self) -> Self {
        if let Some(sel) = self.selection.take().filter(|sel| !sel.is_all_selected()) {
            if sel.is_empty_selection() {
                return Self::empty(self.schema);
            }
            return self.take(&sel.to_indices());
        }
        for column in &mut self.columns {
            if let Some(packed) = column.repack_sparse_slabs_opt() {
                *column = packed;
            }
        }
        self
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        self.gather(indices, Vector::take)
    }

    /// Gathers row descriptors while sharing variable-width payload storage. Suitable
    /// for short-lived kernel input; retaining consumers account for shared owners.
    pub fn take_shared(&self, indices: &[u32]) -> Self {
        self.gather(indices, Vector::take_shared)
    }

    /// Project and gather a recovery batch with one shared broadcast index buffer.
    pub fn gather_selected(
        &self,
        columns: &[usize],
        rows: &[u32],
    ) -> exn::Result<Self, VectorError> {
        let schema = self.schema.project(columns).map_err(VectorError::from)?;
        let mut zeros = None;
        let mut values = Vec::with_capacity(columns.len());
        for &i in columns {
            values.push(self.column(i).gather_with_indices(rows, &mut zeros)?);
        }
        Self::new_with_rows(Arc::new(schema), values, rows.len())
    }

    fn gather(&self, indices: &[u32], take: fn(&Vector, &[u32]) -> Vector) -> Self {
        let columns = self.columns.iter().map(|col| take(col, indices)).collect();
        Self {
            schema: Arc::clone(&self.schema),
            columns,
            num_rows: indices.len(),
            selection: None,
        }
    }

    pub fn get_row(&self, row: usize) -> Vec<ScalarValue> {
        self.columns.iter().map(|c| c.get_scalar(row)).collect()
    }

    pub fn concat(schema: Arc<Schema>, batches: &[RowVector]) -> exn::Result<Self, VectorError> {
        let materialized: Vec<_> = batches
            .iter()
            .filter(|b| b.active_rows() != 0)
            .map(|b| match &b.selection {
                Some(sel) if !sel.is_all_selected() => Cow::Owned(b.take_shared(&sel.to_indices())),
                _ => Cow::Borrowed(b),
            })
            .collect();
        if materialized.is_empty() {
            return Ok(Self::empty(schema));
        }
        if let Some(batch) = materialized
            .iter()
            .find(|batch| batch.columns.len() != schema.len())
        {
            exn::bail!(VectorError::type_mismatch(format!(
                "Cannot concatenate a batch with {} columns into a schema with {} columns",
                batch.columns.len(),
                schema.len(),
            )));
        }
        if materialized.len() == 1 {
            return Ok(materialized
                .into_iter()
                .next()
                .unwrap()
                .into_owned()
                .into_compact());
        }
        let mut columns = Vec::with_capacity(schema.len());
        let total_rows: usize = materialized.iter().map(|b| b.num_rows).sum();
        for (col_idx, field) in schema.fields.iter().enumerate() {
            let col_vecs: Vec<&Vector> = materialized.iter().map(|b| &b.columns[col_idx]).collect();
            let merged = Vector::concat(&field.data_type, &col_vecs)?;
            columns.push(merged.repack_sparse_slabs());
        }
        Self::new_with_rows(schema, columns, total_rows)
    }

    /// Visits retained allocations by identity so a collection of sliced or shared
    /// batches can charge each allocation exactly once while any reference is live.
    pub fn visit_allocations(&self, mut visit: impl FnMut(usize, usize)) {
        if let Some(sel) = &self.selection {
            sel.visit_allocations(&mut visit);
        }
        for col in &self.columns {
            col.visit_allocations(&mut visit);
        }
    }

    /// Visits retained allocations, reporting `(id, bytes, is_exclusive)` where `is_exclusive`
    /// is `true` only when every owning `Arc` along the backing path currently has `strong_count ==
    /// 1`.
    pub fn visit_allocations_classified(&self, mut visit: impl FnMut(usize, usize, bool)) {
        if let Some(sel) = &self.selection {
            sel.visit_allocations_classified(&mut visit);
        }
        for col in &self.columns {
            col.visit_allocations_classified(&mut visit);
        }
    }

    /// Lower bound on heap bytes released by removing this row batch from a buffer.
    /// Only uniquely owned backing allocations count. Multiple slices of one slab can
    /// conservatively understate what the buffer will free.
    pub fn exclusive_bytes(&self) -> usize {
        let mut bytes = size_of::<Self>() + self.columns.capacity() * size_of::<Vector>();
        for column in &self.columns {
            column.visit_backing::<true>(&mut |_, size| bytes = bytes.saturating_add(size));
        }
        bytes
    }

    /// Size of the emitted values in decoded form, excluding inaccessible rows and slab capacity.
    pub fn decoded_bytes(&self) -> usize {
        self.decoded_bytes_in_range(0..self.num_rows)
    }

    /// Computes the same charge for a slice without cloning any vectors or scalar constants.
    pub fn decoded_bytes_in_range(&self, range: std::ops::Range<usize>) -> usize {
        assert!(range.start <= range.end && range.end <= self.num_rows);
        let rows = match &self.selection {
            Some(_) if range.len() == self.num_rows => self.active_rows(),
            Some(sel) => sel.iter_selected().filter(|i| range.contains(i)).count(),
            None => range.len(),
        };
        self.columns
            .iter()
            .map(|col| col.decoded_bytes_for(range.clone(), self.selection.as_ref(), rows))
            .sum()
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut total =
            std::mem::size_of::<Self>() + self.columns.capacity() * std::mem::size_of::<Vector>();
        self.visit_allocations(|id, bytes| {
            if seen.insert(id) {
                total += bytes;
            }
        });
        total
    }

    /// Computes the logical byte footprint of this batch's live rows without charging unreferenced
    /// capacity from shared parent slabs.
    pub fn logical_byte_size(&self) -> usize {
        fn vector_logical_bytes(v: &Vector) -> usize {
            match v {
                Vector::Constant(c) => {
                    16 + match c.value() {
                        ScalarValue::Utf8(s) => s.len(),
                        ScalarValue::Binary(b) => b.len(),
                        ScalarValue::Variant(v) => v.as_bytes().len(),
                        _ => 16,
                    }
                }
                Vector::Dictionary(d) => {
                    if d.values.len() <= d.indices.len() {
                        d.indices.len() * 4
                            + d.nulls.as_ref().map_or(0, |b| b.len().div_ceil(8))
                            + vector_logical_bytes(&d.values.to_vector())
                    } else {
                        v.decoded_bytes()
                    }
                }
                Vector::Flat(f) => {
                    let nulls = f.nulls().map_or(0, |b| b.len().div_ceil(8));
                    let data = match f {
                        FlatVector::Boolean { len, .. } => len.div_ceil(8),
                        FlatVector::Int8 { .. } | FlatVector::UInt8 { .. } => f.len(),
                        FlatVector::Int16 { .. } | FlatVector::UInt16 { .. } => f.len() * 2,
                        FlatVector::UInt32 { .. } => f.len() * 4,
                        FlatVector::UInt64 { .. } => f.len() * 8,
                        FlatVector::Int32 { .. }
                        | FlatVector::Float32 { .. }
                        | FlatVector::Date32 { .. } => f.len() * 4,
                        FlatVector::Int64 { .. }
                        | FlatVector::Float64 { .. }
                        | FlatVector::TimestampMicros { .. } => f.len() * 8,
                        FlatVector::Decimal128 { .. } => f.len() * 16,
                        FlatVector::Utf8 { views, nulls, .. } => {
                            let ool: usize = views
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, view)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i))
                                        && !view.is_inline()
                                    {
                                        view.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            views.len() * 16 + ool
                        }
                        FlatVector::Binary { views, nulls, .. } => {
                            let ool: usize = views
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, view)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i))
                                        && !view.0.is_inline()
                                    {
                                        view.0.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            views.len() * 16 + ool
                        }
                        FlatVector::Variant { slices, nulls, .. } => {
                            let arena_live: usize = slices
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, s)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                        s.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            slices.len() * 8 + arena_live
                        }
                    };
                    nulls + data
                }
            }
        }
        let sel_bytes = self
            .selection
            .as_ref()
            .and_then(|s| s.bitmap())
            .map_or(0, |b| b.len().div_ceil(8));
        sel_bytes + self.columns.iter().map(vector_logical_bytes).sum::<usize>()
    }
}
