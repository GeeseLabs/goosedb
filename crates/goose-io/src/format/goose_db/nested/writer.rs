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

//! Sequential Arrow `StructArray`/`ListArray`/`MapArray` writer for nested `.goose` files.

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::StructArray;
use arrow_array::new_empty_array;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use bytes::Bytes;
use exn::Result;
use goose_format::ChildPageSpans;
use goose_format::NestedTree;
use goose_format::file::GooseContainerWriter;
use goose_format::file::GooseFileWriteReceipt;
use goose_format::paged::ByteSliceAccessor;
use goose_format::paged::ColumnInput;
use goose_format::paged::write_block_span;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::GooseSchema;
use goose_format::schema::TableHll;
use goose_format::stripe::ColumnChunkMeta;
use goose_format::stripe::StripeMeta;
use goose_format::stripe::StripeOptions;
use goose_format::stripe::encode_column_chunk;
use goose_format::stripe::encode_empty_column_chunk;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::format::arrow_batch::ipc_array_to_vector;
use crate::format::arrow_batch::to_record_batch;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::encode::build_column_input_with_nulls;
use crate::goose_db::codec::encode::flat_column_closures;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::nested::arrow_nulls_to_bitmap;
use crate::goose_db::nested::arrow_scalar_to_ir;
use crate::goose_db::nested::arrow_schema_to_goose_nested;
use crate::goose_db::nested::goose_leaf_to_ir_field;
use crate::goose_db::write::GooseWriteOptions;

fn extract_list_lengths_and_children<O: arrow_array::OffsetSizeTrait>(
    len: usize,
    offsets: &[O],
    nulls: Option<&NullBuffer>,
    values: &ArrayRef,
) -> Result<(Vec<u64>, Option<Bitmap>, ArrayRef), IoError> {
    let mut lengths = Vec::with_capacity(len);
    let mut needs_compact = false;
    for i in 0..len {
        let start = offsets[i].as_usize();
        let end = offsets[i + 1].as_usize();
        if nulls.is_some_and(|n| n.is_null(i)) {
            lengths.push(0);
            if end > start {
                needs_compact = true;
            }
        } else {
            lengths.push((end - start) as u64);
        }
    }
    let child_arr = if len == 0 {
        new_empty_array(values.data_type())
    } else if !needs_compact {
        let base = offsets[0].as_usize();
        let total = offsets[len].as_usize() - base;
        values.slice(base, total)
    } else {
        let mut indices = Vec::new();
        for i in 0..len {
            if nulls.is_none_or(|n| n.is_valid(i)) {
                let start = offsets[i].as_usize();
                let end = offsets[i + 1].as_usize();
                for pos in start..end {
                    indices.push(u32::try_from(pos).map_err(|_| {
                        IoError::overflow("List child compaction index exceeds u32")
                    })?);
                }
            }
        }
        let idx_arr = arrow_array::UInt32Array::from(indices);
        let mut parts: Vec<ArrayRef> = Vec::with_capacity(idx_arr.len());
        for i in 0..idx_arr.len() {
            parts.push(values.slice(idx_arr.value(i) as usize, 1));
        }
        if parts.is_empty() {
            new_empty_array(values.data_type())
        } else {
            concat_arrow_arrays(&parts, values.data_type())?
        }
    };
    Ok((lengths, arrow_nulls_to_bitmap(nulls), child_arr))
}

fn build_child_page_spans(lengths: &[u64], page_rows: usize) -> Result<ChildPageSpans, IoError> {
    let step = page_rows.max(1);
    let num_pages = lengths.len().div_ceil(step);
    let mut offsets = Vec::with_capacity(num_pages + 1);
    let mut acc = 0u64;
    offsets.push(0);
    for chunk in lengths.chunks(step) {
        for &l in chunk {
            acc = acc
                .checked_add(l)
                .ok_or_else(|| IoError::overflow("Nested child row offset exceeds u64"))?;
        }
        offsets.push(acc);
    }
    ChildPageSpans::new(offsets).into_io()
}

/// Sequential writer for immutable `.goose` files with nested Arrow `Struct`/`List`/`Map` schemas.
pub struct NestedGooseWriter<W> {
    container: GooseContainerWriter<W>,
    schema: GooseSchema,
    tree: NestedTree,
    stripe_opts: StripeOptions,
}

impl<W: Write> NestedGooseWriter<W> {
    /// Starts a fresh nested `.goose` stream at byte offset 0.
    pub fn new(
        out: W,
        arrow_schema: &ArrowSchema,
        options: GooseWriteOptions,
    ) -> Result<Self, IoError> {
        let (schema, tree) = arrow_schema_to_goose_nested(arrow_schema)?;
        let fmt_opts = options.to_format_options();
        let stripe_opts = fmt_opts.prepare(&schema).into_io()?;
        let mut container = GooseContainerWriter::new_stream(
            out,
            schema.clone(),
            fmt_opts,
            Vec::new(),
            BTreeMap::new(),
        )
        .into_io()?;
        if schema.has_nested_types() {
            container = container.with_nested_tree(tree.clone()).into_io()?;
        }
        Ok(Self {
            container,
            schema,
            tree,
            stripe_opts,
        })
    }

    /// Writes one non-empty Arrow `RecordBatch` as a `.goose` stripe.
    pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), IoError> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        if batch.num_columns() != self.tree.roots().len() {
            exn::bail!(IoError::type_mismatch(
                "RecordBatch root column count does not match nested Goose schema"
            ));
        }
        let num_cols = self.schema.fields.len();
        let mut sink = StripeColumnSink::with_capacity(num_cols);
        let schema = self.schema.clone();
        let tree = self.tree.clone();
        let stripe_opts = self.stripe_opts.clone();
        let (out, _table) = self.container.parts_mut();

        for (root_pos, &root_col) in tree.roots().iter().enumerate() {
            write_array_subtree(
                out,
                root_col,
                batch.column(root_pos),
                &schema,
                &tree,
                &stripe_opts,
                &mut sink,
            )?;
        }
        for (col, bloom) in sink.columns.iter_mut().zip(sink.pending_blooms) {
            if let Some(bytes) = bloom {
                col.bloom = Some(write_block_span(out, &bytes).into_io()?);
            }
        }
        let meta = StripeMeta {
            stripe_id: 0,
            num_rows: num_rows as u64,
            columns: sink.columns,
        };
        self.container
            .push_stripe(meta, &sink.hlls, sink.page_indexes)
            .into_io()
    }

    /// Flushes trailing contiguous `PGI1` page indexes, footer (`goose.nested_tree.v1`), and
    /// trailer (`FILE_INCOMPAT_NESTED_TYPES` when nested types exist).
    pub fn finish(self) -> Result<(W, GooseFileWriteReceipt), IoError> {
        self.container.finish().into_io()
    }
}

struct StripeColumnSink {
    columns: Vec<ColumnChunkMeta>,
    hlls: Vec<Option<TableHll>>,
    pending_blooms: Vec<Option<Bytes>>,
    page_indexes: Vec<Bytes>,
}

impl StripeColumnSink {
    fn with_capacity(num_cols: usize) -> Self {
        Self {
            columns: Vec::with_capacity(num_cols),
            hlls: Vec::with_capacity(num_cols),
            pending_blooms: Vec::with_capacity(num_cols),
            page_indexes: Vec::with_capacity(num_cols),
        }
    }

    fn push(&mut self, item: (ColumnChunkMeta, Option<TableHll>, Option<Bytes>, Bytes)) {
        self.columns.push(item.0);
        self.hlls.push(item.1);
        self.pending_blooms.push(item.2);
        self.page_indexes.push(item.3);
    }
}

fn write_array_subtree(
    out: &mut (impl Seek + Write),
    col_idx: usize,
    arr: &ArrayRef,
    schema: &GooseSchema,
    tree: &NestedTree,
    opts: &StripeOptions,
    sink: &mut StripeColumnSink,
) -> Result<(), IoError> {
    let field = &schema.fields[col_idx];
    match &field.logical_type {
        GooseLogicalType::Struct => {
            let sa = arr
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| IoError::type_mismatch("Expected Arrow StructArray"))?;
            let children = tree.children(col_idx);
            if sa.num_columns() != children.len() {
                exn::bail!(IoError::type_mismatch("StructArray field count mismatch"));
            }
            if sa.is_empty() {
                sink.push(encode_empty_column_chunk(out, field).into_io()?);
            } else {
                let vals = Bitmap::new_all_set(sa.len());
                let nulls = arrow_nulls_to_bitmap(sa.nulls());
                let input = ColumnInput::Bool {
                    values: bit_slice(&vals),
                    nulls: nulls.as_ref().map(bit_slice),
                };
                sink.push(encode_column_chunk(out, field, &input, opts).into_io()?);
            }
            for (child_col, child_arr) in children.into_iter().zip(sa.columns()) {
                write_array_subtree(out, child_col, child_arr, schema, tree, opts, sink)?;
            }
        }
        GooseLogicalType::List => {
            let (lengths, nulls, child_arr) =
                if let Some(la) = arr.as_any().downcast_ref::<ListArray>() {
                    extract_list_lengths_and_children(
                        la.len(),
                        la.value_offsets(),
                        la.nulls(),
                        la.values(),
                    )?
                } else if let Some(la) = arr.as_any().downcast_ref::<LargeListArray>() {
                    extract_list_lengths_and_children(
                        la.len(),
                        la.value_offsets(),
                        la.nulls(),
                        la.values(),
                    )?
                } else {
                    exn::bail!(IoError::type_mismatch(
                        "Expected Arrow ListArray or LargeListArray"
                    ));
                };
            if lengths.is_empty() {
                sink.push(encode_empty_column_chunk(out, field).into_io()?);
            } else {
                let input = ColumnInput::UInt64 {
                    values: &lengths,
                    nulls: nulls.as_ref().map(bit_slice),
                };
                let (mut c, h, b, pgi) = encode_column_chunk(out, field, &input, opts).into_io()?;
                let spans = build_child_page_spans(&lengths, opts.page_rows)?;
                let span_bytes = spans.encode().into_io()?;
                c.paged.offsets = Some(write_block_span(out, &span_bytes).into_io()?);
                sink.push((c, h, b, pgi));
            }
            let child_col = tree.children(col_idx)[0];
            write_array_subtree(out, child_col, &child_arr, schema, tree, opts, sink)?;
        }
        GooseLogicalType::Map => {
            let ma = arr
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| IoError::type_mismatch("Expected Arrow MapArray"))?;
            let entries_ref: ArrayRef = Arc::new(ma.entries().clone());
            let (lengths, nulls, compacted_entries) = extract_list_lengths_and_children(
                ma.len(),
                ma.value_offsets(),
                ma.nulls(),
                &entries_ref,
            )?;
            let kv_struct = compacted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| IoError::internal("Map entries must be StructArray"))?;
            if kv_struct.column(0).null_count() > 0 {
                exn::bail!(IoError::new(
                    ErrorCode::InvalidRequest,
                    "Goose Map key array contains null values"
                ));
            }
            if lengths.is_empty() {
                sink.push(encode_empty_column_chunk(out, field).into_io()?);
            } else {
                let input = ColumnInput::UInt64 {
                    values: &lengths,
                    nulls: nulls.as_ref().map(bit_slice),
                };
                let (mut c, h, b, pgi) = encode_column_chunk(out, field, &input, opts).into_io()?;
                let spans = build_child_page_spans(&lengths, opts.page_rows)?;
                let span_bytes = spans.encode().into_io()?;
                c.paged.offsets = Some(write_block_span(out, &span_bytes).into_io()?);
                sink.push((c, h, b, pgi));
            }
            let kids = tree.children(col_idx);
            write_array_subtree(out, kids[0], kv_struct.column(0), schema, tree, opts, sink)?;
            write_array_subtree(out, kids[1], kv_struct.column(1), schema, tree, opts, sink)?;
        }
        _ => {
            if arr.is_empty() {
                sink.push(encode_empty_column_chunk(out, field).into_io()?);
            } else {
                let ir_field = goose_leaf_to_ir_field(field)?;
                let vec = ipc_array_to_vector(arr, &ir_field.data_type).map_err(|e| {
                    IoError::internal(format!("Arrow array conversion failed: {e}"))
                })?;
                let flat = vec.to_flat();
                let (getter, shredder) = flat_column_closures(&flat, Some(&vec));
                let input = build_column_input_with_nulls(
                    &flat,
                    &ir_field.data_type,
                    flat.nulls(),
                    getter.as_ref().map(|g| g as &dyn ByteSliceAccessor),
                    shredder.as_deref(),
                );
                sink.push(encode_column_chunk(out, field, &input, opts).into_io()?);
            }
        }
    }
    Ok(())
}

fn concat_arrow_arrays(parts: &[ArrayRef], dt: &ArrowDataType) -> Result<ArrayRef, IoError> {
    if parts.is_empty() {
        return Ok(new_empty_array(dt));
    }
    if parts.len() == 1 {
        return Ok(Arc::clone(&parts[0]));
    }
    let single_field = Arc::new(ArrowField::new("v", dt.clone(), true));
    let schema = Arc::new(ArrowSchema::new(vec![single_field]));
    let mut vecs = Vec::with_capacity(parts.len());
    let (ir_dt, _) = arrow_scalar_to_ir(dt)?;
    for p in parts {
        vecs.push(
            ipc_array_to_vector(p, &ir_dt)
                .map_err(|e| IoError::internal(format!("Arrow compaction failed: {e}")))?,
        );
    }
    let refs: Vec<&Vector> = vecs.iter().collect();
    let merged = Vector::concat(&ir_dt, &refs).map_err(IoError::from_vector)?;
    let ir_schema = Arc::new(Schema::new(vec![Field::new("v", ir_dt, true)]));
    let rv = RowVector::new(ir_schema, vec![merged]).map_err(IoError::from_vector)?;
    let rb = to_record_batch(&schema, &rv)?;
    Ok(Arc::clone(rb.column(0)))
}
