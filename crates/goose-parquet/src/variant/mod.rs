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

//! Nested Parquet (`STRUCT`, `LIST`, `MAP`, `JSON`, Parquet `VARIANT`) schema mapping and
//! Arrow-to-Goose `FlatVector::Variant` decoding.

mod binary_variant;
mod legacy;
mod nested_projection;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    pub use super::binary_variant::Dictionary;
    pub use super::binary_variant::decode_value;
    pub use super::nested_projection::StructFilter;
    pub use super::nested_projection::StructFilters;
    pub use super::nested_projection::project_leaves;
    pub use super::nested_projection::static_filters;
    use super::*;

    pub fn arrow_map_key_to_string(keys: &dyn Array, row: usize) -> exn::Result<String, IoError> {
        super::arrow_map_key_to_string(keys, row, None)
    }
}

use std::sync::Arc;
use std::sync::OnceLock;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BooleanArray;
use arrow_array::FixedSizeListArray;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchReader;
use arrow_array::StructArray;
use arrow_array::cast::AsArray;
use arrow_array::types::Date32Type;
use arrow_array::types::Decimal128Type;
use arrow_array::types::Float16Type;
use arrow_array::types::Float32Type;
use arrow_array::types::Float64Type;
use arrow_array::types::Int8Type;
use arrow_array::types::Int16Type;
use arrow_array::types::Int32Type;
use arrow_array::types::Int64Type;
use arrow_array::types::Time32MillisecondType;
use arrow_array::types::Time32SecondType;
use arrow_array::types::Time64MicrosecondType;
use arrow_array::types::Time64NanosecondType;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::types::TimestampMillisecondType;
use arrow_array::types::TimestampNanosecondType;
use arrow_array::types::TimestampSecondType;
use arrow_array::types::UInt8Type;
use arrow_array::types::UInt16Type;
use arrow_array::types::UInt32Type;
use arrow_array::types::UInt64Type;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::VariantValue;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::parse_json_into;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::basic::LogicalType;
use parquet::basic::Repetition;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::schema::types::Type as ParquetType;

use crate::schema::checked_timestamp_millis;
use crate::schema::map_parquet_type;
use crate::schema::uuid_text;

/// Output shape of a projected root, with children in logical field order.
#[derive(Debug)]
pub enum Layout {
    Value,
    Struct(Vec<(String, Child)>),
    Element(Box<Layout>),
}

/// A physical child ordinal in the projected array or a supplied default.
#[derive(Debug)]
pub enum Child {
    Present(usize, Layout),
    Missing(VariantValue),
}

impl Layout {
    fn element(&self) -> Option<&Self> {
        if let Self::Element(layout) = self {
            Some(layout)
        } else {
            None
        }
    }
}

/// Cache one file’s physical schema and optional logical projections.
#[derive(Debug, Default, Clone)]
pub struct ArrowScanCache {
    metadata: OnceLock<ArrowReaderMetadata>,
    projections: std::collections::HashMap<usize, Arc<(Layout, Vec<usize>)>>,
}

impl ArrowScanCache {
    pub fn schema(
        &self,
        metadata: &ParquetMetaData,
    ) -> exn::Result<arrow_schema::SchemaRef, IoError> {
        Ok(Arc::clone(arrow_metadata(metadata, Some(self))?.schema()))
    }

    /// Bind the output layout to the physical leaves selected for a root.
    pub fn set_projection(&mut self, root: usize, layout: Layout, leaves: Vec<usize>) {
        self.projections.insert(root, Arc::new((layout, leaves)));
    }

    pub fn projection(&self, root: usize) -> Option<&(Layout, Vec<usize>)> {
        self.projections.get(&root).map(Arc::as_ref)
    }
}

fn arrow_metadata(
    metadata: &ParquetMetaData,
    cache: Option<&ArrowScanCache>,
) -> exn::Result<ArrowReaderMetadata, IoError> {
    if let Some(metadata) = cache.and_then(|cache| cache.metadata.get()) {
        return Ok(metadata.clone());
    }
    // Decode the Parquet physical and logical types. An embedded Arrow schema can request
    // dictionary, Decimal32/64/256, Date64 or duration arrays, but the table schema and the
    // scalar decoder both derive their types from the Parquet annotations alone.
    let metadata = ArrowReaderMetadata::try_new(
        Arc::new(metadata.clone()),
        ArrowReaderOptions::new().with_skip_arrow_metadata(true),
    )
    .map_err(crate::parquet_error_to_io)?;
    if let Some(cache) = cache {
        let _ = cache.metadata.set(metadata.clone());
    }
    Ok(metadata)
}

pub(crate) fn supports_struct_filter(meta: &ParquetMetaData, schema: &Schema, expr: &Expr) -> bool {
    !nested_projection::static_filters(meta, schema, std::slice::from_ref(expr))
        .pushdown
        .is_empty()
}

fn nested_field(field: &ParquetType) -> bool {
    field.is_group() || field.get_basic_info().repetition() == Repetition::REPEATED
}

pub fn has_nested_parquet_fields(meta: &ParquetMetaData) -> bool {
    meta.file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .any(|field| nested_field(field))
}

/// The native decoder addresses physical leaf columns. Convert scalar roots to leaf indices
/// when nested columns exist elsewhere in the file.
pub fn native_scalar_layout(
    meta: &ParquetMetaData,
    full_schema: &Schema,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
    projection: &[usize],
) -> Option<(Schema, Vec<usize>)> {
    let roots = meta
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let filters =
        crate::filter::collect_table_early_predicates(full_schema, runtime_filters, scan_filters);
    if projection
        .iter()
        .copied()
        .chain(filters.into_iter().map(|(index, _)| index))
        .any(|index| roots.get(index).is_none_or(|field| nested_field(field)))
    {
        return None;
    }

    if !nested_projection::static_filters(meta, full_schema, scan_filters)
        .pushdown
        .is_empty()
    {
        return None;
    }
    let mut root_to_leaf = Vec::with_capacity(roots.len());
    let mut fields = Vec::new();
    for (root, parquet_field) in roots.iter().enumerate() {
        root_to_leaf.push(fields.len());
        if nested_field(parquet_field) {
            fields.extend((0..count_parquet_leaves(parquet_field)).map(|leaf| {
                Field::new(format!("\0unused_leaf_{root}_{leaf}"), DataType::Null, true)
            }));
        } else {
            fields.push(full_schema.fields.get(root)?.clone());
        }
    }
    let native_projection = projection
        .iter()
        .map(|&index| root_to_leaf[index])
        .collect();
    Some((Schema::new(fields), native_projection))
}

fn is_arrow_variant_extension(field: &arrow_schema::Field) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|ext| {
            matches!(
                ext.as_str(),
                "arrow.json" | "parquet.variant" | "goose.variant"
            )
        })
}

/// Maps top-level Parquet fields (both flat primitives and nested `STRUCT`/`LIST`/`MAP`/`JSON`)
/// to a Goose IR [`Schema`].
pub fn top_level_parquet_schema_lenient(
    meta: &ParquetMetaData,
) -> exn::Result<(Schema, Vec<Option<IoError>>), IoError> {
    let parquet_schema = meta.file_metadata().schema_descr();
    let root_fields = parquet_schema.root_schema().get_fields();
    let arrow_schema_opt = parquet::arrow::parquet_to_arrow_schema(
        parquet_schema,
        meta.file_metadata().key_value_metadata(),
    )
    .ok();

    let mut fields = Vec::with_capacity(root_fields.len());
    let mut errors = Vec::with_capacity(root_fields.len());
    let mut leaf_cursor = 0usize;
    let leaves = parquet_schema.columns();

    for (root_idx, pq_field) in root_fields.iter().enumerate() {
        let nullable = pq_field.get_basic_info().repetition() != Repetition::REQUIRED;
        let is_nested =
            pq_field.is_group() || pq_field.get_basic_info().repetition() == Repetition::REPEATED;
        let leaf_count = count_parquet_leaves(pq_field);
        if is_nested {
            // The structural decoder works on complete Arrow roots, but a projected
            // structure may not contain an unsupported scalar leaf.
            errors.push(
                leaves[leaf_cursor..leaf_cursor + leaf_count]
                    .iter()
                    .find_map(|leaf| map_parquet_type(leaf).err().map(|error| (*error).clone())),
            );
            fields.push(Field::new(
                pq_field.name().to_string(),
                DataType::Variant,
                nullable,
            ));
        } else {
            let col_descr = leaves.get(leaf_cursor).ok_or_else(|| {
                IoError::data_corruption("Parquet leaf descriptor index out of bounds")
            })?;
            let arrow_ext_variant = arrow_schema_opt
                .as_ref()
                .and_then(|s| s.fields().get(root_idx))
                .is_some_and(|af| is_arrow_variant_extension(af));
            let (dt, error) = if arrow_ext_variant {
                (DataType::Variant, None)
            } else {
                match map_parquet_type(col_descr) {
                    Ok(dt) => (dt, None),
                    Err(error) => (DataType::Null, Some((*error).clone())),
                }
            };
            errors.push(error);
            fields.push(Field::new(pq_field.name().to_string(), dt, nullable));
        }
        leaf_cursor += leaf_count;
    }
    Ok((Schema::new(fields), errors))
}

/// Leaf spans for top-level fields, including every leaf of a nested root.
pub fn root_leaf_ranges(meta: &ParquetMetaData) -> Vec<std::ops::Range<usize>> {
    let mut start = 0;
    meta.file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .map(|field| {
            let end = start + count_parquet_leaves(field);
            let range = start..end;
            start = end;
            range
        })
        .collect()
}

fn count_parquet_leaves(t: &ParquetType) -> usize {
    match t {
        ParquetType::PrimitiveType { .. } => 1,
        ParquetType::GroupType { fields, .. } => {
            fields.iter().map(|f| count_parquet_leaves(f)).sum()
        }
    }
}

/// Logical inputs for decoding a window within one row group.
pub struct ArrowRows<'a> {
    pub row_group_idx: usize,
    pub start_row_in_rg: usize,
    pub num_rows: usize,
    pub rg_file_row_offset: u64,
    pub full_schema: &'a Schema,
    pub runtime_filters: &'a [RuntimeFilter],
    pub scan_filters: &'a [Expr],
    pub struct_leaf_paths: Option<&'a std::collections::HashMap<usize, Vec<Vec<String>>>>,
    pub delete_positions: Option<&'a dyn Fn(u64) -> bool>,
}

/// Decodes a Parquet morsel containing nested (`STRUCT`/`LIST`/`MAP`) columns via
/// `ParquetRecordBatchReaderBuilder`, converting nested Arrow arrays into `FlatVector::Variant`.
#[expect(
    clippy::too_many_arguments,
    reason = "The source, metadata and cache are independent of output and selection"
)]
pub fn read_arrow_rows<T: parquet::file::reader::ChunkReader + Clone + 'static>(
    source: T,
    morsel: &ArrowRows<'_>,
    metadata: &ParquetMetaData,
    cache: Option<&ArrowScanCache>,
    proj_indices: &[usize],
    proj_schema: &Arc<Schema>,
    batch_size: usize,
    selected: Option<&[u32]>,
) -> exn::Result<Vec<RowVector>, IoError> {
    let scan = ArrowScan {
        metadata: arrow_metadata(metadata, cache)?,
        morsel,
        cache,
        predicates: crate::filter::collect_table_early_predicates(
            morsel.full_schema,
            morsel.runtime_filters,
            morsel.scan_filters,
        ),
        struct_filters: nested_projection::static_filters(
            metadata,
            morsel.full_schema,
            morsel.scan_filters,
        ),
        batch_size,
    };
    scan.read(source, proj_indices, proj_schema, selected)
}

struct ArrowScan<'a> {
    metadata: ArrowReaderMetadata,
    morsel: &'a ArrowRows<'a>,
    cache: Option<&'a ArrowScanCache>,
    predicates: Vec<(usize, Vec<crate::decoder::EarlyPredicate>)>,
    struct_filters: nested_projection::StructFilters,
    batch_size: usize,
}

impl ArrowScan<'_> {
    fn read<T: parquet::file::reader::ChunkReader + Clone + 'static>(
        &self,
        source: T,
        projection: &[usize],
        schema: &Arc<Schema>,
        selected: Option<&[u32]>,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let mut rows = Vec::new();
        let late = selected.is_none()
            && self.morsel.num_rows <= u32::MAX as usize
            && (!self.predicates.is_empty()
                || !self.struct_filters.pushdown.is_empty()
                || self.morsel.delete_positions.is_some())
            && projection.iter().any(|col| {
                !self.predicates.iter().any(|(key, _)| key == col)
                    && !self.struct_filters.pushdown.iter().any(|f| f.root == *col)
            });
        let selected = if late {
            let mut offset = 0;
            self.decode(
                source.clone(),
                &[],
                &Arc::new(Schema::new(vec![])),
                None,
                |batch| {
                    match batch.selection {
                        Some(active) => {
                            rows.extend(active.iter_selected().map(|i| (offset + i) as u32))
                        }
                        None => rows.extend((offset..offset + batch.num_rows).map(|i| i as u32)),
                    }
                    offset += batch.num_rows;
                },
            )?;
            Some(rows.as_slice())
        } else {
            selected
        };
        let mut result = Vec::new();
        if selected.is_none_or(|rows| !rows.is_empty()) {
            self.decode(source, projection, schema, selected, |batch| {
                if batch.active_rows() != 0 {
                    result.push(batch);
                }
            })?;
        }
        Ok(result)
    }

    fn decode<T: parquet::file::reader::ChunkReader + Clone + 'static>(
        &self,
        source: T,
        proj_indices: &[usize],
        proj_schema: &Arc<Schema>,
        selected: Option<&[u32]>,
        mut emit: impl FnMut(RowVector),
    ) -> exn::Result<(), IoError> {
        let morsel = self.morsel;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            source.clone(),
            self.metadata.clone(),
        );
        let parquet_schema = builder.parquet_schema().clone();
        let predicates = &self.predicates;
        let struct_filters = &self.struct_filters;
        let mut decoded_indices = proj_indices.to_vec();
        if selected.is_none() {
            decoded_indices.extend(predicates.iter().map(|(index, _)| *index));
            decoded_indices.extend(struct_filters.pushdown.iter().map(|filter| filter.root));
        }
        decoded_indices.sort_unstable();
        decoded_indices.dedup();
        let roots = parquet_schema.root_schema().get_fields();
        let mut root_leaf_start = Vec::with_capacity(roots.len());
        let mut leaf_start = 0;
        for field in roots {
            root_leaf_start.push(leaf_start);
            leaf_start += count_parquet_leaves(field);
        }
        // The Arrow reader represents legacy timestamps as i64 nanoseconds. Decode these
        // roots with the checked microsecond conversion before Arrow's range can wrap them.
        let legacy_leaves: Vec<_> = decoded_indices
            .iter()
            .map(|&root| {
                let field = roots.get(root)?;
                (!nested_field(field) && field.get_physical_type() == PhysicalType::INT96)
                    .then_some(root_leaf_start[root])
            })
            .collect();
        let arrow_roots = decoded_indices
            .iter()
            .copied()
            .zip(&legacy_leaves)
            .filter_map(|(root, legacy)| legacy.is_none().then_some(root))
            .collect::<Vec<_>>();
        let variant_roots: Vec<_> = decoded_indices
            .iter()
            .map(|&root| {
                matches!(
                    roots[root].get_basic_info().logical_type_ref(),
                    Some(LogicalType::Variant(_))
                )
            })
            .collect();
        let mask = nested_projection::project_leaves(
            &parquet_schema,
            builder.metadata().row_group(morsel.row_group_idx),
            &arrow_roots,
            proj_indices,
            predicates,
            struct_filters,
            morsel.struct_leaf_paths,
        );
        // Each evolved root has its own projected physical children and logical layout.
        let evolution = decoded_indices
            .iter()
            .map(|root| self.cache.and_then(|c| c.projection(*root)))
            .collect::<Vec<_>>();
        let mask = if evolution.iter().any(Option::is_some) {
            let mut leaves = Vec::new();
            for (&root, selected) in decoded_indices.iter().zip(&evolution) {
                if let Some((_, selected)) = selected {
                    leaves.extend_from_slice(selected);
                } else {
                    let end = root_leaf_start
                        .get(root + 1)
                        .copied()
                        .unwrap_or(parquet_schema.num_columns());
                    leaves.extend(
                        (root_leaf_start[root]..end).filter(|&leaf| mask.leaf_included(leaf)),
                    );
                }
            }
            parquet::arrow::ProjectionMask::leaves(&parquet_schema, leaves)
        } else {
            mask
        };
        for index in (0..parquet_schema.num_columns()).filter(|&i| mask.leaf_included(i)) {
            crate::decoder::fallback::charge_column(
                builder.metadata().row_group(morsel.row_group_idx),
                index,
            )?;
        }
        let nested_legacy = (0..parquet_schema.num_columns())
            .filter(|&leaf| {
                mask.leaf_included(leaf)
                    && parquet_schema.column(leaf).physical_type() == PhysicalType::INT96
            })
            .collect::<Vec<_>>();
        let legacy = if legacy_leaves.iter().any(Option::is_some) || !nested_legacy.is_empty() {
            let physical = SerializedFileReader::new(source).map_err(crate::parquet_error_to_io)?;
            let row_group = physical
                .get_row_group(morsel.row_group_idx)
                .map_err(crate::parquet_error_to_io)?;
            legacy::validate_selected(
                row_group.as_ref(),
                builder.schema(),
                &nested_legacy,
                morsel.start_row_in_rg,
                morsel.num_rows,
            )?;
            legacy_leaves
                .iter()
                .map(|index| {
                    index
                        .map(|index| {
                            crate::decoder::fallback::decode_rg_column_slice(
                                row_group.as_ref(),
                                index,
                                &DataType::TimestampMicros,
                                morsel.start_row_in_rg,
                                morsel.num_rows,
                            )
                        })
                        .transpose()
                })
                .collect::<exn::Result<Vec<_>, IoError>>()?
        } else {
            Vec::new()
        };
        let decoded_schema = Arc::new(
            morsel
                .full_schema
                .project(&decoded_indices)
                .map_err(IoError::from)?,
        );
        let position = |index| {
            decoded_indices
                .binary_search(&index)
                .expect("included root")
        };
        let mut selectors = Vec::new();
        let mut cursor = 0;
        let mut add = |start: usize, len| {
            if start > cursor {
                selectors.push(RowSelector::skip(start - cursor));
            }
            selectors.push(RowSelector::select(len));
            cursor = start + len;
        };
        if let Some(rows) = selected {
            for run in rows.chunk_by(|a, b| a.checked_add(1) == Some(*b)) {
                add(morsel.start_row_in_rg + run[0] as usize, run.len());
            }
        } else {
            add(morsel.start_row_in_rg, morsel.num_rows);
        }
        let legacy = if let Some(rows) = selected {
            legacy
                .into_iter()
                .map(|v| v.map(|v| v.take(rows)))
                .collect()
        } else {
            legacy
        };
        let uuid_leaves: Vec<_> = parquet_schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(index, _)| mask.leaf_included(*index))
            .map(|(_, column)| matches!(column.logical_type_ref(), Some(LogicalType::Uuid)))
            .collect();
        let reader = builder
            .with_row_groups(vec![morsel.row_group_idx])
            .with_row_selection(RowSelection::from(selectors))
            .with_projection(mask)
            .with_batch_size(self.batch_size.max(1))
            .build()
            .map_err(crate::parquet_error_to_io)?;

        let uuid_roots = UuidLayout::project(reader.schema().fields(), &uuid_leaves)?;
        let mut offset = 0;
        for rb in reader {
            let rb =
                rb.map_err(|error| crate::decode_error_to_io("Parquet arrow batch read", &error))?;
            let rv = record_batch_to_row_vector(
                &rb,
                &decoded_schema,
                &legacy,
                &uuid_roots,
                &variant_roots,
                &evolution,
                offset,
            )?;
            let mut active = SelectivityVector::all(rv.num_rows);
            if selected.is_none() {
                if let Some(deleted) = &morsel.delete_positions {
                    let batch_file_start =
                        morsel.rg_file_row_offset + (morsel.start_row_in_rg + offset) as u64;
                    let mut bits = MutableBitmap::with_capacity(rv.num_rows);
                    for row in 0..rv.num_rows {
                        bits.push(!deleted(batch_file_start + row as u64));
                    }
                    active = SelectivityVector::from_bitmap(bits.freeze());
                }
                for (index, predicates) in predicates {
                    active = crate::decoder::eval_early_predicates(
                        predicates,
                        &rv.columns[position(*index)],
                        Some(&active),
                    )?;
                }
                for filter in &struct_filters.pushdown {
                    active = filter.apply(&rv, position(filter.root), active)?;
                }
            }
            offset += rv.num_rows;
            let columns = proj_indices
                .iter()
                .map(|index| rv.columns[position(*index)].clone())
                .collect();
            let batch = RowVector::new_with_rows(Arc::clone(proj_schema), columns, rv.num_rows)
                .map_err(IoError::from_vector)?;
            emit(batch.with_selection(active));
        }
        Ok(())
    }
}

fn record_batch_to_row_vector(
    rb: &RecordBatch,
    schema: &Arc<Schema>,
    legacy: &[Option<Vector>],
    uuid_roots: &[Option<UuidLayout>],
    variant_roots: &[bool],
    evolution: &[Option<&(Layout, Vec<usize>)>],
    offset: usize,
) -> exn::Result<RowVector, IoError> {
    let num_rows = rb.num_rows();
    let mut cols = Vec::with_capacity(schema.len());
    let mut arrow_idx = 0;
    for (idx, field) in schema.fields.iter().enumerate() {
        let vec = if let Some(Some(values)) = legacy.get(idx) {
            values.slice(offset, num_rows)
        } else {
            let arr = rb.column(arrow_idx);
            let uuid = uuid_roots.get(arrow_idx).and_then(Option::as_ref);
            arrow_idx += 1;
            if variant_roots[idx] {
                binary_variant::decode_array(arr.as_ref(), uuid)?
            } else if let Some((layout, _)) = evolution[idx] {
                arrow_array_to_variant_selected(arr.as_ref(), false, uuid, Some(layout))?
            } else {
                // A text root maps to VARIANT only for a JSON annotation or a JSON
                // extension, so its strings are JSON documents, as in the scalar decoder.
                // Structured roots decode to lists, structs and maps, never strings.
                arrow_array_to_vector(arr, &field.data_type, true, uuid)?
            }
        };
        cols.push(vec);
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, num_rows).map_err(IoError::from_vector)
}

fn arrow_nulls_to_bitmap(arr: &dyn Array) -> Option<Bitmap> {
    if arr.null_count() == 0 {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(arr.len());
    for i in 0..arr.len() {
        bm.push(arr.is_valid(i));
    }
    Some(bm.freeze())
}

pub fn ipc_array_to_vector(arr: &ArrayRef, dt: &DataType) -> exn::Result<Vector, IoError> {
    arrow_array_to_vector(arr, dt, *dt == DataType::Variant, None)
}

fn arrow_array_to_vector(
    arr: &ArrayRef,
    dt: &DataType,
    parse_json_strings: bool,
    uuid: Option<&UuidLayout>,
) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    match dt {
        DataType::Variant => arrow_array_to_variant(arr.as_ref(), parse_json_strings, uuid),
        DataType::Boolean => {
            let b = arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow BooleanArray"))?;
            let mut vals = MutableBitmap::with_capacity(len);
            for i in 0..len {
                vals.push(b.is_valid(i) && b.value(i));
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
                len,
            }))
        }
        DataType::Int8 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::Int8Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::Int8 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Int16 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::Int16Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::Int16 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::UInt8 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::UInt8Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt8 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::UInt16 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::UInt16Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt16 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::UInt32 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::UInt32Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt32 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::UInt64 => {
            let source = arr
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Binary => {
            let mut out = BinaryViewBuilder::with_capacity(arr.len());
            for row in 0..arr.len() {
                if arr.is_null(row) {
                    out.append_null();
                    continue;
                }
                let value = match arr.data_type() {
                    ArrowDataType::BinaryView => arr.as_binary_view().value(row),
                    ArrowDataType::Binary => arr.as_binary::<i32>().value(row),
                    ArrowDataType::LargeBinary => arr.as_binary::<i64>().value(row),
                    ArrowDataType::FixedSizeBinary(_) => arr.as_fixed_size_binary().value(row),
                    _ => exn::bail!(IoError::data_corruption("Expected Arrow binary column")),
                };
                out.try_append(value).map_err(crate::from_vector)?;
            }
            Ok(Vector::Flat(out.finish()))
        }
        DataType::Int32 => {
            let mut out = MutableBuffer::<i32>::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Int32 => {
                    let a = arr.as_primitive::<Int32Type>();
                    for i in 0..len {
                        out.push(if a.is_valid(i) { a.value(i) } else { 0 });
                    }
                }
                ArrowDataType::Int16 => {
                    let a = arr.as_primitive::<Int16Type>();
                    for i in 0..len {
                        out.push(if a.is_valid(i) {
                            i32::from(a.value(i))
                        } else {
                            0
                        });
                    }
                }
                ArrowDataType::Int8 => {
                    let a = arr.as_primitive::<Int8Type>();
                    for i in 0..len {
                        out.push(if a.is_valid(i) {
                            i32::from(a.value(i))
                        } else {
                            0
                        });
                    }
                }
                other => {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Expected Int32-compatible Arrow array, got {other:?}"
                    ))));
                }
            }
            Ok(Vector::Flat(FlatVector::Int32 {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Int64 => {
            let mut out = MutableBuffer::<i64>::with_capacity(len);
            for i in 0..len {
                let value = if arr.is_null(i) {
                    0
                } else if matches!(arr.data_type(), ArrowDataType::Int64) {
                    arr.as_primitive::<Int64Type>().value(i)
                } else {
                    arrow_time_micros(arr.as_ref(), i)?
                };
                out.push(value);
            }
            Ok(Vector::Flat(FlatVector::Int64 {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Float32 => {
            let mut out = MutableBuffer::<f32>::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Float32 => {
                    out.extend_from_slice(arr.as_primitive::<Float32Type>().values().as_ref())
                }
                ArrowDataType::Float16 => {
                    for value in arr.as_primitive::<Float16Type>().values() {
                        out.push(value.to_f32());
                    }
                }
                _ => exn::bail!(IoError::data_corruption(
                    "Expected Arrow Float32 or Float16 column"
                )),
            }
            Ok(Vector::Flat(FlatVector::Float32 {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Float64 => {
            let a = arr.as_primitive_opt::<Float64Type>().ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Expected Float64 Arrow array, got {:?}",
                    arr.data_type()
                ))
            })?;
            let mut out = MutableBuffer::<f64>::with_capacity(len);
            for i in 0..len {
                out.push(if a.is_valid(i) { a.value(i) } else { 0.0 });
            }
            Ok(Vector::Flat(FlatVector::Float64 {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Date32 => {
            let a = arr.as_primitive_opt::<Date32Type>().ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Expected Date32 Arrow array, got {:?}",
                    arr.data_type()
                ))
            })?;
            let mut out = MutableBuffer::<i32>::with_capacity(len);
            for i in 0..len {
                out.push(if a.is_valid(i) { a.value(i) } else { 0 });
            }
            Ok(Vector::Flat(FlatVector::Date32 {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::TimestampMicros => {
            let mut out = MutableBuffer::<i64>::with_capacity(len);
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    0
                } else {
                    arrow_timestamp_micros(arr.as_ref(), i)?
                });
            }
            Ok(Vector::Flat(FlatVector::TimestampMicros {
                values: out.freeze(),
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Decimal(p, s) => {
            let a = arr.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Expected Decimal128 Arrow array, got {:?}",
                    arr.data_type()
                ))
            })?;
            if !matches!(arr.data_type(), ArrowDataType::Decimal128(_, scale) if scale == s) {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Arrow Decimal128 type {:?} does not match expected Decimal({p}, {s})",
                    arr.data_type()
                ))));
            }
            let mut out = MutableBuffer::<i128>::with_capacity(len);
            for i in 0..len {
                if a.is_valid(i) {
                    let v = a.value(i);
                    goose_ir::decimal::checked(v, *p, *s)
                        .map_err(|e| IoError::data_corruption(e.to_string()))?;
                    out.push(v);
                } else {
                    out.push(0);
                }
            }
            Ok(Vector::Flat(FlatVector::Decimal128 {
                values: out.freeze(),
                precision: *p,
                scale: *s,
                nulls: arrow_nulls_to_bitmap(arr.as_ref()),
            }))
        }
        DataType::Utf8 => {
            let mut b = StringViewBuilder::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Utf8View => {
                    let a = arr.as_string_view();
                    for value in a.iter() {
                        if let Some(v) = value {
                            b.try_append_str(v).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::Utf8 => {
                    let a = arr.as_string::<i32>();
                    for i in 0..len {
                        if a.is_valid(i) {
                            b.try_append_str(a.value(i)).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::LargeUtf8 => {
                    let a = arr.as_string::<i64>();
                    for i in 0..len {
                        if a.is_valid(i) {
                            b.try_append_str(a.value(i)).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(UuidLayout::Leaf)) => {
                    let a = arr.as_fixed_size_binary();
                    for i in 0..len {
                        if a.is_valid(i) {
                            let uuid = uuid_text(a.value(i))?;
                            b.try_append_str(std::str::from_utf8(&uuid).expect("hex is ASCII"))
                                .map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                other => {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Expected Utf8 Arrow array, got {other:?}"
                    ))));
                }
            }
            Ok(Vector::Flat(b.finish()))
        }
        DataType::Null => Ok(Vector::new_null(DataType::Null, len)),
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Parquet target DataType: {dt:?}"
        ))),
    }
}

/// Converts any Arrow array (including nested `StructArray`, `ListArray`, `LargeListArray`,
/// `FixedSizeListArray`, `MapArray`, and JSON strings) directly into `FlatVector::Variant`.
pub fn arrow_array_to_variant_vector(
    arr: &dyn Array,
    parse_json_strings: bool,
) -> exn::Result<Vector, IoError> {
    arrow_array_to_variant(arr, parse_json_strings, None)
}

fn arrow_array_to_variant(
    arr: &dyn Array,
    parse_json_strings: bool,
    uuid: Option<&UuidLayout>,
) -> exn::Result<Vector, IoError> {
    arrow_array_to_variant_selected(arr, parse_json_strings, uuid, None)
}

fn arrow_array_to_variant_selected(
    arr: &dyn Array,
    parse_json_strings: bool,
    uuid: Option<&UuidLayout>,
    layout: Option<&Layout>,
) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut vb = VariantBuilder::new();
    for row in 0..len {
        if arr.is_null(row) {
            out.append_null();
            continue;
        }
        vb.clear();
        if parse_json_strings {
            let json = match arr.data_type() {
                ArrowDataType::Utf8 => Some(arr.as_string::<i32>().value(row)),
                ArrowDataType::LargeUtf8 => Some(arr.as_string::<i64>().value(row)),
                ArrowDataType::Utf8View => Some(arr.as_string_view().value(row)),
                _ => None,
            };
            if let Some(json) = json {
                parse_json_into(json, &mut vb).map_err(|e| {
                    IoError::data_corruption(format!("Invalid JSON in Parquet VARIANT: {e}"))
                })?;
                out.try_append_builder(&mut vb)
                    .map_err(crate::from_vector)?;
                continue;
            }
        }
        encode_selected_row(arr, row, &mut vb, uuid, layout)?;
        out.try_append_builder(&mut vb)
            .map_err(crate::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

fn arrow_time_micros(arr: &dyn Array, row: usize) -> exn::Result<i64, IoError> {
    match arr.data_type() {
        ArrowDataType::Time32(TimeUnit::Second) => crate::schema::checked_time_secs(i64::from(
            arr.as_primitive::<Time32SecondType>().value(row),
        )),
        ArrowDataType::Time32(TimeUnit::Millisecond) => crate::schema::checked_time_millis(
            i64::from(arr.as_primitive::<Time32MillisecondType>().value(row)),
        ),
        ArrowDataType::Time64(TimeUnit::Microsecond) => crate::schema::checked_time_micros(
            arr.as_primitive::<Time64MicrosecondType>().value(row),
        ),
        ArrowDataType::Time64(TimeUnit::Nanosecond) => {
            crate::schema::checked_time_nanos(arr.as_primitive::<Time64NanosecondType>().value(row))
        }
        _ => exn::bail!(IoError::data_corruption("Expected Arrow time column")),
    }
}

fn arrow_timestamp_micros(arr: &dyn Array, row: usize) -> exn::Result<i64, IoError> {
    Ok(match arr.data_type() {
        ArrowDataType::Timestamp(TimeUnit::Second, _) => arr
            .as_primitive::<TimestampSecondType>()
            .value(row)
            .checked_mul(1_000_000)
            .ok_or_else(|| {
                IoError::overflow("Arrow timestamp in seconds exceeds microsecond range")
            })?,
        ArrowDataType::Timestamp(TimeUnit::Millisecond, _) => {
            checked_timestamp_millis(arr.as_primitive::<TimestampMillisecondType>().value(row))?
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => {
            arr.as_primitive::<TimestampMicrosecondType>().value(row)
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => arr
            .as_primitive::<TimestampNanosecondType>()
            .value(row)
            .div_euclid(1_000),
        _ => exn::bail!(IoError::data_corruption("Expected Arrow timestamp column")),
    })
}

/// UUID uses the same Arrow storage type as unannotated fixed-width bytes.
/// Walk the projected Arrow schema and the selected physical leaves in the same order
/// so only the Parquet logical annotations control UUID formatting.
enum UuidLayout {
    Leaf,
    Struct(Vec<Option<UuidLayout>>),
    Element(Box<UuidLayout>),
}

impl UuidLayout {
    fn project(
        fields: &arrow_schema::Fields,
        leaves: &[bool],
    ) -> exn::Result<Vec<Option<Self>>, IoError> {
        if !leaves.contains(&true) {
            return Ok(Vec::new());
        }
        let mut leaves = leaves.iter().copied();
        let roots = fields
            .iter()
            .map(|field| Self::project_type(field.data_type(), &mut leaves))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        if leaves.next().is_some() {
            exn::bail!(IoError::data_corruption(
                "Arrow projection does not match Parquet leaf columns"
            ));
        }
        Ok(roots)
    }

    fn project_type(
        data_type: &ArrowDataType,
        leaves: &mut impl Iterator<Item = bool>,
    ) -> exn::Result<Option<Self>, IoError> {
        Ok(match data_type {
            ArrowDataType::Struct(fields) => {
                let children = fields
                    .iter()
                    .map(|field| Self::project_type(field.data_type(), leaves))
                    .collect::<exn::Result<Vec<_>, IoError>>()?;
                children
                    .iter()
                    .any(Option::is_some)
                    .then_some(Self::Struct(children))
            }
            ArrowDataType::List(field)
            | ArrowDataType::LargeList(field)
            | ArrowDataType::FixedSizeList(field, _)
            | ArrowDataType::Map(field, _) => Self::project_type(field.data_type(), leaves)?
                .map(|element| Self::Element(Box::new(element))),
            _ => match leaves.next() {
                Some(true) if *data_type == ArrowDataType::FixedSizeBinary(16) => Some(Self::Leaf),
                Some(false) => None,
                Some(true) => exn::bail!(IoError::data_corruption(
                    "Expected fixed-size Arrow binary storage for Parquet UUID"
                )),
                None => exn::bail!(IoError::data_corruption(
                    "Arrow projection does not match Parquet leaf columns"
                )),
            },
        })
    }

    fn child(layout: Option<&Self>, index: usize) -> Option<&Self> {
        match layout? {
            Self::Struct(children) => children.get(index)?.as_ref(),
            Self::Element(element) if index == 0 => Some(element.as_ref()),
            _ => None,
        }
    }
}

fn encode_arrow_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&UuidLayout>,
) -> exn::Result<(), IoError> {
    encode_selected_row(arr, row, vb, uuid, None)
}

fn encode_selected_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&UuidLayout>,
    layout: Option<&Layout>,
) -> exn::Result<(), IoError> {
    if arr.is_null(row) {
        vb.add_json_null();
        return Ok(());
    }
    match arr.data_type() {
        ArrowDataType::Null => vb.add_json_null(),
        ArrowDataType::Boolean => {
            let a = arr.as_boolean();
            vb.add_bool(a.value(row));
        }
        ArrowDataType::Int8 => vb.add_i64(i64::from(arr.as_primitive::<Int8Type>().value(row))),
        ArrowDataType::Int16 => vb.add_i64(i64::from(arr.as_primitive::<Int16Type>().value(row))),
        ArrowDataType::Int32 => vb.add_i64(i64::from(arr.as_primitive::<Int32Type>().value(row))),
        ArrowDataType::Int64 => vb.add_i64(arr.as_primitive::<Int64Type>().value(row)),
        ArrowDataType::UInt8 => vb.add_u64(u64::from(arr.as_primitive::<UInt8Type>().value(row))),
        ArrowDataType::UInt16 => vb.add_u64(u64::from(arr.as_primitive::<UInt16Type>().value(row))),
        ArrowDataType::UInt32 => vb.add_u64(u64::from(arr.as_primitive::<UInt32Type>().value(row))),
        ArrowDataType::UInt64 => vb.add_u64(arr.as_primitive::<UInt64Type>().value(row)),
        ArrowDataType::Float16 => vb.add_f32(arr.as_primitive::<Float16Type>().value(row).to_f32()),
        ArrowDataType::Float32 => vb.add_f32(arr.as_primitive::<Float32Type>().value(row)),
        ArrowDataType::Float64 => vb.add_f64(arr.as_primitive::<Float64Type>().value(row)),
        ArrowDataType::Decimal128(precision, scale) => {
            let a = arr.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption("Expected Decimal128 Arrow array for variant value")
            })?;
            let v = a.value(row);
            goose_ir::decimal::checked(v, *precision, *scale)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
            vb.add_decimal128(v, *scale);
        }
        ArrowDataType::Date32 => vb.add_date32(arr.as_primitive::<Date32Type>().value(row)),
        ArrowDataType::Timestamp(_, _) => {
            vb.add_timestamp_micros(arrow_timestamp_micros(arr, row)?)
        }
        ArrowDataType::Time32(_) | ArrowDataType::Time64(_) => {
            vb.add_i64(arrow_time_micros(arr, row)?)
        }
        ArrowDataType::Utf8View => vb
            .add_string(arr.as_string_view().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::BinaryView => vb
            .add_binary(arr.as_binary_view().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::Utf8 => vb
            .add_string(arr.as_string::<i32>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::LargeUtf8 => vb
            .add_string(arr.as_string::<i64>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::Binary => vb
            .add_binary(arr.as_binary::<i32>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::LargeBinary => vb
            .add_binary(arr.as_binary::<i64>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(UuidLayout::Leaf)) => {
            let uuid = uuid_text(arr.as_fixed_size_binary().value(row))?;
            vb.add_string(std::str::from_utf8(&uuid).expect("hex is ASCII"))
                .map_err(IoError::from)?;
        }
        ArrowDataType::FixedSizeBinary(_) => vb
            .add_binary(arr.as_fixed_size_binary().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::Struct(fields) => {
            let sa = arr
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow StructArray"))?;
            vb.begin_object();
            if let Some(Layout::Struct(children)) = layout {
                for (name, choice) in children {
                    vb.add_string(name).map_err(IoError::from)?;
                    match choice {
                        Child::Present(index, nested) => encode_selected_row(
                            sa.column(*index).as_ref(),
                            row,
                            vb,
                            UuidLayout::child(uuid, *index),
                            Some(nested),
                        )?,
                        Child::Missing(value) => {
                            vb.add_value(value.as_ref()).map_err(IoError::from)?
                        }
                    }
                }
            } else {
                for (index, (field, col)) in fields.iter().zip(sa.columns()).enumerate() {
                    vb.add_string(field.name()).map_err(IoError::from)?;
                    encode_arrow_row(col.as_ref(), row, vb, UuidLayout::child(uuid, index))?;
                }
            }
            vb.end_object().map_err(IoError::from)?;
        }
        ArrowDataType::List(_) => {
            let la = arr
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow ListArray"))?;
            let values = la.values();
            let offsets = la.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let uuid = UuidLayout::child(uuid, 0);
            vb.begin_array();
            for i in start..end {
                encode_selected_row(
                    values.as_ref(),
                    i,
                    vb,
                    uuid,
                    layout.and_then(Layout::element),
                )?;
            }
            vb.end_array().map_err(IoError::from)?;
        }
        ArrowDataType::LargeList(_) => {
            let la = arr
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow LargeListArray"))?;
            let values = la.values();
            let offsets = la.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let uuid = UuidLayout::child(uuid, 0);
            vb.begin_array();
            for i in start..end {
                encode_selected_row(
                    values.as_ref(),
                    i,
                    vb,
                    uuid,
                    layout.and_then(Layout::element),
                )?;
            }
            vb.end_array().map_err(IoError::from)?;
        }
        ArrowDataType::FixedSizeList(_, size) => {
            let la = arr
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow FixedSizeListArray"))?;
            let values = la.values();
            let start = la.value_offset_at(row);
            let end = start + (*size as usize);
            let uuid = UuidLayout::child(uuid, 0);
            vb.begin_array();
            for i in start..end {
                encode_selected_row(
                    values.as_ref(),
                    i,
                    vb,
                    uuid,
                    layout.and_then(Layout::element),
                )?;
            }
            vb.end_array().map_err(IoError::from)?;
        }
        ArrowDataType::Map(_, _) => {
            let ma = arr
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow MapArray"))?;
            let keys = ma.keys();
            let vals = ma.values();
            let offsets = ma.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let entries = UuidLayout::child(uuid, 0);
            let key_uuid = UuidLayout::child(entries, 0);
            let value_uuid = UuidLayout::child(entries, 1);
            vb.begin_object();
            for i in start..end {
                let key_str = arrow_map_key_to_string(keys.as_ref(), i, key_uuid)?;
                vb.add_string(&key_str).map_err(IoError::from)?;
                encode_selected_row(
                    vals.as_ref(),
                    i,
                    vb,
                    value_uuid,
                    layout.and_then(Layout::element),
                )?;
            }
            vb.end_object().map_err(IoError::from)?;
        }
        other => {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Arrow type in nested Parquet Variant decoding: {other:?}"
            ))));
        }
    }
    Ok(())
}

fn arrow_map_key_to_string(
    keys: &dyn Array,
    row: usize,
    uuid: Option<&UuidLayout>,
) -> exn::Result<String, IoError> {
    if keys.is_null(row) {
        return Ok("null".to_string());
    }
    Ok(match keys.data_type() {
        ArrowDataType::Date32 => {
            goose_ir::format_date32(keys.as_primitive::<Date32Type>().value(row))
        }
        ArrowDataType::Utf8View => keys.as_string_view().value(row).to_string(),
        ArrowDataType::Utf8 => keys.as_string::<i32>().value(row).to_string(),
        ArrowDataType::LargeUtf8 => keys.as_string::<i64>().value(row).to_string(),
        ArrowDataType::Int32 => keys.as_primitive::<Int32Type>().value(row).to_string(),
        ArrowDataType::Int64 => keys.as_primitive::<Int64Type>().value(row).to_string(),
        ArrowDataType::Int16 => keys.as_primitive::<Int16Type>().value(row).to_string(),
        ArrowDataType::Int8 => keys.as_primitive::<Int8Type>().value(row).to_string(),
        ArrowDataType::UInt8 => keys.as_primitive::<UInt8Type>().value(row).to_string(),
        ArrowDataType::UInt16 => keys.as_primitive::<UInt16Type>().value(row).to_string(),
        ArrowDataType::Float16 => keys.as_primitive::<Float16Type>().value(row).to_string(),
        ArrowDataType::Float32 => keys.as_primitive::<Float32Type>().value(row).to_string(),
        ArrowDataType::Float64 => keys.as_primitive::<Float64Type>().value(row).to_string(),
        ArrowDataType::Decimal128(precision, scale) => {
            let a = keys.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption("Expected Decimal128 Arrow array for MAP key")
            })?;
            let v = a.value(row);
            goose_ir::decimal::checked(v, *precision, *scale)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
            goose_ir::decimal::format(v, *scale)
        }
        ArrowDataType::UInt32 => keys.as_primitive::<UInt32Type>().value(row).to_string(),
        ArrowDataType::UInt64 => keys.as_primitive::<UInt64Type>().value(row).to_string(),
        ArrowDataType::Boolean => keys.as_boolean().value(row).to_string(),
        ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(UuidLayout::Leaf)) => {
            let uuid = uuid_text(keys.as_fixed_size_binary().value(row))?;
            String::from_utf8(uuid.to_vec()).expect("hex is ASCII")
        }
        other => {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Parquet MAP key type {other:?}"
            ))));
        }
    })
}

/// Converts a `serde_json::Value` directly into a Goose binary [`goose_ir::VariantValue`].
pub fn serde_json_to_variant_value(
    v: &serde_json::Value,
) -> exn::Result<goose_ir::VariantValue, IoError> {
    let mut vb = VariantBuilder::new();
    encode_serde_json(v, &mut vb).map_err(IoError::from)?;
    Ok(vb.finish().map_err(IoError::from)?)
}

fn encode_serde_json(
    v: &serde_json::Value,
    vb: &mut VariantBuilder,
) -> Result<(), goose_ir::IrError> {
    match v {
        serde_json::Value::Null => vb.add_json_null(),
        serde_json::Value::Bool(b) => vb.add_bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                vb.add_i64(i);
            } else if let Some(u) = n.as_u64() {
                vb.add_u64(u);
            } else if let Some(f) = n.as_f64() {
                vb.add_f64(f);
            } else {
                vb.add_json_null();
            }
        }
        serde_json::Value::String(s) => vb.add_string(s)?,
        serde_json::Value::Array(arr) => {
            vb.begin_array();
            for item in arr {
                encode_serde_json(item, vb)?;
            }
            vb.end_array()?;
        }
        serde_json::Value::Object(map) => {
            vb.begin_object();
            for (k, val) in map {
                vb.add_string(k)?;
                encode_serde_json(val, vb)?;
            }
            vb.end_object()?;
        }
    }
    Ok(())
}
