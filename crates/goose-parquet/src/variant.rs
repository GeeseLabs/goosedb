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

mod arrow_convert;
mod binary_variant;
mod legacy;
mod nested_projection;

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use arrow_array::Array;
    use goose_vector::IoError;

    pub use crate::variant::binary_variant::Dictionary;
    pub use crate::variant::binary_variant::decode_value;
    pub use crate::variant::nested_projection::StructFilter;
    pub use crate::variant::nested_projection::StructFilters;
    pub use crate::variant::nested_projection::project_leaves;
    pub use crate::variant::nested_projection::static_filters;

    pub fn arrow_map_key_to_string(keys: &dyn Array, row: usize) -> exn::Result<String, IoError> {
        let mut scratch = goose_vector::eval_memory::EvalScratchGuard::default();
        crate::variant::arrow_convert::arrow_map_key_to_string(keys, row, None, &mut scratch)
    }
}

use std::sync::Arc;
use std::sync::OnceLock;

use arrow_array::RecordBatchReader;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::VariantValue;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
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

use self::arrow_convert::LogicalLayout;
pub use self::arrow_convert::ffi_array_to_vector;
pub use self::arrow_convert::ipc_array_to_vector;
use self::arrow_convert::record_batch_to_row_vector;
pub use self::binary_variant::encode_variant;
use crate::decoder::fallback;
use crate::schema::map_parquet_type;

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
    pub(crate) fn element(&self) -> Option<&Self> {
        if let Self::Element(layout) = self {
            Some(layout)
        } else {
            None
        }
    }
}

type Projection = Arc<(Layout, Vec<usize>)>;

/// Cache one file's physical schema and optional logical projections.
#[derive(Debug, Default, Clone)]
pub struct ArrowScanCache {
    metadata: OnceLock<ArrowReaderMetadata>,
    projections: std::collections::HashMap<usize, Projection>,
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
    root_ranges(meta.file_metadata().schema_descr())
}

pub(crate) fn root_ranges(
    schema: &parquet::schema::types::SchemaDescriptor,
) -> Vec<std::ops::Range<usize>> {
    let mut start = 0;
    schema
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

/// Match each physical leaf to its immediate group in descriptor order.
/// VARIANT carries the logical annotation and Iceberg ID on that group.
pub fn leaf_parents(schema: &ParquetType) -> Vec<&ParquetType> {
    fn visit<'a>(group: &'a ParquetType, parents: &mut Vec<&'a ParquetType>) {
        for child in group.get_fields() {
            if child.is_group() {
                visit(child, parents);
            } else {
                parents.push(group);
            }
        }
    }
    let mut parents = Vec::new();
    visit(schema, &mut parents);
    parents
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

/// File metadata, projection, batch sizing, and optional pre-selection for [`read_arrow_rows`].
#[derive(Clone, Copy)]
pub struct ArrowReadSpec<'a> {
    pub metadata: &'a ParquetMetaData,
    pub cache: Option<&'a ArrowScanCache>,
    pub proj_indices: &'a [usize],
    pub proj_schema: &'a Arc<Schema>,
    pub batch_size: usize,
    pub selected: Option<&'a [u32]>,
}

/// Decodes a Parquet morsel containing nested (`STRUCT`/`LIST`/`MAP`) columns via
/// `ParquetRecordBatchReaderBuilder`, converting nested Arrow arrays into `FlatVector::Variant`.
pub fn read_arrow_rows<T: parquet::file::reader::ChunkReader + Clone + 'static>(
    source: T,
    morsel: &ArrowRows<'_>,
    spec: &ArrowReadSpec<'_>,
) -> exn::Result<Vec<RowVector>, IoError> {
    let scan = ArrowScan::new(morsel, spec)?;
    scan.read(source, spec.proj_indices, spec.proj_schema, spec.selected)
}

/// Open one sequential decoder. The caller supplies position deletes per batch,
/// so no borrowed scan state needs to outlive the open call.
pub fn open_arrow_rows<T: parquet::file::reader::ChunkReader + Clone + 'static>(
    source: T,
    morsel: &ArrowRows<'_>,
    spec: &ArrowReadSpec<'_>,
    max_window_bytes: usize,
) -> exn::Result<ArrowDecoder, IoError> {
    ArrowScan::new(morsel, spec)?.open(
        source,
        spec.proj_indices,
        spec.proj_schema,
        spec.selected,
        max_window_bytes,
    )
}

struct ArrowScan<'a> {
    metadata: ArrowReaderMetadata,
    morsel: &'a ArrowRows<'a>,
    cache: Option<&'a ArrowScanCache>,
    predicates: Vec<(usize, Vec<crate::decoder::EarlyPredicate>)>,
    struct_filters: nested_projection::StructFilters,
    batch_size: usize,
}

impl<'a> ArrowScan<'a> {
    fn new(morsel: &'a ArrowRows<'a>, spec: &ArrowReadSpec<'a>) -> exn::Result<Self, IoError> {
        Ok(Self {
            metadata: arrow_metadata(spec.metadata, spec.cache)?,
            morsel,
            cache: spec.cache,
            predicates: crate::filter::collect_table_early_predicates(
                morsel.full_schema,
                morsel.runtime_filters,
                morsel.scan_filters,
            ),
            struct_filters: nested_projection::static_filters(
                spec.metadata,
                morsel.full_schema,
                morsel.scan_filters,
            ),
            batch_size: spec.batch_size,
        })
    }

    fn read<T: parquet::file::reader::ChunkReader + Clone + 'static>(
        mut self,
        source: T,
        projection: &[usize],
        schema: &Arc<Schema>,
        selected: Option<&[u32]>,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let mut rows = Vec::new();
        let mut selection_charge = EvalScratchGuard::default();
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
            let mut filter = self.open(
                source.clone(),
                &[],
                &Arc::new(Schema::new(vec![])),
                None,
                usize::MAX,
            )?;
            while let Some((batch, _charge)) = filter.next_batch(self.morsel.delete_positions)? {
                selection_charge
                    .try_reserve_additional(batch.active_rows().saturating_mul(size_of::<u32>()))
                    .map_err(IoError::from_vector)?;
                rows.extend(batch.active_indices().map(|i| (offset + i) as u32));
                offset += batch.num_rows;
            }
            Some(rows.as_slice())
        } else {
            selected
        };
        if selected.is_some_and(<[u32]>::is_empty) {
            return Ok(Vec::new());
        }
        self.open(source, projection, schema, selected, usize::MAX)?
            .collect(self.morsel.delete_positions)
    }

    fn build_projection_plan(
        &self,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        row_group: &parquet::file::metadata::RowGroupMetaData,
        proj_indices: &[usize],
        selected: Option<&[u32]>,
    ) -> ProjectionPlan {
        let mut decoded_indices = proj_indices.to_vec();
        if selected.is_none() {
            decoded_indices.extend(self.predicates.iter().map(|(index, _)| *index));
            decoded_indices.extend(self.struct_filters.pushdown.iter().map(|f| f.root));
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
        let arrow_roots: Vec<_> = decoded_indices
            .iter()
            .copied()
            .zip(&legacy_leaves)
            .filter_map(|(root, legacy)| legacy.is_none().then_some(root))
            .collect();
        let mask = nested_projection::project_leaves(
            parquet_schema,
            row_group,
            &arrow_roots,
            proj_indices,
            &self.predicates,
            &self.struct_filters,
            self.morsel.struct_leaf_paths,
        );
        // Each evolved root has its own projected physical children and logical layout.
        let evolution: Vec<_> = decoded_indices
            .iter()
            .map(|root| self.cache.and_then(|c| c.projections.get(root).cloned()))
            .collect();
        let mask = if evolution.iter().any(Option::is_some) {
            let mut leaves = Vec::new();
            for (&root, evolved) in decoded_indices.iter().zip(&evolution) {
                if let Some((_, selected_leaves)) = evolved.as_deref() {
                    leaves.extend_from_slice(selected_leaves);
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
            parquet::arrow::ProjectionMask::leaves(parquet_schema, leaves)
        } else {
            mask
        };
        ProjectionPlan {
            decoded_indices,
            legacy_leaves,
            evolution,
            mask,
        }
    }

    fn charge_and_size_batch<T: parquet::file::reader::ChunkReader>(
        &self,
        source: &T,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        group: &parquet::file::metadata::RowGroupMetaData,
        plan: &ProjectionPlan,
        rows: usize,
        max_window_bytes: usize,
    ) -> exn::Result<(usize, usize), IoError> {
        let mut width = plan
            .decoded_indices
            .iter()
            .map(|&i| {
                self.morsel
                    .full_schema
                    .field(i)
                    .data_type
                    .nominal_byte_width()
            })
            .fold(0usize, usize::saturating_add);
        for index in (0..parquet_schema.num_columns()).filter(|&i| plan.mask.leaf_included(i)) {
            fallback::charge_column(group, index)?;
            fallback::validate_column_chunk(group, index, source)?;
            width = width.saturating_add(
                (group.column(index).uncompressed_size() as usize)
                    .div_ceil(group.num_rows().max(1) as usize),
            );
        }
        let batch_size = self
            .batch_size
            .min(rows)
            .max(1)
            .min((max_window_bytes / width.max(1)).max(1));
        Ok((width, batch_size))
    }

    fn build_row_selectors(
        &self,
        selected: Option<&[u32]>,
    ) -> exn::Result<Vec<RowSelector>, IoError> {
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
            if rows
                .last()
                .is_some_and(|&last| last as usize >= self.morsel.num_rows)
                || !rows.is_sorted_by(|a, b| a < b)
            {
                return Err(
                    IoError::data_corruption("Invalid nested Parquet row selection").into(),
                );
            }
            for run in rows.chunk_by(|a, b| a.checked_add(1) == Some(*b)) {
                add(self.morsel.start_row_in_rg + run[0] as usize, run.len());
            }
        } else {
            add(self.morsel.start_row_in_rg, self.morsel.num_rows);
        }
        Ok(selectors)
    }

    fn open_legacy_int96_readers<T: parquet::file::reader::ChunkReader + 'static>(
        &self,
        source: T,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        arrow_schema: &arrow_schema::SchemaRef,
        mask: &parquet::arrow::ProjectionMask,
        legacy_leaves: &[Option<usize>],
        selectors: &[RowSelector],
    ) -> exn::Result<
        Vec<
            Option<(
                parquet::column::reader::ColumnReader,
                parquet::schema::types::ColumnDescPtr,
            )>,
        >,
        IoError,
    > {
        let nested_legacy: Vec<_> = (0..parquet_schema.num_columns())
            .filter(|&leaf| {
                mask.leaf_included(leaf)
                    && parquet_schema.column(leaf).physical_type() == PhysicalType::INT96
            })
            .collect();
        if !legacy_leaves.iter().any(Option::is_some) && nested_legacy.is_empty() {
            return Ok(Vec::new());
        }
        let physical = SerializedFileReader::new(source).map_err(crate::parquet_error_to_io)?;
        let row_group = physical
            .get_row_group(self.morsel.row_group_idx)
            .map_err(crate::parquet_error_to_io)?;
        legacy::validate_selected(row_group.as_ref(), arrow_schema, &nested_legacy, selectors)?;
        legacy_leaves
            .iter()
            .map(|index| {
                index
                    .map(|index| {
                        let mut reader =
                            fallback::open_rg_column_reader(row_group.as_ref(), index)?;
                        fallback::skip_column_records(&mut reader, self.morsel.start_row_in_rg)?;
                        Ok((reader, parquet_schema.column(index)))
                    })
                    .transpose()
            })
            .collect()
    }

    fn open<T: parquet::file::reader::ChunkReader + Clone + 'static>(
        &mut self,
        source: T,
        proj_indices: &[usize],
        proj_schema: &Arc<Schema>,
        selected: Option<&[u32]>,
        max_window_bytes: usize,
    ) -> exn::Result<ArrowDecoder, IoError> {
        let morsel = self.morsel;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            source.clone(),
            self.metadata.clone(),
        );
        let parquet_schema = builder.parquet_schema().clone();
        let group = builder.metadata().row_group(morsel.row_group_idx);
        let plan = self.build_projection_plan(&parquet_schema, group, proj_indices, selected);
        let rows = selected.map_or(morsel.num_rows, <[u32]>::len);
        let (width, batch_size) = self.charge_and_size_batch(
            &source,
            &parquet_schema,
            group,
            &plan,
            rows,
            max_window_bytes,
        )?;
        let ProjectionPlan {
            decoded_indices,
            legacy_leaves,
            evolution,
            mask,
        } = plan;
        let selectors = self.build_row_selectors(selected)?;
        let legacy = self.open_legacy_int96_readers(
            source,
            &parquet_schema,
            builder.schema(),
            &mask,
            &legacy_leaves,
            &selectors,
        )?;
        let decoded_schema = Arc::new(
            morsel
                .full_schema
                .project(&decoded_indices)
                .map_err(IoError::from)?,
        );
        let parents = leaf_parents(parquet_schema.root_schema());
        let logical_leaves: Vec<_> = parquet_schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(index, _)| mask.leaf_included(*index))
            .map(|(index, column)| {
                let parent = parents[index].get_basic_info().logical_type_ref();
                if column.name() == "metadata" && matches!(parent, Some(LogicalType::Variant(_))) {
                    parent
                } else {
                    column.logical_type_ref()
                }
            })
            .collect();
        let reader = builder
            .with_row_groups(vec![morsel.row_group_idx])
            .with_row_selection(RowSelection::from(selectors))
            .with_projection(mask)
            .with_batch_size(batch_size)
            .build()
            .map_err(crate::parquet_error_to_io)?;

        let logical_roots = LogicalLayout::project(reader.schema().fields(), &logical_leaves)?;
        Ok(ArrowDecoder {
            reader,
            decoded_schema,
            decoded_indices,
            legacy,
            logical_roots,
            evolution,
            projection: proj_indices.to_vec(),
            schema: Arc::clone(proj_schema),
            predicates: std::mem::take(&mut self.predicates),
            filters: std::mem::take(&mut self.struct_filters),
            file_start: morsel.rg_file_row_offset + morsel.start_row_in_rg as u64,
            offset: 0,
            preselected: selected.is_some(),
            legacy_rows: selected
                .filter(|_| legacy_leaves.iter().any(Option::is_some))
                .map(<[u32]>::to_vec),
            rows,
            batch_size,
            width,
        })
    }
}

type RootEvolution = Option<Arc<(Layout, Vec<usize>)>>;

struct ProjectionPlan {
    decoded_indices: Vec<usize>,
    legacy_leaves: Vec<Option<usize>>,
    evolution: Vec<RootEvolution>,
    mask: parquet::arrow::ProjectionMask,
}

/// A nested scan holds decoder state and admits one conversion window at a time.
pub struct ArrowDecoder {
    reader: ParquetRecordBatchReader,
    decoded_schema: Arc<Schema>,
    decoded_indices: Vec<usize>,
    legacy: Vec<
        Option<(
            parquet::column::reader::ColumnReader,
            parquet::schema::types::ColumnDescPtr,
        )>,
    >,
    logical_roots: Vec<Option<LogicalLayout>>,
    evolution: Vec<Option<Projection>>,
    projection: Vec<usize>,
    schema: Arc<Schema>,
    predicates: Vec<(usize, Vec<crate::decoder::EarlyPredicate>)>,
    filters: nested_projection::StructFilters,
    file_start: u64,
    offset: usize,
    preselected: bool,
    legacy_rows: Option<Vec<u32>>,
    rows: usize,
    batch_size: usize,
    width: usize,
}

impl ArrowDecoder {
    pub fn collect(
        mut self,
        deleted: Option<&dyn Fn(u64) -> bool>,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let mut result = Vec::new();
        while let Some((batch, mut charge)) = self.next_batch(deleted)? {
            if batch.active_rows() != 0 {
                charge.transfer_to_scope();
                result.push(batch);
            }
        }
        Ok(result)
    }

    /// The guard follows the decoded window until handoff or drop.
    pub fn next_batch(
        &mut self,
        deleted: Option<&dyn Fn(u64) -> bool>,
    ) -> exn::Result<Option<(RowVector, EvalScratchGuard)>, IoError> {
        let remaining = self.rows.saturating_sub(self.offset);
        if remaining == 0 {
            return Ok(None);
        }
        let mut charge = EvalScratchGuard::default();
        charge
            .try_reserve_total(self.batch_size.min(remaining).saturating_mul(self.width))
            .map_err(IoError::from_vector)?;
        let rb = self
            .reader
            .next()
            .ok_or_else(|| IoError::data_corruption("Truncated nested Parquet row group"))?;
        let rb =
            rb.map_err(|error| crate::decode_error_to_io("Parquet arrow batch read", &error))?;
        let bytes = rb.get_array_memory_size();
        charge
            .try_reserve_total(bytes)
            .map_err(IoError::from_vector)?;
        let mut legacy = Vec::new();
        let mut legacy_guards = Vec::new();
        for column in &mut self.legacy {
            let Some((reader, desc)) = column else {
                legacy.push(None);
                continue;
            };
            let mut scratch = fallback::DecodeScratch::default();
            let out_bytes = rb
                .num_rows()
                .saturating_mul(std::mem::size_of::<i64>())
                .saturating_add(rb.num_rows().div_ceil(64).saturating_mul(8));
            let mut out_guard = EvalScratchGuard::default();
            out_guard
                .try_reserve_total(out_bytes)
                .map_err(IoError::from_vector)?;
            let mut values = MutableBuffer::with_capacity(rb.num_rows());
            let mut valid = MutableBitmap::with_capacity(rb.num_rows());
            if let Some(selected) = &self.legacy_rows {
                let mut cursor = self
                    .offset
                    .checked_sub(1)
                    .map_or(0, |i| selected[i] as usize + 1);
                for run in selected[self.offset..self.offset + rb.num_rows()]
                    .chunk_by(|a, b| a.checked_add(1) == Some(*b))
                {
                    let start = run[0] as usize;
                    fallback::skip_column_records(reader, start - cursor)?;
                    fallback::append_int96_chunk(
                        reader,
                        desc,
                        run.len(),
                        &mut scratch,
                        &mut values,
                        &mut valid,
                    )?;
                    cursor = start + run.len();
                }
            } else {
                fallback::append_int96_chunk(
                    reader,
                    desc,
                    rb.num_rows(),
                    &mut scratch,
                    &mut values,
                    &mut valid,
                )?;
            }
            let valid = valid.freeze();
            // Keep reservation scoped until `charge` absorbs the final batch below.
            legacy_guards.push(out_guard);
            let values = Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls: (!valid.all_set()).then_some(valid),
            });
            legacy.push(Some(values));
        }
        let evolution = self
            .evolution
            .iter()
            .map(Option::as_deref)
            .collect::<Vec<_>>();
        let rv = record_batch_to_row_vector(
            &rb,
            &self.decoded_schema,
            &legacy,
            &self.logical_roots,
            &evolution,
            0,
        )?;
        charge
            .try_reserve_total(bytes.saturating_add(rv.decoded_bytes()))
            .map_err(IoError::from_vector)?;
        drop(legacy_guards);
        let position = |index| {
            self.decoded_indices
                .binary_search(&index)
                .expect("included root")
        };
        let mut active = SelectivityVector::all(rv.num_rows);
        if !self.preselected {
            if let Some(deleted) = deleted {
                let start = self.file_start + self.offset as u64;
                let mut bits = MutableBitmap::with_capacity(rv.num_rows);
                for row in 0..rv.num_rows {
                    bits.push(!deleted(start + row as u64));
                }
                active = SelectivityVector::from_bitmap(bits.freeze());
            }
            for (index, predicates) in &self.predicates {
                active = crate::decoder::eval_early_predicates(
                    predicates,
                    &rv.columns[position(*index)],
                    Some(&active),
                )?;
            }
            for filter in &self.filters.pushdown {
                active = filter.apply(&rv, position(filter.root), active)?;
            }
        }
        self.offset += rv.num_rows;
        let columns = self
            .projection
            .iter()
            .map(|index| rv.columns[position(*index)].clone())
            .collect();
        let batch = RowVector::new_with_rows(Arc::clone(&self.schema), columns, rv.num_rows)
            .map_err(IoError::from_vector)?;
        let batch = batch.with_selection(active);
        charge
            .try_resize(batch.approx_memory_bytes())
            .map_err(IoError::from_vector)?;
        Ok(Some((batch, charge)))
    }
}
