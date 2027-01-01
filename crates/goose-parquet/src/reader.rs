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

//! Single-file, synchronous Parquet scans.

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use bytes::Bytes;
use goose_function::stats::can_prune_with_filters;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::split_conjunction;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::eval_memory::ReadBudget;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::ByteRange;
use crate::BytesChunkReader;
use crate::ChunkRangeReader;
use crate::ColumnChunkSlice;
use crate::FileChunkReader;
use crate::chunk::RangeSource;
use crate::decoder::CachedFilterCol;
use crate::decoder::MorselWindow;
use crate::decoder::fallback::decode_fallback_payload_column;
use crate::decoder::fallback::open_slice_column_reader;
use crate::decoder::{self};
use crate::filter::SparseRowGroups;
use crate::filter::{self};
use crate::metadata;
use crate::pruning::IndexFile;
use crate::pruning::bloom;
use crate::pruning::page_index::PageIndexCache;
use crate::pruning::page_index::PageScanPlan;
use crate::variant::ArrowRows;
use crate::variant::ArrowScanCache;
use crate::variant::{self};

/// Filters reference the file schema before projection.
#[derive(Clone, Debug)]
pub struct ParquetReadOptions {
    /// Top-level field ordinals, in output order. None reads all fields.
    pub projection: Option<Vec<usize>>,
    /// Conjoined predicates. Unsupported expressions return an error.
    pub filters: Vec<Expr>,
    /// Join filters may admit false positives when membership is approximate.
    pub runtime_filters: Vec<RuntimeFilter>,
    /// Maximum rows per output batch.
    pub batch_size: usize,
}

impl Default for ParquetReadOptions {
    fn default() -> Self {
        Self {
            projection: None,
            filters: Vec::new(),
            runtime_filters: Vec::new(),
            batch_size: 4096,
        }
    }
}

/// Reusable footer, schema and index cache for one immutable file.
pub struct ParquetReader<R> {
    source: RangeSource<R>,
    metadata: ParquetMetaData,
    schema: Schema,
    unsupported: Vec<Option<IoError>>,
    indexes: PageIndexCache,
    arrow: ArrowScanCache,
    memory: Option<goose_vector::ContainerMemory>,
}

impl ParquetReader<BytesChunkReader> {
    pub fn from_bytes(bytes: Bytes) -> exn::Result<Self, IoError> {
        Self::new(BytesChunkReader::new(bytes))
    }

    pub fn from_bytes_for_host(
        bytes: Bytes,
        host: &goose_ir::GlobalContext,
    ) -> exn::Result<Self, IoError> {
        Self::new_for_host(BytesChunkReader::new(bytes), host)
    }
}

impl ParquetReader<FileChunkReader> {
    pub fn from_file(file: File) -> exn::Result<Self, IoError> {
        Self::new(FileChunkReader::new(file)?)
    }
}

impl<R: ChunkRangeReader + Length + Send + Sync + 'static> ParquetReader<R> {
    pub fn new(reader: R) -> exn::Result<Self, IoError> {
        Self::new_with_memory(reader, None)
    }

    pub fn new_for_host(reader: R, host: &goose_ir::GlobalContext) -> exn::Result<Self, IoError> {
        Self::new_with_memory(
            reader,
            goose_vector::ContainerMemory::current_for_host(host),
        )
    }

    pub fn new_with_memory(
        reader: R,
        memory: Option<goose_vector::ContainerMemory>,
    ) -> exn::Result<Self, IoError> {
        let source = RangeSource(Arc::new(reader));
        let len = source.len();
        let n = len.min(metadata::PARQUET_FOOTER_PREFETCH_BYTES);
        let tail = source
            .get_bytes(len - n, n as usize)
            .map_err(crate::parquet_error_to_io)?;
        let size = metadata::footer_length(&tail, len, || "Parquet input".into())?;
        let start = len - size;
        let _large_footer;
        let footer = if size <= n {
            tail.slice((n - size) as usize..)
        } else {
            let size =
                usize::try_from(size).map_err(|_| IoError::overflow("Parquet footer size"))?;
            _large_footer =
                ReadBudget::current_with_memory(memory.clone()).reserve(size, "Parquet footer")?;
            source
                .get_bytes(start, size)
                .map_err(crate::parquet_error_to_io)?
        };
        let metadata = metadata::decode_parquet_footer_metadata(footer, start, len)
            .map_err(crate::parquet_error_to_io)?;
        let (schema, unsupported) = variant::top_level_parquet_schema_lenient(&metadata)?;
        for group in metadata.row_groups() {
            for column in group.columns() {
                metadata::validate_chunk_range(column, len)?;
            }
        }
        Ok(Self {
            source,
            metadata,
            schema,
            unsupported,
            indexes: PageIndexCache::default(),
            arrow: ArrowScanCache::default(),
            memory,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }

    fn ranges(&self, ranges: &[ByteRange]) -> exn::Result<Vec<Bytes>, IoError> {
        ranges
            .iter()
            .map(|r| {
                self.source
                    .get_bytes(r.start, r.len)
                    .map_err(|e| crate::parquet_error_to_io(e).into())
            })
            .collect()
    }

    fn validate(
        &self,
        options: &ParquetReadOptions,
        projection: &[usize],
    ) -> exn::Result<(), IoError> {
        if options.batch_size == 0 {
            exn::bail!(IoError::invalid_sql("Parquet batch size must be positive"));
        }
        let filters = &options.filters;
        let runtime = &options.runtime_filters;
        let schema_has_ids = self
            .schema
            .fields
            .iter()
            .any(|f| f.column_id() != ColumnId::UNBOUND);
        let mut required = projection.to_vec();
        for expr in filters.iter().cloned().flat_map(split_conjunction) {
            if !filter::parquet_supports_exact_filter(&self.schema, &expr)
                && !variant::supports_struct_filter(&self.metadata, &self.schema, &expr)
            {
                exn::bail!(IoError::invalid_sql(
                    "Unsupported Parquet filter expression"
                ));
            }
            let mut err: Option<IoError> = None;
            let _ = expr.any_expr(&mut |node| {
                let Expr::Column { id, name, .. } = node else {
                    return false;
                };
                if *id != ColumnId::UNBOUND && schema_has_ids {
                    if let Some(index) = self.schema.index_of_id(*id) {
                        required.push(index);
                        return false;
                    }
                    err = Some(IoError::invalid_sql(format!(
                        "Unknown Parquet filter column {name}"
                    )));
                    return true;
                }
                let Some(index) = self.schema.index_of(name) else {
                    err = Some(IoError::invalid_sql(format!(
                        "Unknown Parquet filter column {name}"
                    )));
                    return true;
                };
                if self.schema.fields[index + 1..]
                    .iter()
                    .any(|f| f.name == *name)
                {
                    err = Some(IoError::invalid_sql(format!(
                        "Ambiguous Parquet filter column {name}"
                    )));
                    return true;
                }
                required.push(index);
                false
            });
            if let Some(e) = err {
                exn::bail!(e);
            }
        }
        for rf in runtime {
            let Some(index) = rf.resolve_index(&self.schema) else {
                exn::bail!(IoError::invalid_sql(format!(
                    "Unknown Parquet filter column {}",
                    rf.column_name
                )));
            };
            if rf.target_slot.is_none()
                && rf.column_id.is_none_or(|id| id == ColumnId::UNBOUND)
                && self.schema.fields[index + 1..]
                    .iter()
                    .any(|f| f.name == rf.column_name)
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Ambiguous Parquet filter column {}",
                    rf.column_name
                )));
            }
            required.push(index);
        }
        for index in required {
            if let Some(error) = &self.unsupported[index] {
                exn::bail!(error.clone());
            }
        }

        Ok(())
    }

    /// Return matching rows in file order, with no empty batches. The result
    /// retains all output batches. Flat columns decode one row group at a time.
    pub fn read(&self, options: &ParquetReadOptions) -> exn::Result<Vec<RowVector>, IoError> {
        let projection = options
            .projection
            .clone()
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let output = Arc::new(self.schema.project(&projection).map_err(IoError::from)?);
        self.validate(options, &projection)?;
        let filters = &options.filters;
        let runtime = &options.runtime_filters;
        let file = IndexFile {
            metadata: &self.metadata,
            file_size: self.source.len(),
            file_schema: &self.schema,
        };
        let roots = variant::root_leaf_ranges(&self.metadata);
        let nested = variant::has_nested_parquet_fields(&self.metadata);
        let predicates = filter::collect_table_early_predicates(&self.schema, runtime, filters);
        let probes = bloom::BloomProbeState::for_columns(self.schema.len());
        let sparse = SparseRowGroups::new(&self.schema, runtime);
        let mut bounds = filters.clone();
        bounds.extend(
            runtime
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let mut batches = Vec::new();
        for (index, group) in self.metadata.row_groups().iter().enumerate() {
            let rows = metadata::row_group_rows(group)?;
            if rows == 0 {
                continue;
            }
            if !bounds.is_empty() {
                let stats = metadata::root_stats(
                    group,
                    Some(self.metadata.file_metadata()),
                    &self.schema,
                    &roots,
                );
                if can_prune_with_filters(&bounds, &self.schema, &stats)
                    || sparse.excludes(&stats)
                    || bloom::excludes(
                        &file,
                        &roots,
                        index,
                        &predicates,
                        |r| self.ranges(r),
                        &probes,
                    )?
                {
                    continue;
                }
            }
            if nested {
                let window = ArrowRows {
                    row_group_idx: index,
                    start_row_in_rg: 0,
                    num_rows: rows,
                    rg_file_row_offset: 0,
                    full_schema: &self.schema,
                    runtime_filters: runtime,
                    scan_filters: filters,
                    struct_leaf_paths: None,
                    delete_positions: None,
                };
                for batch in variant::read_arrow_rows(
                    self.source.clone(),
                    &window,
                    &variant::ArrowReadSpec {
                        metadata: &self.metadata,
                        cache: Some(&self.arrow),
                        proj_indices: &projection,
                        proj_schema: &output,
                        batch_size: options.batch_size,
                        selected: None,
                    },
                )? {
                    batches.push(batch.compact());
                }
                continue;
            }
            let pages = self.indexes.plan_probed(
                &file,
                index,
                &projection,
                Some(&predicates),
                |r| self.ranges(r),
                None,
            )?;
            let scan = FlatGroup {
                reader: self,
                group,
                rows,
                pages: pages.as_deref(),
            };
            if let Some(batch) = scan.decode(&projection, &output, options)? {
                for start in (0..batch.num_rows).step_by(options.batch_size) {
                    batches
                        .push(batch.slice(start, options.batch_size.min(batch.num_rows - start)));
                }
            }
        }
        Ok(batches)
    }
}

struct FlatGroup<'a, R> {
    reader: &'a ParquetReader<R>,
    group: &'a RowGroupMetaData,
    rows: usize,
    pages: Option<&'a PageScanPlan>,
}

impl<R: ChunkRangeReader + Length + Send + Sync + 'static> FlatGroup<'_, R> {
    fn chunk(
        &self,
        col: usize,
        active: Option<&[u32]>,
        start: u64,
        len: usize,
    ) -> exn::Result<ColumnChunkSlice, IoError> {
        if let Some(pages) = self.pages
            && let Some(chunk) = pages.read_column(
                col,
                self.group.column(col),
                0..self.rows,
                active,
                self.reader.source.len(),
                |ranges| Ok(Bytes::from(self.reader.ranges(ranges)?.concat())),
            )?
        {
            return Ok(chunk);
        }
        self.reader.source.0.read_column_chunk(start, len)
    }

    fn payload(&self, col: usize, active: Option<&[u32]>) -> exn::Result<Vector, IoError> {
        let dt = &self.reader.schema.field(col).data_type;
        if let Some(values) = decoder::gather_payload_column_with_loader(
            self.group,
            col,
            dt,
            MorselWindow {
                start: 0,
                rows: self.rows,
                active,
            },
            self.reader.memory.clone(),
            |start, len| self.chunk(col, active, start, len),
        )? {
            return Ok(values);
        }
        let column = self.group.column(col);
        let (start, len) = column.byte_range();
        let len = usize::try_from(len).map_err(|_| IoError::overflow("Parquet column size"))?;
        let chunk = self.reader.source.0.read_column_chunk(start, len)?;
        let reader = open_slice_column_reader(self.group, col, chunk)?;
        decode_fallback_payload_column(reader, column.column_descr(), dt, 0, self.rows, active)
    }

    fn decode(
        &self,
        projection: &[usize],
        output: &Arc<Schema>,
        options: &ParquetReadOptions,
    ) -> exn::Result<Option<RowVector>, IoError> {
        if self.rows > u32::MAX as usize {
            exn::bail!(IoError::overflow(
                "Parquet row group exceeds selection capacity"
            ));
        }
        let schema = &self.reader.schema;
        let stages = filter::collect_early_stages(
            projection,
            schema,
            self.group,
            Some(self.reader.metadata.file_metadata()),
            &options.runtime_filters,
            &options.filters,
        );
        let mut active = self.pages.and_then(|plan| plan.candidates(0..self.rows));
        let mut cached = HashMap::new();
        if active.as_ref().is_some_and(Vec::is_empty) {
            return Ok(None);
        }
        for stage in stages {
            let col = stage.col_idx;
            let keep = stage.output_pos.is_some();
            let dt = &schema.field(col).data_type;
            let input = active.as_deref();
            let native = decoder::filter_column_morsel_with_loader(
                self.group,
                col,
                dt,
                MorselWindow {
                    start: 0,
                    rows: self.rows,
                    active: input,
                },
                &stage.preds,
                decoder::FilterColumnOptions {
                    keep_values: keep,
                    memory: self.reader.memory.clone(),
                },
                |start, len| self.chunk(col, input, start, len),
            )?;
            let (hits, values) = if let Some(result) = native {
                result
            } else {
                let values = self.payload(col, input)?;
                let selection = decoder::eval_early_predicates(&stage.preds, &values, None)?;
                let indices = selection
                    .iter_selected()
                    .map(|i| i as u32)
                    .collect::<Vec<_>>();
                let hits = indices
                    .iter()
                    .map(|&i| input.map_or(i, |rows| rows[i as usize]))
                    .collect::<Vec<_>>();
                let cache = keep.then(|| CachedFilterCol::Values {
                    active_rows: hits.clone(),
                    vec: values.take(&indices),
                });
                (hits, cache)
            };
            if hits.is_empty() {
                return Ok(None);
            }
            active = Some(hits);
            if let Some(values) = values {
                cached.insert(col, values);
            }
        }
        let active = active.as_deref();
        let mut columns: Vec<Vector> = Vec::with_capacity(projection.len());
        let mut positions: HashMap<usize, usize> = HashMap::with_capacity(projection.len());
        for &col in projection {
            if let Some(&prev) = positions.get(&col) {
                columns.push(columns[prev].clone());
                continue;
            }
            let vector = match (cached.remove(&col), active) {
                (Some(cache), Some(rows)) => cache.narrow_to(rows, &schema.field(col).data_type)?,
                _ => self.payload(col, active)?,
            };
            positions.insert(col, columns.len());
            columns.push(vector);
        }
        RowVector::new_with_rows(
            Arc::clone(output),
            columns,
            active.map_or(self.rows, <[u32]>::len),
        )
        .map(Some)
        .map_err(IoError::from_vector)
    }
}
