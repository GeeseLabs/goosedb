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

mod aggregates;
pub(crate) mod bloom;
pub(crate) mod cursor;
mod local_snapshot;
pub(crate) mod metadata;
pub(crate) mod morsel;
pub(crate) mod page_index;
mod planning;

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_parquet::filter;
use goose_parquet::schema::is_direct_fixed_storage;
use goose_vector::ColumnEndpoints;
use goose_vector::ConstantVector;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

pub(crate) use self::filter::collect_table_early_predicates;
pub(crate) use self::filter::parquet_supports_exact_filter;
pub(crate) use self::filter::parquet_supports_exact_runtime_filter;
pub(crate) use self::local_snapshot::Snapshots;
use self::metadata::align_file_schema;
use self::metadata::build_cached_parquet_file;
pub(crate) use self::metadata::extract_rg_col_stats_with_order;
pub use self::metadata::extract_rg_stats;
pub(crate) use self::metadata::extract_rg_stats_with_metadata;
pub(crate) use self::metadata::map_parquet_type;
pub use self::metadata::parquet_schema_from_metadata;
pub use self::metadata::read_parquet_schema;
pub use self::metadata::rg_compressed_bytes;
pub(crate) use self::metadata::row_group_rows;
pub(crate) use self::morsel::decode_rg_column_slice;
pub use self::morsel::read_parquet_morsel;
pub(crate) use self::morsel::stream_planned_parquet_morsel;
use self::page_index::PageIndexCache;
#[cfg(feature = "test-utils")]
use self::page_index::PageIndexProbeState;
use self::page_index::PageScanPlan;
use crate::error::IoError;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::contains_glob;
use crate::glob_hive::discover_hive_partitions;
use crate::glob_hive::expand_with_listed_sizes;
use crate::local_scan::LocalUringDriver;
use crate::object_store::ObjectStore;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::prefetch::ObjectStoreScanOptions;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::ColumnStats;
use crate::stats::can_prune_with_stats;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

#[derive(Clone)]
pub struct CachedParquetFile {
    pub path: PathBuf,
    pub key: String,
    pub pread: Option<PreadFile>,
    pub reader: Option<Arc<SerializedFileReader<PreadFile>>>,
    pub metadata: Arc<ParquetMetaData>,
    pub footer_bytes: Option<bytes::Bytes>,
    pub(crate) tail_bytes: Option<bytes::Bytes>,
    pub(crate) index_cache: Arc<PageIndexCache>,
    arrow_cache: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub(crate) stats_types: Arc<[DataType]>,
    pub(crate) col_rg_stats: Arc<[OnceLock<Vec<Option<ColumnStats>>>]>,
    pub(crate) file_schema: Schema,
    pub(crate) col_map: Vec<Option<usize>>,
    root_leaf_ranges: Vec<Range<usize>>,
    unsupported: Vec<Option<IoError>>,
    /// Statistics exactness flags read from the footer bytes `metadata` was decoded from.
    exactness: Option<Arc<goose_parquet::endpoints::FooterExactness>>,
    pub total_rows: u64,
    pub file_size: u64,
}

/// Polled during long metadata work; its error ends the work and is returned.
pub(crate) type Interrupt<'a> = &'a (dyn Fn() -> exn::Result<(), IoError> + Sync);

/// The [`Interrupt`] of work that nothing cancels.
pub(crate) fn uninterrupted() -> exn::Result<(), IoError> {
    Ok(())
}

/// Advance before pruning so every delete mask uses physical file positions.
pub(crate) fn row_group_span(
    group: &RowGroupMetaData,
    offset: &mut u64,
) -> exn::Result<(u64, usize), IoError> {
    let rows = row_group_rows(group)?;
    let start = *offset;
    *offset = start
        .checked_add(rows as u64)
        .ok_or_else(|| IoError::data_corruption("Parquet row group offset overflow"))?;
    Ok((start, rows))
}

/// The common physical representation must preserve every value of each source type.
fn merged_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right || *right == DataType::Null {
        return Some(left.clone());
    }
    if *left == DataType::Null {
        return Some(right.clone());
    }
    if (left.is_signed_integer() && right.is_signed_integer())
        || (left.is_unsigned_integer() && right.is_unsigned_integer())
    {
        return Some(
            if left.integer_bits() > right.integer_bits() {
                left
            } else {
                right
            }
            .clone(),
        );
    }
    match (left, right) {
        (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
            Some(DataType::Float64)
        }
        (DataType::Decimal(p, s), DataType::Decimal(q, t)) => {
            let scale = *s.max(t);
            let digits = (i16::from(*p) - i16::from(*s)).max(i16::from(*q) - i16::from(*t))
                + i16::from(scale);
            (digits <= 38).then_some(DataType::Decimal(digits as u8, scale))
        }
        _ => None,
    }
}

fn unify_file_schemas(files: &mut [CachedParquetFile]) -> exn::Result<Schema, IoError> {
    let mut fields: Vec<goose_ir::Field> = Vec::new();
    let mut indices = HashMap::<String, usize>::new();
    for (file_idx, file) in files.iter().enumerate() {
        let mut names = HashSet::new();
        for field in &file.file_schema.fields {
            if !names.insert(field.name.as_str()) {
                exn::bail!(IoError::data_corruption(format!(
                    "Duplicate Parquet root column '{}'",
                    field.name
                )));
            }
            if let Some(&index) = indices.get(&field.name) {
                let known = &mut fields[index];
                known.data_type =
                    merged_type(&known.data_type, &field.data_type).ok_or_else(|| {
                        IoError::data_corruption(format!(
                            "Parquet column '{}' has incompatible types {:?} and {:?}",
                            field.name, known.data_type, field.data_type
                        ))
                    })?;
                known.nullable |= field.nullable || field.data_type == DataType::Null;
            } else {
                let mut field = field.clone();
                field.nullable |= file_idx > 0 || field.data_type == DataType::Null;
                indices.insert(field.name.clone(), fields.len());
                fields.push(field);
            }
        }
        for field in &mut fields {
            field.nullable |= !names.contains(field.name.as_str());
        }
    }
    let schema = Schema::new(fields);
    for file in files {
        if !file.is_identity(&schema) {
            align_file_schema(file, Some(&schema));
        }
    }
    Ok(schema)
}

impl CachedParquetFile {
    pub(crate) fn column_rg_stats(&self, col: usize) -> Option<&[Option<ColumnStats>]> {
        let slot = self.col_rg_stats.get(col)?;
        let stats = slot.get_or_init(|| {
            let num_rgs = self.metadata.num_row_groups();
            let Some(root) = self.col_map.get(col).copied().flatten() else {
                return vec![None; num_rgs];
            };
            let expected_type = &self.stats_types[col];
            if self.file_schema.field(root).data_type != *expected_type
                || self.unsupported[root].is_some()
            {
                return vec![None; num_rgs];
            }
            let leaves = &self.root_leaf_ranges[root];
            if leaves.len() != 1 {
                return vec![None; num_rgs];
            }
            let leaf = leaves.start;
            let order = Some(self.metadata.file_metadata().column_order(leaf));
            self.metadata
                .row_groups()
                .iter()
                .map(|rg| metadata::extract_rg_col_stats_with_order(rg, leaf, expected_type, order))
                .collect()
        });
        Some(stats.as_slice())
    }

    #[inline]
    pub(crate) fn rg_col_stats(&self, rg_idx: usize, col: usize) -> Option<&ColumnStats> {
        self.column_rg_stats(col)?.get(rg_idx)?.as_ref()
    }

    fn resident_object(&self) -> Option<&bytes::Bytes> {
        self.tail_bytes
            .as_ref()
            .filter(|tail| tail.len() as u64 == self.file_size)
    }

    fn is_identity(&self, schema: &Schema) -> bool {
        self.col_map.len() == self.file_schema.len()
            && self
                .col_map
                .iter()
                .enumerate()
                .all(|(i, col)| *col == Some(i))
            && self.file_schema == *schema
    }

    fn validate_selected(&self, schema: &Schema, requested: &[usize]) -> exn::Result<(), IoError> {
        for &col in requested {
            if let Some(file_col) = self.col_map[col] {
                if let Some(error) = &self.unsupported[file_col] {
                    return Err(error.clone().into());
                }
                let expected = schema.field(col);
                let actual = self.file_schema.field(file_col);
                if merged_type(&actual.data_type, &expected.data_type).as_ref()
                    != Some(&expected.data_type)
                {
                    exn::bail!(IoError::data_corruption(format!(
                        "Parquet column '{}' in '{}' has type {:?}, expected {:?}",
                        expected.name,
                        crate::redact_uri(&self.key),
                        actual.data_type,
                        expected.data_type,
                    )));
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn plan_pages(
        &self,
        rg_idx: usize,
        projection: &[usize],
        predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: crate::object_store::CoalesceOptions,
        probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        if self.arrow_cache.is_some() {
            // Top-level column ordinals differ from physical leaf indexes here.
            return Ok(None);
        }
        self.index_cache.plan_probed(
            &self.into(),
            rg_idx,
            projection,
            Some(predicates),
            store,
            coalesce,
            probe,
        )
    }

    /// Drops the predicates that row group `rg_idx`'s statistics prove for every row, so
    /// its page index is read only for a column that can still reject a page.
    fn page_predicates_for_group<'a>(
        &self,
        rg_idx: usize,
        schema: &Schema,
        predicates: &'a [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    ) -> Cow<'a, [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)]> {
        let rg = self.metadata.row_group(rg_idx);
        let file_meta = self.metadata.file_metadata();
        let tautology = |col: usize, pred: &crate::parquet_decoder::EarlyPredicate| {
            let dt = &schema.field(col).data_type;
            let column = rg.column(col);
            let non_null = column.column_descr().max_def_level() == 0
                || column.statistics().and_then(|s| s.null_count_opt()) == Some(0);
            let stats = metadata::extract_rg_col_stats_with_order(
                rg,
                col,
                dt,
                Some(file_meta.column_order(col)),
            );
            filter::is_rg_tautology(pred, dt, non_null, stats.as_ref())
        };
        if !predicates
            .iter()
            .any(|(col, preds)| preds.iter().any(|pred| tautology(*col, pred)))
        {
            return Cow::Borrowed(predicates);
        }
        Cow::Owned(
            predicates
                .iter()
                .filter_map(|(col, preds)| {
                    let kept = preds
                        .iter()
                        .filter(|pred| !tautology(*col, pred))
                        .cloned()
                        .collect::<Vec<_>>();
                    (!kept.is_empty()).then_some((*col, kept))
                })
                .collect(),
        )
    }

    fn projected_bytes(&self, rg: &RowGroupMetaData, file_projection: &[usize]) -> u64 {
        metadata::compressed_leaf_bytes(
            rg,
            file_projection
                .iter()
                .flat_map(|&root| self.root_leaf_ranges[root].clone()),
        )
    }
}

/// Footer bytes that one stage descriptor carries inline. Every worker receives and decodes
/// the descriptor, so the files past this budget ship only their recorded length and row
/// count, and each worker reads just the footers of the files it plans.
const MAX_STAGE_INLINE_FOOTER_BYTES: usize = 8 << 20;

pub(crate) mod test_internal {
    use super::*;

    pub struct LazyParquetFile {
        pub path: PathBuf,
        pub key: String,
        /// Object length recorded at planning time, so a deferred footer read needs no size probe.
        pub known_size: Option<u64>,
        /// Footer row count recorded at planning time; bounds rows before the footer loads.
        pub known_rows: Option<u64>,
        pub loaded: OnceLock<CachedParquetFile>,
    }

    #[derive(Clone, Default)]
    pub struct ColumnEstimates {
        pub(super) ndv: OnceLock<Option<DistinctCounts>>,
        pub(super) frequencies: OnceLock<Option<Arc<[FrequencyBand]>>>,
        pub(super) bounds: OnceLock<Option<goose_ir::ColumnStatistics>>,
    }
}
pub(crate) use test_internal::ColumnEstimates;
pub(crate) use test_internal::LazyParquetFile;

#[derive(Debug)]
struct PlannedParquetMorsel {
    inner: ParquetMorsel,
    alignment: Option<Arc<ParquetAlignment>>,
    pages: Option<Arc<PageScanPlan>>,
    arrow_cache: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
}

#[derive(Debug)]
struct ParquetAlignment {
    full_schema: Schema,
    /// Full output projection indices into `full_schema` (`None` = all columns).
    full_projection: Vec<usize>,
    /// Map from physical column index in `physical_schema` to position in `inner`'s output batch.
    phys_col_to_inner_pos: HashMap<usize, usize>,
    physical_col_count: usize,
    hive_values: Vec<ScalarValue>,
    promoted_filters: Vec<(usize, Vec<crate::parquet_decoder::EarlyPredicate>)>,
}

pub(crate) fn indexed_morsel(inner: ParquetMorsel, pages: Option<Arc<PageScanPlan>>) -> IoMorsel {
    wrap_planned_morsel(PlannedParquetMorsel {
        inner,
        pages,
        alignment: None,
        arrow_cache: None,
    })
}

pub(crate) fn indexed_morsel_parts(
    split: &IoMorsel,
) -> Option<(&ParquetMorsel, Option<&Arc<PageScanPlan>>)> {
    if let Some(m) = split.downcast_custom::<ParquetMorsel>() {
        return Some((m, None));
    }
    let planned = split.downcast_custom::<PlannedParquetMorsel>()?;
    if planned.alignment.is_some() || planned.arrow_cache.is_some() {
        return None;
    }
    Some((&planned.inner, planned.pages.as_ref()))
}

fn wrap_planned_morsel(morsel: PlannedParquetMorsel) -> IoMorsel {
    if morsel.alignment.is_none() && morsel.pages.is_none() && morsel.arrow_cache.is_none() {
        IoMorsel::custom(morsel.inner)
    } else {
        IoMorsel::custom(morsel)
    }
}

impl crate::table_source::CustomMorsel for PlannedParquetMorsel {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn with_pushed_aggregates(
        &self,
        aggs: &[goose_vector::ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn goose_vector::CustomMorsel>> {
        if self.alignment.is_some() || self.pages.is_some() {
            return None;
        }
        self.inner.footer_aggregate(aggs, partial_schema)
    }

    fn project_variant_fields(&mut self, fields: &[(usize, Arc<[String]>)]) {
        let paths = fields
            .iter()
            .map(|(col, keys)| (*col, keys.iter().cloned().map(|key| vec![key]).collect()))
            .collect::<Vec<_>>();
        self.project_variant_paths(&paths);
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        let Some(alignment) = &self.alignment else {
            return self.inner.project_variant_paths(fields);
        };
        self.inner
            .set_variant_paths(fields, alignment.full_projection.len(), |output| {
                alignment
                    .phys_col_to_inner_pos
                    .get(alignment.full_projection.get(output)?)
                    .copied()
            });
    }

    fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.inner.pending_io_signal()
    }

    fn waiting_for_io(&self) -> bool {
        self.inner.waiting_for_io()
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        self.inner.io_state()
    }

    fn estimated_rows(&self) -> usize {
        self.inner.num_rows
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        self.inner.planned_scan_bytes()
    }

    fn local_prefetch_bytes(&self) -> Option<u64> {
        self.inner.local_prefetch_bytes()
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        self.inner.estimated_storage_bytes()
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.inner.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.inner.start_row_in_rg as u64
    }

    fn locality_sub_id(&self) -> u64 {
        self.inner.row_group_idx as u64
    }
}

#[derive(Clone, Copy)]
struct DistinctCounts {
    including_null: Estimate<u64>,
    non_null: Estimate<u64>,
}

/// Groups with equal bounds and NDV contribute the same fraction for any literal.
struct FrequencyBand {
    min: ScalarValue,
    max: ScalarValue,
    distinct: Option<u64>,
    rows: u64,
}

pub struct ParquetTableSource {
    name: String,
    paths: Vec<PathBuf>,
    keys: Vec<String>,
    physical_schema: Schema,
    schema: Schema,
    visible_schema: Option<Schema>,
    hive: HivePartitionSpec,
    pub(crate) files: Vec<CachedParquetFile>,
    pub(crate) lazy_files: Vec<LazyParquetFile>,
    pub(crate) total_rows: Estimate<u64>,
    total_bytes: u64,
    column_estimates: Vec<ColumnEstimates>,
    pub(crate) object_store: Option<Arc<dyn ObjectStore>>,
    pub(crate) object_store_opts: ObjectStoreScanOptions,
    storage_credentials: crate::credentials::StorageCredentials,
    pre_pruned_files: usize,
    /// First position of each file key across `files` then `lazy_files`, built on first lookup.
    file_slots: OnceLock<HashMap<String, usize>>,
}

struct MemoryBytesStore {
    key: String,
    data: bytes::Bytes,
    local_replay: bool,
}

impl crate::GooseFile {
    pub fn from_bytes(key: String, data: bytes::Bytes) -> exn::Result<Self, IoError> {
        let store = MemoryBytesStore {
            key: key.clone(),
            data,
            local_replay: false,
        };
        Self::open_with_store(&key, Arc::new(store))
    }
}

impl ObjectStore for MemoryBytesStore {
    fn supports_local_replay(&self) -> bool {
        self.local_replay
    }

    fn schedules_reads(&self) -> bool {
        true
    }
    fn file_len<'a>(&'a self, key: &'a str) -> crate::BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = if key == self.key {
            Ok(self.data.len() as u64)
        } else {
            Err(exn::Exn::new(IoError::table_not_found(format!(
                "In-memory Parquet key not found: {key}"
            ))))
        };
        Box::pin(async move { len })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> crate::BoxFuture<'a, exn::Result<bytes::Bytes, IoError>> {
        let res = if key != self.key {
            Err(exn::Exn::new(IoError::table_not_found(format!(
                "In-memory Parquet key not found: {key}"
            ))))
        } else {
            let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
            let end_usize = start_usize.saturating_add(len);
            if start_usize > self.data.len() || end_usize > self.data.len() {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "In-memory Parquet range {start}..+{len} exceeds size {}",
                    self.data.len()
                ))))
            } else {
                Ok(self.data.slice(start_usize..end_usize))
            }
        };
        Box::pin(async move { res })
    }
}

pub(crate) fn is_parquet_ext(location: &str) -> bool {
    location
        .split(['?', '#'])
        .next()
        .and_then(|path| path.rsplit_once('.'))
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("parquet"))
}

pub(crate) struct ParquetListing {
    pub(crate) files: Vec<ExpandedFile>,
    pub(crate) sizes: HashMap<String, u64>,
    pub(crate) has_glob_or_dir: bool,
}

impl ParquetListing {
    pub(crate) fn expand(
        locations: &[String],
        credentials: &crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if locations.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file or URI",
            )));
        }
        let has_glob_or_dir = locations.iter().any(|l| {
            contains_glob(l)
                || (!crate::is_remote_uri(l)
                    && crate::local_path_from_location(l).is_ok_and(|p| p.is_dir()))
                || (crate::is_remote_uri(l) && !l.contains('?') && !is_parquet_ext(l))
        });

        let mut listed_sizes = HashMap::new();
        let expanded = expand_with_listed_sizes(
            locations,
            credentials,
            Some(is_parquet_ext),
            Some(&mut listed_sizes),
        )?;
        if expanded.is_empty() {
            return Err(exn::Exn::new(IoError::table_not_found(
                "ParquetTableSource found no matching Parquet files",
            )));
        }

        Ok(Self {
            files: expanded,
            sizes: listed_sizes,
            has_glob_or_dir,
        })
    }
}

impl ParquetTableSource {
    /// Opens an in-memory Parquet buffer without touching the local filesystem or disk cache.
    pub fn from_bytes(name: impl Into<String>, bytes: bytes::Bytes) -> exn::Result<Self, IoError> {
        let name = name.into();
        let key = format!("memory://{name}.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryBytesStore {
            key: key.clone(),
            data: bytes,
            local_replay: false,
        });
        Self::open_keys_with_object_store(name, vec![key], store, ObjectStoreScanOptions::default())
    }

    pub fn open(name: impl Into<String>, paths: Vec<PathBuf>) -> exn::Result<Self, IoError> {
        if paths.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        let keys: Vec<String> = paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let mut files = metadata::load_local_files_parallel(&keys, None)?;
        let total_rows: u64 = files.iter().map(|cf| cf.total_rows).sum();
        let total_bytes: u64 = files.iter().map(|cf| cf.file_size).sum();
        let schema = unify_file_schemas(&mut files)?;

        Ok(Self {
            name: name.into(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: HivePartitionSpec::default(),
            files,
            lazy_files: Vec::new(),
            total_rows: Estimate::Exact {
                value: total_rows,
                source: Provenance::ParquetFooter,
            },
            total_bytes,
            object_store: None,
            object_store_opts: ObjectStoreScanOptions::default(),
            storage_credentials: Default::default(),
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    /// Opens one or more local paths, globs (`*`, `?`, `**`), directories, or remote
    /// object-storage URIs (`s3://`, `gs://`, `az://`, `http(s)://`, `file://`), synthesizing
    /// virtual Hive partition columns (`key=value`) over the union of physical schemas.
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_hive(name, &locations, credentials, true)
    }

    /// Open the same listing and reader grants with optional partition discovery.
    pub fn open_locations_with_hive(
        name: impl Into<String>,
        locations: &[String],
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        let listing = ParquetListing::expand(locations, &credentials)?;
        Self::open_expanded_locations(
            name,
            &listing.files,
            &listing.sizes,
            credentials,
            listing.has_glob_or_dir,
            hive_partitioning,
        )
    }

    fn open_expanded_locations(
        name: impl Into<String>,
        expanded: &[ExpandedFile],
        listed_sizes: &HashMap<String, u64>,
        credentials: crate::credentials::StorageCredentials,
        has_glob_or_dir: bool,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        let any_remote = expanded.iter().any(|e| crate::is_remote_uri(&e.uri));
        if !any_remote && !has_glob_or_dir && !expanded.iter().any(|file| file.uri.contains('=')) {
            let paths = expanded
                .iter()
                .map(|e| crate::local_path_from_location(&e.uri))
                .collect::<exn::Result<Vec<_>, _>>()?;
            let mut source = Self::open(name, paths)?;
            source.storage_credentials = credentials;
            return Ok(source);
        }

        let store: Option<Arc<dyn ObjectStore>> = if any_remote {
            let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
                expanded[0].uri.clone(),
                credentials.clone(),
            )?);
            Some(crate::caching::wrap_with_process_cache(
                opendal as Arc<dyn ObjectStore>,
            ))
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        Self::open_expanded(
            name,
            expanded,
            listed_sizes,
            store,
            Default::default(),
            credentials,
            hive_partitioning,
        )
    }

    pub(crate) fn open_expanded(
        name: impl Into<String>,
        expanded: &[ExpandedFile],
        listed_sizes: &HashMap<String, u64>,
        store: Option<Arc<dyn ObjectStore>>,
        opts: ObjectStoreScanOptions,
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        if expanded.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        // Other partition files may extend the physical schema. For remote Hive discovery,
        // read only the trailer and footer so pruned files never supply data pages.
        let partition_files = if hive_partitioning { expanded } else { &[] };
        let footer_only = store.is_some()
            && !discover_hive_partitions(partition_files, &Schema::empty()).is_empty();
        let mut files = if let Some(store) = store.as_ref() {
            metadata::load_remote_files(
                store,
                expanded.iter().map(|file| file.uri.as_str()),
                listed_sizes,
                &opts,
                footer_only,
            )?
        } else {
            let local_keys: Vec<String> = expanded.iter().map(|file| file.uri.clone()).collect();
            metadata::load_local_files_parallel(&local_keys, None)?
        };
        let physical_schema = unify_file_schemas(&mut files)?;
        let hive = discover_hive_partitions(partition_files, &physical_schema);
        let mut schema = physical_schema.clone();
        schema.fields.extend(hive.fields.iter().cloned());
        Ok(Self {
            name: name.into(),
            paths: files.iter().map(|f| f.path.clone()).collect(),
            keys: files.iter().map(|f| f.key.clone()).collect(),
            column_estimates: vec![ColumnEstimates::default(); physical_schema.len()],
            physical_schema,
            schema,
            visible_schema: None,
            hive,
            total_rows: Estimate::Exact {
                value: files.iter().map(|f| f.total_rows).sum(),
                source: Provenance::ParquetFooter,
            },
            total_bytes: files.iter().map(|f| f.file_size).sum(),
            files,
            lazy_files: Vec::new(),
            object_store: store,
            object_store_opts: opts,
            storage_credentials: credentials,
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    /// Opens a Parquet table backed by an async `ObjectStore` (e.g. `OpenDalObjectStore`,
    /// `CachingObjectStore`, or a test simulator) from local `PathBuf` keys.
    pub fn open_with_object_store(
        name: impl Into<String>,
        paths: Vec<PathBuf>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
    ) -> exn::Result<Self, IoError> {
        let keys = paths
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::open_keys_with_object_store(name, keys, store, opts)
    }

    /// Opens a Parquet table backed by an async `ObjectStore` over string object keys / URIs.
    /// Footers are loaded once via tail-read GET(s) through `store`, and query scans execute
    /// using either `NaiveSerial` or `AsyncPrefetchCoalesced` mode per `opts`.
    /// This synchronous API blocks on the I/O runtime, so call it on a blocking
    /// thread when integrating with an async runtime.
    pub fn open_keys_with_object_store(
        name: impl Into<String>,
        keys: Vec<String>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
    ) -> exn::Result<Self, IoError> {
        if keys.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        let mut files = metadata::load_remote_files(
            &store,
            keys.iter().map(String::as_str),
            &HashMap::new(),
            &opts,
            false,
        )?;
        let paths = files.iter().map(|file| file.path.clone()).collect();
        let total_rows = files.iter().map(|file| file.total_rows).sum();
        let total_bytes = files.iter().map(|file| file.file_size).sum();
        let schema = unify_file_schemas(&mut files)?;
        Ok(Self {
            name: name.into(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: HivePartitionSpec::default(),
            files,
            lazy_files: Vec::new(),
            total_rows: Estimate::Exact {
                value: total_rows,
                source: Provenance::ParquetFooter,
            },
            total_bytes,
            object_store: Some(store),
            object_store_opts: opts,
            storage_credentials: Default::default(),
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    fn with_virtual_filename(mut self) -> Self {
        let visible = self.schema.clone();
        if self.hive.add_filename(&mut self.schema, &self.keys) {
            self.visible_schema = Some(visible);
        }
        self
    }

    /// Makes the virtual filename visible to wildcard scans and schema inspection.
    pub fn with_filename(mut self) -> Self {
        self.visible_schema = None;
        self
    }

    /// Clones this `ParquetTableSource` (reusing cached metadata & `ObjectStore`) with new
    /// `ObjectStoreScanOptions` (e.g. switching between `NaiveSerial` and
    /// `AsyncPrefetchCoalesced`).
    pub fn with_object_store_options(&self, opts: ObjectStoreScanOptions) -> Self {
        let lazy_files = self
            .lazy_files
            .iter()
            .map(|lf| {
                let cell = OnceLock::new();
                if let Some(cf) = lf.loaded.get() {
                    let _ = cell.set(cf.clone());
                }
                LazyParquetFile {
                    path: lf.path.clone(),
                    key: lf.key.clone(),
                    known_size: lf.known_size,
                    known_rows: lf.known_rows,
                    loaded: cell,
                }
            })
            .collect();
        Self {
            name: self.name.clone(),
            paths: self.paths.clone(),
            keys: self.keys.clone(),
            physical_schema: self.physical_schema.clone(),
            schema: self.schema.clone(),
            visible_schema: self.visible_schema.clone(),
            hive: self.hive.clone(),
            column_estimates: self.column_estimates.clone(),
            files: self.files.clone(),
            lazy_files,
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            object_store: self.object_store.clone(),
            object_store_opts: opts,
            storage_credentials: self.storage_credentials.clone(),
            pre_pruned_files: self.pre_pruned_files,
            file_slots: OnceLock::new(),
        }
    }

    pub fn partition_columns(&self) -> Vec<String> {
        // The implicit filename column is hidden and is never a sink partition key.
        self.hive
            .fields
            .iter()
            .filter(|field| self.schema().index_of(&field.name).is_some())
            .map(|field| field.name.clone())
            .collect()
    }

    fn estimated_totals(&self) -> Option<(Estimate<u64>, u64)> {
        if self.total_bytes != 0 || self.lazy_files.is_empty() {
            return Some((self.total_rows, self.total_bytes));
        }
        self.lazy_files
            .iter()
            .try_fold((0u64, 0u64), |(rows, bytes), file| {
                let loaded = file.loaded.get()?;
                Some((
                    rows.saturating_add(loaded.total_rows),
                    bytes.saturating_add(loaded.file_size),
                ))
            })
            .map(|(rows, bytes)| {
                (
                    Estimate::Exact {
                        value: rows,
                        source: Provenance::ParquetFooter,
                    },
                    bytes,
                )
            })
    }

    fn prefetch_lazy_files(&self, indices: &[usize]) -> exn::Result<(), IoError> {
        self.prefetch_lazy_files_with(indices, &uninterrupted)
    }

    /// Loads deferred footers, polling `interrupt` for every file and while decoding it.
    fn prefetch_lazy_files_with(
        &self,
        indices: &[usize],
        interrupt: Interrupt<'_>,
    ) -> exn::Result<(), IoError> {
        let uncached: Vec<usize> = indices
            .iter()
            .copied()
            .filter(|&idx| self.lazy_files[idx].loaded.get().is_none())
            .collect();
        if uncached.len() <= 1 {
            return Ok(());
        }
        let loaded = if let Some(store) = self.object_store.as_ref() {
            let entries: Vec<(&str, Option<u64>)> = uncached
                .iter()
                .map(|&idx| {
                    let lf = &self.lazy_files[idx];
                    (lf.key.as_str(), lf.known_size)
                })
                .collect();
            metadata::load_remote_files_with_known_sizes(
                store,
                entries,
                &self.object_store_opts,
                false,
                Some(&self.physical_schema),
                interrupt,
            )?
        } else {
            let keys: Vec<String> = uncached
                .iter()
                .map(|&idx| self.lazy_files[idx].key.clone())
                .collect();
            metadata::load_local_files_parallel_with(&keys, Some(&self.physical_schema), interrupt)?
        };
        for (idx, cf) in uncached.into_iter().zip(loaded) {
            let _ = self.lazy_files[idx].loaded.set(cf);
        }
        Ok(())
    }

    fn ensure_lazy_file(&self, idx: usize) -> exn::Result<&CachedParquetFile, IoError> {
        self.ensure_lazy_file_with(idx, &uninterrupted)
    }

    fn ensure_lazy_file_with(
        &self,
        idx: usize,
        interrupt: Interrupt<'_>,
    ) -> exn::Result<&CachedParquetFile, IoError> {
        let lf = &self.lazy_files[idx];
        if let Some(cf) = lf.loaded.get() {
            return Ok(cf);
        }
        let cf = metadata::load_single_parquet_file_with(
            &lf.key,
            self.object_store.as_ref(),
            lf.known_size,
            Some(&self.physical_schema),
            false,
            interrupt,
        )?;
        let _ = lf.loaded.set(cf);
        Ok(lf.loaded.get().expect("lazy file initialized"))
    }

    pub(crate) fn from_stage_scan(
        name: &str,
        scan: crate::stage_scan::ParquetStageScan,
        footer_blobs: &[bytes::Bytes],
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<Self>, IoError> {
        let physical_schema = scan.physical_schema.into_ir()?;
        let mut hive_fields = Vec::with_capacity(scan.hive_fields.len());
        for f in scan.hive_fields {
            hive_fields.push(f.into_ir()?);
        }
        let mut full_fields = physical_schema.fields.clone();
        full_fields.extend(hive_fields.iter().cloned());
        let schema = Schema::new(full_fields);
        let visible_schema = crate::stage_scan::without_hidden_virtual(
            &schema,
            hive_fields.len(),
            scan.hidden_virtual_cols,
        )?;

        let first_remote = scan
            .files
            .iter()
            .find(|f| crate::is_remote_uri(&f.key))
            .map(|f| f.key.as_str());
        let object_store: Option<Arc<dyn ObjectStore>> = if let Some(remote) = first_remote {
            Some(crate::open_store_for_location(remote, credentials.clone())?)
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        let mut paths = Vec::with_capacity(scan.files.len());
        let mut keys = Vec::with_capacity(scan.files.len());
        let mut per_file_values = Vec::with_capacity(scan.files.len());
        let mut lazy_files = Vec::with_capacity(scan.files.len());
        let mut total_rows = 0u64;
        let mut row_source = Provenance::ParquetFooter;
        let mut total_bytes = 0u64;

        let local_snapshot = object_store.is_none()
            && hive_fields.len() == scan.hidden_virtual_cols
            && scan.pre_pruned_files == 0
            && (1..=local_snapshot::MAX_FILES).contains(&scan.files.len())
            && scan
                .files
                .iter()
                .all(|file| file.file_rows.is_some() && !file.key.contains('='));

        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let path = PathBuf::from(&f.key);
            let cell = OnceLock::new();
            let mut decoded_from_blob = false;
            if object_store.is_some()
                && let (Some(sz), Some(bidx)) = (f.file_size, f.footer_blob_idx)
                && let Some(blob) = footer_blobs.get(bidx)
                && (blob.len() as u64) <= sz
            {
                let footer_start = sz - blob.len() as u64;
                let slice = ColumnChunkSlice::from_bytes(blob.clone(), footer_start, sz);
                let reader = SerializedFileReader::new(slice).map_err(|e| {
                    IoError::data_corruption(format!(
                        "Failed to decode stage Parquet footer for '{}': {e}",
                        f.key
                    ))
                })?;
                let meta = Arc::new(reader.metadata().clone());
                let cf = build_cached_parquet_file(
                    path.clone(),
                    f.key.clone(),
                    None,
                    None,
                    meta,
                    Some((blob.clone(), blob.clone())),
                    Some(&physical_schema),
                    sz,
                )?;
                total_rows += cf.total_rows;
                total_bytes += sz;
                decoded_from_blob = true;
                let _ = cell.set(cf);
            }
            if !decoded_from_blob {
                if f.file_rows.is_none() {
                    row_source = Provenance::StageFallback;
                } else if row_source == Provenance::ParquetFooter {
                    row_source = Provenance::StageMetadata;
                }
                total_rows =
                    total_rows.saturating_add(f.file_rows.unwrap_or(scan.fallback_rows_per_file));
                total_bytes =
                    total_bytes.saturating_add(f.file_size.unwrap_or(scan.fallback_bytes_per_file));
            }
            paths.push(path.clone());
            keys.push(f.key.clone());
            lazy_files.push(LazyParquetFile {
                path,
                key: f.key,
                known_size: f.file_size,
                known_rows: f.file_rows,
                loaded: cell,
            });
        }

        let hive = HivePartitionSpec {
            fields: hive_fields,
            per_file_values,
        };
        // Reuse the worker's version-checked open descriptors for an ordinary
        // local stage. The wire schema and virtual values still bind the scan.
        // Leave unavailable or incompatible inputs to the usual lazy reader.
        if local_snapshot {
            let listing = ParquetListing {
                files: keys
                    .iter()
                    .map(|uri| ExpandedFile {
                        uri: uri.clone(),
                        scan_root: None,
                    })
                    .collect(),
                sizes: HashMap::new(),
                has_glob_or_dir: false,
            };
            if let Some(source) = listing
                .open_shared(name, credentials.clone(), false)
                .ok()
                .filter(|source| {
                    source.physical_schema == physical_schema
                        && source.schema == schema
                        && source.visible_schema == visible_schema
                        && source.keys == keys
                        && source.hive.per_file_values == hive.per_file_values
                })
            {
                return Ok(source);
            }
        }
        let all_eager = hive.fields.len() == scan.hidden_virtual_cols
            && !lazy_files.is_empty()
            && lazy_files.iter().all(|lf| lf.loaded.get().is_some());
        let (files, lazy_files) = if all_eager {
            let eager = lazy_files
                .into_iter()
                .map(|lf| lf.loaded.into_inner().expect("verified loaded"))
                .collect();
            (eager, Vec::new())
        } else {
            (Vec::new(), lazy_files)
        };
        Ok(Arc::new(Self {
            name: name.to_owned(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema,
            schema,
            visible_schema,
            hive,
            files,
            lazy_files,
            total_rows: match row_source {
                Provenance::ParquetFooter => Estimate::Exact {
                    value: total_rows,
                    source: row_source,
                },
                _ => Estimate::Point {
                    value: total_rows,
                    source: row_source,
                },
            },
            total_bytes,
            object_store,
            object_store_opts: ObjectStoreScanOptions::default(),
            storage_credentials: credentials,
            pre_pruned_files: scan.pre_pruned_files,
            file_slots: OnceLock::new(),
        }))
    }

    /// Loads and returns metadata for all files in this source (used by maintenance diagnostics).
    pub fn load_all_files(&self) -> exn::Result<Vec<CachedParquetFile>, IoError> {
        if !self.files.is_empty() {
            return Ok(self.files.clone());
        }
        let all_indices: Vec<usize> = (0..self.lazy_files.len()).collect();
        self.prefetch_lazy_files(&all_indices)?;
        let mut out = Vec::with_capacity(self.lazy_files.len());
        for idx in 0..self.lazy_files.len() {
            out.push(self.ensure_lazy_file(idx)?.clone());
        }
        Ok(out)
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    fn distinct_counts(&self, name: &str) -> Option<DistinctCounts> {
        let col = self.schema.index_of(name)?;
        if col >= self.physical_schema.len() || !self.lazy_files.is_empty() {
            return None;
        }
        *self.column_estimates[col]
            .ndv
            .get_or_init(|| self.column_ndv(col))
    }

    fn column_ndv(&self, col: usize) -> Option<DistinctCounts> {
        let integer = |v: &ScalarValue| match v {
            ScalarValue::Date32(n) => Some(i128::from(*n)),
            _ => v.as_integer(),
        };
        let mut lo = i128::MAX;
        let mut hi = i128::MIN;
        let mut all_ranges = true;
        let mut single_value = None;
        let mut same_value = true;
        let mut bytes = matches!(
            self.schema.field(col).data_type,
            DataType::Utf8 | DataType::Binary
        )
        .then(metadata::ByteDomain::default);
        let mut distinct_sum = Some(0u64);
        let mut logical_distinct_sum = Some(0u64);
        let mut largest_group = 0;
        let mut proven_largest_group = 0;
        let mut endpoints = HashSet::<&ScalarValue>::new();
        // Collect per-row-group `(min, max, logical_count)` intervals for exact
        // weighted-interval-scheduling lower bound on distinct values (handles both
        // unsorted row groups and partially-overlapping sliding windows such as
        // `cs_ship_date_sk`).
        let mut intervals: Vec<(&ScalarValue, &ScalarValue, u64)> = Vec::new();
        let mut all_interval_bounds = true;
        let mut proven_null = false;
        let mut has_null = false;
        for file in &self.files {
            let col_stats = file.column_rg_stats(col)?;
            for (rg, st) in file.metadata.row_groups().iter().zip(col_stats) {
                let rows = u64::try_from(rg.num_rows()).ok()?;
                if rows == 0 {
                    continue;
                }
                let Some(root) = file.col_map[col] else {
                    // Schema alignment materializes a missing column as NULL.
                    has_null = true;
                    proven_null = true;
                    continue;
                };
                let st = st.as_ref()?;
                has_null |= st.null_count != Some(0);
                proven_null |= st.null_count.is_some_and(|n| n > 0);
                if st.null_count == Some(rows) {
                    continue;
                }
                if let Some((l, h)) = st
                    .min
                    .as_ref()
                    .and_then(integer)
                    .zip(st.max.as_ref().and_then(integer))
                {
                    lo = lo.min(l);
                    hi = hi.max(h);
                } else {
                    all_ranges = false;
                }
                // Floating bounds omit NaNs, so equal bounds alone cannot prove a constant.
                let constant = st.min.as_ref().filter(|v| {
                    !matches!(v, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                        && st.max.as_ref() == Some(*v)
                });
                if let Some(value) = constant {
                    same_value &= single_value.get_or_insert(value) == &value;
                } else {
                    same_value = false;
                }
                let leaves = &file.root_leaf_ranges[root];
                let chunk = (leaves.len() == 1).then(|| rg.column(leaves.start));
                bytes = bytes.and_then(|domain| {
                    domain.add(st, rows, chunk?.unencoded_byte_array_data_bytes()?)
                });
                let parquet_stats = chunk.and_then(|c| c.statistics());
                let group_no_null = st.null_count == Some(0);
                let count = constant
                    .map(|_| 1)
                    .or_else(|| parquet_stats.and_then(|s| s.distinct_count_opt()));
                // Parquet's `distinct_count` is measured in the physical domain and
                // does not standardize whether NULL is included. Keep raw `count`
                // for upper bounds (decoding can only merge values, never split);
                // only accept physical `distinct_count` as a non-null lower bound
                // when decoding is injective into the logical domain, subtracting 1
                // on groups that may contain NULLs.
                let logical_distinct_count = chunk.is_some_and(|c| {
                    let dt = &self.schema.field(col).data_type;
                    if dt.is_float() {
                        return false;
                    }
                    if matches!(dt, DataType::Decimal(_, _))
                        && c.column_descr().physical_type() == parquet::basic::Type::BYTE_ARRAY
                    {
                        return false;
                    }
                    matches!(
                        metadata::scalar_encoding(c.column_descr()),
                        Ok(None
                            | Some(
                                metadata::ScalarEncoding::TimestampMillis
                                    | metadata::ScalarEncoding::TimeMillis
                                    | metadata::ScalarEncoding::Uuid
                            ))
                    )
                });
                let logical_count = constant.map(|_| 1).or_else(|| {
                    logical_distinct_count
                        .then(|| parquet_stats.and_then(|s| s.distinct_count_opt()))
                        .flatten()
                });
                let non_null_lower_count = constant.map(|_| 1).or_else(|| {
                    logical_count.map(|n| {
                        if group_no_null {
                            n
                        } else {
                            n.saturating_sub(1)
                        }
                    })
                });
                // Count row-group endpoints as witnessed values only when proven:
                // - ByteArray / FixedLenByteArray preserve Thrift exactness flags.
                // - Integer/boolean stats drop explicit exact=false in parquet-rs, so require a
                //   dense unscaled interval on a proven-no-NULL (or constant) group where
                //   `non_null_lower_count == span`, proving every value in [min, max] occurs.
                let unscaled_discrete = |v: &ScalarValue| match v {
                    ScalarValue::Boolean(b) => Some(i128::from(*b)),
                    ScalarValue::Date32(n) => Some(i128::from(*n)),
                    ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
                    ScalarValue::Decimal128(n, _, _) => Some(*n),
                    _ => v.as_integer(),
                };
                let (min_witnessed, max_witnessed) = match parquet_stats {
                    Some(
                        s @ (parquet::file::statistics::Statistics::ByteArray(_)
                        | parquet::file::statistics::Statistics::FixedLenByteArray(_)),
                    ) => (s.min_is_exact(), s.max_is_exact()),
                    Some(
                        parquet::file::statistics::Statistics::Boolean(_)
                        | parquet::file::statistics::Statistics::Int32(_)
                        | parquet::file::statistics::Statistics::Int64(_),
                    ) => {
                        let unscaled = chunk.is_some_and(|c| {
                            metadata::scalar_encoding(c.column_descr())
                                .ok()
                                .flatten()
                                .is_none()
                        });
                        let dense = unscaled
                            && (constant.is_some() || group_no_null)
                            && non_null_lower_count.is_some()
                            && st
                                .min
                                .as_ref()
                                .and_then(unscaled_discrete)
                                .zip(st.max.as_ref().and_then(unscaled_discrete))
                                .and_then(|(l, h)| crate::stats::integer_domain_span(l, h))
                                == non_null_lower_count;
                        (dense, dense)
                    }
                    _ => (false, false),
                };
                let valid_witness = |v: &ScalarValue| {
                    !matches!(
                        v,
                        ScalarValue::Float32(_) | ScalarValue::Float64(_) | ScalarValue::Null(_)
                    )
                };
                if let Some(v) = st
                    .min
                    .as_ref()
                    .filter(|v| min_witnessed && valid_witness(v))
                {
                    endpoints.insert(v);
                }
                if let Some(v) = st
                    .max
                    .as_ref()
                    .filter(|v| max_witnessed && valid_witness(v))
                {
                    endpoints.insert(v);
                }
                if let (Some(low), Some(high), Some(w)) =
                    (st.min.as_ref(), st.max.as_ref(), logical_count)
                {
                    if !low.data_type().is_float()
                        && low
                            .sql_partial_cmp(high)
                            .is_some_and(|ord| ord != std::cmp::Ordering::Greater)
                    {
                        intervals.push((low, high, w));
                    } else {
                        all_interval_bounds = false;
                    }
                } else {
                    all_interval_bounds = false;
                }
                largest_group = largest_group.max(logical_count.unwrap_or(0));
                proven_largest_group = proven_largest_group.max(non_null_lower_count.unwrap_or(0));
                logical_distinct_sum = logical_distinct_sum
                    .zip(logical_count)
                    .map(|(sum, n)| sum.saturating_add(n));
                distinct_sum = distinct_sum
                    .zip(count)
                    .map(|(sum, n)| sum.saturating_add(n));
            }
        }
        let span = all_ranges
            .then(|| crate::stats::integer_domain_span(lo, hi))
            .flatten();
        let estimate = if same_value {
            u64::from(single_value.is_some())
        } else {
            span.into_iter()
                .chain(distinct_sum)
                .chain(bytes.and_then(metadata::ByteDomain::ndv))
                .min()?
        };
        let point_lower = largest_group.max(endpoints.len() as u64);
        let proven_non_null_lower = proven_largest_group.max(endpoints.len() as u64);
        // Weighted interval scheduling over row-group `[min, max]` ranges proves a
        // sound lower bound on the union NDV: any strictly disjoint chain (`hi_a < lo_b`)
        // contributes its full distinct count, and integer ranges touching at one shared
        // boundary (`hi_a == lo_b`) share at most that single value (`weight - 1`).
        let interval_lower = (all_interval_bounds && !intervals.is_empty()).then(|| {
            intervals.sort_by(|a, b| {
                a.1.sql_partial_cmp(b.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| {
                        a.0.sql_partial_cmp(b.0)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
            });
            let mut dp: Vec<u64> = Vec::with_capacity(intervals.len());
            for (i, &(low, _high, weight)) in intervals.iter().enumerate() {
                let prev = if i == 0 { 0 } else { dp[i - 1] };
                // Largest j < i with intervals[j].max < low (strictly disjoint).
                let strict_end = intervals[..i].partition_point(|iv| {
                    iv.1.sql_partial_cmp(low) == Some(std::cmp::Ordering::Less)
                });
                let strict_val = if strict_end > 0 {
                    dp[strict_end - 1].saturating_add(weight)
                } else {
                    weight
                };
                // Largest j < i with intervals[j].max <= low (touching at `low`, sharing <= 1).
                let touch_val = if integer(low).is_some() {
                    let touch_end = intervals[..i].partition_point(|iv| {
                        iv.1.sql_partial_cmp(low)
                            .is_some_and(|ord| ord != std::cmp::Ordering::Greater)
                    });
                    if touch_end > strict_end {
                        dp[touch_end - 1].saturating_add(weight.saturating_sub(1))
                    } else {
                        0
                    }
                } else {
                    0
                };
                dp.push(prev.max(strict_val).max(touch_val));
            }
            dp.last().copied().unwrap_or(0)
        });
        let point = logical_distinct_sum
            .filter(|_| point_lower > 0 && !same_value)
            .map(|_| interval_lower.unwrap_or(point_lower).max(point_lower));
        let domain = |include_null: bool| {
            let limit = estimate
                .saturating_add(u64::from(include_null && has_null))
                .min(self.total_rows.costing_value());
            let proven_lower = proven_non_null_lower
                .saturating_add(u64::from(include_null && proven_null))
                .min(limit);
            if proven_lower == limit {
                return Estimate::Exact {
                    value: limit,
                    source: Provenance::ParquetFooter,
                };
            }
            match point {
                Some(value) => Estimate::Capped {
                    point: value
                        .saturating_add(u64::from(include_null && proven_null))
                        .min(limit),
                    point_source: Provenance::Distribution,
                    limit,
                    limit_source: Provenance::ParquetFooter,
                },
                None => Estimate::Upper {
                    limit,
                    source: Provenance::ParquetFooter,
                },
            }
        };
        Some(DistinctCounts {
            including_null: domain(true),
            non_null: domain(false),
        })
    }

    fn frequency_bands(&self, col: usize) -> Option<Arc<[FrequencyBand]>> {
        let mut bands = BTreeMap::<_, u64>::new();
        for file in &self.files {
            let Some(root) = file.col_map[col] else {
                continue;
            };
            let leaves = &file.root_leaf_ranges[root];
            if leaves.len() != 1 {
                return None;
            }
            let col_stats = file.column_rg_stats(col)?;
            for (group, column) in file.metadata.row_groups().iter().zip(col_stats) {
                let column = column.as_ref()?;
                let rows = u64::try_from(group.num_rows())
                    .ok()?
                    .checked_sub(column.null_count?)?;
                if rows == 0 {
                    continue;
                }
                let (lo, hi) = (column.min.as_ref()?, column.max.as_ref()?);
                let ndv = if lo == hi {
                    Some(1)
                } else {
                    group
                        .column(leaves.start)
                        .statistics()
                        .and_then(|s| s.distinct_count_opt())
                };
                let sum = bands.entry((lo.clone(), hi.clone(), ndv)).or_default();
                *sum = sum.checked_add(rows)?;
            }
        }
        Some(
            bands
                .into_iter()
                .map(|((min, max, distinct), rows)| FrequencyBand {
                    min,
                    max,
                    distinct,
                    rows,
                })
                .collect(),
        )
    }

    pub fn object_store(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.object_store.as_ref()
    }

    pub fn paths(&self) -> &[PathBuf] {
        &self.paths
    }

    pub fn files(&self) -> &[CachedParquetFile] {
        &self.files
    }
}

fn tail_morsel(split: &IoMorsel) -> Option<(&ParquetMorsel, Option<&PlannedParquetMorsel>)> {
    let planned = split.downcast_custom::<PlannedParquetMorsel>();
    if planned.is_some_and(|p| p.alignment.is_some() || p.arrow_cache.is_some()) {
        return None;
    }
    let m = planned
        .map(|p| &p.inner)
        .or_else(|| split.downcast_custom::<ParquetMorsel>())?;
    if m.projection
        .as_deref()
        .map_or_else(|| m.full_schema.is_empty(), <[usize]>::is_empty)
        || m.object_store.is_some()
        || m.pread_file.is_none()
        || m.struct_leaf_paths.is_some()
        || !m.scan_filters.is_empty()
        || !m.runtime_filters.is_empty()
    {
        return None;
    }
    if planned.and_then(|p| p.pages.as_ref()).is_none() {
        let meta = m.local_metadata()?;
        let group = meta.row_groups().get(m.row_group_idx)?;
        let supported = |col| {
            group.column(col).offset_index_range().is_some()
                && group.column(col).dictionary_page_offset().is_none()
                && !m.full_schema.field(col).data_type.is_variable_width()
                && crate::parquet_decoder::supports_native_col(
                    group,
                    col,
                    &m.full_schema.field(col).data_type,
                )
        };
        let eligible = m.projection.as_ref().map_or_else(
            || (0..m.full_schema.len()).all(supported),
            |cols| !cols.is_empty() && cols.iter().copied().all(supported),
        );
        if !eligible {
            return None;
        }
    }
    Some((m, planned))
}

/// Leave two schedulable row groups per driver so one slow group can be stolen.
pub(crate) fn parallel_row_group_threshold(drivers: usize) -> usize {
    drivers.max(1).saturating_mul(2)
}

/// A whole group avoids starting a second decoder on the same column chunks.
/// Limit it to two ordinary tasks to bound work between scheduling points.
pub(crate) fn row_group_stride(rows: usize, task_rows: usize, enough_groups: bool) -> usize {
    if enough_groups && rows <= task_rows.saturating_mul(2) {
        rows.max(1)
    } else {
        task_rows
    }
}

impl ParquetTableSource {
    /// Returns the loaded footer for `key` without scanning every file on each tail split.
    fn loaded_file(&self, key: &str) -> Option<&CachedParquetFile> {
        let slots = self.file_slots.get_or_init(|| {
            let keys = self.files.iter().map(|f| &f.key);
            let mut slots = HashMap::with_capacity(self.files.len() + self.lazy_files.len());
            for (slot, key) in keys
                .chain(self.lazy_files.iter().map(|f| &f.key))
                .enumerate()
            {
                slots.entry(key.clone()).or_insert(slot);
            }
            slots
        });
        let slot = *slots.get(key)?;
        match slot.checked_sub(self.files.len()) {
            None => self.files.get(slot),
            // A repeated lazy key may have loaded only a later entry.
            Some(lazy) => self.lazy_files[lazy].loaded.get().or_else(|| {
                self.lazy_files[lazy + 1..]
                    .iter()
                    .filter(|f| f.key == key)
                    .find_map(|f| f.loaded.get())
            }),
        }
    }
}

/// A decoder predicate can run before materialization. Other exact predicates
/// need an aligned vector (including synthesized NULLs for missing columns).
#[derive(Debug)]
struct BatchFilters {
    output: Arc<Schema>,
    tests: Vec<(usize, filter::ColumnPredicate)>,
}

impl BatchFilters {
    fn apply(&self, mut batch: RowVector) -> exn::Result<Option<RowVector>, IoError> {
        for (pos, test) in &self.tests {
            let keep = test.select(&batch.columns[*pos], batch.selection.as_ref())?;
            if keep.is_empty_selection() {
                return Ok(None);
            }
            batch = batch.with_selection(keep);
        }
        batch.columns.truncate(self.output.len());
        batch.schema = self.output.clone();
        Ok(Some(batch.compact()))
    }
}

#[derive(Debug)]
struct FilteredMorsel {
    inner: IoMorsel,
    filters: Arc<BatchFilters>,
}

impl crate::table_source::CustomMorsel for FilteredMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        // Filter-only columns are appended after the visible output slots.
        if let IoMorsel::Custom(inner) = &mut self.inner
            && let Some(m) = Arc::get_mut(inner)
        {
            m.project_variant_paths(fields);
        }
    }
    fn estimated_rows(&self) -> usize {
        self.inner.estimated_rows()
    }
    fn planned_scan_bytes(&self) -> Option<u64> {
        self.inner.planned_scan_bytes()
    }
    fn local_prefetch_bytes(&self) -> Option<u64> {
        self.inner.local_prefetch_bytes()
    }
    fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.inner.pending_io_signal()
    }
    fn waiting_for_io(&self) -> bool {
        self.inner.waiting_for_io()
    }
    fn io_state(&self) -> goose_vector::MorselIoState {
        self.inner.io_state()
    }
    fn locality_key(&self) -> Option<&str> {
        self.inner.locality_key().map(|(key, _)| key)
    }
    fn locality_sub_id(&self) -> u64 {
        self.inner.locality_key().map_or(0, |(_, id)| id)
    }
    fn locality_offset(&self) -> u64 {
        match &self.inner {
            IoMorsel::Custom(m) => m.locality_offset(),
            _ => 0,
        }
    }
    fn estimated_storage_bytes(&self) -> Option<u64> {
        match &self.inner {
            IoMorsel::Custom(m) => m.estimated_storage_bytes(),
            _ => None,
        }
    }
}

fn inner_morsel(m: &IoMorsel) -> &IoMorsel {
    m.downcast_custom::<FilteredMorsel>()
        .map_or(m, |filtered| &filtered.inner)
}

struct FilteredCursor {
    inner: Box<dyn MorselBatchCursor>,
    filters: Arc<BatchFilters>,
}

impl MorselBatchCursor for FilteredCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        loop {
            match self.inner.poll_next_batch()? {
                MorselPoll::Batch(batch) => {
                    if let Some(batch) = self.filters.apply(batch)? {
                        return Ok(MorselPoll::Batch(batch));
                    }
                }
                other => return Ok(other),
            }
        }
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn synthetic_parquet_table_source(cached: CachedParquetFile) -> ParquetTableSource {
    let schema = cached.file_schema.clone();
    let total = cached.total_rows;
    ParquetTableSource {
        name: "synthetic".to_string(),
        paths: vec![],
        keys: vec!["synthetic.parquet".to_string()],
        column_estimates: vec![ColumnEstimates::default(); schema.len()],
        physical_schema: schema.clone(),
        schema,
        visible_schema: None,
        hive: HivePartitionSpec::default(),
        files: vec![cached],
        lazy_files: vec![],
        total_rows: Estimate::Exact {
            value: total,
            source: Provenance::ParquetFooter,
        },
        total_bytes: 0,
        object_store: None,
        object_store_opts: Default::default(),
        storage_credentials: Default::default(),
        pre_pruned_files: 0,
        file_slots: Default::default(),
    }
}

pub(crate) fn open_scan_cursor(
    morsel: &IoMorsel,
    prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    ring: Option<Arc<parking_lot::Mutex<crate::uring::PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let cursor = cursor::open_parquet_or_hive_cursor(
        inner_morsel(morsel),
        prefetched,
        ring,
        batch_size,
        max_window_bytes,
    )?;
    Ok(match morsel.downcast_custom::<FilteredMorsel>() {
        None => cursor,
        Some(filtered) => cursor.map(|inner| {
            Box::new(FilteredCursor {
                inner,
                filters: filtered.filters.clone(),
            }) as Box<dyn MorselBatchCursor>
        }),
    })
}

impl ParquetTableSource {
    pub(crate) fn partition_tests(
        &self,
        filters: &[Expr],
        runtime: &[RuntimeFilter],
    ) -> Vec<(usize, filter::ColumnPredicate)> {
        if self.hive.is_empty() {
            return Vec::new();
        }
        let physical = self.physical_schema.len();
        let mut tests = filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
            .filter_map(|e| filter::column_predicate(&self.schema, &e))
            .filter_map(|(idx, pred)| Some((idx.checked_sub(physical)?, pred)))
            .collect::<Vec<_>>();
        for rf in runtime {
            if let Some(idx) = self.schema.index_of(&rf.column_name)
                && idx >= physical
                && rf
                    .logical_type()
                    .is_none_or(|tag| *tag == self.schema.field(idx).data_type)
            {
                tests.push((
                    idx - physical,
                    filter::ColumnPredicate::Early(
                        crate::parquet_decoder::EarlyPredicate::Runtime(rf.clone()),
                    ),
                ));
            }
        }
        tests
    }

    fn partition_rejected(
        &self,
        file: usize,
        tests: &[(usize, filter::ColumnPredicate)],
    ) -> exn::Result<bool, IoError> {
        for (index, test) in tests {
            let value = self
                .hive
                .per_file_values
                .get(file)
                .and_then(|row| row.get(*index))
                .ok_or_else(|| IoError::data_corruption("Missing Parquet partition value"))?;
            if test
                .select(&Vector::new_constant(value.clone(), 1), None)?
                .is_empty_selection()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn plan_filtered_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut tests = Vec::new();
        let mut expanded = None;
        for expr in filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
        {
            if let Some((idx, pred)) = filter::column_predicate(&self.physical_schema, &expr)
                && !pred.is_early()
            {
                let cols = expanded.get_or_insert_with(|| {
                    projection.map_or_else(|| (0..self.schema().len()).collect(), <[usize]>::to_vec)
                });
                let pos = cols.iter().position(|c| *c == idx).unwrap_or_else(|| {
                    cols.push(idx);
                    cols.len() - 1
                });
                tests.push((pos, pred));
            }
        }
        let (mut morsels, stats) = self.plan_files(
            expanded.as_deref().or(projection),
            filters,
            runtime,
            morsel_size,
            drivers,
            owned,
        )?;
        if !tests.is_empty() {
            let output = match projection {
                Some(cols) => self.schema.project(cols).map_err(IoError::from)?,
                None => self.schema().clone(),
            };
            let filters = Arc::new(BatchFilters {
                output: Arc::new(output),
                tests,
            });
            morsels = morsels
                .into_iter()
                .map(|inner| {
                    IoMorsel::custom(FilteredMorsel {
                        inner,
                        filters: filters.clone(),
                    })
                })
                .collect();
        }
        Ok((morsels, stats))
    }
}

impl TableSource for ParquetTableSource {
    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        if self.object_store.is_some() {
            crate::parquet_reader::arm_parquet_prefetch(morsels);
        }
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<goose_vector::SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        if self.object_store.is_some()
            && crate::parquet_reader::plan_parquet_prefetch(morsels, skip, cancelled)
        {
            crate::parquet_reader::arm_parquet_prefetch(morsels);
        }
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        tail_morsel(split).map_or(0, |(m, _)| m.num_rows)
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let Some((m, planned)) = tail_morsel(split) else {
            return Ok(None);
        };
        let grain = grain.max(1);
        if m.num_rows / 2 < grain {
            return Ok(None);
        }
        let projection = m
            .projection
            .as_deref()
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..m.full_schema.len()).collect());
        if projection.is_empty() {
            return Ok(None);
        }
        let pages = match planned.and_then(|p| p.pages.as_ref()) {
            Some(pages) => pages.clone(),
            None => {
                let file = self
                    .loaded_file(&m.file_key)
                    .ok_or_else(|| IoError::internal("Missing planned Parquet footer"))?;
                if file.arrow_cache.is_some() {
                    return Ok(None);
                }
                let Some(pages) = file.index_cache.plan(
                    &file.into(),
                    m.row_group_idx,
                    &projection,
                    None,
                    None,
                    self.object_store_opts.coalesce,
                )?
                else {
                    return Ok(None);
                };
                pages
            }
        };
        let Some(first) = pages.columns.get(&projection[0]) else {
            return Ok(None);
        };
        let start = m.start_row_in_rg;
        let end = start + m.num_rows;
        let middle = start + m.num_rows / 2;
        let Some(at) = first
            .iter()
            .map(|p| p.rows.start)
            .filter(|&row| row >= start + grain && row <= end - grain)
            .filter(|row| {
                projection.iter().all(|col| {
                    pages.columns.get(col).is_some_and(|col| {
                        col.binary_search_by_key(row, |page| page.rows.start)
                            .is_ok()
                    })
                })
            })
            .min_by_key(|row| row.abs_diff(middle))
        else {
            return Ok(None);
        };
        let range = |start, end| {
            let mut inner = m.clone();
            inner.start_row_in_rg = start;
            inner.num_rows = end - start;
            indexed_morsel(inner, Some(pages.clone()))
        };
        Ok(Some((range(start, at), range(at, end))))
    }

    fn host_page_cache(&self) -> bool {
        self.object_store
            .as_ref()
            .is_none_or(|store| store.supports_local_replay())
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<goose_vector::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        use crate::stage_scan::IoStageScanPayload;
        use crate::stage_scan::ParquetStageFile;
        use crate::stage_scan::ParquetStageScan;
        use crate::stage_scan::WireField;
        use crate::stage_scan::WireScalar;
        use crate::stage_scan::WireSchema;
        use crate::stage_scan::encode_io_stage_scan;

        let phys_len = self.physical_schema.len();
        let num_files = if !self.lazy_files.is_empty() {
            self.lazy_files.len()
        } else {
            self.files.len()
        };
        let mut stage_files = Vec::with_capacity(num_files);
        let mut footer_blobs: Vec<bytes::Bytes> = Vec::new();
        let mut inline_footer_bytes = 0usize;
        let mut pre_pruned_files = self.pre_pruned_files;
        let tests = self.partition_tests(filters, &[]);
        for file_idx in 0..num_files {
            if self.partition_rejected(file_idx, &tests)?
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, filters)
            {
                pre_pruned_files += 1;
                continue;
            }
            let (key, loaded_opt, recorded) = if !self.lazy_files.is_empty() {
                let lf = &self.lazy_files[file_idx];
                (
                    lf.key.clone(),
                    lf.loaded.get(),
                    (lf.known_size, lf.known_rows),
                )
            } else {
                let cf = &self.files[file_idx];
                (cf.key.clone(), Some(cf), (None, None))
            };
            let (file_size, file_rows, footer_blob_idx) = match loaded_opt {
                Some(cf) => {
                    // Only a remote worker decodes an inline footer. Past the budget it
                    // reads the footer of a file it plans, by its recorded length.
                    let bidx = cf
                        .footer_bytes
                        .as_ref()
                        .filter(|b| {
                            crate::is_remote_uri(&key)
                                && inline_footer_bytes + b.len() <= MAX_STAGE_INLINE_FOOTER_BYTES
                        })
                        .map(|b| {
                            inline_footer_bytes += b.len();
                            footer_blobs.push(b.clone());
                            footer_blobs.len() - 1
                        });
                    (Some(cf.file_size), Some(cf.total_rows), bidx)
                }
                None => (recorded.0, recorded.1, None),
            };
            let hive_values = self
                .hive
                .per_file_values
                .get(file_idx)
                .map(|vals| vals.iter().map(WireScalar::from).collect())
                .unwrap_or_default();
            stage_files.push(ParquetStageFile {
                key,
                hive_values,
                file_size,
                file_rows,
                footer_blob_idx,
            });
        }
        let denom = (num_files.max(1)) as u64;
        let fallback_rows_per_file = if self.total_rows.costing_value() > 0 {
            (self.total_rows.costing_value() / denom).max(1)
        } else {
            0
        };
        let fallback_bytes_per_file = if self.total_bytes > 0 {
            (self.total_bytes / denom).max(1)
        } else {
            0
        };
        let scan = ParquetStageScan {
            hidden_virtual_cols: self.schema.len() - self.schema().len(),
            physical_schema: WireSchema::from(&self.physical_schema),
            hive_fields: self.hive.fields.iter().map(WireField::from).collect(),
            files: stage_files,
            pre_pruned_files,
            fallback_rows_per_file,
            fallback_bytes_per_file,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Parquet(scan),
            &footer_blobs,
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.visible_schema.as_ref().unwrap_or(&self.schema)
    }

    fn scan_schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.estimated_totals().map(|(_, bytes)| bytes)
    }

    fn estimated_split_count(
        &self,
        _projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<usize, IoError> {
        // Admission must not start prefetch or fetch a lazy footer. An unopened file
        // contributes one provisional split until execution discovers its row groups.
        let mut splits = 0usize;
        let tests = self.partition_tests(filters, &[]);
        for i in 0..self.files.len().max(self.lazy_files.len()) {
            if self.partition_rejected(i, &tests)?
                || self
                    .hive
                    .can_prune_file(i, &self.schema, self.physical_schema.len(), filters)
            {
                continue;
            }
            let Some(file) = self
                .files
                .get(i)
                .or_else(|| self.lazy_files.get(i)?.loaded.get())
            else {
                splits = splits.saturating_add(1);
                continue;
            };
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if filters.is_empty()
                    || !can_prune_with_stats(filters, &self.physical_schema, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    splits =
                        splits.saturating_add(row_group_rows(group)?.div_ceil(morsel_size.max(1)));
                }
            }
        }
        Ok(splits)
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let physical = &self.physical_schema;
        let columns = match projection {
            None => (0..physical.len()).collect(),
            // Direct scans receive the input projection. Hive scans can receive
            // only output columns, with physical filter inputs still implicit.
            Some(cols) if self.schema().len() > physical.len() => {
                requested_columns(physical, cols, filters, &[])
            }
            Some(cols) => cols.to_vec(),
        };
        let mut bytes = 0u64;
        let file_count = self.files.len().max(self.lazy_files.len());
        let tests = self.partition_tests(filters, &[]);
        for i in 0..file_count {
            if self.partition_rejected(i, &tests).ok()?
                || self
                    .hive
                    .can_prune_file(i, &self.schema, physical.len(), filters)
            {
                continue;
            }
            let file = self
                .files
                .get(i)
                .or_else(|| self.lazy_files.get(i)?.loaded.get())?;
            let roots: Vec<_> = columns
                .iter()
                .filter_map(|&col| file.col_map.get(col).copied().flatten())
                .collect();
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if filters.is_empty()
                    || !can_prune_with_stats(filters, physical, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    bytes = bytes.saturating_add(file.projected_bytes(group, &roots));
                }
            }
        }
        Some(bytes)
    }

    fn estimated_key_spread(&self, column: &str, filters: &[Expr]) -> Option<f64> {
        let physical = &self.physical_schema;
        let index = self.schema.index_of(column)?;
        let tests = self.partition_tests(filters, &[]);
        let mut spread = crate::stats::KeySpread::default();
        for i in 0..self.files.len().max(self.lazy_files.len()) {
            if self.partition_rejected(i, &tests).ok()?
                || self
                    .hive
                    .can_prune_file(i, &self.schema, physical.len(), filters)
            {
                continue;
            }
            let file = self
                .files
                .get(i)
                .or_else(|| self.lazy_files.get(i)?.loaded.get())?;
            if let Some(partition) = index.checked_sub(physical.len()) {
                let value = self.hive.per_file_values.get(i)?.get(partition)?;
                if !value.is_null() {
                    spread.add(file.total_rows, &ColumnStats::exact(value.clone()))?;
                }
                continue;
            }
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if filters.is_empty()
                    || !can_prune_with_stats(filters, physical, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    let rows = u64::try_from(group.num_rows()).ok()?;
                    spread.add(rows, file.rg_col_stats(rg_idx, index)?)?;
                }
            }
        }
        spread.finish()
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        self.estimated_totals().map(|(rows, _)| rows)
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        if let Some(m) = split.downcast_custom::<ParquetMorsel>() {
            return m.integer_bounds(output);
        }
        let planned = split.downcast_custom::<PlannedParquetMorsel>()?;
        if planned.alignment.is_some() || planned.arrow_cache.is_some() {
            return None;
        }
        planned.inner.integer_bounds(output)
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        // Batch filters only remove rows, so the stored bounds still enclose the output.
        let split = inner_morsel(split);
        if let Some(m) = split.downcast_custom::<ParquetMorsel>() {
            return m.sort_bounds(output, reserve);
        }
        let planned = split.downcast_custom::<PlannedParquetMorsel>()?;
        if planned.alignment.is_some() || planned.arrow_cache.is_some() {
            return None;
        }
        planned.inner.sort_bounds(output, reserve)
    }

    /// Retires the split's prefetch slot as consumed. An untouched ticket dropped later
    /// would otherwise stop speculative reads for every remaining split of the scan.
    fn release_morsel(&self, morsel: &IoMorsel) {
        let morsel = inner_morsel(morsel);
        let parquet = morsel.downcast_custom::<ParquetMorsel>().or_else(|| {
            morsel
                .downcast_custom::<PlannedParquetMorsel>()
                .map(|planned| &planned.inner)
        });
        if let Some(ticket) = parquet
            .and_then(|m| m.object_store.as_ref())
            .and_then(|ctx| ctx.prefetch_ticket.as_ref())
        {
            ticket.release();
        }
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        if self.lazy_files.is_empty() {
            return self.total_rows.upper_bound();
        }
        self.lazy_files.iter().try_fold(0u64, |rows, file| {
            let loaded = file.loaded.get().map(|cf| cf.total_rows);
            rows.checked_add(loaded.or(file.known_rows)?)
        })
    }

    fn statistics_version(&self) -> Option<String> {
        let mut fp = crate::stats::StatsFingerprint::new("parquet");
        fp.u64(self.files.len() as u64);
        for file in &self.files {
            fp.str(&file.key);
            fp.u64(file.file_size);
            fp.u64(file.total_rows);
            if let Some(footer) = &file.footer_bytes {
                fp.u64(1);
                fp.bytes(footer);
            } else {
                fp.u64(0);
                fp.u64(file.metadata.num_row_groups() as u64);
                for rg in file.metadata.row_groups() {
                    fp.u64(rg.num_rows() as u64);
                    fp.u64(rg.total_byte_size() as u64);
                    for col in rg.columns() {
                        fp.u64(col.compressed_size() as u64);
                        fp.u64(col.data_page_offset() as u64);
                    }
                }
            }
        }
        fp.u64(self.lazy_files.len() as u64);
        for lazy in &self.lazy_files {
            fp.str(&lazy.key);
            fp.opt_u64(lazy.known_size);
            fp.opt_u64(lazy.known_rows);
        }
        Some(fp.finish("parquet"))
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        let field = self.physical_schema.fields.get(index)?;
        if !field.data_type.is_variable_width() {
            return self
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value)?
                .checked_mul(field.data_type.nominal_byte_width() as u64);
        }
        if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
            return None;
        }
        let mut bytes = 0u64;
        for i in 0..self.files.len().max(self.lazy_files.len()) {
            let file = self
                .files
                .get(i)
                .or_else(|| self.lazy_files.get(i)?.loaded.get())?;
            bytes = bytes.checked_add(file.total_rows.checked_mul(16)?)?;
            if let Some(root) = *file.col_map.get(index)? {
                let leaves = file.root_leaf_ranges.get(root)?;
                if leaves.len() != 1 {
                    return None;
                }
                for group in file.metadata.row_groups() {
                    let payload = group
                        .column(leaves.start)
                        .unencoded_byte_array_data_bytes()?;
                    bytes = bytes.checked_add(u64::try_from(payload).ok()?)?;
                }
            }
        }
        Some(bytes)
    }

    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        let stats = self.column_stats(name)?;
        Some((
            stats.min_value?.as_integer()?,
            stats.max_value?.as_integer()?,
        ))
    }

    fn exact_column_endpoints(
        &self,
        name: &str,
        interrupt: &(dyn Fn() -> exn::Result<(), IoError> + Sync),
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> exn::Result<Option<ColumnEndpoints>, IoError> {
        use goose_parquet::endpoints::EndpointFold;

        /// Deferred footers loaded together, or row groups folded, between two interrupt
        /// checks. Loading also checks for every file and while decoding its footer.
        const INTERRUPT_EVERY: usize = 1024;

        let Some(col) = self.physical_schema.index_of(name) else {
            return Ok(None);
        };
        let data_type = &self.physical_schema.field(col).data_type;
        // Nested values are not ordered by their leaves, and a NULL leaf in every row
        // does not make its parent NULL.
        let Some(mut fold) = EndpointFold::new(data_type) else {
            return Ok(None);
        };
        // Footers are metadata: loading a deferred one decodes no data page.
        let mut batch = Vec::with_capacity(self.lazy_files.len().min(INTERRUPT_EVERY));
        for start in (0..self.lazy_files.len()).step_by(INTERRUPT_EVERY) {
            interrupt()?;
            let end = (start + INTERRUPT_EVERY).min(self.lazy_files.len());
            batch.clear();
            batch.extend(start..end);
            self.prefetch_lazy_files_with(&batch, interrupt)?;
        }
        for idx in 0..self.files.len().max(self.lazy_files.len()) {
            interrupt()?;
            let file = match self.files.get(idx) {
                Some(file) => file,
                None => self.ensure_lazy_file_with(idx, interrupt)?,
            };
            // Report the schema errors an ordinary scan reports, including for empty files.
            file.validate_selected(&self.physical_schema, &[col])?;
            let Some(root) = file.col_map[col] else {
                // Schema alignment materializes a missing column as NULL.
                continue;
            };
            let roots = file.metadata.file_metadata().schema_descr().root_schema();
            let primitive = roots.get_fields().get(root).is_some_and(|field| {
                field.is_primitive()
                    && field.get_basic_info().repetition() != parquet::basic::Repetition::REPEATED
            });
            let leaves = &file.root_leaf_ranges[root];
            if !primitive
                || leaves.len() != 1
                || file.file_schema.field(root).data_type != *data_type
            {
                return Ok(None);
            }
            let groups = file.metadata.row_groups();
            let Some(exactness) = &file.exactness else {
                return Ok(None);
            };
            if exactness.row_groups() != groups.len() {
                return Ok(None);
            }
            let leaf = leaves.start;
            let order = file.metadata.file_metadata().column_order(leaf);
            for (i, group) in groups.iter().enumerate() {
                if i % INTERRUPT_EVERY == INTERRUPT_EVERY - 1 {
                    interrupt()?;
                }
                let Ok(rows) = u64::try_from(group.num_rows()) else {
                    return Ok(None);
                };
                if rows == 0 {
                    continue;
                }
                let (Some(chunk), Some(flags)) =
                    (group.columns().get(leaf), exactness.get(i, leaf))
                else {
                    return Ok(None);
                };
                if !fold.add(chunk, rows, order, flags) {
                    return Ok(None);
                }
            }
        }
        interrupt()?;
        // Only the two winning values are copied, once admitted.
        if !reserve(fold.payload_bytes()) {
            return Ok(None);
        }
        Ok(fold.finish())
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.physical_schema.index_of(name)?;
        if !self.lazy_files.is_empty() {
            return None;
        }
        self.column_estimates[index]
            .bounds
            .get_or_init(|| {
                let mut stats = crate::stats::planning_stats(self.files.iter().flat_map(|file| {
                    let missing = file.col_map.get(index).is_some_and(Option::is_none);
                    let col_stats = (!missing).then(|| file.column_rg_stats(index)).flatten();
                    file.metadata
                        .row_groups()
                        .iter()
                        .enumerate()
                        .map(move |(rg_idx, group)| {
                            let rows = u64::try_from(group.num_rows()).ok()?;
                            let column = if missing {
                                ColumnStats {
                                    min: None,
                                    max: None,
                                    null_count: Some(rows),
                                    nan_count: None,
                                }
                            } else {
                                col_stats?.get(rg_idx)?.clone()?
                            };
                            Some((rows, column))
                        })
                }))?;
                stats.distinct_count = self.distinct_estimate(name);
                Some(stats)
            })
            .clone()
    }

    fn estimated_equality_rows(&self, name: &str, value: &ScalarValue) -> Option<f64> {
        let col = self.physical_schema.index_of(name)?;
        if !self.lazy_files.is_empty()
            || value.is_null()
            || value.data_type().is_float()
            || self.physical_schema.field(col).data_type != value.data_type()
        {
            return None;
        }
        let bands = self.column_estimates[col]
            .frequencies
            .get_or_init(|| self.frequency_bands(col))
            .as_ref()?;
        let mut selected = 0.0;
        for band in bands.iter() {
            if !value.sql_partial_cmp(&band.min)?.is_lt()
                && !value.sql_partial_cmp(&band.max)?.is_gt()
            {
                selected += band.rows as f64 / band.distinct?.max(1) as f64;
            }
        }
        Some(selected)
    }

    fn distinct_estimate(&self, name: &str) -> Option<Estimate<u64>> {
        Some(self.distinct_counts(name)?.including_null)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<Estimate<u64>> {
        Some(self.distinct_counts(name)?.non_null)
    }

    fn estimated_distinct_count(&self, name: &str) -> Option<u64> {
        self.distinct_estimate(name).map(Estimate::costing_value)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        goose_ir::split_conjunction(expr.clone())
            .iter()
            .all(|e| filter::column_predicate(&self.schema, e).is_some())
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        parquet_supports_exact_runtime_filter(&self.schema, rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        true
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_with_runtime_filters(projection, filters, &[], morsel_size)
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            usize::MAX,
        )
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let tests = self.partition_tests(filters, runtime_filters);
        if tests.is_empty() {
            return self.plan_filtered_files(
                projection,
                filters,
                runtime_filters,
                morsel_size,
                drivers,
                None,
            );
        }
        // Select files before the lazy planner issues footer reads. Passing a file
        // mask transfers accounting for omitted files to this caller.
        let count = self.files.len().max(self.lazy_files.len());
        let mut keep = Vec::with_capacity(count);
        for i in 0..count {
            keep.push(!self.partition_rejected(i, &tests)?);
        }
        let (morsels, mut stats) = self.plan_filtered_files(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
            Some(&keep),
        )?;
        let skipped = self.pre_pruned_files + keep.iter().filter(|&&v| !v).count();
        stats.total_files += skipped;
        stats.pruned_files += skipped;
        Ok((morsels, stats))
    }

    /// Lists the files that the hive partition values and the filters every worker holds keep,
    /// with the lengths recorded when the source was planned, before any footer is read.
    /// Every worker of a stage decodes the same descriptor, so each derives the same listing.
    fn plan_worker_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        shared_filters: usize,
        morsel_size: usize,
        drivers: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &runtime_filters[..shared_filters.min(runtime_filters.len())];
        if shared
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        {
            return Ok(None);
        }
        let mut zone_filters = filters.to_vec();
        zone_filters.extend(
            shared
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let lazy = !self.lazy_files.is_empty();
        let num_files = if lazy {
            self.lazy_files.len()
        } else {
            self.files.len()
        };
        let phys_len = self.physical_schema.len();
        let tests = self.partition_tests(filters, shared);
        let mut listed = Vec::with_capacity(num_files);
        let mut files = Vec::with_capacity(num_files);
        for file_idx in 0..num_files {
            if self.partition_rejected(file_idx, &tests)?
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, &zone_filters)
            {
                continue;
            }
            // Only recorded lengths: whether a worker has loaded a footer must not change
            // the listing.
            files.push(if lazy {
                let lf = &self.lazy_files[file_idx];
                (lf.key.as_str(), lf.known_size.unwrap_or(0))
            } else {
                let cf = &self.files[file_idx];
                (cf.key.as_str(), cf.file_size)
            });
            listed.push(file_idx);
        }
        if files.is_empty() {
            return Ok(None);
        }
        let Some(owners) = assign(&files).filter(|owners| owners.len() == files.len()) else {
            return Ok(None);
        };
        // Worker-local runtime filters must not affect the shared file listing.
        let local = self.partition_tests(&[], &runtime_filters[shared.len()..]);
        let mut local_skipped = 0;
        let mut owned = vec![false; num_files];
        for (&idx, &own) in listed.iter().zip(&owners) {
            if own && self.partition_rejected(idx, &local)? {
                local_skipped += 1;
            } else {
                owned[idx] = own;
            }
        }
        let (morsels, mut stats) = self.plan_filtered_files(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
            Some(&owned),
        )?;
        stats.total_files += local_skipped;
        stats.pruned_files += local_skipped;
        // The owner of the first listed file also reports the files pruned before listing.
        if owners[0] {
            let unlisted = self.pre_pruned_files + (num_files - files.len());
            stats.total_files += unlisted;
            stats.pruned_files += unlisted;
        }
        Ok(Some((morsels, stats)))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        open_scan_cursor(morsel, None, None, batch_size, max_window_bytes)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        stream_parquet_or_hive(morsel, batch_size, max_window_bytes, on_batch)
    }

    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        if self.object_store.is_some() {
            return Vec::new();
        }
        LocalUringDriver::acquire_for_files(
            self.files.iter().filter_map(|f| f.pread.as_ref()),
            num_drivers,
        )
        .into_iter()
        .map(|driver| Box::new(ParquetLocalPrefetcher { driver }) as Box<dyn LocalScanPrefetcher>)
        .collect()
    }
}

/// Submits a speculative `io_uring` read of the column chunks a local Parquet split needs.
/// Returns `None` for any other split, or when the split reads on demand.
pub(crate) fn prefetch_parquet_morsel(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    budget_bytes: usize,
) -> Option<Box<dyn Any + Send>> {
    let morsel = inner_morsel(morsel);
    let (inner, pages) = if let Some(planned) = morsel.downcast_custom::<PlannedParquetMorsel>() {
        (&planned.inner, planned.pages.as_deref())
    } else {
        (morsel.downcast_custom::<ParquetMorsel>()?, None)
    };
    let (pread, reqs) = morsel::plan_local_morsel_prefetch(inner, pages)?;
    driver.prefetch_ranges(pread, reqs, budget_bytes)
}

/// Opens a cursor over a Parquet split that starts from the chunks `handle` prefetched and
/// reads the rest through the driver's ring. Takes `handle` in every case.
pub(crate) fn open_parquet_morsel_cursor(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    handle: &mut Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
    let prefetched = driver.reap_handle(handle.take())?;
    open_scan_cursor(
        morsel,
        prefetched,
        Some(driver.ring_arc()),
        batch_size,
        max_window_bytes,
    )
}

/// Streams a Parquet split from the chunks `handle` prefetched, reading the rest through the
/// driver's ring.
pub(crate) fn read_parquet_morsel_streaming(
    driver: &LocalUringDriver,
    morsel: &IoMorsel,
    mut handle: Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if let Some(cursor) =
        open_parquet_morsel_cursor(driver, morsel, &mut handle, batch_size, max_window_bytes)?
    {
        cursor::drive_cursor_blocking(cursor, on_batch)?;
    }
    Ok(())
}

/// A scan driver's `io_uring` reads of local Parquet files.
struct ParquetLocalPrefetcher {
    driver: LocalUringDriver,
}

impl LocalScanPrefetcher for ParquetLocalPrefetcher {
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>> {
        prefetch_parquet_morsel(&self.driver, morsel, budget_bytes)
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        open_parquet_morsel_cursor(&self.driver, morsel, handle, batch_size, max_window_bytes)
    }

    fn read_morsel_streaming(
        &mut self,
        _source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        read_parquet_morsel_streaming(
            &self.driver,
            morsel,
            handle,
            batch_size,
            max_window_bytes,
            on_batch,
        )
    }

    fn discard(&mut self, handle: Box<dyn Any + Send>) {
        self.driver.discard_handle(handle);
    }
}

/// A planned scan shares one prefetch hub across its row-group tickets.
fn prefetch_ticket(morsel: &IoMorsel) -> Option<&Arc<crate::prefetch::PrefetchMorselTicket>> {
    let m = inner_morsel(morsel);
    let parquet = m.downcast_custom::<ParquetMorsel>().or_else(|| {
        m.downcast_custom::<PlannedParquetMorsel>()
            .map(|planned| &planned.inner)
    })?;
    parquet.object_store.as_ref()?.prefetch_ticket.as_ref()
}

pub(crate) fn arm_parquet_prefetch(morsels: &[IoMorsel]) {
    if let Some(ticket) = morsels.iter().find_map(prefetch_ticket) {
        ticket.arm();
    }
}

/// Orders each hub's read-ahead by the first appearance of its row groups in `morsels`, and
/// lets it pass over a row group while the check of its first split holds. Splits of one
/// row group share its statistics, so one check covers them all. Returns false, with no
/// further hub planned, once `cancelled` holds; it is polled every 256 morsels and hubs.
pub(crate) fn plan_parquet_prefetch(
    morsels: &[IoMorsel],
    skip: &[Option<goose_vector::SplitSkipCheck>],
    cancelled: &dyn Fn() -> bool,
) -> bool {
    struct HubPlan<'a> {
        ticket: &'a crate::prefetch::PrefetchMorselTicket,
        order: Vec<usize>,
        checks: HashMap<usize, goose_vector::SplitSkipCheck>,
        seen: HashSet<usize>,
    }
    // Sized by the morsels given, never by a hub's full slot count.
    let mut hubs: HashMap<usize, HubPlan<'_>> = HashMap::new();
    for (index, morsel) in morsels.iter().enumerate() {
        if index % 256 == 255 && cancelled() {
            return false;
        }
        let Some(ticket) = prefetch_ticket(morsel) else {
            continue;
        };
        let hub = hubs.entry(ticket.hub_id()).or_insert_with(|| HubPlan {
            ticket,
            order: Vec::new(),
            checks: HashMap::new(),
            seen: HashSet::new(),
        });
        let slot = ticket.slot_id();
        if hub.seen.insert(slot) {
            hub.order.push(slot);
            if let Some(check) = skip.get(index).cloned().flatten() {
                hub.checks.insert(slot, check);
            }
        }
    }
    for (step, hub) in hubs.into_values().enumerate() {
        if step % 256 == 255 && cancelled() {
            return false;
        }
        hub.ticket.plan_speculation(hub.order, hub.checks);
    }
    true
}

pub(crate) fn stream_parquet_or_hive(
    morsel: &IoMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if let Some(cursor) = open_scan_cursor(morsel, None, None, batch_size, max_window_bytes)? {
        cursor::drive_cursor_blocking(cursor, on_batch)?;
    }
    Ok(())
}

fn align_parquet_batch(
    batch: RowVector,
    hm: &ParquetAlignment,
    out_schema: &Arc<Schema>,
) -> exn::Result<Option<RowVector>, IoError> {
    let mut compact = batch.compact();
    for (&physical, &pos) in &hm.phys_col_to_inner_pos {
        let target = &hm.full_schema.field(physical).data_type;
        if compact.schema.field(pos).data_type != *target {
            compact.columns[pos] = goose_function::cast_vector(&compact.columns[pos], target)
                .map_err(IoError::from_vector)?;
        }
    }
    let mut selected = None;
    for (physical, predicates) in &hm.promoted_filters {
        let pos = hm.phys_col_to_inner_pos[physical];
        let sel = crate::parquet_decoder::eval_early_predicates(
            predicates,
            &compact.columns[pos],
            selected.as_ref(),
        )?;
        if sel.active_count() == 0 {
            return Ok(None);
        }
        selected = Some(sel);
    }
    if let Some(sel) = selected {
        compact = compact.with_selection(sel).compact();
    }

    let n = compact.num_rows;
    let mut cols: Vec<Vector> = Vec::with_capacity(hm.full_projection.len());
    for (out_idx, &col_idx) in hm.full_projection.iter().enumerate() {
        if col_idx < hm.physical_col_count {
            let vector = match hm.phys_col_to_inner_pos.get(&col_idx) {
                Some(&pos) => compact.columns[pos].clone(),
                None => Vector::new_null(out_schema.field(out_idx).data_type.clone(), n),
            };
            cols.push(vector);
        } else {
            let h_idx = col_idx - hm.physical_col_count;
            let dt = &out_schema.fields[out_idx].data_type;
            let sv = hm
                .hive_values
                .get(h_idx)
                .cloned()
                .unwrap_or_else(|| ScalarValue::Null(dt.clone()));
            cols.push(Vector::Constant(ConstantVector::new(sv, n)));
        }
    }
    Ok(Some(
        RowVector::new_with_rows(Arc::clone(out_schema), cols, n).map_err(IoError::from_vector)?,
    ))
}

pub(super) fn requested_columns(
    schema: &Schema,
    projection: &[usize],
    filters: &[Expr],
    runtime_filters: &[RuntimeFilter],
) -> Vec<usize> {
    let mut names = HashSet::new();
    for expr in filters {
        expr.referenced_columns(&mut names);
    }
    let mut indices = projection.to_vec();
    indices.extend(names.iter().filter_map(|name| schema.index_of(name)));
    indices.extend(
        runtime_filters
            .iter()
            .filter_map(|rf| schema.index_of(&rf.column_name)),
    );
    indices.sort_unstable();
    indices.dedup();
    indices
}
