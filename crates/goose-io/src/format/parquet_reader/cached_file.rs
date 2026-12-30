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

//! Cached and lazy per-file Parquet footer metadata, page-predicate pruning, and URI expansion.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_parquet::filter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;

use crate::IoError;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::contains_glob;
use crate::glob_hive::expand_with_listed_sizes;
#[cfg(feature = "test-utils")]
use crate::object_store::ObjectStore;
use crate::parquet_reader::alignment::merged_type;
use crate::parquet_reader::metadata;
use crate::parquet_reader::metadata::row_group_rows;
use crate::parquet_reader::page_index::PageIndexCache;
#[cfg(feature = "test-utils")]
use crate::parquet_reader::page_index::PageIndexProbeState;
#[cfg(feature = "test-utils")]
use crate::parquet_reader::page_index::PagePlanRequest;
#[cfg(feature = "test-utils")]
use crate::parquet_reader::page_index::PageScanPlan;
use crate::pread::PreadFile;

#[derive(Clone)]
pub struct CachedParquetFile {
    pub path: PathBuf,
    pub key: String,
    pub pread: Option<PreadFile>,
    pub metadata: Arc<ParquetMetaData>,
    pub footer_bytes: Option<bytes::Bytes>,
    pub(crate) tail_bytes: Option<bytes::Bytes>,
    pub(crate) index_cache: Arc<PageIndexCache>,
    pub(crate) arrow_cache: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub(crate) stats_types: Arc<[DataType]>,
    pub(crate) col_rg_stats: Arc<[OnceLock<Vec<Option<ColumnStats>>>]>,
    pub(crate) file_schema: Schema,
    /// Leaf-aligned schema for `PageIndex` decoding when the file contains nested columns
    /// (top-level ordinals differ from physical leaf indices).
    pub(crate) leaf_schema: Option<Schema>,
    pub(crate) col_map: Vec<Option<usize>>,
    pub(crate) root_leaf_ranges: Vec<Range<usize>>,
    pub(crate) unsupported: Vec<Option<IoError>>,
    /// Statistics exactness flags read from the footer bytes `metadata` was decoded from.
    pub(crate) exactness: Option<Arc<goose_parquet::endpoints::FooterExactness>>,
    pub total_rows: u64,
    pub file_size: u64,
    pub(crate) file_version: Option<u64>,
}

pub(crate) fn initial_revision(
    files: &[CachedParquetFile],
) -> Option<crate::object_store::FileStamps> {
    let mut stamps = Vec::with_capacity(files.len());
    for file in files {
        let version = file.file_version?;
        stamps.push((file.key.clone(), file.file_size, version));
    }
    Some(stamps.into())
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

    pub(crate) fn resident_object(&self) -> Option<&bytes::Bytes> {
        self.tail_bytes
            .as_ref()
            .filter(|tail| tail.len() as u64 == self.file_size)
    }

    pub(crate) fn is_identity(&self, schema: &Schema) -> bool {
        self.col_map.len() == self.file_schema.len()
            && self
                .col_map
                .iter()
                .enumerate()
                .all(|(i, col)| *col == Some(i))
            && self.file_schema == *schema
    }

    pub(crate) fn validate_selected(
        &self,
        schema: &Schema,
        requested: &[usize],
    ) -> exn::Result<(), IoError> {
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

    pub(crate) fn is_flat_scalar_root(&self, root_col: usize) -> bool {
        let roots = self
            .metadata
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields();
        roots.get(root_col).is_some_and(|r| {
            !r.is_group() && r.get_basic_info().repetition() != parquet::basic::Repetition::REPEATED
        }) && self
            .root_leaf_ranges
            .get(root_col)
            .is_some_and(|r| r.len() == 1)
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
        if !projection.iter().all(|&c| self.is_flat_scalar_root(c))
            || !predicates.iter().all(|&(c, _)| self.is_flat_scalar_root(c))
        {
            return Ok(None);
        }
        let leaf_projection: Vec<usize> = projection
            .iter()
            .map(|&c| self.root_leaf_ranges[c].start)
            .collect();
        let leaf_predicates: Vec<_> = predicates
            .iter()
            .map(|(col, preds)| (self.root_leaf_ranges[*col].start, preds.clone()))
            .collect();
        self.index_cache.plan_probed(
            &self.into(),
            &PagePlanRequest {
                rg_idx,
                projection: &leaf_projection,
                predicates: Some(&leaf_predicates),
                store,
                coalesce,
            },
            probe,
        )
    }

    /// Drops the predicates that row group `rg_idx`'s statistics prove for every row, so
    /// its page index is read only for a column that can still reject a page.
    pub(crate) fn page_predicates_for_group<'a>(
        &self,
        rg_idx: usize,
        schema: &Schema,
        predicates: &'a [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    ) -> Cow<'a, [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)]> {
        let rg = self.metadata.row_group(rg_idx);
        let file_meta = self.metadata.file_metadata();
        let leaf_of = |root: usize| self.root_leaf_ranges[root].start;
        let tautology = |col: usize, pred: &crate::parquet_decoder::EarlyPredicate| {
            let dt = &schema.field(col).data_type;
            let leaf = leaf_of(col);
            let column = rg.column(leaf);
            let non_null = column.column_descr().max_def_level() == 0
                || column.statistics().and_then(|s| s.null_count_opt()) == Some(0);
            let stats = metadata::extract_rg_col_stats_with_order(
                rg,
                leaf,
                dt,
                Some(file_meta.column_order(leaf)),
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

    pub(crate) fn projected_bytes(&self, rg: &RowGroupMetaData, file_projection: &[usize]) -> u64 {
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
pub(crate) const MAX_STAGE_INLINE_FOOTER_BYTES: usize = 8 << 20;

pub struct LazyParquetFile {
    pub path: PathBuf,
    pub key: String,
    /// Object length recorded at planning time, so a deferred footer read needs no size probe.
    pub known_size: Option<u64>,
    /// Footer row count recorded at planning time; bounds rows before the footer loads.
    pub known_rows: Option<u64>,
    pub loaded: OnceLock<CachedParquetFile>,
}

/// Mutually exclusive backing file list for a [`crate::ParquetTableSource`].
pub(crate) enum ParquetFiles {
    Eager(Vec<CachedParquetFile>),
    Lazy(Vec<LazyParquetFile>),
}

impl ParquetFiles {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Eager(files) => files.len(),
            Self::Lazy(files) => files.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn is_lazy(&self) -> bool {
        matches!(self, Self::Lazy(_))
    }

    pub(crate) fn eager_slice(&self) -> &[CachedParquetFile] {
        match self {
            Self::Eager(files) => files,
            Self::Lazy(_) => &[],
        }
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn eager_mut(&mut self) -> &mut Vec<CachedParquetFile> {
        match self {
            Self::Eager(files) => files,
            Self::Lazy(_) => panic!("expected eager Parquet files"),
        }
    }

    pub(crate) fn lazy_slice(&self) -> &[LazyParquetFile] {
        match self {
            Self::Eager(_) => &[],
            Self::Lazy(files) => files,
        }
    }

    pub(crate) fn loaded_at(&self, idx: usize) -> Option<&CachedParquetFile> {
        match self {
            Self::Eager(files) => files.get(idx),
            Self::Lazy(files) => files.get(idx)?.loaded.get(),
        }
    }

    pub(crate) fn clone_files(&self) -> Self {
        match self {
            Self::Eager(files) => Self::Eager(files.clone()),
            Self::Lazy(files) => Self::Lazy(
                files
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
                    .collect(),
            ),
        }
    }
}

pub(crate) fn is_parquet_ext(location: &str) -> bool {
    crate::glob_hive::is_parquet_extension(location)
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
