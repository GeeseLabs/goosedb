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

use std::sync::Arc;

use bytes::Bytes;
use goose_ir::Schema;
use goose_parquet::pruning::page_index;
pub use page_index::PageIndexProbeState;
pub use page_index::PageScanPlan;
pub(crate) use page_index::dictionary_bytes;
use parquet::file::reader::ChunkReader;

use super::CachedParquetFile;
use crate::CacheHint;
use crate::IoError;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectStore;
use crate::object_store::plan_coalesced_spans;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::run_io;
use crate::object_store::validate_range_batch;
use crate::parquet_decoder::EarlyPredicate;

#[derive(Debug, Default)]
pub struct PageIndexCache(page_index::PageIndexCache);

pub struct IndexFile<'a> {
    pub key: &'a str,
    pub file_size: u64,
    pub metadata: &'a parquet::file::metadata::ParquetMetaData,
    pub file_schema: &'a Schema,
    pub leaf_schema: Option<&'a Schema>,
    pub pread: Option<&'a crate::pread::PreadFile>,
    pub tail_bytes: Option<&'a Bytes>,
    pub(crate) regions: std::collections::BTreeMap<u64, Bytes>,
}

impl<'a> From<&'a CachedParquetFile> for IndexFile<'a> {
    fn from(file: &'a CachedParquetFile) -> Self {
        Self {
            key: &file.key,
            file_size: file.file_size,
            metadata: &file.metadata,
            file_schema: &file.file_schema,
            leaf_schema: file.leaf_schema.as_ref(),
            pread: file.pread.as_ref(),
            tail_bytes: file.tail_bytes.as_ref(),
            regions: Default::default(),
        }
    }
}

pub(crate) struct PagePlanRequest<'a> {
    pub(crate) rg_idx: usize,
    pub(crate) projection: &'a [usize],
    pub(crate) predicates: Option<&'a [(usize, Vec<EarlyPredicate>)]>,
    pub(crate) store: Option<&'a Arc<dyn ObjectStore>>,
    pub(crate) coalesce: CoalesceOptions,
}

impl PageIndexCache {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn plan(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        projection: &[usize],
        predicates: Option<&[(usize, Vec<EarlyPredicate>)]>,
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: CoalesceOptions,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        self.plan_probed(
            file,
            &PagePlanRequest {
                rg_idx,
                projection,
                predicates,
                store,
                coalesce,
            },
            None,
        )
    }

    /// Plans candidate pages for one row group. The column indexes of the predicate
    /// columns are read first; offset indexes are read only when a column index
    /// rejects at least one page. `probe` skips predicate columns whose page index
    /// has stopped pruning and records the outcome for the rest.
    pub(crate) fn plan_probed(
        &self,
        file: &IndexFile<'_>,
        req: &PagePlanRequest<'_>,
        probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        let index = goose_parquet::pruning::IndexFile {
            metadata: file.metadata,
            file_schema: file.leaf_schema.unwrap_or(file.file_schema),
            file_size: file.file_size,
        };
        self.0.plan_probed(
            &index,
            req.rg_idx,
            req.projection,
            req.predicates,
            |ranges| read_metadata_ranges(file, req.store, ranges, req.coalesce),
            probe,
        )
    }
}

pub(super) fn read_metadata_ranges(
    file: &IndexFile<'_>,
    store: Option<&Arc<dyn ObjectStore>>,
    ranges: &[ByteRange],
    coalesce: CoalesceOptions,
) -> exn::Result<Vec<Bytes>, IoError> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let mut output = vec![Bytes::new(); ranges.len()];
    let mut missing = Vec::new();
    for (index, &range) in ranges.iter().enumerate() {
        let tail_bytes = file.tail_bytes.and_then(|tail| {
            let tail_start = file.file_size - tail.len() as u64;
            let start = usize::try_from(range.start.checked_sub(tail_start)?).ok()?;
            let end = start.checked_add(range.len)?;
            (end <= tail.len()).then(|| tail.slice(start..end))
        });
        let prefetched = tail_bytes.or_else(|| {
            let (&base, bytes) = file.regions.range(..=range.start).next_back()?;
            let start = usize::try_from(range.start - base).ok()?;
            let end = start.checked_add(range.len)?;
            (end <= bytes.len()).then(|| bytes.slice(start..end))
        });
        if let Some(bytes) = prefetched {
            output[index] = bytes;
        } else {
            missing.push((index, range));
        }
    }
    if missing.is_empty() {
        return Ok(output);
    }
    let indexed_ranges = missing.iter().map(|(_, range)| *range).collect::<Vec<_>>();
    let buffers = if let Some(store) = store {
        let store = Arc::clone(store);
        let key = file.key.to_owned();
        let ranges_for_io = indexed_ranges.clone();
        run_io(
            async move { read_ranges_hot(store.as_ref(), &key, &ranges_for_io, coalesce).await },
        )?
    } else {
        let pread = file
            .pread
            .as_ref()
            .ok_or_else(|| IoError::internal("Missing Parquet file reader"))?;
        indexed_ranges
            .iter()
            .map(|range| {
                pread
                    .get_bytes(range.start, range.len)
                    .map_err(|err| crate::object_store::parquet_error_to_io(err).into())
            })
            .collect::<exn::Result<Vec<_>, IoError>>()?
    };
    validate_range_batch(&indexed_ranges, &buffers)?;
    for ((index, _), bytes) in missing.into_iter().zip(buffers) {
        output[index] = bytes;
    }
    Ok(output)
}

async fn read_ranges_hot(
    store: &dyn ObjectStore,
    key: &str,
    ranges: &[ByteRange],
    options: CoalesceOptions,
) -> exn::Result<Vec<Bytes>, IoError> {
    let (spans, _, _) = plan_coalesced_spans(ranges, options)?;
    let requests = spans
        .iter()
        .map(|span| {
            store.get_with_hint(
                key,
                span.start,
                (span.end - span.start) as usize,
                CacheHint::HotMetadata,
            )
        })
        .collect();
    let buffers = JoinAllResults::new(requests).await?;
    let mut output = vec![Bytes::new(); ranges.len()];
    for (span, bytes) in spans.iter().zip(buffers) {
        crate::object_store::validate_range_len(
            ByteRange::new(span.start, (span.end - span.start) as usize),
            bytes.len(),
        )?;
        reassemble_span_into_outputs(span, &[(span.start, bytes)], &mut output)?;
    }
    Ok(output)
}

impl IndexFile<'_> {
    /// Fetch one bounded wave of surviving groups. Gaps can contain data
    /// pages or disabled indexes, so only merge touching metadata ranges.
    pub(super) fn prefetch_regions(
        &mut self,
        store: &Arc<dyn ObjectStore>,
        ranges: &[ByteRange],
        mut options: CoalesceOptions,
        mut budget: usize,
    ) -> exn::Result<(), IoError> {
        self.regions.clear();
        options.max_gap_bytes = 0;
        let tail_start = self
            .file_size
            .saturating_sub(self.tail_bytes.map_or(0, |t| t.len() as u64));
        let missing = ranges
            .iter()
            .copied()
            .filter(|r| r.start < tail_start)
            .collect::<Vec<_>>();
        let (spans, _, _) = plan_coalesced_spans(&missing, options)?;
        let requests = spans
            .into_iter()
            .filter_map(|span| {
                if span.end > self.file_size {
                    return None;
                }
                let len = usize::try_from(span.end - span.start).ok()?;
                budget = budget.checked_sub(len)?;
                Some(ByteRange::new(span.start, len))
            })
            .collect::<Vec<_>>();
        let width = goose_vector::io_scheduler::HostIoScheduler::current()
            .object_capacity()
            .clamp(1, 128);
        for wave in requests.chunks(width) {
            let store = store.clone();
            let key = self.key.to_owned();
            let ranges = wave.to_vec();
            let fetched =
                run_io(
                    async move { read_ranges_hot(store.as_ref(), &key, &ranges, options).await },
                );
            match fetched {
                Ok(buffers) => self
                    .regions
                    .extend(wave.iter().map(|r| r.start).zip(buffers)),
                Err(e) if e.code == goose_ir::ErrorCode::Cancelled => return Err(e),
                // Fall back to the normal per-index error handling. Bloom
                // filters in particular are optional even on read errors.
                Err(_) => break,
            }
        }
        Ok(())
    }
}

pub use goose_parquet::pruning::bloom::BloomProbeState;

/// Whether the on-disk Bloom filters prove that no row of `group` satisfies the
/// conjunction of `predicates`. Called only for groups that survive zone maps,
/// so a filter is fetched for a column only when one of its equality or IN
/// predicates can be tested. Any failure to obtain a filter keeps the group.
#[cfg(feature = "test-utils")]
pub fn bloom_excludes(
    file: &super::CachedParquetFile,
    group: usize,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    store: Option<&Arc<dyn ObjectStore>>,
    coalesce: CoalesceOptions,
    state: &BloomProbeState,
) -> exn::Result<bool, IoError> {
    bloom_excludes_leaves(
        &file.into(),
        &file.root_leaf_ranges,
        group,
        predicates,
        store,
        coalesce,
        state,
    )
}

pub(crate) fn bloom_excludes_leaves(
    file: &IndexFile<'_>,
    leaves: &[std::ops::Range<usize>],
    group: usize,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    store: Option<&Arc<dyn ObjectStore>>,
    coalesce: CoalesceOptions,
    state: &BloomProbeState,
) -> exn::Result<bool, IoError> {
    let index = goose_parquet::pruning::IndexFile {
        metadata: file.metadata,
        file_schema: file.file_schema,
        file_size: file.file_size,
    };
    goose_parquet::pruning::bloom::excludes(
        &index,
        leaves,
        group,
        predicates,
        |ranges| read_metadata_ranges(file, store, ranges, coalesce),
        state,
    )
}
