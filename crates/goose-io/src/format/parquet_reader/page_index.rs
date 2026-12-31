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
use crate::parquet_reader::CachedParquetFile;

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
    #[cfg(feature = "test-utils")]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn collect_missing_ranges(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        predicates: &[(usize, Vec<EarlyPredicate>)],
        projection: &[usize],
        probe: &PageIndexProbeState,
        out: &mut Vec<ByteRange>,
    ) {
        let index = goose_parquet::pruning::IndexFile {
            metadata: file.metadata,
            file_schema: file.leaf_schema.unwrap_or(file.file_schema),
            file_size: file.file_size,
        };
        self.0
            .collect_missing_ranges(&index, rg_idx, predicates, projection, probe, out);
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

pub(crate) fn read_metadata_ranges(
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

/// Maximum gap bridged between adjacent metadata index blocks (e.g., skipping
/// unprojected columns' ~200 B `ColumnIndex`/`OffsetIndex` entries in the Parquet
/// page-index section) without pulling in multi-megabyte data pages.
const MAX_METADATA_GAP_BYTES: usize = 16 * 1024;

impl IndexFile<'_> {
    /// Prefetches the longest prefix of `groups` whose coalesced metadata spans fit
    /// within `budget`, returning the exclusive end row-group index covered by this wave.
    /// Gaps up to `MAX_METADATA_GAP_BYTES` (bounded by `options.max_gap_bytes`) are
    /// coalesced so contiguous page-index sections collapse into a handful of range GETs
    /// instead of thousands of tiny per-column requests.
    pub(crate) fn prefetch_wave(
        &mut self,
        host: &goose_ir::GlobalContext,
        store: &Arc<dyn ObjectStore>,
        row_groups: std::ops::Range<usize>,
        groups: &[(usize, Vec<ByteRange>)],
        mut options: CoalesceOptions,
        budget: usize,
    ) -> exn::Result<usize, IoError> {
        let (wave_start, scan_end) = (row_groups.start, row_groups.end);
        self.regions.clear();
        if groups.is_empty() {
            return Ok(scan_end);
        }
        options.max_gap_bytes = options.max_gap_bytes.min(MAX_METADATA_GAP_BYTES);
        let tail_start = self
            .file_size
            .saturating_sub(self.tail_bytes.map_or(0, |t| t.len() as u64));

        let plan_prefix = |count: usize| -> exn::Result<(Vec<ByteRange>, usize), IoError> {
            let missing: Vec<ByteRange> = groups[..count]
                .iter()
                .flat_map(|(_, ranges)| ranges.iter().copied())
                .filter(|r| r.start < tail_start)
                .collect();
            if missing.is_empty() {
                return Ok((Vec::new(), 0));
            }
            let (spans, _, _) = plan_coalesced_spans(&missing, options)?;
            let mut reqs = Vec::with_capacity(spans.len());
            let mut total = 0usize;
            for span in spans {
                if span.end > self.file_size {
                    continue;
                }
                let Ok(len) = usize::try_from(span.end - span.start) else {
                    continue;
                };
                total = total.saturating_add(len);
                reqs.push(ByteRange::new(span.start, len));
            }
            Ok((reqs, total))
        };

        let (full_reqs, full_bytes) = plan_prefix(groups.len())?;
        let (requests, wave_end) = if full_bytes <= budget {
            (full_reqs, scan_end)
        } else {
            // Binary-search the largest non-empty prefix of `groups` that fits in `budget`
            // so no row group in `[wave_start..wave_end)` is truncated into serial fallback GETs.
            let mut lo = 0usize;
            let mut hi = groups.len();
            while lo + 1 < hi {
                let mid = lo + (hi - lo) / 2;
                let (_, mid_bytes) = plan_prefix(mid)?;
                if mid_bytes <= budget {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            if lo == 0 {
                // Even the first group exceeds `budget`: fetch as many of its spans as fit
                // and advance past that group so planning always makes forward progress.
                let (first_reqs, _) = plan_prefix(1)?;
                let mut rem = budget;
                let capped = first_reqs
                    .into_iter()
                    .take_while(|r| {
                        if let Some(next) = rem.checked_sub(r.len) {
                            rem = next;
                            true
                        } else {
                            false
                        }
                    })
                    .collect();
                let next_rg = groups
                    .get(1)
                    .map_or(scan_end, |(rg, _)| (*rg).min(scan_end))
                    .max(wave_start.saturating_add(1))
                    .min(scan_end);
                (capped, next_rg)
            } else {
                let (reqs, _) = plan_prefix(lo)?;
                let next_rg = groups[lo].0.max(wave_start.saturating_add(1)).min(scan_end);
                (reqs, next_rg)
            }
        };

        if requests.is_empty() {
            return Ok(wave_end);
        }
        let width = goose_vector::io_scheduler::HostIoScheduler::current_for_host(host)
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
        Ok(wave_end)
    }
}

pub use goose_parquet::pruning::bloom::BloomProbeState;

/// Whether the on-disk Bloom filters prove that no row of `group` satisfies the
/// conjunction of `predicates`. Called only for groups that survive zone maps,
/// so a filter is fetched for a column only when one of its equality or IN
/// predicates can be tested. Any failure to obtain a filter keeps the group.
#[cfg(feature = "test-utils")]
pub fn bloom_excludes(
    file: &crate::parquet_reader::CachedParquetFile,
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
