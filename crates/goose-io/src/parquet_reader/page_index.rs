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
use crate::error::IoError;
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
    pub pread: Option<&'a crate::pread::PreadFile>,
    pub tail_bytes: Option<&'a Bytes>,
}

impl<'a> From<&'a CachedParquetFile> for IndexFile<'a> {
    fn from(file: &'a CachedParquetFile) -> Self {
        Self {
            key: &file.key,
            file_size: file.file_size,
            metadata: &file.metadata,
            file_schema: &file.file_schema,
            pread: file.pread.as_ref(),
            tail_bytes: file.tail_bytes.as_ref(),
        }
    }
}

impl PageIndexCache {
    #[cfg(feature = "test-utils")]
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
        self.plan_probed(file, rg_idx, projection, predicates, store, coalesce, None)
    }

    /// Plans candidate pages for one row group. The column indexes of the predicate
    /// columns are read first; offset indexes are read only when a column index
    /// rejects at least one page. `probe` skips predicate columns whose page index
    /// has stopped pruning and records the outcome for the rest.
    #[expect(
        clippy::too_many_arguments,
        reason = "Page planning threads file metadata, I/O options, and the scan's probe state"
    )]
    pub(crate) fn plan_probed(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        projection: &[usize],
        predicates: Option<&[(usize, Vec<EarlyPredicate>)]>,
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: CoalesceOptions,
        probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        let index = goose_parquet::pruning::IndexFile {
            metadata: file.metadata,
            file_schema: file.file_schema,
            file_size: file.file_size,
        };
        self.0.plan_probed(
            &index,
            rg_idx,
            projection,
            predicates,
            |ranges| read_metadata_ranges(file, store, ranges, coalesce),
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
        if let Some(bytes) = tail_bytes {
            output[index] = bytes;
        } else {
            missing.push((index, range));
        }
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
