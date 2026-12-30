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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::IoError;
use goose_vector::runtime_filter::IntFilterWidth;
use goose_vector::runtime_filter::RuntimeFilterKind;
use parking_lot::Mutex;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::decode_column_index;
use parquet::file::page_index::index_reader::decode_offset_index;

use crate::ByteRange;
use crate::ColumnChunkSlice;
use crate::decoder::EarlyPredicate;
pub use crate::pruning::ADAPTIVE_BAILOUT_PROBES;
use crate::pruning::IndexFile;
use crate::pruning::ProbeBailout;

#[derive(Debug, Default)]
pub struct PageIndexCache {
    groups: Mutex<HashMap<usize, Arc<Mutex<CachedIndexes>>>>,
}

#[derive(Debug, Default)]
struct CachedIndexes {
    bounds: HashMap<usize, Option<ColumnIndexMetaData>>,
    data_pages: HashMap<usize, Option<Arc<[IndexedPage]>>>,
}

#[derive(Debug)]
pub struct IndexedPage {
    pub rows: Range<usize>,
    pub bytes: ByteRange,
}

#[derive(Debug)]
pub struct PageScanPlan {
    pub rows: Vec<Range<usize>>,
    pub columns: HashMap<usize, Arc<[IndexedPage]>>,
}

impl PageScanPlan {
    /// Retain complete page runs as candidates. Exact filtering still runs on the candidate rows.
    pub fn candidates(&self, morsel: Range<usize>) -> Option<Vec<u32>> {
        if morsel.len() > u32::MAX as usize {
            return None;
        }
        let start = morsel.start;
        let clipped = intersect(&self.rows, std::slice::from_ref(&morsel));
        if clipped.as_slice() == [morsel] {
            return None;
        }
        Some(
            clipped
                .into_iter()
                .flatten()
                .map(|row| (row - start) as u32)
                .collect(),
        )
    }

    pub fn intersects(&self, morsel: Range<usize>) -> bool {
        let first = self.rows.partition_point(|rows| rows.end <= morsel.start);
        self.rows
            .get(first)
            .is_some_and(|rows| rows.start < morsel.end)
    }

    /// Plans the surviving page byte ranges (plus dictionary page, if any) across all
    /// surviving row runs in this row group for `col`. Returns `None` when `col` has no
    /// offset index, has no surviving pages, or every page in the column survives.
    pub fn plan_sparse_row_group(
        &self,
        col: usize,
        meta: &ColumnChunkMetaData,
        file_len: u64,
    ) -> Option<(Vec<ByteRange>, Vec<Range<usize>>)> {
        let pages = self.columns.get(&col)?;
        let mut ranges = Vec::new();
        let mut rows = Vec::new();
        if meta.dictionary_page_offset().is_some() {
            ranges.push(dictionary_bytes(meta, file_len)?);
        }
        for page in pages.iter() {
            if self.intersects(page.rows.clone()) {
                ranges.push(page.bytes);
                rows.push(page.rows.clone());
            }
        }
        if rows.is_empty() || rows.len() == pages.len() {
            return None;
        }
        Some((ranges, rows))
    }
    pub fn plan_sparse_column(
        &self,
        col: usize,
        meta: &ColumnChunkMetaData,
        morsel: Range<usize>,
        active: Option<&[u32]>,
        file_len: u64,
    ) -> Option<(Vec<ByteRange>, Vec<Range<usize>>)> {
        if morsel.len() > u32::MAX as usize {
            return None;
        }
        let pages = self.columns.get(&col)?;
        let mut rows = Vec::new();
        let mut ranges = Vec::new();
        let start = morsel.start;
        if meta.dictionary_page_offset().is_some() {
            let dict = dictionary_bytes(meta, file_len)?;
            ranges.push(dict);
        }
        let first = pages.partition_point(|page| page.rows.end <= morsel.start);
        for page in &pages[first..] {
            if page.rows.start >= morsel.end {
                break;
            }
            if let Some(active) = active {
                let lower = page.rows.start.saturating_sub(start) as u32;
                let row = active.partition_point(|&r| r < lower);
                if active
                    .get(row)
                    .is_none_or(|&row| start + row as usize >= page.rows.end)
                {
                    continue;
                }
            }
            ranges.push(page.bytes);
            rows.push(page.rows.clone());
        }
        if rows.is_empty() || rows.len() == pages.len() {
            return None;
        }
        Some((ranges, rows))
    }

    pub fn read_column(
        &self,
        col: usize,
        meta: &ColumnChunkMetaData,
        morsel: Range<usize>,
        active: Option<&[u32]>,
        file_len: u64,
        load: impl FnOnce(&[ByteRange]) -> exn::Result<Bytes, IoError>,
    ) -> exn::Result<Option<ColumnChunkSlice>, IoError> {
        let Some((ranges, rows)) = self.plan_sparse_column(col, meta, morsel, active, file_len)
        else {
            return Ok(None);
        };
        let data = load(&ranges)?;
        Ok(Some(
            ColumnChunkSlice::from_bytes(data, 0, file_len).with_indexed_rows(rows),
        ))
    }
}

/// Per-scan adaptive state tracking whether page-index reads prune pages for each
/// predicate column.
#[derive(Debug, Default)]
pub struct PageIndexProbeState {
    columns: Vec<(usize, ProbeBailout)>,
}

impl PageIndexProbeState {
    pub fn is_disabled(&self, col_idx: usize) -> bool {
        self.columns
            .iter()
            .any(|&(col, st)| col == col_idx && st.is_disabled(ADAPTIVE_BAILOUT_PROBES))
    }

    pub fn record(&mut self, col_idx: usize, pruned_any_page: bool) {
        let index = match self.columns.iter().position(|(col, _)| *col == col_idx) {
            Some(index) => index,
            None => {
                self.columns.push((col_idx, ProbeBailout::default()));
                self.columns.len() - 1
            }
        };
        self.columns[index].1.record(pruned_any_page);
    }
}

impl PageIndexCache {
    pub fn is_empty(&self) -> bool {
        self.groups.lock().is_empty()
    }

    /// Appends uncached `ColumnIndex` and `OffsetIndex` byte ranges needed to plan
    /// `rg_idx` into `out`, skipping predicate columns disabled by `probe` and entries
    /// already present in this cache.
    pub fn collect_missing_ranges(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        predicates: &[(usize, Vec<EarlyPredicate>)],
        projection: &[usize],
        probe: &PageIndexProbeState,
        out: &mut Vec<ByteRange>,
    ) {
        let rg = file.metadata.row_group(rg_idx);
        let cached = self.groups.lock().get(&rg_idx).cloned();
        let guard = cached.as_ref().map(|entry| entry.lock());
        let mut may_need_offsets = false;
        let mut active_pred_cols = Vec::new();
        for (col, tests) in predicates {
            if probe.is_disabled(*col) {
                continue;
            }
            active_pred_cols.push(*col);
            let Some(range) = rg
                .column(*col)
                .column_index_range()
                .and_then(|r| checked_range(r, file.file_size))
            else {
                continue;
            };
            match guard.as_ref().and_then(|c| c.bounds.get(col)) {
                None => {
                    out.push(range);
                    may_need_offsets = true;
                }
                Some(Some(bounds)) => {
                    let descr = rg.column(*col).column_descr();
                    let tp = &file.file_schema.field(*col).data_type;
                    if (0..bounds.num_pages() as usize)
                        .any(|idx| !page_matches(bounds, idx, descr, tp, tests))
                    {
                        may_need_offsets = true;
                    }
                }
                Some(None) => {}
            }
        }
        if !may_need_offsets {
            return;
        }
        let mut columns = Vec::with_capacity(projection.len() + active_pred_cols.len());
        columns.extend_from_slice(projection);
        columns.extend_from_slice(&active_pred_cols);
        columns.sort_unstable();
        columns.dedup();
        for col in columns {
            if guard
                .as_ref()
                .is_some_and(|c| c.data_pages.contains_key(&col))
            {
                continue;
            }
            if let Some(range) = offset_range(rg.column(col), file.file_size) {
                out.push(range);
            }
        }
    }

    /// Plans candidate pages for one row group. The column indexes of the predicate
    /// columns are read first; offset indexes are read only when a column index
    /// rejects at least one page. `probe` skips predicate columns whose page index
    /// has stopped pruning and records the outcome for the rest.
    pub fn plan_probed(
        &self,
        file: &IndexFile<'_>,
        rg_idx: usize,
        projection: &[usize],
        predicates: Option<&[(usize, Vec<EarlyPredicate>)]>,
        mut load: impl FnMut(&[ByteRange]) -> exn::Result<Vec<Bytes>, IoError>,
        mut probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        let rg = file.metadata.row_group(rg_idx);
        let num_rows = crate::metadata::row_group_rows(rg)?;
        let only_offsets = predicates.is_none();
        let predicates = predicates
            .unwrap_or_default()
            .iter()
            .filter(|(col, _)| !probe.as_deref().is_some_and(|p| p.is_disabled(*col)))
            .collect::<Vec<_>>();
        if num_rows == 0 || !only_offsets && predicates.is_empty() {
            return Ok(None);
        }
        let cache = self.groups.lock().entry(rg_idx).or_default().clone();
        let mut cache = cache.lock();

        let mut page_masks = Vec::new();
        if !only_offsets {
            let requests = predicates
                .iter()
                .filter(|(col, _)| !cache.bounds.contains_key(col))
                .filter_map(|&&(col, _)| {
                    let range = rg.column(col).column_index_range()?;
                    Some((col, checked_range(range, file.file_size)?))
                })
                .collect::<Vec<_>>();
            let ranges = requests.iter().map(|&(_, range)| range).collect::<Vec<_>>();
            let buffers = load(&ranges)?;
            for ((col, _), bytes) in requests.into_iter().zip(buffers) {
                let meta = rg.column(col);
                let order = file.metadata.file_metadata().column_order(col);
                let decoded =
                    crate::metadata::is_column_order_compatible(order, meta.column_descr())
                        .then(|| decode_column_index(&bytes, meta.column_type()).ok())
                        .flatten()
                        .filter(|idx| {
                            idx.nan_counts().is_none_or(|nc| {
                                nc.len() as u64 == idx.num_pages() && nc.iter().all(|&c| c >= 0)
                            })
                        });
                cache.bounds.insert(col, decoded);
            }
            for &&(col, ref tests) in &predicates {
                let mask = cache
                    .bounds
                    .get(&col)
                    .and_then(Option::as_ref)
                    .map(|bounds| {
                        let descr = rg.column(col).column_descr();
                        let tp = &file.file_schema.field(col).data_type;
                        (0..bounds.num_pages() as usize)
                            .map(|idx| page_matches(bounds, idx, descr, tp, tests))
                            .collect::<Vec<_>>()
                    });
                let pruned = mask.as_ref().is_some_and(|mask| mask.contains(&false));
                if let Some(probe) = probe.as_deref_mut() {
                    probe.record(col, pruned);
                }
                if pruned {
                    page_masks.extend(mask.map(|mask| (col, mask)));
                }
            }
            // Every page may match, so the offset index cannot narrow the scan.
            if page_masks.is_empty() {
                return Ok(None);
            }
        }

        let mut columns = projection.to_vec();
        columns.extend(predicates.iter().map(|(col, _)| *col));
        columns.sort_unstable();
        columns.dedup();
        let requests = columns
            .iter()
            .filter(|col| !cache.data_pages.contains_key(col))
            .filter_map(|&col| Some((col, offset_range(rg.column(col), file.file_size)?)))
            .collect::<Vec<_>>();
        let ranges = requests.iter().map(|&(_, range)| range).collect::<Vec<_>>();
        let buffers = load(&ranges)?;
        for ((col, _), bytes) in requests.into_iter().zip(buffers) {
            let decoded = decode_pages(rg.column(col), &bytes, num_rows, file.file_size);
            cache.data_pages.insert(col, decoded);
        }

        let rows = candidate_ranges(&cache, &page_masks, num_rows);
        if !only_offsets && rows.len() == 1 && rows[0] == (0..num_rows) {
            return Ok(None);
        }
        let columns = columns
            .into_iter()
            .filter_map(|index| {
                cache
                    .data_pages
                    .get(&index)?
                    .as_ref()
                    .filter(|pages| pages.len() > 1)
                    .map(|pages| (index, Arc::clone(pages)))
            })
            .collect::<HashMap<_, _>>();
        Ok(Some(Arc::new(PageScanPlan { rows, columns })))
    }
}

/// Offset-only reads after exact filtering use the same validation as
/// the planner. A missing or malformed index leaves the column unpruned.
pub fn offset_range(meta: &ColumnChunkMetaData, file_len: u64) -> Option<ByteRange> {
    checked_range(meta.offset_index_range()?, file_len)
}

pub fn decode_pages(
    meta: &ColumnChunkMetaData,
    bytes: &[u8],
    rows: usize,
    file_len: u64,
) -> Option<Arc<[IndexedPage]>> {
    let idx = decode_offset_index(bytes).ok()?;
    indexed_pages(meta, idx.page_locations(), rows, file_len)
}

fn checked_range(range: Range<u64>, file_len: u64) -> Option<ByteRange> {
    if range.start >= range.end || range.end > file_len {
        return None;
    }
    Some(ByteRange::new(
        range.start,
        usize::try_from(range.end - range.start).ok()?,
    ))
}

pub fn dictionary_bytes(meta: &ColumnChunkMetaData, file_len: u64) -> Option<ByteRange> {
    let start = u64::try_from(meta.dictionary_page_offset()?).ok()?;
    let end = u64::try_from(meta.data_page_offset()).ok()?;
    checked_range(start..end, file_len)
}

fn indexed_pages(
    column: &ColumnChunkMetaData,
    locations: &[parquet::file::page_index::offset_index::PageLocation],
    rows: usize,
    file_len: u64,
) -> Option<Arc<[IndexedPage]>> {
    if locations.first()?.first_row_index != 0 || locations[0].offset != column.data_page_offset() {
        return None;
    }
    let chunk_start = if column.dictionary_page_offset().is_some() {
        dictionary_bytes(column, file_len)?.start
    } else {
        u64::try_from(column.data_page_offset()).ok()?
    };
    let chunk_len = u64::try_from(column.compressed_size()).ok()?;
    let chunk_end = chunk_start.checked_add(chunk_len)?.min(file_len);
    let mut result = Vec::with_capacity(locations.len());
    let mut prev_end = chunk_start;
    for (index, location) in locations.iter().enumerate() {
        let row_start = usize::try_from(location.first_row_index).ok()?;
        let row_end = locations
            .get(index + 1)
            .map_or(Some(rows), |p| usize::try_from(p.first_row_index).ok())?;
        let start = u64::try_from(location.offset).ok()?;
        let len = usize::try_from(location.compressed_page_size).ok()?;
        let end = start.checked_add(len as u64)?;
        if row_start >= row_end || row_end > rows || start < prev_end || len == 0 || end > chunk_end
        {
            return None;
        }
        prev_end = end;
        result.push(IndexedPage {
            rows: row_start..row_end,
            bytes: ByteRange::new(start, len),
        });
    }
    Some(result.into())
}

fn candidate_ranges(
    cache: &CachedIndexes,
    page_masks: &[(usize, Vec<bool>)],
    num_rows: usize,
) -> Vec<Range<usize>> {
    let mut ranges = std::iter::once(0..num_rows).collect::<Vec<_>>();
    for (col, mask) in page_masks {
        let Some(Some(pages)) = cache.data_pages.get(col) else {
            continue;
        };
        if mask.len() != pages.len() {
            continue;
        }
        let mut kept = Vec::new();
        for (page, _) in pages.iter().zip(mask).filter(|&(_, &keep)| keep) {
            append_range(&mut kept, page.rows.clone());
        }
        ranges = intersect(&ranges, &kept);
        if ranges.is_empty() {
            break;
        }
    }
    ranges
}

/// Whether page `idx` of a column chunk may hold a row satisfying every predicate.
fn page_matches(
    bounds: &ColumnIndexMetaData,
    idx: usize,
    descr: &parquet::schema::types::ColumnDescriptor,
    tp: &DataType,
    predicates: &[EarlyPredicate],
) -> bool {
    let (min, max) = page_bounds(bounds, idx, descr, tp);
    let usable_bounds = min.zip(max).filter(|(lo, hi)| {
        matches!(
            lo.sql_partial_cmp(hi),
            Some(Ordering::Less | Ordering::Equal)
        )
    });
    let nan_count = bounds
        .nan_counts()
        .filter(|nc| nc.len() as u64 == bounds.num_pages())
        .and_then(|nc| nc.get(idx).copied())
        .filter(|&c| c >= 0);
    predicates.iter().all(|p| {
        page_may_match(
            p,
            bounds.is_null_page(idx),
            bounds.null_count(idx),
            nan_count,
            tp,
            usable_bounds.as_ref(),
        )
    })
}

fn page_bounds(
    bounds: &ColumnIndexMetaData,
    index: usize,
    descr: &parquet::schema::types::ColumnDescriptor,
    dt: &DataType,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    let decode = |bytes: &[u8]| crate::metadata::decode_statistic_bound(bytes, dt, descr);
    macro_rules! le_bounds {
        ($index:expr) => {
            (
                $index
                    .min_value(index)
                    .and_then(|v| decode(&v.to_le_bytes())),
                $index
                    .max_value(index)
                    .and_then(|v| decode(&v.to_le_bytes())),
            )
        };
    }
    match bounds {
        ColumnIndexMetaData::BOOLEAN(i) => (
            i.min_value(index).map(|v| ScalarValue::Boolean(*v)),
            i.max_value(index).map(|v| ScalarValue::Boolean(*v)),
        ),
        ColumnIndexMetaData::INT32(i) => le_bounds!(i),
        ColumnIndexMetaData::INT64(i) => le_bounds!(i),
        ColumnIndexMetaData::FLOAT(i) => le_bounds!(i),
        ColumnIndexMetaData::DOUBLE(i) => le_bounds!(i),
        ColumnIndexMetaData::BYTE_ARRAY(i) | ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(i) => (
            i.min_value(index).and_then(decode),
            i.max_value(index).and_then(decode),
        ),
        ColumnIndexMetaData::INT96(_) => (None, None),
    }
}

fn page_may_match(
    predicate: &EarlyPredicate,
    all_null: bool,
    null_count: Option<i64>,
    nan_count: Option<i64>,
    dt: &DataType,
    bounds: Option<&(ScalarValue, ScalarValue)>,
) -> bool {
    match predicate {
        EarlyPredicate::IsNull => return all_null || null_count != Some(0),
        EarlyPredicate::IsNotNull => return !all_null,
        EarlyPredicate::Runtime(filter) if filter.logical_type().is_some_and(|tag| tag != dt) => {
            return true;
        }
        _ if all_null => return false,
        _ => {}
    }
    let Some((min, max)) = bounds else {
        return true;
    };
    if bounds_may_match(predicate, dt, min, max) {
        return true;
    }
    // The column index describes the non-NaN interval. When a writer omits
    // nan_counts, include the NaN singleton as a second possible interval.
    if nan_count == Some(0) {
        return false;
    }
    let nan = match dt {
        DataType::Float32 => ScalarValue::Float32(f32::NAN),
        DataType::Float64 => ScalarValue::Float64(f64::NAN),
        _ => return false,
    };
    bounds_may_match(predicate, dt, &nan, &nan)
}

fn bounds_may_match(
    predicate: &EarlyPredicate,
    dt: &DataType,
    min: &ScalarValue,
    max: &ScalarValue,
) -> bool {
    match predicate {
        EarlyPredicate::Cmp { op, lit } => {
            let lo = min.sql_partial_cmp(lit);
            let hi = max.sql_partial_cmp(lit);
            match op {
                BinaryOp::Eq => lo != Some(Ordering::Greater) && hi != Some(Ordering::Less),
                BinaryOp::NotEq => lo != Some(Ordering::Equal) || hi != Some(Ordering::Equal),
                BinaryOp::Lt => !matches!(lo, Some(Ordering::Equal | Ordering::Greater)),
                BinaryOp::LtEq => lo != Some(Ordering::Greater),
                BinaryOp::Gt => !matches!(hi, Some(Ordering::Equal | Ordering::Less)),
                BinaryOp::GtEq => hi != Some(Ordering::Less),
                _ => true,
            }
        }
        EarlyPredicate::Between { low, high } => {
            max.sql_partial_cmp(low) != Some(Ordering::Less)
                && min.sql_partial_cmp(high) != Some(Ordering::Greater)
        }
        EarlyPredicate::InSet(values) => values.iter().any(|lit| {
            min.sql_partial_cmp(lit) != Some(Ordering::Greater)
                && max.sql_partial_cmp(lit) != Some(Ordering::Less)
        }),
        EarlyPredicate::Like(pattern) => {
            let (ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) = (min, max) else {
                return true;
            };
            // All matches must start with the bytes before the first wildcard.
            // Testing the lower endpoint this way also handles maximal prefixes.
            let prefix = &pattern[..pattern.find(['%', '_']).unwrap_or(pattern.len())];
            hi.as_str() >= prefix && (lo.as_str() <= prefix || lo.starts_with(prefix))
        }
        EarlyPredicate::Runtime(filter) => {
            if let Some(keys) = filter.sorted_integer_keys(dt) {
                return !goose_function::predicate::sparse_keys_exclude_scalars(keys, min, max);
            }
            let overlaps = |low: &ScalarValue, high: &ScalarValue| {
                max.sql_partial_cmp(low) != Some(Ordering::Less)
                    && min.sql_partial_cmp(high) != Some(Ordering::Greater)
            };
            let integer_bound = |value: i64, narrow: bool| {
                Some(match dt {
                    DataType::Decimal(p, s) if !narrow && filter.logical_type() == Some(dt) => {
                        ScalarValue::Decimal128(value.into(), *p, *s)
                    }
                    DataType::Date32 if narrow => ScalarValue::Date32(i32::try_from(value).ok()?),
                    DataType::TimestampMicros if !narrow => ScalarValue::TimestampMicros(value),
                    DataType::Int32 | DataType::Int64 if narrow => {
                        ScalarValue::Int32(i32::try_from(value).ok()?)
                    }
                    DataType::Int32 | DataType::Int64 => ScalarValue::Int64(value),
                    _ => return None,
                })
            };
            let integer_overlaps = |lo, hi, narrow| {
                integer_bound(lo, narrow)
                    .zip(integer_bound(hi, narrow))
                    .is_none_or(|(lo, hi)| overlaps(&lo, &hi))
            };
            match &filter.kind {
                RuntimeFilterKind::Empty => false,
                RuntimeFilterKind::Int {
                    width, min, max, ..
                } => integer_overlaps(*min, *max, *width == IntFilterWidth::Int32),
                RuntimeFilterKind::Range { min, max } => overlaps(min, max),
                RuntimeFilterKind::Utf8 {
                    min: low,
                    max: high,
                    ..
                } => match (min, max) {
                    (ScalarValue::Utf8(min), ScalarValue::Utf8(max)) => min <= high && max >= low,
                    _ => true,
                },
            }
        }
        _ => true,
    }
}

fn append_range(ranges: &mut Vec<Range<usize>>, range: Range<usize>) {
    if let Some(last) = ranges.last_mut().filter(|last| last.end == range.start) {
        last.end = range.end;
    } else {
        ranges.push(range);
    }
}

fn intersect(left: &[Range<usize>], right: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let (mut a, mut b) = (0, 0);
    while let (Some(l), Some(r)) = (left.get(a), right.get(b)) {
        let start = l.start.max(r.start);
        let end = l.end.min(r.end);
        if start < end {
            append_range(&mut out, start..end);
        }
        if l.end < r.end {
            a += 1;
        } else {
            b += 1;
        }
    }
    out
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use parquet::file::metadata::ColumnChunkMetaData;

    use crate::decoder::EarlyPredicate;
    use crate::pruning::page_index::IndexedPage;

    pub fn indexed_pages(
        column: &ColumnChunkMetaData,
        locations: &[parquet::file::page_index::offset_index::PageLocation],
        rows: usize,
        file_len: u64,
    ) -> Option<Arc<[IndexedPage]>> {
        crate::pruning::page_index::indexed_pages(column, locations, rows, file_len)
    }

    pub fn page_may_match(
        predicate: &EarlyPredicate,
        all_null: bool,
        null_count: Option<i64>,
        nan_count: Option<i64>,
        dt: &DataType,
        bounds: Option<&(ScalarValue, ScalarValue)>,
    ) -> bool {
        crate::pruning::page_index::page_may_match(
            predicate, all_null, null_count, nan_count, dt, bounds,
        )
    }
}
