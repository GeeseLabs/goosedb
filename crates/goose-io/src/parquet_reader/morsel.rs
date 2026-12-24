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

use std::ops::ControlFlow;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
pub(crate) use goose_parquet::decoder::fallback::DecodeScratch;
pub(crate) use goose_parquet::decoder::fallback::decode_column_chunk;
pub(crate) use goose_parquet::decoder::fallback::decode_fallback_payload_column;
pub(crate) use goose_parquet::decoder::fallback::decode_rg_column_slice;
pub(crate) use goose_parquet::decoder::fallback::open_slice_column_reader;
pub(crate) use goose_parquet::decoder::fallback::skip_column_records;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::column::reader::ColumnReader;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::ColumnDescPtr;

use super::filter::FilterStage;
use super::filter::collect_early_stages;
use super::filter::reorder_stages_with_feedback;
use super::page_index::PageScanPlan;
use super::page_index::dictionary_bytes;
use crate::error::IoError;
use crate::object_store::ByteRange;
use crate::parquet_decoder::is_all_dictionary_encoded;
use crate::parquet_decoder::supports_native_col;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::runtime_filter::RuntimeFilterKind;
use crate::table_source::ParquetMorsel;

pub(super) struct ColSlot {
    pub(super) reader: ColumnReader,
    pub(super) descr: ColumnDescPtr,
    pub(super) dt: DataType,
    pub(super) pending_skip: usize,
}

pub(super) fn window_rows_for_budget(
    max_bytes: usize,
    rg: &RowGroupMetaData,
    indices: &[usize],
    schema: &Schema,
) -> usize {
    let rg_rows = rg.num_rows().max(1) as usize;
    let width = indices
        .iter()
        .enumerate()
        .map(|(pos, &idx)| {
            let ty = &schema.field(pos).data_type;
            let nominal = ty.nominal_byte_width();
            if ty.is_variable_width() {
                nominal.saturating_add(
                    (rg.column(idx).uncompressed_size().max(0) as usize).div_ceil(rg_rows),
                )
            } else {
                nominal
            }
        })
        .fold(0usize, usize::saturating_add);
    (max_bytes / width.max(1)).max(1)
}

pub(super) enum PayloadColumn {
    Cached(Vector),
    Native {
        chunk: ColumnChunkSlice,
        rows: usize,
        block: Option<(usize, Vector)>,
    },
    Indexed(Option<(std::ops::Range<usize>, Vector)>),
    Sequential(Box<ColumnReader>),
}

#[expect(
    clippy::too_many_arguments,
    reason = "Window decoder eligibility checks share metadata, selection cardinality, and memory budgets"
)]
pub(super) fn try_build_native_window_column(
    group: &RowGroupMetaData,
    has_pages: bool,
    morsel_rows: usize,
    col: usize,
    dt: &DataType,
    active: Option<&[u32]>,
    column_budget: usize,
    scratch_budget: usize,
    batch_size: usize,
    load: impl FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
) -> exn::Result<Option<PayloadColumn>, IoError> {
    let meta = group.column(col);
    if has_pages
        || !supports_native_col(group, col, dt)
        || (dt.is_variable_width()
            && (*dt != DataType::Utf8 || meta.dictionary_page_offset().is_none()))
    {
        return Ok(None);
    }
    let (start, len) = meta.byte_range();
    // Keep compressed inputs and decoded blocks bounded separately. The
    // remaining budget covers the callback batch and shared decoder scratch.
    let share = column_budget / 3;
    if len > share as u64
        || meta.uncompressed_size() < 0
        || meta.uncompressed_size() as u64 > column_budget as u64
    {
        return Ok(None);
    }
    let selected = active.map_or(morsel_rows, <[u32]>::len);
    let row_width = dt.nominal_byte_width() + 1;
    let usable = |rows: usize| rows >= batch_size && selected.div_ceil(rows.max(1)) <= 8;
    if !usable(share / row_width) {
        return Ok(None);
    }
    let chunk = load(start, len as usize)?;
    let Some((storage, max_value)) =
        crate::parquet_decoder::window_decode_bounds(chunk.data(), dt, scratch_budget)
    else {
        return Ok(None);
    };
    let rows = share.saturating_sub(storage) / row_width.saturating_add(max_value);
    if !usable(rows) {
        return Ok(None);
    }
    Ok(Some(PayloadColumn::Native {
        chunk,
        rows,
        block: None,
    }))
}

pub(super) fn init_delete_active(morsel: &ParquetMorsel) -> ControlFlow<(), Option<Vec<u32>>> {
    if let Some(del_set) = &morsel.delete_positions
        && !del_set.is_empty()
    {
        let base = morsel.rg_file_row_offset + morsel.start_row_in_rg as u64;
        if (0..morsel.num_rows).any(|i| del_set.contains(base + i as u64)) {
            let kept: Vec<u32> = (0..morsel.num_rows)
                .filter(|&i| !del_set.contains(base + i as u64))
                .map(|i| i as u32)
                .collect();
            if kept.is_empty() {
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(Some(kept));
        }
    }
    ControlFlow::Continue(None)
}

pub(super) fn can_use_native_morsel(
    stages: &[FilterStage],
    rg_meta: &RowGroupMetaData,
    proj_indices: &[usize],
    full_schema: &Schema,
) -> bool {
    let stages_native = stages
        .iter()
        .all(|s| supports_native_col(rg_meta, s.col_idx, &full_schema.field(s.col_idx).data_type));
    stages_native
        && (proj_indices.is_empty()
            || !stages.is_empty()
            || proj_indices
                .iter()
                .any(|&ci| supports_native_col(rg_meta, ci, &full_schema.field(ci).data_type)))
}

pub(super) fn flatten_decimal_dictionaries(batch: &mut RowVector) -> exn::Result<(), IoError> {
    for column in &mut batch.columns {
        if matches!(column, Vector::Dictionary(dict)
            if matches!(dict.values.as_ref(), FlatVector::Decimal128 { .. }))
        {
            *column = Vector::Flat(column.try_to_flat().map_err(IoError::from_vector)?);
        }
    }
    Ok(())
}

pub(super) fn validate_morsel_projection(
    morsel: &ParquetMorsel,
    proj_indices: &[usize],
    meta: &ParquetMetaData,
) -> exn::Result<(), IoError> {
    let requested = super::requested_columns(
        &morsel.full_schema,
        proj_indices,
        &morsel.scan_filters,
        &morsel.runtime_filters,
    );
    let schema = meta.file_metadata().schema_descr();
    let ranges = crate::parquet_variant::has_nested_parquet_fields(meta)
        .then(|| crate::parquet_variant::root_leaf_ranges(meta));
    for column in requested {
        let leaves = if let Some(ranges) = &ranges {
            ranges
                .get(column)
                .ok_or_else(|| IoError::data_corruption("Invalid Parquet root column index"))?
                .clone()
        } else {
            column..column.saturating_add(1)
        };
        for leaf in leaves {
            let descr = schema
                .columns()
                .get(leaf)
                .ok_or_else(|| IoError::data_corruption("Invalid Parquet leaf column index"))?;
            super::map_parquet_type(descr)?;
        }
    }
    Ok(())
}

pub fn dictionary_first_range(
    column: &parquet::file::metadata::ColumnChunkMetaData,
    dt: &DataType,
    file_len: u64,
    options: crate::object_store::CoalesceOptions,
) -> Option<ByteRange> {
    if !matches!(dt, DataType::Utf8 | DataType::Binary)
        || !supports_native_dictionary(column)
        || !is_all_dictionary_encoded(column)
    {
        return None;
    }
    let range = dictionary_bytes(column, file_len)?;
    let data_bytes = column.compressed_size().saturating_sub(range.len as i64);
    (u64::try_from(data_bytes).ok()? > options.max_gap_bytes as u64).then_some(range)
}

fn supports_native_dictionary(column: &parquet::file::metadata::ColumnChunkMetaData) -> bool {
    matches!(
        column.compression(),
        parquet::basic::Compression::UNCOMPRESSED
            | parquet::basic::Compression::SNAPPY
            | parquet::basic::Compression::ZSTD(_)
    )
}

pub(super) fn join_page_bytes(
    mut buffers: Vec<bytes::Bytes>,
) -> exn::Result<bytes::Bytes, IoError> {
    if buffers.len() == 1 {
        return Ok(buffers.pop().unwrap());
    }
    let size = buffers
        .iter()
        .try_fold(0usize, |n, b| n.checked_add(b.len()))
        .ok_or_else(|| IoError::overflow("Parquet page span exceeds address space"))?;
    let mut data = Vec::with_capacity(size);
    for bytes in buffers {
        data.extend_from_slice(&bytes);
    }
    Ok(data.into())
}

/// Directly decodes a Parquet morsel into `RowVector` batches through the unified
/// `ParquetMorselCursor` state machine.
pub fn read_parquet_morsel(
    morsel: &ParquetMorsel,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, IoError> {
    let mut batches = Vec::new();
    stream_planned_parquet_morsel(morsel, None, None, batch_size, usize::MAX, &mut |b| {
        batches.push(b);
        Ok(true)
    })?;
    Ok(batches)
}

/// Selects the column byte ranges to prefetch for a local Parquet row group using both
/// static stage estimates and empirical `AdaptiveFilterFeedback` pass rates.
pub(super) fn select_local_prefetch_ranges(
    rg_meta: &RowGroupMetaData,
    proj_indices: &[usize],
    stages: &[FilterStage],
    morsel: &ParquetMorsel,
) -> exn::Result<Vec<crate::uring::ColumnRangeReq>, IoError> {
    // Local reads can defer sparse payload pages without a remote round trip.
    let mut cols = Vec::with_capacity(stages.len() + proj_indices.len());
    let mut combined_sel = 1.0;
    for stage in stages {
        combined_sel *= morsel
            .filter_feedback
            .as_ref()
            .and_then(|fb| fb.observed_pass_rate(stage.col_idx))
            .unwrap_or(stage.est_selectivity);
        if !cols.contains(&stage.col_idx) {
            cols.push(stage.col_idx);
        }
    }
    if combined_sel >= 0.05 {
        for &col in proj_indices {
            if !cols.contains(&col) {
                cols.push(col);
            }
        }
    }
    let mut reqs = Vec::with_capacity(cols.len());
    for col_idx in cols {
        let (start, len) = rg_meta.column(col_idx).byte_range();
        let len = usize::try_from(len).map_err(|_| {
            IoError::data_corruption("Parquet column chunk exceeds addressable size")
        })?;
        reqs.push(crate::uring::ColumnRangeReq {
            col_idx,
            start,
            len,
        });
    }
    Ok(reqs)
}

/// Plans non-blocking `io_uring` column-chunk prefetch ranges for a local [`ParquetMorsel`].
/// Returns `None` for non-local, nested, empty, or page-indexed morsels.
pub fn plan_local_morsel_prefetch<'a>(
    morsel: &'a ParquetMorsel,
    pages: Option<&PageScanPlan>,
) -> Option<(&'a PreadFile, Vec<crate::uring::ColumnRangeReq>)> {
    if morsel.object_store.is_some()
        || pages.is_some()
        || morsel.num_rows == 0
        || morsel
            .runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
    {
        return None;
    }
    let pread = morsel.pread_file.as_ref()?;
    let meta = morsel.local_metadata()?;
    if crate::parquet_variant::has_nested_parquet_fields(meta) {
        return None;
    }
    let rg_meta = meta.row_group(morsel.row_group_idx);
    let proj_indices: Vec<usize> = match &morsel.projection {
        Some(idxs) => idxs.to_vec(),
        None => (0..morsel.full_schema.len()).collect(),
    };
    if proj_indices.is_empty()
        && morsel.scan_filters.is_empty()
        && morsel.runtime_filters.is_empty()
    {
        return None;
    }
    let mut stages = collect_early_stages(
        &proj_indices,
        &morsel.full_schema,
        rg_meta,
        Some(meta.file_metadata()),
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    reorder_stages_with_feedback(&mut stages, morsel.filter_feedback.as_deref());
    if !can_use_native_morsel(&stages, rg_meta, &proj_indices, &morsel.full_schema) {
        return None;
    }
    let reqs = select_local_prefetch_ranges(rg_meta, &proj_indices, &stages, morsel).ok()?;
    (!reqs.is_empty()).then_some((pread, reqs))
}

pub(crate) fn stream_planned_parquet_morsel(
    morsel: &ParquetMorsel,
    pages: Option<Arc<PageScanPlan>>,
    arrow_cache: Option<&crate::parquet_variant::ArrowScanCache>,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    let cursor = super::cursor::open_planned_parquet_cursor(
        morsel.clone(),
        pages,
        arrow_cache,
        None,
        None,
        batch_size,
        max_window_bytes,
    )?;
    super::cursor::drive_cursor_blocking(cursor, emit)
}

pub(crate) fn build_delete_selectivity(
    chunk: usize,
    batch_file_start: u64,
    del_set: &roaring::RoaringTreemap,
) -> Option<SelectivityVector> {
    if del_set.is_empty() {
        return None;
    }
    let mut any_deleted = false;
    let mut mb = MutableBitmap::with_capacity(chunk);
    for i in 0..chunk {
        let pos = batch_file_start + i as u64;
        if del_set.contains(pos) {
            any_deleted = true;
            mb.push(false);
        } else {
            mb.push(true);
        }
    }
    if any_deleted {
        Some(SelectivityVector::from_bitmap(mb.freeze()))
    } else {
        None
    }
}

/// Builds a selectivity vector keeping only rows whose 0-based file position is present in
/// `keep_set`.
pub(crate) fn build_include_selectivity(
    chunk: usize,
    batch_file_start: u64,
    keep_set: &roaring::RoaringTreemap,
) -> SelectivityVector {
    let mut mb = MutableBitmap::with_capacity(chunk);
    for i in 0..chunk {
        mb.push(keep_set.contains(batch_file_start + i as u64));
    }
    SelectivityVector::from_bitmap(mb.freeze())
}
