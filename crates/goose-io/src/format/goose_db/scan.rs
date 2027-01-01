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

pub(crate) mod cursor;
pub(crate) mod fetch_rows;
use goose_ir::BinaryOp;
use goose_ir::ScalarValue;
mod local_uring;
pub(crate) mod planning;
pub(crate) mod prefetch;
mod stats;
pub(crate) mod table_source;
pub(crate) mod tautology;

use std::any::Any;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use exn::Result;
use goose_function::predicate::EarlyPredicate;
use goose_function::stats::can_prune_with_filters;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::CustomMorsel;
use goose_vector::IoMorsel;
use serde::Deserialize;
use serde::Serialize;

pub use self::local_uring::open_goose_morsel_cursor_with_driver;
pub use self::local_uring::prefetch_goose_morsel;
pub use self::local_uring::read_goose_morsel_streaming_with_driver;
pub use self::planning::GooseScanPlanInput;
pub use self::planning::StripePlanContext;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::goose_db::GooseFileView;
use crate::goose_db::catalog;
use crate::goose_db::catalog::ColumnViewStatsExt as _;
use crate::goose_db::catalog::MergedColumnSummary;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::paged::OffsetsBlock;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::PagedColumnMetaExt as _;
use crate::goose_db::paged::SharedDict;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::root::LocationReader;
use crate::goose_db::write::GooseWriteOptions;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;

/// One file of a stage scan. A worker reads the footer itself, so the descriptor stays small
/// however many stripes the file holds.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GooseStageFileEntry {
    pub(crate) location: String,
    pub(crate) file_len: u64,
    /// Where the file's data ends and its footer begins.
    pub(crate) data_end: u64,
    /// Checksum of the footer the scan was planned from.
    pub(crate) footer_crc32: u32,
    /// Half-open ranges of the stripes to scan, at most [`MAX_STAGE_STRIPE_RANGES`]. Absent
    /// when the scan covers every stripe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stripes: Option<Vec<(u32, u32)>>,
}

/// Most stripe ranges a stage descriptor lists per file.
const MAX_STAGE_STRIPE_RANGES: usize = 64;

/// Joins ascending `ranges` across their narrowest gaps until at most
/// [`MAX_STAGE_STRIPE_RANGES`] remain. The stripes this adds back are pruned again by the
/// worker's own scan filters.
fn limit_stripe_ranges(ranges: &mut Vec<(u32, u32)>) {
    if ranges.len() <= MAX_STAGE_STRIPE_RANGES {
        return;
    }
    // Position of the range after each gap, widest gaps first.
    let mut splits: Vec<usize> = (1..ranges.len()).collect();
    splits.sort_by_key(|&i| std::cmp::Reverse(ranges[i].0 - ranges[i - 1].1));
    splits.truncate(MAX_STAGE_STRIPE_RANGES - 1);
    splits.sort_unstable();
    splits.push(ranges.len());
    let mut first = 0;
    *ranges = splits
        .into_iter()
        .map(|end| {
            let joined = (ranges[first].0, ranges[end - 1].1);
            first = end;
            joined
        })
        .collect();
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GooseStageScan {
    pub(crate) pre_pruned: usize,
    pub(crate) files: Vec<GooseStageFileEntry>,
}

#[derive(Clone)]
pub(crate) struct GooseOpenedFile {
    pub(crate) location: String,
    pub(crate) data_end: u64,
    pub(crate) file: Arc<GooseFileView>,
    pub(crate) reader: LocationReader,
}

/// Observed runtime page-pruning and I/O counters for a `GooseTableSource`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GooseScanMetrics {
    pub total_pages: u64,
    pub pruned_pages: u64,
    pub stripes_pruned_by_length: u64,
    pub pages_pruned_by_length: u64,
    pub bytes_read: u64,
}

#[derive(Default)]
pub(crate) struct GooseScanCounters {
    total_pages: AtomicU64,
    pruned_pages: AtomicU64,
    stripes_pruned_by_length: AtomicU64,
    pages_pruned_by_length: AtomicU64,
    bytes_read: AtomicU64,
}

impl GooseScanCounters {
    fn snapshot(&self) -> GooseScanMetrics {
        GooseScanMetrics {
            total_pages: self.total_pages.load(Ordering::Relaxed),
            pruned_pages: self.pruned_pages.load(Ordering::Relaxed),
            stripes_pruned_by_length: self.stripes_pruned_by_length.load(Ordering::Relaxed),
            pages_pruned_by_length: self.pages_pruned_by_length.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CachedNdv {
    including_null: goose_ir::stats::Estimate<u64>,
    non_null: goose_ir::stats::Estimate<u64>,
}

/// Cached per-column monotonic stripe bounds for O(log S) binary-search stripe pruning on
/// ordered integer, date, timestamp, and decimal columns.
pub struct SortedStripeBounds {
    mins: Vec<i128>,
    maxs: Vec<i128>,
    prefix_pages: Vec<u64>,
}

#[inline]
fn scalar_to_ordered_i128(v: &goose_ir::ScalarValue) -> Option<i128> {
    match v {
        ScalarValue::Int8(n) => Some(i128::from(*n)),
        ScalarValue::Int16(n) => Some(i128::from(*n)),
        ScalarValue::Int32(n) | ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        ScalarValue::UInt8(n) => Some(i128::from(*n)),
        ScalarValue::UInt16(n) => Some(i128::from(*n)),
        ScalarValue::UInt32(n) => Some(i128::from(*n)),
        ScalarValue::UInt64(n) => Some(i128::from(*n)),
        ScalarValue::Decimal128(n, _, _) => Some(*n),
        _ => None,
    }
}

/// Extracts a sound conjunctive `[lo, hi]` `i128` range from `EarlyPredicate`s matching `col_type`.
/// Returns `Some((Some(lo), Some(hi)))` with `lo > hi` if the predicates are unsatisfiable, or
/// `None` if no supported range/equality/in-set predicate is present.
fn extract_ordered_i128_bounds(
    preds: &[EarlyPredicate],
    col_type: &goose_ir::DataType,
) -> Option<(Option<i128>, Option<i128>)> {
    let mut lo: Option<i128> = None;
    let mut hi: Option<i128> = None;
    let mut any = false;
    for p in preds {
        match p {
            EarlyPredicate::Cmp { op, lit } if lit.data_type() == *col_type => {
                let Some(v) = scalar_to_ordered_i128(lit) else {
                    continue;
                };
                match op {
                    BinaryOp::Eq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::GtEq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        any = true;
                    }
                    BinaryOp::Gt => {
                        if v == i128::MAX {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v + 1;
                        lo = Some(lo.map_or(b, |cur| cur.max(b)));
                        any = true;
                    }
                    BinaryOp::LtEq => {
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::Lt => {
                        if v == i128::MIN {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v - 1;
                        hi = Some(hi.map_or(b, |cur| cur.min(b)));
                        any = true;
                    }
                    _ => {}
                }
            }
            EarlyPredicate::Between { low, high }
                if low.data_type() == *col_type && high.data_type() == *col_type =>
            {
                if let (Some(l), Some(h)) =
                    (scalar_to_ordered_i128(low), scalar_to_ordered_i128(high))
                {
                    lo = Some(lo.map_or(l, |cur| cur.max(l)));
                    hi = Some(hi.map_or(h, |cur| cur.min(h)));
                    any = true;
                }
            }
            EarlyPredicate::InSet(vals) if !vals.is_empty() => {
                let mut set_min: Option<i128> = None;
                let mut set_max: Option<i128> = None;
                let mut all_ok = true;
                for v in vals {
                    if v.data_type() != *col_type {
                        all_ok = false;
                        break;
                    }
                    let Some(n) = scalar_to_ordered_i128(v) else {
                        all_ok = false;
                        break;
                    };
                    set_min = Some(set_min.map_or(n, |cur| cur.min(n)));
                    set_max = Some(set_max.map_or(n, |cur| cur.max(n)));
                }
                if all_ok && let (Some(l), Some(h)) = (set_min, set_max) {
                    lo = Some(lo.map_or(l, |cur| cur.max(l)));
                    hi = Some(hi.map_or(h, |cur| cur.min(h)));
                    any = true;
                }
            }
            _ => {}
        }
    }
    any.then_some((lo, hi))
}

/// Native table scan over one or more immutable single-table `.goose` files (`FILE_VERSION = 1`).
pub struct GooseTableSource {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) name: String,
    pub(crate) keys: Vec<String>,
    pub(crate) files: Vec<GooseOpenedFile>,
    pub(crate) pre_pruned: usize,
    pub(crate) schema: Schema,
    pub(crate) total_rows: u64,
    pub(crate) total_storage_bytes: u64,
    pub(crate) column_summaries: Vec<MergedColumnSummary>,
    pub(crate) write_options: GooseWriteOptions,
    pub(crate) scan_options: ObjectStoreScanOptions,
    pub(crate) credentials: StorageCredentials,
    pub(crate) scan_metrics: Arc<GooseScanCounters>,
    pub(crate) stats_cache: Vec<OnceLock<Option<goose_ir::ColumnStatistics>>>,
    pub(crate) ndv_cache: Vec<OnceLock<Option<CachedNdv>>>,
    pub(crate) sorted_bounds_cache: Vec<OnceLock<Option<SortedStripeBounds>>>,
}

/// Immutable per-column stripe metadata (`PGI1` page index, dictionary, FSST table, and raw
/// Zstd dictionary bytes) shared across sub-stripe morsels of the same split stripe so each
/// split stripe reads and decodes its metadata exactly once.
pub struct SharedColMeta {
    pub(crate) index: PageIndex,
    pub dict: Option<SharedDict>,
    pub(crate) fsst: Option<Arc<FsstTable>>,
    pub(crate) raw_zdict: Option<Bytes>,
    pub(crate) offsets: Option<Arc<OffsetsBlock>>,
    pub(crate) physical_type: crate::goose_db::schema::PhysicalType,
    pub(crate) narrow_decimal_i64: bool,
    /// Optional whole-column data slice prefetched once on unfiltered sub-stripe scans so all
    /// morsels of a split stripe share a single coalesced I/O without per-morsel syscalls.
    pub prefetched_data: Option<Bytes>,
    /// The chunk's page-level dictionary bitmap, verified against its checksum. Loaded with the
    /// rest of this metadata only for a column filtered by predicates that reject NULL (see
    /// `prefetch::wanted_page_dict_mask`).
    pub(crate) page_dict_masks: Option<Bytes>,
}

pub struct SharedStripeMeta {
    pub cols: parking_lot::Mutex<Vec<Option<Arc<SharedColMeta>>>>,
    pub remaining_morsels: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for SharedStripeMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedStripeMeta").finish_non_exhaustive()
    }
}

pub(crate) struct GooseMorselSourceCtx {
    pub(crate) reader: LocationReader,
    pub(crate) scan_options: ObjectStoreScanOptions,
    pub(crate) scan_metrics: Arc<GooseScanCounters>,
    pub(crate) scratch_pool: Arc<parking_lot::Mutex<Vec<(PageDecodeScratch, StripeDecomp)>>>,
}

impl std::fmt::Debug for GooseMorselSourceCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GooseMorselSourceCtx")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct GooseMorselLease {
    pub(crate) shared_meta: Option<Arc<SharedStripeMeta>>,
    prefetch: std::sync::OnceLock<Arc<PrefetchMorselTicket>>,
    released: AtomicBool,
}

impl GooseMorselLease {
    pub(crate) fn new(
        shared_meta: Option<Arc<SharedStripeMeta>>,
        prefetch: Option<Arc<PrefetchMorselTicket>>,
    ) -> Arc<Self> {
        let slot = std::sync::OnceLock::new();
        if let Some(ticket) = prefetch {
            let _ = slot.set(ticket);
        }
        Arc::new(Self {
            shared_meta,
            prefetch: slot,
            released: AtomicBool::new(false),
        })
    }

    pub(crate) fn attach_prefetch(&self, ticket: Arc<PrefetchMorselTicket>) {
        let _ = self.prefetch.set(ticket);
        if self.released.load(Ordering::SeqCst)
            && let Some(ticket) = self.prefetch.get()
        {
            ticket.release();
        }
    }

    pub(crate) fn release(&self) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(ticket) = self.prefetch.get() {
            ticket.release();
        }
        if let Some(shared) = &self.shared_meta {
            let mut cur = shared.remaining_morsels.load(Ordering::Acquire);
            while cur > 0 {
                match shared.remaining_morsels.compare_exchange_weak(
                    cur,
                    cur - 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        if cur == 1 {
                            shared.cols.lock().fill(None);
                        }
                        break;
                    }
                    Err(next) => cur = next,
                }
            }
        }
    }
}

impl Drop for GooseMorselLease {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GooseFilterStage {
    pub(crate) local_col: usize,
    pub(crate) orig_col: usize,
    pub(crate) projection: goose_ir::ColumnProjection,
    pub(crate) est_selectivity: f64,
    pub(crate) is_unprojected_advisory: bool,
    pub(crate) preds: Vec<EarlyPredicate>,
}

#[derive(Clone, Debug)]
pub(crate) struct GoosePushedAggPlan {
    /// Specs with `output_slot` / `left_slot` / `right_slot` mapped to `local_col`
    /// (`0..needed_cols.len()`).
    pub(crate) aggs: Vec<goose_vector::ScanAggSpec>,
    /// Per-agg sub-column projection (`Full`, `ByteLen`, or `CharLen`), parallel to `aggs`.
    pub(crate) projections: Vec<goose_ir::ColumnProjection>,
    pub(crate) partial_schema: Arc<Schema>,
}

#[derive(Clone, Debug)]
pub struct GooseMorsel {
    pub(crate) source_ctx: Arc<GooseMorselSourceCtx>,
    pub(crate) location: String,
    pub(crate) file: Arc<GooseFileView>,
    pub(crate) stripe_idx: usize,
    pub stripe_id: u64,
    pub(crate) stripe_row_offset: u64,
    pub(crate) delete_positions: Option<Arc<dyn crate::RowDeleteMask>>,
    /// Full row count of the backing stripe (used for page-index validation).
    pub(crate) num_rows: usize,
    /// Estimated rows owned by this morsel (equal to `num_rows` unless split by `page_range`).
    pub(crate) estimated_rows: usize,
    /// Optional sub-stripe `[start_page, end_page)` range for page-level parallel morsel
    /// splitting.
    pub(crate) page_range: Option<(usize, usize)>,
    /// Refcounted shared metadata + prefetch ticket lease across derived morsel clones.
    pub(crate) lease: Arc<GooseMorselLease>,
    pub(crate) estimated_bytes: u64,
    pub(crate) needed_cols: Vec<usize>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) stages: Vec<GooseFilterStage>,
    pub(crate) filter_feedback: Option<Arc<crate::table_source::AdaptiveFilterFeedback>>,
    pub(crate) projection: Vec<usize>,
    /// Per-output-slot sub-column projection. Empty when every output slot is `Full`.
    pub(crate) output_projections: Vec<goose_ir::ColumnProjection>,
    pub(crate) output_schema: Arc<Schema>,
    /// Per-`local_col` flag opting `Decimal(1..=18, _)` output decoding into 64-bit
    /// `FlatVector::Int64`.
    pub(crate) narrow_decimal_cols: Vec<bool>,
    /// Optional compressed-domain pushed morsel aggregate specification.
    pub(crate) pushed_agg: Option<Arc<GoosePushedAggPlan>>,
}

impl GooseMorsel {
    #[inline]
    pub(crate) fn output_projection(&self, out_slot: usize) -> goose_ir::ColumnProjection {
        self.output_projections
            .get(out_slot)
            .copied()
            .unwrap_or(goose_ir::ColumnProjection::Full)
    }

    #[inline]
    pub(crate) fn has_sub_columns(&self) -> bool {
        !self.output_projections.is_empty()
            || self
                .stages
                .iter()
                .any(|st| st.projection != goose_ir::ColumnProjection::Full)
    }

    pub(crate) fn col_is_active(&self, local_col: usize) -> bool {
        self.active_output_local_cols().contains(&local_col)
            || self.stages.iter().any(|st| st.local_col == local_col)
    }

    /// Returns `true` when `local_col` needs full payload pages/sidecars for any projected output
    /// slot or filter stage that cannot be answered from `VarlenOffsets` alone.
    pub(crate) fn col_needs_payload(&self, local_col: usize, has_offsets: bool) -> bool {
        if let Some(plan) = &self.pushed_agg {
            for (agg, &proj) in plan.aggs.iter().zip(&plan.projections) {
                match agg.op {
                    goose_vector::ScanAggOp::CountStar => {}
                    goose_vector::ScanAggOp::CountCol { output_slot }
                    | goose_vector::ScanAggOp::SumCol { output_slot }
                    | goose_vector::ScanAggOp::MinCol { output_slot }
                    | goose_vector::ScanAggOp::MaxCol { output_slot }
                        if output_slot == local_col =>
                    {
                        if proj == goose_ir::ColumnProjection::Full || !has_offsets {
                            return true;
                        }
                    }
                    goose_vector::ScanAggOp::SumAdjustedProduct {
                        left_slot,
                        right_slot,
                        ..
                    } if left_slot == local_col || right_slot == local_col => return true,
                    _ => {}
                }
            }
        } else {
            for (slot, &lc) in self.projection.iter().enumerate() {
                if lc == local_col {
                    let proj = self.output_projection(slot);
                    if proj == goose_ir::ColumnProjection::Full || !has_offsets {
                        return true;
                    }
                }
            }
        }
        for st in &self.stages {
            if st.local_col == local_col {
                if st.projection == goose_ir::ColumnProjection::Full {
                    if !has_offsets
                        || !crate::goose_db::paged::predicates_supported_by_offsets(
                            &st.preds,
                            &self.schema.field(local_col).data_type,
                        )
                    {
                        return true;
                    }
                } else if !has_offsets {
                    return true;
                }
            }
        }
        false
    }

    /// Returns `true` when `local_col` is active and can be served purely from `VarlenOffsets`
    /// plus `PageIndex` with zero payload, dictionary, FSST, or Zstd-dictionary I/O.
    pub(crate) fn is_col_offsets_only(&self, local_col: usize, has_offsets: bool) -> bool {
        has_offsets && self.col_is_active(local_col) && !self.col_needs_payload(local_col, true)
    }

    /// Returns `true` when every active output and filter reference to `local_col` requests
    /// `ColumnProjection::IsValid` only.
    pub(crate) fn is_col_is_valid_only(&self, local_col: usize) -> bool {
        if self.pushed_agg.is_some() || !self.col_is_active(local_col) {
            return false;
        }
        let outs_ok = self
            .projection
            .iter()
            .enumerate()
            .filter(|&(_, &lc)| lc == local_col)
            .all(|(slot, _)| self.output_projection(slot) == goose_ir::ColumnProjection::IsValid);
        let stages_ok = self
            .stages
            .iter()
            .filter(|st| st.local_col == local_col)
            .all(|st| st.projection == goose_ir::ColumnProjection::IsValid);
        outs_ok && stages_ok
    }

    #[inline]
    pub fn shared_meta(&self) -> Option<&Arc<SharedStripeMeta>> {
        self.lease.shared_meta.as_ref()
    }

    #[inline]
    pub(crate) fn prefetch(&self) -> Option<&Arc<PrefetchMorselTicket>> {
        self.lease.prefetch.get()
    }

    pub(crate) fn release_resources(&self) {
        self.lease.release();
    }

    #[inline]
    pub(crate) fn is_instant_count_star(&self) -> bool {
        self.stages.is_empty()
            && self.page_range.is_none()
            && self.pushed_agg.as_ref().is_some_and(|p| {
                p.aggs
                    .iter()
                    .all(|a| matches!(a.op, goose_vector::ScanAggOp::CountStar))
            })
    }

    /// Returns `true` when every pushed aggregate on this unfiltered, delete-free morsel is
    /// answered directly from cached `PGI1` page metadata with zero offsets/dict/payload I/O.
    pub(crate) fn is_metadata_only_pushed_agg(&self) -> bool {
        if !self.stages.is_empty() || self.delete_positions.is_some() {
            return false;
        }
        let Some(plan) = &self.pushed_agg else {
            return false;
        };
        let Ok(sv) = self.file.stripe(self.stripe_idx) else {
            return false;
        };
        for lc in self.active_output_local_cols() {
            let Some(&orig_col) = self.needed_cols.get(lc) else {
                return false;
            };
            let Ok(cv) = sv.column(orig_col) else {
                return false;
            };
            let Ok(p) = cv.paged_meta() else {
                return false;
            };
            let Ok(Some(idx_bytes)) = self.file.cached_page_index_bytes(&p.page_index) else {
                return false;
            };
            let Ok(idx) =
                crate::goose_db::paged::PageIndex::decode(&idx_bytes, p.page_count, p.data_len)
            else {
                return false;
            };
            let (ps, pe) = match self.page_range {
                Some((s, e)) => (s.min(idx.pages.len()), e.min(idx.pages.len())),
                None => (0, idx.pages.len()),
            };
            if idx.pages[ps..pe]
                .iter()
                .any(|page| crate::goose_db::scan::cursor::aggregate::needs_payload(plan, lc, page))
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn active_output_local_cols(&self) -> Vec<usize> {
        let mut out = Vec::new();
        let mut push = |lc: usize| {
            if !out.contains(&lc) {
                out.push(lc);
            }
        };
        if let Some(plan) = &self.pushed_agg {
            for agg in &plan.aggs {
                match agg.op {
                    goose_vector::ScanAggOp::CountStar => {}
                    goose_vector::ScanAggOp::CountCol { output_slot }
                    | goose_vector::ScanAggOp::SumCol { output_slot }
                    | goose_vector::ScanAggOp::MinCol { output_slot }
                    | goose_vector::ScanAggOp::MaxCol { output_slot } => push(output_slot),
                    goose_vector::ScanAggOp::SumAdjustedProduct {
                        left_slot,
                        right_slot,
                        ..
                    } => {
                        push(left_slot);
                        push(right_slot);
                    }
                }
            }
        } else {
            for &lc in &self.projection {
                push(lc);
            }
        }
        out
    }
}

/// Attaches a file-level Iceberg position-delete / Puffin DV bitmap to a `.goose` morsel.
pub fn with_goose_delete_positions(
    morsel: &IoMorsel,
    delete_positions: Arc<dyn crate::RowDeleteMask>,
) -> Option<IoMorsel> {
    let gm = morsel.downcast_custom::<GooseMorsel>()?;
    let mut next = gm.clone();
    next.delete_positions = Some(delete_positions);
    Some(IoMorsel::custom(next))
}

impl CustomMorsel for GooseMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        self.estimated_rows
    }
    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(self.estimated_bytes)
    }
    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.estimated_bytes)
    }
    fn io_state(&self) -> goose_vector::MorselIoState {
        if self.is_instant_count_star() {
            return goose_vector::MorselIoState::Ready;
        }
        match self
            .prefetch()
            .and_then(|t| PrefetchMorselTicket::pending_io_signal(t.as_ref()))
        {
            Some(sig) => goose_vector::MorselIoState::Pending(Some(sig)),
            None => goose_vector::MorselIoState::Ready,
        }
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.location)
    }
    fn locality_offset(&self) -> u64 {
        self.page_range.map_or(0, |(s, _)| s as u64)
    }
    fn locality_sub_id(&self) -> u64 {
        self.stripe_id
    }

    fn with_narrow_decimal_outputs(&self, output_slots: &[usize]) -> Option<Arc<dyn CustomMorsel>> {
        if self.pushed_agg.is_some() {
            return None;
        }
        let sv = self.file.stripe(self.stripe_idx).ok()?;
        let mut narrow = self.narrow_decimal_cols.clone();
        if narrow.len() != self.needed_cols.len() {
            narrow.resize(self.needed_cols.len(), false);
        }
        let mut changed = false;
        for &out_slot in output_slots {
            if self.output_projection(out_slot) != goose_ir::ColumnProjection::Full {
                continue;
            }
            let Some(&local_col) = self.projection.get(out_slot) else {
                continue;
            };
            let dt = &self.schema.field(local_col).data_type;
            let orig_col = self.needed_cols[local_col];
            let is_phys_narrow = sv
                .column(orig_col)
                .and_then(|c| c.paged_meta())
                .is_ok_and(|p| p.is_narrow_decimal(dt));
            if is_phys_narrow && !narrow[local_col] {
                narrow[local_col] = true;
                changed = true;
            }
        }
        if !changed {
            return None;
        }
        let mut next = self.clone();
        next.narrow_decimal_cols = narrow;
        Some(Arc::new(next))
    }

    fn with_pushed_aggregates(
        &self,
        aggs: &[goose_vector::ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        if aggs.is_empty() {
            return None;
        }
        let sv = self.file.stripe(self.stripe_idx).ok()?;
        let check_col = |local_col: usize| -> bool {
            let dt = &self.schema.field(local_col).data_type;
            if matches!(dt, goose_ir::DataType::Decimal(..)) {
                let orig = self.needed_cols[local_col];
                sv.column(orig)
                    .and_then(|c| c.paged_meta())
                    .is_ok_and(|p| p.is_narrow_decimal(dt))
            } else {
                true
            }
        };
        let mut mapped = Vec::with_capacity(aggs.len());
        let mut projections = Vec::with_capacity(aggs.len());
        for spec in aggs {
            let (op, proj) = match spec.op {
                goose_vector::ScanAggOp::CountStar => (
                    goose_vector::ScanAggOp::CountStar,
                    goose_ir::ColumnProjection::Full,
                ),
                goose_vector::ScanAggOp::CountCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    let proj = self.output_projection(output_slot);
                    if !matches!(
                        proj,
                        goose_ir::ColumnProjection::Full
                            | goose_ir::ColumnProjection::ByteLen
                            | goose_ir::ColumnProjection::CharLen
                    ) {
                        return None;
                    }
                    (goose_vector::ScanAggOp::CountCol { output_slot: lc }, proj)
                }
                goose_vector::ScanAggOp::SumCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    let proj = self.output_projection(output_slot);
                    if proj != goose_ir::ColumnProjection::Full || !check_col(lc) {
                        return None;
                    }
                    (goose_vector::ScanAggOp::SumCol { output_slot: lc }, proj)
                }
                goose_vector::ScanAggOp::MinCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    let proj = self.output_projection(output_slot);
                    match proj {
                        goose_ir::ColumnProjection::Full => {
                            if !check_col(lc) {
                                return None;
                            }
                        }
                        goose_ir::ColumnProjection::ByteLen
                        | goose_ir::ColumnProjection::CharLen => {
                            if !matches!(
                                spec.state_kind,
                                goose_vector::ScanAggStateKind::MinMaxScalar {
                                    output_type: goose_ir::DataType::Int32
                                }
                            ) {
                                return None;
                            }
                        }
                        goose_ir::ColumnProjection::IsValid => return None,
                    }
                    (goose_vector::ScanAggOp::MinCol { output_slot: lc }, proj)
                }
                goose_vector::ScanAggOp::MaxCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    let proj = self.output_projection(output_slot);
                    match proj {
                        goose_ir::ColumnProjection::Full => {
                            if !check_col(lc) {
                                return None;
                            }
                        }
                        goose_ir::ColumnProjection::ByteLen
                        | goose_ir::ColumnProjection::CharLen => {
                            if !matches!(
                                spec.state_kind,
                                goose_vector::ScanAggStateKind::MinMaxScalar {
                                    output_type: goose_ir::DataType::Int32
                                }
                            ) {
                                return None;
                            }
                        }
                        goose_ir::ColumnProjection::IsValid => return None,
                    }
                    (goose_vector::ScanAggOp::MaxCol { output_slot: lc }, proj)
                }
                goose_vector::ScanAggOp::SumAdjustedProduct {
                    left_slot,
                    right_slot,
                    right_adj,
                } => {
                    if self.output_projection(left_slot) != goose_ir::ColumnProjection::Full
                        || self.output_projection(right_slot) != goose_ir::ColumnProjection::Full
                    {
                        return None;
                    }
                    let llc = *self.projection.get(left_slot)?;
                    let rlc = *self.projection.get(right_slot)?;
                    if !check_col(llc) || !check_col(rlc) {
                        return None;
                    }
                    (
                        goose_vector::ScanAggOp::SumAdjustedProduct {
                            left_slot: llc,
                            right_slot: rlc,
                            right_adj,
                        },
                        goose_ir::ColumnProjection::Full,
                    )
                }
            };
            mapped.push(goose_vector::ScanAggSpec {
                op,
                state_kind: spec.state_kind.clone(),
            });
            projections.push(proj);
        }
        let mut next = self.clone();
        next.output_schema = Arc::clone(&partial_schema);
        next.pushed_agg = Some(Arc::new(GoosePushedAggPlan {
            aggs: mapped,
            projections,
            partial_schema,
        }));
        if next.is_instant_count_star() || next.is_metadata_only_pushed_agg() {
            self.lease.release();
            next.lease = GooseMorselLease::new(None, None);
        }
        Some(Arc::new(next))
    }
}

impl GooseTableSource {
    /// The settings persisted in the file footer.
    pub fn write_options(&self) -> &GooseWriteOptions {
        &self.write_options
    }

    /// Configures remote object-store async prefetch concurrency, lookahead window, and byte cap.
    pub fn with_scan_options(mut self, scan_options: ObjectStoreScanOptions) -> Self {
        self.scan_options = scan_options;
        self
    }

    /// Returns the active remote object-store scan options.
    pub fn scan_options(&self) -> &ObjectStoreScanOptions {
        &self.scan_options
    }

    pub(crate) fn coalesce_gap_for(&self, reader: &LocationReader, split_morsel: bool) -> u64 {
        match reader {
            LocationReader::Remote(_) => self.scan_options.coalesce.max_gap_bytes as u64,
            LocationReader::Local(_) => {
                if split_morsel {
                    0
                } else {
                    64 << 10
                }
            }
        }
    }

    /// Cumulative page-pruning and bytes-read counters observed during scans on this source.
    pub fn scan_metrics(&self) -> GooseScanMetrics {
        self.scan_metrics.snapshot()
    }

    /// Fetches ascending `row_ids` for projected column indices `cols` across the files of this
    /// table source using 4 KiB-coalesced sub-page reads (`PageCodec::None`) with full-page
    /// inflate fallback when `PageCodec != None`.
    pub fn fetch_rows(
        &self,
        row_ids: &[u64],
        cols: &[usize],
    ) -> Result<goose_vector::RowVector, IoError> {
        let (batch, _) = self.fetch_rows_with_bytes(row_ids, cols)?;
        Ok(batch)
    }

    /// Like [`Self::fetch_rows`], additionally returning total physical bytes read.
    pub fn fetch_rows_with_bytes(
        &self,
        row_ids: &[u64],
        cols: &[usize],
    ) -> Result<(goose_vector::RowVector, u64), IoError> {
        let out_schema = Arc::new(self.schema.project(cols).map_err(IoError::from)?);
        if row_ids.is_empty() {
            let empty_cols = out_schema
                .fields
                .iter()
                .map(|f| goose_vector::Vector::new_null(f.data_type.clone(), 0))
                .collect();
            let batch = goose_vector::RowVector::new_with_rows(out_schema, empty_cols, 0)
                .map_err(IoError::from_vector)?;
            return Ok((batch, 0));
        }
        let file_rows: Vec<u64> = self.files.iter().map(|f| f.file.total_rows).collect();
        let file_groups =
            goose_format::paged::resolve_stripe_rows(row_ids, &file_rows).into_io()?;
        let mut batches = Vec::with_capacity(file_groups.len());
        let mut total_bytes = 0u64;
        for fg in file_groups {
            let opened = &self.files[fg.stripe_idx];
            let local_ids: Vec<u64> = fg.items.iter().map(|it| u64::from(it.local_row)).collect();
            let (batch, bytes) = fetch_rows::fetch_rows_with_stats(
                &opened.reader,
                &opened.location,
                &opened.file,
                &local_ids,
                cols,
            )?;
            total_bytes = total_bytes.saturating_add(bytes);
            batches.push(batch);
        }
        let batch = if batches.len() == 1 {
            batches.pop().unwrap()
        } else {
            let mut out_cols = Vec::with_capacity(cols.len());
            for (c, field) in out_schema.fields.iter().enumerate() {
                let parts: Vec<&goose_vector::Vector> =
                    batches.iter().map(|b| &b.columns[c]).collect();
                out_cols.push(
                    goose_vector::Vector::concat(&field.data_type, &parts)
                        .map_err(IoError::from_vector)?,
                );
            }
            goose_vector::RowVector::new_with_rows(out_schema, out_cols, row_ids.len())
                .map_err(IoError::from_vector)?
        };
        Ok((batch, total_bytes))
    }

    pub(crate) fn total_stripes(&self) -> usize {
        self.files.iter().map(|f| f.file.num_stripes()).sum()
    }

    pub(crate) fn locate_global_stripe(
        &self,
        global_idx: usize,
    ) -> Option<(&GooseOpenedFile, usize)> {
        let mut rem = global_idx;
        for f in &self.files {
            let n = f.file.num_stripes();
            if rem < n {
                return Some((f, rem));
            }
            rem -= n;
        }
        None
    }

    pub(crate) fn stripe_at(&self, global_idx: usize) -> Result<catalog::StripeView<'_>, IoError> {
        let (f, local_idx) = self
            .locate_global_stripe(global_idx)
            .ok_or_else(|| IoError::data_corruption("Goose stripe index out of range"))?;
        f.file.stripe(local_idx)
    }

    pub(crate) fn from_stage(
        name: &str,
        schema: &Schema,
        scan: GooseStageScan,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        // Every file may have been pruned before the stage was sent.
        if scan.files.is_empty() && scan.pre_pruned == 0 {
            exn::bail!(IoError::data_corruption("Empty Goose stage scan"));
        }
        let opened = open_stage_files(&scan.files, schema, &credentials)?;
        let mut keys = Vec::with_capacity(scan.files.len());
        let mut files = Vec::with_capacity(scan.files.len());
        let mut total_rows = 0u64;
        let mut total_storage_bytes = 0u64;
        let mut column_summaries = vec![MergedColumnSummary::default(); schema.len()];

        for (entry, (reader, view)) in scan.files.into_iter().zip(opened) {
            total_rows = total_rows.saturating_add(view.total_rows);
            total_storage_bytes = total_storage_bytes.saturating_add(view.total_storage_bytes);
            if view.column_summaries.len() == schema.len() {
                for (dst, src) in column_summaries.iter_mut().zip(&view.column_summaries) {
                    dst.merge_from(src);
                }
            }
            keys.push(entry.location.clone());
            files.push(GooseOpenedFile {
                location: entry.location,
                data_end: entry.data_end,
                file: view,
                reader,
            });
        }
        let col_count = schema.len();
        Ok(Self {
            host: crate::object_store::default_host(),
            name: name.to_owned(),
            keys,
            files,
            pre_pruned: scan.pre_pruned,
            schema: schema.clone(),
            total_rows,
            total_storage_bytes,
            column_summaries,
            write_options: GooseWriteOptions::default(),
            scan_options: ObjectStoreScanOptions::default(),
            credentials,
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        })
    }

    fn prune(&self, stripe: catalog::StripeView<'_>, filters: &[Expr]) -> Result<bool, IoError> {
        if filters.is_empty() {
            return Ok(false);
        }
        let mut stats = Vec::with_capacity(self.schema.len());
        for i in 0..self.schema.len() {
            stats.push(Some(
                stripe
                    .column(i)
                    .into_io()?
                    .stats(&self.schema.field(i).data_type)?,
            ));
        }
        Ok(can_prune_with_filters(filters, &self.schema, &stats))
    }

    /// Describes this scan for a worker, naming the stripes `filters` keep in each file.
    /// Files without one are left out.
    fn stage_scan(&self, filters: &[Expr]) -> Result<GooseStageScan, IoError> {
        let mut pre_pruned = self.pre_pruned;
        let mut files = Vec::with_capacity(self.files.len());
        for f in &self.files {
            let num_stripes = f.file.num_stripes();
            let mut stripes = None;
            if !filters.is_empty() {
                let mut kept: Vec<(u32, u32)> = Vec::new();
                for idx in 0..num_stripes {
                    if self.prune(f.file.stripe(idx)?, filters)? {
                        continue;
                    }
                    let idx = idx as u32;
                    match kept.last_mut() {
                        Some((_, end)) if *end == idx => *end += 1,
                        _ => kept.push((idx, idx + 1)),
                    }
                }
                limit_stripe_ranges(&mut kept);
                let covered: usize = kept
                    .iter()
                    .map(|&(start, end)| (end - start) as usize)
                    .sum();
                pre_pruned += num_stripes - covered;
                if covered == 0 && num_stripes > 0 {
                    continue;
                }
                stripes = (covered < num_stripes).then_some(kept);
            }
            files.push(GooseStageFileEntry {
                location: f.location.clone(),
                file_len: f.file.file_len,
                data_end: f.data_end,
                footer_crc32: f.file.trailer.footer_crc32,
                stripes,
            });
        }
        Ok(GooseStageScan { pre_pruned, files })
    }
}

/// Returns the speculative prefetch ticket carried by a remote `.goose` morsel, if any.
pub fn goose_prefetch_ticket(morsel: &IoMorsel) -> Option<&Arc<PrefetchMorselTicket>> {
    morsel
        .downcast_custom::<GooseMorsel>()
        .and_then(GooseMorsel::prefetch)
}

/// Files whose footers one stage opens at once.
const STAGE_FOOTER_OPENS_IN_FLIGHT: usize = 16;

/// Opens the files of a stage scan with the footers and stripes it names.
fn open_stage_files(
    entries: &[GooseStageFileEntry],
    schema: &Schema,
    credentials: &StorageCredentials,
) -> Result<Vec<(LocationReader, Arc<GooseFileView>)>, IoError> {
    crate::parquet_reader::metadata::try_map(
        entries,
        STAGE_FOOTER_OPENS_IN_FLIGHT,
        || (),
        |entry, ()| {
            let (reader, len) = LocationReader::open(&entry.location, credentials.clone())?;
            if len.is_some_and(|len| len != entry.file_len) {
                exn::bail!(IoError::cas_conflict(
                    "Goose file changed after its scan was planned"
                ));
            }
            let mut view = reader.read_pinned_file_view(
                &entry.location,
                entry.file_len,
                entry.data_end,
                entry.footer_crc32,
            )?;
            if !view.ir_schema.same_layout(schema) {
                exn::bail!(IoError::data_corruption(
                    "Goose stage footer schema does not match planned schema"
                ));
            }
            if let Some(stripes) = &entry.stripes {
                view = Arc::new(view.select_stripes(stripes)?);
            }
            Ok((reader, view))
        },
    )
}
