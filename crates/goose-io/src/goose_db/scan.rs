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

pub(crate) mod coalesce;
pub(crate) mod cursor;
use goose_ir::BinaryOp;
use goose_ir::ScalarValue;
pub(crate) mod length_plan;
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
use goose_ir::LengthKind;
use goose_ir::Schema;
use goose_vector::CustomMorsel;
use goose_vector::IoMorsel;
use serde::Deserialize;
use serde::Serialize;

pub(crate) use self::local_uring::open_goose_morsel_cursor_with_driver;
pub(crate) use self::local_uring::prefetch_goose_morsel;
pub(crate) use self::local_uring::read_goose_morsel_streaming_with_driver;
pub(crate) use self::planning::GooseScanPlanInput;
pub(crate) use self::planning::StripePlanContext;
use super::GooseFileView;
use super::catalog;
use super::catalog::MergedColumnSummary;
use super::fsst::FsstTable;
use super::paged::PageDecodeScratch;
use super::paged::PageIndex;
use super::paged::SharedDict;
use super::paged::StripeDecomp;
use super::root::LocationReader;
use super::stripe::BlockSpan;
use super::write::GooseWriteOptions;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;

/// One file of a stage scan. A worker reads the footer itself, so the descriptor stays small
/// however many stripes the file holds.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GooseStageFileEntry {
    pub(super) location: String,
    pub(super) file_len: u64,
    /// Where the file's data ends and its footer begins.
    pub(super) data_end: u64,
    /// Checksum of the footer the scan was planned from.
    pub(super) footer_crc32: u32,
    /// Half-open ranges of the stripes to scan, at most [`MAX_STAGE_STRIPE_RANGES`]. Absent
    /// when the scan covers every stripe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) stripes: Option<Vec<(u32, u32)>>,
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
    pub(super) pre_pruned: usize,
    pub(super) files: Vec<GooseStageFileEntry>,
}

#[derive(Clone)]
pub(super) struct GooseOpenedFile {
    pub(super) location: String,
    pub(super) data_end: u64,
    pub(super) file: Arc<GooseFileView>,
    pub(super) reader: LocationReader,
}

/// Observed runtime page-pruning and I/O counters for a `GooseTableSource`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GooseScanMetrics {
    pub total_pages: u64,
    pub pruned_pages: u64,
    pub bytes_read: u64,
}

#[derive(Default)]
pub(super) struct GooseScanCounters {
    total_pages: AtomicU64,
    pruned_pages: AtomicU64,
    bytes_read: AtomicU64,
}

impl GooseScanCounters {
    fn snapshot(&self) -> GooseScanMetrics {
        GooseScanMetrics {
            total_pages: self.total_pages.load(Ordering::Relaxed),
            pruned_pages: self.pruned_pages.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct CachedNdv {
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

/// Native table scan over one or more immutable single-table `.goose` v3 files.
pub struct GooseTableSource {
    pub(super) name: String,
    pub(super) keys: Vec<String>,
    pub(super) files: Vec<GooseOpenedFile>,
    pub(super) pre_pruned: usize,
    pub(super) schema: Schema,
    pub(super) total_rows: u64,
    pub(super) total_storage_bytes: u64,
    pub(super) column_summaries: Vec<MergedColumnSummary>,
    pub(super) write_options: GooseWriteOptions,
    pub(super) scan_options: ObjectStoreScanOptions,
    pub(super) credentials: StorageCredentials,
    pub(super) scan_metrics: Arc<GooseScanCounters>,
    pub(super) stats_cache: Vec<OnceLock<Option<goose_ir::ColumnStatistics>>>,
    pub(super) ndv_cache: Vec<OnceLock<Option<CachedNdv>>>,
    pub(super) sorted_bounds_cache: Vec<OnceLock<Option<SortedStripeBounds>>>,
}

/// Immutable per-column stripe metadata (`PGI1` page index, dictionary, FSST table, and raw
/// Zstd dictionary bytes) shared across sub-stripe morsels of the same split stripe so each
/// split stripe reads and decodes its metadata exactly once.
pub struct SharedColMeta {
    pub(super) index: PageIndex,
    pub dict: Option<SharedDict>,
    pub(super) fsst: Option<Arc<FsstTable>>,
    pub(super) raw_zdict: Option<Bytes>,
    pub(super) narrow_decimal_i64: bool,
    /// Optional whole-column data slice prefetched once on unfiltered sub-stripe scans so all
    /// morsels of a split stripe share a single coalesced I/O without per-morsel syscalls.
    pub prefetched_data: Option<Bytes>,
    /// The chunk's page-level dictionary bitmap, verified against its checksum. Loaded with the
    /// rest of this metadata only for a column filtered by predicates that reject NULL (see
    /// `prefetch::wanted_page_dict_mask`).
    pub(super) page_dict_masks: Option<Bytes>,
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
    pub(super) reader: LocationReader,
    pub(super) scan_options: ObjectStoreScanOptions,
    pub(super) scan_metrics: Arc<GooseScanCounters>,
    pub(super) scratch_pool: Arc<parking_lot::Mutex<Vec<(PageDecodeScratch, StripeDecomp)>>>,
}

impl std::fmt::Debug for GooseMorselSourceCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GooseMorselSourceCtx")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) struct GooseMorselLease {
    pub(super) shared_meta: Option<Arc<SharedStripeMeta>>,
    prefetch: std::sync::OnceLock<Arc<PrefetchMorselTicket>>,
    released: AtomicBool,
}

impl GooseMorselLease {
    pub(super) fn new(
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

    pub(super) fn attach_prefetch(&self, ticket: Arc<PrefetchMorselTicket>) {
        let _ = self.prefetch.set(ticket);
        if self.released.load(Ordering::SeqCst)
            && let Some(ticket) = self.prefetch.get()
        {
            ticket.release();
        }
    }

    pub(super) fn release(&self) {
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
pub(super) struct GooseFilterStage {
    pub(super) local_col: usize,
    pub(super) orig_col: usize,
    pub(super) est_selectivity: f64,
    pub(super) is_unprojected_advisory: bool,
    pub(super) preds: Vec<EarlyPredicate>,
}

#[derive(Clone, Debug)]
pub(super) struct GoosePushedAggPlan {
    /// Specs with `output_slot` / `left_slot` / `right_slot` mapped to `local_col`
    /// (`0..needed_cols.len()`).
    pub(super) aggs: Vec<goose_vector::ScanAggSpec>,
    pub(super) partial_schema: Arc<Schema>,
}

/// One virtual length output of a [`GooseMorsel`].
#[derive(Clone, Debug)]
pub(super) struct LengthOutput {
    pub(super) kind: LengthKind,
    /// Span of the chunk's length region, or `None` when this chunk has no sidecar.
    pub(super) span: Option<BlockSpan>,
    /// Local column (index into `needed_cols`) decoded as a fallback when `span` is `None`.
    pub(super) fallback_local_col: Option<usize>,
    pub(super) nullable: bool,
}

#[derive(Clone, Debug)]
pub struct GooseMorsel {
    pub(super) source_ctx: Arc<GooseMorselSourceCtx>,
    pub(super) location: String,
    pub(super) file: Arc<GooseFileView>,
    pub(super) stripe_idx: usize,
    pub stripe_id: u64,
    pub(super) stripe_row_offset: u64,
    pub(super) delete_positions: Option<Arc<roaring::RoaringTreemap>>,
    /// Full row count of the backing stripe (used for page-index validation).
    pub(super) num_rows: usize,
    /// Estimated rows owned by this morsel (equal to `num_rows` unless split by `page_range`).
    pub(super) estimated_rows: usize,
    /// Optional sub-stripe `[start_page, end_page)` range for page-level parallel morsel
    /// splitting.
    pub(super) page_range: Option<(usize, usize)>,
    /// Refcounted shared metadata + prefetch ticket lease across derived morsel clones.
    pub(super) lease: Arc<GooseMorselLease>,
    pub(super) estimated_bytes: u64,
    pub(super) needed_cols: Vec<usize>,
    pub(super) schema: Arc<Schema>,
    pub(super) stages: Vec<GooseFilterStage>,
    pub(super) filter_feedback: Option<Arc<crate::table_source::AdaptiveFilterFeedback>>,
    pub(super) projection: Vec<usize>,
    pub(super) output_schema: Arc<Schema>,
    /// Per-`local_col` flag opting `Decimal(1..=18, _)` output decoding into 64-bit
    /// `FlatVector::Int64`.
    pub(super) narrow_decimal_cols: Vec<bool>,
    /// Optional compressed-domain pushed morsel aggregate specification.
    pub(super) pushed_agg: Option<Arc<GoosePushedAggPlan>>,
    /// Virtual length columns appended after the raw projected columns.
    pub(super) length_outputs: Vec<LengthOutput>,
}

impl GooseMorsel {
    #[inline]
    pub fn shared_meta(&self) -> Option<&Arc<SharedStripeMeta>> {
        self.lease.shared_meta.as_ref()
    }

    #[inline]
    pub(super) fn prefetch(&self) -> Option<&Arc<PrefetchMorselTicket>> {
        self.lease.prefetch.get()
    }

    pub(super) fn release_resources(&self) {
        self.lease.release();
    }

    #[inline]
    pub(super) fn is_instant_count_star(&self) -> bool {
        self.stages.is_empty()
            && self.page_range.is_none()
            && self.length_outputs.is_empty()
            && self.pushed_agg.as_ref().is_some_and(|p| {
                p.aggs
                    .iter()
                    .all(|a| matches!(a.op, goose_vector::ScanAggOp::CountStar))
            })
    }

    pub(super) fn active_output_local_cols(&self) -> Vec<usize> {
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
        for out in &self.length_outputs {
            if let Some(lc) = out.fallback_local_col {
                push(lc);
            }
        }
        out
    }
}

/// Attaches a file-level Iceberg position-delete / Puffin DV bitmap to a `.goose` morsel.
pub fn with_goose_delete_positions(
    morsel: &IoMorsel,
    delete_positions: Arc<roaring::RoaringTreemap>,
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
        if aggs.is_empty() || !self.length_outputs.is_empty() {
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
        for spec in aggs {
            let op = match spec.op {
                goose_vector::ScanAggOp::CountStar => goose_vector::ScanAggOp::CountStar,
                goose_vector::ScanAggOp::CountCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    goose_vector::ScanAggOp::CountCol { output_slot: lc }
                }
                goose_vector::ScanAggOp::SumCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    if !check_col(lc) {
                        return None;
                    }
                    goose_vector::ScanAggOp::SumCol { output_slot: lc }
                }
                goose_vector::ScanAggOp::MinCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    if !check_col(lc) {
                        return None;
                    }
                    goose_vector::ScanAggOp::MinCol { output_slot: lc }
                }
                goose_vector::ScanAggOp::MaxCol { output_slot } => {
                    let lc = *self.projection.get(output_slot)?;
                    if !check_col(lc) {
                        return None;
                    }
                    goose_vector::ScanAggOp::MaxCol { output_slot: lc }
                }
                goose_vector::ScanAggOp::SumAdjustedProduct {
                    left_slot,
                    right_slot,
                    right_adj,
                } => {
                    let llc = *self.projection.get(left_slot)?;
                    let rlc = *self.projection.get(right_slot)?;
                    if !check_col(llc) || !check_col(rlc) {
                        return None;
                    }
                    goose_vector::ScanAggOp::SumAdjustedProduct {
                        left_slot: llc,
                        right_slot: rlc,
                        right_adj,
                    }
                }
            };
            mapped.push(goose_vector::ScanAggSpec {
                op,
                state_kind: spec.state_kind.clone(),
            });
        }
        let mut next = self.clone();
        next.output_schema = Arc::clone(&partial_schema);
        next.pushed_agg = Some(Arc::new(GoosePushedAggPlan {
            aggs: mapped,
            partial_schema,
        }));
        if next.is_instant_count_star() {
            next.lease.release();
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

    pub(super) fn coalesce_gap_for(&self, reader: &LocationReader, split_morsel: bool) -> u64 {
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

    pub(crate) fn total_stripes(&self) -> usize {
        self.files.iter().map(|f| f.file.num_stripes()).sum()
    }

    pub(super) fn locate_global_stripe(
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
                stripe.column(i)?.stats(&self.schema.field(i).data_type)?,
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
