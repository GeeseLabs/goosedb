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

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
pub use goose_vector::CustomMorsel;
pub use goose_vector::IoMorsel;
use goose_vector::IoSignalWaker;
use goose_vector::IoWakeSignal;
pub use goose_vector::MemoryMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
pub use goose_vector::ScanPlanRequest;
pub use goose_vector::ScanPlanStats;
use goose_vector::SelectivityVector;
pub use goose_vector::SinkCommitInfo;
pub use goose_vector::SinkDriverWriter;
pub use goose_vector::SinkRuntime;
pub use goose_vector::TableSource;
pub use goose_vector::WireGrantEntry;
pub use goose_vector::WorkerStorageProvider;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::basic::SortOrder;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
/// Row-position bitmap abstraction for Parquet scans with position deletes.
///
/// Lakehouse layers (such as Iceberg v2/v3 position deletes and Puffin deletion vectors)
/// implement this trait over `RoaringTreemap` without coupling `goose-io` to `roaring`.
pub trait RowDeleteMask: fmt::Debug + Send + Sync {
    fn is_empty(&self) -> bool;
    fn contains(&self, row: u64) -> bool;
    fn range_cardinality(&self, start: u64, end_exclusive: u64) -> u64;
    fn range_cardinality_from(&self, start: u64) -> u64;

    /// Returns a 64-lane liveness mask where bit `i` (`0..num_rows.min(64)`) is 1 iff row
    /// `start_row + i` is NOT deleted. Fast-paths zero-delete and fully-deleted tiles in O(1).
    fn tile_live_mask(&self, start_row: u64, num_rows: usize) -> u64 {
        let len = num_rows.min(64);
        if len == 0 {
            return 0;
        }
        let full = if len == 64 {
            u64::MAX
        } else {
            (1u64 << len) - 1
        };
        if self.is_empty() {
            return full;
        }
        let del = self.range_cardinality(start_row, start_row.saturating_add(len as u64));
        if del == 0 {
            return full;
        }
        if del >= len as u64 {
            return 0;
        }
        let mut live = 0u64;
        for i in 0..len {
            if !self.contains(start_row + i as u64) {
                live |= 1u64 << i;
            }
        }
        live
    }
}

/// Compact sorted-vector [`RowDeleteMask`] for tests and small delete sets without pulling in
/// `roaring`.
#[derive(Debug, Clone, Default)]
pub struct SortedRowDeleteMask(Vec<u64>);

impl SortedRowDeleteMask {
    pub fn from_unsorted(mut rows: Vec<u64>) -> Self {
        rows.sort_unstable();
        rows.dedup();
        Self(rows)
    }
}

impl RowDeleteMask for SortedRowDeleteMask {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn contains(&self, row: u64) -> bool {
        self.0.binary_search(&row).is_ok()
    }

    fn range_cardinality(&self, start: u64, end_exclusive: u64) -> u64 {
        if start >= end_exclusive {
            return 0;
        }
        let lo = self.0.partition_point(|&r| r < start);
        let hi = self.0.partition_point(|&r| r < end_exclusive);
        (hi - lo) as u64
    }

    fn range_cardinality_from(&self, start: u64) -> u64 {
        let lo = self.0.partition_point(|&r| r < start);
        (self.0.len() - lo) as u64
    }
}

use crate::IoError;
use crate::object_store::ObjectStore;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::PrefetchMorselTicket;
use crate::pread::PreadFile;

pub fn collect_morsel(
    source: &dyn TableSource,
    morsel: &IoMorsel,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, IoError> {
    let mut batches = Vec::new();
    source.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
        batches.push(batch);
        Ok(true)
    })?;
    Ok(batches)
}

pub fn emit_window(
    batch: RowVector,
    batch_size: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<bool, IoError> {
    if batch.num_rows <= batch_size {
        return emit(batch);
    }
    for offset in (0..batch.num_rows).step_by(batch_size) {
        if !emit(batch.slice(offset, batch_size.min(batch.num_rows - offset)))? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub use goose_parquet::filter::AdaptiveFilterFeedback;

/// Bytes of a UUID decoded to its hyphenated text form.
const UUID_TEXT_BYTES: usize = 36;

#[derive(Clone)]
pub struct ObjectStoreMorselContext {
    pub file_metadata: Arc<ParquetMetaData>,
    pub file_len: u64,
    pub store: Arc<dyn ObjectStore>,
    pub opts: ObjectStoreScanOptions,
    pub prefetch_ticket: Option<Arc<PrefetchMorselTicket>>,
}

#[derive(Clone)]
pub struct ParquetMorsel {
    pub file_key: Arc<str>,
    pub row_group_idx: usize,
    pub start_row_in_rg: usize,
    pub num_rows: usize,
    pub rg_file_row_offset: u64,
    pub rg_planned_bytes: u64,
    pub rg_rows: usize,
    pub projection: Option<Arc<[usize]>>,
    /// Explicit projection paths by file root ordinal. A path omits the root name.
    /// A projected root with no entry supplies its complete Variant value.
    pub struct_leaf_paths: Option<Arc<std::collections::HashMap<usize, Vec<Vec<String>>>>>,
    pub full_schema: Arc<Schema>,
    pub delete_positions: Option<Arc<dyn RowDeleteMask>>,
    pub cached_metadata: Option<Arc<ParquetMetaData>>,
    /// Original footer flags. Decoded integer statistics do not preserve explicit false flags.
    pub exactness: Option<Arc<goose_parquet::endpoints::FooterExactness>>,
    pub pread_file: Option<PreadFile>,
    pub runtime_filters: Arc<Vec<RuntimeFilter>>,
    pub scan_filters: Arc<Vec<Expr>>,
    pub filter_feedback: Option<Arc<AdaptiveFilterFeedback>>,
    pub object_store: Option<Box<ObjectStoreMorselContext>>,
    pub plan: Option<Box<crate::parquet_reader::ParquetMorselPlan>>,
}

impl fmt::Debug for ParquetMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetMorsel")
            .field("file_key", &self.file_key)
            .field("row_group_idx", &self.row_group_idx)
            .field("start_row_in_rg", &self.start_row_in_rg)
            .field("num_rows", &self.num_rows)
            .field("rg_file_row_offset", &self.rg_file_row_offset)
            .field("projection", &self.projection)
            .field("has_cached_metadata", &self.cached_metadata.is_some())
            .field("has_object_store", &self.object_store.is_some())
            .field(
                "has_prefetch_ticket",
                &self
                    .object_store
                    .as_ref()
                    .is_some_and(|ctx| ctx.prefetch_ticket.is_some()),
            )
            .field("num_runtime_filters", &self.runtime_filters.len())
            .field("num_scan_filters", &self.scan_filters.len())
            .field("has_plan", &self.plan.is_some())
            .finish()
    }
}

impl ParquetMorsel {
    /// Returns the output column indices projected by this split against the table schema,
    /// accounting for Hive/schema alignment and residual batch filters.
    pub fn output_projection(&self) -> Option<&[usize]> {
        let plan = self.plan.as_deref();
        let base = plan
            .and_then(|p| p.alignment.as_deref())
            .map(|a| a.full_projection.as_slice())
            .or(self.projection.as_deref());
        if let Some(filters) = plan.and_then(|p| p.filters.as_deref()) {
            let len = filters.output.len();
            return base.map(|cols| &cols[..len.min(cols.len())]);
        }
        base
    }

    pub(crate) fn set_variant_paths(
        &mut self,
        fields: &[(usize, Arc<[Vec<String>]>)],
        outputs: usize,
        inner_at: impl Fn(usize) -> Option<usize>,
    ) {
        let root_at = |output| {
            let inner = inner_at(output)?;
            match &self.projection {
                Some(indices) => indices.get(inner).copied(),
                None => (inner < self.full_schema.len()).then_some(inner),
            }
        };
        let paths = fields
            .iter()
            .filter_map(|(output, paths)| {
                let root = root_at(*output)?;
                // A second output occurrence may consume the complete root.
                (!(0..outputs).any(|other| other != *output && root_at(other) == Some(root)))
                    .then(|| (root, paths.to_vec()))
            })
            .collect::<std::collections::HashMap<_, _>>();
        self.struct_leaf_paths = (!paths.is_empty()).then(|| Arc::new(paths));
    }

    pub fn projected_range_bytes(bytes: u64, total_rows: usize, start: usize, rows: usize) -> u64 {
        let prefix = |row: usize| {
            u128::from(bytes) * row.min(total_rows) as u128 / total_rows.max(1) as u128
        };
        (prefix(start.saturating_add(rows)) - prefix(start)) as u64
    }

    pub fn range_bytes(meta: &ParquetMetaData, rg: usize, rows: usize) -> Option<u64> {
        let rg = meta.row_groups().get(rg)?;
        let bytes = u128::try_from(rg.compressed_size()).ok()?;
        let total = u128::try_from(rg.num_rows()).ok()?.max(1);
        u64::try_from((bytes * rows as u128).div_ceil(total)).ok()
    }

    pub fn local_metadata(&self) -> Option<&ParquetMetaData> {
        self.cached_metadata.as_deref()
    }

    /// Conservative bounds of one output column over every stored row of this row group,
    /// from footer statistics. Filters and deletes only remove rows, so the bounds also
    /// enclose the rows this split emits.
    ///
    /// Byte-array bounds must be flagged exact: a truncated bound, or one from a writer that
    /// omits the flag, yields no bounds. The bytes their decoded values allocate are offered
    /// to `reserve` before they are decoded. Fixed-width bounds need no flag: whether or not a
    /// writer attains them, they enclose every stored value.
    pub fn sort_bounds(
        &self,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        let root = match &self.projection {
            Some(cols) => *cols.get(output)?,
            None => output,
        };
        let field = self.full_schema.fields.get(root)?;
        let meta = match &self.object_store {
            Some(ctx) => ctx.file_metadata.as_ref(),
            None => self.local_metadata()?,
        };
        let rg = meta.row_groups().get(self.row_group_idx)?;
        let leaf = rg
            .columns()
            .iter()
            .position(|c| c.column_path().parts() == [field.name.as_str()])?;
        let column = rg.column(leaf);
        if column.column_descr().max_rep_level() != 0 {
            return None;
        }
        let stats = column.statistics()?;
        let rows = u64::try_from(rg.num_rows()).ok()?;
        let nulls = stats.null_count_opt();
        let may_contain_nulls = nulls != Some(0);
        if nulls == Some(rows) {
            return Some(goose_vector::SplitSortBounds {
                values: None,
                may_contain_nulls: rows != 0,
            });
        }
        // Writers may truncate byte-array bounds; those are no longer column values.
        let byte_array = matches!(
            column.column_descr().physical_type(),
            parquet::basic::Type::BYTE_ARRAY | parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
        );
        if byte_array {
            if !stats.min_is_exact() || !stats.max_is_exact() {
                return None;
            }
            // Charge what decoding a bound allocates: a UUID becomes its 36-byte text, a
            // string or binary value keeps its bytes, and a fixed-width value needs none.
            let uuid = matches!(
                column.column_descr().logical_type_ref(),
                Some(parquet::basic::LogicalType::Uuid)
            );
            let decoded = |b: Option<&[u8]>| match b {
                None => 0,
                Some(_) if uuid => UUID_TEXT_BYTES,
                Some(b) if field.data_type.is_variable_width() => b.len(),
                Some(_) => 0,
            };
            if !reserve(
                decoded(stats.min_bytes_opt()).saturating_add(decoded(stats.max_bytes_opt())),
            ) {
                return None;
            }
        }
        let order = meta.file_metadata().column_order(leaf);
        let bounds = crate::parquet_reader::extract_rg_col_stats_with_order(
            rg,
            leaf,
            &field.data_type,
            Some(order),
        )?;
        let is_nan = |v: &ScalarValue| match v {
            ScalarValue::Float32(f) => f.is_nan(),
            ScalarValue::Float64(f) => f.is_nan(),
            _ => false,
        };
        let (min, max) = (bounds.min?, bounds.max?);
        if is_nan(&min) || min.is_null() || max.is_null() {
            return None;
        }
        // Footer bounds omit NaN, which sorts above every other value.
        let max = match max {
            ScalarValue::Float32(_) if bounds.nan_count != Some(0) => {
                ScalarValue::Float32(f32::NAN)
            }
            ScalarValue::Float64(_) if bounds.nan_count != Some(0) => {
                ScalarValue::Float64(f64::NAN)
            }
            max => max,
        };
        Some(goose_vector::SplitSortBounds {
            values: Some((min, max)),
            may_contain_nulls,
        })
    }

    pub fn integer_bounds(&self, output: usize) -> Option<(i64, i64)> {
        if !self.runtime_filters.is_empty() || !self.scan_filters.is_empty() {
            return None;
        }
        let root = match &self.projection {
            Some(cols) => *cols.get(output)?,
            None => output,
        };
        let field = self.full_schema.fields.get(root)?;
        let meta = match &self.object_store {
            Some(ctx) if ctx.store.supports_local_replay() => ctx.file_metadata.as_ref(),
            Some(_) => return None,
            None => self.local_metadata()?,
        };
        let rg = meta.row_groups().get(self.row_group_idx)?;
        let column = rg
            .columns()
            .iter()
            .find(|c| c.column_path().parts() == [field.name.as_str()])?;
        if column.column_descr().sort_order() != SortOrder::SIGNED
            || column.column_descr().max_rep_level() != 0
        {
            return None;
        }
        let stats = column.statistics()?;
        if stats.null_count_opt() != Some(0) || !stats.min_is_exact() || !stats.max_is_exact() {
            return None;
        }
        let (lo, hi) = match (&field.data_type, stats) {
            (goose_ir::DataType::Int32, Statistics::Int32(s)) => {
                (i64::from(*s.min_opt()?), i64::from(*s.max_opt()?))
            }
            (goose_ir::DataType::Int64, Statistics::Int64(s)) => (*s.min_opt()?, *s.max_opt()?),
            _ => return None,
        };
        (lo <= hi).then_some((lo, hi))
    }
}

impl CustomMorsel for ParquetMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn with_pushed_aggregates(
        &self,
        aggs: &[goose_vector::ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        if self
            .plan
            .as_deref()
            .is_some_and(|p| p.alignment.is_some() || p.pages.is_some() || p.filters.is_some())
        {
            return None;
        }
        self.footer_aggregate(aggs, partial_schema)
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        if let Some(alignment) = self
            .plan
            .as_deref()
            .and_then(|p| p.alignment.as_ref())
            .cloned()
        {
            self.set_variant_paths(fields, alignment.full_projection.len(), |output| {
                alignment
                    .phys_col_to_inner_pos
                    .get(alignment.full_projection.get(output)?)
                    .copied()
            });
            return;
        }
        let outputs = self
            .projection
            .as_deref()
            .map_or(self.full_schema.len(), <[usize]>::len);
        self.set_variant_paths(fields, outputs, Some);
    }

    fn with_variant_paths(
        &self,
        fields: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mut cloned = self.clone();
        cloned.project_variant_paths(fields);
        Some(Arc::new(cloned))
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        if self.object_store.is_none()
            || self.num_rows == 0
            || self.runtime_filters.iter().any(|filter| {
                matches!(
                    filter.kind,
                    goose_vector::runtime_filter::RuntimeFilterKind::Empty
                )
            })
        {
            return goose_vector::MorselIoState::Ready;
        }
        match self
            .object_store
            .as_ref()
            .and_then(|ctx| ctx.prefetch_ticket.as_ref())
            .and_then(|ticket| ticket.pending_io_signal())
        {
            Some(sig) => goose_vector::MorselIoState::Pending(Some(sig)),
            None => goose_vector::MorselIoState::Ready,
        }
    }

    fn estimated_rows(&self) -> usize {
        self.num_rows
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(Self::projected_range_bytes(
            self.rg_planned_bytes,
            self.rg_rows,
            self.start_row_in_rg,
            self.num_rows,
        ))
    }

    fn local_prefetch_bytes(&self) -> Option<u64> {
        let logical = self.planned_scan_bytes()?;
        // Only full local row groups use this estimate. Preserve proportional
        // accounting for split tails and never inflate remote read budgets.
        if self.object_store.is_some() || self.num_rows != self.rg_rows {
            return Some(logical);
        }
        let columns = self
            .projection
            .as_ref()
            .map_or(self.full_schema.len(), |p| p.len());
        Some(crate::uring::local_read_budget(logical, columns))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        let meta = self
            .object_store
            .as_ref()
            .map(|o| o.file_metadata.as_ref())
            .or_else(|| self.local_metadata())?;
        Self::range_bytes(meta, self.row_group_idx, self.num_rows)
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.start_row_in_rg as u64
    }

    fn locality_sub_id(&self) -> u64 {
        self.row_group_idx as u64
    }
}

/// Returns the storage format of a known source or `external` for custom sources.
pub fn source_format_name(source: &dyn TableSource) -> &'static str {
    source.storage().format_name()
}

/// Returns partition columns when the storage format provides them.
pub fn source_partition_columns(source: &dyn TableSource) -> Vec<String> {
    source.partition_columns()
}

/// Accumulates [`goose_vector::TableSource::estimated_key_spread`] over storage units.
#[derive(Default)]
pub struct KeySpread {
    domain: Option<(i128, i128)>,
    rows: f64,
    weighted_span: f64,
}

impl KeySpread {
    /// Returns `None` when a unit with non-null keys has no integer bounds.
    pub fn add(&mut self, rows: u64, stats: &goose_function::stats::ColumnStats) -> Option<()> {
        if rows == 0 || stats.null_count == Some(rows) {
            return Some(());
        }
        let (lo, hi) = (
            stats.min.as_ref()?.as_integer()?,
            stats.max.as_ref()?.as_integer()?,
        );
        let (min, max) = self.domain.unwrap_or((lo, hi));
        self.domain = Some((min.min(lo), max.max(hi)));
        self.rows += rows as f64;
        self.weighted_span +=
            rows as f64 * goose_function::stats::integer_domain_span(lo, hi)? as f64;
        Some(())
    }

    pub fn finish(self) -> Option<f64> {
        let (min, max) = self.domain?;
        Some(
            self.weighted_span
                / self.rows
                / goose_function::stats::integer_domain_span(min, max)? as f64,
        )
    }
}

/// Deterministic 128-bit FNV-1a fingerprint used to derive zero-I/O table statistics versions
/// from resident metadata.
pub struct StatsFingerprint {
    lo: u64,
    hi: u64,
}

impl StatsFingerprint {
    pub fn new(tag: &str) -> Self {
        let mut fp = Self {
            lo: 0xcbf2_9ce4_8422_2325,
            hi: 0xaf63_dc4c_8601_ec8c,
        };
        fp.str(tag);
        fp
    }

    pub fn bytes(&mut self, bytes: &[u8]) {
        self.u64(bytes.len() as u64);
        for &b in bytes {
            self.lo = (self.lo ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            self.hi = (self.hi ^ u64::from(b.wrapping_add(0x9e))).wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    pub fn u64(&mut self, n: u64) {
        for b in n.to_le_bytes() {
            self.lo = (self.lo ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            self.hi = (self.hi ^ u64::from(b.wrapping_add(0x37))).wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub(crate) fn opt_u64(&mut self, n: Option<u64>) {
        match n {
            Some(v) => {
                self.u64(1);
                self.u64(v);
            }
            None => self.u64(0),
        }
    }

    pub fn opt_i64(&mut self, n: Option<i64>) {
        match n {
            Some(v) => {
                self.u64(1);
                self.u64(v as u64);
            }
            None => self.u64(0),
        }
    }

    pub fn finish(self, prefix: &str) -> String {
        format!("{prefix}:{:016x}{:016x}", self.lo, self.hi)
    }
}

/// Trivial cursor that yields zero batches.
pub struct EmptyCursor;

impl MorselBatchCursor for EmptyCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        Ok(MorselPoll::Done)
    }
}

/// Parks a thread reading a split outside the executor until its pending read completes or
/// the active I/O deadline expires.
#[derive(Default)]
struct IoWaiter {
    woken: parking_lot::Mutex<bool>,
    changed: parking_lot::Condvar,
}

impl IoSignalWaker for IoWaiter {
    fn wake(&self) {
        *self.woken.lock() = true;
        self.changed.notify_all();
    }
}

pub(crate) fn wait_for_io(
    signal: &Arc<dyn IoWakeSignal>,
    observed: u64,
) -> exn::Result<(), IoError> {
    let waiter = Arc::new(IoWaiter::default());
    if !signal.subscribe(Arc::clone(&waiter) as Arc<dyn IoSignalWaker>, observed) {
        return Ok(());
    }
    let deadline = crate::object_store::io_deadline();
    let mut woken = waiter.woken.lock();
    while !*woken {
        match deadline.remaining_ms() {
            Some(0) => exn::bail!(IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Scan read deadline expired"
            )),
            Some(ms) => {
                waiter
                    .changed
                    .wait_for(&mut woken, std::time::Duration::from_millis(ms));
            }
            None => waiter.changed.wait(&mut woken),
        }
    }
    Ok(())
}

/// Drives any [`MorselBatchCursor`] synchronously to completion (or early stop),
/// parking on the cursor's [`IoWakeSignal`] with deadline enforcement whenever I/O is pending.
pub fn drive_cursor_blocking(
    mut cursor: Box<dyn MorselBatchCursor>,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    loop {
        match cursor.poll_next_batch()? {
            MorselPoll::Batch(batch) => {
                if !on_batch(batch)? {
                    return Ok(());
                }
            }
            MorselPoll::Done => return Ok(()),
            MorselPoll::PendingIo { signal, observed } => wait_for_io(&signal, observed)?,
        }
    }
}

/// Builds a selectivity vector excluding deleted row positions in
/// `[file_row_start, file_row_start + num_rows)`. Returns `None` when no row in the span is
/// deleted, using O(log n) `range_cardinality` to avoid bitmap construction on untouched spans.
pub fn build_delete_selectivity(
    num_rows: usize,
    file_row_start: u64,
    deletes: &dyn RowDeleteMask,
) -> Option<SelectivityVector> {
    if num_rows == 0 || deletes.is_empty() {
        return None;
    }
    let deleted_in_span = match file_row_start.checked_add(num_rows as u64) {
        Some(end) => deletes.range_cardinality(file_row_start, end),
        None => deletes.range_cardinality_from(file_row_start),
    };
    if deleted_in_span == 0 {
        return None;
    }
    if deleted_in_span == num_rows as u64 {
        return Some(SelectivityVector::empty(num_rows));
    }
    let mut bits = MutableBitmap::with_capacity(num_rows);
    for r in 0..num_rows {
        bits.push(!deletes.contains(file_row_start + r as u64));
    }
    Some(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Keeps only scan expressions and runtime filters whose referenced table columns map directly
/// onto physical file columns via `file_name`, rewriting column names to the file's physical
/// names when `names_remapped` is true.
pub fn remap_filters_to_file_names<'a>(
    scan_filters: &[goose_ir::Expr],
    runtime_filters: &[goose_vector::RuntimeFilter],
    file_name: impl Fn(&str) -> Option<&'a str>,
    names_remapped: bool,
) -> (Vec<goose_ir::Expr>, Vec<goose_vector::RuntimeFilter>) {
    let filters = scan_filters
        .iter()
        .filter(|filter| {
            let mut columns = std::collections::HashSet::new();
            filter.referenced_columns(&mut columns);
            columns.iter().all(|name| file_name(name).is_some())
        })
        .map(|filter| {
            if !names_remapped {
                return filter.clone();
            }
            goose_ir::transform_expr_up_infallible(filter.clone(), &mut |mut expr| {
                if let goose_ir::Expr::Column { name, .. } = &mut expr
                    && let Some(mapped) = file_name(name).filter(|mapped| *mapped != name)
                {
                    *name = mapped.to_owned();
                    return goose_ir::Transformed::yes(expr);
                }
                goose_ir::Transformed::no(expr)
            })
            .data
        })
        .collect();
    let runtime_filters = runtime_filters
        .iter()
        .filter_map(|filter| {
            let mapped = file_name(&filter.column_name)?;
            let mut filter = filter.clone();
            if filter.column_name != mapped {
                mapped.clone_into(&mut filter.column_name);
                filter.column_id = None;
                filter.target_slot = None;
            }
            Some(filter)
        })
        .collect();
    (filters, runtime_filters)
}
