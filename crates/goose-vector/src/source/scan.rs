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
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::Expr;
use goose_ir::Schema;

use crate::batch::RowVector;
use crate::runtime_filter::RuntimeFilter;
use crate::source::TableStorage;
use crate::source::error::ColumnEndpoints;
use crate::source::error::IoError;
use crate::source::error::WireGrantEntry;

/// Exact data file counts from static scan predicates, before runtime filters or split planning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlannedFilePruning {
    pub pruned_files: usize,
    pub total_files: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ScanPlanStats {
    pub total_files: usize,
    pub pruned_files: usize,
    /// Both file counters are lower bounds when a skipped manifest has no live data count.
    pub file_counts_incomplete: bool,
    pub total_row_groups: usize,
    pub pruned_row_groups: usize,
    pub bytes_scanned: u64,
}

/// Replace a source output with its exclusively observed literal member path.
#[derive(Clone, Debug)]
pub struct VariantLeaf {
    pub output: usize,
    pub path: Arc<[String]>,
    pub text: bool,
}

impl VariantLeaf {
    /// The first leaf replaces its exclusively used root. More leaves from the
    /// same root follow all original fields, preserving every other binding.
    pub fn projected_schema(leaves: &[Self], mut schema: Schema) -> Option<(Schema, Vec<usize>)> {
        if leaves.is_empty() {
            return Some((schema, Vec::new()));
        }
        let mut seen = vec![false; schema.len()];
        let mut slots = Vec::with_capacity(leaves.len());
        for leaf in leaves {
            let slot = if std::mem::replace(seen.get_mut(leaf.output)?, true) {
                let slot = schema.len();
                let mut name = format!("__goose_variant_leaf_{slot}");
                while schema.index_of(&name).is_some() {
                    name.push('_');
                }
                schema
                    .fields
                    .push(goose_ir::Field::new(name, leaf.data_type(), true));
                slot
            } else {
                let field = &mut schema.fields[leaf.output];
                field.data_type = leaf.data_type();
                field.nullable = true;
                leaf.output
            };
            slots.push(slot);
        }
        Some((schema, slots))
    }

    pub fn data_type(&self) -> goose_ir::DataType {
        if self.text {
            goose_ir::DataType::Utf8
        } else {
            goose_ir::DataType::Variant
        }
    }
}

/// Waker callback registered by the executor thread pool on an asynchronous I/O signal.
pub trait IoSignalWaker: Send + Sync {
    fn wake(&self);
}

/// Generation-counted asynchronous I/O readiness signal implemented by storage backends
/// (`goose-io`) and subscribed to by executor pools (`goose-exec`) without coupling
/// `goose-vector` to `parking_lot` or `tokio`.
pub trait IoWakeSignal: Send + Sync {
    fn generation(&self) -> u64;
    /// Subscribes `waker` if `self.generation() == observed`, returning `true` if parked
    /// and `false` if the generation already advanced before subscription completed.
    fn subscribe(&self, waker: Arc<dyn IoSignalWaker>, observed: u64) -> bool;
}

/// Single-probe readiness state of a scheduled [`IoMorsel`].
pub enum MorselIoState {
    Ready,
    Pending(Option<(Arc<dyn IoWakeSignal>, u64)>),
}

/// Non-blocking step outcome of a cooperative [`MorselBatchCursor`] state machine.
pub enum MorselPoll {
    /// Emitted one decoded batch; call `poll_next_batch` again for subsequent batches.
    Batch(RowVector),
    /// Waiting on an in-flight asynchronous I/O operation (e.g. Phase-1 column prefetch
    /// or Phase-2 late-materialization projection column fetch). Never blocks the caller
    /// OS thread; `signal` fires as soon as the bytes land in memory.
    PendingIo {
        signal: Arc<dyn IoWakeSignal>,
        observed: u64,
    },
    /// Morsel exhausted cleanly.
    Done,
}

/// Resumable cooperative state-machine cursor streaming one [`RowVector`] batch per step
/// from a scan split without blocking physical executor threads on asynchronous I/O.
pub trait MorselBatchCursor: Send {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError>;
}

/// Extension seam allowing storage backends (`goose-io` Parquet/Iceberg, or custom third-party
/// connectors) to pass backend-specific scan splits through `goose-exec` without coupling the
/// execution engine to any concrete file format crate.
pub trait CustomMorsel: Any + fmt::Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// Exact nested object-member paths observable in each Variant output column.
    /// Other columns and unlisted roots must be read in full.
    fn project_variant_paths(&mut self, _fields: &[(usize, Arc<[Vec<String>]>)]) {}

    /// Clone-and-apply [`Self::project_variant_paths`] when the split is shared (`Arc` count > 1).
    fn with_variant_paths(
        &self,
        _fields: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Arc<dyn CustomMorsel>> {
        None
    }

    /// Accepts distinct leaf requests for one source column using the layout in
    /// `VariantLeaf::projected_schema`.
    fn supports_sibling_variant_leaves(&self) -> bool {
        false
    }

    fn with_variant_leaves(&self, _leaves: &[VariantLeaf]) -> Option<Arc<dyn CustomMorsel>> {
        None
    }

    /// Combined single-probe readiness state supporting both event-driven [`IoWakeSignal`]
    /// notifications (`Pending(Some((signal, observed)))`) and unnotified pending splits
    /// (`Pending(None)`).
    fn io_state(&self) -> MorselIoState {
        MorselIoState::Ready
    }

    fn estimated_rows(&self) -> usize {
        0
    }
    /// Projected storage bytes attributed to completing this row range.
    fn planned_scan_bytes(&self) -> Option<u64> {
        None
    }

    /// Reservation hint for a local lookahead read, including physical read padding.
    /// Separate from the logical scan progress charged for this split.
    fn local_prefetch_bytes(&self) -> Option<u64> {
        self.planned_scan_bytes()
    }

    /// Estimated storage bytes for this split, from resident range metadata.
    fn estimated_storage_bytes(&self) -> Option<u64> {
        None
    }

    /// Optional stable key identifying the underlying file/object for locality-aware split
    /// scheduling (e.g., Rendezvous hashing across workers).
    fn locality_key(&self) -> Option<&str> {
        None
    }
    /// Offset within the storage unit, for a stage with fewer units than workers.
    fn locality_offset(&self) -> u64 {
        0
    }
    /// Optional sub-unit index within `locality_key` (e.g., Parquet row group index).
    fn locality_sub_id(&self) -> u64 {
        0
    }

    /// Requests that projected `Decimal(p <= 18, s)` output slots in `output_slots` be emitted
    /// directly as 64-bit `FlatVector::Int64` (or `Vector::Dictionary`) without widening to
    /// 16-byte `FlatVector::Decimal128` when consumed by narrow-aware operators.
    fn with_narrow_decimal_outputs(
        &self,
        _output_slots: &[usize],
    ) -> Option<Arc<dyn CustomMorsel>> {
        None
    }

    /// Fuses ungrouped fixed-width / narrow-decimal `COUNT / SUM / MIN / MAX` aggregations
    /// directly into the morsel cursor so each morsel emits a 1-row partial-state `RowVector`
    /// matching `partial_schema` from compressed pages and page-index metadata.
    fn with_pushed_aggregates(
        &self,
        _aggs: &[ScanAggSpec],
        _partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        None
    }
}

/// Literal adjustment applied to the right operand of a fused scan product `SUM(a * (k ± b))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanAggAdjOp {
    Add,
    ConstSub,
    SubConst,
}

/// Logical aggregate operation pushed into a storage morsel cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanAggOp {
    CountStar,
    CountCol {
        output_slot: usize,
    },
    SumCol {
        output_slot: usize,
    },
    MinCol {
        output_slot: usize,
    },
    MaxCol {
        output_slot: usize,
    },
    /// `SUM(left * right)` or `SUM(left * (k ± right))` over 64-bit integer / narrow decimal
    /// inputs.
    SumAdjustedProduct {
        left_slot: usize,
        right_slot: usize,
        right_adj: Option<(ScanAggAdjOp, i64)>,
    },
}

/// Partial-state column encoding emitted by a pushed scan aggregate to feed `HashAggMode::Final`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanAggStateKind {
    /// Single non-null `Int64` count column.
    CountI64,
    /// Two nullable `Int64` columns `(lo, hi)` representing a signed `i128` partial sum.
    SignedIntSum2,
    /// Single nullable `Decimal128(precision, scale)` partial sum column.
    DecimalSum1 { precision: u8, scale: i8 },
    /// Three non-null columns `(count: Int64, low: Decimal(38, scale), high: Decimal(38, 0))`
    /// matching `WideDecimal::parts` (`RADIX = 10^19`).
    WideDecimalSum3 { scale: i8 },
    /// Single nullable scalar extremum column of `output_type`.
    MinMaxScalar { output_type: goose_ir::DataType },
}

/// One aggregate expression pushed into a storage scan morsel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanAggSpec {
    pub op: ScanAggOp,
    pub state_kind: ScanAggStateKind,
}

#[derive(Debug, Clone)]
pub struct MemoryMorsel {
    pub batches: Arc<Vec<RowVector>>,
    pub batch_idx: usize,
    pub offset: usize,
    pub len: usize,
    pub projection: Option<Vec<usize>>,
    pub full_schema: Schema,
}

#[derive(Debug, Clone)]
pub enum IoMorsel {
    Memory(MemoryMorsel),
    Custom(Arc<dyn CustomMorsel>),
}

impl IoMorsel {
    pub fn custom<T: CustomMorsel + 'static>(morsel: T) -> Self {
        Self::Custom(Arc::new(morsel))
    }

    pub fn downcast_custom<T: CustomMorsel + 'static>(&self) -> Option<&T> {
        match self {
            Self::Custom(m) => (&**m as &dyn Any).downcast_ref::<T>(),
            Self::Memory(_) => None,
        }
    }

    pub fn waiting_for_io(&self) -> bool {
        matches!(self.io_state(), MorselIoState::Pending(_))
    }

    pub fn pending_io_signal(&self) -> Option<(Arc<dyn IoWakeSignal>, u64)> {
        match self.io_state() {
            MorselIoState::Pending(sig) => sig,
            MorselIoState::Ready => None,
        }
    }

    pub fn io_state(&self) -> MorselIoState {
        match self {
            Self::Custom(morsel) => morsel.io_state(),
            Self::Memory(_) => MorselIoState::Ready,
        }
    }

    /// Physical storage work for this range, if the source exposes it.
    pub fn planned_scan_bytes(&self) -> Option<u64> {
        match self {
            Self::Custom(split) => split.planned_scan_bytes(),
            Self::Memory(_) => None,
        }
    }

    /// Estimated local lookahead buffer space, before the driver applies its cap.
    pub fn local_prefetch_bytes(&self) -> Option<u64> {
        match self {
            Self::Custom(split) => split.local_prefetch_bytes(),
            Self::Memory(_) => None,
        }
    }

    pub fn estimated_rows(&self) -> usize {
        match self {
            Self::Memory(m) => m.len,
            Self::Custom(m) => m.estimated_rows(),
        }
    }

    pub fn locality_key(&self) -> Option<(&str, u64)> {
        match self {
            Self::Memory(_) => None,
            Self::Custom(m) => m.locality_key().map(|k| (k, m.locality_sub_id())),
        }
    }

    pub fn with_narrow_decimal_outputs(&self, output_slots: &[usize]) -> Option<Self> {
        match self {
            Self::Custom(m) => m
                .with_narrow_decimal_outputs(output_slots)
                .map(Self::Custom),
            Self::Memory(_) => None,
        }
    }

    pub fn with_pushed_aggregates(
        &self,
        aggs: &[ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Self> {
        match self {
            Self::Custom(m) => m
                .with_pushed_aggregates(aggs, partial_schema)
                .map(Self::Custom),
            Self::Memory(_) => None,
        }
    }
}

/// A query-local source that discovers independent morsels while consuming its input.
pub trait MorselCursor: Send + Sync {
    fn project_variant_paths(&mut self, _fields: &[(usize, Arc<[Vec<String>]>)]) {}

    /// Accepts distinct leaf requests for one source column using the layout in
    /// `VariantLeaf::projected_schema`.
    fn supports_sibling_variant_leaves(&self) -> bool {
        false
    }

    /// Applies a schema-changing projection to all future splits, or declines it atomically.
    fn project_variant_leaves(&mut self, _leaves: &[VariantLeaf]) -> bool {
        false
    }

    fn estimated_splits(&self) -> usize;

    /// A claim transfers one morsel and its buffered byte count. Driver zero alone visits source
    /// order.
    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError>;
}

/// Whether a consumer has ruled out every row of one split; see
/// [`TableSource::arm_morsels_ranked`].
pub type SplitSkipCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// Conservative statistics bounds of one output column over the stored rows of a split.
///
/// Every stored value lies inside the bounds, which need not be attained. A floating-point
/// upper bound is widened to NaN, which sorts above every other value, unless storage
/// proves that the split holds no NaN. The bounds hold before any filter, so they also
/// enclose every row a filter keeps.
#[derive(Debug, Clone, PartialEq)]
pub struct SplitSortBounds {
    /// Inclusive enclosing range of the non-NULL values in SQL order. `None` when the split
    /// holds no non-NULL value.
    pub values: Option<(goose_ir::ScalarValue, goose_ir::ScalarValue)>,
    /// The split may hold NULLs.
    pub may_contain_nulls: bool,
}

pub enum ScanMorsels {
    Fixed(Vec<IoMorsel>),
    Deferred(Box<dyn MorselCursor>),
}

/// Chooses a distributed worker's files from a stage's listing of `(name, stored bytes)`
/// pairs: whether the worker owns each one, or `None` to decline the listing.
pub type FileOwners<'a> = dyn FnMut(&[(&str, u64)]) -> Option<Vec<bool>> + 'a;

/// Parameters controlling scan split planning, pruning, and driver sizing.
#[derive(Clone, Copy, Debug)]
pub struct ScanPlanRequest<'a> {
    pub projection: Option<&'a [usize]>,
    pub scan_fields: Option<&'a [goose_ir::ScanField]>,
    pub filter_scan_fields: Option<&'a [goose_ir::ScanField]>,
    pub filters: &'a [Expr],
    pub runtime_filters: &'a [RuntimeFilter],
    pub morsel_size: usize,
    pub drivers: Option<usize>,
    pub prefetch_limit: Option<usize>,
}

impl<'a> ScanPlanRequest<'a> {
    pub const fn new(
        projection: Option<&'a [usize]>,
        filters: &'a [Expr],
        morsel_size: usize,
    ) -> Self {
        Self {
            projection,
            scan_fields: None,
            filter_scan_fields: None,
            filters,
            runtime_filters: &[],
            morsel_size,
            drivers: None,
            prefetch_limit: None,
        }
    }

    pub const fn with_scan_fields(
        mut self,
        scan_fields: Option<&'a [goose_ir::ScanField]>,
    ) -> Self {
        self.scan_fields = scan_fields;
        self
    }

    pub const fn with_filter_scan_fields(
        mut self,
        filter_scan_fields: Option<&'a [goose_ir::ScanField]>,
    ) -> Self {
        self.filter_scan_fields = filter_scan_fields;
        self
    }

    pub const fn with_runtime_filters(mut self, runtime_filters: &'a [RuntimeFilter]) -> Self {
        self.runtime_filters = runtime_filters;
        self
    }

    pub const fn with_drivers(mut self, drivers: usize) -> Self {
        self.drivers = Some(drivers);
        self
    }

    pub const fn with_prefetch_limit(mut self, prefetch_limit: Option<usize>) -> Self {
        self.prefetch_limit = prefetch_limit;
        self
    }

    /// Returns `filters` extended with zone-map expressions derived from `runtime_filters`
    /// for `schema` (borrowing `filters` directly when `runtime_filters` is empty).
    pub fn filters_with_runtime_zone_maps(&self, schema: &Schema) -> Cow<'a, [Expr]> {
        if self.runtime_filters.is_empty() {
            return Cow::Borrowed(self.filters);
        }
        let mut combined = self.filters.to_vec();
        combined.extend(
            self.runtime_filters
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(schema)),
        );
        Cow::Owned(combined)
    }
}

pub trait TableSource: Send + Sync {
    /// At statement binding, return a replacement when a mutable file set
    /// changed. Workspace roots retain the original directory or glob.
    /// A replacement owns the revision used for both planning and execution.
    fn refresh_snapshot(
        &self,
        _roots: Option<&[String]>,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        Ok(None)
    }

    /// File revisions (location, length, version) captured with this reader.
    /// Never probe live storage when identifying an already bound snapshot.
    fn snapshot_files(&self) -> Option<&[(String, u64, u64)]> {
        None
    }

    /// Immutable metadata location pinned by a catalog-backed reader.
    fn snapshot_metadata_location(&self) -> Option<&str> {
        None
    }

    /// An unbounded scan can be repeated within a query with identical logical
    /// rows, in any order. One-shot and mutable sources must keep the default.
    fn supports_stable_rescan(&self) -> bool {
        false
    }

    /// Splits expose stable immutable storage ranges shared by all stage participants.
    fn prefers_cache_affinity(&self) -> bool {
        false
    }

    /// Local file ranges can use the same kernel page cache on a shared host.
    fn host_page_cache(&self) -> bool {
        false
    }

    /// Row count of a seekable fixed scan, or zero for an indivisible range. Ordered
    /// scans and sources without disjoint, seekable ranges retain one owner.
    fn scan_tail_rows(&self, _split: &IoMorsel) -> usize {
        0
    }

    /// Divide only unread work. Children must cover the input once with no shared
    /// reader cursor, speculative I/O, or repeated input column pages.
    fn split_scan_tail(
        &self,
        _split: &IoMorsel,
        _grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        Ok(None)
    }

    /// Describe the bound storage without I/O. Transparent wrappers should forward
    /// this and the partition columns. Execution and write capabilities are separate.
    fn storage(&self) -> TableStorage<'_> {
        TableStorage::External
    }

    /// Identity partition columns, materialized only when requested.
    fn partition_columns(&self) -> Vec<String> {
        Vec::new()
    }

    /// Rebind catalog-declared identity partition columns onto this reader, if supported.
    fn with_declared_partition_columns(
        &self,
        _declared: &[String],
    ) -> Option<Arc<dyn TableSource>> {
        None
    }

    /// Options for appending to this source, if supported. The caller must still
    /// establish write authority over the target location.
    fn append_options(&self) -> exn::Result<Option<goose_ir::SinkOptions>, IoError> {
        Ok(None)
    }

    /// Resident row batches for in-memory table sources.
    fn memory_batches(&self) -> Option<&[RowVector]> {
        None
    }

    /// Handle for implementation-specific operations.
    fn as_any(&self) -> &dyn Any;

    /// Optional wire-serializable storage credentials for forwarding to remote workers.
    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        Vec::new()
    }

    /// Encodes a compact, self-contained, pre-pruned stage scan payload for shipping directly
    /// inside `WireMessage::RunStage*` / `RunSinkStage*` so remote workers need zero catalog
    /// state, zero manifest reads, and zero REST catalog calls.
    ///
    /// Returning `Ok(None)` indicates the source cannot be serialized for distributed execution.
    fn encode_stage_source(&self, _filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        Ok(None)
    }

    fn name(&self) -> &str;
    fn schema(&self) -> &Schema;
    /// Physical and virtual columns addressable by an explicit scan projection.
    fn scan_schema(&self) -> &Schema {
        self.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64>;

    /// Optional EXPLAIN detail for a selected scan. Only bounded metadata reads are permitted.
    /// Return None when the complete counts cannot be established without opening data files.
    fn planned_file_pruning(
        &self,
        _filters: &[Expr],
    ) -> exn::Result<Option<PlannedFilePruning>, IoError> {
        Ok(None)
    }

    /// Source bytes for the requested input columns in surviving storage units, when known
    /// from resident metadata. The projection includes columns used only by predicates.
    fn estimated_scan_input_bytes(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
    ) -> Option<u64> {
        None
    }

    /// Mean share of an integer column's domain that lies within the bounds of one storage unit
    /// surviving `filters`, weighted by rows. It is the chance that a key drawn from the domain
    /// keeps a given unit: near `1.0` when keys are scattered over all units, near zero when the
    /// data is clustered on the column. `None` unless resident metadata bounds every unit.
    fn estimated_key_spread(&self, _column: &str, _filters: &[Expr]) -> Option<f64> {
        None
    }

    /// Canonical overridable table row-count estimate.
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        None
    }

    /// Inclusive bounds for a non-null signed integer output column of this exact split.
    /// Implement only for replayable, immutable input. Local grouping validates the observed
    /// keys and replays the ordinary scan if a certificate is contradicted.
    fn replayable_integer_bounds(&self, _morsel: &IoMorsel, _output: usize) -> Option<(i64, i64)> {
        None
    }

    /// Conservative bounds of one output column of `split` from resident storage statistics,
    /// without any read. Return `None` when a bound is missing, truncated or stored in an
    /// order other than SQL order. Variable-width bounds must be stored exactly; fixed-width
    /// bounds only need to enclose every stored value.
    ///
    /// Before copying variable-width bound values, the source passes their byte size to
    /// `reserve` and returns `None` if it refuses.
    fn split_sort_bounds(
        &self,
        _split: &IoMorsel,
        _output: usize,
        _reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<SplitSortBounds> {
        None
    }

    /// A known upper bound before filtering, obtained without extra reads.
    /// Defaults to the certified upper bound from [`Self::estimated_row_count`].
    fn row_count_upper_bound(&self) -> Option<u64> {
        self.estimated_row_count()
            .and_then(goose_ir::stats::Estimate::upper_bound)
    }

    /// Prepare optional statistics for the bound query before the optimizer looks them up.
    fn prepare_statistics(&self) -> exn::Result<(), IoError> {
        Ok(())
    }

    /// Reasons why a prepared snapshot could not use some of its optional statistics.
    fn ignored_statistics(&self) -> &[&'static str] {
        &[]
    }

    /// Opaque version identifier for cached offline statistics (such as a table snapshot ID or
    /// resident file-set fingerprint). Must perform zero I/O.
    ///
    /// Changing the table's underlying data or snapshot changes this identifier so stale cached
    /// filter samples are never reused. Returns `None` when the source has no stable version.
    fn statistics_version(&self) -> Option<String> {
        None
    }

    /// Inclusive non-NULL integer bounds certified for the complete bound source.
    fn integer_bounds(&self, _column: &str) -> Option<(i128, i128)> {
        None
    }

    /// Marginal statistics from resident metadata. Planning must never open a file here.
    fn column_stats(&self, _column: &str) -> Option<goose_ir::ColumnStatistics> {
        None
    }

    /// Proves the values of `column` over every row an unfiltered scan returns from
    /// metadata alone, without decoding data pages. Returns `Ok(None)` when any part of the
    /// source lacks that proof, including when deletes or other row-level changes hide rows
    /// from the scan. `interrupt` is polled while the metadata is traversed; its error, and
    /// any storage or schema error, ends the proof and is returned to the caller.
    ///
    /// Before copying variable-width endpoint values, the source calls `reserve` with their
    /// size and declines the proof when it returns `false`.
    fn exact_column_endpoints(
        &self,
        _column: &str,
        _interrupt: &(dyn Fn() -> exn::Result<(), IoError> + Sync),
        _reserve: &mut dyn FnMut(usize) -> bool,
    ) -> exn::Result<Option<ColumnEndpoints>, IoError> {
        Ok(None)
    }

    /// Estimated matching rows for an equality, using only resident split statistics.
    fn estimated_equality_rows(
        &self,
        _column: &str,
        _value: &goose_ir::ScalarValue,
    ) -> Option<f64> {
        None
    }

    /// Estimated decoded bytes for a projected column before filtering. Compressed or
    /// dictionary-encoded storage size is not a substitute for decoded payload size.
    fn estimated_decoded_column_bytes(&self, _index: usize) -> Option<u64> {
        None
    }

    /// Canonical overridable distinct-count estimate for `column`.
    fn distinct_estimate(&self, column: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.column_stats(column).and_then(|s| s.distinct_count)
    }

    /// Domain of a key in an ordinary equality join, excluding NULL when known.
    fn equi_join_distinct_estimate(&self, column: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.distinct_estimate(column)
    }

    /// Estimated number of distinct values derived from [`Self::distinct_estimate`].
    /// Sources should override [`Self::distinct_estimate`] rather than this helper.
    fn estimated_distinct_count(&self, column: &str) -> Option<u64> {
        self.distinct_estimate(column)
            .map(goose_ir::stats::Estimate::costing_value)
    }

    /// Persisted byte/character length summary for a `Utf8` or `Binary` column when available
    /// across all contributing files without invalidating deletes.
    fn column_length_stats(&self, _name: &str) -> Option<goose_ir::ColumnLengthStats> {
        None
    }

    /// Per-partition length and filter-column statistics for optimizer partition-bound voting.
    fn length_partitions(
        &self,
        _length_columns: &[&str],
        _filter_columns: &[&str],
    ) -> Option<Vec<goose_ir::PartitionLengthSummary>> {
        None
    }

    /// Returns `true` when this `TableSource` can be serialized into a distributed stage scan
    /// payload (`encode_stage_source`) and executed across remote workers.
    fn supports_distributed_scan(&self) -> bool {
        false
    }

    /// Returns `true` when this source can physically project `projection` of base column `col`
    /// without decoding full column payloads.
    fn supports_sub_column_projection(
        &self,
        _col: usize,
        _projection: goose_ir::ColumnProjection,
    ) -> bool {
        false
    }

    /// Returns `true` when this source directly handles non-empty [`ScanPlanRequest::scan_fields`]
    /// natively in `plan_morsels` / `read_morsel` / `open_morsel_cursor`. Sources returning
    /// `false` automatically fall back via [`crate::source::SubColumnFallbackTableSource`].
    fn supports_native_sub_column_scan(&self) -> bool {
        false
    }

    /// Returns true if this `TableSource` guarantees exact evaluation of `expr` inside
    /// `read_morsel` (both native and fallback paths), even when filter-only columns are
    /// omitted from `projection`.
    fn supports_exact_filter(&self, _expr: &Expr) -> bool {
        false
    }

    /// Returns true if this `TableSource` guarantees exact evaluation of `expr` against
    /// `scan_fields` (which may include derived sub-column slots such as `ByteLen`, `CharLen`,
    /// or `IsValid`) inside native sub-column scans.
    fn supports_exact_sub_column_filter(
        &self,
        expr: &Expr,
        _scan_fields: &[goose_ir::ScanField],
    ) -> bool {
        self.supports_exact_filter(expr)
    }

    /// Returns true if this `TableSource` guarantees exact evaluation of an exact
    /// `RuntimeFilter` inside `read_morsel`, even when the filtered column is omitted
    /// from `projection`.
    fn supports_exact_runtime_filter(&self, _rf: &RuntimeFilter) -> bool {
        false
    }

    /// Returns true if `read_morsel` can evaluate `filters` / `runtime_filters` against
    /// columns not present in `projection`, avoiding materializing filter-only columns.
    fn supports_unprojected_filters(&self) -> bool {
        false
    }

    /// Returns true when distributed split scans should charge `bytes_scanned` from each
    /// shard's retained `IoMorsel::planned_scan_bytes()` rather than keeping the source-level
    /// total on shard 0. Sources whose range weights exclude file overhead (such as text
    /// headers) or are partially unpopulated keep the default `false`.
    fn split_scan_bytes_from_ranges(&self) -> bool {
        false
    }

    /// Plans fixed morsels for the scan parameters in `req`.
    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError>;

    /// An admission hint. Streaming sources can estimate without reading records.
    fn estimated_split_count(&self, req: ScanPlanRequest<'_>) -> exn::Result<usize, IoError> {
        self.plan_morsels(req).map(|(splits, _)| splits.len())
    }

    /// Local execution can discover splits on demand. Distributed dispatch needs stable indices.
    fn plan_local_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(ScanMorsels, ScanPlanStats), IoError> {
        let (splits, stats) = self.plan_morsels(req)?;
        Ok((ScanMorsels::Fixed(splits), stats))
    }

    /// Plans a distributed worker's share of a scan whose owners are chosen per whole file,
    /// before any file is opened.
    ///
    /// The source lists each file that a scan under `req.filters` and the first `shared_filters`
    /// of `req.runtime_filters`, which every worker of the stage holds, may read. Each entry is
    /// a `(name, stored bytes)` pair that every worker derives identically. `assign` returns
    /// whether this worker owns each listed file, or `None` to decline. The source then
    /// opens and plans only the owned files, under all `req.runtime_filters`. Each worker reports
    /// its own pruning, row groups and bytes. Only the owner of the first listed file reports
    /// files excluded from the shared listing. Returns `None` when the source cannot list whole
    /// files before opening them or `assign` declines, and the caller plans and places the
    /// splits itself.
    fn plan_worker_files(
        &self,
        req: ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let _ = (req, shared_filters, assign);
        Ok(None)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError>;

    /// Emits decoded batches until the consumer stops or the morsel is exhausted.
    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        _max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        for batch in self.read_morsel(morsel, batch_size)? {
            if !on_batch(batch)? {
                break;
            }
        }
        Ok(())
    }

    /// Opens a resumable batch-by-batch cooperative state-machine cursor for `morsel`,
    /// enabling mid-morsel elapsed-time quantum yielding and non-blocking multi-phase I/O.
    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let _ = (morsel, batch_size, max_window_bytes);
        Ok(None)
    }

    /// Start lookahead for the retained splits after worker ownership is known.
    fn arm_morsels(&self, _morsels: &[IoMorsel]) {}

    /// [`Self::arm_morsels`] for splits listed in the order they should be read. While
    /// `skip[i]` returns true, no row of `morsels[i]` is wanted, so read-ahead may pass over
    /// it. Checks only ever turn from false to true. Planning memory follows `morsels`, and
    /// planning stops, leaving lookahead unarmed, once `cancelled` holds.
    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        _skip: &[Option<SplitSkipCheck>],
        _cancelled: &dyn Fn() -> bool,
    ) {
        self.arm_morsels(morsels);
    }

    /// Optional hint allowing the source to release prefetched data associated with a morsel
    /// (for example when a query hits `LIMIT` early or is cancelled).
    fn release_morsel(&self, _morsel: &IoMorsel) {}

    /// Creates up to `num_drivers` driver-local asynchronous scan prefetchers (for example backed
    /// by Linux `io_uring`), each owned exclusively by one scan driver across quanta.
    ///
    /// Probing once per scan allows the source to share per-file cold/warm decisions across all
    /// drivers without repeating non-blocking page-cache probes per driver.
    /// Returns an empty `Vec` when local prefetching is disabled or unsupported.
    fn create_local_prefetchers(&self, _num_drivers: usize) -> Vec<Box<dyn LocalScanPrefetcher>> {
        Vec::new()
    }
}

/// Driver-local asynchronous I/O prefetch context owned exclusively by a single scan driver.
///
/// Implementations must be `Send` so drivers can yield and resume across worker threads in
/// quantum-scheduled execution without sharing an underlying ring across threads.
pub trait LocalScanPrefetcher: Send {
    /// Submits non-blocking asynchronous reads for `morsel` up to `budget_bytes` and returns an
    /// opaque handle for [`Self::read_morsel_streaming`], or `None` if lookahead is skipped.
    fn prefetch(&mut self, morsel: &IoMorsel, budget_bytes: usize) -> Option<Box<dyn Any + Send>>;

    /// Streams decoded batches for `morsel`, consuming any prefetched bytes from `handle` and
    /// optionally batching remaining on-demand reads on the same driver-local ring.
    fn read_morsel_streaming(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError>;

    /// Opens a resumable cooperative batch cursor consuming any prefetched `handle`.
    /// Leaves `handle` untouched when returning `Ok(None)`.
    fn open_morsel_cursor(
        &mut self,
        source: &dyn TableSource,
        morsel: &IoMorsel,
        handle: &mut Option<Box<dyn Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        let _ = (source, morsel, handle, batch_size, max_window_bytes);
        Ok(None)
    }

    /// Cancels and drains any in-flight reads tied to `handle` when a prefetched morsel will not
    /// be consumed (for example due to `LIMIT`, cancellation, or an error in an earlier morsel).
    fn discard(&mut self, handle: Box<dyn Any + Send>);
}

static NEXT_MEMORY_SOURCE_VERSION: AtomicU64 = AtomicU64::new(1);

/// Pure in-memory [`TableSource`] usable directly by `goose-exec` without `goose-io`.
pub struct MemoryTableSource {
    name: String,
    schema: Schema,
    batches: Arc<Vec<RowVector>>,
    decoded_column_bytes: Vec<u64>,
    integer_bounds: Vec<OnceLock<Option<(i128, i128)>>>,
    distributed_scan: bool,
    version_id: u64,
}

impl MemoryTableSource {
    pub fn new(name: impl Into<String>, schema: Schema, batches: Vec<RowVector>) -> Self {
        let compacted: Vec<RowVector> = batches
            .into_iter()
            .map(|b| b.compact())
            .filter(|b| b.num_rows > 0)
            .collect();
        let mut decoded_column_bytes = vec![0u64; schema.len()];
        for batch in &compacted {
            for (bytes, column) in decoded_column_bytes.iter_mut().zip(&batch.columns) {
                *bytes = bytes.saturating_add(column.decoded_bytes() as u64);
            }
        }
        Self {
            name: name.into(),
            integer_bounds: vec![OnceLock::new(); schema.len()],
            schema,
            batches: Arc::new(compacted),
            decoded_column_bytes,
            distributed_scan: false,
            version_id: NEXT_MEMORY_SOURCE_VERSION.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Allow shipping these batches to workers only when the whole table fits
    /// the caller's remaining per-worker budget. No second encoded copy is kept.
    pub fn with_stage_budget(mut self, remaining: &mut usize) -> Self {
        // Uncompressed row vector chunks have a u32 count and a u32 length per frame.
        let mut bytes = size_of::<u32>();
        for batch in self.batches.iter() {
            bytes = bytes
                .saturating_add(size_of::<u32>())
                .saturating_add(crate::GooseFrame::encoded_size_bound(batch));
            if bytes > *remaining {
                return self;
            }
        }
        if let Some(rest) = remaining.checked_sub(bytes) {
            *remaining = rest;
            self.distributed_scan = true;
        }
        self
    }

    /// The compacted batches retained by this in-memory table.
    pub fn batches(&self) -> &[RowVector] {
        &self.batches
    }

    /// Decodes a [`MemoryTableSource`] previously serialized by
    /// [`TableSource::encode_stage_source`].
    pub fn decode_stage_source(
        name: impl Into<String>,
        schema: Schema,
        payload: &[u8],
    ) -> exn::Result<Self, IoError> {
        let batches =
            crate::serialize::decode_row_vector_chunk(payload).map_err(IoError::from_vector)?;
        Ok(Self::new(name, schema, batches))
    }
}

impl TableSource for MemoryTableSource {
    fn storage(&self) -> TableStorage<'_> {
        TableStorage::Memory
    }

    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        let index = self.schema.index_of(column)?;
        if !self.schema.field(index).data_type.is_integer() {
            return None;
        }
        *self.integer_bounds[index].get_or_init(|| {
            self.batches
                .iter()
                .filter_map(|batch| {
                    let (min, max) = crate::min_max(&batch.columns[index], None)?;
                    min.as_integer().zip(max.as_integer())
                })
                .reduce(|(lo, hi), (a, b)| (lo.min(a), hi.max(b)))
        })
    }

    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn supports_distributed_scan(&self) -> bool {
        self.distributed_scan
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        match split {
            IoMorsel::Memory(m)
                if m.projection
                    .as_ref()
                    .map_or_else(|| !m.full_schema.is_empty(), |p| !p.is_empty()) =>
            {
                m.len
            }
            _ => 0,
        }
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let IoMorsel::Memory(m) = split else {
            return Ok(None);
        };
        let half = m.len / 2;
        if half < grain.max(1) || self.scan_tail_rows(split) == 0 {
            return Ok(None);
        }
        let (mut head, mut tail) = (m.clone(), m.clone());
        head.len = half;
        tail.offset += half;
        tail.len -= half;
        Ok(Some((IoMorsel::Memory(head), IoMorsel::Memory(tail))))
    }

    fn memory_batches(&self) -> Option<&[RowVector]> {
        Some(&self.batches)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn encode_stage_source(&self, _filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        let mut chunk = crate::serialize::RowVectorChunkEncoder::default();
        for batch in self.batches.iter() {
            chunk.try_push(batch).map_err(IoError::from_vector)?;
        }
        Ok(Some(chunk.finish()))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.decoded_column_bytes.get(index).copied()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        let total: usize = self.batches.iter().map(|b| b.approx_memory_bytes()).sum();
        Some(total as u64)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        let total: usize = self.batches.iter().map(|b| b.num_rows).sum();
        Some(goose_ir::stats::Estimate::Exact {
            value: total as u64,
            source: goose_ir::stats::Provenance::MemoryBatches,
        })
    }

    fn statistics_version(&self) -> Option<String> {
        Some(format!("memory:{}", self.version_id))
    }

    fn plan_morsels(
        &self,
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let m_size = req.morsel_size.max(1);
        let proj_opt = req.projection.map(|p| p.to_vec());
        let mut morsels = Vec::new();
        for (batch_idx, batch) in self.batches.iter().enumerate() {
            let mut offset = 0usize;
            while offset < batch.num_rows {
                let len = (batch.num_rows - offset).min(m_size);
                morsels.push(IoMorsel::Memory(MemoryMorsel {
                    batches: Arc::clone(&self.batches),
                    batch_idx,
                    offset,
                    len,
                    projection: proj_opt.clone(),
                    full_schema: self.schema.clone(),
                }));
                offset += len;
            }
        }
        let stats = ScanPlanStats {
            total_files: 1,
            total_row_groups: self.batches.len(),
            bytes_scanned: self.estimated_size_bytes().unwrap_or(0),
            ..Default::default()
        };
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Memory(mm) = morsel else {
            exn::bail!(IoError::internal(
                "MemoryTableSource received non-Memory morsel"
            ));
        };
        let b_size = batch_size.max(1);
        let src = &mm.batches[mm.batch_idx];
        let proj_schema = match &mm.projection {
            Some(idxs) => Arc::new(mm.full_schema.project(idxs).map_err(IoError::from)?),
            None => Arc::new(mm.full_schema.clone()),
        };

        let mut out = Vec::new();
        let mut pos = mm.offset;
        let end = mm.offset + mm.len;
        while pos < end {
            let len = (end - pos).min(b_size);
            let slice = src.slice(pos, len);
            let cols = match &mm.projection {
                Some(idxs) => idxs.iter().map(|&i| slice.columns[i].clone()).collect(),
                None => slice.columns,
            };
            out.push(
                RowVector::new_with_rows(Arc::clone(&proj_schema), cols, len)
                    .map_err(IoError::from_vector)?,
            );
            pos += len;
        }
        Ok(out)
    }
}
