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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub use goose_ir::StageExecutionMode;

macro_rules! fast_paths {
    ($($(#[$doc:meta])* $variant:ident => $id:literal,)*) => {
        /// Specialized execution path that a diagnostic run can replace with a generic path
        /// producing identical results. `docs/fast-paths.md` lists each selection point.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum FastPath {
            $($(#[$doc])* $variant,)*
        }

        impl FastPath {
            pub const ALL: &'static [Self] = &[$(Self::$variant,)*];

            /// Stable kebab-case identifier used by `--disable-fast-path`.
            pub const fn id(self) -> &'static str {
                match self {
                    $(Self::$variant => $id,)*
                }
            }
        }
    };
}

fast_paths! {
    /// Planner: grouped `COUNT(DISTINCT x)` as a two-level aggregate over `(groups, x)`.
    AggPairCount => "agg-pair-count",
    /// Planner: distributed DISTINCT aggregates split across an exchange.
    AggDistributedDistinct => "agg-distributed-distinct",
    /// Planner: aggregate pushed below joins (eager aggregation).
    AggEager => "agg-eager",
    /// Final aggregate over provably unique partial groups finalizes row by row.
    AggUniqueFinal => "agg-unique-final",
    /// Ungrouped MIN/MAX answered from column endpoints the table proves.
    AggExtremaWitness => "agg-extrema-witness",
    /// Group-key semi-filter ahead of several left joins sharing a probe key.
    AggUnionSemiFilter => "agg-union-semi-filter",
    /// Group keys functionally dependent on a unique join key are recovered after grouping.
    AggDeferredKeys => "agg-deferred-keys",
    /// Text group keys from a unique join build are grouped as integer codes.
    AggGroupDictionary => "agg-group-dictionary",
    /// Input collected and grouped by projection once its key is proven unique.
    AggUniqueKeyPassthrough => "agg-unique-key-passthrough",
    /// Distributed partial aggregate over near-unique keys forwards rows unaggregated.
    AggPartialPassthrough => "agg-partial-passthrough",
    /// Integer keys with disjoint per-split ranges aggregate each split independently.
    AggDisjointRanges => "agg-disjoint-ranges",
    /// Ungrouped aggregates computed by the scan.
    AggScanPushdown => "agg-scan-pushdown",
    /// Narrow decimal columns delivered to an aggregate as 64-bit integers.
    AggNarrowDecimalScan => "agg-narrow-decimal-scan",
    /// HAVING applied while finalizing groups instead of as a separate filter.
    AggHavingFusion => "agg-having-fusion",
    /// Distributed partial aggregate flushes repeated keys into the shuffle.
    AggStreamingPartial => "agg-streaming-partial",
    /// ROLLUP reuses an already grouped input for its finest level.
    AggRollupGroupedInput => "agg-rollup-grouped-input",
    /// Fused single-pass decimal SUM/AVG/COUNT(*) for at most 16 groups.
    AggFusedDecimal => "agg-fused-decimal",
    /// Multi-driver high-cardinality grouping through lock-free radix partitions.
    AggRadix => "agg-radix",
    /// Two dictionary-encoded keys grouped by code pair.
    AggDictionaryPairs => "agg-dictionary-pairs",
    /// Join of two pure deduplicating aggregates as co-partitioned radix aggregation.
    CopartitionAggJoin => "copartition-agg-join",
    /// Single integer build key stored in a direct-mapped array.
    JoinDirectLookup => "join-direct-lookup",
    /// Vectorized probe of a unique direct-mapped build.
    JoinDirectProbe => "join-direct-probe",
    /// Existence-only integer build stored as an exact bitset.
    JoinExistenceBitset => "join-existence-bitset",
    /// Several integer build keys packed into one 64- or 128-bit word.
    JoinPackedKeys => "join-packed-keys",
    /// Large builds bucketed by parallel shards.
    JoinShardedBuild => "join-sharded-build",
    /// Prefetching block probe of large packed builds.
    JoinBlockProbe => "join-block-probe",
    /// Dictionary-encoded probe keys looked up once per dictionary value.
    JoinDictionaryProbe => "join-dictionary-probe",
    /// Right semi join stops reading its probe once every build row matched.
    JoinRightSemiEarlyStop => "join-right-semi-early-stop",
    /// Join replaced by an exact runtime filter on the probe scan.
    JoinElidedExactFilter => "join-elided-exact-filter",
    /// Small preserved side materialized first to filter the build scan.
    JoinReversedMembership => "join-reversed-membership",
    /// Semi/anti join with an inequality residual via per-key MIN/MAX witnesses.
    JoinWitness => "join-witness",
    /// Nested witness semi/anti joins over the same table fused into one scan.
    JoinWitnessStacked => "join-witness-stacked",
    /// `NOT IN` evaluated as a probe-side filter instead of a mark join.
    JoinNotInFused => "join-not-in-fused",
    /// Uncorrelated scalar subquery appended as a constant column.
    JoinScalarConstant => "join-scalar-constant",
    /// `IN` mark join keeps a second lookup over full keys and NULL rows.
    JoinInMembershipIndex => "join-in-membership-index",
    /// Distinct aggregate over a null-safe semi/anti join deduplicated inside the probe.
    JoinSetOpDedup => "join-set-op-dedup",
    /// Running SUM, COUNT or AVG over one ordering key computed as a prefix scan, over
    /// already ordered input batches or radix-sorted packed keys.
    WindowPrefixScan => "window-prefix-scan",
    /// Keyless cross join under-parallelized by its source tiled across idle drivers.
    JoinCrossFanout => "join-cross-fanout",
}

const FAST_PATH_COUNT: usize = FastPath::ALL.len();
const _: () = assert!(FAST_PATH_COUNT <= u64::BITS as usize);

impl FastPath {
    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|path| path.id() == id)
    }
}

/// Set of [`FastPath`]s.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct FastPathSet(u64);

impl FastPathSet {
    pub const fn with(self, path: FastPath) -> Self {
        Self(self.0 | 1 << path as u32)
    }

    pub const fn contains(self, path: FastPath) -> bool {
        self.0 & 1 << path as u32 != 0
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub fn iter(self) -> impl Iterator<Item = FastPath> {
        FastPath::ALL
            .iter()
            .copied()
            .filter(move |&path| self.contains(path))
    }
}

impl FromIterator<FastPath> for FastPathSet {
    fn from_iter<I: IntoIterator<Item = FastPath>>(iter: I) -> Self {
        iter.into_iter().fold(Self::default(), Self::with)
    }
}

impl std::fmt::Display for FastPathSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, path) in self.iter().enumerate() {
            if index > 0 {
                f.write_str(",")?;
            }
            f.write_str(path.id())?;
        }
        Ok(())
    }
}

/// Diagnostic only: specialized paths to bypass, and how often each enabled path was selected.
/// Clones share the counters, so a session and the queries it runs report into one place.
#[derive(Debug, Clone)]
pub struct FastPathSwitches {
    pub disabled: FastPathSet,
    selections: Arc<[AtomicU64; FAST_PATH_COUNT]>,
}

impl Default for FastPathSwitches {
    fn default() -> Self {
        Self {
            disabled: FastPathSet::default(),
            selections: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
        }
    }
}

/// Point-in-time copy of [`FastPathSwitches`] selection counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FastPathSelections([u64; FAST_PATH_COUNT]);

impl FastPathSelections {
    pub fn count(&self, path: FastPath) -> u64 {
        self.0[path as usize]
    }

    /// Paths selected between `earlier` and this snapshot.
    pub fn since(&self, earlier: &Self) -> FastPathSet {
        FastPath::ALL
            .iter()
            .copied()
            .filter(|&path| self.count(path) > earlier.count(path))
            .collect()
    }
}

impl FastPathSwitches {
    pub fn disabling(disabled: FastPathSet) -> Self {
        Self {
            disabled,
            ..Self::default()
        }
    }

    pub fn selections(&self) -> FastPathSelections {
        FastPathSelections(std::array::from_fn(|index| {
            self.selections[index].load(Ordering::Relaxed)
        }))
    }

    pub(crate) fn enabled(&self, path: FastPath) -> bool {
        !self.disabled.contains(path)
    }

    /// Counts one selection of `path`, which the caller has already checked is enabled.
    pub(crate) fn record(&self, path: FastPath) {
        self.selections[path as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Call once the selection condition of `path` holds: returns whether the path may run and
    /// counts the selection when it may.
    pub(crate) fn select(&self, path: FastPath) -> bool {
        let enabled = self.enabled(path);
        if enabled {
            self.record(path);
        }
        enabled
    }

    /// Runs `attempt` unless `path` is disabled, counting a selection when it returns `Some`.
    pub(crate) fn attempt<T>(
        &self,
        path: FastPath,
        attempt: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let selected = if self.enabled(path) { attempt() } else { None };
        if selected.is_some() {
            self.record(path);
        }
        selected
    }

    /// [`Self::attempt`] for a fallible attempt.
    pub(crate) fn try_attempt<T, E>(
        &self,
        path: FastPath,
        attempt: impl FnOnce() -> Result<Option<T>, E>,
    ) -> Result<Option<T>, E> {
        let selected = if self.enabled(path) { attempt()? } else { None };
        if selected.is_some() {
            self.record(path);
        }
        Ok(selected)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionMode {
    Local,
    DistributedInProcess { num_workers: usize },
    DistributedTcp { worker_addrs: Vec<String> },
}

/// Strategy used to transfer intermediate exchange chunks between distributed workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShuffleMode {
    /// Uses direct worker-to-worker TCP.
    #[default]
    Auto,
    /// Direct worker-to-worker P2P TCP shuffle (`write_vectored`).
    DirectTcp,
    /// Object-store shuffle via `ShuffleStore` (`<shuffle_uri>/job_<id>/...`).
    ObjectStore,
}

/// Wire-frame compression policy for inter-worker TCP shuffle exchanges.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum ShuffleWireCompression {
    /// Compress remote TCP exchanges and object-store shuffle; skip loopback
    /// and same-host endpoints.
    #[default]
    Auto,
    /// Always compress multi-worker TCP and object-store shuffle frames.
    Always,
    /// Skip LZ4 wire compression for direct/retained TCP shuffle frames on
    /// high-bandwidth or same-AZ links; object-store shuffle remains compressed.
    Never,
}

/// Granularity of dynamically leased scan work units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum WorkLeaseUnitKind {
    /// Unit IDs index the shared zero-footer-IO file/stripe listing from `plan_worker_files`.
    Files,
    /// Unit IDs index the shared morsel listing from `plan_morsels_for_drivers`.
    Morsels,
}

/// Guided Self-Scheduling dynamic work lease attached to a distributed scan stage.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct WorkLeaseSpec {
    /// Coordinator `WorkLeaseServer` endpoint on `RpcLane::Control`.
    pub server_addr: String,
    /// Job identifier for `WireMessage::LeaseWork`.
    pub job_id: u64,
    /// Stage identifier for `WireMessage::LeaseWork`.
    pub stage_id: u64,
    /// Whether unit IDs address files/stripes or individual morsels.
    pub unit_kind: WorkLeaseUnitKind,
    /// Initial split/file IDs piggybacked in `RunStage` (0 initial RTT).
    pub initial_units: Vec<u32>,
    /// Total shared unit count across the stage.
    pub total_units: u32,
    /// True when every unit was assigned statically (`0` dynamic Lease RPCs).
    pub is_static: bool,
}

/// Cross-stage typed scalar or multi-column composite 64-bit hash Bloom pushed to a stage scan.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StageScanBloom {
    /// Target table name matching `TableScanSpec::table_name`.
    pub table_name: String,
    /// Scan schema column indices (`len == 1` for single-column scalar Bloom; `len >= 2` for
    /// multi-column composite equality key Bloom).
    pub col_slots: Vec<u32>,
    /// Optional UTF-8 bounds (`(min, max)`) for single-column `Utf8` native runtime filters.
    pub utf8_bounds: Option<(String, String)>,
    /// True when the build side emitted zero non-null rows (rejects every scan row).
    pub is_empty: bool,
    /// Power-of-two blocked 64-bit Bloom words.
    pub words: Arc<Vec<u64>>,
}

/// Coordinator-selected inputs to split enumeration, shared by every stage participant.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StageSplitPolicy {
    /// Healthy physical identities in logical shard order, frozen across fragment replay.
    pub worker_ring: std::sync::Arc<[u64]>,
    /// A replay on a different physical cache may hit existing pages but must not displace its
    /// owner's data.
    pub replay_off_owner: bool,
    pub all_loopback: bool,
    pub base_morsel_size: usize,
    #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
    pub target_morsel_bytes: usize,
    pub target_drivers: usize,
    /// Optional dynamic work-lease assignment for straggler-resistant distributed scans.
    pub work_lease: Option<WorkLeaseSpec>,
    /// Cross-stage typed scalar and multi-column composite Bloom filters pushed to scans.
    pub extended_scan_blooms: Vec<StageScanBloom>,
    /// When `Some(limit)`, a non-streaming root stage spills terminal result batches above
    /// `limit` bytes into `ShufflePartitionStore` so the coordinator pulls pages via
    /// `ResultPartitionPager` under bounded memory instead of buffering one huge `StageResult`.
    pub result_page_inline_threshold_bytes: Option<u64>,
}

/// Coordinator events emitted only at distributed execution and fragment boundaries.
#[derive(Debug)]
pub enum DispatchEvent<'a> {
    Started,
    LayoutRepair {
        exchange: u64,
        operator: &'static str,
        required: &'a goose_ir::Partitioning,
    },
    Restart {
        reason: &'static str,
        error: goose_ir::ErrorCode,
        remaining_workers: usize,
    },
    Fragment {
        stage: u64,
        shard: usize,
        attempt: Option<u64>,
        address: &'a str,
        replay: bool,
    },
}

#[derive(Clone, Debug)]
pub struct DispatchObserver {
    pub job: std::sync::Arc<str>,
    pub emit: fn(&str, u64, DispatchEvent<'_>),
}

/// Distribution chosen for a hash join between two distributed inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JoinDistribution {
    /// Compare broadcast and repartition exchange costs.
    #[default]
    CostBased,
    /// Replicate the smaller input whenever the join type allows replicating it.
    BroadcastSmaller,
    /// Hash-partition both inputs whenever the join has hashable keys.
    Repartition,
}

/// Aggregation phases chosen for a grouped aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AggregatePhases {
    /// Choose from the input distribution and the estimated exchange bytes.
    #[default]
    CostBased,
    /// Gather each group's raw rows on one owner and aggregate them once.
    Single,
    /// Reduce rows to partial states before merging them, whenever every aggregate is
    /// decomposable, including on one worker.
    Split,
}

/// Diagnostic overrides for physical planning. The default keeps every cost-based choice.
/// Other values force a legal alternative so tests can compare query results across plans.
/// They are not tuning settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PlanOverrides {
    pub join_distribution: JoinDistribution,
    /// Reverse the build and probe inputs of each hash join whose inputs can swap without
    /// changing how the join is distributed.
    pub flip_join_build: bool,
    pub aggregate_phases: AggregatePhases,
}

/// When a distributed stage runs a second copy of a straggling fragment on another worker.
///
/// A fragment of a stage with `n` fragments qualifies once `c` of them have completed with
/// median duration `m`, where `c >= 2` and `c / n >= min_completed_fraction`, and it has run
/// for longer than `max(min_delay, slowdown * m)`. Each fragment gets at most one backup and
/// each stage at most [`Self::max_backups`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SpeculationConfig {
    pub enabled: bool,
    pub min_completed_fraction: f64,
    /// Fragments shorter than this never qualify, so fast stages pay nothing.
    pub min_delay: Duration,
    /// Multiple of the median completed duration that marks a straggler.
    pub slowdown: f64,
    /// Upper bound on backups as a fraction of the stage's fragments.
    pub max_stage_fraction: f64,
}

impl Default for SpeculationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_completed_fraction: 0.75,
            min_delay: Duration::from_millis(500),
            slowdown: 2.5,
            max_stage_fraction: 0.10,
        }
    }
}

impl SpeculationConfig {
    /// Fragments that must complete before their median is evidence of a straggler.
    pub fn required_completions(&self, fragments: usize) -> usize {
        ((fragments as f64 * self.min_completed_fraction).ceil() as usize).max(2)
    }

    /// Backups allowed in a stage. A stage too narrow for the fraction to allow a whole
    /// fragment may still back up one.
    pub fn max_backups(&self, fragments: usize) -> usize {
        ((fragments as f64 * self.max_stage_fraction) as usize).max(1)
    }

    /// How long a fragment may run once its completed peers had these `durations`.
    pub fn threshold(&self, durations: &mut [Duration]) -> Duration {
        if durations.is_empty() {
            return Duration::MAX;
        }
        let middle = (durations.len() - 1) / 2;
        let (_, median, _) = durations.select_nth_unstable(middle);
        Duration::try_from_secs_f64(median.as_secs_f64() * self.slowdown)
            .unwrap_or(Duration::MAX)
            .max(self.min_delay)
    }
}

#[derive(Clone)]
pub struct ExecutionConfig {
    /// Correlate an external job with each distributed execution, including restarts.
    pub dispatch_observer: Option<DispatchObserver>,
    pub num_drivers: usize,
    pub morsel_size: usize,
    pub batch_size: usize,
    pub hash_partitions: usize,
    pub compaction_threshold: f64,
    pub worker_inbox_limit_bytes: usize,
    /// When true and a scratch directory is configured, force retained batch shuffle output to
    /// spill directly to disk rather than staying hot in the worker shuffle pool.
    pub shuffle_force_spill: bool,
    pub broadcast_threshold_bytes: u64,
    pub aqe_enabled: bool,
    pub aqe_broadcast_join_threshold_bytes: u64,
    pub aqe_target_stage_bytes_per_worker: u64,
    pub aqe_skew_bucket_min_bytes: u64,
    pub aqe_skew_factor: u64,
    /// Swap the build and probe inputs of a distributed hash join whose inputs are both
    /// committed hash exchanges when the observed build bytes are at least this multiple of
    /// the probe bytes. Zero disables the swap.
    pub aqe_swap_build_ratio: u64,
    /// Smallest observed build exchange, in bytes, that the swap considers.
    pub aqe_swap_build_min_bytes: u64,
    /// Minimum shared scan unit count above which multi-worker TCP scans activate Guided
    /// Self-Scheduling dynamic work leasing (`usize::MAX` disables dynamic work leasing).
    pub dynamic_work_lease_threshold: usize,
    /// Maximum terminal root-stage payload size (in bytes) returned inline inside `StageResult`
    /// before switching to `ShufflePartitionStore` + `ResultPartitionPager` paged pulls.
    /// `None` disables automatic terminal result paging.
    pub result_page_inline_threshold_bytes: Option<u64>,
    pub virtual_shuffle_buckets: usize,
    pub pipeline_overlap_enabled: bool,
    pub exchange_credit_window_bytes: usize,
    /// Optional per-query memory limit enforced across stateful operators (`HashAgg`, `HashJoin`,
    /// `Sort`, `TopN`, `Window`). `None` leaves execution unbounded.
    pub memory_limit_bytes: Option<usize>,
    /// Explicit job or session ceiling for each remote stage. Workers also enforce their local
    /// budget.
    pub remote_stage_memory_limit_bytes: Option<usize>,
    pub query_deadline: goose_vector::QueryDeadline,
    pub scan_byte_budget: goose_vector::ScanByteBudget,
    pub execution_mode: ExecutionMode,
    pub stage_execution_mode: StageExecutionMode,
    pub shuffle_mode: ShuffleMode,
    pub shuffle_wire_compression: ShuffleWireCompression,
    pub shuffle_uri: Option<String>,
    pub shuffle_credentials: Vec<goose_vector::WireGrantEntry>,
    /// Minimum number of object-store shuffle producer segments required before running
    /// two-tier segment coalescing (`N` segments -> `ceil(sqrt(N))` coalesced segments) to
    /// reduce `O(N^2)` consumer GET fanout. Zero disables two-tier coalescing.
    pub object_store_coalesce_min_producers: usize,
    /// Upper bound on average `(producer, consumer)` cell size in bytes for two-tier
    /// object-store shuffle coalescing. Larger cells already issue multi-megabyte range GETs
    /// directly without paying an extra read/write pass.
    pub object_store_coalesce_max_cell_bytes: u64,
    /// Backup execution of straggling fragments in replayable distributed stages.
    pub speculation: SpeculationConfig,
    /// Optional hex hash of the query SQL text (used in execution flow sampling headers without
    /// embedding raw query text or user literals).
    pub query_hash: Option<String>,
    /// Optional minimum CPU core count of the workers selected for this distributed query.
    /// When unset, distributed stage scheduling falls back to `num_drivers`.
    pub distributed_worker_cores: Option<usize>,
    /// Authoritative per-worker memory ceiling for distributed stage planning heuristics
    /// (AQE broadcast promotion, skew replication, auto-offload).
    /// - `None`: fall back to `TcpExecEnv.memory_limit_bytes` (direct coordinator calls).
    /// - `Some(limit)`: supplied by the control plane from selected workers' advertised budgets
    ///   (`Some(bytes)` when workers report one, or `None` when workers do not, preventing a
    ///   smaller coordinator's local `memory_limit_bytes` from throttling workers).
    pub distributed_worker_memory_limit_bytes: Option<Option<u64>>,
    /// Optional git commit identifier emitted in execution flow sampling headers.
    pub build_commit: Option<String>,
    /// Iterations a recursive CTE may run before the query fails. The planner stores the limit
    /// in the plan, so it also applies on remote workers.
    pub max_recursion_iterations: u64,
    /// Diagnostic physical planning overrides.
    pub plan_overrides: PlanOverrides,
    /// Empirically calibrated fixed-point operator cost weights used by physical planning.
    pub cost_profile: crate::planner::CostProfile,
    /// Diagnostic only: specialized execution paths to replace with their generic equivalents
    /// when measuring what each one is worth. Applies to operators this configuration runs;
    /// TCP workers use their own configuration. Leave at the default otherwise.
    pub fast_paths: FastPathSwitches,
}

impl std::fmt::Debug for ExecutionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionConfig")
            .field("dispatch_observer", &self.dispatch_observer)
            .field("num_drivers", &self.num_drivers)
            .field("morsel_size", &self.morsel_size)
            .field("batch_size", &self.batch_size)
            .field("hash_partitions", &self.hash_partitions)
            .field("compaction_threshold", &self.compaction_threshold)
            .field("worker_inbox_limit_bytes", &self.worker_inbox_limit_bytes)
            .field("shuffle_force_spill", &self.shuffle_force_spill)
            .field("broadcast_threshold_bytes", &self.broadcast_threshold_bytes)
            .field("aqe_enabled", &self.aqe_enabled)
            .field(
                "aqe_broadcast_join_threshold_bytes",
                &self.aqe_broadcast_join_threshold_bytes,
            )
            .field(
                "aqe_target_stage_bytes_per_worker",
                &self.aqe_target_stage_bytes_per_worker,
            )
            .field("aqe_skew_bucket_min_bytes", &self.aqe_skew_bucket_min_bytes)
            .field("aqe_skew_factor", &self.aqe_skew_factor)
            .field("aqe_swap_build_ratio", &self.aqe_swap_build_ratio)
            .field("aqe_swap_build_min_bytes", &self.aqe_swap_build_min_bytes)
            .field(
                "dynamic_work_lease_threshold",
                &self.dynamic_work_lease_threshold,
            )
            .field(
                "result_page_inline_threshold_bytes",
                &self.result_page_inline_threshold_bytes,
            )
            .field("virtual_shuffle_buckets", &self.virtual_shuffle_buckets)
            .field("pipeline_overlap_enabled", &self.pipeline_overlap_enabled)
            .field(
                "exchange_credit_window_bytes",
                &self.exchange_credit_window_bytes,
            )
            .field("memory_limit_bytes", &self.memory_limit_bytes)
            .field(
                "remote_stage_memory_limit_bytes",
                &self.remote_stage_memory_limit_bytes,
            )
            .field("query_deadline", &self.query_deadline)
            .field("scan_byte_budget", &self.scan_byte_budget)
            .field("execution_mode", &self.execution_mode)
            .field("stage_execution_mode", &self.stage_execution_mode)
            .field("shuffle_mode", &self.shuffle_mode)
            .field("shuffle_wire_compression", &self.shuffle_wire_compression)
            .field(
                "shuffle_uri",
                &self
                    .shuffle_uri
                    .as_deref()
                    .map(goose_vector::redact_wire_uri),
            )
            .field("shuffle_credentials", &self.shuffle_credentials)
            .field(
                "object_store_coalesce_min_producers",
                &self.object_store_coalesce_min_producers,
            )
            .field(
                "object_store_coalesce_max_cell_bytes",
                &self.object_store_coalesce_max_cell_bytes,
            )
            .field("speculation", &self.speculation)
            .field("query_hash", &self.query_hash)
            .field("distributed_worker_cores", &self.distributed_worker_cores)
            .field(
                "distributed_worker_memory_limit_bytes",
                &self.distributed_worker_memory_limit_bytes,
            )
            .field("build_commit", &self.build_commit)
            .field("max_recursion_iterations", &self.max_recursion_iterations)
            .field("plan_overrides", &self.plan_overrides)
            .field("cost_profile", &self.cost_profile)
            .field("fast_paths", &self.fast_paths)
            .finish()
    }
}

/// Default for [`ExecutionConfig::max_recursion_iterations`].
pub const DEFAULT_MAX_RECURSION_ITERATIONS: u64 = 10_000;

// Overpartition each driver so skewed hash buckets can be scheduled independently.
const HASH_PARTITIONS_PER_DRIVER: usize = 4;
// Bound the default partition directories on very small and very large hosts.
const MIN_DEFAULT_HASH_PARTITIONS: usize = 16;
const MAX_DEFAULT_HASH_PARTITIONS: usize = 256;
// Planning and adaptive join selection start with the same broadcast byte budget.
const DEFAULT_BROADCAST_BYTES: u64 = 32 * 1024 * 1024;
/// Fallback worker shuffle inbox/retention pool ceiling when neither an explicit stage memory
/// limit nor host/container memory capacity is available.
pub const DEFAULT_WORKER_INBOX_LIMIT_BYTES: usize = 2 * 1024 * 1024 * 1024;
const MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES: usize = 16 * 1024 * 1024 * 1024;
const MAX_DEFAULT_EXCHANGE_CREDIT_WINDOW_BYTES: usize = 128 * 1024 * 1024;

/// Derives the default worker shuffle inbox ceiling from host/container memory capacity (`15%`,
/// bounded by [`MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES`]), falling back to
/// [`DEFAULT_WORKER_INBOX_LIMIT_BYTES`] when memory capacity is unknown.
pub(crate) fn default_worker_inbox_limit_bytes() -> usize {
    match goose_ir::GlobalContext::current().memory_capacity_bytes() {
        Some(bytes) => {
            let pct = bytes / 100 * 15 + bytes % 100 * 15 / 100;
            pct.clamp(1, MAX_DEFAULT_WORKER_INBOX_LIMIT_BYTES)
        }
        None => DEFAULT_WORKER_INBOX_LIMIT_BYTES,
    }
}

fn default_exchange_credit_window_bytes(worker_inbox_limit_bytes: usize) -> usize {
    (worker_inbox_limit_bytes / 64)
        .clamp(1, MAX_DEFAULT_EXCHANGE_CREDIT_WINDOW_BYTES)
        .min((worker_inbox_limit_bytes / 2).max(1))
}

/// Observed build-to-probe byte ratio at which the adaptive build swap reverses a join.
pub const DEFAULT_AQE_SWAP_BUILD_RATIO: u64 = 3;

/// Default inline byte threshold for non-streaming terminal root stages before switching to
/// `ShufflePartitionStore` + `ResultPartitionPager`.
pub const DEFAULT_RESULT_PAGE_INLINE_THRESHOLD_BYTES: u64 = 1024 * 1024;

/// Experiment switches read once per default configuration: `GOOSE_AQE_DISABLE=1` turns off
/// adaptive stage planning, `GOOSE_AQE_SWAP_BUILD=0` disables the committed-input build swap and
/// `GOOSE_SPECULATION_DISABLE=1` turns off backup execution of straggling fragments.
fn env_flag(name: &str) -> bool {
    goose_ir::GlobalContext::current().env_var(name).as_deref() == Some("1")
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        let cpus = goose_ir::GlobalContext::current().available_parallelism();
        let worker_inbox_limit_bytes = default_worker_inbox_limit_bytes();
        let exchange_credit_window_bytes =
            default_exchange_credit_window_bytes(worker_inbox_limit_bytes);
        Self {
            dispatch_observer: None,
            num_drivers: cpus,
            morsel_size: 65_536,
            batch_size: 4_096,
            hash_partitions: cpus
                .saturating_mul(HASH_PARTITIONS_PER_DRIVER)
                .next_power_of_two()
                .clamp(MIN_DEFAULT_HASH_PARTITIONS, MAX_DEFAULT_HASH_PARTITIONS),
            compaction_threshold: 0.0,
            worker_inbox_limit_bytes,
            shuffle_force_spill: false,
            broadcast_threshold_bytes: DEFAULT_BROADCAST_BYTES,
            aqe_enabled: !env_flag("GOOSE_AQE_DISABLE"),
            aqe_broadcast_join_threshold_bytes: DEFAULT_BROADCAST_BYTES,
            aqe_target_stage_bytes_per_worker: 64 * 1024 * 1024,
            aqe_skew_bucket_min_bytes: 64 * 1024 * 1024,
            aqe_skew_factor: 8,
            aqe_swap_build_ratio: if goose_ir::GlobalContext::current()
                .env_var("GOOSE_AQE_SWAP_BUILD")
                .as_deref()
                == Some("0")
            {
                0
            } else {
                DEFAULT_AQE_SWAP_BUILD_RATIO
            },
            aqe_swap_build_min_bytes: 1024 * 1024,
            dynamic_work_lease_threshold: crate::distributed::work_lease::STATIC_LEASE_THRESHOLD,
            result_page_inline_threshold_bytes: Some(DEFAULT_RESULT_PAGE_INLINE_THRESHOLD_BYTES),
            virtual_shuffle_buckets: 64,
            pipeline_overlap_enabled: true,
            exchange_credit_window_bytes,
            memory_limit_bytes: None,
            remote_stage_memory_limit_bytes: None,
            query_deadline: Default::default(),
            scan_byte_budget: Default::default(),
            execution_mode: ExecutionMode::Local,
            stage_execution_mode: StageExecutionMode::Auto,
            shuffle_mode: ShuffleMode::Auto,
            shuffle_wire_compression: ShuffleWireCompression::Auto,
            shuffle_uri: None,
            shuffle_credentials: Vec::new(),
            object_store_coalesce_min_producers: 16,
            object_store_coalesce_max_cell_bytes: 4 * 1024 * 1024,
            speculation: SpeculationConfig {
                enabled: !env_flag("GOOSE_SPECULATION_DISABLE"),
                ..SpeculationConfig::default()
            },
            query_hash: None,
            distributed_worker_cores: None,
            distributed_worker_memory_limit_bytes: None,
            build_commit: None,
            max_recursion_iterations: DEFAULT_MAX_RECURSION_ITERATIONS,
            plan_overrides: PlanOverrides::default(),
            cost_profile: crate::planner::CostProfile::default(),
            fast_paths: FastPathSwitches::default(),
        }
    }
}

impl ExecutionConfig {
    /// Override the empirically calibrated physical [`CostProfile`](crate::planner::CostProfile).
    pub fn with_cost_profile(mut self, cost_profile: crate::planner::CostProfile) -> Self {
        self.cost_profile = cost_profile;
        self
    }

    pub(crate) fn aggregate_partitions(&self) -> usize {
        // Exchange partition counts are independent of local accumulator tables.
        let cap = self.hash_partitions.max(1);
        let desired = self
            .num_drivers
            .max(1)
            .saturating_mul(HASH_PARTITIONS_PER_DRIVER)
            .min(cap);
        let power = desired.checked_next_power_of_two().unwrap_or(usize::MAX);
        if power <= cap {
            power
        } else {
            1usize << cap.ilog2()
        }
    }

    pub(crate) fn target_morsel_bytes(&self) -> usize {
        // Reserve headroom for decoded inputs and operator state on each driver.
        const PER_DRIVER_BUDGET_DIVISOR: usize = 8;
        const PER_DRIVER_HOST_DIVISOR: usize = 16;
        const MIN_TARGET_MORSEL_BYTES: usize = 4 * 1024 * 1024;
        const DEFAULT_TARGET_MORSEL_BYTES: usize = 32 * 1024 * 1024;
        match self.memory_limit_bytes.filter(|&l| l < usize::MAX) {
            Some(limit) => (limit
                / self
                    .num_drivers
                    .max(1)
                    .saturating_mul(PER_DRIVER_BUDGET_DIVISOR))
            .clamp(MIN_TARGET_MORSEL_BYTES, DEFAULT_TARGET_MORSEL_BYTES),
            None => match goose_ir::GlobalContext::current().memory_capacity_bytes() {
                Some(capacity) => (capacity
                    / self
                        .num_drivers
                        .max(1)
                        .saturating_mul(PER_DRIVER_HOST_DIVISOR))
                .clamp(MIN_TARGET_MORSEL_BYTES, DEFAULT_TARGET_MORSEL_BYTES),
                None => DEFAULT_TARGET_MORSEL_BYTES,
            },
        }
    }

    pub fn stage_split_policy(&self, num_participants: usize) -> StageSplitPolicy {
        // Canonicalize to the wire widths before either local or remote workers see the policy.
        StageSplitPolicy {
            worker_ring: Default::default(),
            replay_off_owner: false,
            all_loopback: false,
            base_morsel_size: self.morsel_size.clamp(1, u32::MAX as usize),
            target_morsel_bytes: self.target_morsel_bytes(),
            target_drivers: num_participants
                .max(1)
                .saturating_mul(self.num_drivers.max(1))
                .min(u32::MAX as usize),
            work_lease: None,
            extended_scan_blooms: Vec::new(),
            result_page_inline_threshold_bytes: None,
        }
    }

    /// Scales `morsel_size` down automatically for wide unfiltered schemas so each morsel stays
    /// within a bounded per-driver memory budget while preserving whole-row-group Parquet scans
    /// on normal analytical widths and late-materialized filtered scans.
    pub(crate) fn effective_morsel_size(
        &self,
        schema: &goose_ir::Schema,
        projection: Option<&[usize]>,
        has_filters: bool,
    ) -> usize {
        Self::morsel_size_for_policy(&self.stage_split_policy(1), schema, projection, has_filters)
    }

    pub fn morsel_size_for_policy(
        policy: &StageSplitPolicy,
        schema: &goose_ir::Schema,
        projection: Option<&[usize]>,
        has_filters: bool,
    ) -> usize {
        let base = policy.base_morsel_size.max(1);
        if has_filters {
            // Filtered scans use late materialization (decoding only filter columns across the
            // morsel and emitting output in `batch_size` slices), so keeping `base` preserves
            // whole-row-group Parquet scanning without re-seeking/re-decompressing pages.
            return base;
        }
        let row_bytes = schema.projected_nominal_row_bytes(projection);
        let target_rows = (policy.target_morsel_bytes / row_bytes).max(4_096);
        target_rows.min(base)
    }

    pub fn with_num_drivers(mut self, num_drivers: usize) -> Self {
        self.num_drivers = num_drivers.max(1);
        self
    }

    pub fn with_max_recursion_iterations(mut self, iterations: u64) -> Self {
        self.max_recursion_iterations = iterations;
        self
    }

    pub fn with_morsel_size(mut self, morsel_size: usize) -> Self {
        self.morsel_size = morsel_size.max(1);
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_hash_partitions(mut self, hash_partitions: usize) -> Self {
        self.hash_partitions = hash_partitions.max(1).next_power_of_two();
        self
    }

    /// Effective pool size, including workers requested from the provisioner.
    pub fn planning_workers(&self, target_workers: usize) -> usize {
        match &self.execution_mode {
            ExecutionMode::Local => 1,
            ExecutionMode::DistributedInProcess { num_workers } => (*num_workers).max(1),
            ExecutionMode::DistributedTcp { worker_addrs } => {
                worker_addrs.len().max(target_workers).max(1)
            }
        }
    }

    pub fn with_execution_mode(mut self, mode: ExecutionMode) -> Self {
        self.execution_mode = mode;
        self
    }

    pub fn with_memory_limit_bytes(mut self, limit: Option<usize>) -> Self {
        self.memory_limit_bytes = limit;
        self
    }

    /// Diagnostic only: see [`ExecutionConfig::fast_paths`].
    pub fn with_disabled_fast_paths(mut self, disabled: FastPathSet) -> Self {
        self.fast_paths = FastPathSwitches::disabling(disabled);
        self
    }

    /// Dynamic broadcast threshold capped by the configured stage/query memory
    /// pool and cluster worker width. Forced repartitioning disables broadcasts.
    pub fn effective_broadcast_threshold_bytes(&self, workers: usize) -> u64 {
        if self.plan_overrides.join_distribution == JoinDistribution::Repartition {
            return 0;
        }
        let mem_limit = self
            .remote_stage_memory_limit_bytes
            .or(self.memory_limit_bytes)
            .filter(|&limit| limit < usize::MAX)
            .map(|limit| limit as u64);
        goose_ir::stats::effective_broadcast_threshold(
            self.broadcast_threshold_bytes,
            mem_limit,
            workers,
        )
    }
}
