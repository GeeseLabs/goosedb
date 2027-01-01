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

//! Opt-in per-query execution dataflow sampler (`goose-flow-v0` JSON Lines).
//!
//! Sampling requires a [`FlowSink`], `GOOSE_FLOW_SAMPLE_MS` (> 0) and `GOOSE_FLOW_SAMPLE_OUT`
//! (non-empty file path) in [`goose_ir::GlobalContext`]. When disabled, execution does not
//! allocate a registry, does not spawn a sampling thread, and skips per-batch decoded-byte
//! accounting.
//!
//! ## Field semantics (`goose-flow-v0`)
//! - Operator rows (`op: "n0"`..): cumulative `rows_in`, `rows_out`, `bytes_in`, `bytes_out`
//!   (decoded row-vector bytes; on `ParquetScan`, `bytes_in` reports compressed bytes scanned). For
//!   every non-scan operator, terminal `rows_in == sum(child.rows_out)` and `bytes_in ==
//!   sum(child.bytes_out)` (including pre-pruning build inputs on `HashJoin`).
//! - Worker rows (`op: null`):
//!   - `mem_bytes`: live query `MemoryPool` reserved bytes ("pool reserved": hash tables,
//!     aggregation states, sort/exchange/spill buffers; excludes transient streaming scan/decode
//!     working buffers and process RSS overhead).
//!   - `disk_bytes`: live on-disk spill bytes (`SpillRuntime::live_bytes()`, decremented on file
//!     drop).
//!   - `s3_bytes_read`: cumulative object-store GET bytes read.
//!   - `prefetch_bytes`: live buffered column-chunk bytes currently resident in prefetch queues.
//!   - `cpu_busy`: fraction in `[0.0, 1.0]` over the sampling interval relative to worker CPU
//!     capacity.
//!   - `threads` (optional): per-thread breakdown `[{"id", "cpu_busy", "op"}]` emitted on local
//!     worker rows when per-thread CPU clocks are available. `cpu_busy` is in `[0.0, 1.0]` for that
//!     OS thread over the sampling interval; `op` is the active plan node ID (`"n0"`..) or `null`
//!     when idle.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::PlanId;
use goose_vector::ScanByteBudget;
use goose_vector::SpillRuntime;
use goose_vector::WorkerScanSnapshot;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

pub const FLOW_SAMPLE_FORMAT: &str = "goose-flow-v0";
pub const FLOW_SAMPLE_MS_ENV: &str = "GOOSE_FLOW_SAMPLE_MS";
pub const FLOW_SAMPLE_OUT_ENV: &str = "GOOSE_FLOW_SAMPLE_OUT";

/// Host service that opens an independent trace for each query.
pub struct FlowSink {
    pub open: fn(&Path) -> std::io::Result<Box<dyn Write + Send>>,
}

impl goose_ir::runtime::Service for FlowSink {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.flow_sink;
}

/// Gates decoded-byte accounting on sampling in the active instance.
#[inline]
pub fn is_active() -> bool {
    crate::pool::try_active_driver_host().is_some_and(|host| is_active_for_host(&host))
}

#[inline]
pub fn is_active_for_host(host: &GlobalContext) -> bool {
    host.extension::<crate::ExecGlobalContext>()
        .is_some_and(|exec| exec.active_samplers.load(Ordering::Relaxed) != 0)
}

/// Record the active flow operator on the current OS thread for the duration of the guard.
#[inline]
pub(crate) fn enter_op(metrics: &OperatorMetrics) -> Option<goose_vector::ThreadFlowOpGuard> {
    if !is_active() {
        return None;
    }
    let op = metrics.flow_op();
    (op != goose_vector::NO_FLOW_OP).then(|| goose_vector::enter_thread_flow_op(op))
}

#[inline]
pub fn enter_op_for_host(
    host: &GlobalContext,
    metrics: &OperatorMetrics,
) -> Option<goose_vector::ThreadFlowOpGuard> {
    if !is_active_for_host(host) {
        return None;
    }
    let op = metrics.flow_op();
    (op != goose_vector::NO_FLOW_OP).then(|| goose_vector::enter_thread_flow_op(op))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowSampleConfig {
    pub sample_ms: u64,
    pub output_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowSampleConfigResolution {
    Disabled,
    Enabled(FlowSampleConfig),
    Invalid(String),
}

/// Resolve flow-sampling configuration from the active [`GlobalContext`], returning
/// [`FlowSampleConfigResolution::Invalid`] when `GOOSE_FLOW_SAMPLE_MS` is malformed or missing
/// `GOOSE_FLOW_SAMPLE_OUT`.
pub fn resolve_config_checked() -> FlowSampleConfigResolution {
    crate::pool::try_active_driver_host().map_or(FlowSampleConfigResolution::Disabled, |host| {
        resolve_config_checked_for_host(&host)
    })
}

pub fn resolve_config_checked_for_host(host: &GlobalContext) -> FlowSampleConfigResolution {
    let Some(raw_ms) = host.env_var(FLOW_SAMPLE_MS_ENV) else {
        return FlowSampleConfigResolution::Disabled;
    };
    let trimmed_ms = raw_ms.trim();
    if trimmed_ms.is_empty() {
        return FlowSampleConfigResolution::Disabled;
    }
    let Ok(sample_ms) = trimmed_ms.parse::<u64>() else {
        return FlowSampleConfigResolution::Invalid(format!(
            "Ignoring invalid {FLOW_SAMPLE_MS_ENV}={raw_ms:?}; expected positive integer milliseconds"
        ));
    };
    if sample_ms == 0 {
        return FlowSampleConfigResolution::Disabled;
    }
    let out = host.env_var(FLOW_SAMPLE_OUT_ENV);
    let Some(path) = out.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return FlowSampleConfigResolution::Invalid(format!(
            "{FLOW_SAMPLE_MS_ENV}={sample_ms} is set without {FLOW_SAMPLE_OUT_ENV}; flow sampling disabled"
        ));
    };
    if host.extension::<FlowSink>().is_none() {
        return FlowSampleConfigResolution::Disabled;
    }
    FlowSampleConfigResolution::Enabled(FlowSampleConfig {
        sample_ms,
        output_path: PathBuf::from(path),
    })
}

/// Resolve flow-sampling configuration from the active [`GlobalContext`].
///
/// Returns `None` when disabled or misconfigured (e.g. `GOOSE_FLOW_SAMPLE_MS > 0` without
/// `GOOSE_FLOW_SAMPLE_OUT`), never writing to an implicit path in the current working directory.
pub fn resolve_config() -> Option<FlowSampleConfig> {
    match resolve_config_checked() {
        FlowSampleConfigResolution::Enabled(cfg) => Some(cfg),
        FlowSampleConfigResolution::Disabled | FlowSampleConfigResolution::Invalid(_) => None,
    }
}

pub fn resolve_config_for_host(host: &GlobalContext) -> Option<FlowSampleConfig> {
    match resolve_config_checked_for_host(host) {
        FlowSampleConfigResolution::Enabled(cfg) => Some(cfg),
        FlowSampleConfigResolution::Disabled | FlowSampleConfigResolution::Invalid(_) => None,
    }
}

/// Deterministic 64-bit FNV-1a hex digest used for `query_hash` (never storing raw SQL text).
pub fn hash_query_text(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

pub fn default_build_commit() -> &'static str {
    option_env!("GOOSE_BUILD_COMMIT").unwrap_or("unknown")
}

#[derive(Debug, Clone)]
pub struct FlowPlanNode {
    pub id: String,
    pub kind: String,
    pub table: Option<String>,
    pub pipeline: usize,
    pub children: Vec<String>,
    pub is_scan: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct OperatorSample {
    pub rows_in: u64,
    pub rows_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// Per-query live operator metrics registry.
///
/// Locked once per operator creation when registering an [`Arc<OperatorMetrics>`]; the background
/// sampling thread reads registered handles under a shared read lock and performs relaxed atomic
/// loads only.
pub struct FlowRegistry {
    nodes: Vec<FlowPlanNode>,
    slots_by_plan: Vec<Option<usize>>,
    slots: Vec<RwLock<Vec<Arc<OperatorMetrics>>>>,
}

impl FlowRegistry {
    pub fn from_plan(plan: &PhysicalPlan) -> Arc<Self> {
        let mut nodes = Vec::new();
        let mut slots_by_plan = Vec::new();
        FlowPlanNode::collect(
            plan,
            &mut nodes,
            &mut slots_by_plan,
            &mut HashMap::new(),
            &mut 0,
        );
        let slots = (0..nodes.len()).map(|_| RwLock::new(Vec::new())).collect();
        Arc::new(Self {
            nodes,
            slots_by_plan,
            slots,
        })
    }

    pub fn nodes(&self) -> &[FlowPlanNode] {
        &self.nodes
    }

    /// A copied subtree retains its original occurrence in the plan.
    pub fn register_plan(&self, id: PlanId, metrics: &Arc<OperatorMetrics>) {
        let Some(&Some(idx)) = self.slots_by_plan.get(id.as_usize()) else {
            return;
        };
        metrics.set_plan_id(id);
        metrics.set_flow_op(idx);
        let mut slot = self.slots[idx].write();
        if !slot.iter().any(|existing| Arc::ptr_eq(existing, metrics)) {
            slot.push(Arc::clone(metrics));
        }
    }

    pub fn sample_node(&self, idx: usize) -> OperatorSample {
        let is_scan = self.nodes[idx].is_scan;
        let slot = self.slots[idx].read();
        let mut out = OperatorSample::default();
        for metrics in slot.iter() {
            let snap = metrics.snapshot();
            let rows_in = if is_scan && snap.rows_in == 0 {
                snap.rows_out
            } else {
                snap.rows_in
            };
            let bytes_in = if is_scan && snap.bytes_in == 0 {
                snap.bytes_scanned
            } else {
                snap.bytes_in
            };
            out.rows_in = out.rows_in.saturating_add(rows_in);
            out.rows_out = out.rows_out.saturating_add(snap.rows_out);
            out.bytes_in = out.bytes_in.saturating_add(bytes_in);
            out.bytes_out = out.bytes_out.saturating_add(snap.output_bytes);
        }
        out
    }
}

impl FlowPlanNode {
    /// Keep the physical preorder for IDs and emit the child-first order
    /// expected by live flow readers. Non-executing wrappers have no slot.
    #[stacksafe::stacksafe]
    fn collect(
        plan: &PhysicalPlan,
        nodes: &mut Vec<Self>,
        slots: &mut Vec<Option<usize>>,
        ctes: &mut HashMap<u64, usize>,
        next_pipeline: &mut usize,
    ) -> (usize, bool) {
        use PhysicalPlan as P;
        let id = PlanId::new(u32::try_from(slots.len()).expect("plan exceeds u32 nodes"));
        slots.push(None);
        let mut inputs = Vec::new();
        plan.for_each_child(|child| {
            let result = Self::collect(child, nodes, slots, ctes, next_pipeline);
            match plan {
                P::WithCtes { ctes: defs, .. } if inputs.len() < defs.len() => {
                    ctes.insert(defs[inputs.len()].id, result.0);
                }
                P::RecursiveUnion { id, .. } if inputs.is_empty() => {
                    ctes.insert(*id, result.0);
                }
                _ => {}
            }
            inputs.push(result);
        });
        if matches!(plan, P::WithCtes { .. } | P::OrderedProducer { .. }) {
            return *inputs.last().expect("operator body");
        }
        let reuse = match plan {
            P::RecursiveUnion { .. } => None,
            P::Union { .. } => inputs.iter().find(|(_, blocking)| !blocking),
            _ => inputs.first().filter(|(_, blocking)| !blocking),
        };
        let pipeline = reuse
            .map(|&(slot, _)| nodes[slot].pipeline)
            .unwrap_or_else(|| {
                let pipe = *next_pipeline;
                *next_pipeline += 1;
                pipe
            });
        if let P::CteRef { id, .. } = plan
            && let Some(&root) = ctes.get(id)
        {
            inputs.push((root, true));
        }
        let children = inputs
            .into_iter()
            .map(|(slot, _)| nodes[slot].id.clone())
            .collect();
        let table = if let P::Scan { spec } = plan {
            Some(spec.table_name.clone())
        } else {
            None
        };
        let blocking = matches!(
            plan,
            P::RecursiveUnion { .. }
                | P::HashAgg { .. }
                | P::Sort { .. }
                | P::TopN { .. }
                | P::Window { .. }
                | P::Distinct { .. }
                | P::Exchange { .. }
        );
        let slot = nodes.len();
        slots[id.as_usize()] = Some(slot);
        nodes.push(Self {
            id: format!("n{id}"),
            kind: Self::label(plan),
            is_scan: table.is_some(),
            table,
            pipeline,
            children,
        });
        (slot, blocking)
    }

    fn label(plan: &PhysicalPlan) -> String {
        use PhysicalPlan as P;
        match plan {
            P::Scan { .. } => "ParquetScan",
            P::Values { .. } => "Values",
            P::EmptyRelation { .. } => "EmptyRelation",
            P::ExchangeSource { .. } => "ExchangeSource",
            P::CteRef { .. } => "CteRef",
            P::Filter { .. } => "Filter",
            P::Project { .. } => "Project",
            P::Limit { .. } => "Limit",
            P::Unnest { .. } => "Unnest",
            P::Expand { .. } => "Expand",
            P::Sink { .. } => "Sink",
            P::HashAgg { mode, .. } => match mode {
                HashAggMode::Partial => "HashAggregate(partial)",
                HashAggMode::Final => "HashAggregate(final)",
                HashAggMode::Single => "HashAggregate",
                HashAggMode::Rollup => "HashAggregate(rollup)",
                HashAggMode::RollupPartial(_) => "HashAggregate(rollup-partial)",
                HashAggMode::RollupPrunedPartial(_) => "HashAggregate(rollup-pruned-partial)",
            },
            P::Sort { .. } => "Sort",
            P::TopN { .. } => "TopN",
            P::Window { .. } => "Window",
            P::Distinct { partial: true, .. } => "Distinct(partial)",
            P::Distinct { .. } => "Distinct",
            P::Exchange { .. } => "Exchange",
            P::HashJoin { right, .. } => {
                let tables = right.base_tables();
                if tables.len() == 1 {
                    return format!("HashJoin({})", tables[0]);
                }
                "HashJoin"
            }
            P::AsofJoin { .. } => "AsofJoin",
            P::Union { .. } => "Union",
            P::RecursiveUnion { .. } => "RecursiveUnion",
            P::WithCtes { .. } | P::OrderedProducer { .. } => unreachable!("transparent input"),
        }
        .to_owned()
    }
}

/// Shared store of latest per-worker resource snapshots fed by distributed `ReadStaticProgress`.
#[derive(Default)]
pub struct DistributedFlowWorkers {
    workers: Vec<String>,
    snapshots: Mutex<BTreeMap<String, WorkerScanSnapshot>>,
}

impl DistributedFlowWorkers {
    pub fn new(worker_addrs: &[String]) -> Arc<Self> {
        Arc::new(Self {
            workers: worker_addrs.to_vec(),
            snapshots: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn update(&self, addr: &str, snapshot: WorkerScanSnapshot) {
        self.snapshots.lock().insert(addr.to_owned(), snapshot);
    }

    fn worker_ids(&self) -> Vec<String> {
        (0..self.workers.len()).map(|i| format!("w{i}")).collect()
    }

    fn snapshot_all(&self) -> Vec<(String, WorkerScanSnapshot)> {
        let map = self.snapshots.lock();
        self.workers
            .iter()
            .enumerate()
            .map(|(i, addr)| {
                let snap = map.get(addr).cloned().unwrap_or_default();
                (format!("w{i}"), snap)
            })
            .collect()
    }
}

enum WorkerSource {
    Local {
        pool: Arc<MemoryPool>,
        spill: Option<Arc<dyn SpillRuntime>>,
        budget: ScanByteBudget,
    },
    Distributed {
        workers: Arc<DistributedFlowWorkers>,
    },
}

struct CpuTracker {
    prev_ns: Option<u64>,
    prev_t_ns: u64,
}

impl CpuTracker {
    fn new() -> Self {
        Self {
            prev_ns: None,
            prev_t_ns: 0,
        }
    }

    fn compute(&mut self, t_ns: u64, sample: Option<(u64, u64)>) -> f64 {
        let Some((cpu_ns, cores)) = sample else {
            return 0.0;
        };
        let dt_ns = t_ns.saturating_sub(self.prev_t_ns);
        let prev = self.prev_ns.replace(cpu_ns);
        self.prev_t_ns = t_ns;
        let Some(prev_ns) = prev else {
            if t_ns == 0 || cores == 0 {
                return 0.0;
            }
            return (cpu_ns as f64 / (t_ns as f64 * cores as f64)).clamp(0.0, 1.0);
        };
        if dt_ns == 0 || cores == 0 {
            return 0.0;
        }
        let dc_ns = cpu_ns.saturating_sub(prev_ns);
        (dc_ns as f64 / (dt_ns as f64 * cores as f64)).clamp(0.0, 1.0)
    }
}

pub(crate) struct ThreadCpuTracker {
    prev_ns: HashMap<String, u64>,
    prev_t_ns: u64,
    initialized: bool,
}

impl ThreadCpuTracker {
    pub(crate) fn new() -> Self {
        Self {
            prev_ns: HashMap::new(),
            prev_t_ns: 0,
            initialized: false,
        }
    }

    pub(crate) fn compute<'a>(
        &mut self,
        t_ns: u64,
        snapshots: Option<Vec<goose_vector::ThreadCpuSnapshot>>,
        nodes: &'a [FlowPlanNode],
    ) -> Vec<ThreadHeatSample<'a>> {
        let Some(mut snapshots) = snapshots else {
            return Vec::new();
        };
        snapshots.sort_by(|a, b| thread_sort_key(&a.id).cmp(&thread_sort_key(&b.id)));
        let dt_ns = if self.initialized {
            t_ns.saturating_sub(self.prev_t_ns)
        } else {
            t_ns
        };
        self.prev_t_ns = t_ns;
        self.initialized = true;

        let mut out = Vec::with_capacity(snapshots.len());
        for snap in snapshots {
            let prev = self
                .prev_ns
                .insert(snap.id.clone(), snap.cpu_ns)
                .unwrap_or(0);
            let cpu_busy = if dt_ns == 0 {
                0.0
            } else {
                let dc_ns = snap.cpu_ns.saturating_sub(prev);
                (dc_ns as f64 / dt_ns as f64).clamp(0.0, 1.0)
            };
            let op_idx = if snap.active && snap.active_op.is_some() {
                snap.active_op
            } else if cpu_busy >= 0.005 {
                snap.last_op
            } else {
                None
            };
            let op = op_idx.and_then(|idx| nodes.get(idx as usize).map(|n| n.id.as_str()));
            out.push(ThreadHeatSample {
                id: snap.id,
                cpu_busy,
                op,
            });
        }
        out
    }
}

fn thread_sort_key(id: &str) -> (u8, usize, &str) {
    if let Some(rest) = id.strip_prefix("goose-worker-")
        && let Ok(idx) = rest.parse::<usize>()
    {
        return (1, idx, id);
    }
    if id == "main" {
        return (0, 0, id);
    }
    (0, 1, id)
}

pub(crate) struct ThreadHeatSample<'a> {
    pub(crate) id: String,
    pub(crate) cpu_busy: f64,
    pub(crate) op: Option<&'a str>,
}

struct SamplerStop {
    stopped: Mutex<bool>,
    wake: Condvar,
}

/// Active background flow sampler.
///
/// Emits a `goose-flow-v0` header immediately, writes periodic samples every `sample_ms`, and
/// writes one terminal sample on [`Self::finish`] (or [`Drop`]) before joining the thread and
/// flushing the output file.
pub struct FlowSampler {
    owner: Arc<crate::ExecGlobalContext>,
    registry: Arc<FlowRegistry>,
    stop: Arc<SamplerStop>,
    handle: Option<JoinHandle<()>>,
}

impl FlowSampler {
    pub fn start_local(
        plan: &PhysicalPlan,
        pool: Arc<MemoryPool>,
        spill: Option<Arc<dyn SpillRuntime>>,
        budget: ScanByteBudget,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let host = pool
            .host()
            .cloned()
            .or_else(crate::pool::try_active_driver_host)?;
        Self::start_local_for_host(host, plan, pool, spill, budget, query_hash, build_commit)
    }

    pub fn start_local_for_host(
        host: Arc<GlobalContext>,
        plan: &PhysicalPlan,
        pool: Arc<MemoryPool>,
        spill: Option<Arc<dyn SpillRuntime>>,
        budget: ScanByteBudget,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        Self::start_with_source(
            host,
            plan,
            WorkerSource::Local {
                pool,
                spill,
                budget,
            },
            vec!["w0".to_string()],
            query_hash,
            build_commit,
        )
    }

    pub fn start_distributed(
        plan: &PhysicalPlan,
        workers: Arc<DistributedFlowWorkers>,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let host = crate::pool::try_active_driver_host()?;
        Self::start_distributed_for_host(host, plan, workers, query_hash, build_commit)
    }

    pub fn start_distributed_for_host(
        host: Arc<GlobalContext>,
        plan: &PhysicalPlan,
        workers: Arc<DistributedFlowWorkers>,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let worker_ids = workers.worker_ids();
        Self::start_with_source(
            host,
            plan,
            WorkerSource::Distributed { workers },
            worker_ids,
            query_hash,
            build_commit,
        )
    }

    fn start_with_source(
        host: Arc<GlobalContext>,
        plan: &PhysicalPlan,
        source: WorkerSource,
        worker_ids: Vec<String>,
        query_hash: Option<&str>,
        build_commit: Option<&str>,
    ) -> Option<Self> {
        let cfg = resolve_config_for_host(&host)?;
        let registry = FlowRegistry::from_plan(plan);
        let query_hash = query_hash
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| hash_query_text(&plan.display_tree()));
        let commit = build_commit
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| default_build_commit().to_owned());
        Self::spawn(host, cfg, registry, source, worker_ids, query_hash, commit)
    }

    fn spawn(
        host: Arc<GlobalContext>,
        cfg: FlowSampleConfig,
        registry: Arc<FlowRegistry>,
        source: WorkerSource,
        worker_ids: Vec<String>,
        query_hash: String,
        commit: String,
    ) -> Option<Self> {
        let sink = host.extension::<FlowSink>()?;
        let owner = host.service_or_init(crate::ExecGlobalContext::for_host);
        let mut writer = (sink.open)(&cfg.output_path).ok()?;
        let mut line = String::with_capacity(1024);
        write_header(
            &mut line,
            &query_hash,
            &commit,
            cfg.sample_ms,
            &worker_ids,
            registry.nodes(),
        );
        if writer.write_all(line.as_bytes()).is_err() {
            return None;
        }
        let _ = writer.flush();

        let stop = Arc::new(SamplerStop {
            stopped: Mutex::new(false),
            wake: Condvar::new(),
        });
        let thread_stop = Arc::clone(&stop);
        let thread_registry = Arc::clone(&registry);
        let interval = Duration::from_millis(cfg.sample_ms);
        let started = Instant::now();

        let handle = std::thread::Builder::new()
            .name("goose-flow-sampler".to_string())
            .spawn(move || {
                let _host = host.enter();
                let mut buf = String::with_capacity(2048);
                let mut cpu_trackers: HashMap<String, CpuTracker> = HashMap::new();
                let mut thread_tracker = ThreadCpuTracker::new();
                let mut tick = || {
                    emit_tick(
                        &mut writer,
                        &mut buf,
                        started,
                        &thread_registry,
                        &source,
                        &mut cpu_trackers,
                        &mut thread_tracker,
                    );
                    let _ = writer.flush();
                };
                // Emit t_ms=0 baseline sample immediately.
                tick();

                let mut guard = thread_stop.stopped.lock();
                while !*guard {
                    let _ = thread_stop.wake.wait_for(&mut guard, interval);
                    if *guard {
                        break;
                    }
                    drop(guard);
                    tick();
                    guard = thread_stop.stopped.lock();
                }
                drop(guard);
                // Emit final terminal sample so final cumulative counters reconcile with profile.
                tick();
            });

        match handle {
            Ok(handle) => {
                owner.active_samplers.fetch_add(1, Ordering::Relaxed);
                Some(Self {
                    owner,
                    registry,
                    stop,
                    handle: Some(handle),
                })
            }
            Err(_) => None,
        }
    }

    pub fn registry(&self) -> Arc<FlowRegistry> {
        Arc::clone(&self.registry)
    }

    pub fn finish(&mut self) {
        {
            let mut stopped = self.stop.stopped.lock();
            if !*stopped {
                *stopped = true;
                self.stop.wake.notify_all();
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
            self.owner.active_samplers.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Drop for FlowSampler {
    fn drop(&mut self) {
        self.finish();
    }
}

fn emit_tick(
    writer: &mut dyn Write,
    buf: &mut String,
    started: Instant,
    registry: &FlowRegistry,
    source: &WorkerSource,
    cpu_trackers: &mut HashMap<String, CpuTracker>,
    thread_tracker: &mut ThreadCpuTracker,
) {
    let elapsed = started.elapsed();
    let t_ns = elapsed.as_nanos() as u64;
    let t_ms = elapsed.as_millis() as u64;
    buf.clear();

    match source {
        WorkerSource::Local {
            pool,
            spill,
            budget,
        } => {
            emit_operator_rows(buf, t_ms, "w0", registry);
            let mem_bytes = pool.reserved_bytes() as u64;
            let disk_bytes = spill.as_ref().map_or(0, |rt| rt.live_bytes());
            let s3_bytes_read = budget.s3_bytes_read();
            let prefetch_bytes = budget.prefetch_resident_bytes();
            let cpu_busy = cpu_trackers
                .entry("w0".to_string())
                .or_insert_with(CpuTracker::new)
                .compute(t_ns, budget.query_cpu());
            let threads =
                thread_tracker.compute(t_ns, budget.query_thread_cpus(), registry.nodes());
            write_worker_row(
                buf,
                WorkerRow {
                    t_ms,
                    worker: "w0",
                    mem_bytes,
                    disk_bytes,
                    s3_bytes_read,
                    prefetch_bytes,
                    cpu_busy,
                    threads: &threads,
                },
            );
        }
        WorkerSource::Distributed { workers } => {
            for (worker_id, snap) in workers.snapshot_all() {
                let cpu_busy = cpu_trackers
                    .entry(worker_id.clone())
                    .or_insert_with(CpuTracker::new)
                    .compute(t_ns, snap.cpu);
                write_worker_row(
                    buf,
                    WorkerRow {
                        t_ms,
                        worker: &worker_id,
                        mem_bytes: snap.mem_bytes,
                        disk_bytes: snap.live_disk_bytes,
                        s3_bytes_read: snap.s3_bytes_read,
                        prefetch_bytes: snap.prefetch_bytes,
                        cpu_busy,
                        threads: &[],
                    },
                );
            }
        }
    }

    let _ = writer.write_all(buf.as_bytes());
}

fn emit_operator_rows(buf: &mut String, t_ms: u64, worker: &str, registry: &FlowRegistry) {
    for (idx, node) in registry.nodes().iter().enumerate() {
        let sample = registry.sample_node(idx);
        let _ = write!(buf, "{{\"t_ms\":{t_ms},\"worker\":");
        write_json_str(buf, worker);
        buf.push_str(",\"op\":");
        write_json_str(buf, &node.id);
        buf.push_str(",\"kind\":");
        write_json_str(buf, &node.kind);
        let _ = writeln!(
            buf,
            ",\"rows_in\":{},\"rows_out\":{},\"bytes_in\":{},\"bytes_out\":{}}}",
            sample.rows_in, sample.rows_out, sample.bytes_in, sample.bytes_out
        );
    }
}

struct WorkerRow<'a> {
    t_ms: u64,
    worker: &'a str,
    mem_bytes: u64,
    disk_bytes: u64,
    s3_bytes_read: u64,
    prefetch_bytes: u64,
    cpu_busy: f64,
    threads: &'a [ThreadHeatSample<'a>],
}

fn write_worker_row(buf: &mut String, row: WorkerRow<'_>) {
    let _ = write!(buf, "{{\"t_ms\":{},\"worker\":", row.t_ms);
    write_json_str(buf, row.worker);
    let _ = write!(
        buf,
        ",\"op\":null,\"mem_bytes\":{},\"disk_bytes\":{},\"s3_bytes_read\":{},\"prefetch_bytes\":{},\"cpu_busy\":{:.4}",
        row.mem_bytes, row.disk_bytes, row.s3_bytes_read, row.prefetch_bytes, row.cpu_busy
    );
    if !row.threads.is_empty() {
        buf.push_str(",\"threads\":[");
        for (i, t) in row.threads.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str("{\"id\":");
            write_json_str(buf, &t.id);
            let _ = write!(buf, ",\"cpu_busy\":{:.4},\"op\":", t.cpu_busy);
            match t.op {
                Some(op) => write_json_str(buf, op),
                None => buf.push_str("null"),
            }
            buf.push('}');
        }
        buf.push(']');
    }
    buf.push_str("}\n");
}

fn write_header(
    buf: &mut String,
    query_hash: &str,
    commit: &str,
    sample_ms: u64,
    workers: &[String],
    plan: &[FlowPlanNode],
) {
    buf.clear();
    buf.push_str("{\"header\":{\"format\":");
    write_json_str(buf, FLOW_SAMPLE_FORMAT);
    buf.push_str(",\"synthetic\":false,\"query_hash\":");
    write_json_str(buf, query_hash);
    buf.push_str(",\"commit\":");
    write_json_str(buf, commit);
    let _ = write!(buf, ",\"sample_ms\":{sample_ms},\"workers\":[");
    for (i, worker) in workers.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        write_json_str(buf, worker);
    }
    buf.push_str("],\"plan\":[");
    for (i, node) in plan.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        buf.push_str("{\"id\":");
        write_json_str(buf, &node.id);
        buf.push_str(",\"kind\":");
        write_json_str(buf, &node.kind);
        if let Some(table) = &node.table {
            buf.push_str(",\"table\":");
            write_json_str(buf, table);
        }
        let _ = write!(buf, ",\"pipeline\":{},\"children\":[", node.pipeline);
        for (j, child) in node.children.iter().enumerate() {
            if j > 0 {
                buf.push(',');
            }
            write_json_str(buf, child);
        }
        buf.push_str("]}");
    }
    buf.push_str("]}}\n");
}

fn write_json_str(buf: &mut String, s: &str) {
    buf.push('"');
    for ch in s.chars() {
        match ch {
            '"' => buf.push_str("\\\""),
            '\\' => buf.push_str("\\\\"),
            '\n' => buf.push_str("\\n"),
            '\r' => buf.push_str("\\r"),
            '\t' => buf.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(buf, "\\u{:04x}", c as u32);
            }
            c => buf.push(c),
        }
    }
    buf.push('"');
}
