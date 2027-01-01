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
use goose_ir::TableScanSpec;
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
    plan_ptrs: RwLock<HashMap<usize, usize>>,
    spec_ptrs: RwLock<HashMap<usize, usize>>,
    slots: Vec<RwLock<Vec<Arc<OperatorMetrics>>>>,
}

impl FlowRegistry {
    pub fn from_plan(plan: &PhysicalPlan) -> Arc<Self> {
        let mut builder = PlanDagBuilder::default();
        builder.build(plan);
        let slots = (0..builder.nodes.len())
            .map(|_| RwLock::new(Vec::new()))
            .collect();
        Arc::new(Self {
            nodes: builder.nodes,
            plan_ptrs: RwLock::new(builder.plan_ptrs),
            spec_ptrs: RwLock::new(builder.spec_ptrs),
            slots,
        })
    }

    pub fn nodes(&self) -> &[FlowPlanNode] {
        &self.nodes
    }

    /// Map a cloned CTE physical plan tree back to the node IDs assigned during
    /// [`Self::from_plan`].
    pub fn register_cloned_subtree(&self, original: &PhysicalPlan, cloned: &PhysicalPlan) {
        let mut pairs = Vec::new();
        let mut spec_pairs = Vec::new();
        collect_plan_clone_pairs(original, cloned, &mut pairs, &mut spec_pairs);
        {
            let mut ptrs = self.plan_ptrs.write();
            for (orig_ptr, clone_ptr) in pairs {
                if let Some(&idx) = ptrs.get(&orig_ptr) {
                    ptrs.insert(clone_ptr, idx);
                }
            }
        }
        if !spec_pairs.is_empty() {
            let mut specs = self.spec_ptrs.write();
            for (orig_ptr, clone_ptr) in spec_pairs {
                if let Some(&idx) = specs.get(&orig_ptr) {
                    specs.insert(clone_ptr, idx);
                }
            }
        }
    }

    pub fn register_plan(&self, plan: &PhysicalPlan, metrics: &Arc<OperatorMetrics>) {
        let ptr = std::ptr::from_ref(plan) as usize;
        let idx = self.plan_ptrs.read().get(&ptr).copied();
        if let Some(idx) = idx {
            self.push_metrics(idx, metrics);
        }
    }

    pub fn register_scan(&self, spec: &TableScanSpec, metrics: &Arc<OperatorMetrics>) {
        let ptr = std::ptr::from_ref(spec) as usize;
        let idx = self.spec_ptrs.read().get(&ptr).copied();
        if let Some(idx) = idx {
            self.push_metrics(idx, metrics);
        }
    }

    fn push_metrics(&self, idx: usize, metrics: &Arc<OperatorMetrics>) {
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

fn collect_plan_clone_pairs(
    orig: &PhysicalPlan,
    cloned: &PhysicalPlan,
    pairs: &mut Vec<(usize, usize)>,
    spec_pairs: &mut Vec<(usize, usize)>,
) {
    pairs.push((
        std::ptr::from_ref(orig) as usize,
        std::ptr::from_ref(cloned) as usize,
    ));
    if let (PhysicalPlan::Scan { spec: orig_spec }, PhysicalPlan::Scan { spec: clone_spec }) =
        (orig, cloned)
    {
        spec_pairs.push((
            std::ptr::from_ref(orig_spec) as usize,
            std::ptr::from_ref(clone_spec) as usize,
        ));
    }
    let mut orig_children = Vec::new();
    orig.for_each_child(|c| orig_children.push(c));
    let mut clone_children = Vec::new();
    cloned.for_each_child(|c| clone_children.push(c));
    for (oc, cc) in orig_children.into_iter().zip(clone_children) {
        collect_plan_clone_pairs(oc, cc, pairs, spec_pairs);
    }
}

#[derive(Default)]
struct PlanDagBuilder {
    nodes: Vec<FlowPlanNode>,
    plan_ptrs: HashMap<usize, usize>,
    spec_ptrs: HashMap<usize, usize>,
    cte_roots: HashMap<u64, String>,
    next_pipeline: usize,
}

impl PlanDagBuilder {
    fn alloc_pipeline(&mut self) -> usize {
        let id = self.next_pipeline;
        self.next_pipeline += 1;
        id
    }

    fn build(&mut self, plan: &PhysicalPlan) -> (String, usize, bool) {
        match plan {
            PhysicalPlan::WithCtes { ctes, body } => {
                for cte in ctes {
                    let (root_id, _, _) = self.build(&cte.plan);
                    self.cte_roots.insert(cte.id, root_id);
                }
                self.build(body)
            }
            PhysicalPlan::OrderedProducer { input } => self.build(input),
            PhysicalPlan::RecursiveUnion { id, base, step, .. } => {
                let (base_id, _, _) = self.build(base);
                self.cte_roots.insert(*id, base_id.clone());
                let (step_id, _, _) = self.build(step);
                let pipe = self.alloc_pipeline();
                let kind = "RecursiveUnion".to_string();
                let idx = self.push_node(plan, kind, None, pipe, vec![base_id, step_id], false);
                (self.nodes[idx].id.clone(), pipe, true)
            }
            PhysicalPlan::Scan { spec } => {
                let (id, pipe, idx) = self.push_leaf(
                    plan,
                    "ParquetScan",
                    Some(spec.table_name.clone()),
                    Vec::new(),
                    true,
                );
                self.spec_ptrs
                    .insert(std::ptr::from_ref(spec) as usize, idx);
                (id, pipe, false)
            }
            PhysicalPlan::Values { .. } => {
                let (id, pipe, _) = self.push_leaf(plan, "Values", None, Vec::new(), false);
                (id, pipe, false)
            }
            PhysicalPlan::EmptyRelation { .. } => {
                let (id, pipe, _) = self.push_leaf(plan, "EmptyRelation", None, Vec::new(), false);
                (id, pipe, false)
            }
            PhysicalPlan::ExchangeSource { .. } => {
                let (id, pipe, _) = self.push_leaf(plan, "ExchangeSource", None, Vec::new(), false);
                (id, pipe, false)
            }
            PhysicalPlan::CteRef { id, .. } => {
                let children = self.cte_roots.get(id).cloned().into_iter().collect();
                let (node_id, pipe, _) = self.push_leaf(plan, "CteRef", None, children, false);
                (node_id, pipe, false)
            }
            PhysicalPlan::Filter { input, .. } => self.build_unary(plan, input, "Filter", false),
            PhysicalPlan::Project { input, .. } => self.build_unary(plan, input, "Project", false),
            PhysicalPlan::Limit { input, .. } => self.build_unary(plan, input, "Limit", false),
            PhysicalPlan::Unnest { input, .. } => self.build_unary(plan, input, "Unnest", false),
            PhysicalPlan::Expand { input, .. } => self.build_unary(plan, input, "Expand", false),
            PhysicalPlan::Sink { input, .. } => self.build_unary(plan, input, "Sink", false),
            PhysicalPlan::HashAgg { input, mode, .. } => {
                let kind = match mode {
                    HashAggMode::Partial => "HashAggregate(partial)",
                    HashAggMode::Final => "HashAggregate(final)",
                    HashAggMode::Single => "HashAggregate",
                    HashAggMode::Rollup => "HashAggregate(rollup)",
                    HashAggMode::RollupPartial(_) => "HashAggregate(rollup-partial)",
                    HashAggMode::RollupPrunedPartial(_) => "HashAggregate(rollup-pruned-partial)",
                };
                self.build_unary(plan, input, kind, true)
            }
            PhysicalPlan::Sort { input, .. } => self.build_unary(plan, input, "Sort", true),
            PhysicalPlan::TopN { input, .. } => self.build_unary(plan, input, "TopN", true),
            PhysicalPlan::Window { input, .. } => self.build_unary(plan, input, "Window", true),
            PhysicalPlan::Distinct { input, partial } => {
                let kind = if *partial {
                    "Distinct(partial)"
                } else {
                    "Distinct"
                };
                self.build_unary(plan, input, kind, true)
            }
            PhysicalPlan::Exchange { input, .. } => self.build_unary(plan, input, "Exchange", true),
            PhysicalPlan::HashJoin { left, right, .. } => {
                let right_tables = right.base_tables();
                let kind = if right_tables.len() == 1 {
                    format!("HashJoin({})", right_tables[0])
                } else {
                    "HashJoin".to_string()
                };
                self.build_binary(plan, left, right, kind)
            }
            PhysicalPlan::AsofJoin { left, right, .. } => {
                self.build_binary(plan, left, right, "AsofJoin".to_string())
            }
            PhysicalPlan::Union { inputs, .. } => {
                let mut children = Vec::with_capacity(inputs.len());
                let mut pipe = None;
                for input in inputs {
                    let (cid, cpipe, cbroke) = self.build(input);
                    children.push(cid);
                    if pipe.is_none() && !cbroke {
                        pipe = Some(cpipe);
                    }
                }
                let pipe = pipe.unwrap_or_else(|| self.alloc_pipeline());
                let idx = self.push_node(plan, "Union".to_string(), None, pipe, children, false);
                (self.nodes[idx].id.clone(), pipe, false)
            }
        }
    }

    fn push_leaf(
        &mut self,
        plan: &PhysicalPlan,
        kind: &str,
        table: Option<String>,
        children: Vec<String>,
        is_scan: bool,
    ) -> (String, usize, usize) {
        let pipe = self.alloc_pipeline();
        let idx = self.push_node(plan, kind.to_string(), table, pipe, children, is_scan);
        (self.nodes[idx].id.clone(), pipe, idx)
    }

    fn build_binary(
        &mut self,
        plan: &PhysicalPlan,
        left: &PhysicalPlan,
        right: &PhysicalPlan,
        kind: String,
    ) -> (String, usize, bool) {
        // Build side runs before probe; visit build first so build nodes precede probe.
        let (right_id, _, _) = self.build(right);
        let (left_id, left_pipe, left_broke) = self.build(left);
        let pipe = if left_broke {
            self.alloc_pipeline()
        } else {
            left_pipe
        };
        let idx = self.push_node(plan, kind, None, pipe, vec![left_id, right_id], false);
        (self.nodes[idx].id.clone(), pipe, false)
    }

    fn build_unary(
        &mut self,
        plan: &PhysicalPlan,
        input: &PhysicalPlan,
        kind: &str,
        breaks_after: bool,
    ) -> (String, usize, bool) {
        let (child_id, child_pipe, child_broke) = self.build(input);
        let pipe = if child_broke {
            self.alloc_pipeline()
        } else {
            child_pipe
        };
        let idx = self.push_node(plan, kind.to_string(), None, pipe, vec![child_id], false);
        (self.nodes[idx].id.clone(), pipe, breaks_after)
    }

    fn push_node(
        &mut self,
        plan: &PhysicalPlan,
        kind: String,
        table: Option<String>,
        pipeline: usize,
        children: Vec<String>,
        is_scan: bool,
    ) -> usize {
        let idx = self.nodes.len();
        let id = format!("n{idx}");
        self.nodes.push(FlowPlanNode {
            id,
            kind,
            table,
            pipeline,
            children,
            is_scan,
        });
        self.plan_ptrs
            .insert(std::ptr::from_ref(plan) as usize, idx);
        idx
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
