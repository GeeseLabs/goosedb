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

mod compile;
mod memory;
mod scheduler;

use std::collections::HashMap;

use goose_ir::Partitioning;

pub use self::memory::StageMemoryEstimate;
pub use self::memory::auto_should_materialize_pipeline_edge;
pub use self::memory::effective_stage_memory_limit;
pub use self::memory::estimate_plan_memory;
use self::memory::stage_active_workers;
pub use self::scheduler::MAX_CONCURRENT_STAGES;
#[cfg(feature = "test-utils")]
pub use self::scheduler::StageScheduleMeta;
pub use self::scheduler::max_heavy_concurrent_stages;
#[cfg(feature = "test-utils")]
pub use self::scheduler::select_next_ready;
use crate::distributed::cluster::SHARED_EXCHANGE;
use crate::distributed::cluster::StageExchanges;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::join_filter::CompositeScanDomain;
use crate::distributed::cluster::join_filter::FilterKind;
use crate::distributed::cluster::join_filter::ScanDomain;
use crate::distributed::cluster::stage_join::FilterKeySpec;
use crate::distributed::dispatch::StageScanBloom;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;

/// A worker fragment contains sources for its predecessor stages, never an
/// unresolved exchange. Dependencies use dense stage indexes, while wire IDs
/// continue to identify the committed output throughout retries.
pub struct StageSpec {
    pub witness: Option<(u64, crate::planner::WitnessSpec)>,
    pub pipeline_source: Option<usize>,
    pub pipeline: Option<PipelineEdge>,
    pub plan: PhysicalPlan,
    pub partitioning: Partitioning,
    pub exchange: u64,
    pub inputs: Inputs,
    pub key_slots: Vec<FilterKeySpec>,
    pub composite_key_slots: Vec<Vec<u32>>,
    pub sort_sample_exprs: Vec<goose_ir::SortExpr>,
    pub track_null_key: bool,
    pub observed_limit: Option<f64>,
    pub promote_from: Option<usize>,
    pub on_decline: Option<Alternate>,
    /// Optional upstream stage whose 0-row output guarantees this stage's output is never needed
    /// (e.g. the probe subgraph of a keyless `LeftSemi` guard whose right trigger emitted 0 rows).
    pub gate_by: Option<usize>,
    /// Whether downstream stages depend on this stage's exact row count as a `gate_by` trigger;
    /// forces materialization so the scheduler observes exact row counts before releasing gated
    /// stages.
    pub is_gate: bool,
}

#[derive(Default)]
struct EmitExchangeSpec {
    extra: Option<Partitioning>,
    key_slots: Vec<FilterKeySpec>,
    observed_limit: Option<f64>,
    promote_from: Option<usize>,
    shared: bool,
}

impl StageSpec {
    fn can_pipeline_common(&self) -> bool {
        !matches!(self.plan, PhysicalPlan::OrderedProducer { .. })
            && self.exchange & SHARED_EXCHANGE == 0
            && self.key_slots.is_empty()
            && self.composite_key_slots.is_empty()
            && self.sort_sample_exprs.is_empty()
            && !self.track_null_key
            && self.observed_limit.is_none()
            && self.on_decline.is_none()
            && self.gate_by.is_none()
            && !self.is_gate
    }

    fn can_pipeline(&self) -> bool {
        self.can_pipeline_common() && self.promote_from.is_none()
    }

    fn can_pipeline_probe_for(&self, inputs: &Inputs) -> bool {
        self.can_pipeline_common()
            && self
                .promote_from
                .is_none_or(|b| inputs.data.contains(&b) && self.exchange != SHARED_EXCHANGE)
    }
}

// A single unary path or a Build-Barrier + Pipelined-Probe HashJoin spine consumes the
// entire live stream. LIMIT below the barrier is rejected by pipeline_source.
fn drains_barrier(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Final | HashAggMode::Single | HashAggMode::Rollup,
                ..
            }
            | PhysicalPlan::Sort { .. }
            | PhysicalPlan::TopN { .. }
            | PhysicalPlan::Distinct { .. } => return true,
            PhysicalPlan::HashJoin {
                left,
                right,
                build_side,
                ..
            } => {
                plan = match build_side {
                    crate::planner::BuildSide::Right => left,
                    crate::planner::BuildSide::Left(_) => right,
                };
            }
            _ => match plan.unary_input() {
                Some(input) => plan = input,
                None => return false,
            },
        }
    }
}

pub struct Alternate {
    pub build: usize,
    pub promote: bool,
    pub keys: Vec<FilterKeySpec>,
    pub composite_keys: Vec<Vec<u32>>,
    pub filters: Vec<FilterEdge>,
    pub composite_filters: Vec<CompositeFilterEdge>,
}

#[derive(Default)]
pub struct Inputs {
    pub data: Vec<usize>,
    pub filter_edges: Vec<FilterEdge>,
    pub composite_filter_edges: Vec<CompositeFilterEdge>,
    pub scans: usize,
}
pub struct FilterEdge {
    pub producer: usize,
    pub producer_slot: u32,
    pub scan: usize,
    pub column: usize,
    pub kind: FilterKind,
}

pub struct CompositeFilterEdge {
    pub producer: usize,
    pub producer_slots: Vec<u32>,
    pub scan: usize,
    pub columns: Vec<usize>,
}

#[derive(Default)]
pub enum Output {
    #[default]
    Materialized,
    Filters(Vec<(u32, ScanDomain)>, Vec<(Vec<u32>, CompositeScanDomain)>),
    Inline(PhysicalPlan, Vec<StageScanBloom>),
    Pipeline(PipelineEdge),
}

impl Inputs {
    pub fn prepare(
        &self,
        plan: &mut PhysicalPlan,
        outputs: &[Output],
        candidates: &HashMap<u64, usize>,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) -> Vec<StageScanBloom> {
        if self.filter_edges.is_empty()
            && self.composite_filter_edges.is_empty()
            && candidates.is_empty()
        {
            return Vec::new();
        }
        struct ApplyCtx<'a> {
            edges: &'a [FilterEdge],
            composite_edges: &'a [CompositeFilterEdge],
            outputs: &'a [Output],
            candidates: &'a HashMap<u64, usize>,
            catalog: &'a HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
        }
        fn apply(
            p: &mut PhysicalPlan,
            ordinal: &mut usize,
            ctx: &ApplyCtx<'_>,
            blooms: &mut Vec<StageScanBloom>,
        ) {
            match p {
                PhysicalPlan::Scan { spec } => {
                    for edge in ctx.edges.iter().filter(|edge| edge.scan == *ordinal) {
                        if let Output::Filters(domains, _) = &ctx.outputs[edge.producer]
                            && let Some((_, domain)) =
                                domains.iter().find(|(slot, _)| *slot == edge.producer_slot)
                            && let Some(bloom) =
                                domain.attach_kind(spec, edge.column, edge.kind, ctx.catalog)
                        {
                            blooms.push(bloom);
                        }
                    }
                    for edge in ctx
                        .composite_edges
                        .iter()
                        .filter(|edge| edge.scan == *ordinal)
                    {
                        if let Output::Filters(_, composites) = &ctx.outputs[edge.producer]
                            && let Some((_, domain)) = composites
                                .iter()
                                .find(|(slots, _)| *slots == edge.producer_slots)
                            && let Some(bloom) = domain.attach(spec, &edge.columns)
                        {
                            blooms.push(bloom);
                        }
                    }
                    *ordinal += 1;
                }
                PhysicalPlan::ExchangeSource {
                    exchange_id,
                    schema,
                    ..
                } => {
                    if let Some(Output::Inline(fragment, inline_blooms)) =
                        ctx.candidates.get(exchange_id).map(|&i| &ctx.outputs[i])
                    {
                        let mut inlined = fragment.clone();
                        // Preserve consumer-remapped ColumnIds (e.g. shared `CteRef` consumers)
                        // when replacing an ExchangeSource with a skipped gated EmptyRelation.
                        if let PhysicalPlan::EmptyRelation {
                            schema: empty_schema,
                            ..
                        } = &mut inlined
                        {
                            *empty_schema = schema.clone();
                        }
                        *p = inlined;
                        blooms.extend(inline_blooms.iter().cloned());
                    }
                }
                p => p.for_each_child_mut(|c| apply(c, ordinal, ctx, blooms)),
            }
        }
        let ctx = ApplyCtx {
            edges: &self.filter_edges,
            composite_edges: &self.composite_filter_edges,
            outputs,
            candidates,
            catalog,
        };
        let mut blooms = Vec::new();
        apply(plan, &mut 0, &ctx, &mut blooms);
        // Only attach blooms for tables appearing once in the resulting fragment to avoid
        // cross-branch misapplication on self-joins.
        if !blooms.is_empty() {
            let mut counts: HashMap<String, usize> = HashMap::new();
            plan.visit(&mut |node| {
                if let PhysicalPlan::Scan { spec } = node {
                    *counts.entry(spec.table_name.clone()).or_default() += 1;
                }
            });
            blooms.retain(|b| counts.get(&b.table_name).copied() == Some(1));
            crate::distributed::cluster::join_filter::cap_extended_scan_blooms(&mut blooms);
        }
        blooms
    }
}

pub struct PipelineEdge {
    pub plan: PhysicalPlan,
    pub partition: Partitioning,
    pub exchange: u64,
    pub scan_blooms: Vec<StageScanBloom>,
}

/// Metadata for a root `Exchange(Single) -> Sort` rewritten to sampled range-partitioned
/// parallel global sorting across workers.
#[derive(Debug, Clone)]
pub(crate) struct ParallelGlobalSortSpec {
    pub upstream_eid: u64,
    pub upstream_schema: goose_ir::Schema,
    pub sort_exprs: Vec<goose_ir::SortExpr>,
}

pub(crate) struct ResolvedRoot {
    pub plan: PhysicalPlan,
    pub pipeline: Option<PipelineEdge>,
    pub scan_blooms: Vec<StageScanBloom>,
    pub parallel_sort: Option<ParallelGlobalSortSpec>,
}

pub struct Build<'a> {
    state: &'a StageExchanges<'a>,
    workers: usize,
    tcp: Option<&'a TcpExecEnv<'a>>,
    local_ctes: bool,
}

pub type CompositeScanEdgeEntry = (usize, Vec<u32>, Vec<usize>);

#[derive(Default)]
pub struct StageDag {
    pub stages: Vec<StageSpec>,
    pub definitions: Vec<Definition>,
    pub local_ctes: Vec<PhysicalCteDef>,
    pub scan_edges: HashMap<usize, Vec<(usize, u32, usize, FilterKind)>>,
    pub composite_scan_edges: HashMap<usize, Vec<CompositeScanEdgeEntry>>,
    pub active_gate: Option<usize>,
    pub needs_topo_sort: bool,
    pub pending_shared_exchanges: Vec<u64>,
}

pub enum Definition {
    Pending(PhysicalPlan),
    Resolving,

    Local,
    Shared {
        stage: usize,
        source: PhysicalPlan,
        fallible_plan: Option<Box<PhysicalPlan>>,
        may_error: bool,
        has_permission_guard: bool,
        is_broadcast: bool,
    },
}

/// Checks whether replicating a completed hash exchange to all workers is
/// cheaper than hash-repartitioning the probe stage, accounting for both wire
/// fan-out and N-copy hash-table build amplification.
///
/// Tiny builds (at most `limit / 4`) always promote to eliminate the probe
/// exchange barrier. Larger builds require a known `probe_bytes` estimate that
/// covers wire fan-out plus redundant build amplification; when probe
/// cardinality is unknown (`None`), medium builds stay hash-partitioned rather
/// than blindly broadcasting.
pub fn aqe_broadcast_worthwhile(
    weights: goose_ir::stats::ExchangeWeights,
    build_wire_bytes: u64,
    build_est_bytes: u64,
    limit: u64,
    workers: usize,
    probe_bytes: Option<u64>,
) -> bool {
    if limit == 0 {
        return false;
    }
    if workers <= 1 || build_est_bytes <= limit / 4 {
        return true;
    }
    let Some(probe_bytes) = probe_bytes else {
        return false;
    };
    weights.broadcast(build_wire_bytes, build_est_bytes, workers)
        <= weights.repartition(probe_bytes, 0, workers)
}
