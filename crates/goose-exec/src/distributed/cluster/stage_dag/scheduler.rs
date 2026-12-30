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

//! Concurrent stage DAG scheduler and scan-budget admission control.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::mpsc;

use goose_ir::Partitioning;

use super::super::StageExchanges;
use super::Output;
use crate::distributed::DistributedError;
use crate::distributed::cluster::stage_dag::StageDag;
use crate::distributed::cluster::stage_dag::StageSpec;
use crate::distributed::dispatch::StageScanBloom;
use crate::distributed::transport::spawn_rpc;
use crate::metrics::tails::MAX_STAGES;
use crate::planner::PhysicalPlan;

pub const MAX_CONCURRENT_STAGES: usize = 8;

/// Derives the maximum number of concurrent heavy (full-width hash/round-robin) stages from
/// per-worker CPU cores so small workers avoid pool-queue thrashing while fat nodes keep enough
/// concurrency to overlap I/O and stragglers.
pub fn max_heavy_concurrent_stages(worker_cores: usize) -> usize {
    worker_cores.clamp(1, MAX_CONCURRENT_STAGES)
}

#[derive(Clone, Copy, Debug)]
pub struct StageScheduleMeta {
    pub is_lightweight: bool,
    pub has_filter_or_observe: bool,
    pub downstream_depth: usize,
    pub est_bytes: u64,
}

impl StageScheduleMeta {
    fn for_stage(
        stage: &StageSpec,
        downstream_depth: usize,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) -> Self {
        let has_filter_or_observe = !stage.key_slots.is_empty()
            || !stage.composite_key_slots.is_empty()
            || stage.observed_limit.is_some();
        let is_lightweight = has_filter_or_observe
            || matches!(
                stage.partitioning,
                Partitioning::Broadcast | Partitioning::Single
            );
        Self {
            is_lightweight,
            has_filter_or_observe,
            downstream_depth,
            est_bytes: known_scan_bytes(&stage.plan, catalog).0,
        }
    }

    fn priority_key(self, stage_idx: usize) -> (bool, bool, usize, Reverse<u64>, Reverse<usize>) {
        (
            self.is_lightweight,
            self.has_filter_or_observe,
            self.downstream_depth,
            Reverse(self.est_bytes),
            Reverse(stage_idx),
        )
    }
}

/// Estimated input bytes of the scans in `plan` with a known size, and whether that is all of
/// them.
fn known_scan_bytes(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> (u64, bool) {
    let (mut total, mut complete) = (0u64, true);
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            let bytes = catalog.get(&spec.table_name).and_then(|source| {
                source
                    .estimated_scan_input_bytes_with_lengths(
                        spec.projection.as_deref(),
                        &spec.length_projections,
                        &spec.filters,
                    )
                    .or_else(|| source.estimated_size_bytes())
            });
            complete &= bytes.is_some();
            total = total.saturating_add(bytes.unwrap_or(0));
        }
    });
    (total, complete)
}

/// Whether the build side of a declined filter reads more than the declining stage does. Each
/// side counts the stages that feed it, once each. Unknown sizes keep the wait.
fn declined_scan_outweighed(
    stages: &[StageSpec],
    declined: usize,
    build: usize,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> bool {
    let input_bytes = |root: usize| {
        let mut seen = vec![false; stages.len()];
        let mut stack = vec![root];
        let mut total = 0u64;
        while let Some(i) = stack.pop() {
            if std::mem::replace(&mut seen[i], true) {
                continue;
            }
            let (bytes, complete) = known_scan_bytes(&stages[i].plan, catalog);
            if !complete {
                return None;
            }
            total = total.saturating_add(bytes);
            stack.extend(&stages[i].inputs.data);
        }
        Some(total)
    };
    matches!(
        (input_bytes(declined), input_bytes(build)),
        (Some(own), Some(other)) if other > own
    )
}

pub fn select_next_ready(
    ready: &mut VecDeque<usize>,
    running_heavy: usize,
    max_heavy: usize,
    meta: &[StageScheduleMeta],
) -> Option<usize> {
    let best_pos = ready
        .iter()
        .enumerate()
        .filter(|&(_, &idx)| running_heavy < max_heavy || meta[idx].is_lightweight)
        .max_by_key(|&(_, &idx)| meta[idx].priority_key(idx))
        .map(|(pos, _)| pos)?;
    ready.remove(best_pos)
}

// ReleaseTrace uses one bit per stage in each dependency mask.
const _: () = assert!(MAX_STAGES <= u64::BITS as usize);

/// Record the edges actually released, including a reversed build decision.
/// An inlined or declined producer passes its prerequisites through to its
/// dependents. A deferred pipeline still has a physical dispatch of its own.
struct ReleaseTrace {
    exchanges: Vec<u64>,
    incoming: [u64; MAX_STAGES],
    dispatched: u64,
}

impl ReleaseTrace {
    fn finish(self, state: &StageExchanges<'_>) {
        let Some(tails) = &state.task_tails else {
            return;
        };
        let mut tails = tails.lock();
        for (i, &id) in self.exchanges.iter().enumerate() {
            if self.dispatched & (1 << i) != 0 {
                let parents = self
                    .exchanges
                    .iter()
                    .enumerate()
                    .filter_map(|(j, &parent)| (self.incoming[i] & (1 << j) != 0).then_some(parent))
                    .collect();
                tails.dependencies.insert(id, parents);
            }
        }
    }
}

impl StageDag {
    pub fn run(
        self,
        state: &StageExchanges<'_>,
        inline: &HashMap<u64, usize>,
        max_heavy: usize,
        observe: &impl Fn(&StageSpec, &[Output]) -> bool,
        work: &(
             impl Fn(StageSpec, bool, Vec<StageScanBloom>) -> Result<Output, DistributedError> + Sync
         ),
        abort: &(impl Fn() + Sync),
    ) -> Result<Vec<Output>, DistributedError> {
        if self.stages.is_empty() {
            return Ok(Vec::new());
        }
        let max_heavy = max_heavy.clamp(1, MAX_CONCURRENT_STAGES);
        let mut downstream = vec![Vec::new(); self.stages.len()];
        let mut pending = Vec::with_capacity(self.stages.len());
        let mut ready = VecDeque::new();
        for (i, stage) in self.stages.iter().enumerate() {
            let mut deps = stage.inputs.data.clone();
            deps.extend(stage.inputs.filter_edges.iter().map(|edge| edge.producer));
            deps.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|edge| edge.producer),
            );
            deps.extend(stage.promote_from);
            deps.extend(stage.gate_by);
            deps.sort_unstable();
            deps.dedup();
            for &dep in &deps {
                debug_assert!(dep < i);
                let optional = self.stages[dep].observed_limit.is_some()
                    && stage.promote_from != Some(dep)
                    && stage.gate_by != Some(dep)
                    && !stage.inputs.data.contains(&dep);
                downstream[dep].push((i, optional));
            }
            pending.push(deps.len());
            if deps.is_empty() {
                ready.push_back(i);
            }
        }
        let mut downstream_depth = vec![0usize; self.stages.len()];
        for i in (0..self.stages.len()).rev() {
            let mut best = 0usize;
            for &(child, _) in &downstream[i] {
                best = best.max(downstream_depth[child].saturating_add(1));
            }
            downstream_depth[i] = best;
        }
        let mut meta: Vec<StageScheduleMeta> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                StageScheduleMeta::for_stage(stage, downstream_depth[i], state.catalog)
            })
            .collect();
        // A declined left filter can wait for the right build and take its filter or broadcast
        // instead. That only pays off when the right side is the cheaper one to finish first.
        let start_declined: Vec<bool> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                stage.on_decline.as_ref().is_some_and(|fallback| {
                    declined_scan_outweighed(&self.stages, i, fallback.build, state.catalog)
                })
            })
            .collect();
        // One dispatcher owns all pending fragments and completed outputs.
        // Workers take their fragments by value and publish one terminal result.
        let mut trace =
            (state.task_tails.is_some() && self.stages.len() <= MAX_STAGES).then(|| ReleaseTrace {
                exchanges: self.stages.iter().map(|stage| stage.exchange).collect(),
                incoming: [0; MAX_STAGES],
                dispatched: 0,
            });
        let stage_exchanges: Vec<u64> = self.stages.iter().map(|stage| stage.exchange).collect();
        let mut stage_empty = vec![false; self.stages.len()];
        let mut outputs = Vec::from_iter((0..self.stages.len()).map(|_| Output::Materialized));
        let mut stages: Vec<_> = self.stages.into_iter().map(Some).collect();
        // The first failure stops sibling stages on the workers at once. Without it, the
        // dispatcher would join every running stage before reporting the error, so a query
        // whose cheap stage fails would still wait for its most expensive sibling.
        let fail = |error| {
            let (recorded, first) = state.record_first_failure(error);
            if first {
                abort();
            }
            recorded
        };
        let execute = |stage, enabled, blooms| {
            state.check_aborted()?;
            work(stage, enabled, blooms).map_err(fail)
        };
        let result = std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let mut running = 0usize;
            let mut running_heavy = 0usize;
            let mut release = |i: usize,
                               output: Option<&Output>,
                               after: Option<usize>,
                               ready: &mut VecDeque<usize>| {
                let early = output.is_none();
                let released = trace.as_mut().map(|t| {
                    if matches!(output, None | Some(Output::Inline(..))) {
                        t.incoming[i]
                    } else {
                        t.dispatched |= 1 << i;
                        1 << i
                    }
                });
                downstream[i].retain(|&(child, optional)| {
                    if early && !optional {
                        return true;
                    }
                    if let (Some(t), Some(bits)) = (&mut trace, released) {
                        t.incoming[child] |= bits;
                    }
                    pending[child] -= 1;
                    if pending[child] == 0 {
                        ready.push_back(child);
                    }
                    false
                });
                if let Some(build) = after {
                    // Forward filter edges have been released. Wait for the right
                    // build's commitment before pricing broadcast of that build.
                    pending[i] += 1;
                    downstream[build].push((i, false));
                }
            };
            while !ready.is_empty() || running > 0 {
                while running < MAX_CONCURRENT_STAGES {
                    let Some(i) = select_next_ready(&mut ready, running_heavy, max_heavy, &meta)
                    else {
                        break;
                    };
                    state.check_aborted()?;
                    let mut stage = stages[i].take().expect("one dispatch per stage");
                    if let Some(gate) = stage.gate_by
                        && stage_empty[gate]
                    {
                        outputs[i] = Output::Inline(
                            PhysicalPlan::EmptyRelation {
                                produce_one_row: false,
                                schema: stage.plan.schema(),
                            },
                            Vec::new(),
                        );
                        stage_empty[i] = true;
                        release(i, Some(&outputs[i]), None, &mut ready);
                        continue;
                    }
                    let enabled = observe(&stage, &outputs);
                    if !enabled {
                        let fallback = stage.on_decline.take();
                        let wait_for = fallback
                            .as_ref()
                            .filter(|_| !start_declined[i])
                            .map(|f| f.build);
                        release(i, None, wait_for, &mut ready);
                        if let Some(fallback) = fallback {
                            stage.observed_limit = None;
                            stage.key_slots.clear();
                            stage.composite_key_slots.clear();
                            meta[i].has_filter_or_observe = false;
                            meta[i].is_lightweight = matches!(
                                stage.partitioning,
                                Partitioning::Broadcast | Partitioning::Single
                            );
                            if start_declined[i] {
                                // Both sides now run independently. The stage no longer
                                // publishes keys, so it competes for a slot as a plain scan.
                                stages[i] = Some(stage);
                                ready.push_back(i);
                                continue;
                            }
                            let build = stages[fallback.build]
                                .as_mut()
                                .expect("right build awaits left decision");
                            build.key_slots = fallback.keys;
                            build.composite_key_slots = fallback.composite_keys;
                            meta[fallback.build].has_filter_or_observe =
                                !build.key_slots.is_empty()
                                    || !build.composite_key_slots.is_empty()
                                    || build.observed_limit.is_some();
                            meta[fallback.build].is_lightweight = meta[fallback.build]
                                .has_filter_or_observe
                                || matches!(
                                    build.partitioning,
                                    Partitioning::Broadcast | Partitioning::Single
                                );
                            stage.promote_from = fallback.promote.then_some(fallback.build);
                            stage.inputs.filter_edges.extend(fallback.filters);
                            stage
                                .inputs
                                .composite_filter_edges
                                .extend(fallback.composite_filters);
                            stages[i] = Some(stage);
                            continue;
                        }
                    }
                    if let Some(source) = stage.pipeline_source
                        && matches!(outputs[source], Output::Pipeline(_))
                        && let Output::Pipeline(edge) = std::mem::take(&mut outputs[source])
                    {
                        stage.pipeline = Some(edge);
                    }
                    let scan_blooms =
                        stage
                            .inputs
                            .prepare(&mut stage.plan, &outputs, inline, state.catalog);
                    if ready.is_empty() && running == 0 {
                        outputs[i] = execute(stage, enabled, scan_blooms)?;
                        stage_empty[i] = state.exchange_is_known_empty(stage_exchanges[i])
                            || matches!(
                                &outputs[i],
                                Output::Inline(
                                    PhysicalPlan::EmptyRelation {
                                        produce_one_row: false,
                                        ..
                                    },
                                    _
                                )
                            );
                        release(i, Some(&outputs[i]), None, &mut ready);
                        continue;
                    }
                    let is_heavy = !meta[i].is_lightweight;
                    let tx = tx.clone();
                    let execute = &execute;
                    spawn_rpc(scope, move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            execute(stage, enabled, scan_blooms)
                        }))
                        .unwrap_or_else(|_| {
                            Err(fail(DistributedError::internal("Stage task panicked")))
                        });
                        let _ = tx.send((i, is_heavy, result));
                    });
                    running += 1;
                    if is_heavy {
                        running_heavy += 1;
                    }
                }
                if running > 0 {
                    let (i, was_heavy, result) = rx.recv().expect("stage completion");
                    running -= 1;
                    if was_heavy {
                        running_heavy -= 1;
                    }
                    outputs[i] = result?;
                    stage_empty[i] = state.exchange_is_known_empty(stage_exchanges[i])
                        || matches!(
                            &outputs[i],
                            Output::Inline(
                                PhysicalPlan::EmptyRelation {
                                    produce_one_row: false,
                                    ..
                                },
                                _
                            )
                        );
                    release(i, Some(&outputs[i]), None, &mut ready);
                }
            }
            Ok(outputs)
        });
        if let Some(trace) = trace {
            trace.finish(state);
        }
        result
    }
}
