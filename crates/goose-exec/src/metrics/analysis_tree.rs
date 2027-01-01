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

//! Assemble observed operators, optimizer estimates and execution counters.
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Write;

use goose_ir::display::CteLabels;
use goose_ir::display::ExplainNode;
use goose_ir::stats::Estimate;
use goose_ir::timeline::OperatorCost;
use goose_vector::source::PlannedFilePruning;

use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::ProfileOperatorKind;
use crate::metrics::cardinality::q_error;

pub(crate) type Estimates<'a> = HashMap<
    goose_ir::PlanId,
    (
        Option<Estimate<f64>>,
        Option<&'a str>,
        Option<PlannedFilePruning>,
    ),
>;

pub fn local_cost(
    metrics: &MetricsSnapshot,
    lookup: impl Fn(u64) -> Option<OperatorCost>,
) -> Option<OperatorCost> {
    if metrics.incomplete_local_cost || metrics.local_operator_ids.is_empty() {
        return None;
    }
    let mut sum = OperatorCost {
        self_cpu_ns: Some(0),
        ..Default::default()
    };
    for &id in &metrics.local_operator_ids {
        let cost = lookup(id)?;
        sum.self_cpu_ns = sum
            .self_cpu_ns
            .zip(cost.self_cpu_ns)
            .and_then(|(a, b)| a.checked_add(b));
        for (reason, wait) in cost.waits_ns {
            let ns = sum.waits_ns.entry(reason).or_default();
            *ns = ns.checked_add(wait)?;
        }
    }
    Some(sum)
}

pub fn build(
    profile: &ExecutionProfile,
    estimates: &Estimates<'_>,
    verbose: bool,
    scans: &mut HashMap<String, Option<usize>>,
    labels: Option<CteLabels>,
) -> ExplainNode {
    let mut result = ExplainNode::new("Execution Profile");
    result.metric(
        "elapsed_ms",
        format!("{:.3}", profile.total_wall_ns as f64 / 1e6),
    );
    result.metric("peak_reserved_bytes", profile.peak_memory_bytes);
    result.metric("spilled_bytes", profile.aggregate_spilled_bytes());
    let mut out = String::new();
    if let Some(shuffle) = &profile.shuffle {
        if shuffle.prior_attempt_missing {
            out.push_str("Shuffle CPU incomplete: an earlier query attempt was discarded.\n");
        }
        if shuffle.omitted_edges.count() != 0 {
            writeln!(out, "Shuffle edge details truncated ({} omitted identities{}); aggregate overflow counters follow.",
                shuffle.omitted_edges.count(), if shuffle.omitted_edges.is_estimate() { ", estimated" } else { "" }).unwrap();
            for (metric, value) in &shuffle.omitted {
                writeln!(out, "    {}={}", metric.label(), value).unwrap();
            }
        }
    }
    if !profile.missing_shuffle_workers.is_empty() {
        writeln!(
            out,
            "Shuffle profile incomplete: {} worker(s) did not return counters.",
            profile.missing_shuffle_workers.len()
        )
        .unwrap();
    }
    if !out.is_empty() {
        result = result.attr("shuffle_warnings", &out);
        out.clear();
    }
    if let Some(root) = &profile.root {
        let mut tree = Tree {
            profile,
            estimates,
            verbose,
            numbering: super::position::Numbering::new(profile),
            scans,
            stages: HashSet::new(),
            labels,
        };
        result.children.push(tree.node(root));
    }
    if !profile.pipelines.is_empty() {
        profile.write_pipelines(&mut out);
        result = result.attr("pipelines", &out);
        out.clear();
    }
    if let Some(tails) = &profile.task_tails {
        for (id, stage) in &tails.stages {
            let ratio = stage
                .max_p50()
                .map_or_else(|| "–".into(), |r| format!("{r:.2}"));
            writeln!(out,"Stage {id}: {} fragment attempts, p50 {:.3} ms, p90 {:.3} ms, max {:.3} ms, max/p50 {ratio}. {}",
                stage.elapsed.n,stage.elapsed.quantile(50).unwrap_or(0) as f64 / 1e6,
                stage.elapsed.quantile(90).unwrap_or(0) as f64 / 1e6,stage.elapsed.max as f64 / 1e6,stage.evidence()).unwrap();
            if let Some(slow) = stage.slowest.first() {
                writeln!(out,"    slowest shard {} on {}, input rows {:?}, execution/input/credit/spill/unobserved/driver-tail ns {:?}",slow.shard,slow.worker,slow.input_rows,slow.parts).unwrap();
                if let Some(skew) = slow.skew {
                    writeln!(
                        out,
                        "    Largest driver completion spread {} ns, last driver {}",
                        skew.span_ns, skew.last_driver
                    )
                    .unwrap();
                }
            }
            if stage.unobserved_fraction().is_some_and(|f| f > 0.1) {
                out.push_str("    Unobserved includes dispatch, ready-queue time and waits outside the sampled driver path.\n");
            }
        }
        if tails.truncated {
            out.push_str("Task stage detail truncated.\n");
        }
    }
    if !out.is_empty() {
        result = result.attr("task_tails", &out);
        out.clear();
    }
    profile.format_sink(&mut out);
    result.optional("sink_summary", (!out.is_empty()).then_some(out))
}

struct Tree<'a, 'b> {
    profile: &'a ExecutionProfile,
    estimates: &'a Estimates<'a>,
    verbose: bool,
    numbering: super::position::Numbering,
    scans: &'b mut HashMap<String, Option<usize>>,
    stages: HashSet<u64>,
    labels: Option<CteLabels>,
}

impl Tree<'_, '_> {
    fn estimate(&self, result: &mut ExplainNode, estimate: Option<Estimate<f64>>, actual: u64) {
        let Some(e) = estimate.filter(|e| e.point().is_some() || e.certificate().is_some()) else {
            return;
        };
        if let Some(point) = e.point() {
            let error = q_error(point, actual as f64);
            result.metric("estimated", point);
            result.metric("actual", actual);
            result.metric("q_error", error);
            if self.verbose {
                result.metric("source", e.source());
            } else {
                let basis = match e {
                    Estimate::Exact { .. } => "exact",
                    Estimate::Sketch { .. } => "sketch",
                    _ if e.source().uses_default() => "model with defaults",
                    _ => "model",
                };
                result.metric("basis", basis);
            }
        } else {
            result.metric("actual", actual);
        }
        if let Some((limit, source)) = e.certificate() {
            result.metric("bound", limit);
            result.metric("within_bound", u128::from(actual) <= limit as u128);
            if self.verbose {
                result.metric("bound_source", source);
            }
        }
    }

    #[stacksafe::stacksafe]
    fn node(&mut self, node: &ExecutionProfileNode) -> ExplainNode {
        let m = &node.metrics;
        let plan_id = self.numbering.identify(node);
        let id = plan_id.as_usize();
        if let (true, ProfileOperatorKind::Scan { table_name }) = (self.verbose, &node.kind) {
            self.scans
                .entry(table_name.clone())
                .and_modify(|id| *id = None)
                .or_insert(Some(id));
        }
        let (estimate, detail, planned) = self.estimates.get(&plan_id).copied().unwrap_or_default();
        let mut result = match (&self.labels, &node.kind) {
            (Some(labels), ProfileOperatorKind::CteScan { id: Some(cte) }) => {
                ExplainNode::new("CteScan").attr("cte", labels.label(*cte))
            }
            (Some(labels), ProfileOperatorKind::MaterializeCte { id: Some(cte) }) => {
                ExplainNode::new("MaterializeCte").attr("cte", labels.label(*cte))
            }
            _ => ExplainNode::new(&node.operator),
        }
        .attr("id", id)
        .optional("plan_id", m.plan_id)
        .optional("pipeline_id", m.pipeline_id.map(|id| id.0))
        .optional("detail", detail);
        result.metric("rows_in", m.rows_in);
        result.metric("active_reserved_bytes", m.active_reserved_bytes);
        result.metric("peak_reserved_bytes", m.peak_reserved_bytes);
        result.metric("rows_out", m.rows_out);
        if let Some(phases) = &m.phases {
            phases.render(
                &mut result,
                if node.children.is_empty() {
                    m.rows_out
                } else {
                    m.rows_in
                },
            );
        } else if m.wall_time_ns != 0 || m.pipeline_id.is_none() {
            result.metric("wall_ms", format!("{:.3}", m.wall_time_ns as f64 / 1e6));
        }
        if let Some(ns) = m.sampled_fused_cpu_ns {
            result.metric("sampled_fused_cpu_ms", format!("{:.3}", ns as f64 / 1e6));
            if let Some(id) = m.pipeline_id
                && let Some(p) = self.profile.pipelines.get(usize::from(id.0))
                && p.compute_cpu_ns != 0
            {
                result.metric(
                    "sampled_fused_cpu_pct",
                    format!("{:.2}", 100.0 * ns as f64 / p.compute_cpu_ns as f64),
                );
            }
        }
        if m.phases.is_none()
            && m.pipeline_id.is_none()
            && let Some(cost) = local_cost(m, goose_ir::timeline::operator_cost)
        {
            let rows = if node.children.is_empty() {
                m.rows_out
            } else {
                m.rows_in
            };
            if let Some(ns) = cost.self_cpu_ns {
                result.metric("self_cpu_ms", format!("{:.3}", ns as f64 / 1e6));
                if rows > 0 {
                    result.metric("cpu_per_row_ns", format!("{:.2}", ns as f64 / rows as f64));
                }
            }
            if cost.waits_ns.is_empty() {
                result.metric("wait_ms", 0);
            }
            for (reason, ns) in cost.waits_ns {
                result.metric(
                    &format!("wait_{reason}_ms"),
                    format!("{:.3}", ns as f64 / 1e6),
                );
            }
        }
        if let Some(t) = &m.output_schedule {
            result.metric("output_schedule", t);
        }
        result.metric("spilled_bytes", m.spilled_bytes);
        result.metric("spill_files", m.spill_files);
        if m.bytes_scanned != 0 || m.morsels_processed != 0 {
            result.metric("planned_bytes", m.bytes_scanned);
            result.metric("morsels", m.morsels_processed);
        }
        if matches!(node.kind, ProfileOperatorKind::Scan { .. }) {
            if let Some(files) = planned {
                result.metric(
                    "planned_pruned_files",
                    format!("{}/{}", files.pruned_files, files.total_files),
                );
            }
            if m.file_counts_incomplete {
                result.metric("executed_pruned_files", "unknown");
            } else {
                result.metric("executed_pruned_files", m.pruned_files);
            }
            result.metric("executed_pruned_row_groups", m.pruned_row_groups);
        }
        if self.verbose {
            result.metric("batches_in", m.batches_in);
            result.metric("batches_out", m.batches_out);
        }
        if m.topn.recorded() {
            for (key, value) in m.topn.fields() {
                result.metric(key, value);
            }
        }
        if m.scan_timing.recorded() {
            for (key, value) in m.scan_timing.fields() {
                result.metric(key, value);
            }
        }
        self.estimate(&mut result, estimate, m.rows_out);
        if let ProfileOperatorKind::ExchangeSource { exchange_id } = node.kind {
            self.exchange(exchange_id, &mut result, true);
        }
        let stage = match node.kind {
            ProfileOperatorKind::ExchangeSource { exchange_id }
                if self.stages.insert(exchange_id) =>
            {
                self.profile.exchange_profiles.get(&exchange_id)
            }
            _ => None,
        };
        result.children = node.children.iter().map(|child| self.node(child)).collect();
        if let Some(stage) = stage {
            let mut child = self.node(stage);
            if self.profile.shuffle.is_some()
                && let ProfileOperatorKind::ExchangeSource { exchange_id } = node.kind
            {
                let mut exchange =
                    ExplainNode::new("ShuffleExchange").attr("exchange", exchange_id);
                self.exchange(exchange_id, &mut exchange, false);
                child = exchange.child(child);
            }
            result.children.push(child);
        }
        result
    }

    fn exchange(&self, id: u64, node: &mut ExplainNode, receiver: bool) {
        let Some(profile) = &self.profile.shuffle else {
            return;
        };
        for (edge, counters) in profile.edges.iter().filter(|(edge, _)| edge.exchange == id) {
            let mut values = counters
                .iter()
                .filter(|(metric, _)| metric.receiver_side() == receiver)
                .peekable();
            if values.peek().is_none() {
                continue;
            }
            let label =
                |worker: Option<u32>| worker.map_or_else(|| "shared".to_owned(), |n| n.to_string());
            let edge = format!(
                "exchange {id} worker {} → {}",
                label(edge.sender),
                label(edge.receiver)
            );
            for (metric, value) in values {
                node.metric(&format!("{edge} {}", metric.label()), value);
            }
        }
    }
}
