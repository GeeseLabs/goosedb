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

//! Shared topology finalization, physical planning, scan pruning, and EXPLAIN rendering.

use std::collections::HashMap;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::planner::ScanPruning;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_sql::ExplainOptions;

use crate::ControlError;
use crate::ControlPlane;
use crate::QueryExecutionResponse;
use crate::RboTraceDto;
use crate::RoutingMode;
use crate::metrics::PlanningPhase;
use crate::metrics::PlanningPhases;
use crate::rbo_trace_to_dtos;

pub(crate) struct FinalizePlanRequest<'a> {
    pub(crate) session: &'a SessionContext,
    pub(crate) exec_cfg: &'a ExecutionConfig,
    pub(crate) target_workers: usize,
    pub(crate) plan_sink: Option<&'a goose_ir::SinkSpec>,
    pub(crate) schema_only: bool,
    pub(crate) capture_rbo_trace: bool,
    pub(crate) record_choices: bool,
}

pub(crate) struct FinalizedPhysicalPlan {
    pub(crate) opt_plan: LogicalPlan,
    pub(crate) final_search: goose_optimizer::JoinTrace,
    pub(crate) rbo_trace: Vec<RboTraceDto>,
    pub(crate) phys_plan: PhysicalPlan,
    pub(crate) choices: Vec<String>,
    pub(crate) catalog_snapshot: HashMap<String, Arc<dyn TableSource>>,
}

#[derive(Default)]
pub(crate) struct RenderedPlans {
    pub(crate) logical: String,
    pub(crate) optimized: String,
    pub(crate) physical: String,
    pub(crate) json_plans: Option<ExplainNode>,
}

impl ControlPlane {
    /// Finalizes a pre-routing optimized plan for the chosen topology, resolves the plan's
    /// catalog snapshot, and compiles the physical plan.
    pub(crate) fn finalize_physical_plan(
        &self,
        opt_res: goose_optimizer::PreRoutingPlan,
        req: FinalizePlanRequest<'_>,
    ) -> exn::Result<FinalizedPhysicalPlan, ControlError> {
        let workers = req.exec_cfg.planning_workers(req.target_workers);
        let mut finalized = req
            .session
            .optimizer()
            .finalize_for_topology(
                opt_res,
                workers,
                req.exec_cfg.effective_broadcast_threshold_bytes(workers),
                Some(req.session),
            )
            .map_err(ControlError::from)?;
        let final_search = finalized.take_join_search();
        let mut plan_memo = finalized.take_memo();
        let rbo_trace = if req.capture_rbo_trace {
            rbo_trace_to_dtos(&finalized.trace)
        } else {
            Vec::new()
        };
        let opt_plan = finalized.plan;
        let catalog_snapshot = self.catalog_for_plan(req.session, &opt_plan, req.schema_only)?;
        let (phys_plan, choices, _) =
            PhysicalPlanner::new_with_stats(req.exec_cfg, &catalog_snapshot, Some(req.session))
                .plan_optional_sink_with_memo_and_trace(
                    &opt_plan,
                    req.plan_sink,
                    &mut plan_memo,
                    req.target_workers,
                    req.record_choices,
                    false,
                )
                .map_err(ControlError::from_exec)?;
        Ok(FinalizedPhysicalPlan {
            opt_plan,
            final_search,
            rbo_trace,
            phys_plan,
            choices,
            catalog_snapshot,
        })
    }
}

pub(crate) fn render_physical_plan(
    phys_plan: &PhysicalPlan,
    choices: &[String],
    pruning: &ScanPruning<'_>,
    format: ExplainFormat,
) -> String {
    match format {
        ExplainFormat::Text => goose_io::redact_uri_in_text(&PhysicalPlanner::display_choices(
            phys_plan, choices, pruning,
        )),
        ExplainFormat::Json => phys_plan
            .explain_tree(pruning)
            .optional(
                "physical_alternatives",
                (!choices.is_empty()).then(|| choices.join("\n")),
            )
            .render_redacted(format, goose_io::redact_uri_in_text),
    }
}

pub(crate) fn render_explain_plans(
    logical_tree: Option<Box<ExplainNode>>,
    opt_plan: &LogicalPlan,
    temp_opt_tree: Option<ExplainNode>,
    phys_plan: &PhysicalPlan,
    choices: &[String],
    pruning: &ScanPruning<'_>,
    explain_mode: Option<ExplainOptions>,
) -> RenderedPlans {
    let Some(mut logical) = logical_tree.map(|tree| *tree) else {
        return RenderedPlans::default();
    };
    let mut optimized = temp_opt_tree.unwrap_or_else(|| opt_plan.explain_tree());
    let options = explain_mode.unwrap_or_default();
    if options.format == ExplainFormat::Text {
        return RenderedPlans {
            logical: logical.render_redacted(options.format, goose_io::redact_uri_in_text),
            optimized: optimized.render_redacted(options.format, goose_io::redact_uri_in_text),
            physical: render_physical_plan(phys_plan, choices, pruning, ExplainFormat::Text),
            json_plans: None,
        };
    }
    let mut physical = phys_plan.explain_tree(pruning);
    for tree in [&mut logical, &mut optimized, &mut physical] {
        tree.redact(goose_io::redact_uri_in_text);
    }
    let logical_plan = logical.render(options.format);
    let optimized_plan = optimized.render(options.format);
    let physical_plan = physical.render(options.format);
    let json_plans = (!options.analyze || options.verbose).then(|| {
        ExplainNode::plans(options.verbose.then_some(logical), optimized, physical).optional(
            "physical_alternatives",
            (!choices.is_empty()).then(|| goose_io::redact_uri_in_text(&choices.join("\n"))),
        )
    });
    RenderedPlans {
        logical: logical_plan,
        optimized: optimized_plan,
        physical: physical_plan,
        json_plans,
    }
}

fn write_join_search(
    out: &mut String,
    join_trace: &(
        Option<goose_optimizer::JoinTrace>,
        goose_optimizer::JoinTrace,
    ),
    scans: &HashMap<String, Option<usize>>,
) {
    if let Some(admission) = &join_trace.0 {
        out.push_str("Admission join search\n");
        admission.append_to(out, scans);
        out.push_str("Final join search\n");
    }
    join_trace.1.append_to(out, scans);
}

pub(super) struct ExplainOnlyInput<'a> {
    pub(super) query_id: &'a str,
    pub(super) routing_mode: RoutingMode,
    pub(super) wall_ms: f64,
    pub(super) verbose: bool,
    pub(super) rendered: RenderedPlans,
    pub(super) join_trace: &'a (
        Option<goose_optimizer::JoinTrace>,
        goose_optimizer::JoinTrace,
    ),
    pub(super) rbo_trace: Vec<RboTraceDto>,
    pub(super) referenced_tables: Option<Vec<String>>,
}

pub(super) fn build_explain_only_response(input: ExplainOnlyInput<'_>) -> QueryExecutionResponse {
    let mut trace = String::new();
    if input.verbose {
        let mut search = String::new();
        write_join_search(&mut search, input.join_trace, &Default::default());
        trace.push_str(&goose_io::redact_uri_in_text(&search));
        trace.push_str("\n== RBO Rule Trace ==\n");
        for t in &input.rbo_trace {
            if t.changed {
                trace.push_str(&format!(
                    "[iter {}] {} APPLIED:\n{}\n",
                    t.iteration, t.rule_name, t.plan_tree
                ));
            }
        }
    }
    let explain_text = if let Some(tree) = input.rendered.json_plans {
        tree.optional("optimization_trace", input.verbose.then_some(trace))
            .render(ExplainFormat::Json)
    } else {
        format!(
            "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({:?}) ==\n{}\n{trace}",
            input.rendered.logical,
            input.rendered.optimized,
            input.routing_mode,
            input.rendered.physical,
        )
    };
    QueryExecutionResponse {
        logical_plan: input.rendered.logical,
        optimized_plan: input.rendered.optimized,
        physical_plan: input.rendered.physical,
        rbo_trace: input.rbo_trace,
        referenced_tables: input.referenced_tables,
        explain_text: Some(explain_text),
        ..QueryExecutionResponse::empty(input.query_id, input.routing_mode, input.wall_ms)
    }
}

pub(super) struct ExplainAnalyzeInput<'a> {
    pub(super) verbose: bool,
    pub(super) format: ExplainFormat,
    pub(super) routing_mode: RoutingMode,
    pub(super) cardinality: goose_exec::CardinalityProfile,
    pub(super) profile: &'a goose_exec::ExecutionProfile,
    pub(super) pruning: &'a ScanPruning<'a>,
    pub(super) join_trace: &'a (
        Option<goose_optimizer::JoinTrace>,
        goose_optimizer::JoinTrace,
    ),
    pub(super) output_rows: usize,
    pub(super) phases: &'a PlanningPhases,
    pub(super) logical_plan: &'a str,
    pub(super) optimized_plan: &'a str,
    pub(super) physical_plan: &'a str,
    pub(super) json_plans: Option<ExplainNode>,
}

pub(super) fn format_explain_analyze(input: ExplainAnalyzeInput<'_>) -> String {
    let mut tree = input.cardinality.explain_tree(
        input.profile,
        input.verbose,
        input.format,
        input.pruning,
        |out, scans| write_join_search(out, input.join_trace, scans),
    );
    if input.format == ExplainFormat::Json {
        tree.metric("output_rows", input.output_rows);
        if let Some(timing) = &input.profile.query_timing {
            tree.metric("planning_ns", timing.planning_ns);
        }
        for phase in PlanningPhase::ALL {
            tree.metric(phase.profile_key(), input.phases.total_ns(phase));
        }
        if let Some(plans) = input.json_plans {
            tree.children.insert(0, plans);
        }
    }
    let mut text = String::new();
    if input.verbose && input.format == ExplainFormat::Text {
        text = format!(
            "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({:?}) ==\n{}\n",
            input.logical_plan, input.optimized_plan, input.routing_mode, input.physical_plan,
        );
    }
    text.push_str(&tree.render_redacted(input.format, goose_io::redact_uri_in_text));
    text
}
