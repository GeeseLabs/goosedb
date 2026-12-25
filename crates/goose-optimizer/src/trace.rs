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

//! Structured transform tracing for logical optimization passes.
//!
//! Renders `initial -> [pass + derived LogicalProperties facts + verification] -> final`
//! using the shared `├─`/`└─`/`│` tree layout from `goose_ir::display`, with optional
//! `--all-passes` output and `why-not` diagnostics for unchanged or skipped rules.

use std::collections::HashMap;
use std::fmt;
use std::fmt::Write;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::display::ExplainNode;
use goose_ir::display::TreePrefix;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueRange;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::LogicalProperties;
use stacksafe::stacksafe;

use crate::BuiltinRuleId;
use crate::rules::join_reorder::JoinTrace;
use crate::rules::join_reorder::PricedSubset;

/// Optimizer pipeline stage in which a pass executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptimizerStage {
    Normalize,
    Main,
    PreReorder,
    JoinReorder,
    PostReorder,
    PostLayout,
}

impl OptimizerStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normalize => "normalize",
            Self::Main => "main",
            Self::PreReorder => "pre-reorder",
            Self::JoinReorder => "join-reorder",
            Self::PostReorder => "post-reorder",
            Self::PostLayout => "post-layout",
        }
    }
}

impl fmt::Display for OptimizerStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Result of running plan verification at an optimization boundary.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum VerifyStatus {
    #[default]
    NotRun,
    Ok,
    Error(String),
}

impl VerifyStatus {
    pub fn is_error(&self) -> bool {
        matches!(self, Self::Error(_))
    }

    fn format_badge(&self) -> Option<String> {
        match self {
            Self::NotRun => None,
            Self::Ok => Some("[verify: ok]".to_owned()),
            Self::Error(msg) => Some(format!("[verify: ERROR: {msg}]")),
        }
    }
}

/// Controls what [`crate::Optimizer::optimize_with_trace_options`] records and what
/// [`OptimizationResult::render_trace`] prints.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TraceOptions {
    /// Include passes that ran without changing the plan, as well as skipped rules.
    pub all_passes: bool,
    /// Annotate plan trees with derived [`LogicalProperties`] algebraic facts.
    pub include_facts: bool,
    /// Verify the plan on input, after every changing pass, and on final output.
    pub verify_each_pass: bool,
    /// Explain why a named rule (or `"all"` / `"*"` for every unchanged rule) did not fire.
    pub why_not_rule: Option<String>,
    /// Stop running further passes after the first pass whose verification fails.
    pub stop_on_verify_error: bool,
}

impl TraceOptions {
    pub fn with_all_passes(mut self, enabled: bool) -> Self {
        self.all_passes = enabled;
        self
    }

    pub fn with_facts(mut self, enabled: bool) -> Self {
        self.include_facts = enabled;
        self
    }

    pub fn with_verify(mut self, enabled: bool) -> Self {
        self.verify_each_pass = enabled;
        self
    }

    pub fn with_why_not(mut self, rule: impl Into<String>) -> Self {
        self.why_not_rule = Some(rule.into());
        self
    }

    pub fn with_stop_on_verify_error(mut self, enabled: bool) -> Self {
        self.stop_on_verify_error = enabled;
        self
    }

    pub(crate) fn matches_why_not(&self, rule_name: &str) -> bool {
        let Some(target) = self.why_not_rule.as_deref() else {
            return false;
        };
        target == "*"
            || target.eq_ignore_ascii_case("all")
            || target.eq_ignore_ascii_case(rule_name)
    }
}

/// One recorded optimizer pass application (or non-application).
#[derive(Debug, Clone)]
pub struct RuleTraceEntry {
    pub stage: OptimizerStage,
    pub iteration: usize,
    pub rule_name: &'static str,
    pub changed: bool,
    pub skipped: bool,
    pub plan_tree: String,
    pub plan_tree_with_facts: String,
    pub root_facts: String,
    pub verify: VerifyStatus,
    pub why_not: Option<String>,
}

/// Final optimized plan together with its structured pass trace and join-search diagnostics.
pub struct OptimizationResult {
    pub plan: LogicalPlan,
    pub initial_plan_tree: String,
    pub initial_plan_tree_with_facts: String,
    pub initial_verify: VerifyStatus,
    pub final_plan_tree: String,
    pub final_plan_tree_with_facts: String,
    pub final_verify: VerifyStatus,
    pub trace: Vec<RuleTraceEntry>,
    pub join_trace: String,
    pub join_subsets: Vec<PricedSubset>,
    pub(crate) join_scan_components: Vec<Vec<Option<String>>>,
    pub(crate) memo: PlanMemo,
}

impl fmt::Debug for OptimizationResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OptimizationResult")
            .field("plan", &self.plan)
            .field("initial_plan_tree", &self.initial_plan_tree)
            .field("initial_verify", &self.initial_verify)
            .field("final_plan_tree", &self.final_plan_tree)
            .field("final_verify", &self.final_verify)
            .field("trace", &self.trace)
            .field("join_trace", &self.join_trace)
            .field("join_subsets", &self.join_subsets)
            .field("memo_stats", &self.memo.stats())
            .finish()
    }
}

impl Clone for OptimizationResult {
    fn clone(&self) -> Self {
        Self {
            plan: self.plan.clone(),
            initial_plan_tree: self.initial_plan_tree.clone(),
            initial_plan_tree_with_facts: self.initial_plan_tree_with_facts.clone(),
            initial_verify: self.initial_verify.clone(),
            final_plan_tree: self.final_plan_tree.clone(),
            final_plan_tree_with_facts: self.final_plan_tree_with_facts.clone(),
            final_verify: self.final_verify.clone(),
            trace: self.trace.clone(),
            join_trace: self.join_trace.clone(),
            join_subsets: self.join_subsets.clone(),
            join_scan_components: self.join_scan_components.clone(),
            // Avoid cloning large per-query memo tables on trace clones.
            memo: PlanMemo::new(),
        }
    }
}

impl OptimizationResult {
    /// Take ownership of the optimizer's warm [`PlanMemo`] so downstream physical planning
    /// reuses interned `PlanId`s and cached `LogicalProperties` without re-derivation.
    pub fn take_memo(&mut self) -> PlanMemo {
        std::mem::take(&mut self.memo)
    }

    pub fn take_join_search(&mut self) -> JoinTrace {
        JoinTrace {
            text: std::mem::take(&mut self.join_trace),
            scan_components: std::mem::take(&mut self.join_scan_components),
            subsets: std::mem::take(&mut self.join_subsets),
        }
    }

    /// Returns `true` if any recorded initial, per-pass, or final verification check failed.
    pub fn has_verify_errors(&self) -> bool {
        self.initial_verify.is_error()
            || self.final_verify.is_error()
            || self.trace.iter().any(|entry| entry.verify.is_error())
    }

    /// Returns the first failing pass name and error message, if any pass verification failed.
    pub fn first_verify_error(&self) -> Option<(&'static str, &str)> {
        if let VerifyStatus::Error(msg) = &self.initial_verify {
            return Some(("Initial", msg.as_str()));
        }
        for entry in &self.trace {
            if let VerifyStatus::Error(msg) = &entry.verify {
                return Some((entry.rule_name, msg.as_str()));
            }
        }
        if let VerifyStatus::Error(msg) = &self.final_verify {
            return Some(("Final", msg.as_str()));
        }
        None
    }

    /// Compact RBO trace format used by `EXPLAIN VERBOSE`.
    pub fn format_trace(&self) -> String {
        let mut out = String::new();
        for entry in &self.trace {
            if entry.changed {
                let _ = writeln!(
                    out,
                    "[iter {}] Rule {} APPLIED:\n{}",
                    entry.iteration, entry.rule_name, entry.plan_tree
                );
            }
        }
        if out.is_empty() {
            out.push_str("No RBO rules modified the plan.\n");
        }
        out.push_str(&self.join_trace);
        out
    }

    /// Renders a structured `initial -> [passes] -> final` transform trace honoring `options`.
    pub fn render_trace(&self, options: &TraceOptions) -> String {
        let mut out = String::new();

        out.push_str("== Initial Logical Plan ==");
        if let Some(badge) = self.initial_verify.format_badge() {
            let _ = write!(out, " {badge}");
        }
        out.push('\n');
        let initial_tree = if options.include_facts && !self.initial_plan_tree_with_facts.is_empty()
        {
            &self.initial_plan_tree_with_facts
        } else {
            &self.initial_plan_tree
        };
        out.push_str(initial_tree);

        out.push_str("\n== Optimization Passes ==\n");
        let mut printed_any_pass = false;
        let mut applied_count = 0usize;
        for entry in &self.trace {
            if entry.changed {
                applied_count += 1;
            }
            let show = entry.changed
                || options.all_passes
                || options.matches_why_not(entry.rule_name)
                || entry.verify.is_error();
            if !show {
                continue;
            }
            printed_any_pass = true;
            let status = if entry.skipped {
                "skipped"
            } else if entry.changed {
                "APPLIED"
            } else {
                "unchanged"
            };
            let _ = write!(
                out,
                "[{} iter {}] {} ({status})",
                entry.stage, entry.iteration, entry.rule_name
            );
            if let Some(badge) = entry.verify.format_badge() {
                let _ = write!(out, " {badge}");
            }
            if !entry.changed
                && let Some(reason) = &entry.why_not
            {
                let _ = write!(out, " -- why-not: {reason}");
            }
            out.push('\n');

            if entry.changed {
                let tree = if options.include_facts && !entry.plan_tree_with_facts.is_empty() {
                    &entry.plan_tree_with_facts
                } else {
                    &entry.plan_tree
                };
                out.push_str(tree);
                if !tree.ends_with('\n') {
                    out.push('\n');
                }
            }
        }
        if !printed_any_pass {
            out.push_str("No optimizer passes modified the plan.\n");
        } else if applied_count == 0 {
            out.push_str("(0 passes modified the plan)\n");
        }

        if !self.join_trace.is_empty() {
            out.push_str("\n== Join Search Trace ==\n");
            out.push_str(&self.join_trace);
            if !self.join_trace.ends_with('\n') {
                out.push('\n');
            }
        }

        out.push_str("\n== Final Logical Plan ==");
        if let Some(badge) = self.final_verify.format_badge() {
            let _ = write!(out, " {badge}");
        }
        out.push('\n');
        let final_tree = if options.include_facts && !self.final_plan_tree_with_facts.is_empty() {
            &self.final_plan_tree_with_facts
        } else {
            &self.final_plan_tree
        };
        out.push_str(final_tree);
        out
    }
}

struct FactsTree {
    summary: String,
    children: Vec<Self>,
}

/// Renders `plan` using the standard `├─`/`└─`/`│` layout with derived [`LogicalProperties`]
/// annotations attached beneath every node that carries non-empty algebraic facts.
pub(crate) fn display_tree_with_facts(plan: &LogicalPlan) -> String {
    let explain = plan.explain_tree();
    let (_, facts) = build_facts_tree(plan, &mut HashMap::new());
    let mut out = String::new();
    write_annotated_tree(&explain, &facts, TreePrefix::default(), &mut out);
    out
}

/// Formats root-level derived [`LogicalProperties`] for `plan` as a compact single-line summary.
pub(crate) fn summarize_root_facts(plan: &LogicalPlan) -> String {
    let props = LogicalProperties::derive(plan);
    let schema = props
        .schema
        .as_deref()
        .cloned()
        .unwrap_or_else(|| plan.schema());
    format_logical_properties(&props, &schema, false)
}

/// Shared bottom-up `LogicalProperties` walker that handles `WithCtes` / `CteRef` scoping once
/// and lets callers fold any side-channel output `T` (facts tree or plan inventory).
#[stacksafe]
fn walk_plan_with_props<T>(
    plan: &LogicalPlan,
    scoped: &mut HashMap<u64, LogicalProperties>,
    on_node: &mut impl FnMut(&LogicalPlan, &LogicalProperties, Vec<T>) -> T,
) -> (LogicalProperties, T) {
    match plan {
        LogicalPlan::CteRef { id, schema } => {
            let props = scoped
                .get(id)
                .map(|p| p.for_cte_consumer(schema))
                .unwrap_or_default();
            let value = on_node(plan, &props, Vec::new());
            (props, value)
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut restore = Vec::with_capacity(ctes.len());
            let mut safe = true;
            let mut child_values = Vec::with_capacity(ctes.len() + 1);
            for def in ctes {
                restore.push((def.id, scoped.insert(def.id, LogicalProperties::default())));
                let (p, val) = walk_plan_with_props(&def.plan, scoped, on_node);
                safe &= p.infallible;
                scoped.insert(def.id, p);
                child_values.push(val);
            }
            let (mut body_props, body_val) = walk_plan_with_props(body, scoped, on_node);
            body_props.infallible &= safe;
            child_values.push(body_val);
            for (id, previous) in restore.into_iter().rev() {
                if let Some(previous) = previous {
                    scoped.insert(id, previous);
                } else {
                    scoped.remove(&id);
                }
            }
            let value = on_node(plan, &body_props, child_values);
            (body_props, value)
        }
        _ => {
            let plan_children = plan.children();
            let mut child_props = Vec::with_capacity(plan_children.len());
            let mut child_values = Vec::with_capacity(plan_children.len());
            for child in plan_children {
                let (p, val) = walk_plan_with_props(child, scoped, on_node);
                child_props.push(p);
                child_values.push(val);
            }
            let props = LogicalProperties::from_children(plan, child_props);
            let value = on_node(plan, &props, child_values);
            (props, value)
        }
    }
}

fn build_facts_tree(
    plan: &LogicalPlan,
    scoped: &mut HashMap<u64, LogicalProperties>,
) -> (LogicalProperties, FactsTree) {
    walk_plan_with_props(plan, scoped, &mut |node, props, child_trees| {
        let schema = match node {
            LogicalPlan::CteRef { schema, .. } => std::borrow::Cow::Borrowed(schema),
            _ => props
                .schema
                .as_deref()
                .map(std::borrow::Cow::Borrowed)
                .unwrap_or_else(|| std::borrow::Cow::Owned(node.schema())),
        };
        let has_exprs = matches!(
            node,
            LogicalPlan::Filter { .. }
                | LogicalPlan::Project { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Join { .. }
                | LogicalPlan::Window { .. }
        );
        let summary = format_logical_properties(props, &schema, has_exprs);
        let children = if matches!(node, LogicalPlan::WithCtes { .. }) {
            // Matches `LogicalPlan::format_node`, which wraps each CTE in `ExplainNode("CTE")`
            // and the body in `ExplainNode("Body")`.
            child_trees
                .into_iter()
                .map(|tree| FactsTree {
                    summary: String::new(),
                    children: vec![tree],
                })
                .collect()
        } else {
            child_trees
        };
        FactsTree { summary, children }
    })
}

#[stacksafe]
fn write_annotated_tree(node: &ExplainNode, facts: &FactsTree, pad: TreePrefix, out: &mut String) {
    node.write_plan_line(&pad, out);
    if !facts.summary.is_empty() {
        let connector = if node.children.is_empty() {
            "  "
        } else {
            "│ "
        };
        let _ = writeln!(
            out,
            "{}{connector}facts: {}",
            pad.continuation(),
            facts.summary
        );
    }
    for (i, child) in node.children.iter().enumerate() {
        let child_pad = pad.child(i + 1 == node.children.len());
        if let Some(child_facts) = facts.children.get(i) {
            write_annotated_tree(child, child_facts, child_pad, out);
        } else {
            let empty = FactsTree {
                summary: String::new(),
                children: Vec::new(),
            };
            write_annotated_tree(child, &empty, child_pad, out);
        }
    }
}

fn slot_label(schema: &Schema, slot: usize) -> String {
    let Some(field) = schema.fields.get(slot) else {
        return format!("col@{slot}");
    };
    let duplicate_name = schema
        .fields
        .iter()
        .filter(|f| f.name == field.name)
        .count()
        > 1;
    if duplicate_name {
        if let Some(id) = field.id.bound() {
            format!("{}#{}", field.name, id.0)
        } else {
            format!("{}@{slot}", field.name)
        }
    } else {
        field.name.clone()
    }
}

fn format_range(range: &ValueRange) -> String {
    let mut out = String::new();
    match range.start() {
        DomainCut::Start => out.push_str("(-inf"),
        DomainCut::Before(v) => {
            let _ = write!(out, "[{v}");
        }
        DomainCut::After(v) => {
            let _ = write!(out, "({v}");
        }
        DomainCut::End => out.push_str("(+inf"),
    }
    out.push_str(", ");
    match range.end() {
        DomainCut::Start => out.push_str("-inf)"),
        DomainCut::Before(v) => {
            let _ = write!(out, "{v})");
        }
        DomainCut::After(v) => {
            let _ = write!(out, "{v}]");
        }
        DomainCut::End => out.push_str("+inf)"),
    }
    out
}

fn format_domain(domain: &ProvenDomain) -> Option<String> {
    if domain.is_empty() {
        return Some("empty".to_owned());
    }
    let dt = domain.data_type();
    if *domain == ProvenDomain::all(dt.clone())
        || *domain == ProvenDomain::null_only(dt.clone()).complement()
    {
        return None;
    }
    let ranges = domain.ranges();
    let mut parts: Vec<String> = ranges.iter().map(format_range).collect();
    if domain.may_be_nan() {
        parts.push("NaN".to_owned());
    }
    if domain.may_be_null() {
        parts.push("NULL".to_owned());
    }
    (!parts.is_empty()).then(|| parts.join(" | "))
}

/// Formats derived [`LogicalProperties`] against `schema` as a deterministic, human-readable line.
pub(crate) fn format_logical_properties(
    props: &LogicalProperties,
    schema: &Schema,
    show_fallible: bool,
) -> String {
    let mut parts = Vec::new();

    if props.is_contradictory() {
        parts.push("rows=0 (empty)".to_owned());
    } else if props.min_rows > 0 || props.max_rows.is_some() {
        match props.max_rows {
            Some(max) => parts.push(format!("rows={}..={max}", props.min_rows)),
            None => parts.push(format!("rows>={}", props.min_rows)),
        }
    }

    if show_fallible && !props.infallible {
        parts.push("fallible".to_owned());
    }

    let keys: Vec<String> = props
        .unique_keys
        .iter()
        .map(|key| {
            let cols: Vec<String> = key.iter().map(|&s| slot_label(schema, s)).collect();
            format!("({})", cols.join(", "))
        })
        .collect();
    if !keys.is_empty() {
        parts.push(format!("unique=[{}]", keys.join(", ")));
    }

    let mut const_slots: Vec<usize> = props.constants.keys().copied().collect();
    const_slots.sort_unstable();
    if !const_slots.is_empty() {
        let entries: Vec<String> = const_slots
            .iter()
            .filter_map(|&slot| {
                props
                    .constants
                    .get(&slot)
                    .map(|val| format!("{}={val}", slot_label(schema, slot)))
            })
            .collect();
        parts.push(format!("const={{{}}}", entries.join(", ")));
    }

    if !props.non_null.is_empty() {
        let cols: Vec<String> = props
            .non_null
            .iter()
            .map(|&slot| slot_label(schema, slot))
            .collect();
        parts.push(format!("not_null=[{}]", cols.join(", ")));
    }

    let bounds: Vec<String> = props
        .domains
        .iter()
        .filter(|(slot, _)| !props.constants.contains_key(slot))
        .filter_map(|(&slot, domain)| {
            format_domain(domain)
                .map(|rendered| format!("{}: {rendered}", slot_label(schema, slot)))
        })
        .collect();
    if !bounds.is_empty() {
        parts.push(format!("bounds={{{}}}", bounds.join(", ")));
    }

    let equivs: Vec<String> = props
        .equivalences
        .iter()
        .filter(|class| class.len() >= 2)
        .map(|class| {
            let cols: Vec<String> = class.iter().map(|&s| slot_label(schema, s)).collect();
            format!("[{}]", cols.join(", "))
        })
        .collect();
    if !equivs.is_empty() {
        parts.push(format!("equiv=[{}]", equivs.join(", ")));
    }

    if !props.ordering.is_empty() {
        let keys: Vec<String> = props
            .ordering
            .iter()
            .map(|k| {
                let dir = if k.ascending { "ASC" } else { "DESC" };
                let nulls = if k.nulls_first {
                    " NULLS FIRST"
                } else {
                    " NULLS LAST"
                };
                format!("{} {dir}{nulls}", slot_label(schema, k.slot))
            })
            .collect();
        parts.push(format!("order=[{}]", keys.join(", ")));
    }

    parts.join(", ")
}

#[derive(Default)]
struct PlanInventory {
    filters: usize,
    adjacent_filters: usize,
    joins: usize,
    inner_joins: usize,
    outer_joins: usize,
    join_residual_filters: usize,
    aggregates: usize,
    windows: usize,
    limits: usize,
    sorts: usize,
    ctes: usize,
    subqueries: usize,
    non_empty_equivalences: bool,
    any_constants: bool,
    any_bounds: bool,
    any_unique_keys: bool,
}

fn collect_expr_subqueries(expr: &Expr, count: &mut usize) {
    let _ = expr.any_expr(&mut |node| {
        if matches!(
            node,
            Expr::ScalarSubquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
        ) {
            *count += 1;
        }
        false
    });
}

fn inspect_plan(
    plan: &LogicalPlan,
    scoped: &mut HashMap<u64, LogicalProperties>,
    inv: &mut PlanInventory,
) -> LogicalProperties {
    let (props, ()) = walk_plan_with_props(plan, scoped, &mut |node, props, _: Vec<()>| {
        match node {
            LogicalPlan::Filter { input, predicate } => {
                inv.filters += 1;
                if matches!(input.as_ref(), LogicalPlan::Filter { .. }) {
                    inv.adjacent_filters += 1;
                }
                collect_expr_subqueries(predicate, &mut inv.subqueries);
            }
            LogicalPlan::Project { exprs, .. } => {
                for e in exprs {
                    collect_expr_subqueries(e, &mut inv.subqueries);
                }
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                inv.joins += 1;
                match kind.schema_join_type() {
                    JoinType::Inner if !kind.is_asof() => inv.inner_joins += 1,
                    JoinType::Left | JoinType::Right | JoinType::Full if !kind.is_asof() => {
                        inv.outer_joins += 1;
                    }
                    _ => {}
                }
                if let Some(spec) = kind.as_mark_in() {
                    collect_expr_subqueries(&spec.left_expr, &mut inv.subqueries);
                    collect_expr_subqueries(&spec.right_expr, &mut inv.subqueries);
                } else if let Some(spec) = kind.as_asof() {
                    collect_expr_subqueries(&spec.left_time, &mut inv.subqueries);
                    collect_expr_subqueries(&spec.right_time, &mut inv.subqueries);
                }
                if let Some(cond) = condition {
                    collect_expr_subqueries(cond, &mut inv.subqueries);
                    let (ls, rs) = (left.schema_ref(), right.schema_ref());
                    let (_, residual) = crate::support::bindings::split_join_condition_infallible(
                        Some(cond),
                        &ls,
                        &rs,
                    );
                    if residual.is_some() {
                        inv.join_residual_filters += 1;
                    }
                }
            }
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                ..
            } => {
                inv.aggregates += 1;
                for e in group_exprs.iter().chain(aggr_exprs) {
                    collect_expr_subqueries(e, &mut inv.subqueries);
                }
            }
            LogicalPlan::Window { .. } => inv.windows += 1,
            LogicalPlan::Limit { .. } => inv.limits += 1,
            LogicalPlan::Sort { .. } => inv.sorts += 1,
            LogicalPlan::WithCtes { ctes, .. } => inv.ctes += ctes.len(),
            _ => {}
        }
        if props.equivalences.iter().any(|c| c.len() >= 2) {
            inv.non_empty_equivalences = true;
        }
        if !props.constants.is_empty() {
            inv.any_constants = true;
        }
        if props.domains.values().any(|d| format_domain(d).is_some()) {
            inv.any_bounds = true;
        }
        if props.unique_keys.iter().next().is_some() {
            inv.any_unique_keys = true;
        }
    });
    props
}

/// Produces a concrete diagnostic explaining why a rule did not modify `plan`.
pub(crate) fn diagnose_why_not(
    rule_id: Option<BuiltinRuleId>,
    plan: &LogicalPlan,
    skipped: bool,
    has_stats: bool,
) -> String {
    if skipped {
        return "skipped via --without-rule".to_owned();
    }
    let mut inv = PlanInventory::default();
    let root_props = inspect_plan(plan, &mut HashMap::new(), &mut inv);
    match rule_id {
        Some(BuiltinRuleId::SubqueryDecorrelation) => {
            if inv.subqueries == 0 {
                "no subquery expressions in plan".to_owned()
            } else {
                format!(
                    "{} subquery expression(s) present, none matched decorrelation preconditions",
                    inv.subqueries
                )
            }
        }
        Some(BuiltinRuleId::InlineCte) => {
            if inv.ctes == 0 {
                "no WithCtes nodes in plan".to_owned()
            } else {
                format!(
                    "{} CTE(s) retained (shared/materialized or non-inlinable)",
                    inv.ctes
                )
            }
        }
        Some(BuiltinRuleId::SharedCteFilters) => {
            if inv.ctes == 0 {
                "no WithCtes nodes in plan".to_owned()
            } else {
                "no common filter predicates pushable across CTE consumers".to_owned()
            }
        }
        Some(BuiltinRuleId::ConstantFolding) => {
            "no foldable constant or simplifiable scalar expressions".to_owned()
        }
        Some(BuiltinRuleId::Canonicalize) => {
            "plan and scalar expressions are already in canonical form".to_owned()
        }
        Some(BuiltinRuleId::MergeSameTableAggregates) => {
            if inv.aggregates < 2 {
                format!("fewer than 2 Aggregate nodes in plan ({})", inv.aggregates)
            } else {
                "no compatible join of same-table aggregates matched merge preconditions".to_owned()
            }
        }
        Some(BuiltinRuleId::FilterMerge) => {
            if inv.adjacent_filters == 0 {
                "no adjacent Filter(Filter(..)) nodes to merge".to_owned()
            } else {
                "adjacent filters not eligible for merge".to_owned()
            }
        }
        Some(BuiltinRuleId::JoinReductions) => {
            if inv.joins == 0 {
                "no Join nodes in plan".to_owned()
            } else if !inv.any_unique_keys {
                format!(
                    "{} join(s) present (outer={}), no unique keys proven to justify join elimination or narrowing",
                    inv.joins, inv.outer_joins
                )
            } else {
                format!(
                    "{} join(s) present (outer={}), no reduction precondition matched (e.g. referenced right columns or nullable/unmatched keys)",
                    inv.joins, inv.outer_joins
                )
            }
        }
        Some(BuiltinRuleId::EquivalencePropagation) => {
            if !inv.non_empty_equivalences && !inv.any_constants && !inv.any_bounds {
                "no proven non-null equalities, constants, or domain bounds in plan".to_owned()
            } else {
                "proven equalities/constants/bounds yielded no new derivable predicates or rewrites"
                    .to_owned()
            }
        }
        Some(BuiltinRuleId::PredicatePushdown) => {
            if inv.filters == 0 && inv.join_residual_filters == 0 {
                "no Filter or residual Join predicates to push".to_owned()
            } else {
                format!(
                    "{} Filter(s) and {} residual Join filter(s) already at lowest valid boundary",
                    inv.filters, inv.join_residual_filters
                )
            }
        }
        Some(BuiltinRuleId::WindowTopNPushdown) => {
            if inv.windows == 0 {
                "no Window nodes in plan".to_owned()
            } else {
                format!(
                    "{} Window node(s) present, no qualifying rank/row_number cutoff filter above Window",
                    inv.windows
                )
            }
        }
        Some(BuiltinRuleId::ReorderWindows) => {
            if inv.windows < 2 {
                "fewer than 2 Window nodes in plan".to_owned()
            } else {
                format!(
                    "{} Window node(s) present, already in canonical prefix/partition order",
                    inv.windows
                )
            }
        }
        Some(BuiltinRuleId::ProjectionPruning | BuiltinRuleId::FinalProjectionPruning) => {
            "all projected and scanned columns are referenced or schemas already minimal".to_owned()
        }
        Some(BuiltinRuleId::ExistentialSelfJoin) => {
            if inv.joins == 0 {
                "no Join nodes in plan".to_owned()
            } else {
                format!(
                    "{} join(s) present, none matched existential self-join pattern",
                    inv.joins
                )
            }
        }
        Some(BuiltinRuleId::LimitPushdown) => {
            if inv.limits == 0 {
                "no Limit nodes in plan".to_owned()
            } else {
                format!(
                    "{} Limit node(s) already at lowest valid pushdown boundary",
                    inv.limits
                )
            }
        }
        Some(BuiltinRuleId::PruneGroupByKeys) => {
            if inv.aggregates == 0 {
                "no Aggregate nodes in plan".to_owned()
            } else {
                "no functionally determined GROUP BY keys found".to_owned()
            }
        }
        Some(BuiltinRuleId::RedundantElimination) => {
            if inv.sorts == 0 && inv.aggregates == 0 && !root_props.is_contradictory() {
                "no Sort, Aggregate, or empty-subtree simplification targets".to_owned()
            } else {
                "no redundant Sort, Aggregate, Project, or empty input proven by LogicalProperties"
                    .to_owned()
            }
        }
        Some(BuiltinRuleId::JoinReorder) => {
            if inv.inner_joins < 2 {
                format!(
                    "fewer than 2 reorderable Inner Join nodes in plan ({})",
                    inv.inner_joins
                )
            } else if !has_stats {
                "no catalog statistics provided or current join order already lowest cost"
                    .to_owned()
            } else {
                "current join order already selected as lowest cost".to_owned()
            }
        }
        Some(BuiltinRuleId::GroupedMembership) => {
            if inv.joins == 0 || inv.aggregates == 0 {
                "requires both Join and Aggregate nodes".to_owned()
            } else {
                "no grouped membership join pattern matched".to_owned()
            }
        }
        Some(BuiltinRuleId::IntersectInputs) => {
            if inv.joins == 0 {
                "no Join nodes in plan".to_owned()
            } else {
                "no eligible null-safe LeftSemi intersection input rewrite matched".to_owned()
            }
        }
        Some(BuiltinRuleId::PreReorderCommonSubplans | BuiltinRuleId::CommonSubplans) => {
            "no repeated eligible common subplans detected".to_owned()
        }
        Some(BuiltinRuleId::NarrowJoinProject) => {
            if inv.joins == 0 {
                "no Join nodes in plan".to_owned()
            } else {
                "join output projections already narrow".to_owned()
            }
        }
        Some(BuiltinRuleId::EagerDistinctPushdown) => {
            if !has_stats {
                "no catalog statistics provided".to_owned()
            } else if inv.aggregates == 0 || inv.inner_joins == 0 {
                "requires both a DISTINCT Aggregate and an Inner Join".to_owned()
            } else {
                "no eligible DISTINCT-over-Inner-Join pattern satisfied cost and safety preconditions"
                    .to_owned()
            }
        }
        None => {
            let root = format_logical_properties(&root_props, &plan.schema(), false);
            if root.is_empty() {
                "rule returned changed=false".to_owned()
            } else {
                format!("rule returned changed=false (root facts: {root})")
            }
        }
    }
}
