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

//! Structured, human-readable trace for physical property planning, candidate
//! enumeration, enforcer synthesis, and branch-and-bound pruning.
//!
//! Renders trees using the shared `├─` / `└─` / `│` layout from
//! [`goose_ir::display::TreePrefix`] so physical planning traces align visually
//! with `goose-optimizer`'s logical transform traces and `EXPLAIN` output.

use std::fmt;
use std::fmt::Write;

use goose_ir::Schema;
use goose_ir::display::TreePrefix;
use goose_ir::properties::LogicalProperties;

use crate::planner::PhysicalCost;
use crate::planner::properties::EnforceAction;

/// Rendering controls for [`PhysicalPlannerTrace::render`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhysicalTraceOptions {
    /// Include pruned and rejected candidates alongside winners and dominated alternatives.
    pub include_pruned: bool,
    /// Render logical algebraic facts (`equivalences`, `constants`, `FDs`, `max_rows`) used
    /// during property satisfaction checks.
    pub include_facts: bool,
    /// Render full `(net, work, state)` cost breakdowns on every candidate line.
    pub include_costs: bool,
}

impl Default for PhysicalTraceOptions {
    fn default() -> Self {
        Self {
            include_pruned: true,
            include_facts: true,
            include_costs: true,
        }
    }
}

impl PhysicalTraceOptions {
    pub fn compact() -> Self {
        Self {
            include_pruned: false,
            include_facts: false,
            include_costs: true,
        }
    }

    pub fn with_pruned(mut self, include_pruned: bool) -> Self {
        self.include_pruned = include_pruned;
        self
    }

    pub fn with_facts(mut self, include_facts: bool) -> Self {
        self.include_facts = include_facts;
        self
    }

    pub fn with_costs(mut self, include_costs: bool) -> Self {
        self.include_costs = include_costs;
        self
    }
}

/// Outcome of one physical implementation candidate evaluated for a search node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CandidateStatus {
    Winner,
    Dominated,
    PrunedByBound { bound: PhysicalCost },
    Rejected { reason: String },
}

impl CandidateStatus {
    fn is_pruned_or_rejected(&self) -> bool {
        matches!(self, Self::PrunedByBound { .. } | Self::Rejected { .. })
    }
}

/// One candidate physical strategy recorded under a [`PhysicalTraceNode`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhysicalCandidateTrace {
    pub strategy: String,
    pub delivered: Option<String>,
    pub enforcer: EnforceAction,
    pub cost: Option<PhysicalCost>,
    pub status: CandidateStatus,
    pub note: Option<String>,
}

/// One node in the physical planning decision tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhysicalTraceNode {
    pub operator: String,
    pub plan_id: Option<u32>,
    pub scope_id: Option<u32>,
    pub cte_env_id: Option<u32>,
    pub required: String,
    pub logical_facts: Option<String>,
    pub cache_hit: bool,
    pub candidates: Vec<PhysicalCandidateTrace>,
    pub winner_delivered: Option<String>,
    pub winner_cost: Option<PhysicalCost>,
    pub children: Vec<PhysicalTraceNode>,
}

impl PhysicalTraceNode {
    pub fn new(operator: impl Into<String>, required: impl Into<String>) -> Self {
        Self {
            operator: operator.into(),
            plan_id: None,
            scope_id: None,
            cte_env_id: None,
            required: required.into(),
            logical_facts: None,
            cache_hit: false,
            candidates: Vec::new(),
            winner_delivered: None,
            winner_cost: None,
            children: Vec::new(),
        }
    }

    pub fn with_memo_ids(
        mut self,
        plan_id: Option<u32>,
        scope_id: Option<u32>,
        cte_env_id: Option<u32>,
    ) -> Self {
        self.plan_id = plan_id;
        self.scope_id = scope_id;
        self.cte_env_id = cte_env_id;
        self
    }
}

/// Structured physical planning trace accumulated during a query's physical search.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PhysicalPlannerTrace {
    pub workers: usize,
    pub states_visited: usize,
    pub cache_hits: usize,
    pub budget_fallbacks: usize,
    pub roots: Vec<PhysicalTraceNode>,
    stack: Vec<PhysicalTraceNode>,
}

impl PhysicalPlannerTrace {
    pub fn new(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            states_visited: 0,
            cache_hits: 0,
            budget_fallbacks: 0,
            roots: Vec::new(),
            stack: Vec::new(),
        }
    }

    /// Begin tracing a physical search node. Must be paired with [`Self::finish_node`].
    pub fn enter_node(
        &mut self,
        operator: impl Into<String>,
        required: impl Into<String>,
        plan_id: Option<u32>,
        scope_id: Option<u32>,
        cte_env_id: Option<u32>,
    ) {
        self.states_visited += 1;
        let node =
            PhysicalTraceNode::new(operator, required).with_memo_ids(plan_id, scope_id, cte_env_id);
        self.stack.push(node);
    }

    /// Attach concise algebraic facts (`equivalences`, `constants`, `FDs`, `max_rows`)
    /// to the currently open node.
    pub fn set_logical_facts(&mut self, facts: Option<String>) {
        if let Some(top) = self.stack.last_mut() {
            top.logical_facts = facts;
        }
    }

    /// Mark the currently open node as satisfied by a physical memo cache hit.
    pub fn mark_cache_hit(&mut self, delivered: impl Into<String>, cost: PhysicalCost) {
        self.cache_hits += 1;
        if let Some(top) = self.stack.last_mut() {
            top.cache_hit = true;
            top.winner_delivered = Some(delivered.into());
            top.winner_cost = Some(cost);
        }
    }

    /// Record a candidate implementation evaluated for the currently open node.
    pub fn record_candidate(&mut self, candidate: PhysicalCandidateTrace) {
        if let Some(top) = self.stack.last_mut() {
            top.candidates.push(candidate);
        }
    }

    /// Record a budget-limit fallback on the trace summary.
    pub fn record_budget_fallback(&mut self) {
        self.budget_fallbacks += 1;
    }

    /// Close the current node, recording its winning delivered properties and cost.
    pub fn finish_node(
        &mut self,
        winner_delivered: Option<String>,
        winner_cost: Option<PhysicalCost>,
    ) {
        let Some(mut node) = self.stack.pop() else {
            return;
        };
        if winner_delivered.is_some() {
            node.winner_delivered = winner_delivered;
        }
        if winner_cost.is_some() {
            node.winner_cost = winner_cost;
        }
        if let Some(parent) = self.stack.last_mut() {
            parent.children.push(node);
        } else {
            self.roots.push(node);
        }
    }

    /// Render the trace as a clean, scannable tree matching GooseDB's EXPLAIN aesthetic.
    pub fn render(&self, options: &PhysicalTraceOptions) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "== Physical Planning Trace (workers={}, states={}, cache_hits={}, fallbacks={}) ==",
            self.workers, self.states_visited, self.cache_hits, self.budget_fallbacks
        );
        if self.roots.is_empty() {
            out.push_str("(empty trace)\n");
            return out;
        }
        let root_prefix = TreePrefix::default();
        for (i, root) in self.roots.iter().enumerate() {
            let is_last = i + 1 == self.roots.len();
            render_node(root, &root_prefix.child(is_last), options, &mut out);
        }
        out
    }
}

impl fmt::Display for PhysicalPlannerTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.render(&PhysicalTraceOptions::default()))
    }
}

/// Format proven [`LogicalProperties`] facts relevant to physical property satisfaction
/// (`equivalences`, `constants`, `functional_deps`, `max_rows <= 1`) in a compact single line.
pub fn format_logical_facts(lprops: &LogicalProperties, schema: &Schema) -> Option<String> {
    let slot_label = |slot: usize| -> String {
        schema.fields.get(slot).map_or_else(
            || format!("@{slot}"),
            |f| {
                let id = f.column_id();
                if id.is_bound() {
                    format!("{}{id}", f.name)
                } else {
                    f.name.clone()
                }
            },
        )
    };

    let mut parts = Vec::new();
    if let Some(max_rows) = lprops.max_rows
        && max_rows <= 1
    {
        parts.push(format!("max_rows<={max_rows}"));
    }

    if !lprops.constants.is_empty() {
        let mut consts: Vec<(usize, String)> = lprops
            .constants
            .iter()
            .map(|(&slot, val)| (slot, format!("{}={val}", slot_label(slot))))
            .collect();
        consts.sort_by_key(|(slot, _)| *slot);
        let joined = consts
            .into_iter()
            .map(|(_, s)| s)
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("const={{{joined}}}"));
    }

    if !lprops.equivalences.is_empty() {
        let classes = lprops
            .equivalences
            .iter()
            .filter(|c| c.len() >= 2)
            .map(|c| {
                c.iter()
                    .map(|&s| slot_label(s))
                    .collect::<Vec<_>>()
                    .join("=")
            })
            .collect::<Vec<_>>();
        if !classes.is_empty() {
            parts.push(format!("eq={{{}}}", classes.join(", ")));
        }
    }

    if !lprops.functional_deps.is_empty() {
        let fds = lprops
            .functional_deps
            .iter()
            .map(|fd| {
                let lhs = fd
                    .determinant
                    .iter()
                    .map(|&s| slot_label(s))
                    .collect::<Vec<_>>()
                    .join(",");
                let rhs = fd
                    .dependent
                    .iter()
                    .map(|&s| slot_label(s))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{lhs}->{rhs}")
            })
            .collect::<Vec<_>>();
        parts.push(format!("fd={{{}}}", fds.join("; ")));
    }

    (!parts.is_empty()).then(|| parts.join(" | "))
}

#[stacksafe::stacksafe]
fn render_node(
    node: &PhysicalTraceNode,
    prefix: &TreePrefix,
    options: &PhysicalTraceOptions,
    out: &mut String,
) {
    let _ = write!(out, "{prefix}{}", node.operator);
    if node.plan_id.is_some() || node.scope_id.is_some() || node.cte_env_id.is_some() {
        out.push_str(" [");
        let mut first = true;
        if let Some(pid) = node.plan_id {
            let _ = write!(out, "plan#{pid}");
            first = false;
        }
        if let Some(sid) = node.scope_id {
            if !first {
                out.push(' ');
            }
            let _ = write!(out, "scope#{sid}");
            first = false;
        }
        if let Some(cid) = node.cte_env_id {
            if !first {
                out.push(' ');
            }
            let _ = write!(out, "cte#{cid}");
        }
        out.push(']');
    }
    if node.cache_hit {
        out.push_str(" [CACHE HIT]");
    }
    out.push('\n');

    let cont = prefix.continuation();
    let _ = writeln!(out, "{cont}req: {}", node.required);

    if options.include_facts
        && let Some(facts) = &node.logical_facts
    {
        let _ = writeln!(out, "{cont}facts: {facts}");
    }

    if node.cache_hit {
        if let Some(del) = &node.winner_delivered {
            let _ = write!(out, "{cont}delivered: {del}");
            if options.include_costs
                && let Some(cost) = node.winner_cost
            {
                let _ = write!(out, " | {cost}");
            }
            out.push('\n');
        }
    } else if !node.candidates.is_empty() {
        let visible: Vec<&PhysicalCandidateTrace> = node
            .candidates
            .iter()
            .filter(|c| options.include_pruned || !c.status.is_pruned_or_rejected())
            .collect();
        if !visible.is_empty() {
            let _ = writeln!(out, "{cont}candidates:");
            for cand in visible {
                let (marker, badge) = match &cand.status {
                    CandidateStatus::Winner => ("*", "WINNER"),
                    CandidateStatus::Dominated => ("-", "DOMINATED"),
                    CandidateStatus::PrunedByBound { .. } => ("x", "PRUNED"),
                    CandidateStatus::Rejected { .. } => ("!", "REJECTED"),
                };
                let _ = write!(out, "{cont}  {marker} [{badge}] {}", cand.strategy);
                if let Some(del) = &cand.delivered {
                    let _ = write!(out, " | delivered: {del}");
                }
                if !cand.enforcer.is_none() || matches!(cand.status, CandidateStatus::Winner) {
                    let _ = write!(out, " | enforce: {}", cand.enforcer);
                }
                if options.include_costs
                    && let Some(cost) = cand.cost
                {
                    let _ = write!(out, " | {cost}");
                }
                match &cand.status {
                    CandidateStatus::PrunedByBound { bound } => {
                        let _ = write!(out, " (> {bound})");
                    }
                    CandidateStatus::Rejected { reason } => {
                        let _ = write!(out, " ({reason})");
                    }
                    CandidateStatus::Winner | CandidateStatus::Dominated => {}
                }
                if let Some(note) = &cand.note {
                    let _ = write!(out, " // {note}");
                }
                out.push('\n');
            }
        }
    }

    for (i, child) in node.children.iter().enumerate() {
        let is_last = i + 1 == node.children.len();
        render_node(child, &prefix.child(is_last), options, out);
    }
}
