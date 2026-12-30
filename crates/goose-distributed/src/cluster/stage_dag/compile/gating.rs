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

//! Empty-side gating, error-guard analysis, and disjunctive gate construction.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::Ordering;

use goose_exec::planner::PhysicalPlan;
use goose_ir::Partitioning;

use crate::cluster::stage_dag::Build;
use crate::cluster::stage_dag::Definition;
use crate::cluster::stage_dag::Inputs;
use crate::cluster::stage_dag::StageDag;
use crate::cluster::stage_dag::StageSpec;

impl StageDag {
    pub(crate) fn plan_emits_stages(&self, plan: &PhysicalPlan) -> bool {
        let mut emits = false;
        plan.visit(&mut |node| {
            if matches!(
                node,
                PhysicalPlan::Exchange { .. } | PhysicalPlan::CteRef { .. }
            ) {
                emits = true;
            }
        });
        emits
    }

    pub(crate) fn plan_is_statically_non_empty(
        &self,
        mut plan: &PhysicalPlan,
        catalog: &goose_exec::planner::cardinality::Catalog,
    ) -> bool {
        loop {
            match plan {
                PhysicalPlan::Exchange { input, .. }
                | PhysicalPlan::Project { input, .. }
                | PhysicalPlan::Sort { input, .. } => plan = input,
                PhysicalPlan::HashJoin {
                    left,
                    join_type:
                        goose_ir::JoinType::Left
                        | goose_ir::JoinType::LeftMark
                        | goose_ir::JoinType::LeftMarkIn
                        | goose_ir::JoinType::Single,
                    ..
                } => plan = left,
                PhysicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch,
                } if fetch.is_none_or(|n| n > 0) => plan = input,
                PhysicalPlan::Values { rows, .. } => return !rows.is_empty(),
                PhysicalPlan::EmptyRelation {
                    produce_one_row: true,
                    ..
                } => return true,
                PhysicalPlan::Scan { spec } => {
                    let sid = crate::cluster::stage_join::scan_id(spec);
                    return !self.scan_edges.contains_key(&sid)
                        && !self.composite_scan_edges.contains_key(&sid)
                        && spec.filters.is_empty()
                        && spec.key_sets.is_empty()
                        && spec.limit != Some(0)
                        && catalog.get(&spec.table_name).is_some_and(|src| {
                            matches!(
                                src.estimated_row_count(),
                                Some(goose_ir::stats::Estimate::Exact { value, .. }) if value > 0
                            )
                        });
                }
                _ => return false,
            }
        }
    }

    pub(crate) fn plan_is_broadcast_input(&self, plan: &PhysicalPlan) -> bool {
        fn check(
            mut node: &PhysicalPlan,
            defs: &[Definition],
            visited: &mut HashSet<usize>,
        ) -> bool {
            loop {
                match node {
                    PhysicalPlan::Exchange {
                        partitioning: Partitioning::Broadcast,
                        ..
                    } => return true,
                    PhysicalPlan::Project { input, .. }
                    | PhysicalPlan::Filter { input, .. }
                    | PhysicalPlan::Limit { input, .. }
                    | PhysicalPlan::OrderedProducer { input } => node = input,
                    PhysicalPlan::CteRef { id, .. } => {
                        let idx = goose_ir::strip_permission_cte_bit(*id) as usize;
                        if !visited.insert(idx) {
                            return false;
                        }
                        return match defs.get(idx) {
                            Some(Definition::Pending(def_plan)) => check(def_plan, defs, visited),
                            Some(Definition::Shared { is_broadcast, .. }) => *is_broadcast,
                            _ => false,
                        };
                    }
                    _ => return false,
                }
            }
        }
        check(plan, &self.definitions, &mut HashSet::new())
    }

    pub(crate) fn plan_has_permission_guard_resolved(
        &self,
        plan: &PhysicalPlan,
        allow_infallible_sibling: bool,
    ) -> bool {
        let resolve_cte = |id: u64| match self
            .definitions
            .get(goose_ir::strip_permission_cte_bit(id) as usize)
        {
            Some(Definition::Pending(def_plan)) => Some(
                goose_exec::engine::pipeline::decompose::ResolvedCteGuard::Plan(
                    std::sync::Arc::new(def_plan.clone()),
                ),
            ),
            Some(Definition::Shared {
                has_permission_guard,
                ..
            }) => Some(
                goose_exec::engine::pipeline::decompose::ResolvedCteGuard::Known(
                    *has_permission_guard,
                ),
            ),
            _ => None,
        };
        let may_error_fn = |p: &PhysicalPlan| self.plan_may_error_resolved(p);
        goose_exec::engine::pipeline::decompose::plan_has_external_permission_cte_guard_with(
            plan,
            allow_infallible_sibling,
            &resolve_cte,
            &may_error_fn,
        )
    }

    pub(crate) fn join_empty_side_needs_error_guard(
        &self,
        join_type: goose_ir::JoinType,
        empty_side: goose_exec::engine::pipeline::decompose::JoinEmptySide,
        skipped_plan: &PhysicalPlan,
    ) -> bool {
        let resolve_cte = |id: u64| match self
            .definitions
            .get(goose_ir::strip_permission_cte_bit(id) as usize)
        {
            Some(Definition::Pending(def_plan)) => Some(
                goose_exec::engine::pipeline::decompose::ResolvedCteGuard::Plan(
                    std::sync::Arc::new(def_plan.clone()),
                ),
            ),
            Some(Definition::Shared {
                has_permission_guard,
                ..
            }) => Some(
                goose_exec::engine::pipeline::decompose::ResolvedCteGuard::Known(
                    *has_permission_guard,
                ),
            ),
            _ => None,
        };
        let may_error_fn = |p: &PhysicalPlan| self.plan_may_error_resolved(p);
        goose_exec::engine::pipeline::decompose::join_empty_side_needs_error_guard_for_fallible_with(
            join_type,
            empty_side,
            skipped_plan,
            may_error_fn(skipped_plan),
            &resolve_cte,
            &may_error_fn,
        )
    }

    pub(crate) fn plan_may_error_resolved(&self, plan: &PhysicalPlan) -> bool {
        fn check(
            plan: &PhysicalPlan,
            defs: &[Definition],
            stages: &[StageSpec],
            visited: &mut HashSet<usize>,
        ) -> bool {
            if goose_exec::engine::pipeline::decompose::plan_may_error(plan) {
                return true;
            }
            let mut found = false;
            plan.visit(&mut |node| {
                if found {
                    return;
                }
                if let PhysicalPlan::CteRef { id, .. } = node {
                    let idx = goose_ir::strip_permission_cte_bit(*id) as usize;
                    if !visited.insert(idx) {
                        return;
                    }
                    match defs.get(idx) {
                        Some(Definition::Pending(def_plan)) => {
                            if check(def_plan, defs, stages, visited) {
                                found = true;
                            }
                        }
                        Some(Definition::Shared {
                            stage,
                            fallible_plan,
                            may_error,
                            ..
                        }) if *may_error
                            || fallible_plan.is_some()
                            || goose_exec::engine::pipeline::decompose::plan_may_error(
                                &stages[*stage].plan,
                            ) =>
                        {
                            found = true;
                        }
                        _ => {}
                    }
                }
            });
            found
        }
        check(plan, &self.definitions, &self.stages, &mut HashSet::new())
    }

    pub(crate) fn plan_is_gateable_left(&self, plan: &PhysicalPlan) -> bool {
        fn check(
            plan: &PhysicalPlan,
            defs: &[Definition],
            stages: &[StageSpec],
            visited: &mut HashSet<usize>,
        ) -> bool {
            if goose_exec::engine::pipeline::decompose::plan_may_error(plan)
                || goose_exec::engine::pipeline::decompose::plan_is_volatile_or_oneshot(plan)
            {
                return false;
            }
            let mut ok = true;
            plan.visit(&mut |node| {
                if !ok {
                    return;
                }
                if let PhysicalPlan::CteRef { id, .. } = node {
                    let idx = goose_ir::strip_permission_cte_bit(*id) as usize;
                    if !visited.insert(idx) {
                        return;
                    }
                    match defs.get(idx) {
                        Some(Definition::Pending(def_plan)) => {
                            if !check(def_plan, defs, stages, visited) {
                                ok = false;
                            }
                        }
                        Some(Definition::Shared {
                            stage, may_error, ..
                        }) if *may_error
                            || goose_exec::engine::pipeline::decompose::plan_may_error(
                                &stages[*stage].plan,
                            ) =>
                        {
                            ok = false;
                        }
                        _ => {}
                    }
                }
            });
            ok
        }
        check(plan, &self.definitions, &self.stages, &mut HashSet::new())
    }

    pub(crate) fn clear_incompatible_gates(&mut self, stage_idx: usize) {
        if !self.stages.iter().any(|s| s.gate_by.is_some()) {
            return;
        }
        let root_gate = self.stages[stage_idx].gate_by;
        let mut reachable = HashSet::new();
        let mut stack = vec![stage_idx];
        while let Some(idx) = stack.pop() {
            if !reachable.insert(idx) {
                continue;
            }
            let stage = &self.stages[idx];
            stack.extend(stage.inputs.data.iter().copied());
            stack.extend(stage.inputs.filter_edges.iter().map(|e| e.producer));
            stack.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|e| e.producer),
            );
            stack.extend(stage.promote_from);
            stack.extend(stage.on_decline.as_ref().map(|a| a.build));
            if let Some(gate) = stage.gate_by
                && root_gate.is_some_and(|rg| gate != rg && self.is_gate_ancestor(rg, Some(gate)))
            {
                stack.push(gate);
            }
        }
        // Preserve synthetic disjunctive gates (including nested `OR(OR(A, B), C)` trees)
        // constructed strictly from stages already inside `stage_idx` (e.g. an ungated shared CTE
        // containing multiple empty sibling branches over a volatile fallible shared producer).
        fn collect_internal_gate_tree(
            stages: &[StageSpec],
            stage_id: usize,
            root_gate: Option<usize>,
            reachable: &HashSet<usize>,
            visiting: &mut HashSet<usize>,
            members: &mut Vec<usize>,
        ) -> bool {
            if reachable.contains(&stage_id) {
                return true;
            }
            if Some(stage_id) == root_gate || !visiting.insert(stage_id) {
                return false;
            }
            let st = &stages[stage_id];
            let ok = if st.is_gate {
                !st.inputs.data.is_empty()
                    && st.inputs.data.iter().all(|&inp| {
                        collect_internal_gate_tree(
                            stages, inp, root_gate, reachable, visiting, members,
                        )
                    })
            } else {
                st.inputs.data.len() == 1
                    && collect_internal_gate_tree(
                        stages,
                        st.inputs.data[0],
                        root_gate,
                        reachable,
                        visiting,
                        members,
                    )
            };
            visiting.remove(&stage_id);
            if ok {
                members.push(stage_id);
            }
            ok
        }
        loop {
            let mut added = false;
            let candidate_gates: Vec<usize> = reachable
                .iter()
                .filter_map(|&idx| self.stages[idx].gate_by)
                .filter(|&gate| {
                    !reachable.contains(&gate)
                        && Some(gate) != root_gate
                        && self.stages[gate].is_gate
                })
                .collect();
            for gate in candidate_gates {
                let mut visiting = HashSet::new();
                let mut members = Vec::new();
                if collect_internal_gate_tree(
                    &self.stages,
                    gate,
                    root_gate,
                    &reachable,
                    &mut visiting,
                    &mut members,
                ) {
                    for member in members {
                        if reachable.insert(member) {
                            added = true;
                        }
                    }
                }
            }
            if !added {
                break;
            }
        }
        for idx in reachable.iter().copied() {
            if let Some(gate) = self.stages[idx].gate_by
                && !reachable.contains(&gate)
                && !self.is_gate_ancestor(gate, self.active_gate)
            {
                self.stages[idx].gate_by = self.common_gate_ancestor(Some(gate), self.active_gate);
            }
        }
    }

    pub(crate) fn stage_depends_on(&self, start: usize, target: usize) -> bool {
        let mut visited = HashSet::new();
        let mut stack = vec![start];
        while let Some(idx) = stack.pop() {
            if idx == target {
                return true;
            }
            if !visited.insert(idx) {
                continue;
            }
            let stage = &self.stages[idx];
            stack.extend(stage.inputs.data.iter().copied());
            stack.extend(stage.inputs.filter_edges.iter().map(|e| e.producer));
            stack.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|e| e.producer),
            );
            stack.extend(stage.promote_from);
            stack.extend(stage.on_decline.as_ref().map(|a| a.build));
            stack.extend(stage.gate_by);
        }
        false
    }

    pub(crate) fn ensure_single_gate_signal(&mut self, gate: usize, build: &Build<'_>) -> usize {
        if matches!(self.stages[gate].partitioning, Partitioning::Single) {
            return gate;
        }
        let gate_exchange = self.stages[gate].exchange;
        let gate_schema = self.stages[gate].plan.schema();
        let is_replicated = matches!(self.stages[gate].partitioning, Partitioning::Broadcast);
        let exchange = build.state.next_exchange.fetch_add(1, Ordering::Relaxed);
        build.state.single.lock().insert(exchange);
        if is_replicated {
            build.state.single_reader_outputs.lock().insert(exchange);
        }
        let plan = PhysicalPlan::Limit {
            input: Box::new(PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::ExchangeSource {
                    exchange_id: gate_exchange,
                    schema: gate_schema,
                    has_filter_or_reduction: false,
                    estimated_base_rows: None,
                }),
                exprs: Vec::new(),
                schema: goose_ir::Schema::empty(),
            }),
            skip: 0,
            fetch: Some(1),
        };
        let stage_idx = self.stages.len();
        self.stages.push(StageSpec {
            witness: None,
            pipeline_source: None,
            pipeline: None,
            plan,
            partitioning: Partitioning::Single,
            exchange,
            inputs: Inputs {
                data: vec![gate],
                ..Default::default()
            },
            key_slots: Vec::new(),
            composite_key_slots: Vec::new(),
            sort_sample_exprs: Vec::new(),
            track_null_key: false,
            observed_limit: None,
            promote_from: None,
            on_decline: None,
            gate_by: self.stages[gate].gate_by,
            is_gate: false,
        });
        stage_idx
    }

    pub(crate) fn make_disjunctive_gate(
        &mut self,
        gate_left: usize,
        gate_right: usize,
        build: &Build<'_>,
    ) -> usize {
        self.pending_shared_exchanges
            .push(self.stages[gate_left].exchange);
        self.pending_shared_exchanges
            .push(self.stages[gate_right].exchange);
        let sig_a = self.ensure_single_gate_signal(gate_left, build);
        let sig_b = self.ensure_single_gate_signal(gate_right, build);
        let ex_a = self.stages[sig_a].exchange;
        let schema_a = self.stages[sig_a].plan.schema();
        let ex_b = self.stages[sig_b].exchange;
        let schema_b = self.stages[sig_b].plan.schema();
        let exchange = build.state.next_exchange.fetch_add(1, Ordering::Relaxed);
        build.state.single.lock().insert(exchange);
        let plan = PhysicalPlan::Limit {
            input: Box::new(PhysicalPlan::Union {
                inputs: vec![
                    PhysicalPlan::Project {
                        input: Box::new(PhysicalPlan::ExchangeSource {
                            exchange_id: ex_a,
                            schema: schema_a,
                            has_filter_or_reduction: false,
                            estimated_base_rows: None,
                        }),
                        exprs: Vec::new(),
                        schema: goose_ir::Schema::empty(),
                    },
                    PhysicalPlan::Project {
                        input: Box::new(PhysicalPlan::ExchangeSource {
                            exchange_id: ex_b,
                            schema: schema_b,
                            has_filter_or_reduction: false,
                            estimated_base_rows: None,
                        }),
                        exprs: Vec::new(),
                        schema: goose_ir::Schema::empty(),
                    },
                ],
                schema: goose_ir::Schema::empty(),
            }),
            skip: 0,
            fetch: Some(1),
        };
        let parent_gate = self.common_gate_ancestor(Some(gate_left), Some(gate_right));
        let g_or = self.stages.len();
        self.stages.push(StageSpec {
            witness: None,
            pipeline_source: None,
            pipeline: None,
            plan,
            partitioning: Partitioning::Single,
            exchange,
            inputs: Inputs {
                data: vec![sig_a, sig_b],
                ..Default::default()
            },
            key_slots: Vec::new(),
            composite_key_slots: Vec::new(),
            sort_sample_exprs: Vec::new(),
            track_null_key: false,
            observed_limit: None,
            promote_from: None,
            on_decline: None,
            gate_by: parent_gate,
            is_gate: true,
        });
        g_or
    }

    /// Replaces every external gate governing a volatile fallible shared CTE (including any
    /// upstream shared CTE already widened by an earlier sibling) with a single-instance
    /// disjunctive gate (`gate OR active`) so each volatile producer executes at most once and
    /// whenever at least one sibling consumer gate emits rows.
    pub(crate) fn apply_disjunctive_gate(
        &mut self,
        stage_idx: usize,
        gate_a: usize,
        active: usize,
        build: &Build<'_>,
    ) {
        let mut reachable = HashSet::new();
        let mut stack = vec![stage_idx];
        while let Some(idx) = stack.pop() {
            if !reachable.insert(idx) {
                continue;
            }
            let stage = &self.stages[idx];
            stack.extend(stage.inputs.data.iter().copied());
            stack.extend(stage.inputs.filter_edges.iter().map(|e| e.producer));
            stack.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|e| e.producer),
            );
            stack.extend(stage.promote_from);
            stack.extend(stage.on_decline.as_ref().map(|a| a.build));
            if let Some(gate) = stage.gate_by
                && gate != gate_a
                && self.is_gate_ancestor(gate_a, Some(gate))
            {
                stack.push(gate);
            }
        }
        let mut reachable_sorted: Vec<usize> = reachable.iter().copied().collect();
        reachable_sorted.sort_unstable();
        let targets: Vec<(usize, usize)> = reachable_sorted
            .into_iter()
            .filter_map(|idx| {
                let gate = self.stages[idx].gate_by?;
                (!reachable.contains(&gate) && !self.is_gate_ancestor(gate, Some(active)))
                    .then_some((idx, gate))
            })
            .collect();
        // If `active` already depends on any upstream stage we would widen, wiring `G_or(...,
        // active)` as that stage's gate would introduce a cycle; fall back to clearing
        // incompatible gates instead.
        if targets
            .iter()
            .any(|&(idx, _)| self.stage_depends_on(active, idx))
        {
            self.clear_incompatible_gates(stage_idx);
            return;
        }
        let mut widened: HashMap<usize, usize> = HashMap::new();
        for (idx, gate) in targets {
            let g_or = *widened
                .entry(gate)
                .or_insert_with(|| self.make_disjunctive_gate(gate, active, build));
            self.stages[idx].gate_by = Some(g_or);
        }
        if !widened.is_empty() {
            self.needs_topo_sort = true;
        }
    }

    /// Returns `true` when `ancestor` lies on `node`'s `gate_by` ancestor chain (including `node`).
    pub(crate) fn is_gate_ancestor(&self, ancestor: usize, mut node: Option<usize>) -> bool {
        while let Some(g) = node {
            if g == ancestor {
                return true;
            }
            node = self.stages[g].gate_by;
        }
        false
    }

    /// Returns the nearest enclosing gate shared by `a` and `b` along the `gate_by` ancestor chain
    /// so reusing a gated CTE inside a nested inner gate preserves its outer gate.
    pub(crate) fn common_gate_ancestor(&self, a: Option<usize>, b: Option<usize>) -> Option<usize> {
        let mut ancestors = Vec::new();
        let mut cur = a;
        while let Some(g) = cur {
            ancestors.push(g);
            cur = self.stages[g].gate_by;
        }
        let mut cur = b;
        while let Some(g) = cur {
            if ancestors.contains(&g) {
                return Some(g);
            }
            cur = self.stages[g].gate_by;
        }
        None
    }

    /// Returns `true` when `plan` contains a `JoinType::Single` scalar-subquery cardinality check
    /// that must be skipped before execution whenever an enclosing join's opposite side is empty.
    pub(crate) fn plan_contains_single_join(plan: &PhysicalPlan) -> bool {
        let mut found = false;
        plan.visit(&mut |node| {
            if matches!(
                node,
                PhysicalPlan::HashJoin {
                    join_type: goose_ir::JoinType::Single,
                    ..
                }
            ) {
                found = true;
            }
        });
        found
    }
}
