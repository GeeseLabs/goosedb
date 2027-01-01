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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::Partitioning;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::recursion::RecursiveCte;
use goose_ir::recursion::working_table_id;

use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::error::ExecError;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlanner;

impl PhysicalPlanner<'_> {
    /// Defines `recursive` around `plan`, whose opaque scans become references to them.
    ///
    /// An iteration needs every row of the previous one, so a distributed query runs the whole
    /// fixpoint as one single-worker stage and exchanges only the finished relation.
    pub(crate) fn attach_recursive_unions(
        &self,
        mut plan: PhysicalPlan,
        recursive: Vec<RecursiveCte>,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let workers = self.config.planning_workers(target_workers);
        let distributed =
            workers > 1 || !matches!(self.config.execution_mode, ExecutionMode::Local);
        let config = ExecutionConfig {
            execution_mode: ExecutionMode::Local,
            ..self.config.clone()
        };
        let local = PhysicalPlanner::new_with_stats(&config, self.catalog, self.stats);
        // Keep raw (unwrapped) RecursiveUnion plans and their topological order so:
        // 1. Local queries inherit every preceding recursive CTE from the outer `WithCtes` without
        //    cloning or re-executing shared dependencies per branch.
        // 2. Distributed stages (`DistributedInProcess` / `DistributedTcp`, even at 1 worker, where
        //    `StageDag::bind` rebinds outer CTE IDs) wrap each recursive stage once in a
        //    self-contained `OrderedProducer(WithCtes { flat transitive deps, RecursiveUnion })`
        //    giving O(N) plan size and shared evaluation across `base` and `step`.
        let attached_ids: HashSet<u64> = recursive.iter().map(|cte| cte.id).collect();
        let mut raw_fixpoints: HashMap<u64, PhysicalPlan> = HashMap::new();
        let mut topo_order: Vec<u64> = Vec::with_capacity(recursive.len());
        let mut ctes = Vec::with_capacity(recursive.len());
        for cte in recursive {
            let branch = |logical| -> exn::Result<Box<PhysicalPlan>, ExecError> {
                let mut plan = local.plan(logical)?;
                resolve_working_tables(&mut plan, &attached_ids);
                Ok(Box::new(plan))
            };
            let raw_fixpoint = PhysicalPlan::RecursiveUnion {
                id: cte.id,
                base: branch(&cte.base)?,
                step: branch(&cte.step)?,
                distinct: cte.distinct,
                max_iterations: self.config.max_recursion_iterations,
                schema: cte.schema,
            };
            let cte_plan = if distributed {
                let stage_body = define_transitive_dependencies(
                    raw_fixpoint.clone(),
                    &raw_fixpoints,
                    &topo_order,
                );
                PhysicalPlan::OrderedProducer {
                    input: Box::new(stage_body),
                }
            } else {
                raw_fixpoint.clone()
            };
            raw_fixpoints.insert(cte.id, raw_fixpoint);
            topo_order.push(cte.id);
            ctes.push(PhysicalCteDef {
                id: cte.id,
                plan: cte_plan,
            });
        }
        resolve_working_tables(&mut plan, &attached_ids);
        // A sink stays at the root, where it owns the commit.
        let body = match &mut plan {
            PhysicalPlan::Sink { input, .. } => input.as_mut(),
            plan => plan,
        };
        *body = PhysicalPlan::WithCtes {
            ctes,
            body: Box::new(body.take()),
        };
        #[cfg(debug_assertions)]
        plan.verify_for_workers(workers).map_err(|err| {
            ExecError::internal(format!(
                "Physical plan verification failed: {err}\n{}",
                plan.display_tree()
            ))
        })?;
        Ok(plan)
    }
}

/// Wraps a distributed single-worker `RecursiveUnion` once with the deduplicated transitive
/// closure of preceding recursive CTEs it references, in topological order, so `base` and `step`
/// share each materialized dependency without exponential plan duplication.
fn define_transitive_dependencies(
    plan: PhysicalPlan,
    raw_fixpoints: &HashMap<u64, PhysicalPlan>,
    topo_order: &[u64],
) -> PhysicalPlan {
    let mut needed = HashSet::new();
    let mut queue = Vec::new();
    let collect_refs = |node: &PhysicalPlan, needed: &mut HashSet<u64>, queue: &mut Vec<u64>| {
        node.visit(&mut |n| {
            if let PhysicalPlan::CteRef { id, .. } = n
                && raw_fixpoints.contains_key(id)
                && needed.insert(*id)
            {
                queue.push(*id);
            }
        });
    };
    collect_refs(&plan, &mut needed, &mut queue);
    while let Some(dep_id) = queue.pop() {
        if let Some(dep_plan) = raw_fixpoints.get(&dep_id) {
            collect_refs(dep_plan, &mut needed, &mut queue);
        }
    }
    if needed.is_empty() {
        return plan;
    }
    let ctes: Vec<PhysicalCteDef> = topo_order
        .iter()
        .filter(|id| needed.contains(id))
        .map(|id| PhysicalCteDef {
            id: *id,
            plan: raw_fixpoints[id].clone(),
        })
        .collect();
    PhysicalPlan::WithCtes {
        ctes,
        body: Box::new(plan),
    }
}

#[stacksafe::stacksafe]
fn resolve_working_tables(plan: &mut PhysicalPlan, attached_ids: &HashSet<u64>) {
    if let PhysicalPlan::Scan { spec } = plan
        && let Some(id) = working_table_id(&spec.table_name)
        && attached_ids.contains(&id)
    {
        *plan = working_table_scan(id, spec);
        return;
    }
    plan.for_each_child_mut(|child| resolve_working_tables(child, attached_ids));
}

/// Replays what planning pushed into an opaque scan on top of the reference it stands for.
fn working_table_scan(id: u64, spec: &TableScanSpec) -> PhysicalPlan {
    let full = TableScanSpec::new(spec.table_name.as_str(), spec.schema.clone());
    let mut plan = PhysicalPlan::CteRef {
        id,
        schema: full.projected_schema(),
        partitioning: None::<Partitioning>,
    };
    if let Some(predicate) = combine_conjunction(spec.filters.clone()) {
        plan = PhysicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }
    if spec.projection.is_some() {
        let schema = spec.projected_schema();
        plan = PhysicalPlan::Project {
            input: Box::new(plan),
            exprs: schema.fields.iter().map(col_ref).collect(),
            schema,
        };
    }
    if spec.limit.is_some() {
        plan = PhysicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: spec.limit,
        };
    }
    plan
}
