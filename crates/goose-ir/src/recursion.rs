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

//! Recursive CTE definitions as closed fixpoint branches.
//!
//! A recursive definition is stored as `base UNION [ALL] step`, where `step` reads the
//! definition's own [`LogicalPlan::CteRef`]. That reference denotes the rows added by the previous
//! iteration, so a rewrite that treats it as the finished relation is unsound. [`detach`] swaps
//! every reference for an opaque scan and hands out both branches as independent plans, and
//! [`attach`] puts them back.

use std::collections::HashMap;
use std::collections::HashSet;

use crate::plan::CteDef;
use crate::plan::LogicalPlan;
use crate::plan::TableScanSpec;
use crate::tree::Transformed;
use crate::tree::transform_expr_up_infallible;
use crate::tree::transform_plan_exprs_infallible;
use crate::tree::transform_plan_up_infallible;
use crate::types::Schema;

/// Lower bound of the recursive CTE identifier namespace. Ordinary CTE identifiers
/// allocated via [`crate::next_cte_id`] stay strictly below this threshold.
pub(crate) const RECURSIVE_CTE_ID_BASE: u64 = 1 << 61;

/// Identifier for the recursive definition numbered `sequence`.
///
/// Rules number the CTEs they create upward from the largest identifier they see, and a detached
/// plan hides the recursive ones. The spacing leaves room so the two never meet.
pub fn recursive_cte_id(sequence: u64) -> u64 {
    RECURSIVE_CTE_ID_BASE + (sequence << 20)
}

/// Control characters keep the opaque scan apart from any catalog relation.
const WORKING_TABLE_PREFIX: &str = "\u{1}recursive:";

/// One detached recursive definition. References to any recursive CTE, including its own, are
/// opaque scans, and each branch carries the ordinary CTEs it reads.
#[derive(Debug, Clone)]
pub struct RecursiveCte {
    pub id: u64,
    pub distinct: bool,
    pub schema: Schema,
    pub base: LogicalPlan,
    pub step: LogicalPlan,
}

impl CteDef {
    /// Whether this is a `base UNION [ALL] step` definition whose step reads its own output.
    pub fn is_recursive(&self) -> bool {
        let union = self.plan.as_distinct_input().unwrap_or(&self.plan);
        let LogicalPlan::Union { inputs, .. } = union else {
            return false;
        };
        matches!(inputs.as_slice(), [base, step]
            if !reads_relationally(base, self.id) && reads_relationally(step, self.id))
    }
}

impl RecursiveCte {
    /// Builds the definition stored in [`LogicalPlan::WithCtes`].
    pub fn into_definition(self) -> CteDef {
        let union = LogicalPlan::Union {
            inputs: vec![self.base, self.step],
            schema: self.schema,
        };
        CteDef {
            materialized: true,
            id: self.id,
            plan: if self.distinct {
                LogicalPlan::distinct(union)
            } else {
                union
            },
        }
    }

    fn from_definition(mut def: CteDef) -> Self {
        let distinct = def.plan.is_distinct_aggregate();
        if distinct && let LogicalPlan::Aggregate { input, .. } = &mut def.plan {
            let union = input.take();
            def.plan = union;
        }
        let LogicalPlan::Union { inputs, schema } = &mut def.plan else {
            unreachable!("a recursive definition is a union")
        };
        let step = inputs.pop().expect("recursive branch");
        let base = inputs.pop().expect("base branch");
        Self {
            id: def.id,
            distinct,
            schema: std::mem::take(schema),
            base,
            step,
        }
    }
}

/// Whether `plan` reads CTE `id` as a relational input, outside expression subqueries.
pub fn reads_relationally(plan: &LogicalPlan, id: u64) -> bool {
    plan.try_visit(&mut |node| match node {
        LogicalPlan::CteRef { id: other, .. } if *other == id => Err(()),
        _ => Ok(()),
    })
    .is_err()
}

/// Counts references to CTE `id`, including those in expression subqueries.
pub fn count_references(plan: &LogicalPlan, id: u64) -> usize {
    let mut count = 0;
    visit_all(plan, &mut |node| {
        count += usize::from(matches!(node, LogicalPlan::CteRef { id: other, .. } if *other == id));
    });
    count
}

/// Whether the plan defines a recursive CTE anywhere, including in expression subqueries.
pub fn has_recursive_cte(plan: &LogicalPlan) -> bool {
    !outermost_recursive_ids(plan).is_empty()
}

/// Identifies the detached recursive definition an opaque scan stands for.
pub fn working_table_id(table_name: &str) -> Option<u64> {
    table_name.strip_prefix(WORKING_TABLE_PREFIX)?.parse().ok()
}

/// Removes the outermost recursive definitions from `plan`, dependencies first.
///
/// Any recursive CTE nested inside another recursive CTE's `base` or `step` stays lexically
/// scoped inside that branch so each iteration of the outer fixpoint evaluates it against the
/// outer working table snapshot.
pub fn detach(plan: LogicalPlan) -> (LogicalPlan, Vec<RecursiveCte>) {
    let ids = outermost_recursive_ids(&plan);
    if ids.is_empty() {
        return (plan, Vec::new());
    }
    let mut ordinary = HashMap::new();
    let mut recursive = Vec::new();
    let body = detach_node(plan, &ids, &mut ordinary, &mut recursive);
    for cte in &mut recursive {
        cte.base = close(cte.base.take(), &ordinary, false);
        // The step runs once per iteration. Evaluate the CTEs it shares only once.
        cte.step = close(cte.step.take(), &ordinary, true);
    }
    (body, dependencies_first(recursive))
}

/// Defines `recursive` around `body` again, resolving every opaque scan belonging to `recursive`
/// back to its CTE reference while leaving enclosing outer working-table scans intact.
pub fn attach(body: LogicalPlan, recursive: Vec<RecursiveCte>) -> LogicalPlan {
    if recursive.is_empty() {
        return body;
    }
    let attached_ids: HashSet<u64> = recursive.iter().map(|cte| cte.id).collect();
    let resolve = |plan| {
        map_plans(plan, &mut |node| match node {
            LogicalPlan::TableScan(ref scan) => match working_table_id(&scan.table_name) {
                Some(id) if attached_ids.contains(&id) => resolve_scan(id, scan),
                _ => node,
            },
            node => node,
        })
    };
    let ctes = recursive
        .into_iter()
        .map(|mut cte| {
            cte.base = resolve(cte.base);
            cte.step = resolve(cte.step);
            cte.into_definition()
        })
        .collect();
    LogicalPlan::WithCtes {
        ctes,
        body: Box::new(resolve(body)),
    }
}

/// Replays what rules pushed into an opaque scan on top of the reference it stands for.
fn resolve_scan(id: u64, scan: &TableScanSpec) -> LogicalPlan {
    let mut plan = LogicalPlan::CteRef {
        id,
        schema: TableScanSpec::new(scan.table_name.as_str(), scan.schema.clone())
            .projected_schema(),
    };
    if let Some(predicate) = crate::combine_conjunction(scan.filters.clone()) {
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }
    if scan.projection.is_some() {
        let schema = scan.projected_schema();
        plan = LogicalPlan::Project {
            input: Box::new(plan),
            exprs: schema.fields.iter().map(crate::col_ref).collect(),
            schema,
        };
    }
    if scan.limit.is_some() {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: scan.limit,
        };
    }
    plan
}

/// Collects only the outermost recursive CTE IDs (not lexically nested inside another
/// recursive CTE's definition).
fn outermost_recursive_ids(plan: &LogicalPlan) -> HashSet<u64> {
    #[stacksafe::stacksafe]
    fn walk(plan: &LogicalPlan, out: &mut HashSet<u64>) {
        if let LogicalPlan::WithCtes { ctes, body } = plan {
            for def in ctes {
                if def.is_recursive() {
                    out.insert(def.id);
                } else {
                    walk(&def.plan, out);
                }
            }
            walk(body, out);
            return;
        }
        plan.visit_direct_subqueries(&mut |subquery| walk(subquery, out));
        for child in plan.children() {
            walk(child, out);
        }
    }
    let mut ids = HashSet::new();
    walk(plan, &mut ids);
    ids
}

fn replace_working_refs(plan: LogicalPlan, ids: &HashSet<u64>) -> LogicalPlan {
    map_plans(plan, &mut |mut node| {
        if let LogicalPlan::CteRef { id, schema } = &mut node
            && ids.contains(id)
        {
            return LogicalPlan::TableScan(TableScanSpec::new(
                format!("{WORKING_TABLE_PREFIX}{id}"),
                std::mem::take(schema),
            ));
        }
        node
    })
}

#[stacksafe::stacksafe]
fn detach_node(
    mut node: LogicalPlan,
    ids: &HashSet<u64>,
    ordinary: &mut HashMap<u64, CteDef>,
    recursive: &mut Vec<RecursiveCte>,
) -> LogicalPlan {
    match &mut node {
        LogicalPlan::CteRef { id, schema } if ids.contains(id) => {
            return LogicalPlan::TableScan(TableScanSpec::new(
                format!("{WORKING_TABLE_PREFIX}{id}"),
                std::mem::take(schema),
            ));
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut kept = Vec::with_capacity(ctes.len());
            for mut def in std::mem::take(ctes) {
                if ids.contains(&def.id) {
                    def.plan = replace_working_refs(def.plan, ids);
                    recursive.push(RecursiveCte::from_definition(def));
                } else {
                    def.plan = detach_node(def.plan, ids, ordinary, recursive);
                    ordinary.insert(def.id, def.clone());
                    kept.push(def);
                }
            }
            let body = detach_node(body.take(), ids, ordinary, recursive);
            if kept.is_empty() {
                return body;
            }
            return LogicalPlan::WithCtes {
                ctes: kept,
                body: Box::new(body),
            };
        }
        _ => {}
    }
    let mut node = transform_plan_exprs_infallible(node, &mut |expr| {
        transform_expr_up_infallible(expr, &mut |mut expr| {
            if let Some(subquery) = expr.subquery_plan_mut() {
                *subquery = detach_node(subquery.take(), ids, ordinary, recursive);
            }
            Transformed::yes(expr)
        })
    })
    .data;
    let Ok(()) = node.try_for_each_child_mut(|child| {
        *child = detach_node(child.take(), ids, ordinary, recursive);
        Ok::<_, std::convert::Infallible>(())
    });
    node
}

/// Copies the ordinary definitions `plan` reads from enclosing scopes next to it.
fn close(plan: LogicalPlan, ordinary: &HashMap<u64, CteDef>, materialize: bool) -> LogicalPlan {
    fn collect(
        plan: &LogicalPlan,
        ordinary: &HashMap<u64, CteDef>,
        bound: &mut HashSet<u64>,
        needed: &mut Vec<CteDef>,
    ) {
        let mut references = Vec::new();
        visit_all(plan, &mut |node| match node {
            LogicalPlan::WithCtes { ctes, .. } => bound.extend(ctes.iter().map(|def| def.id)),
            LogicalPlan::CteRef { id, .. } => references.push(*id),
            _ => {}
        });
        for id in references {
            if let Some(definition) = ordinary.get(&id)
                && bound.insert(id)
            {
                collect(&definition.plan, ordinary, bound, needed);
                needed.push(definition.clone());
            }
        }
    }
    let mut needed = Vec::new();
    collect(&plan, ordinary, &mut HashSet::new(), &mut needed);
    if needed.is_empty() {
        return plan;
    }
    for definition in &mut needed {
        definition.materialized |= materialize;
    }
    LogicalPlan::WithCtes {
        ctes: needed,
        body: Box::new(plan),
    }
}

fn dependencies_first(recursive: Vec<RecursiveCte>) -> Vec<RecursiveCte> {
    let mut pending = recursive;
    let mut ordered: Vec<RecursiveCte> = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let blocked = |cte: &RecursiveCte| {
            let mut blocked = false;
            for branch in [&cte.base, &cte.step] {
                visit_all(branch, &mut |node| {
                    if let LogicalPlan::TableScan(scan) = node
                        && let Some(id) = working_table_id(&scan.table_name)
                    {
                        blocked |= id != cte.id && pending.iter().any(|other| other.id == id);
                    }
                });
            }
            blocked
        };
        // The binder rejects mutual recursion, so some definition is always ready.
        let next = pending.iter().position(|cte| !blocked(cte)).unwrap_or(0);
        ordered.push(pending.remove(next));
    }
    ordered
}

#[stacksafe::stacksafe]
fn visit_all(plan: &LogicalPlan, visit: &mut dyn FnMut(&LogicalPlan)) {
    visit(plan);
    plan.visit_direct_subqueries(&mut |subquery| visit_all(subquery, visit));
    for child in plan.children() {
        visit_all(child, visit);
    }
}

/// Rewrites every node bottom-up, including the plans of expression subqueries.
fn map_plans(
    plan: LogicalPlan,
    rewrite: &mut dyn FnMut(LogicalPlan) -> LogicalPlan,
) -> LogicalPlan {
    transform_plan_up_infallible(plan, &mut |node| {
        let node = transform_plan_exprs_infallible(node, &mut |expr| {
            transform_expr_up_infallible(expr, &mut |mut expr| {
                if let Some(subquery) = expr.subquery_plan_mut() {
                    *subquery = map_plans(subquery.take(), rewrite);
                }
                Transformed::yes(expr)
            })
        });
        Transformed::yes(rewrite(node.data))
    })
    .data
}
