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

//! Ordered limit alternatives.

use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::properties::column_slot;

use super::DeliveredDist;
use super::DistributionReq;
use super::PhysicalCost;
use super::PhysicalPlan;
use super::PhysicalPlanner;
use super::properties;
use super::size;
use crate::config::ExecutionConfig;

#[derive(Clone, Copy)]
pub(super) struct OrderedLimitSpec<'a> {
    pub(super) keys: &'a [SortExpr],
    pub(super) fetch: usize,
    pub(super) workers: usize,
}

impl PhysicalPlanner<'_> {
    pub(super) fn plan_ordered_limit(
        &self,
        child: PhysicalPlan,
        child_dist: &DeliveredDist,
        input: &LogicalPlan,
        spec: OrderedLimitSpec<'_>,
        sizes: &mut size::PlanSizer,
    ) -> PhysicalPlan {
        let OrderedLimitSpec {
            keys,
            fetch,
            workers,
        } = spec;
        let gather = workers > 1
            && !child_dist.satisfies(&DistributionReq::Single, workers, &child.schema_ref(), None);
        let partial = if gather {
            let estimate = sizes.size(input);
            // Local K bounds transmitted rows without assuming any particular key distribution.
            // Estimates rank implementations but cannot admit an unbounded in-memory sort.
            let partial_rows = (fetch.saturating_mul(workers) as f64).min(estimate.est_rows);
            let partial_bytes = (estimate.est_bytes as f64 * partial_rows
                / estimate.est_rows.max(1.0))
            .ceil() as u64;
            let gather_safe = self
                .config
                .memory_limit_bytes
                .is_none_or(|m| m == usize::MAX)
                || sizes
                    .row_bound(input)
                    .is_some_and(|rows| rows <= fetch as u64);
            sizes.choose_cost(
                "global ordered LIMIT",
                &[
                    (
                        size::Strategy::GatherThenLimit,
                        gather_safe.then_some(PhysicalCost::movement(
                            estimate.est_bytes,
                            estimate.est_bytes,
                        )),
                    ),
                    (
                        size::Strategy::PartialThenGather,
                        Some(PhysicalCost::movement(
                            partial_bytes,
                            estimate.est_bytes.saturating_add(partial_bytes),
                        )),
                    ),
                ],
            ) == Some(size::Strategy::PartialThenGather)
        } else {
            gather
        };
        let bounded = |child: PhysicalPlan, sizes: &mut size::PlanSizer| {
            let strategy = sizes.ordered_limit_strategy(
                input,
                &child.schema(),
                keys,
                fetch,
                self.config,
                child.ordered_on(keys),
            );
            match strategy {
                size::Strategy::OrderedLimit => PhysicalPlan::Limit {
                    input: Box::new(child),
                    skip: 0,
                    fetch: Some(fetch),
                },
                size::Strategy::ColumnarSort => PhysicalPlan::Limit {
                    input: Box::new(child.require_order(keys)),
                    skip: 0,
                    fetch: Some(fetch),
                },
                _ => PhysicalPlan::TopN {
                    input: Box::new(if workers == 1 {
                        trim_union(child, input, keys, fetch, self.config, sizes)
                    } else {
                        child
                    }),
                    exprs: keys.to_vec(),
                    fetch,
                },
            }
        };
        let input = if partial {
            bounded(child, sizes)
        } else {
            child
        };
        let gathered = if gather {
            properties::exchange(input, Partitioning::Single)
        } else {
            input
        };
        bounded(gathered, sizes)
    }
}

/// A row outside a branch's first K already has K peers ahead of it or
/// tied with it. Keep the final heap to order candidates across branches.
fn trim_union(
    mut child: PhysicalPlan,
    mut logical: &LogicalPlan,
    keys: &[SortExpr],
    fetch: usize,
    config: &ExecutionConfig,
    sizes: &mut size::PlanSizer,
) -> PhysicalPlan {
    // This local fallback budgets concurrent heaps against a finite pool.
    // Logical branch bounds already participate in distributed planning,
    // including the worker-local heap and gather required by each branch.
    let Some(limit) = config.memory_limit_bytes.filter(|&b| b != usize::MAX) else {
        return child;
    };
    if fetch == 0 || fetch > config.batch_size || keys.is_empty() {
        return child;
    }
    let mut node = &mut child;
    let mut slots = Vec::new();
    loop {
        // Only cross projections made entirely of references so no fallible expression can be
        // skipped.
        if !matches!(
            node,
            PhysicalPlan::Project { .. } | PhysicalPlan::Union { .. }
        ) {
            return child;
        }
        if slots.is_empty() {
            let schema = node.schema();
            for key in keys {
                let Some(slot) = column_slot(&key.expr, &schema) else {
                    return child;
                };
                slots.push(slot);
            }
        }
        if matches!(node, PhysicalPlan::Union { .. }) {
            break;
        }
        let (
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            },
            LogicalPlan::Project { input: inner, .. },
        ) = (node, logical)
        else {
            return child;
        };
        let source = input.schema();
        let Some(mapping) = exprs
            .iter()
            .map(|e| column_slot(e, &source))
            .collect::<Option<Vec<_>>>()
        else {
            return child;
        };
        if mapping.len() != schema.len()
            || mapping
                .iter()
                .zip(&schema.fields)
                .any(|(&i, f)| source.field(i).data_type != f.data_type)
        {
            return child;
        }
        for slot in &mut slots {
            *slot = mapping[*slot];
        }
        node = input;
        logical = inner;
    }
    let (PhysicalPlan::Union { inputs, schema }, LogicalPlan::Union { inputs: plans, .. }) =
        (node, logical)
    else {
        return child;
    };
    let heap = crate::operators::sort::heap_candidate_bytes(schema.len(), keys.len())
        .saturating_mul(fetch)
        .saturating_mul(config.num_drivers.max(1));
    if inputs.len() != plans.len() || heap.saturating_mul(inputs.len()) > limit / 4 {
        return child;
    }
    'branches: for (branch, plan) in inputs.iter_mut().zip(plans) {
        if sizes.row_bound(plan).is_some_and(|n| n <= fetch as u64) {
            continue;
        }
        let estimate = sizes.size(plan);
        if estimate.est_rows <= fetch as f64 || estimate.est_bytes <= heap as u64 {
            continue;
        }
        let local = branch.schema();
        if local.len() != schema.len()
            || local
                .fields
                .iter()
                .zip(&schema.fields)
                .any(|(l, r)| l.data_type != r.data_type)
        {
            continue;
        }
        let mut exprs = Vec::with_capacity(keys.len());
        for (key, &slot) in keys.iter().zip(&slots) {
            let expr = col_ref(local.field(slot));
            if column_slot(&expr, &local) != Some(slot) {
                continue 'branches;
            }
            exprs.push(SortExpr::new(expr, key.asc, key.nulls_first));
        }
        *branch = PhysicalPlan::TopN {
            input: Box::new(branch.take()),
            exprs,
            fetch,
        };
    }
    child
}
