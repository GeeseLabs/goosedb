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

//! Formal post-search planning passes for algebraic grouping rewrites:
//! - unique-key final aggregation bypass & speculative dead-key plan pruning (`unique_bypass`),
//! - functional-dependency group-key deferral (`deferred_keys`), and
//! - unique-join Utf8 dictionary propagation & rollup passthrough (`dictionary`).

pub mod deferred_keys;
pub mod dictionary;
pub(crate) mod lineage;
pub mod unique_bypass;

use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::SortExpr;

pub use self::deferred_keys::DeferredKeyPlan;
pub use self::deferred_keys::DeferredSuffixStep;
pub use self::dictionary::DictColumnPlan;
pub use self::dictionary::DictJoinPlan;
pub use self::dictionary::DictSuffixStep;
pub use self::unique_bypass::SpeculativeUniquePrune;
pub use self::unique_bypass::UniqueBypassPlan;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::Catalog;

/// Planner-prepared algebraic grouping metadata attached to [`PhysicalPlan::HashAgg`].
///
/// Computed locally from the physical plan and catalog (and skipped across `rkyv` stage
/// wire payloads, mirroring `HashJoin::build_side`), so `goose-exec::engine` only validates
/// runtime invariants and executes the planned physical pipelines.
#[derive(Debug, Clone, Default)]
pub struct GroupingPlan {
    /// Static eligibility and optional pre-pruned speculative input for `HashAgg(Final)` bypass.
    pub unique_bypass: Option<UniqueBypassPlan>,
    /// Candidate FD key-deferral rewrites ordered top-down (for `HashAgg(Single)`).
    pub deferred_keys: Vec<DeferredKeyPlan>,
    /// Candidate unique-join Utf8 dictionary encodings with planner-computed probe-row estimates.
    pub dictionary_joins: Vec<DictJoinPlan>,
    /// Static rollup dictionary passthrough slot map indexed by child group slot.
    pub rollup_dict_passthrough: Vec<Option<usize>>,
}

struct ParentRank<'a> {
    order: &'a [SortExpr],
    projects: Vec<(&'a [Expr], &'a Schema)>,
}

struct ParentDemand<'a> {
    /// Expressions from an enclosing `Project` and any intervening `Filter` predicates
    /// directly above a `HashAgg`, used to determine unused output columns.
    needed_exprs: Option<Vec<&'a Expr>>,
    /// Enclosing `TopN { fetch > 0 }` order and intervening bottom-up `Project` chain.
    rank: Option<ParentRank<'a>>,
}

impl ParentDemand<'_> {
    fn none() -> Self {
        Self {
            needed_exprs: None,
            rank: None,
        }
    }
}

fn compute_needed_output_cols(exprs: &[&Expr], schema: &Schema) -> Vec<bool> {
    let mut needed = vec![false; schema.len()];
    let mut keys = HashSet::new();
    for expr in exprs {
        keys.clear();
        expr.referenced_ids_in(schema, &mut keys);
        for k in &keys {
            if let Some(idx) = schema.index_of_id(*k) {
                needed[idx] = true;
            }
        }
    }
    needed
}

/// Prepare [`GroupingPlan`] metadata for every [`PhysicalPlan::HashAgg`] in `plan`.
#[stacksafe::stacksafe]
pub fn prepare(plan: &mut PhysicalPlan, catalog: &Catalog) {
    prepare_node(plan, catalog, ParentDemand::none());
}

#[stacksafe::stacksafe]
fn prepare_node(plan: &mut PhysicalPlan, catalog: &Catalog, parent: ParentDemand<'_>) {
    match plan {
        PhysicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => {
            let next = if *fetch > 0 {
                ParentDemand {
                    needed_exprs: None,
                    rank: Some(ParentRank {
                        order: exprs.as_slice(),
                        projects: Vec::new(),
                    }),
                }
            } else {
                ParentDemand::none()
            };
            prepare_node(input, catalog, next);
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let rank = parent.rank.map(|mut rank| {
                rank.projects.push((exprs.as_slice(), schema));
                rank
            });
            let needed_exprs = Some(exprs.iter().collect());
            prepare_node(input, catalog, ParentDemand { needed_exprs, rank });
        }
        PhysicalPlan::Filter { input, predicate } => {
            let needed_exprs = parent.needed_exprs.map(|mut exprs| {
                exprs.push(predicate);
                exprs
            });
            prepare_node(
                input,
                catalog,
                ParentDemand {
                    needed_exprs,
                    rank: None,
                },
            );
        }
        PhysicalPlan::HashAgg {
            grouping_plan,
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            schema,
            ..
        } => {
            // Prepare children first so speculative clones see prepared nested aggregates too.
            prepare_node(input, catalog, ParentDemand::none());

            let needed_cols = parent
                .needed_exprs
                .as_deref()
                .map(|exprs| compute_needed_output_cols(exprs, schema));
            let rank_slots = parent
                .rank
                .and_then(|mut rank| {
                    rank.projects.reverse();
                    deferred_keys::order_slots_through_projects(&rank.projects, schema, rank.order)
                })
                .unwrap_or_default();

            let unique_bypass = if *mode == HashAggMode::Final && default_groups.is_empty() {
                unique_bypass::plan_unique_bypass(
                    input,
                    group_exprs,
                    aggr_exprs,
                    needed_cols.as_deref(),
                    catalog,
                )
            } else {
                None
            };

            let deferred_keys = if *mode == HashAggMode::Single && default_groups.is_empty() {
                deferred_keys::plan_deferred_keys(
                    input,
                    group_exprs,
                    aggr_exprs,
                    schema,
                    &rank_slots,
                )
            } else {
                Vec::new()
            };

            let dictionary_joins = if matches!(mode, HashAggMode::Single | HashAggMode::Partial)
                && default_groups.is_empty()
            {
                dictionary::plan_dictionary_joins(input, group_exprs, aggr_exprs, schema, catalog)
            } else {
                Vec::new()
            };

            let rollup_dict_passthrough = if matches!(
                mode,
                HashAggMode::Rollup
                    | HashAggMode::RollupPartial(_)
                    | HashAggMode::RollupPrunedPartial(_)
            ) && let PhysicalPlan::Expand {
                input: expand_input,
                projections,
                ..
            } = input.as_ref()
            {
                dictionary::plan_rollup_dict_passthrough(
                    projections,
                    group_exprs.len(),
                    default_groups,
                    &expand_input.schema_ref(),
                )
            } else {
                Vec::new()
            };

            *grouping_plan = GroupingPlan {
                unique_bypass,
                deferred_keys,
                dictionary_joins,
                rollup_dict_passthrough,
            };
        }
        other => {
            other.for_each_child_mut(|child| prepare_node(child, catalog, ParentDemand::none()));
        }
    }
}
