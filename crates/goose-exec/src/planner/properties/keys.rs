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

//! Local and global key proofs, including source lineage for join inputs.

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::UniqueKeySet;
use goose_ir::properties::column_slot;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlan as P;
use crate::planner::filter_lineage::LineageUse;
use crate::planner::filter_lineage::filter_origin;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::delivered_distribution;

/// Uniqueness of rows already materialized by one physical partition. Multiple
/// partitions may still publish the same group. Streaming partial aggregates
/// may flush a key more than once, even within a single worker.
pub(crate) fn partition_keys_of(plan: &PhysicalPlan) -> UniqueKeySet {
    match plan {
        P::HashAgg {
            group_exprs,
            default_groups,
            mode: HashAggMode::Single | HashAggMode::Final,
            ..
        } if default_groups.is_empty() => UniqueKeySet::one((0..group_exprs.len()).collect()),
        P::Distinct { input, .. } => UniqueKeySet::one((0..input.schema().len()).collect()),
        P::Values { rows, .. } if rows.len() <= 1 => UniqueKeySet::one(Vec::new()),
        P::Limit {
            fetch: Some(0 | 1), ..
        } => UniqueKeySet::one(Vec::new()),
        P::Filter { input, .. } | P::Sort { input, .. } | P::Limit { input, .. } => {
            partition_keys_of(input)
        }
        P::Project {
            input,
            exprs,
            schema,
        } => partition_keys_of(input).remap(goose_ir::properties::projected_slots(
            exprs,
            &input.schema(),
            schema,
        )),
        // Both gathering and repartitioning can combine overlapping producer keys.
        _ => UniqueKeySet::default(),
    }
}

// Logical keys describe a completed relation. A join may consume replicated
// copies as its build, but rows owned by a replicated probe are still copies.
pub fn complete_rows(plan: &PhysicalPlan, workers: usize) -> bool {
    let colocated = |input: &PhysicalPlan, keys: &Partitioning, subset| {
        workers == 1 || delivered_distribution(input).colocates(&input.schema(), keys, subset)
    };
    let mut stack = vec![plan];
    while let Some(p) = stack.pop() {
        match p {
            P::HashAgg {
                mode:
                    HashAggMode::Partial
                    | HashAggMode::RollupPartial(_)
                    | HashAggMode::RollupPrunedPartial(_),
                ..
            }
            | P::Distinct { partial: true, .. }
            | P::Window { partial: true, .. }
            | P::Exchange {
                partitioning: Partitioning::Broadcast,
                ..
            }
            | P::CteRef {
                partitioning: Some(Partitioning::Broadcast),
                ..
            }
            | P::ExchangeSource { .. } => return false,
            P::HashAgg {
                input,
                group_exprs,
                default_groups,
                ..
            } => {
                if !colocated(
                    input,
                    &Partitioning::Hash(group_exprs.clone(), workers),
                    default_groups.is_empty(),
                ) {
                    return false;
                }
            }
            P::Distinct { input, .. } => {
                if !colocated(input, &row_partitioning(&input.schema(), workers), true) {
                    return false;
                }
            }
            P::Limit { input, .. } | P::TopN { input, .. }
                if workers > 1 && delivered_distribution(input) != PhysicalLayout::Single =>
            {
                return false;
            }
            P::HashJoin { left, right, .. } | P::AsofJoin { left, right, .. } => {
                let right_owner = matches!(
                    p,
                    P::HashJoin {
                        join_type: JoinType::Right | JoinType::RightSemi,
                        ..
                    }
                );
                let (owner, build) = if right_owner {
                    (right, left)
                } else {
                    (left, right)
                };
                stack.push(owner);
                match build.as_ref() {
                    P::Exchange {
                        input,
                        partitioning: Partitioning::Broadcast,
                    } if !matches!(
                        p,
                        P::HashJoin {
                            join_type: JoinType::Full,
                            ..
                        }
                    ) =>
                    {
                        stack.push(input)
                    }
                    build => stack.push(build),
                }
            }
            _ => p.for_each_child(|child| stack.push(child)),
        }
    }
    true
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyFacts {
    pub global: UniqueKeySet,
    pub local: UniqueKeySet,
    pub lineage: Vec<(usize, Option<String>, ColumnId)>,
}

impl KeyFacts {
    /// Track lineage for the requested join keys only. Natural and preferred
    /// candidates share the same logical properties from the memo.
    pub fn of(
        plan: &PhysicalPlan,
        facts: &LogicalProperties,
        workers: usize,
        keys: &[Expr],
    ) -> Self {
        let has_key =
            facts.max_rows.is_some_and(|n| n <= 1) || facts.candidate_keys().next().is_some();
        let mut local = partition_keys_of(plan);
        let mut global = UniqueKeySet::default();
        if has_key {
            let proof = if facts.max_rows.is_some_and(|n| n <= 1) {
                UniqueKeySet::one(Vec::new())
            } else {
                facts.unique_keys.clone()
            };
            match plan {
                PhysicalPlan::Exchange {
                    input,
                    partitioning: Partitioning::Broadcast,
                } if complete_rows(input, workers) => local = proof,
                _ if complete_rows(plan, workers) => global = proof,
                _ => {}
            }
        }
        // Runtime filters consume join keys. A wide payload does not need one
        // source proof per column merely to cache a sort or an aggregate.
        let schema = plan.schema();
        let slots = keys.iter().filter_map(|e| column_slot(e, &schema));
        let mut lineage = Vec::new();
        for slot in slots {
            if lineage.iter().any(|(i, _, _)| *i == slot) {
                continue;
            }
            if let Some((origin, field)) = filter_origin(plan, slot, LineageUse::Filter) {
                let table = match origin {
                    PhysicalPlan::Scan { spec } => Some(spec.table_name.clone()),
                    _ => None,
                };
                lineage.push((slot, table, field.column_id()));
            }
        }
        Self {
            global,
            local,
            lineage,
        }
    }

    pub fn covers(&self, needed: &Self) -> bool {
        needed.global.iter().all(|cols| self.global.unique_on(cols))
            && needed
                .local
                .iter()
                .all(|cols| self.global.unique_on(cols) || self.local.unique_on(cols))
            && needed
                .lineage
                .iter()
                .all(|origin| self.lineage.contains(origin))
    }
}

pub(crate) fn row_partitioning(schema: &Schema, num_workers: usize) -> Partitioning {
    if schema.is_empty() {
        Partitioning::Single
    } else {
        Partitioning::Hash(schema.fields.iter().map(col_ref).collect(), num_workers)
    }
}

/// A completed global dedup survives row-preserving movement. Broadcast only
/// preserves the proof within each copy. Following it by a gather or shuffle
/// can bring those copies back together.
pub fn rows_already_distinct(mut plan: &P, workers: usize, mut allow_replica: bool) -> bool {
    loop {
        match plan {
            P::Sort { input, .. } | P::Filter { input, .. } => plan = input,
            P::Exchange {
                input,
                partitioning,
            } => {
                if matches!(partitioning, Partitioning::Broadcast) && workers > 1 && !allow_replica
                {
                    return false;
                }
                allow_replica = false;
                plan = input;
            }
            P::Distinct {
                input,
                partial: false,
            } => {
                return workers == 1
                    || delivered_distribution(input).colocates(
                        &input.schema(),
                        &row_partitioning(&input.schema(), workers),
                        true,
                    );
            }
            _ => return false,
        }
    }
}
