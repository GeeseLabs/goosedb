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
use std::sync::atomic::Ordering;

use goose_ir::JoinType;
use goose_ir::Partitioning;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::cluster::Coordinator;
use crate::distributed::cluster::FragmentSources;
use crate::distributed::cluster::StageExchanges;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::stage_dag::PipelineEdge;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::emits_build_after_probe;
use crate::planner::PhysicalPlan as P;
use crate::planner::properties::JoinAlignment;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::distribution_from_children;
use crate::planner::properties::input_layout_requirement;

/// Layouts of the exchange outputs selected by this execution. An inlined
/// producer has no entry: its operators are visited in the consuming fragment.
pub struct Layouts {
    sources: Mutex<HashMap<u64, (Option<goose_ir::Schema>, PhysicalLayout)>>,
    observer: Option<crate::config::DispatchObserver>,
    execution: u64,
    tcp_width: std::sync::OnceLock<usize>,
    pub reject: bool,
}

impl Layouts {
    pub fn new(observer: Option<crate::config::DispatchObserver>, execution: u64) -> Self {
        Self {
            sources: Mutex::default(),
            observer,
            execution,
            tcp_width: Default::default(),
            reject: cfg!(any(test, debug_assertions)),
        }
    }

    /// Strict layout validator that always rejects missing exchanges regardless of
    /// build profile (`debug` vs `release`).
    #[cfg(feature = "test-utils")]
    pub fn strict(observer: Option<crate::config::DispatchObserver>, execution: u64) -> Self {
        Self {
            reject: true,
            ..Self::new(observer, execution)
        }
    }

    pub fn promoted(&self, id: u64) {
        self.sources
            .lock()
            .insert(id, (None, PhysicalLayout::Broadcast));
    }

    pub fn publish(&self, id: u64, part: &Partitioning, plan: &P) {
        let schema = plan.schema();
        let mut layout = PhysicalLayout::from_partition(part, &schema);
        // The TCP shuffle assigns buckets to this attempt's roster, even when
        // a restart reused a plan compiled for a different number of workers.
        // Leave static verification of the original plan unchanged.
        if let PhysicalLayout::Hash { workers: width, .. } = &mut layout
            && let Some(&workers) = self.tcp_width.get()
        {
            *width = workers;
        }
        self.sources.lock().insert(id, (Some(schema), layout));
    }

    pub(crate) fn check(
        &self,
        plan: &mut P,
        pipeline: &mut Option<PipelineEdge>,
        env: &TcpExecEnv<'_>,
    ) -> Result<PhysicalLayout, DistributedError> {
        let workers = *self.tcp_width.get_or_init(|| env.worker_addrs.len());
        self.check_fragment(
            plan,
            workers,
            env.stages,
            &mut |input, id, partition, track_null_key| {
                let follows = pipeline.as_ref().is_some_and(|edge| {
                    let mut found = false;
                    input.visit(&mut |p| found |= matches!(p, P::ExchangeSource { exchange_id, .. } if *exchange_id == edge.exchange));
                    found
                });
                let live = if follows { pipeline.take() } else { None };
                Coordinator::run_and_record_exchange(
                    input,
                    crate::distributed::cluster::coordinator::ExchangeRunSpec::plain(id, partition, track_null_key),
                    live,
                    &[],
                    env,
                )?;
                Ok(())
            },
        )
    }

    pub fn check_fragment(
        &self,
        plan: &mut P,
        workers: usize,
        state: &StageExchanges<'_>,
        run: &mut impl FnMut(&P, u64, Partitioning, bool) -> Result<(), DistributedError>,
    ) -> Result<PhysicalLayout, DistributedError> {
        if workers == 1 || FragmentSources::inspect(plan, state).single {
            return Ok(PhysicalLayout::Single);
        }
        let mut repair =
            |input: &mut P, partition: Partitioning, operator, replicated, track_null_key| {
                if self.reject {
                    return Err(DistributedError::internal(format!(
                        "{operator} requires an additional distributed exchange {partition:?}"
                    )));
                }
                let id = state.next_exchange.fetch_add(1, Ordering::Relaxed);
                if let Some(observer) = &self.observer {
                    (observer.emit)(
                        &observer.job,
                        self.execution,
                        crate::config::DispatchEvent::LayoutRepair {
                            exchange: id,
                            operator,
                            required: &partition,
                        },
                    );
                }
                if matches!(partition, Partitioning::Single) {
                    state.single.lock().insert(id);
                }
                // Reading a replicated source on every worker would duplicate its
                // rows during the corrective shuffle. One reader has the full input.
                if replicated {
                    state.single_reader_outputs.lock().insert(id);
                }
                run(input, id, partition.clone(), track_null_key)?;
                *input = state.source(id, input);
                self.publish(id, &partition, input);
                Ok(())
            };
        let (layout, _) = self.walk(plan, workers, &mut repair)?;
        if layout == PhysicalLayout::Broadcast {
            repair(
                plan,
                Partitioning::RoundRobin(workers),
                "Replicated fragment output",
                true,
                false,
            )?;
            return Ok(PhysicalLayout::Any);
        }
        Ok(layout)
    }

    #[stacksafe::stacksafe]
    fn walk(
        &self,
        plan: &mut P,
        workers: usize,
        repair: &mut impl FnMut(
            &mut P,
            Partitioning,
            &'static str,
            bool,
            bool,
        ) -> Result<(), DistributedError>,
    ) -> Result<(PhysicalLayout, bool), DistributedError> {
        if let P::ExchangeSource {
            exchange_id,
            schema,
            ..
        } = plan
        {
            let (producer_schema, dist) = self
                .sources
                .lock()
                .get(exchange_id)
                .cloned()
                .ok_or_else(|| {
                    DistributedError::internal(format!("Missing exchange layout {exchange_id}"))
                })?;
            let dist = match producer_schema {
                Some(ref producer) => dist.remap_for_consumer(producer, schema),
                None => dist,
            };
            return Ok((dist, false));
        }
        if matches!(plan, P::OrderedProducer { .. }) {
            return Ok((PhysicalLayout::Single, false));
        }
        if matches!(
            plan,
            P::EmptyRelation {
                produce_one_row: false,
                ..
            }
        ) {
            return Ok((PhysicalLayout::Any, true));
        }
        // Prefix-pruned partial rollup prunes levels `0..spec.complete_levels`
        // locally in-place, so its Expand input must be hash-partitioned by the
        // common key prefix shared by those complete levels.
        if let P::HashAgg {
            mode: HashAggMode::RollupPrunedPartial(spec),
            input,
            group_exprs,
            default_groups,
            ..
        } = plan
            && let P::Expand {
                input: expand_in,
                projections,
                ..
            } = input.as_mut()
        {
            let (in_dist, in_empty) = self.walk(expand_in, workers, repair)?;
            let common: Vec<goose_ir::Expr> = (0..group_exprs.len())
                .filter(|&i| {
                    spec.complete_levels > 0
                        && spec.complete_levels <= projections.len()
                        && projections.first().is_some_and(|first| {
                            matches!(first.get(i), Some(goose_ir::Expr::Column { .. }))
                                && projections[..spec.complete_levels]
                                    .iter()
                                    .all(|s| s.get(i) == first.get(i))
                        })
                })
                .map(|i| projections[0][i].clone())
                .collect();
            let req_part = if common.is_empty() {
                Partitioning::Single
            } else {
                Partitioning::Hash(common, workers)
            };
            let empty_safe = in_empty && default_groups.is_empty();
            if !empty_safe && !in_dist.colocates(&expand_in.schema_ref(), &req_part, true) {
                repair(
                    expand_in,
                    req_part,
                    "RollupPrunedPartial",
                    in_dist == PhysicalLayout::Broadcast,
                    false,
                )?;
            }
            return Ok((PhysicalLayout::Any, empty_safe));
        }
        let mut children = Vec::new();
        let mut child_empty = Vec::new();
        let mut status = Ok(());
        plan.for_each_child_mut(|p| {
            if status.is_ok() {
                status = self.walk(p, workers, repair).map(|(d, empty)| {
                    children.push(d);
                    child_empty.push(empty);
                });
            }
        });
        status?;
        let mut enforce = |children: &mut [PhysicalLayout],
                           idx: usize,
                           input: &mut P,
                           part: Partitioning,
                           operator,
                           track_null_key| {
            repair(
                input,
                part.clone(),
                operator,
                children[idx] == PhysicalLayout::Broadcast,
                track_null_key,
            )?;
            children[idx] = PhysicalLayout::from_partition(&part, &input.schema_ref());
            Ok::<_, DistributedError>(())
        };
        let unary = input_layout_requirement(plan, workers);
        if let Some((part, subset, operator)) = unary {
            let empty_safe = child_empty[0] && !emits_rows_on_empty_input(plan);
            let input = plan.unary_input_mut().expect("unary partition requirement");
            if !empty_safe && !children[0].colocates(&input.schema_ref(), &part, subset) {
                enforce(&mut children, 0, input, part, operator, false)?;
            }
        } else {
            match &mut *plan {
                P::Filter { .. } | P::Project { .. }
                    if children[0] == PhysicalLayout::Broadcast =>
                {
                    return Ok((PhysicalLayout::Broadcast, child_empty[0]));
                }
                P::Union { inputs, .. } => {
                    for (i, input) in inputs.iter_mut().enumerate() {
                        if children[i] == PhysicalLayout::Broadcast {
                            enforce(
                                &mut children,
                                i,
                                input,
                                Partitioning::RoundRobin(workers),
                                "Union branch",
                                false,
                            )?;
                        }
                    }
                }
                P::HashJoin { .. } | P::AsofJoin { .. } => {
                    let (
                        left,
                        right,
                        join_keys,
                        broadcast_right,
                        broadcast_left,
                        empty_build_emits_zero,
                        exact_key_types,
                        partitioned_mark_in,
                    ) = match plan {
                        P::HashJoin {
                            left,
                            right,
                            on,
                            join_type,
                            filter,
                            null_equals_null,
                            ..
                        } => (
                            left,
                            right,
                            crate::planner::distribution_keys(
                                *join_type,
                                on,
                                filter.as_ref(),
                                null_equals_null,
                            ),
                            !emits_build_after_probe(*join_type),
                            matches!(
                                join_type,
                                JoinType::Inner
                                    | JoinType::Right
                                    | JoinType::Cross
                                    | JoinType::RightSemi
                            ),
                            matches!(
                                join_type,
                                JoinType::Inner
                                    | JoinType::LeftSemi
                                    | JoinType::Right
                                    | JoinType::RightSemi
                            ),
                            *join_type == JoinType::LeftMarkIn,
                            crate::planner::can_partition_uncorrelated_mark_in(
                                *join_type,
                                on,
                                filter.as_ref(),
                                null_equals_null,
                            ),
                        ),
                        P::AsofJoin {
                            left, right, on, ..
                        } => (left, right, on.as_slice(), true, false, false, false, false),
                        _ => unreachable!(),
                    };
                    let l = &children[0];
                    let r = &children[1];
                    let empty_join_safe = match (child_empty[0], child_empty[1]) {
                        (true, true) => true,
                        (true, false) => *r != PhysicalLayout::Broadcast || broadcast_right,
                        (false, true) => *l != PhysicalLayout::Broadcast || empty_build_emits_zero,
                        (false, false) => false,
                    };
                    let broadcast = (*r == PhysicalLayout::Broadcast
                        && *l != PhysicalLayout::Broadcast
                        && broadcast_right)
                        || (*l == PhysicalLayout::Broadcast
                            && *r != PhysicalLayout::Broadcast
                            && broadcast_left);
                    if !(empty_join_safe
                        || broadcast
                        || l == &PhysicalLayout::Single && r == &PhysicalLayout::Single)
                    {
                        let jt = if exact_key_types {
                            JoinType::LeftMarkIn
                        } else {
                            JoinType::Inner
                        };
                        let compatible_types = |a: &goose_ir::DataType, b: &goose_ir::DataType| {
                            crate::planner::join_keys::join_key_types_hash_compatible(a, b, jt)
                        };
                        let compatible = join_keys.iter().all(|(a, b)| {
                            a.data_type(&left.schema_ref())
                                .ok()
                                .zip(b.data_type(&right.schema_ref()).ok())
                                .is_some_and(|(a, b)| compatible_types(&a, &b))
                        });
                        let alignment = JoinAlignment::from_layouts(
                            (left, l.clone()),
                            (right, r.clone()),
                            if compatible { join_keys } else { &[] },
                            workers,
                            true,
                            compatible_types,
                        );
                        for (idx, (input, keys)) in
                            [(left, alignment.left), (right, alignment.right)]
                                .into_iter()
                                .enumerate()
                        {
                            if let Some(keys) = keys {
                                let part = if keys.is_empty() {
                                    Partitioning::Single
                                } else {
                                    Partitioning::Hash(keys, workers)
                                };
                                let track_null_key = idx == 1
                                    && partitioned_mark_in
                                    && matches!(part, Partitioning::Hash(..));
                                enforce(&mut children, idx, input, part, "Join", track_null_key)?;
                            }
                        }
                    }
                }
                p if p.unary_input().is_some() && children[0] == PhysicalLayout::Broadcast => {
                    enforce(
                        &mut children,
                        0,
                        p.unary_input_mut().unwrap(),
                        Partitioning::RoundRobin(workers),
                        "Replicated operator input",
                        false,
                    )?;
                }
                _ => {}
            }
        }
        let out_empty = match plan {
            P::Filter { .. }
            | P::Project { .. }
            | P::Sort { .. }
            | P::TopN { .. }
            | P::Limit { .. }
            | P::Distinct { .. }
            | P::Window { .. }
            | P::Expand { .. } => child_empty[0],
            P::HashAgg { .. } => child_empty[0] && !emits_rows_on_empty_input(plan),
            P::Union { .. } => child_empty.iter().all(|&e| e),
            P::HashJoin { join_type, .. } => match join_type {
                JoinType::Inner | JoinType::LeftSemi => child_empty[0] || child_empty[1],
                JoinType::Left | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn => {
                    child_empty[0]
                }
                JoinType::Right | JoinType::RightSemi => child_empty[1],
                JoinType::Full => child_empty[0] && child_empty[1],
                _ => false,
            },
            P::AsofJoin { .. } => child_empty[0],
            _ => false,
        };
        let first_non_empty = matches!(plan, P::Union { .. })
            .then(|| {
                children
                    .iter()
                    .zip(&child_empty)
                    .find_map(|(d, &e)| (!e).then(|| d.clone()))
            })
            .flatten();
        let dist = distribution_from_children(plan, |i, _| {
            if child_empty[i] {
                first_non_empty
                    .clone()
                    .unwrap_or_else(|| children[i].clone())
            } else {
                children[i].clone()
            }
        });
        Ok((dist, out_empty))
    }
}

fn emits_rows_on_empty_input(plan: &P) -> bool {
    matches!(
        plan,
        P::HashAgg {
            group_exprs,
            default_groups,
            ..
        } if group_exprs.is_empty() || !default_groups.is_empty()
    )
}

/// Compile `plan` into its stage DAG and verify that every stage fragment and
/// the root fragment satisfy their distributed layout preconditions for
/// `workers` without requiring any runtime layout repair.
#[cfg(feature = "test-utils")]
pub fn verify_plan_layouts(
    plan: &P,
    workers: usize,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> Result<(), DistributedError> {
    let mut cloned = plan.clone();
    let state = StageExchanges::with_workers(catalog, None, workers);
    let layouts = Layouts::strict(None, 0);
    crate::distributed::cluster::stage_dag::StageDag::resolve(
        &mut cloned,
        workers,
        &state,
        &layouts,
        &|_, _, _, _| Ok(()),
    )
}
