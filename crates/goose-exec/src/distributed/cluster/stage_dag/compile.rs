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

//! Stage DAG compilation from physical plans into exchange-bounded stages.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;

use super::super::Coordinator;
use super::super::SHARED_EXCHANGE;
use super::super::StageExchanges;
use super::super::TcpExecEnv;
use super::super::join_filter::FilterKind;
use super::super::stage_join::FilterKeySpec;
use super::Output;
use crate::distributed::DistributedError;
use crate::distributed::cluster::stage_dag::Alternate;
use crate::distributed::cluster::stage_dag::Build;
use crate::distributed::cluster::stage_dag::CompositeFilterEdge;
use crate::distributed::cluster::stage_dag::Definition;
use crate::distributed::cluster::stage_dag::EmitExchangeSpec;
use crate::distributed::cluster::stage_dag::FilterEdge;
use crate::distributed::cluster::stage_dag::Inputs;
use crate::distributed::cluster::stage_dag::MAX_CONCURRENT_STAGES;
use crate::distributed::cluster::stage_dag::ParallelGlobalSortSpec;
use crate::distributed::cluster::stage_dag::PipelineEdge;
use crate::distributed::cluster::stage_dag::ResolvedRoot;
use crate::distributed::cluster::stage_dag::StageDag;
use crate::distributed::cluster::stage_dag::StageMemoryEstimate;
use crate::distributed::cluster::stage_dag::StageSpec;
use crate::distributed::cluster::stage_dag::aqe_broadcast_worthwhile;
use crate::distributed::cluster::stage_dag::auto_should_materialize_pipeline_edge;
use crate::distributed::cluster::stage_dag::drains_barrier;
use crate::distributed::cluster::stage_dag::effective_stage_memory_limit;
use crate::distributed::cluster::stage_dag::estimate_plan_memory;
use crate::distributed::cluster::stage_dag::max_heavy_concurrent_stages;
use crate::distributed::cluster::stage_dag::stage_active_workers;
use crate::distributed::protocol::WireMessage;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;

impl StageDag {
    /// Rebind CTE references lexically before splitting the plan. Unreferenced
    /// definitions remain pending, including a failing or cyclic producer.
    #[stacksafe::stacksafe]
    fn bind(&mut self, node: &mut PhysicalPlan, scope: &HashMap<u64, u64>) -> bool {
        match node {
            // Self-contained: branch references resolve inside the operator.
            PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => false,
            PhysicalPlan::WithCtes { .. } => {
                let PhysicalPlan::WithCtes { ctes, body } = node.take() else {
                    unreachable!()
                };
                let start = self.definitions.len();
                self.definitions
                    .resize_with(start + ctes.len(), || Definition::Resolving);
                let mut nested = scope.clone();
                for (i, c) in ctes.iter().enumerate() {
                    let dense = (start + i) as u64;
                    let bound_id = if goose_ir::is_permission_cte_id(c.id) {
                        goose_ir::tag_permission_cte_id(dense)
                    } else {
                        dense
                    };
                    nested.insert(c.id, bound_id);
                }
                let mut exchanged = false;
                for (i, mut c) in ctes.into_iter().enumerate() {
                    let dense = (start + i) as u64;
                    let bound_id = if goose_ir::is_permission_cte_id(c.id) {
                        goose_ir::tag_permission_cte_id(dense)
                    } else {
                        dense
                    };
                    // A nonrecursive definition may refer to its outer namesake.
                    if let Some(outer) = scope.get(&c.id) {
                        nested.insert(c.id, *outer);
                    }
                    exchanged |= self.bind(&mut c.plan, &nested);
                    nested.insert(c.id, bound_id);
                    self.definitions[start + i] = Definition::Pending(c.plan);
                }
                *node = *body;
                exchanged | self.bind(node, &nested)
            }
            PhysicalPlan::CteRef { id, .. } => {
                *id = scope.get(id).copied().unwrap_or(u64::MAX);
                false
            }
            p => {
                let mut exchanged = matches!(p, PhysicalPlan::Exchange { .. });
                p.for_each_child_mut(|c| exchanged |= self.bind(c, scope));
                exchanged
            }
        }
    }

    /// Splits `plan` into the stages that worker processes run, before any stage starts.
    pub fn compile_tcp(
        plan: &mut PhysicalPlan,
        env: &TcpExecEnv<'_>,
    ) -> Result<(Self, Inputs), DistributedError> {
        Self::compile(
            plan,
            Build {
                state: env.stages,
                workers: env.worker_addrs.len(),
                tcp: Some(env),
                local_ctes: env.roster.single_worker(env.worker_addrs.len()),
            },
        )
    }

    fn compile(
        plan: &mut PhysicalPlan,
        mut build: Build<'_>,
    ) -> Result<(Self, Inputs), DistributedError> {
        if build.workers > 1 {
            super::super::align_single_join_inputs(
                plan,
                &build.state.single.lock(),
                &build.state.replicated.lock(),
            );
        }
        let mut graph = Self::default();
        let exchanged = graph.bind(plan, &HashMap::new());
        build.local_ctes &= !exchanged;
        let mut inputs = Inputs::default();
        if !exchanged && graph.definitions.is_empty() {
            return Ok((graph, inputs));
        }
        graph.cut(plan, &mut inputs, false, &build)?;
        if !graph.pending_shared_exchanges.is_empty() {
            graph.promote_pending_shared_exchanges(plan, build.state);
        }
        if graph.needs_topo_sort {
            graph.topological_sort(&mut inputs)?;
        }
        graph.mark_membership_null_tracking(plan);
        if !graph.local_ctes.is_empty() {
            // Keep a DML root in charge of its one-time commit.
            let body = match plan {
                PhysicalPlan::Sink { input, .. } => input.as_mut(),
                p => p,
            };
            *body = PhysicalPlan::WithCtes {
                ctes: std::mem::take(&mut graph.local_ctes),
                body: Box::new(body.take()),
            };
        }
        Ok((graph, inputs))
    }

    #[stacksafe::stacksafe]
    fn cut(
        &mut self,
        node: &mut PhysicalPlan,
        inputs: &mut Inputs,
        keep: bool,
        build: &Build<'_>,
    ) -> Result<(), DistributedError> {
        match node {
            PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => {}
            PhysicalPlan::Exchange { .. } => {
                self.emit(node, inputs, EmitExchangeSpec::default(), build)?;
            }
            PhysicalPlan::CteRef { id, schema, .. } => {
                let consumer_schema = schema.clone();
                let raw_id = *id;
                let id = goose_ir::strip_permission_cte_bit(raw_id) as usize;
                let mut plan = match self.definitions.get_mut(id) {
                    Some(Definition::Local) => return Ok(()),
                    Some(Definition::Shared {
                        stage,
                        source,
                        fallible_plan,
                        may_error,
                        ..
                    }) => {
                        let stage_idx = *stage;
                        let mut source = source.clone();
                        let cloned_fallible = fallible_plan.clone();
                        let is_fallible = *may_error;
                        let sibling_gates = match (self.stages[stage_idx].gate_by, self.active_gate)
                        {
                            (Some(gate_a), Some(active))
                                if !self.is_gate_ancestor(gate_a, Some(active))
                                    && !self.is_gate_ancestor(active, Some(gate_a)) =>
                            {
                                Some((gate_a, active))
                            }
                            _ => None,
                        };
                        if sibling_gates.is_some()
                            && let Some(cloned_plan) = cloned_fallible
                        {
                            *node = *cloned_plan;
                            let extra = if matches!(
                                node,
                                PhysicalPlan::Exchange {
                                    partitioning: Partitioning::Hash(..) | Partitioning::Broadcast,
                                    ..
                                }
                            ) {
                                None
                            } else {
                                Some(
                                    crate::planner::hash_partitioning(node)
                                        .unwrap_or(Partitioning::RoundRobin(build.workers)),
                                )
                            };
                            self.emit(
                                node,
                                inputs,
                                EmitExchangeSpec {
                                    extra,
                                    shared: false,
                                    ..Default::default()
                                },
                                build,
                            )?;
                            if let PhysicalPlan::ExchangeSource { schema, .. } = node {
                                *schema = consumer_schema;
                            }
                            return Ok(());
                        }
                        if is_fallible
                            && let Some((gate_a, active)) = sibling_gates
                            && !self.stage_depends_on(active, stage_idx)
                        {
                            self.apply_disjunctive_gate(stage_idx, gate_a, active, build);
                        } else {
                            self.clear_incompatible_gates(stage_idx);
                        }
                        inputs.data.push(stage_idx);
                        if let PhysicalPlan::ExchangeSource { schema, .. } = &mut source {
                            *schema = consumer_schema;
                        }
                        *node = source;
                        return Ok(());
                    }
                    Some(Definition::Pending(p)) => p.take(),
                    _ => {
                        return Err(DistributedError::internal(
                            "Missing or cyclic CTE definition",
                        ));
                    }
                };
                self.definitions[id] = Definition::Resolving;
                if build.local_ctes {
                    self.cut(&mut plan, inputs, true, build)?;
                    self.local_ctes.push(PhysicalCteDef { id: raw_id, plan });
                    self.definitions[id] = Definition::Local;
                    return Ok(());
                }
                let may_error = self.plan_may_error_resolved(&plan);
                let has_permission_guard = self.plan_has_permission_guard_resolved(&plan, false);
                let fallible_plan = (self.active_gate.is_some()
                    && may_error
                    && !crate::engine::pipeline::decompose::plan_is_volatile_or_oneshot(&plan))
                .then(|| Box::new(plan.clone()));
                *node = plan;
                let extra = if matches!(
                    node,
                    PhysicalPlan::Exchange {
                        partitioning: Partitioning::Hash(..) | Partitioning::Broadcast,
                        ..
                    }
                ) {
                    None
                } else {
                    // Write a hash-distributed definition to its virtual buckets, so a
                    // consumer stage of another width still co-locates each key.
                    Some(
                        crate::planner::hash_partitioning(node)
                            .unwrap_or(Partitioning::RoundRobin(build.workers)),
                    )
                };
                let stage = self.emit(
                    node,
                    inputs,
                    EmitExchangeSpec {
                        extra,
                        shared: true,
                        ..Default::default()
                    },
                    build,
                )?;
                let is_broadcast =
                    matches!(self.stages[stage].partitioning, Partitioning::Broadcast);
                self.definitions[id] = Definition::Shared {
                    stage,
                    source: node.clone(),
                    fallible_plan,
                    may_error,
                    has_permission_guard,
                    is_broadcast,
                };
                if let PhysicalPlan::ExchangeSource { schema, .. } = node {
                    *schema = consumer_schema;
                }
            }
            PhysicalPlan::Scan { spec } => {
                let sid = super::super::stage_join::scan_id(spec);
                if let Some(edges) = self.scan_edges.remove(&sid) {
                    for (stage, producer_slot, col, kind) in edges {
                        inputs.filter_edges.push(FilterEdge {
                            producer: stage,
                            producer_slot,
                            scan: inputs.scans,
                            column: col,
                            kind,
                        });
                    }
                }
                if let Some(edges) = self.composite_scan_edges.remove(&sid) {
                    for (stage, producer_slots, columns) in edges {
                        inputs.composite_filter_edges.push(CompositeFilterEdge {
                            producer: stage,
                            producer_slots,
                            scan: inputs.scans,
                            columns,
                        });
                    }
                }
                inputs.scans += 1;
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                on,
                filter,
                ..
            } if !build.local_ctes
                && ((on.is_empty() && filter.is_none())
                    || matches!(
                        join_type,
                        goose_ir::JoinType::Left
                            | goose_ir::JoinType::Single
                            | goose_ir::JoinType::LeftSemi
                            | goose_ir::JoinType::LeftAnti
                            | goose_ir::JoinType::LeftMark
                            | goose_ir::JoinType::LeftMarkIn
                    )
                    || Self::plan_contains_single_join(right)
                    || matches!(
                        left.as_ref(),
                        PhysicalPlan::Exchange { .. } | PhysicalPlan::CteRef { .. }
                    )
                    || self.plan_is_broadcast_input(right))
                && self.join_empty_side_needs_error_guard(
                    *join_type,
                    crate::engine::pipeline::decompose::JoinEmptySide::Left,
                    right,
                )
                && !self.plan_is_statically_non_empty(left, build.state.catalog)
                && self.plan_emits_stages(right) =>
            {
                let gate_stage = if matches!(left.as_ref(), PhysicalPlan::Exchange { .. })
                    || (self.active_gate.is_none()
                        && matches!(left.as_ref(), PhysicalPlan::CteRef { .. }))
                {
                    let before = inputs.data.len();
                    self.cut(left, inputs, keep, build)?;
                    (inputs.data.len() == before + 1).then(|| inputs.data[before])
                } else {
                    let left_part = match crate::planner::properties::delivered_distribution(left) {
                        crate::planner::properties::PhysicalLayout::Single
                        | crate::planner::properties::PhysicalLayout::Any => Partitioning::Single,
                        crate::planner::properties::PhysicalLayout::Broadcast => {
                            Partitioning::Broadcast
                        }
                        _ => crate::planner::hash_partitioning(left)
                            .unwrap_or(Partitioning::RoundRobin(build.workers)),
                    };
                    Some(self.emit(
                        left,
                        inputs,
                        EmitExchangeSpec {
                            extra: Some(left_part),
                            ..Default::default()
                        },
                        build,
                    )?)
                };
                if let Some(gate_stage) = gate_stage {
                    let stage_start = self.stages.len();
                    let prev_gate = self.active_gate;
                    self.active_gate = Some(gate_stage);
                    let res = self.cut(right, inputs, false, build);
                    self.active_gate = prev_gate;
                    res?;
                    if self.stages[stage_start..]
                        .iter()
                        .any(|s| s.gate_by == Some(gate_stage))
                    {
                        self.stages[gate_stage].is_gate = true;
                    }
                } else {
                    self.cut(right, inputs, false, build)?;
                }
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                on,
                filter,
                ..
            } if !build.local_ctes
                && (((on.is_empty() && filter.is_none())
                    && crate::engine::pipeline::decompose::empty_right_means_empty_output(
                        *join_type,
                    )
                    && self.plan_is_gateable_left(left))
                    || (self.join_empty_side_needs_error_guard(
                        *join_type,
                        crate::engine::pipeline::decompose::JoinEmptySide::Right,
                        left,
                    ) && (matches!(
                        join_type,
                        goose_ir::JoinType::Right | goose_ir::JoinType::RightSemi
                    ) || (on.is_empty() && filter.is_none())
                        || Self::plan_contains_single_join(left)
                        || matches!(
                            right.as_ref(),
                            PhysicalPlan::Exchange { .. } | PhysicalPlan::CteRef { .. }
                        ))))
                && !self.plan_is_statically_non_empty(right, build.state.catalog)
                && self.plan_emits_stages(left)
                && (matches!(
                    right.as_ref(),
                    PhysicalPlan::Exchange { .. } | PhysicalPlan::CteRef { .. }
                ) || matches!(
                    join_type,
                    goose_ir::JoinType::Right | goose_ir::JoinType::RightSemi
                ) || crate::planner::properties::delivered_distribution(right)
                    == crate::planner::properties::PhysicalLayout::Single) =>
            {
                let gate_stage = if matches!(right.as_ref(), PhysicalPlan::Exchange { .. })
                    || (self.active_gate.is_none()
                        && matches!(right.as_ref(), PhysicalPlan::CteRef { .. }))
                {
                    let before = inputs.data.len();
                    self.cut(right, inputs, false, build)?;
                    (inputs.data.len() == before + 1).then(|| inputs.data[before])
                } else {
                    let right_part = if matches!(
                        join_type,
                        goose_ir::JoinType::Right | goose_ir::JoinType::RightSemi
                    ) {
                        match crate::planner::properties::delivered_distribution(right) {
                            crate::planner::properties::PhysicalLayout::Single
                            | crate::planner::properties::PhysicalLayout::Any => {
                                Partitioning::Single
                            }
                            crate::planner::properties::PhysicalLayout::Broadcast => {
                                Partitioning::Broadcast
                            }
                            _ => crate::planner::hash_partitioning(right)
                                .unwrap_or(Partitioning::RoundRobin(build.workers)),
                        }
                    } else {
                        Partitioning::Broadcast
                    };
                    Some(self.emit(
                        right,
                        inputs,
                        EmitExchangeSpec {
                            extra: Some(right_part),
                            ..Default::default()
                        },
                        build,
                    )?)
                };
                if let Some(gate_stage) = gate_stage {
                    let stage_start = self.stages.len();
                    let prev_gate = self.active_gate;
                    self.active_gate = Some(gate_stage);
                    // Keep the entire gated `left` subtree behind a single gated exchange boundary
                    // so skipping `gate_stage` replaces `left` with `EmptyRelation` directly at
                    // this join rather than leaving inner keyed joins exposed in the un-gated
                    // consumer fragment.
                    let res = if matches!(
                        left.as_ref(),
                        PhysicalPlan::Exchange { .. } | PhysicalPlan::CteRef { .. }
                    ) {
                        self.cut(left, inputs, keep, build)
                    } else if on.is_empty() && filter.is_none() {
                        let left_part =
                            match crate::planner::properties::delivered_distribution(left) {
                                crate::planner::properties::PhysicalLayout::Single
                                | crate::planner::properties::PhysicalLayout::Any => {
                                    Partitioning::Single
                                }
                                _ => crate::planner::hash_partitioning(left)
                                    .unwrap_or(Partitioning::RoundRobin(build.workers)),
                            };
                        self.emit(
                            left,
                            inputs,
                            EmitExchangeSpec {
                                extra: Some(left_part),
                                ..Default::default()
                            },
                            build,
                        )
                        .map(|_| ())
                    } else {
                        self.cut(left, inputs, keep, build)
                    };
                    self.active_gate = prev_gate;
                    res?;
                    if self.stages[stage_start..]
                        .iter()
                        .any(|s| s.gate_by == Some(gate_stage))
                    {
                        self.stages[gate_stage].is_gate = true;
                    }
                } else {
                    self.cut(left, inputs, keep, build)?;
                }
            }
            PhysicalPlan::HashJoin { .. } if build.tcp.is_some() => {
                let tcp_env = build.tcp.expect("TCP graph");
                if let Some(mut stacked) =
                    super::super::stacked_witness::try_match_stacked_witness(node, tcp_env)?
                {
                    let producer = self.emit(
                        &mut stacked.candidate_plan,
                        inputs,
                        EmitExchangeSpec {
                            extra: stacked.candidate_partition,
                            key_slots: vec![FilterKeySpec {
                                slot: stacked.candidate_key_slot,
                                want_membership: true,
                            }],
                            ..Default::default()
                        },
                        build,
                    )?;
                    if let Some(id) =
                        super::super::stacked_witness::find_scan_id(&stacked.witness_exchange)
                    {
                        self.scan_edges.entry(id).or_default().push((
                            producer,
                            stacked.candidate_key_slot,
                            stacked.witness_scan_key_col,
                            FilterKind::Equality,
                        ));
                    }
                    self.emit(
                        &mut stacked.witness_exchange,
                        inputs,
                        EmitExchangeSpec::default(),
                        build,
                    )?;
                    *node = stacked
                        .finish
                        .build(stacked.candidate_plan, stacked.witness_exchange);
                    return Ok(());
                }
                let edge = super::super::stage_join::join_edge(
                    node,
                    keep,
                    &|spec| {
                        self.scan_edges
                            .contains_key(&super::super::stage_join::scan_id(spec))
                    },
                    tcp_env,
                );
                let witness = edge
                    .as_ref()
                    .filter(|edge| {
                        edge.from_left
                            && !edge.promote
                            && edge.observed_limit.is_none()
                            && edge.fallback.is_none()
                    })
                    .and_then(|_| crate::planner::WitnessSpec::sharded(node, build.state.catalog));
                let PhysicalPlan::HashJoin { left, right, .. } = node else {
                    unreachable!()
                };
                if let Some(edge) = edge {
                    let (producer, peer) = if edge.from_left {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    let stage = self.emit(
                        producer,
                        inputs,
                        EmitExchangeSpec {
                            extra: edge.partition,
                            key_slots: edge.keys,
                            observed_limit: edge.observed_limit,
                            ..Default::default()
                        },
                        build,
                    )?;
                    self.stages[stage].composite_key_slots = edge.composite_keys;
                    for target in edge.targets {
                        self.scan_edges.entry(target.scan_id).or_default().push((
                            stage,
                            target.producer_slot,
                            target.column,
                            target.kind,
                        ));
                    }
                    for target in edge.composite_targets {
                        self.composite_scan_edges
                            .entry(target.scan_id)
                            .or_default()
                            .push((stage, target.producer_slots, target.columns));
                    }
                    if edge.promote {
                        self.emit(
                            peer,
                            inputs,
                            EmitExchangeSpec {
                                extra: edge.peer_partition,
                                promote_from: Some(stage),
                                ..Default::default()
                            },
                            build,
                        )?;
                    } else if let Some(fallback) = edge.fallback {
                        let right = self.emit(peer, inputs, EmitExchangeSpec::default(), build)?;
                        let left = &mut self.stages[stage];
                        let route =
                            fallback.route(&mut left.plan, build.tcp.expect("TCP filter edge"));
                        if route.promote
                            || !route.keys.is_empty()
                            || !route.composite_keys.is_empty()
                        {
                            let mut ordinal = 0;
                            let mut filters = Vec::new();
                            let mut composite_filters = Vec::new();
                            left.plan.visit(&mut |p| {
                                if let PhysicalPlan::Scan { spec } = p {
                                    let id = super::super::stage_join::scan_id(spec);
                                    filters.extend(
                                        route.targets.iter().filter(|t| t.scan_id == id).map(|t| {
                                            FilterEdge {
                                                producer: right,
                                                producer_slot: t.producer_slot,
                                                scan: ordinal,
                                                column: t.column,
                                                kind: t.kind,
                                            }
                                        }),
                                    );
                                    composite_filters.extend(
                                        route
                                            .composite_targets
                                            .iter()
                                            .filter(|t| t.scan_id == id)
                                            .map(|t| CompositeFilterEdge {
                                                producer: right,
                                                producer_slots: t.producer_slots.clone(),
                                                scan: ordinal,
                                                columns: t.columns.clone(),
                                            }),
                                    );
                                    ordinal += 1;
                                }
                            });
                            left.on_decline = Some(Alternate {
                                build: right,
                                promote: route.promote,
                                keys: route.keys,
                                composite_keys: route.composite_keys,
                                filters,
                                composite_filters,
                            });
                        }
                    } else if let Some(witness) = witness {
                        let consumer =
                            self.emit(peer, inputs, EmitExchangeSpec::default(), build)?;
                        self.stages[consumer].witness =
                            Some((self.stages[stage].exchange, witness));
                    } else {
                        self.cut(peer, inputs, edge.keep_peer, build)?;
                    }
                } else {
                    let broadcast = matches!(
                        right.as_ref(),
                        PhysicalPlan::Exchange {
                            partitioning: Partitioning::Broadcast,
                            ..
                        }
                    );
                    self.cut(left, inputs, !broadcast || keep, build)?;
                    self.cut(right, inputs, !broadcast, build)?;
                }
            }
            node => {
                let keep = super::super::stage_join::child_keep(node, keep);
                let mut result = Ok(());
                node.for_each_child_mut(|child| {
                    if result.is_ok() {
                        result = self.cut(child, inputs, keep, build);
                    }
                });
                result?;
            }
        }
        Ok(())
    }

    #[stacksafe::stacksafe]
    fn emit(
        &mut self,
        node: &mut PhysicalPlan,
        parent: &mut Inputs,
        spec: EmitExchangeSpec,
        build: &Build<'_>,
    ) -> Result<usize, DistributedError> {
        let EmitExchangeSpec {
            extra,
            key_slots,
            observed_limit,
            promote_from,
            shared,
        } = spec;
        let implicit = extra.is_some();
        let (input, part) = if let Some(part) = extra {
            (&mut *node, part)
        } else {
            let PhysicalPlan::Exchange {
                input,
                partitioning,
            } = node
            else {
                return Err(DistributedError::internal("Missing producer exchange"));
            };
            (input.as_mut(), partitioning.clone())
        };
        let mut exchange = build.state.next_exchange.fetch_add(1, Ordering::Relaxed);
        if shared {
            exchange |= SHARED_EXCHANGE;
        }
        if matches!(part, Partitioning::Single) {
            build.state.single.lock().insert(exchange);
        } else if matches!(part, Partitioning::Broadcast) {
            build.state.replicated.lock().insert(exchange);
        }
        let source = build.state.source(exchange, input);
        let mut inputs = Inputs::default();
        let preserve_hash = shared && implicit && matches!(part, Partitioning::Hash(..));
        self.cut(input, &mut inputs, preserve_hash, build)?;
        let plan = input.take();
        if implicit {
            let sources = super::super::FragmentSources::inspect(&plan, build.state);
            if !sources.has_leaf && !sources.single && !sources.exchanges.is_empty() && {
                let rep = build.state.replicated.lock();
                sources.exchanges.iter().all(|id| rep.contains(id))
            } {
                build.state.single_reader_outputs.lock().insert(exchange);
            }
        }
        *node = source;
        let stage = self.stages.len();
        self.stages.push(StageSpec {
            witness: None,
            pipeline_source: None,
            pipeline: None,
            plan,
            partitioning: part,
            exchange,
            inputs,
            key_slots,
            composite_key_slots: Vec::new(),
            sort_sample_exprs: Vec::new(),
            track_null_key: false,
            observed_limit,
            promote_from,
            on_decline: None,
            gate_by: self.active_gate,
            is_gate: false,
        });
        parent.data.push(stage);
        Ok(stage)
    }

    fn plan_emits_stages(&self, plan: &PhysicalPlan) -> bool {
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

    fn plan_is_statically_non_empty(
        &self,
        mut plan: &PhysicalPlan,
        catalog: &crate::planner::cardinality::Catalog,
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
                    let sid = super::super::stage_join::scan_id(spec);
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

    fn plan_is_broadcast_input(&self, plan: &PhysicalPlan) -> bool {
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

    fn plan_has_permission_guard_resolved(
        &self,
        plan: &PhysicalPlan,
        allow_infallible_sibling: bool,
    ) -> bool {
        let resolve_cte = |id: u64| match self
            .definitions
            .get(goose_ir::strip_permission_cte_bit(id) as usize)
        {
            Some(Definition::Pending(def_plan)) => {
                Some(crate::engine::pipeline::decompose::ResolvedCteGuard::Plan(
                    std::sync::Arc::new(def_plan.clone()),
                ))
            }
            Some(Definition::Shared {
                has_permission_guard,
                ..
            }) => Some(crate::engine::pipeline::decompose::ResolvedCteGuard::Known(
                *has_permission_guard,
            )),
            _ => None,
        };
        let may_error_fn = |p: &PhysicalPlan| self.plan_may_error_resolved(p);
        crate::engine::pipeline::decompose::plan_has_external_permission_cte_guard_with(
            plan,
            allow_infallible_sibling,
            &resolve_cte,
            &may_error_fn,
        )
    }

    fn join_empty_side_needs_error_guard(
        &self,
        join_type: goose_ir::JoinType,
        empty_side: crate::engine::pipeline::decompose::JoinEmptySide,
        skipped_plan: &PhysicalPlan,
    ) -> bool {
        let resolve_cte = |id: u64| match self
            .definitions
            .get(goose_ir::strip_permission_cte_bit(id) as usize)
        {
            Some(Definition::Pending(def_plan)) => {
                Some(crate::engine::pipeline::decompose::ResolvedCteGuard::Plan(
                    std::sync::Arc::new(def_plan.clone()),
                ))
            }
            Some(Definition::Shared {
                has_permission_guard,
                ..
            }) => Some(crate::engine::pipeline::decompose::ResolvedCteGuard::Known(
                *has_permission_guard,
            )),
            _ => None,
        };
        let may_error_fn = |p: &PhysicalPlan| self.plan_may_error_resolved(p);
        crate::engine::pipeline::decompose::join_empty_side_needs_error_guard_for_fallible_with(
            join_type,
            empty_side,
            skipped_plan,
            may_error_fn(skipped_plan),
            &resolve_cte,
            &may_error_fn,
        )
    }

    fn plan_may_error_resolved(&self, plan: &PhysicalPlan) -> bool {
        fn check(
            plan: &PhysicalPlan,
            defs: &[Definition],
            stages: &[StageSpec],
            visited: &mut HashSet<usize>,
        ) -> bool {
            if crate::engine::pipeline::decompose::plan_may_error(plan) {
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
                            || crate::engine::pipeline::decompose::plan_may_error(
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

    fn plan_is_gateable_left(&self, plan: &PhysicalPlan) -> bool {
        fn check(
            plan: &PhysicalPlan,
            defs: &[Definition],
            stages: &[StageSpec],
            visited: &mut HashSet<usize>,
        ) -> bool {
            if crate::engine::pipeline::decompose::plan_may_error(plan)
                || crate::engine::pipeline::decompose::plan_is_volatile_or_oneshot(plan)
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
                            || crate::engine::pipeline::decompose::plan_may_error(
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

    fn clear_incompatible_gates(&mut self, stage_idx: usize) {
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

    fn stage_depends_on(&self, start: usize, target: usize) -> bool {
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

    fn ensure_single_gate_signal(&mut self, gate: usize, build: &Build<'_>) -> usize {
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

    fn make_disjunctive_gate(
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
    fn apply_disjunctive_gate(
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

    fn promote_pending_shared_exchanges(
        &mut self,
        root: &mut PhysicalPlan,
        state: &StageExchanges<'_>,
    ) {
        let to_promote: HashSet<u64> = std::mem::take(&mut self.pending_shared_exchanges)
            .into_iter()
            .filter(|&eid| eid & SHARED_EXCHANGE == 0)
            .collect();
        if to_promote.is_empty() {
            return;
        }
        fn rewrite_plan(plan: &mut PhysicalPlan, to_promote: &HashSet<u64>) {
            if let PhysicalPlan::ExchangeSource { exchange_id, .. } = plan
                && to_promote.contains(exchange_id)
            {
                *exchange_id |= SHARED_EXCHANGE;
            }
            plan.for_each_child_mut(|child| rewrite_plan(child, to_promote));
        }
        rewrite_plan(root, &to_promote);
        for stage in &mut self.stages {
            if to_promote.contains(&stage.exchange) {
                stage.exchange |= SHARED_EXCHANGE;
            }
            if let Some((eid, _)) = &mut stage.witness
                && to_promote.contains(eid)
            {
                *eid |= SHARED_EXCHANGE;
            }
            rewrite_plan(&mut stage.plan, &to_promote);
        }
        for set in [
            &state.single,
            &state.replicated,
            &state.single_reader_outputs,
        ] {
            let mut guard = set.lock();
            for &eid in &to_promote {
                if guard.remove(&eid) {
                    guard.insert(eid | SHARED_EXCHANGE);
                }
            }
        }
    }

    /// Reorders `self.stages` into topological order (`dep < i`) after inserting a disjunctive
    /// gate whose producers were emitted after an earlier shared CTE stage.
    fn topological_sort(&mut self, root_inputs: &mut Inputs) -> Result<(), DistributedError> {
        let n = self.stages.len();
        let mut indegree = vec![0usize; n];
        let mut adj = vec![Vec::<usize>::new(); n];
        for (i, stage) in self.stages.iter().enumerate() {
            let mut deps = stage.inputs.data.clone();
            deps.extend(stage.inputs.filter_edges.iter().map(|e| e.producer));
            deps.extend(
                stage
                    .inputs
                    .composite_filter_edges
                    .iter()
                    .map(|e| e.producer),
            );
            deps.extend(stage.promote_from);
            deps.extend(stage.gate_by);
            deps.sort_unstable();
            deps.dedup();
            indegree[i] = deps.len();
            for dep in deps {
                adj[dep].push(i);
            }
        }
        let mut ready = std::collections::BinaryHeap::new();
        for (i, &deg) in indegree.iter().enumerate() {
            if deg == 0 {
                ready.push(std::cmp::Reverse(i));
            }
        }
        let mut order = Vec::with_capacity(n);
        while let Some(std::cmp::Reverse(u)) = ready.pop() {
            order.push(u);
            for &v in &adj[u] {
                indegree[v] -= 1;
                if indegree[v] == 0 {
                    ready.push(std::cmp::Reverse(v));
                }
            }
        }
        if order.len() != n {
            return Err(DistributedError::internal(
                "Cycle introduced while ordering disjunctive stage gates",
            ));
        }
        let mut remap = vec![0usize; n];
        for (new_idx, &old_idx) in order.iter().enumerate() {
            remap[old_idx] = new_idx;
        }
        let mut old_stages: Vec<Option<StageSpec>> = std::mem::take(&mut self.stages)
            .into_iter()
            .map(Some)
            .collect();
        let remap_inputs = |inp: &mut Inputs| {
            for d in &mut inp.data {
                *d = remap[*d];
            }
            for e in &mut inp.filter_edges {
                e.producer = remap[e.producer];
            }
            for e in &mut inp.composite_filter_edges {
                e.producer = remap[e.producer];
            }
        };
        let mut new_stages = Vec::with_capacity(n);
        for old_idx in order {
            let mut stage = old_stages[old_idx].take().expect("unique stage index");
            remap_inputs(&mut stage.inputs);
            if let Some(p) = &mut stage.promote_from {
                *p = remap[*p];
            }
            if let Some(alt) = &mut stage.on_decline {
                alt.build = remap[alt.build];
                for e in &mut alt.filters {
                    e.producer = remap[e.producer];
                }
                for e in &mut alt.composite_filters {
                    e.producer = remap[e.producer];
                }
            }
            if let Some(g) = &mut stage.gate_by {
                *g = remap[*g];
            }
            if let Some(ps) = &mut stage.pipeline_source {
                *ps = remap[*ps];
            }
            new_stages.push(stage);
        }
        remap_inputs(root_inputs);
        self.stages = new_stages;
        self.needs_topo_sort = false;
        Ok(())
    }

    /// Returns `true` when `ancestor` lies on `node`'s `gate_by` ancestor chain (including `node`).
    fn is_gate_ancestor(&self, ancestor: usize, mut node: Option<usize>) -> bool {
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
    fn common_gate_ancestor(&self, a: Option<usize>, b: Option<usize>) -> Option<usize> {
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
    fn plan_contains_single_join(plan: &PhysicalPlan) -> bool {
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

    /// Marks every hash-partitioned producer stage that feeds the right side of an
    /// uncorrelated single-key `LeftMarkIn` join so producers track NULL membership keys
    /// and finish before any consumer stage runs.
    fn mark_membership_null_tracking(&mut self, root: &PhysicalPlan) {
        let mut tracked_exchanges = Vec::new();
        let mut collect = |plan: &PhysicalPlan| {
            plan.visit(&mut |node| {
                if let PhysicalPlan::HashJoin {
                    join_type,
                    on,
                    filter,
                    null_equals_null,
                    right,
                    ..
                } = node
                    && crate::planner::can_partition_uncorrelated_mark_in(
                        *join_type,
                        on,
                        filter.as_ref(),
                        null_equals_null,
                    )
                    && let PhysicalPlan::ExchangeSource { exchange_id, .. } = right.as_ref()
                {
                    tracked_exchanges.push(*exchange_id);
                }
            });
        };
        collect(root);
        for stage in &self.stages {
            collect(&stage.plan);
        }
        for stage in &mut self.stages {
            if matches!(stage.partitioning, Partitioning::Hash(..))
                && tracked_exchanges.contains(&stage.exchange)
            {
                stage.track_null_key = true;
            }
        }
    }

    pub(in super::super) fn resolve(
        plan: &mut PhysicalPlan,
        workers: usize,
        state: &StageExchanges<'_>,
        layouts: &super::super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning, bool) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        state.check_aborted()?;
        let (graph, inputs) = Self::compile(
            plan,
            Build {
                state,
                workers,
                tcp: None,
                local_ctes: workers == 1,
            },
        )?;
        let inline: HashMap<u64, usize> = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| stage.gate_by.is_some())
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let outputs = graph.run(
            state,
            &inline,
            MAX_CONCURRENT_STAGES,
            &|_, _| true,
            &|mut stage, _, _| {
                crate::planner::build_side::prepare(&mut stage.plan, state.catalog);
                let single_reader = state.single_reader_outputs.lock().contains(&stage.exchange);
                layouts.check_fragment(
                    &mut stage.plan,
                    if single_reader { 1 } else { workers },
                    state,
                    &mut |p, id, part, track_null_key| run(p, id, part, track_null_key),
                )?;
                layouts.publish(stage.exchange, &stage.partitioning, &stage.plan);
                run(
                    &stage.plan,
                    stage.exchange,
                    stage.partitioning,
                    stage.track_null_key,
                )?;
                Ok(Output::Materialized)
            },
            &|| {},
        )?;
        inputs.prepare(plan, &outputs, &inline, state.catalog);
        layouts.check_fragment(plan, workers, state, &mut |p, id, part, track_null_key| {
            run(p, id, part, track_null_key)
        })?;
        Ok(())
    }

    // A pipelined consumer must drain its sole live edge; filter publication,
    // shared CTEs and promotion decisions all require a completed producer.
    // Supports both single-input unary stages and multi-input HashJoin stages where all build
    // inputs materialize as a Build-Barrier and the sole probe edge streams live (Pipelined-Probe).
    fn pipeline_source(
        &self,
        inputs: &Inputs,
        mut plan: &PhysicalPlan,
        allow_gather_limit: bool,
    ) -> Option<(usize, bool)> {
        if inputs.data.is_empty() {
            return None;
        }
        let mut saw_join = false;
        let mut build_eids: Vec<u64> = Vec::new();
        let gather_limit = allow_gather_limit
            && inputs.data.len() == 1
            && matches!(
                self.stages[inputs.data[0]].partitioning,
                Partitioning::Single
            )
            && matches!(plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        while !matches!(plan, PhysicalPlan::ExchangeSource { .. }) {
            if matches!(plan, PhysicalPlan::Limit { .. }) && !gather_limit {
                return None;
            }
            if let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                build_side,
                ..
            } = plan
            {
                saw_join = true;
                let (probe, build) = match build_side {
                    crate::planner::BuildSide::Right => (left.as_ref(), right.as_ref()),
                    crate::planner::BuildSide::Left(_) => (right.as_ref(), left.as_ref()),
                };
                // A build side that emits unmatched rows cannot be broadcast-replicated across
                // pipelined probe workers without duplicating unmatched build output.
                let build_emits_unmatched = match build_side {
                    crate::planner::BuildSide::Right => {
                        crate::operators::hash_join::emits_build_after_probe(*join_type)
                    }
                    crate::planner::BuildSide::Left(_) => matches!(
                        join_type,
                        goose_ir::JoinType::Left
                            | goose_ir::JoinType::Full
                            | goose_ir::JoinType::LeftSemi
                            | goose_ir::JoinType::LeftAnti
                            | goose_ir::JoinType::LeftMarkIn
                    ),
                };
                let mut has_bcast_build = false;
                build.visit(&mut |n| {
                    if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n {
                        build_eids.push(*exchange_id);
                        if self.stages.iter().any(|s| {
                            s.exchange == *exchange_id
                                && matches!(s.partitioning, Partitioning::Broadcast)
                        }) {
                            has_bcast_build = true;
                        }
                    }
                });
                if build_emits_unmatched && has_bcast_build {
                    return None;
                }
                plan = probe;
                continue;
            }
            plan = plan.unary_input()?;
        }
        let PhysicalPlan::ExchangeSource {
            exchange_id: probe_eid,
            ..
        } = plan
        else {
            return None;
        };
        if build_eids.contains(probe_eid) {
            return None;
        }
        let matching: Vec<usize> = inputs
            .data
            .iter()
            .copied()
            .filter(|&idx| self.stages[idx].exchange == *probe_eid)
            .collect();
        if matching.len() != 1 {
            return None;
        }
        let source = matching[0];
        let stage = &self.stages[source];
        if matches!(stage.partitioning, Partitioning::Broadcast)
            || inputs.filter_edges.iter().any(|e| e.producer == source)
            || inputs
                .composite_filter_edges
                .iter()
                .any(|e| e.producer == source)
        {
            return None;
        }
        if !saw_join {
            // Unary consumer must have no extra data inputs or scan filter edges.
            if inputs.data.len() != 1
                || !inputs.filter_edges.is_empty()
                || !inputs.composite_filter_edges.is_empty()
            {
                return None;
            }
            return Some((source, false));
        }
        // Build-Barrier + Pipelined-Probe: every non-probe input must be a materialized build
        // exchange (Broadcast or co-partitioned Hash) and probe must not be a Single gather when
        // hash-partitioned builds are present.
        let mut has_hash_build = false;
        for &dep in &inputs.data {
            if dep == source {
                continue;
            }
            let dep_stage = &self.stages[dep];
            if !build_eids.contains(&dep_stage.exchange) {
                return None;
            }
            match dep_stage.partitioning {
                Partitioning::Broadcast => {}
                Partitioning::Hash(..) => has_hash_build = true,
                _ => return None,
            }
        }
        if has_hash_build && !matches!(stage.partitioning, Partitioning::Hash(..)) {
            return None;
        }
        Some((source, true))
    }

    pub fn pipeline_candidates(&self) -> Vec<bool> {
        let mut available: Vec<_> = self.stages.iter().map(StageSpec::can_pipeline).collect();
        // A broadcast source must survive promotion. A declined producer's
        // alternate build can also acquire a key slot and must publish a summary.
        for stage in &self.stages {
            for source in stage
                .promote_from
                .into_iter()
                .chain(stage.on_decline.as_ref().map(|a| a.build))
            {
                available[source] = false;
            }
        }
        available
    }

    pub(in super::super) fn resolve_tcp(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        overlap: bool,
    ) -> Result<ResolvedRoot, DistributedError> {
        env.stages.check_aborted()?;
        let mut root = plan.clone();
        let (mut graph, inputs) = Self::compile_tcp(&mut root, env)?;
        let single_reader_exchanges = env.stages.single_reader_outputs.lock().clone();
        // Identify root `Exchange(Single) -> Sort` (without an enclosing `Limit` or `Sink`)
        // eligible for sampled range-partitioned parallel global sorting. Rewrite the upstream
        // stage to keep worker-local shards while reservoir-sampling sort keys.
        let parallel_sort = detect_and_prepare_parallel_global_sort(
            &root,
            &inputs,
            &mut graph,
            env.worker_addrs.len(),
            &single_reader_exchanges,
        );
        // A single root cursor can stop its producer as soon as the global
        // LIMIT is satisfied. Other shortcuts lack a stage-wide completion signal.
        let mut pipelines = std::collections::HashSet::new();
        if overlap {
            let mut read_only = true;
            plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
            let discover = env.roster.discovers_members();
            let auto = env.config.stage_execution_mode == goose_ir::StageExecutionMode::Auto;
            let stage_mem_limit = effective_stage_memory_limit(
                env.effective_worker_memory_limit_bytes(),
                env.config.remote_stage_memory_limit_bytes,
            );
            let cluster_workers = env.worker_addrs.len().max(1);
            let mut stage_estimates = Vec::new();
            let mut stage_workers = Vec::new();
            let mut root_est = StageMemoryEstimate::default();
            let mut root_workers = cluster_workers;
            let mut materialized_barriers = vec![false; graph.stages.len()];
            let mut auto_barriers = 0u64;
            if auto {
                let mut exchange_info = HashMap::with_capacity(graph.stages.len());
                stage_estimates.reserve(graph.stages.len());
                stage_workers.reserve(graph.stages.len());
                for stage in &graph.stages {
                    let w = stage_active_workers(&stage.inputs, &graph.stages, cluster_workers);
                    let est =
                        estimate_plan_memory(&stage.plan, w, env.stages.catalog, &exchange_info);
                    exchange_info.insert(stage.exchange, (est, stage.partitioning.clone()));
                    stage_workers.push(w);
                    stage_estimates.push(est);
                }
                root_workers = stage_active_workers(&inputs, &graph.stages, cluster_workers);
                root_est =
                    estimate_plan_memory(&root, root_workers, env.stages.catalog, &exchange_info);
            }
            let root_allowed = !discover || (read_only && graph.stages.len() == 1);
            let mut available = graph.pipeline_candidates();
            let mut protected_source = vec![false; graph.stages.len()];
            // Single-reader stages execute on one worker and must stay materialized rather than
            // entering multi-worker pipelined overlap (either as producer or consumer).
            for (idx, stage) in graph.stages.iter().enumerate() {
                if single_reader_exchanges.contains(&stage.exchange) {
                    available[idx] = false;
                    protected_source[idx] = true;
                }
            }
            for stage in &graph.stages {
                for src in stage
                    .promote_from
                    .into_iter()
                    .chain(stage.on_decline.as_ref().map(|a| a.build))
                    .chain(stage.inputs.filter_edges.iter().map(|e| e.producer))
                    .chain(
                        stage
                            .inputs
                            .composite_filter_edges
                            .iter()
                            .map(|e| e.producer),
                    )
                {
                    protected_source[src] = true;
                }
            }
            for src in inputs
                .filter_edges
                .iter()
                .map(|e| e.producer)
                .chain(inputs.composite_filter_edges.iter().map(|e| e.producer))
            {
                protected_source[src] = true;
            }
            let mut paired_probe = vec![false; graph.stages.len()];
            let can_use_source = |stages: &[StageSpec],
                                  source: usize,
                                  is_join_probe: bool,
                                  cons_inputs: &Inputs,
                                  avail: &[bool],
                                  paired: &[bool]|
             -> bool {
                if paired[source] || protected_source[source] {
                    return false;
                }
                if avail[source] {
                    return true;
                }
                is_join_probe && stages[source].can_pipeline_probe_for(cons_inputs)
            };
            let should_materialize_join_probe =
                |stages: &[StageSpec], source: usize, cons_inputs: &Inputs| -> bool {
                    if !auto || !env.config.aqe_enabled {
                        return false;
                    }
                    let has_hash_build = cons_inputs.data.iter().any(|&dep| {
                        dep != source && matches!(stages[dep].partitioning, Partitioning::Hash(..))
                    });
                    if !has_hash_build {
                        return false;
                    }
                    env.config.aqe_swap_build_ratio > 0 || env.config.aqe_skew_factor > 0
                };
            let mut root_source = root_allowed
                .then(|| graph.pipeline_source(&inputs, &root, env.output.is_some()))
                .flatten()
                .filter(|&(source, is_join)| {
                    can_use_source(
                        &graph.stages,
                        source,
                        is_join,
                        &inputs,
                        &available,
                        &paired_probe,
                    )
                });
            let root_first = !auto || matches!(root, PhysicalPlan::Limit { .. });
            if let Some((source, is_join)) = root_source.filter(|_| root_first) {
                root_source = None;
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    materialized_barriers[source] = true;
                    auto_barriers += 1;
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            // Reserve disjoint adjacent pairs. Auto keeps a committed output at the
            // end of each fully draining interior consumer. Its live input is never
            // replayed independently; prior to publication the query can restart.
            for offset in 0..graph.stages.len() {
                // Drain the upstream barrier first in Auto: a grouped exchange
                // can be large even when a later gather has only scalar states.
                let i = if auto {
                    offset
                } else {
                    graph.stages.len() - 1 - offset
                };
                let stage = &graph.stages[i];
                if !available[i] || (auto && (!read_only || !drains_barrier(&stage.plan))) {
                    continue;
                }
                let Some((source, is_join)) =
                    graph.pipeline_source(&stage.inputs, &stage.plan, false)
                else {
                    continue;
                };
                if can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &stage.inputs,
                    &available,
                    &paired_probe,
                ) {
                    if auto
                        && (auto_should_materialize_pipeline_edge(
                            stage_estimates[source],
                            &graph.stages[source].partitioning,
                            stage_estimates[i],
                            &graph.stages[i].plan,
                            stage_workers[i],
                            stage_mem_limit,
                            env.config.aqe_enabled,
                        ) || (is_join
                            && should_materialize_join_probe(&graph.stages, source, &stage.inputs)))
                    {
                        if !materialized_barriers[source] {
                            materialized_barriers[source] = true;
                            auto_barriers += 1;
                        }
                        continue;
                    }
                    available[i] = false;
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                    graph.stages[i].pipeline_source = Some(source);
                }
            }
            if let Some((source, is_join)) = root_source.filter(|&(source, is_join)| {
                can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &inputs,
                    &available,
                    &paired_probe,
                )
            }) {
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    if !materialized_barriers[source] {
                        materialized_barriers[source] = true;
                        auto_barriers += 1;
                    }
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            if auto && env.config.aqe_enabled && auto_barriers > 0 {
                env.stages.aqe.lock().auto_materialization_barriers += auto_barriers;
            }
            if read_only && auto && !pipelines.is_empty() {
                // Mark the execution before dispatching even an independent sibling.
                (env.mark_live_query)();
            }
        }
        let layouts = super::super::stage_layout::Layouts::new(
            env.config.dispatch_observer.clone(),
            env.job_id,
        );
        let ids: Vec<_> = graph.stages.iter().map(|stage| stage.exchange).collect();
        let inline = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| {
                stage.promote_from.is_some()
                    || stage.on_decline.as_ref().is_some_and(|f| f.promote)
                    || stage.gate_by.is_some()
            })
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let worker_cores = env
            .config
            .distributed_worker_cores
            .unwrap_or(env.config.num_drivers);
        let max_heavy = max_heavy_concurrent_stages(worker_cores);
        let outputs = graph.run(
            env.stages,
            &inline,
            max_heavy,
            &|stage, outputs| {
                let Some(limit) = stage.observed_limit else {
                    return true;
                };
                // Both guards observe committed dependencies before dispatch. If
                // declined, a peer waiting solely for this filter is immediately ready.
                let rows = match &stage.plan {
                    PhysicalPlan::Scan { spec } => {
                        let mut scan = spec.clone();
                        let domains = stage
                            .inputs
                            .filter_edges
                            .iter()
                            .filter_map(|edge| match &outputs[edge.producer] {
                                Output::Filters(domains, _) => domains
                                    .iter()
                                    .find(|(slot, _)| *slot == edge.producer_slot)
                                    .map(|(_, domain)| {
                                        let _ = domain.attach_kind(
                                            &mut scan,
                                            edge.column,
                                            edge.kind,
                                            env.stages.catalog,
                                        );
                                        domain
                                    }),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        super::super::join_filter::applied_scan_rows(
                            &scan,
                            env.stages.catalog,
                            domains.into_iter(),
                        )
                    }
                    PhysicalPlan::HashJoin {
                        left,
                        right,
                        join_type,
                        ..
                    } => match if *join_type == goose_ir::JoinType::LeftSemi {
                        right
                    } else {
                        left
                    }
                    .as_ref()
                    {
                        PhysicalPlan::ExchangeSource { exchange_id, .. }
                            if !inline
                                .get(exchange_id)
                                .is_some_and(|&i| matches!(outputs[i], Output::Inline(..))) =>
                        {
                            env.stages
                                .completed_exchanges
                                .lock()
                                .get(exchange_id)
                                .map(|ce| ce.total_rows as f64)
                        }
                        _ => None,
                    },
                    _ => None,
                };
                rows.is_some_and(|rows| rows < limit)
            },
            &|stage, enabled, scan_blooms| {
                let mut plan = stage.plan;
                if let Some((producer, witness)) = stage.witness {
                    // Retain the ordinary streaming join under a small configured
                    // pool or for a large committed candidate. Only key membership
                    // reaches each witness shard; candidate payloads stay owned.
                    let budget = env
                        .config
                        .memory_limit_bytes
                        .map_or(u64::MAX, |b| (b / 8) as u64)
                        .min(env.config.aqe_broadcast_join_threshold_bytes)
                        .min(16 << 20);
                    let admitted = env
                        .stages
                        .completed_exchanges
                        .lock()
                        .get(&producer)
                        .is_some_and(|ce| {
                            budget > 0
                                && ce.is_hash()
                                && !ce.is_broadcast()
                                && ce.total_bytes <= budget
                        });
                    if admitted {
                        plan = witness
                            .summarize(plan)
                            .map_err(|e| DistributedError::new(e.code, e.message.clone()))?;
                    }
                }
                let promoted = if let Some(i) = stage.promote_from {
                    let eid = ids[i];
                    let limit = goose_ir::stats::effective_broadcast_threshold(
                        env.config.aqe_broadcast_join_threshold_bytes,
                        env.effective_worker_memory_limit_bytes(),
                        env.worker_addrs.len(),
                    )
                    .min(env.replication_budget());
                    let small = if limit > 0 {
                        let completed = env.stages.completed_exchanges.lock();
                        completed.get(&eid).is_some_and(|ce| {
                            let build_est =
                                goose_ir::stats::hash_table_bytes(ce.total_bytes, ce.total_rows);
                            let probe_bytes = crate::planner::cardinality::estimated_filter_rows(
                                &plan,
                                env.stages.catalog,
                            )
                            .map(|rows| {
                                goose_ir::stats::estimated_bytes(
                                    rows,
                                    plan.schema().nominal_row_bytes(),
                                )
                            })
                            .or_else(|| {
                                let exchange_info: HashMap<
                                    u64,
                                    (StageMemoryEstimate, Partitioning),
                                > = completed
                                    .iter()
                                    .map(|(&id, stats)| {
                                        (
                                            id,
                                            (
                                                StageMemoryEstimate {
                                                    stateful_bytes_per_worker: 0,
                                                    output_rows: Some(stats.total_rows as f64),
                                                    output_bytes: Some(stats.total_bytes),
                                                    has_stateful_op: false,
                                                    low_confidence: false,
                                                },
                                                Partitioning::Single,
                                            ),
                                        )
                                    })
                                    .collect();
                                estimate_plan_memory(
                                    &plan,
                                    env.worker_addrs.len(),
                                    env.stages.catalog,
                                    &exchange_info,
                                )
                                .output_bytes
                            });
                            build_est <= limit
                                && aqe_broadcast_worthwhile(
                                    env.config.cost_profile.exchange_weights(),
                                    ce.total_bytes,
                                    build_est,
                                    limit,
                                    env.worker_addrs.len(),
                                    probe_bytes,
                                )
                        })
                    } else {
                        false
                    };
                    if small {
                        super::super::aqe::promote_exchange_to_broadcast(eid, env)?;
                        env.stages.replicated.lock().insert(eid);
                        layouts.promoted(eid);
                        env.stages.aqe.lock().broadcast_promotions += 1;
                    } else {
                        env.stages.aqe.lock().broadcast_declines += 1;
                    }
                    small
                } else {
                    false
                };
                if promoted {
                    return Ok(Output::Inline(plan, scan_blooms));
                }
                let mut pipeline = stage.pipeline;
                let single_reader = env
                    .stages
                    .single_reader_outputs
                    .lock()
                    .contains(&stage.exchange);
                if !single_reader {
                    layouts.check(&mut plan, &mut pipeline, env)?;
                }
                layouts.publish(stage.exchange, &stage.partitioning, &plan);
                if pipelines.contains(&stage.exchange) {
                    return Ok(Output::Pipeline(PipelineEdge {
                        plan,
                        partition: stage.partitioning,
                        exchange: stage.exchange,
                        scan_blooms,
                    }));
                }
                let filter_keys: Vec<(u32, bool)> = if enabled {
                    stage
                        .key_slots
                        .iter()
                        .map(|k| (k.slot, k.want_membership))
                        .collect()
                } else {
                    Vec::new()
                };
                let composite_keys: Vec<Vec<u32>> = if enabled {
                    stage.composite_key_slots
                } else {
                    Vec::new()
                };
                let (keys, composites) = Coordinator::run_and_record_exchange(
                    &plan,
                    super::super::coordinator::ExchangeRunSpec {
                        eid: stage.exchange,
                        part: stage.partitioning,
                        filter_keys: &filter_keys,
                        composite_keys: &composite_keys,
                        sort_sample_exprs: &stage.sort_sample_exprs,
                        track_null_key: stage.track_null_key,
                    },
                    pipeline,
                    &scan_blooms,
                    env,
                )?;
                Ok(if !filter_keys.is_empty() || !composite_keys.is_empty() {
                    Output::Filters(
                        keys.into_iter().map(|(s, k)| (s, k.into())).collect(),
                        composites.into_iter().map(|(s, k)| (s, k.into())).collect(),
                    )
                } else {
                    Output::Materialized
                })
            },
            &|| {
                super::super::broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
                env.roster.abandon_stages();
            },
        )?;
        let scan_blooms = inputs.prepare(&mut root, &outputs, &inline, env.stages.catalog);
        let mut pipeline = outputs.into_iter().find_map(|out| match out {
            Output::Pipeline(edge) => Some(edge),
            _ => None,
        });
        layouts.check(&mut root, &mut pipeline, env)?;
        Ok(ResolvedRoot {
            plan: root,
            pipeline,
            scan_blooms,
            parallel_sort,
        })
    }
}

fn detect_and_prepare_parallel_global_sort(
    root: &PhysicalPlan,
    root_inputs: &Inputs,
    graph: &mut StageDag,
    cluster_workers: usize,
    single_reader_exchanges: &HashSet<u64>,
) -> Option<ParallelGlobalSortSpec> {
    if cluster_workers <= 1 {
        return None;
    }
    let sort_node = match root {
        PhysicalPlan::Sort { .. } => root,
        PhysicalPlan::Project { input, .. }
            if matches!(input.as_ref(), PhysicalPlan::Sort { .. }) =>
        {
            input.as_ref()
        }
        _ => return None,
    };
    let PhysicalPlan::Sort { input, exprs } = sort_node else {
        return None;
    };
    if exprs.is_empty()
        || exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS
        || !exprs.iter().all(|e| e.expr.is_infallible())
    {
        return None;
    }
    let PhysicalPlan::ExchangeSource {
        exchange_id: upstream_eid,
        schema: upstream_schema,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if *upstream_eid & SHARED_EXCHANGE != 0 || single_reader_exchanges.contains(upstream_eid) {
        return None;
    }
    let mut root_refs = 0usize;
    root.visit(&mut |n| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
            && *exchange_id == *upstream_eid
        {
            root_refs += 1;
        }
    });
    if root_refs != 1 || root_inputs.data.len() != 1 {
        return None;
    }
    let stage_idx = root_inputs.data[0];
    let stage = graph.stages.get(stage_idx)?;
    if stage.exchange != *upstream_eid
        || !matches!(stage.partitioning, Partitioning::Single)
        || stage.promote_from.is_some()
        || stage.on_decline.is_some()
        || stage.gate_by.is_some()
        || stage.is_gate
        || !stage.key_slots.is_empty()
        || !stage.composite_key_slots.is_empty()
        || stage.track_null_key
        || matches!(
            stage.plan,
            PhysicalPlan::Values { .. } | PhysicalPlan::OrderedProducer { .. }
        )
    {
        return None;
    }
    // Verify no other stage in the DAG consumes `stage_idx`.
    let consumed_elsewhere = graph.stages.iter().enumerate().any(|(i, s)| {
        i != stage_idx
            && (s.inputs.data.contains(&stage_idx)
                || s.promote_from == Some(stage_idx)
                || s.inputs
                    .filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx)
                || s.inputs
                    .composite_filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx))
    });
    if consumed_elsewhere {
        return None;
    }
    // Only parallelize when the upstream stage itself executes across multiple workers.
    if stage_active_workers(&stage.inputs, &graph.stages, cluster_workers) <= 1 {
        return None;
    }
    let stage_mut = &mut graph.stages[stage_idx];
    stage_mut.partitioning = Partitioning::RoundRobin(cluster_workers);
    stage_mut.sort_sample_exprs = exprs.clone();
    Some(ParallelGlobalSortSpec {
        upstream_eid: *upstream_eid,
        upstream_schema: upstream_schema.clone(),
        sort_exprs: exprs.clone(),
    })
}
