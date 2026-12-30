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

mod gating;
mod resolve;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::Ordering;

use goose_exec::planner::PhysicalCteDef;
use goose_exec::planner::PhysicalPlan;
use goose_ir::Partitioning;

use crate::DistributedError;
use crate::cluster::SHARED_EXCHANGE;
use crate::cluster::StageExchanges;
use crate::cluster::TcpExecEnv;
use crate::cluster::join_filter::FilterKind;
use crate::cluster::stage_dag::Alternate;
use crate::cluster::stage_dag::Build;
use crate::cluster::stage_dag::CompositeFilterEdge;
use crate::cluster::stage_dag::Definition;
use crate::cluster::stage_dag::EmitExchangeSpec;
use crate::cluster::stage_dag::FilterEdge;
use crate::cluster::stage_dag::Inputs;
use crate::cluster::stage_dag::StageDag;
use crate::cluster::stage_dag::StageSpec;
use crate::cluster::stage_join::FilterKeySpec;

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
            crate::cluster::align_single_join_inputs(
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
                                    goose_exec::planner::hash_partitioning(node)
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
                    && !goose_exec::engine::pipeline::decompose::plan_is_volatile_or_oneshot(
                        &plan,
                    ))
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
                        goose_exec::planner::hash_partitioning(node)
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
                let sid = crate::cluster::stage_join::scan_id(spec);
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
                    goose_exec::engine::pipeline::decompose::JoinEmptySide::Left,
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
                    let left_part =
                        match goose_exec::planner::properties::delivered_distribution(left) {
                            goose_exec::planner::properties::PhysicalLayout::Single
                            | goose_exec::planner::properties::PhysicalLayout::Any => {
                                Partitioning::Single
                            }
                            goose_exec::planner::properties::PhysicalLayout::Broadcast => {
                                Partitioning::Broadcast
                            }
                            _ => goose_exec::planner::hash_partitioning(left)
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
                    && goose_exec::engine::pipeline::decompose::empty_right_means_empty_output(
                        *join_type,
                    ) && self.plan_is_gateable_left(left))
                    || (self.join_empty_side_needs_error_guard(
                        *join_type,
                        goose_exec::engine::pipeline::decompose::JoinEmptySide::Right,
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
                ) || goose_exec::planner::properties::delivered_distribution(right)
                    == goose_exec::planner::properties::PhysicalLayout::Single) =>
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
                        match goose_exec::planner::properties::delivered_distribution(right) {
                            goose_exec::planner::properties::PhysicalLayout::Single
                            | goose_exec::planner::properties::PhysicalLayout::Any => {
                                Partitioning::Single
                            }
                            goose_exec::planner::properties::PhysicalLayout::Broadcast => {
                                Partitioning::Broadcast
                            }
                            _ => goose_exec::planner::hash_partitioning(right)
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
                            match goose_exec::planner::properties::delivered_distribution(left) {
                                goose_exec::planner::properties::PhysicalLayout::Single
                                | goose_exec::planner::properties::PhysicalLayout::Any => {
                                    Partitioning::Single
                                }
                                _ => goose_exec::planner::hash_partitioning(left)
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
                    crate::cluster::stacked_witness::try_match_stacked_witness(node, tcp_env)?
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
                        crate::cluster::stacked_witness::find_scan_id(&stacked.witness_exchange)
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
                let edge = crate::cluster::stage_join::join_edge(
                    node,
                    keep,
                    &|spec| {
                        self.scan_edges
                            .contains_key(&crate::cluster::stage_join::scan_id(spec))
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
                    .and_then(|_| {
                        goose_exec::planner::WitnessSpec::sharded(node, build.state.catalog)
                    });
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
                                    let id = crate::cluster::stage_join::scan_id(spec);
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
                let keep = crate::cluster::stage_join::child_keep(node, keep);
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
            let sources = crate::cluster::FragmentSources::inspect(&plan, build.state);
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
                    && goose_exec::planner::can_partition_uncorrelated_mark_in(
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
}
