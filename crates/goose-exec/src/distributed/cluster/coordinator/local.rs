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

//! In-process multi-worker stage executor sharing the distributed stage graph.

use crate::DistributedError;
use crate::ExecError;
use crate::ExecutionConfig;
use crate::ExecutionContext;
use crate::ExecutionMode;
use crate::PhysicalPlan;
use crate::distributed::cluster::Arc;
use crate::distributed::cluster::AtomicBool;
use crate::distributed::cluster::FragmentSources;
use crate::distributed::cluster::HashMap;
use crate::distributed::cluster::Ordering;
use crate::distributed::cluster::Partitioning;
use crate::distributed::cluster::SHARED_EXCHANGE;
use crate::distributed::cluster::StageExchanges;
use crate::distributed::cluster::coordinator::Instant;
use crate::distributed::cluster::coordinator::QueryRows;
use crate::distributed::cluster::coordinator::RowVector;
use crate::distributed::cluster::coordinator::SinkRuntime;
use crate::distributed::cluster::coordinator::StageRows;
use crate::distributed::cluster::coordinator::StagedOutcomes;
use crate::distributed::cluster::coordinator::WorkerProfiles;
use crate::distributed::cluster::coordinator::constrain_custom_sink_stage;
use crate::distributed::cluster::coordinator::rpc::map_workers;
use crate::distributed::cluster::coordinator::run_staged_sink;
use crate::distributed::cluster::coordinator::runtime_for_sink;
use crate::distributed::cluster::exchange_stream::StageInboxes;
use crate::distributed::cluster::exchange_stream::read_exchange;
use crate::distributed::cluster::worker_stage_sample;
use crate::engine::BoundedBatchCollector;
use crate::execute_physical_plan;
use crate::operators::exchange::CompiledPartitioning;
use crate::spill_arbiter::CheckCancelled;

/// Local and TCP stages consume the same graph, with local inboxes preserving
/// each shared producer's worker ownership.
pub struct LocalStages<'a> {
    pub execution: u64,
    pub workers: usize,
    pub state: &'a StageExchanges<'a>,
    pub config: &'a ExecutionConfig,
    pub inboxes: StageInboxes,
    pub output: Option<&'a crate::engine::RootOutput>,
}

impl LocalStages<'_> {
    pub fn execute(
        &self,
        plan: &PhysicalPlan,
        layouts: &super::super::stage_layout::Layouts,
        runtime: Option<&Arc<dyn SinkRuntime>>,
    ) -> Result<QueryRows, DistributedError> {
        let sink = runtime_for_sink(plan, runtime)?;
        let mut plan = match sink {
            Some(rt) => constrain_custom_sink_stage(plan, rt.as_ref(), self.workers).into_owned(),
            None => plan.clone(),
        };
        self.state.resolve(
            &mut plan,
            self.workers,
            layouts,
            &|child, eid, part, track_null_key| {
                let (_, profile, _) =
                    self.dispatch(child, Some((eid, part, track_null_key)), None)?;
                self.state.record_exchange_profile(eid, profile);
                Ok(())
            },
        )?;
        crate::planner::build_side::prepare(&mut plan, self.state.catalog);
        let Some(runtime) = sink else {
            let (rows, profile, _) = self.dispatch(&plan, None, None)?;
            return Ok((rows, profile, None));
        };
        run_staged_sink(&plan, runtime, self.state, |_, run_id| {
            let (_, profile, outcomes) = self.dispatch(&plan, None, Some((runtime, run_id)))?;
            Ok((profile, StagedOutcomes::Local(outcomes)))
        })
    }

    pub fn dispatch(
        &self,
        plan: &PhysicalPlan,
        outgoing: Option<(u64, Partitioning, bool)>,
        sink: Option<(&Arc<dyn SinkRuntime>, &str)>,
    ) -> Result<StageRows<Vec<u8>>, DistributedError> {
        let single_sink = matches!((plan,sink),(PhysicalPlan::Sink{spec,..},Some((rt,_))) if rt.is_single_file_target(spec));
        let sources = FragmentSources::inspect(plan, self.state);
        let single_reader = outgoing
            .as_ref()
            .is_some_and(|(id, _, _)| self.state.single_reader_outputs.lock().contains(id));
        let n = if single_sink || single_reader || sources.single {
            1
        } else {
            self.workers
        };
        let _progress = goose_vector::ScanByteBudget::current().enter_stage();
        let stage = self.state.next_stage.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let cfg = self
            .config
            .clone()
            .with_execution_mode(ExecutionMode::Local);
        let mut split_policy = self.config.stage_split_policy(n);
        if n > 1 && sources.has_leaf {
            // A local join can remove different groups on each worker. Use logical
            // worker IDs for stable ownership before any worker publishes its filter.
            let mut has_join = false;
            plan.visit(&mut |node| has_join |= matches!(node, PhysicalPlan::HashJoin { .. }));
            if has_join {
                split_policy.worker_ring = (0..n as u64).collect();
                split_policy.all_loopback = true;
            }
        }
        let seen_null_key = outgoing
            .as_ref()
            .filter(|(_, _, track)| *track)
            .map(|_| Arc::new(AtomicBool::new(false)));
        let emitted_rows = std::sync::atomic::AtomicU64::new(0);
        let exchange = outgoing.as_ref().map(|(eid, part, _)| {
            let mut compiled =
                CompiledPartitioning::new(part).with_pool(Some(&self.state.coordinator_pool));
            if let Some(flag) = &seen_null_key {
                compiled = compiled.with_null_key_tracker(Arc::clone(flag));
            }
            (*eid, part, compiled)
        });
        let exchange_membership_facts: Arc<
            HashMap<u64, crate::operators::subquery_join::BuildDomainFacts>,
        > = {
            let guard = self.state.membership_facts.lock();
            Arc::new(
                sources
                    .exchanges
                    .iter()
                    .filter_map(|eid| guard.get(eid).copied().map(|f| (*eid, f)))
                    .collect(),
            )
        };
        let run = |wid: usize| -> exn::Result<_, ExecError> {
            let started = Instant::now();
            let mut cfg = cfg.clone();
            cfg.scan_byte_budget =
                cfg.scan_byte_budget
                    .with_scan_shard(self.execution, stage, wid, n);
            let mut ctx = ExecutionContext::local(&cfg, self.state.catalog);
            ctx.cancel = Some(crate::engine::CancelFlag::Shared(
                self.state.cancelled.clone(),
            ));
            ctx.parent_cancelled = self.state.parent_cancelled;
            ctx.worker_shard = Some((wid, n));
            ctx.stage_split_policy = Some(split_policy.clone());
            ctx.exchange_stream_override = Some(build_in_process_exchange_override(
                &sources.exchanges,
                &self.inboxes,
                wid,
            ));
            ctx.exchange_membership_facts = Arc::clone(&exchange_membership_facts);
            if let Some((rt, id)) = sink {
                ctx.sink_runtime = Some(rt.clone());
                ctx.staged_sink = Some(crate::engine::StagedSinkContext::new(id.to_owned()));
            }
            let (mut batches, profile) =
                match self.output.filter(|_| outgoing.is_none() && sink.is_none()) {
                    Some(output) => crate::engine::execute_to_output(plan, &ctx, output)?,
                    None => execute_physical_plan(plan, &ctx)?,
                };
            let root = profile
                .root
                .ok_or_else(|| ExecError::internal("Stage returned no profile"))?;
            let sample = worker_stage_sample(
                format!("inproc://worker-{wid}"),
                started.elapsed().as_secs_f64() * 1000.,
                &root,
                profile.peak_memory_bytes,
            );
            if let Some((eid, part, compiled)) = &exchange {
                if seen_null_key.is_some() {
                    let rows: u64 = batches.iter().map(|b| b.active_rows() as u64).sum();
                    emitted_rows.fetch_add(rows, Ordering::Relaxed);
                }
                if eid & SHARED_EXCHANGE != 0
                    && matches!(part, Partitioning::RoundRobin(_))
                    && n == self.workers
                {
                    self.inboxes
                        .lock()
                        .entry((wid, *eid))
                        .or_default()
                        .append(&mut batches);
                } else {
                    route_batches(
                        compiled,
                        self.workers,
                        *eid,
                        &self.inboxes,
                        batches.drain(..),
                        &|| ctx.check_cancelled(),
                    )?;
                }
            }
            let outcomes = ctx
                .staged_sink
                .map(|s| std::mem::take(&mut *s.outcomes.lock()))
                .unwrap_or_default();
            Ok((batches, outcomes, root, sample))
        };
        let run = |wid| run(wid).map_err(|e| self.state.record_failure((*e).clone()));
        let results = map_workers(0..n, run);
        let mut batches = BoundedBatchCollector::new(self.state.coordinator_pool.clone());
        let mut outcomes = Vec::new();
        let mut profiles = WorkerProfiles::default();
        for result in results {
            let (rows, out, profile, sample) = result?;
            if sink.is_none() {
                batches.extend(rows).map_err(|e| (*e).clone())?;
            }
            outcomes.extend(out);
            profiles.merge(profile, sample);
        }
        if let Some((eid, _, true)) = &outgoing
            && let Some(flag) = &seen_null_key
        {
            self.state.membership_facts.lock().insert(
                *eid,
                crate::operators::subquery_join::BuildDomainFacts::from_counts(
                    emitted_rows.load(Ordering::Acquire) == 0,
                    flag.load(Ordering::Acquire),
                ),
            );
        }
        Ok((
            batches.into_batches(),
            profiles.finish(self.state, stage, start)?,
            outcomes,
        ))
    }
}

pub fn route_batches(
    compiled: &CompiledPartitioning<'_>,
    workers: usize,
    exchange_id: u64,
    inboxes: &StageInboxes,
    batches: impl Iterator<Item = RowVector>,
    check: CheckCancelled<'_>,
) -> exn::Result<(), ExecError> {
    let rr = Default::default();
    for batch in batches {
        for (target, batch) in compiled.partition_batch_compiled(batch, workers, &rr, check)? {
            inboxes
                .lock()
                .entry((target, exchange_id))
                .or_default()
                .push(batch);
        }
    }
    Ok(())
}

struct VecExchangeStream {
    batches: parking_lot::Mutex<std::collections::VecDeque<RowVector>>,
}

impl crate::engine::ExchangeBatchStream for VecExchangeStream {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        Ok(self.batches.lock().pop_front())
    }
}

pub(super) fn build_in_process_exchange_override(
    needed: &[u64],
    inboxes: &StageInboxes,
    wid: usize,
) -> crate::engine::ExchangeStreamOverride {
    let ex_map: HashMap<u64, Vec<RowVector>> = {
        let mut guard = inboxes.lock();
        needed
            .iter()
            .map(|&eid| (eid, read_exchange(&mut guard, (wid, eid), eid)))
            .collect()
    };
    let ex_arc = Arc::new(ex_map);
    Arc::new(move |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node {
            let batches = ex_arc.get(exchange_id).cloned().unwrap_or_default();
            let stream: Arc<dyn crate::engine::ExchangeBatchStream> = Arc::new(VecExchangeStream {
                batches: parking_lot::Mutex::new(batches.into()),
            });
            Ok(Some(stream))
        } else {
            Ok(None)
        }
    })
}
