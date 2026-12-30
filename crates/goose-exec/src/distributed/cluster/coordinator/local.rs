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

use parking_lot::Mutex;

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
use crate::distributed::cluster::exchange_stream::LocalExchange;
use crate::distributed::cluster::exchange_stream::StageInboxes;
use crate::distributed::cluster::worker_stage_sample;
use crate::engine::BoundedBatchCollector;
use crate::engine::RootOutput;
use crate::execute_physical_plan;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::CompiledPartitioning;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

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
        layouts: &crate::distributed::cluster::stage_layout::Layouts,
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
        let emitted_rows = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let workers = self.workers;
        let pool = &self.state.coordinator_pool;
        let metrics = OperatorMetrics::new_arc();
        let buffer = || {
            SpillableBatchBuffer::new(
                Some(pool.clone()),
                self.state.local_spill.clone(),
                metrics.clone(),
                "Local exchange",
            )
            .split_budget(workers)
        };
        let destinations = outgoing.as_ref().map(|_| {
            Arc::new(
                (0..workers)
                    .map(|_| Mutex::new(buffer()))
                    .collect::<Vec<_>>(),
            )
        });
        let partitioner = outgoing.as_ref().map(|(_, part, _)| {
            let mut compiled = CompiledPartitioning::new(part).with_pool(Some(pool));
            if let Some(flag) = &seen_null_key {
                compiled = compiled.with_null_key_tracker(flag.clone());
            }
            Arc::new(compiled)
        });
        let collected = Arc::new(Mutex::new(BoundedBatchCollector::new(pool.clone())));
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
            ctx.memory_pool = Some(pool.clone());
            ctx.spill_runtime = self.state.local_spill.clone();
            ctx.worker_shard = Some((wid, n));
            ctx.stage_split_policy = Some(split_policy.clone());
            ctx.exchange_stream_override = Some(build_in_process_exchange_override(
                self.inboxes.clone(),
                self.state,
                wid,
            ));
            ctx.exchange_membership_facts = Arc::clone(&exchange_membership_facts);
            if let Some((rt, id)) = sink {
                ctx.sink_runtime = Some(rt.clone());
                ctx.staged_sink = Some(crate::engine::StagedSinkContext::new(id.to_owned()));
            }
            let (_, profile) =
                if let (Some((eid, part, _)), Some(destinations)) = (&outgoing, &destinations) {
                    let destinations = destinations.clone();
                    let owner = eid & SHARED_EXCHANGE != 0
                        && matches!(part, Partitioning::RoundRobin(_))
                        && n == workers;
                    let partitioner = partitioner.clone().unwrap();
                    let cancelled = self.state.cancelled.clone();
                    let parent = self.state.local_parent.clone();
                    let emitted_rows = emitted_rows.clone();
                    let seen = seen_null_key.clone();
                    let rr = Default::default();
                    let output: RootOutput = Arc::new(move |batch| {
                        if seen.is_some() {
                            emitted_rows.fetch_add(batch.active_rows() as u64, Ordering::Relaxed);
                        }
                        if owner {
                            return destinations[wid].lock().push(batch);
                        }
                        partitioner.scatter_batch_compiled(
                            batch,
                            workers,
                            &rr,
                            0,
                            &|| {
                                crate::operators::check_cancelled(
                                    Some(&cancelled),
                                    parent.as_deref(),
                                    "Job cancelled",
                                )
                            },
                            |target, batch| destinations[target].lock().push(batch),
                        )
                    });
                    crate::engine::execute_to_output(plan, &ctx, &output)?
                } else if sink.is_some() {
                    execute_physical_plan(plan, &ctx)?
                } else {
                    let batches = collected.clone();
                    let output: RootOutput = self
                        .output
                        .cloned()
                        .unwrap_or_else(|| Arc::new(move |batch| batches.lock().extend([batch])));
                    crate::engine::execute_to_output(plan, &ctx, &output)?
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
            let outcomes = ctx
                .staged_sink
                .map(|s| std::mem::take(&mut *s.outcomes.lock()))
                .unwrap_or_default();
            Ok((outcomes, root, sample))
        };
        let run = |wid| run(wid).map_err(|e| self.state.record_failure((*e).clone()));
        let results = map_workers(0..n, run);
        let mut outcomes = Vec::new();
        let mut profiles = WorkerProfiles::default();
        for result in results {
            let (out, profile, sample) = result?;
            outcomes.extend(out);
            profiles.merge(profile, sample);
        }
        if let (Some((eid, _, _)), Some(destinations)) = (&outgoing, destinations) {
            let queues = Arc::into_inner(destinations).expect("stage workers joined");
            for (target, queue) in queues.into_iter().enumerate() {
                let stream = queue.into_inner().finish().map_err(|e| (*e).clone())?;
                let inbox = if eid & SHARED_EXCHANGE != 0 {
                    LocalExchange::Shared(
                        stream
                            .into_replayable(buffer(), &|| {
                                self.state.check_aborted().map_err(exn::Exn::new)
                            })
                            .map_err(|e| (*e).clone())?,
                    )
                } else {
                    LocalExchange::Once(stream)
                };
                self.inboxes.lock().insert((target, *eid), inbox);
            }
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
        let mut profile = profiles.finish(self.state, stage, start)?;
        let exchange_metrics = metrics.snapshot();
        profile.metrics.spilled_bytes += exchange_metrics.spilled_bytes;
        profile.metrics.spill_files += exchange_metrics.spill_files;
        self.state.record_stage_peak(pool.peak_bytes() as u64);
        Ok((
            Arc::into_inner(collected)
                .expect("stage workers joined")
                .into_inner()
                .into_batches(),
            profile,
            outcomes,
        ))
    }
}

struct LocalReader {
    stream: BatchStream,
    pool: Arc<crate::MemoryPool>,
    cancelled: Arc<AtomicBool>,
    parent: Option<Arc<AtomicBool>>,
}

impl crate::engine::ExchangeBatchStream for LocalReader {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let check = || {
            crate::operators::check_cancelled(
                Some(&self.cancelled),
                self.parent.as_deref(),
                "Job cancelled",
            )
        };
        Ok(self
            .stream
            .next_charged_batch_checking(Some(self.pool.clone()), "Local exchange", &check)?
            .map(|(batch, _)| batch))
    }
}

fn build_in_process_exchange_override(
    inboxes: StageInboxes,
    state: &StageExchanges<'_>,
    wid: usize,
) -> crate::engine::ExchangeStreamOverride {
    let pool = state.coordinator_pool.clone();
    let cancelled = state.cancelled.clone();
    let parent = state.local_parent.clone();
    Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } = node
        else {
            return Ok(None);
        };
        let key = (wid, *exchange_id);
        let mut inboxes = inboxes.lock();
        let stream = match inboxes.get(&key) {
            Some(LocalExchange::Shared(rows)) => rows.reader(Arc::new(schema.clone())),
            Some(LocalExchange::Once(_)) => {
                let Some(LocalExchange::Once(stream)) = inboxes.remove(&key) else {
                    unreachable!()
                };
                stream
            }
            None => {
                exn::bail!(ExecError::internal(format!(
                    "Exchange {exchange_id} was opened again after worker {wid} consumed it"
                )))
            }
        };
        Ok(Some(Arc::new(LocalReader {
            stream,
            pool: pool.clone(),
            cancelled: cancelled.clone(),
            parent: parent.clone(),
        })))
    })
}
