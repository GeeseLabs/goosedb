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

//! Bounded-memory paged query execution over `ResultPartitionPager`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use exn::Exn;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::TableSource;
use parking_lot::Mutex;

use crate::Coordinator;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::cluster::NEXT_DISTRIBUTED_ID;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::coordinator::FragmentDispatchSpec;
use crate::distributed::cluster::coordinator::ShuffleJobCleanupGuard;
use crate::distributed::cluster::coordinator::UnclearedJobs;
use crate::distributed::cluster::coordinator::finalize_execution_profile_ns;
use crate::distributed::cluster::coordinator::open_shuffle_cleanup_store;
use crate::distributed::cluster::coordinator::resolve_object_store_shuffle;
use crate::distributed::cluster::coordinator::rpc::run_workers;
use crate::distributed::cluster::coordinator::run_with_watchers;
use crate::distributed::cluster::exchange_stream::StageExchanges;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::protocol::WireMessage;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::pull_stream::PullShuffleStats;
use crate::distributed::result_stream::ResultPartitionPager;
use crate::distributed::result_stream::slice_batch_page;
use crate::distributed::transport::DataLaneShuffleFetcher;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::transport::send_rpc;
use crate::engine::RootOutput;
use crate::engine::result_worker::ResultProducer;
use crate::engine::result_worker::ResultWorkers;
use crate::error::ExecError;
use crate::metrics::ExecutionProfile;
use crate::planner::PhysicalPlan;

struct PagedTcpJobGuard {
    job_id: u64,
    workers: Vec<String>,
    auth: Option<RpcAuthToken>,
    worker_activity: Option<Arc<dyn crate::distributed::cluster::WorkerActivityObserver>>,
    uncleared: Arc<UnclearedJobs>,
    _credit_server: Option<crate::distributed::cluster::scan_credit::CreditJob>,
    _shuffle_cleanup: ShuffleJobCleanupGuard,
}

impl Drop for PagedTcpJobGuard {
    fn drop(&mut self) {
        let _auth = RpcAuthScope::enter(self.auth.as_ref());
        crate::distributed::cluster::broadcast_job_control_observed(
            &self.workers,
            &WireMessage::ClearJob {
                job_id: self.job_id,
            },
            self.worker_activity.as_deref(),
            |addr, cleared, _| {
                if !cleared {
                    self.uncleared.record(addr, self.job_id);
                }
            },
        );
    }
}

// The output callback owns the batch's pool reservation. Release it only
// when the reader has consumed the last slice or closed the cursor.
type Delivery = (RowVector, mpsc::Sender<()>);

struct InProcessPages {
    receiver: Option<mpsc::Receiver<exn::Result<Delivery, ExecError>>>,
    producer: Option<ResultProducer>,
    pending: Option<Delivery>,
    cancel: Option<Arc<AtomicBool>>,
    deadline: QueryDeadline,
}

impl InProcessPages {
    fn close(&mut self) -> Result<Option<Box<ExecutionProfile>>, ExecError> {
        self.receiver.take();
        self.pending.take();
        match self.producer.take() {
            Some(producer) => producer.finish(),
            None => Ok(None),
        }
    }

    fn next_page(
        &mut self,
        max_rows: usize,
        profile: &OnceLock<Box<ExecutionProfile>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let Some(receiver) = &self.receiver else {
            return Ok(Vec::new());
        };
        let _deadline = self.deadline.enter();
        let check =
            || crate::operators::check_cancelled(self.cancel.as_deref(), None, "Job cancelled");
        let delivery = check().and_then(|()| {
            let next = match self.pending.take() {
                Some(batch) => Some(batch),
                None => receiver.recv().ok().transpose()?,
            };
            check()?;
            Ok(next)
        });
        let (batch, credit) = match delivery {
            Ok(Some(batch)) => batch,
            done => {
                if let Some(result) = self.close()? {
                    profile.get_or_init(|| result);
                }
                done?;
                return Ok(Vec::new());
            }
        };
        let mut carry = Some(batch);
        let (page, _) = slice_batch_page(&mut carry, max_rows, || Ok(None))?;
        if let Some(tail) = carry {
            self.pending = Some((tail, credit));
        } else {
            let _ = credit.send(());
        }
        Ok(page)
    }
}

impl Drop for InProcessPages {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

enum PagedResultInner {
    InProcess {
        pages: Mutex<InProcessPages>,
        completed: OnceLock<Box<ExecutionProfile>>,
    },
    Local {
        batches: Mutex<std::collections::VecDeque<RowVector>>,
        carry: Mutex<Option<RowVector>>,
    },
    Distributed {
        pager: Box<ResultPartitionPager>,
        inline_batches: Mutex<std::collections::VecDeque<RowVector>>,
        inline_carry: Mutex<Option<RowVector>>,
        _guard: Box<PagedTcpJobGuard>,
    },
}

/// Lazy, bounded-memory paged handle over a distributed (or local) query's terminal result.
///
/// For `DistributedTcp` queries, terminal result chunks remain stored in worker
/// `ShufflePartitionStore`s and are pulled on demand via `ResultPartitionPager` under a
/// strictly bounded coordinator memory budget. Dropping the handle automatically sends
/// `ClearJob` to release worker partition buffers.
pub struct PagedQueryResult {
    inner: PagedResultInner,
    profile: ExecutionProfile,
}

impl PagedQueryResult {
    /// In-process streaming finishes its profile when the reader reaches EOF.
    pub fn profile(&self) -> &ExecutionProfile {
        if let PagedResultInner::InProcess { completed, .. } = &self.inner
            && let Some(profile) = completed.get()
        {
            return profile;
        }
        &self.profile
    }

    /// Returns pull-shuffle diagnostics (including peak in-flight bytes) when backed by
    /// `ResultPartitionPager`.
    pub fn pull_stats(&self) -> Option<PullShuffleStats> {
        match &self.inner {
            PagedResultInner::Distributed { pager, .. } => Some(pager.stats()),
            PagedResultInner::Local { .. } | PagedResultInner::InProcess { .. } => None,
        }
    }

    /// Reads the next page containing at most `max_rows` rows (`Ok(Vec::new())` at EOF).
    pub fn next_page(&self, max_rows: usize) -> exn::Result<Vec<RowVector>, ExecError> {
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        fn drain_local(
            batches: &Mutex<std::collections::VecDeque<RowVector>>,
            carry: &Mutex<Option<RowVector>>,
            max_rows: usize,
        ) -> (Vec<RowVector>, usize) {
            let mut carry_guard = carry.lock();
            slice_batch_page(&mut carry_guard, max_rows, || {
                Ok(batches.lock().pop_front())
            })
            .expect("infallible local page drain")
        }
        match &self.inner {
            PagedResultInner::InProcess { pages, completed } => {
                pages.lock().next_page(max_rows, completed)
            }
            PagedResultInner::Local { batches, carry } => {
                Ok(drain_local(batches, carry, max_rows).0)
            }
            PagedResultInner::Distributed {
                pager,
                inline_batches,
                inline_carry,
                ..
            } => {
                let (mut out, remaining) = drain_local(inline_batches, inline_carry, max_rows);
                if remaining > 0 {
                    out.extend(pager.next_page(remaining)?);
                }
                Ok(out)
            }
        }
    }
}

impl Coordinator {
    pub fn execute_plan_paged(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        pull_config: Option<PullShuffleConfig>,
    ) -> exn::Result<PagedQueryResult, DistributedError> {
        if matches!(
            config.execution_mode,
            ExecutionMode::DistributedInProcess { .. }
        ) && !matches!(plan, PhysicalPlan::Sink { .. })
        {
            let deadline = config.query_deadline.earliest(QueryDeadline::current());
            let _deadline = deadline.enter();
            crate::operators::check_cancelled(cancel.as_deref(), None, "Job cancelled")?;
            let coordinator = Coordinator {
                sink_runtime: self.sink_runtime.clone(),
                ..Default::default()
            };
            let (plan, config, catalog) = (plan.clone(), config.clone(), catalog.clone());
            let (sender, receiver) = mpsc::sync_channel(0);
            let batches = sender.clone();
            let output: RootOutput = Arc::new(move |batch| {
                let (credit, resume) = mpsc::channel();
                let closed = || ExecError::cancelled("Result cursor closed");
                batches.send(Ok((batch, credit))).map_err(|_| closed())?;
                resume.recv().map_err(|_| closed().into())
            });
            let parent = cancel.clone();
            let budget = goose_vector::ScanByteBudget::current();
            let workers = goose_ir::GlobalContext::current()
                .extension_or_init(|ctx| ResultWorkers::new(ctx.available_parallelism()));
            let producer = workers
                .start(crate::global::with_current(move || {
                    let _deadline = deadline.enter();
                    let _budget = budget.enter();
                    let options = crate::distributed::cluster::coordinator::ExecuteOptions {
                        output: Some(&output),
                        cancel: parent,
                        ..Default::default()
                    };
                    match coordinator.execute_plan_with_options(&plan, &config, &catalog, options) {
                        Ok((_, profile)) => Some(Box::new(profile)),
                        Err(error) => {
                            let _ = sender.send(Err(error));
                            None
                        }
                    }
                }))
                .map_err(|e| ExecError::internal(format!("Could not start result stream: {e}")))?;
            return Ok(PagedQueryResult {
                inner: PagedResultInner::InProcess {
                    pages: Mutex::new(InProcessPages {
                        receiver: Some(receiver),
                        producer: Some(producer),
                        pending: None,
                        cancel,
                        deadline,
                    }),
                    completed: OnceLock::new(),
                },
                profile: ExecutionProfile::default(),
            });
        }
        if !matches!(config.execution_mode, ExecutionMode::DistributedTcp { .. })
            || matches!(plan, PhysicalPlan::Sink { .. })
        {
            let (batches, profile) =
                self.execute_plan_cancellable(plan, config, catalog, cancel)?;
            return Ok(PagedQueryResult {
                inner: PagedResultInner::Local {
                    batches: Mutex::new(batches.into()),
                    carry: Mutex::new(None),
                },
                profile,
            });
        }
        let auth_snapshot = self.auth.lock().clone();
        let _auth = RpcAuthScope::enter(auth_snapshot.as_ref());
        let is_cancelled = || {
            cancel
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        };
        if is_cancelled() {
            exn::bail!(DistributedError::cancelled("Job cancelled"));
        }
        let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
        let job_id = NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed);
        let ExecutionMode::DistributedTcp { worker_addrs } = &config.execution_mode else {
            unreachable!()
        };
        if worker_addrs.is_empty() {
            exn::bail!(DistributedError::internal(
                "DistributedTcp requires at least one worker address"
            ));
        }
        let mut paged_cfg = config.clone();
        paged_cfg.result_page_inline_threshold_bytes = Some(0);
        let resolved_shuffle = resolve_object_store_shuffle(&paged_cfg, worker_addrs)?;
        let shuffle_used = Arc::new(AtomicBool::new(resolved_shuffle.always().is_some()));
        let overflow_dispatched = Arc::new(AtomicBool::new(false));
        let completed_cleanly = Arc::new(AtomicBool::new(false));
        let shuffle_cleanup_store = open_shuffle_cleanup_store(
            &resolved_shuffle,
            self.sink_runtime.as_ref(),
            cancel.clone(),
        )?;
        let shuffle_cleanup = ShuffleJobCleanupGuard {
            store: shuffle_cleanup_store,
            job_id,
            used: shuffle_used.clone(),
            overflow_dispatched: overflow_dispatched.clone(),
            completed_cleanly: completed_cleanly.clone(),
        };
        let mut stages =
            StageExchanges::with_workers(catalog, paged_cfg.memory_limit_bytes, worker_addrs.len());
        stages.auto_shuffle_spec = resolved_shuffle.auto_offload().cloned();
        stages.shuffle_used = shuffle_used;
        stages.overflow_dispatched = overflow_dispatched;
        stages.parent_cancelled = cancel.as_deref();

        let credit_server = if goose_vector::ScanByteBudget::current().requires_scan_credit() {
            self.register_credit_job(job_id, worker_addrs)?
        } else {
            None
        };
        let lease_server = self.lease_server(worker_addrs)?;
        let required_udfs =
            crate::distributed::protocol::plan_codec::validate_physical_plan(plan, 0)?;
        let start = run_workers(
            &stages.failure,
            job_id,
            worker_addrs,
            worker_addrs.len(),
            |_, addr| match send_rpc(
                addr,
                &crate::distributed::cluster::scan_credit::CreditJob::open_message(
                    job_id,
                    credit_server.as_ref(),
                    addr,
                    &required_udfs,
                )?,
            )
            .map_err(|e| (*e).clone())?
            {
                WireMessage::Ack => {
                    self.uncleared.clear(addr);
                    Ok(())
                }
                _ => Err(DistributedError::transport("Unexpected OpenJob response")),
            },
        );
        let roster =
            crate::distributed::cluster::stage_recovery::StageRoster::new(worker_addrs, None)
                .with_required_udfs(required_udfs);
        // Install `PagedTcpJobGuard` immediately so any error or unwind during stage execution
        // or directory construction always broadcasts `ClearJob` to every opened worker.
        let mut guard = PagedTcpJobGuard {
            job_id,
            workers: Vec::new(),
            auth: auth_snapshot.clone(),
            worker_activity: self.worker_activity.clone(),
            uncleared: self.uncleared.clone(),
            _credit_server: credit_server,
            _shuffle_cleanup: shuffle_cleanup,
        };
        struct SyncOpenedOnDrop<'a, 'b> {
            workers: &'a mut Vec<String>,
            uncleared: &'a UnclearedJobs,
            job_id: u64,
            roster: &'a crate::distributed::cluster::stage_recovery::StageRoster<'b>,
        }
        impl Drop for SyncOpenedOnDrop<'_, '_> {
            fn drop(&mut self) {
                let (live, lost) = self.roster.opened_partitioned();
                for addr in lost {
                    self.uncleared.record(&addr, self.job_id);
                }
                *self.workers = live;
            }
        }
        let run_res = {
            let _sync_opened = SyncOpenedOnDrop {
                workers: &mut guard.workers,
                uncleared: &guard.uncleared,
                job_id,
                roster: &roster,
            };
            let output_started = AtomicBool::new(false);
            let live_pair = AtomicBool::new(false);
            let mark_live_query = || live_pair.store(true, Ordering::Release);
            let tcp_env = TcpExecEnv {
                mark_live_query: &mark_live_query,
                output: None,
                output_started: &output_started,
                roster: &roster,
                job_id,
                worker_addrs,
                stages: &stages,
                config: &paged_cfg,
                credit_job: guard._credit_server.as_ref(),
                lease_server: lease_server.as_deref(),
                auth: auth_snapshot.as_ref(),
                shuffle_spec: resolved_shuffle.always(),
                shuffle_store: guard._shuffle_cleanup.store.as_ref(),
                memory_limit_bytes: paged_cfg.memory_limit_bytes.map(|n| n as u64),
            };
            run_with_watchers(job_id, cancel.as_deref(), None, &stages, &roster, || {
                start?;
                let root = crate::distributed::cluster::stage_dag::StageDag::resolve_tcp(
                    plan,
                    &tcp_env,
                    Self::can_overlap_pipeline(&tcp_env),
                )?;
                let ordered_paged = root.parallel_sort.is_some();
                let ((rows, prof, _), _, pull_tables) = Self::run_tcp_fragment_raw(
                    &root.plan,
                    root.pipeline,
                    &tcp_env,
                    FragmentDispatchSpec {
                        outgoing: None,
                        sink: None,
                        scan_blooms: &root.scan_blooms,
                        parallel_sort: root.parallel_sort.as_ref(),
                        drain_paged_root: false,
                    },
                )?;
                Ok((rows, prof, pull_tables, ordered_paged))
            })
        };
        let (inline_batches, prof_root, pull_tables, ordered_paged) = run_res.map_err(Exn::new)?;
        completed_cleanly.store(true, Ordering::Release);
        let pool = stages.coordinator_pool.clone();
        let cancelled_arc = cancel
            .as_ref()
            .cloned()
            .unwrap_or_else(|| stages.cancelled.clone());
        let dir = ExchangeDirectory::from_tables(0, 1, pull_tables).map_err(Exn::new)?;
        let pull_cfg = pull_config.unwrap_or_else(|| PullShuffleConfig::for_pool(&pool, 2, false));
        let fetcher = DataLaneShuffleFetcher::for_tenant(
            auth_snapshot,
            Some(pool.clone()),
            config.tenant.clone(),
        );
        let pager = if ordered_paged {
            ResultPartitionPager::open_ordered(
                job_id,
                &dir,
                pool,
                fetcher,
                None,
                cancelled_arc,
                pull_cfg,
            )
        } else {
            ResultPartitionPager::open(job_id, &dir, pool, fetcher, None, cancelled_arc, pull_cfg)
        };
        let wall_ns = goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns);
        let profile = finalize_execution_profile_ns(wall_ns, prof_root, None, stages);
        Ok(PagedQueryResult {
            inner: PagedResultInner::Distributed {
                pager: Box::new(pager),
                inline_batches: Mutex::new(inline_batches.into()),
                inline_carry: Mutex::new(None),
                _guard: Box::new(guard),
            },
            profile,
        })
    }
}
