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

//! Stage exchange stream construction (unified pull `PullShuffleStream` + object-store
//! `packed::Segment` stream) and coordinator exchange lifecycle tracking.

#[path = "exchange_stream_committed.rs"]
pub(crate) mod committed;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use self::committed::ChunkSource;
use self::committed::CommittedCursor;
use self::committed::CommittedInner;
use self::committed::CommittedStream;
use self::committed::PREFETCH_MIN_CHUNKS;
use self::committed::PREFETCH_MIN_POOL_BYTES;
use self::committed::TtffExchangeStream;
use self::committed::committed_chunks_for_store;
use self::committed::segment_open_concurrency;
use super::SHARED_EXCHANGE;
use super::open_worker_shuffle_store;
use crate::distributed::DistributedError;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::packed;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::partition_store::PreSerializedDirectory;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::pull_stream::PullShuffleStream;
use crate::distributed::transport::DataLaneShuffleFetcher;
use crate::engine::ExchangeStreamOverride;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::metrics::shuffle;
use crate::planner::PhysicalPlan;

pub type StageInboxes = Arc<Mutex<HashMap<(usize, u64), Vec<RowVector>>>>;

pub(super) struct StageStreamParams<'a> {
    pub(super) worker_id: u32,
    pub(super) local_addr: String,
    pub(super) pool: Arc<MemoryPool>,
    pub(super) storage: Option<&'a Arc<dyn WorkerStorageProvider>>,
    pub(super) inbox: &'a Arc<WorkerInbox>,
    pub(super) job_id: u64,
    pub(super) partition_store: Arc<ShufflePartitionStore>,
    pub(super) auth: Option<crate::distributed::transport::RpcAuthToken>,
    pub(super) needs_exchange: bool,
    pub(super) cancelled: &'a Arc<AtomicBool>,
    pub(super) incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    pub(super) incoming_object_store_exchanges: &'a [u64],
    pub(super) incoming_exchanges: &'a [IncomingExchangeSpec],
    pub(super) stage_ttff_ns: Option<Arc<AtomicU64>>,
}

struct ProfiledShuffleFetcher {
    inner: Arc<DataLaneShuffleFetcher>,
    recorder: Arc<shuffle::ShuffleRecorder>,
}

impl ProfiledShuffleFetcher {
    fn record_received(
        &self,
        exchange_id: u64,
        resp: &crate::distributed::partition_store::FetchChunkResponse,
    ) {
        if resp.chunks.is_empty() {
            return;
        }
        let frames = resp.chunks.len() as u64;
        let bytes: u64 = resp
            .chunks
            .iter()
            .fold(0u64, |acc, c| acc.saturating_add(c.len() as u64));
        let peer = self.recorder.peer(shuffle::ShuffleEdge {
            exchange: exchange_id,
            sender: None,
            receiver: None,
        });
        shuffle::record(
            &peer,
            &[
                (shuffle::ShuffleMetric::ReceivedFrames, frames),
                (shuffle::ShuffleMetric::ReceivedBytes, bytes),
                (
                    shuffle::ShuffleMetric::ReceivedWireBytes,
                    bytes.saturating_add(frames.saturating_mul(4)),
                ),
            ],
        );
    }
}

impl crate::distributed::pull_stream::ShuffleChunkFetcher for ProfiledShuffleFetcher {
    fn fetch_remote(
        &self,
        addr: &str,
        req: crate::distributed::partition_store::FetchChunkRequest,
    ) -> exn::Result<crate::distributed::partition_store::FetchChunkResponse, ExecError> {
        let resp = self.inner.fetch_remote(addr, req)?;
        self.record_received(req.exchange_id, &resp);
        Ok(resp)
    }

    fn fetch_remote_batch(
        &self,
        addr: &str,
        reqs: Vec<crate::distributed::partition_store::FetchChunkRequest>,
        max_total_bytes: u32,
        stop_on_incomplete: bool,
    ) -> exn::Result<Vec<crate::distributed::partition_store::FetchChunkResponse>, ExecError> {
        let exchange_ids: Vec<u64> = reqs.iter().map(|r| r.exchange_id).collect();
        let resps =
            self.inner
                .fetch_remote_batch(addr, reqs, max_total_bytes, stop_on_incomplete)?;
        for (exchange_id, resp) in exchange_ids.into_iter().zip(&resps) {
            self.record_received(exchange_id, resp);
        }
        Ok(resps)
    }
}

pub(super) fn build_stage_exchange_stream_override(
    params: StageStreamParams<'_>,
) -> Result<ExchangeStreamOverride, DistributedError> {
    let StageStreamParams {
        worker_id,
        local_addr,
        pool,
        storage,
        inbox,
        job_id,
        partition_store,
        auth,
        needs_exchange,
        cancelled,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        stage_ttff_ns,
    } = params;
    let spec_map: HashMap<u64, IncomingExchangeSpec> = incoming_exchanges
        .iter()
        .cloned()
        .map(|s| (s.exchange_id, s))
        .collect();
    let shuffle_store = incoming_shuffle
        .filter(|_| needs_exchange)
        .map(|spec| open_worker_shuffle_store(storage, spec, cancelled.clone()))
        .transpose()?;
    // All exchanges and consumers of this stage share one cap for resident indexes.
    let directories = pool.child(packed::directory_budget(pool.limit_bytes()));
    let inbox = Arc::clone(inbox);
    let cancelled_arc = Arc::clone(cancelled);
    let spec_map_arc = Arc::new(spec_map);
    let store_exchanges_arc: Arc<[u64]> = Arc::from(incoming_object_store_exchanges);
    let fetcher = DataLaneShuffleFetcher::new(auth, Some(Arc::clone(&pool)));
    let prefetch_workers =
        (goose_ir::GlobalContext::current().available_parallelism() / 2).clamp(1, 32);
    Ok(Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource { exchange_id, .. } = node else {
            return Ok(None);
        };
        let Some(spec) = spec_map_arc.get(exchange_id) else {
            return Err(exn::Exn::new(ExecError::internal(format!(
                "Missing incoming exchange spec for exchange {exchange_id}"
            ))));
        };
        // Pure packed-segment object-store exchanges have `pull_directory == None`.
        // Hybrid `Local + Remote` exchanges carry `pull_directory == Some(..)` and pass
        // `shuffle_store` into `PullShuffleStream` so remote overflow blocks read directly
        // from object storage while local slices pull via local memory/disk or TCP.
        let use_packed_store = spec.pull_directory.is_none()
            && (store_exchanges_arc.is_empty() || store_exchanges_arc.contains(exchange_id));
        if let Some(store) = shuffle_store.as_ref().filter(|_| use_packed_store) {
            let mut seen = HashSet::new();
            let unique_runs: Vec<ChunkRun> = spec
                .committed
                .iter()
                .copied()
                .filter(|run| seen.insert((run.attempt, run.fragment)))
                .collect();
            let mut read_buckets: HashMap<(u64, u32), Vec<u16>> = HashMap::new();
            for run in &spec.committed {
                read_buckets
                    .entry((run.attempt, run.fragment))
                    .or_default()
                    .push(run.bucket);
            }
            for buckets in read_buckets.values_mut() {
                buckets.sort_unstable();
                buckets.dedup();
            }
            let mut segments = HashMap::with_capacity(unique_runs.len());
            if !unique_runs.is_empty() {
                if cancelled_arc.load(Ordering::Acquire) {
                    return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
                }
                let prefix_bytes = crate::distributed::packed::index_prefix_budget(&directories);
                let mut observed_stores = Vec::with_capacity(unique_runs.len());
                let mut prefix_reqs = Vec::with_capacity(unique_runs.len());
                for &run in &unique_runs {
                    let peer = inbox.shuffle_profile(job_id).map(|p| {
                        p.peer(crate::metrics::shuffle::ShuffleEdge {
                            exchange: *exchange_id,
                            sender: Some(run.fragment),
                            receiver: Some(worker_id),
                        })
                    });
                    let observed = crate::metrics::shuffle::observe_store(store, peer);
                    prefix_reqs.push((
                        crate::distributed::packed::segment_id(job_id, run),
                        prefix_bytes,
                        observed.request_observer(),
                    ));
                    observed_stores.push(observed);
                }
                let prefixes = store
                    .segment_index_prefixes(
                        &prefix_reqs,
                        unique_runs.len().clamp(1, segment_open_concurrency()),
                    )
                    .map_err(ExecError::from_io)?;
                for ((run, observed), prefetched) in
                    unique_runs.into_iter().zip(observed_stores).zip(prefixes)
                {
                    if cancelled_arc.load(Ordering::Acquire) {
                        return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
                    }
                    segments.insert(
                        (run.attempt, run.fragment),
                        crate::distributed::packed::Segment::open_with_prefix_for_buckets(
                            &observed,
                            job_id,
                            run,
                            &directories,
                            prefetched,
                            read_buckets
                                .get(&(run.attempt, run.fragment))
                                .map(Vec::as_slice),
                        )?,
                    );
                }
            }
            let source = ChunkSource::Store { segments };
            let mut peers = HashMap::new();
            if let Some(recorder) = inbox.shuffle_profile(job_id) {
                for run in &spec.committed {
                    peers.entry(run.fragment).or_insert_with(|| {
                        recorder.peer(shuffle::ShuffleEdge {
                            exchange: *exchange_id,
                            sender: Some(run.fragment),
                            receiver: Some(worker_id),
                        })
                    });
                }
            }
            let total_chunks: u64 = spec.committed.iter().map(|r| r.count).sum();
            let ChunkSource::Store { segments } = &source;
            let enable_prefetch = spec.producer_addrs.len() > 1
                && segments
                    .values()
                    .any(crate::distributed::packed::Segment::inline)
                && pool.limit_bytes() >= PREFETCH_MIN_POOL_BYTES
                && total_chunks >= PREFETCH_MIN_CHUNKS;
            let chunks = committed_chunks_for_store(spec, worker_id, segments);
            let stream: Arc<dyn crate::engine::ExchangeBatchStream> = Arc::new(CommittedStream {
                inner: Arc::new(CommittedInner {
                    peers,
                    pool: pool.clone(),
                    source,
                    cancelled: cancelled_arc.clone(),
                    cursor: Arc::new(Mutex::new(CommittedCursor::new(chunks))),
                    cv: Default::default(),
                    enable_prefetch,
                    prefetch_stopped: Default::default(),
                }),
                prefetch_handles: Mutex::default(),
            });
            return Ok(Some(TtffExchangeStream::wrap(
                stream,
                stage_ttff_ns.as_ref(),
            )));
        }

        // Unified pull-based ShufflePartitionStore path (materialized or pipelined-over-pull).
        let slices = if let Some(dir_bytes) = spec.pull_directory.as_deref() {
            let dir =
                ExchangeDirectory::decode_bytes(dir_bytes).map_err(ExecError::from_distributed)?;
            let skew_splits: Vec<(u16, u16, u16)> = spec
                .skew_slices
                .iter()
                .map(|s| (s.bucket_id, s.chunk_offset, s.chunk_stride))
                .collect();
            dir.plan_worker_slices_with_skew(
                &spec.assigned_buckets,
                &skew_splits,
                worker_id,
                spec.pipelined,
            )
        } else {
            Vec::new()
        };
        let preserve_order = spec.producer_addrs.len() <= 1 && !spec.pipelined;
        let mut pull_cfg = PullShuffleConfig::for_pool(&pool, prefetch_workers, preserve_order);
        if spec.pipelined {
            pull_cfg = pull_cfg.into_pipelined(10);
        }
        let pull_fetcher: Arc<dyn crate::distributed::pull_stream::ShuffleChunkFetcher> =
            if let Some(recorder) = inbox.shuffle_profile(job_id) {
                Arc::new(ProfiledShuffleFetcher {
                    inner: Arc::clone(&fetcher),
                    recorder,
                })
            } else {
                Arc::clone(&fetcher)
                    as Arc<dyn crate::distributed::pull_stream::ShuffleChunkFetcher>
            };
        let stream: Arc<dyn crate::engine::ExchangeBatchStream> =
            Arc::new(PullShuffleStream::new_with_overflow_store(
                job_id,
                slices,
                Arc::clone(&pool),
                pull_fetcher,
                Some((local_addr.clone(), Arc::clone(&partition_store))),
                shuffle_store.clone(),
                Arc::clone(&cancelled_arc),
                pull_cfg,
            ));
        Ok(Some(TtffExchangeStream::wrap(
            stream,
            stage_ttff_ns.as_ref(),
        )))
    }))
}

pub(super) fn virtual_bucket_assignments(
    incoming_exchanges: &[IncomingExchangeSpec],
) -> HashMap<u64, (usize, Vec<u16>)> {
    incoming_exchanges
        .iter()
        .filter(|spec| !spec.is_broadcast && spec.total_buckets > 0)
        .map(|spec| {
            (
                spec.exchange_id,
                (
                    usize::from(spec.total_buckets),
                    spec.assigned_buckets.clone(),
                ),
            )
        })
        .collect()
}

#[derive(Debug, Clone)]
pub struct CompletedExchange {
    pub replayable: bool,
    pub committed: Vec<crate::distributed::protocol::ChunkRun>,
    /// Pre-serialized compact `P x 8B` exchange directory for pull-based `ShufflePartitionStore`
    /// exchanges (`None` for object-store packed-segment exchanges).
    pub pull_directory: Option<PreSerializedDirectory>,
    /// True iff any producer of this exchange still holds local (memory or local-disk) chunks.
    pub has_local_chunks: bool,
    /// True iff any producer of this exchange overflowed one or more blocks to object storage.
    pub has_remote_overflow: bool,
    pub is_single: bool,
    pub is_broadcast: bool,
    pub is_hash: bool,
    pub num_buckets: u16,
    pub total_rows: u64,
    pub total_bytes: u64,
    pub per_bucket_rows: Vec<u64>,
    pub per_bucket_bytes: Vec<u64>,
    pub broadcast_buckets: Vec<u16>,
    pub membership_facts: Option<crate::operators::subquery_join::MembershipFacts>,
    /// Merged reservoir-sampled sort-key tuples from producers when `sort_sample_exprs` was set.
    pub sort_samples: Vec<Vec<goose_ir::ScalarValue>>,
}

impl CompletedExchange {
    pub(super) fn from_stage_result(
        part: &Partitioning,
        out: &OutgoingExchange,
        stats: &[BucketStat],
        pull_directory: Option<PreSerializedDirectory>,
    ) -> Self {
        let num_buckets = out.num_buckets.max(1);
        let mut per_bucket_rows = vec![0u64; usize::from(num_buckets)];
        let mut per_bucket_bytes = vec![0u64; usize::from(num_buckets)];
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;
        for st in stats {
            let idx = usize::from(st.bucket_id);
            if idx < per_bucket_rows.len() {
                per_bucket_rows[idx] = per_bucket_rows[idx].saturating_add(st.rows);
                per_bucket_bytes[idx] = per_bucket_bytes[idx].saturating_add(st.bytes);
            }
            total_rows = total_rows.saturating_add(st.rows);
            total_bytes = total_bytes.saturating_add(st.bytes);
        }
        let mut committed: Vec<_> = stats.iter().filter_map(|s| s.output).collect();
        committed.sort_by_key(|run| (run.bucket, run.fragment));
        let is_single = matches!(part, Partitioning::Single);
        let is_broadcast = matches!(part, Partitioning::Broadcast);
        let is_hash = matches!(part, Partitioning::Hash(_, _));
        let broadcast_buckets = if is_broadcast { vec![0] } else { Vec::new() };
        let membership_facts =
            out.track_null_key
                .then(|| crate::operators::subquery_join::MembershipFacts {
                    right_is_empty: total_rows == 0,
                    right_has_null: stats.iter().any(|st| st.has_null_key),
                });
        let sort_samples: Vec<Vec<goose_ir::ScalarValue>> = stats
            .iter()
            .flat_map(|st| st.sort_samples.iter().cloned())
            .collect();
        let (has_local_chunks, has_remote_overflow) = if out.object_store.is_some() {
            (false, false)
        } else if let Some(ref dir) = pull_directory
            && let Ok(decoded) = dir.decode()
        {
            (decoded.has_local_chunks(), decoded.has_remote_extents())
        } else {
            (true, false)
        };
        Self {
            replayable: !out.stream_overlap && stats.iter().all(|st| st.output.is_some()),
            committed,
            pull_directory,
            has_local_chunks,
            has_remote_overflow,
            is_single,
            is_broadcast,
            is_hash,
            num_buckets,
            total_rows,
            total_bytes,
            per_bucket_rows,
            per_bucket_bytes,
            broadcast_buckets,
            membership_facts,
            sort_samples,
        }
    }
}

pub struct StageExchanges<'a> {
    pub(super) coordinator_pool: Arc<MemoryPool>,
    pub(super) filter_state: Mutex<MemoryReservation>,
    pub(super) static_progress: Mutex<HashMap<String, [u64; 5]>>,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub next_exchange: AtomicU64,
    pub(super) next_stage: AtomicU64,
    pub(super) task_origin: fastant::Instant,
    pub task_tails: Option<Mutex<crate::metrics::tails::TaskTails>>,
    pub(super) task_details: bool,
    pub single: Mutex<HashSet<u64>>,
    pub replicated: Mutex<HashSet<u64>>,
    pub single_reader_outputs: Mutex<HashSet<u64>>,
    pub(super) failure: Mutex<Option<DistributedError>>,
    pub cancelled: Arc<AtomicBool>,
    pub(super) parent_cancelled: Option<&'a AtomicBool>,
    pub(super) peak_memory_bytes: AtomicU64,
    pub(super) final_stage_ns: AtomicU64,
    pub(super) result_collect_ns: AtomicU64,
    pub(super) stage_telemetry: Mutex<Vec<StageExecutionSummary>>,
    pub(super) exchange_profiles: Mutex<HashMap<u64, ExecutionProfileNode>>,
    pub completed_exchanges: Mutex<HashMap<u64, CompletedExchange>>,
    pub membership_facts: Mutex<HashMap<u64, crate::operators::subquery_join::MembershipFacts>>,
    pub(super) object_store_exchanges: Mutex<HashSet<u64>>,
    pub(super) auto_shuffle_spec: Option<ObjectStoreShuffleSpec>,
    pub(super) shuffle_used: Arc<AtomicBool>,
    pub(super) overflow_dispatched: Arc<AtomicBool>,
    pub aqe: Mutex<crate::metrics::AqeCounters>,
    pub speculation: Mutex<crate::metrics::SpeculationCounters>,
}

impl<'a> StageExchanges<'a> {
    #[cfg(feature = "test-utils")]
    pub fn new(catalog: &'a HashMap<String, Arc<dyn TableSource>>, limit: Option<usize>) -> Self {
        Self::with_workers(catalog, limit, 1)
    }

    pub fn with_workers(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        limit: Option<usize>,
        workers: usize,
    ) -> Self {
        let coordinator_pool = MemoryPool::new(limit.unwrap_or(usize::MAX));
        let max_filter_bytes =
            crate::distributed::protocol::KeyRange::MAX_WORDS * std::mem::size_of::<u64>();
        let desired = max_filter_bytes
            .saturating_mul(workers.max(1).saturating_mul(2).saturating_add(4))
            .saturating_mul(2)
            .max(32 << 20);
        let filter_pool = coordinator_pool.child((coordinator_pool.limit_bytes() / 4).min(desired));
        Self {
            filter_state: Mutex::new(MemoryReservation::new(
                Some(filter_pool),
                "Exchange filters",
            )),
            coordinator_pool,
            catalog,
            static_progress: Mutex::default(),
            next_exchange: 1.into(),
            next_stage: 1.into(),
            task_origin: fastant::Instant::now(),
            task_tails: shuffle::enabled().then(Mutex::default),
            task_details: goose_ir::GlobalContext::current()
                .env_var("GOOSE_PROFILE_TASK_DETAILS")
                .as_deref()
                == Some("1"),
            single: Mutex::default(),
            replicated: Mutex::default(),
            single_reader_outputs: Mutex::default(),
            failure: Mutex::default(),
            cancelled: Arc::new(AtomicBool::new(false)),
            parent_cancelled: None,
            peak_memory_bytes: AtomicU64::new(0),
            final_stage_ns: AtomicU64::new(0),
            result_collect_ns: AtomicU64::new(0),
            stage_telemetry: Mutex::default(),
            exchange_profiles: Mutex::default(),
            completed_exchanges: Mutex::default(),
            membership_facts: Mutex::default(),
            object_store_exchanges: Mutex::default(),
            auto_shuffle_spec: None,
            shuffle_used: Arc::new(AtomicBool::new(false)),
            overflow_dispatched: Arc::new(AtomicBool::new(false)),
            aqe: Mutex::default(),
            speculation: Mutex::default(),
        }
    }

    pub(super) fn check_aborted(&self) -> Result<(), DistributedError> {
        if self
            .parent_cancelled
            .is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Err(DistributedError::cancelled("Job cancelled"));
        }
        if let Some(e) = self.failure.lock().as_ref() {
            return Err(e.clone());
        }
        Ok(())
    }

    pub(super) fn record_stage_peak(&self, stage_peak: u64) {
        self.peak_memory_bytes
            .fetch_max(stage_peak, Ordering::Relaxed);
    }

    pub(super) fn record_stage_summary(&self, summary: StageExecutionSummary) {
        self.stage_telemetry.lock().push(summary);
    }

    pub(super) fn record_exchange_profile(&self, exchange_id: u64, profile: ExecutionProfileNode) {
        self.exchange_profiles.lock().insert(exchange_id, profile);
    }

    pub(super) fn record_completed_exchange(&self, exchange_id: u64, info: CompletedExchange) {
        self.completed_exchanges.lock().insert(exchange_id, info);
    }

    pub fn record_object_store_exchange(&self, exchange_id: u64) {
        self.object_store_exchanges.lock().insert(exchange_id);
    }

    pub(super) fn is_object_store_exchange(&self, exchange_id: u64) -> bool {
        self.object_store_exchanges.lock().contains(&exchange_id)
    }

    /// Returns `true` iff `exchange_id` still hosts any local (memory or local-disk) partitions
    /// on producer workers, requiring direct-TCP reachability from downstream consumers.
    pub(super) fn exchange_has_local_chunks(&self, exchange_id: u64) -> bool {
        if self.is_object_store_exchange(exchange_id) {
            return false;
        }
        self.completed_exchanges
            .lock()
            .get(&exchange_id)
            .is_none_or(|ce| ce.has_local_chunks)
    }

    /// Returns `true` iff `exchange_id` overflowed at least one block to remote object storage.
    pub(super) fn exchange_has_remote_overflow(&self, exchange_id: u64) -> bool {
        self.completed_exchanges
            .lock()
            .get(&exchange_id)
            .is_some_and(|ce| ce.has_remote_overflow)
    }

    pub(super) fn source(&self, id: u64, input: &PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::ExchangeSource {
            exchange_id: id,
            schema: input.schema(),
            has_filter_or_reduction: crate::planner::cardinality::plan_has_filter_or_reduction(
                input,
            ),
            estimated_base_rows: crate::planner::cardinality::plan_base_rows(input, self.catalog),
        }
    }

    pub fn resolve(
        &self,
        plan: &mut PhysicalPlan,
        workers: usize,
        layouts: &super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning, bool) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        super::stage_dag::StageDag::resolve(plan, workers, self, layouts, run)
    }

    pub(super) fn record_failure(&self, error: DistributedError) -> DistributedError {
        self.record_first_failure(error).0
    }

    /// Records `error` unless an earlier failure is already recorded. Returns the recorded
    /// failure and whether this call recorded it, so exactly one caller cancels the workers.
    pub(super) fn record_first_failure(&self, error: DistributedError) -> (DistributedError, bool) {
        let mut failure = self.failure.lock();
        let first = failure.is_none();
        let recorded = failure.get_or_insert(error).clone();
        drop(failure);
        self.cancelled.store(true, Ordering::Release);
        (recorded, first)
    }
}

pub(super) fn read_exchange<K: std::hash::Hash + Eq>(
    inbox: &mut HashMap<K, Vec<RowVector>>,
    key: K,
    exchange_id: u64,
) -> Vec<RowVector> {
    if exchange_id & SHARED_EXCHANGE != 0 {
        inbox.get(&key).cloned().unwrap_or_default()
    } else {
        inbox.remove(&key).unwrap_or_default()
    }
}
