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

pub(crate) mod committed;
mod state;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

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
pub use self::state::CompletedExchange;
pub use self::state::ExchangeKind;
pub use self::state::StageExchanges;
use super::open_worker_shuffle_store;
use crate::distributed::DistributedError;
use crate::distributed::job_registry::WorkerJobRegistry;
use crate::distributed::packed;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::ChunkRun;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::pull_stream::PullShuffleStream;
use crate::distributed::transport::DataLaneShuffleFetcher;
use crate::engine::ExchangeStreamOverride;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::metrics::shuffle;
use crate::planner::PhysicalPlan;

pub enum LocalExchange {
    Once(crate::spill_buffer::BatchStream),
    Shared(crate::spill_buffer::ReplayableBatches),
}

pub type StageInboxes = Arc<Mutex<HashMap<(usize, u64), LocalExchange>>>;

pub(super) struct StageStreamParams<'a> {
    pub(super) tenant: goose_ir::TenantTag,
    pub(super) worker_id: u32,
    pub(super) local_addr: String,
    pub(super) pool: Arc<MemoryPool>,
    pub(super) storage: Option<&'a Arc<dyn WorkerStorageProvider>>,
    pub(super) inbox: &'a Arc<WorkerJobRegistry>,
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
    fn tenant(&self) -> goose_ir::TenantTag {
        self.inner.tenant()
    }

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
        tenant,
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
    let fetcher = DataLaneShuffleFetcher::for_tenant(auth, Some(Arc::clone(&pool)), tenant);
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
                        crate::distributed::packed::id(job_id, run),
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
            let source = ChunkSource { segments };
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
            let segments = &source.segments;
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
            let dir = ExchangeDirectory::decode_bytes(dir_bytes)?;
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
            Arc::new(PullShuffleStream::with_sources(
                job_id,
                slices,
                Arc::clone(&pool),
                crate::distributed::pull_stream::PullShuffleSources {
                    fetcher: pull_fetcher,
                    local: Some((local_addr.clone(), Arc::clone(&partition_store))),
                    overflow_store: shuffle_store.clone(),
                },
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
