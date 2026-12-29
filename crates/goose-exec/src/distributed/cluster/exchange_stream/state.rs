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

//! Coordinator-side exchange completion metadata and per-query stage exchange state.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;
use goose_vector::TableSource;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::partition_store::PreSerializedDirectory;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::metrics::shuffle;
use crate::planner::PhysicalPlan;

/// Partitioning topology of a completed distributed exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeKind {
    Single,
    Broadcast,
    Hash,
    RoundRobin,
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
    pub kind: ExchangeKind,
    pub num_buckets: u16,
    pub total_rows: u64,
    pub total_bytes: u64,
    pub per_bucket_rows: Vec<u64>,
    pub per_bucket_bytes: Vec<u64>,
    pub broadcast_buckets: Vec<u16>,
    pub membership_facts: Option<crate::operators::subquery_join::BuildDomainFacts>,
    /// Merged reservoir-sampled sort-key tuples from producers when `sort_sample_exprs` was set.
    pub sort_samples: Vec<Vec<goose_ir::ScalarValue>>,
}

impl CompletedExchange {
    #[inline]
    pub fn is_single(&self) -> bool {
        self.kind == ExchangeKind::Single
    }

    #[inline]
    pub fn is_broadcast(&self) -> bool {
        self.kind == ExchangeKind::Broadcast
    }

    #[inline]
    pub fn is_hash(&self) -> bool {
        self.kind == ExchangeKind::Hash
    }

    pub(in crate::distributed::cluster) fn from_stage_result(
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
        let kind = match part {
            Partitioning::Single => ExchangeKind::Single,
            Partitioning::Broadcast => ExchangeKind::Broadcast,
            Partitioning::Hash(_, _) => ExchangeKind::Hash,
            Partitioning::RoundRobin(_) => ExchangeKind::RoundRobin,
        };
        let broadcast_buckets = if kind == ExchangeKind::Broadcast {
            vec![0]
        } else {
            Vec::new()
        };
        let membership_facts = out.track_null_key.then(|| {
            crate::operators::subquery_join::BuildDomainFacts::from_counts(
                total_rows == 0,
                stats.iter().any(|st| st.has_null_key),
            )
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
            kind,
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
    pub(in crate::distributed::cluster) local_parent: Option<Arc<AtomicBool>>,
    pub(in crate::distributed::cluster) local_spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    pub(in crate::distributed::cluster) coordinator_pool: Arc<MemoryPool>,
    pub(in crate::distributed::cluster) filter_state: Mutex<MemoryReservation>,
    pub(in crate::distributed::cluster) static_progress: Mutex<HashMap<String, [u64; 5]>>,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub next_exchange: AtomicU64,
    pub(in crate::distributed::cluster) next_stage: AtomicU64,
    pub(in crate::distributed::cluster) task_origin: crate::engine::ProfileStart,
    pub task_tails: Option<Mutex<crate::metrics::tails::TaskTails>>,
    pub(in crate::distributed::cluster) task_details: bool,
    pub single: Mutex<HashSet<u64>>,
    pub replicated: Mutex<HashSet<u64>>,
    pub single_reader_outputs: Mutex<HashSet<u64>>,
    pub(in crate::distributed::cluster) failure: Mutex<Option<DistributedError>>,
    pub cancelled: Arc<AtomicBool>,
    pub(in crate::distributed::cluster) parent_cancelled: Option<&'a AtomicBool>,
    pub(in crate::distributed::cluster) peak_memory_bytes: AtomicU64,
    pub(in crate::distributed::cluster) final_stage_ns: AtomicU64,
    pub(in crate::distributed::cluster) result_collect_ns: AtomicU64,
    pub(in crate::distributed::cluster) stage_telemetry: Mutex<Vec<StageExecutionSummary>>,
    pub(in crate::distributed::cluster) exchange_profiles:
        Mutex<HashMap<u64, ExecutionProfileNode>>,
    pub completed_exchanges: Mutex<HashMap<u64, CompletedExchange>>,
    pub membership_facts: Mutex<HashMap<u64, crate::operators::subquery_join::BuildDomainFacts>>,
    pub(in crate::distributed::cluster) object_store_exchanges: Mutex<HashSet<u64>>,
    pub(in crate::distributed::cluster) auto_shuffle_spec: Option<ObjectStoreShuffleSpec>,
    pub(in crate::distributed::cluster) shuffle_used: Arc<AtomicBool>,
    pub(in crate::distributed::cluster) overflow_dispatched: Arc<AtomicBool>,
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
            local_parent: None,
            local_spill: None,
            coordinator_pool,
            catalog,
            static_progress: Mutex::default(),
            next_exchange: 1.into(),
            next_stage: 1.into(),
            task_origin: crate::engine::ProfileStart::now(),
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

    pub(in crate::distributed::cluster) fn check_aborted(&self) -> Result<(), DistributedError> {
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

    pub(in crate::distributed::cluster) fn record_stage_peak(&self, stage_peak: u64) {
        self.peak_memory_bytes
            .fetch_max(stage_peak, Ordering::Relaxed);
    }

    pub(in crate::distributed::cluster) fn record_stage_summary(
        &self,
        summary: StageExecutionSummary,
    ) {
        self.stage_telemetry.lock().push(summary);
    }

    pub(in crate::distributed::cluster) fn record_exchange_profile(
        &self,
        exchange_id: u64,
        profile: ExecutionProfileNode,
    ) {
        self.exchange_profiles.lock().insert(exchange_id, profile);
    }

    pub(in crate::distributed::cluster) fn record_completed_exchange(
        &self,
        exchange_id: u64,
        info: CompletedExchange,
    ) {
        self.completed_exchanges.lock().insert(exchange_id, info);
    }

    /// Returns `true` when `exchange_id` has completed execution and is confirmed to contain zero
    /// output rows (either via TCP `completed_exchanges` or local in-process `exchange_profiles`).
    pub(in crate::distributed::cluster) fn exchange_is_known_empty(
        &self,
        exchange_id: u64,
    ) -> bool {
        if let Some(ce) = self.completed_exchanges.lock().get(&exchange_id) {
            return ce.total_rows == 0;
        }
        self.exchange_profiles
            .lock()
            .get(&exchange_id)
            .is_some_and(|profile| profile.metrics.rows_out == 0)
    }

    pub fn record_object_store_exchange(&self, exchange_id: u64) {
        self.object_store_exchanges.lock().insert(exchange_id);
    }

    pub(in crate::distributed::cluster) fn is_object_store_exchange(
        &self,
        exchange_id: u64,
    ) -> bool {
        self.object_store_exchanges.lock().contains(&exchange_id)
    }

    /// Returns `true` iff `exchange_id` still hosts any local (memory or local-disk) partitions
    /// on producer workers, requiring direct-TCP reachability from downstream consumers.
    pub(in crate::distributed::cluster) fn exchange_has_local_chunks(
        &self,
        exchange_id: u64,
    ) -> bool {
        if self.is_object_store_exchange(exchange_id) {
            return false;
        }
        self.completed_exchanges
            .lock()
            .get(&exchange_id)
            .is_none_or(|ce| ce.has_local_chunks)
    }

    /// Returns `true` iff `exchange_id` overflowed at least one block to remote object storage.
    pub(in crate::distributed::cluster) fn exchange_has_remote_overflow(
        &self,
        exchange_id: u64,
    ) -> bool {
        self.completed_exchanges
            .lock()
            .get(&exchange_id)
            .is_some_and(|ce| ce.has_remote_overflow)
    }

    pub(in crate::distributed::cluster) fn source(
        &self,
        id: u64,
        input: &PhysicalPlan,
    ) -> PhysicalPlan {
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
        layouts: &super::super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning, bool) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        super::super::stage_dag::StageDag::resolve(plan, workers, self, layouts, run)
    }

    pub(in crate::distributed::cluster) fn record_failure(
        &self,
        error: DistributedError,
    ) -> DistributedError {
        self.record_first_failure(error).0
    }

    /// Records `error` unless an earlier failure is already recorded. Returns the recorded
    /// failure and whether this call recorded it, so exactly one caller cancels the workers.
    pub(in crate::distributed::cluster) fn record_first_failure(
        &self,
        error: DistributedError,
    ) -> (DistributedError, bool) {
        let mut failure = self.failure.lock();
        let first = failure.is_none();
        let recorded = failure.get_or_insert(error).clone();
        drop(failure);
        self.cancelled.store(true, Ordering::Release);
        (recorded, first)
    }
}
