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

//! Pure zero-I/O stage execution descriptors and trait seams bridging the local vectorized
//! kernel (`goose-exec`) with distributed stage scheduling and shuffle transport.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::error::ExecError;

/// Maximum split/slice count assigned statically in the initial stage launch (`0` Lease RPCs).
pub const STATIC_LEASE_THRESHOLD: usize = 100;

/// Coordinator events emitted at distributed execution and fragment boundaries.
#[derive(Debug)]
pub enum DispatchEvent<'a> {
    Started,
    LayoutRepair {
        exchange: u64,
        operator: &'static str,
        required: &'a goose_ir::Partitioning,
    },
    Restart {
        reason: &'static str,
        error: goose_ir::ErrorCode,
        remaining_workers: usize,
    },
    Fragment {
        stage: u64,
        shard: usize,
        attempt: Option<u64>,
        address: &'a str,
        replay: bool,
    },
}

/// Callback observer receiving [`DispatchEvent`] notifications for one distributed job.
#[derive(Clone, Debug)]
pub struct DispatchObserver {
    pub job: Arc<str>,
    pub emit: fn(&str, u64, DispatchEvent<'_>),
}

/// Granularity of dynamically leased scan work units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum WorkLeaseUnitKind {
    /// Unit IDs index the shared zero-footer-IO file/stripe listing from `plan_worker_files`.
    Files,
    /// Unit IDs index the shared morsel listing from `plan_morsels_for_drivers`.
    Morsels,
}

/// Guided Self-Scheduling dynamic work lease attached to a distributed scan stage.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct WorkLeaseSpec {
    /// Coordinator `WorkLeaseServer` endpoint on `RpcLane::Control`.
    pub server_addr: String,
    /// Job identifier for `WireMessage::LeaseWork`.
    pub job_id: u64,
    /// Stage identifier for `WireMessage::LeaseWork`.
    pub stage_id: u64,
    /// Whether unit IDs address files/stripes or individual morsels.
    pub unit_kind: WorkLeaseUnitKind,
    /// Initial split/file IDs piggybacked in `RunStage` (0 initial RTT).
    pub initial_units: Vec<u32>,
    /// Total shared unit count across the stage.
    pub total_units: u32,
    /// True when every unit was assigned statically (`0` dynamic Lease RPCs).
    pub is_static: bool,
}

/// Cross-stage typed scalar or multi-column composite 64-bit hash Bloom pushed to a stage scan.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StageScanBloom {
    /// Target table name matching `TableScanSpec::table_name`.
    pub table_name: String,
    /// Scan schema column indices (`len == 1` for single-column scalar Bloom; `len >= 2` for
    /// multi-column composite equality key Bloom).
    pub col_slots: Vec<u32>,
    /// Optional UTF-8 bounds (`(min, max)`) for single-column `Utf8` native runtime filters.
    pub utf8_bounds: Option<(String, String)>,
    /// True when the build side emitted zero non-null rows (rejects every scan row).
    pub is_empty: bool,
    /// Power-of-two blocked 64-bit Bloom words.
    pub words: Arc<Vec<u64>>,
}

/// Coordinator-selected inputs to split enumeration, shared by every stage participant.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StageSplitPolicy {
    /// Healthy physical identities in logical shard order, frozen across fragment replay.
    pub worker_ring: Arc<[u64]>,
    /// A replay on a different physical cache may hit existing pages but must not displace its
    /// owner's data.
    pub replay_off_owner: bool,
    pub all_loopback: bool,
    pub base_morsel_size: usize,
    #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
    pub target_morsel_bytes: usize,
    pub target_drivers: usize,
    /// Optional dynamic work-lease assignment for straggler-resistant distributed scans.
    pub work_lease: Option<WorkLeaseSpec>,
    /// Cross-stage typed scalar and multi-column composite Bloom filters pushed to scans.
    pub extended_scan_blooms: Vec<StageScanBloom>,
    /// When `Some(limit)`, a non-streaming root stage spills terminal result batches above
    /// `limit` bytes into `ShufflePartitionStore` so the coordinator pulls pages via
    /// `ResultPartitionPager` under bounded memory instead of buffering one huge `StageResult`.
    pub result_page_inline_threshold_bytes: Option<u64>,
}

/// Per-driver streaming stage output writer feeding an outgoing shuffle exchange.
pub trait StageDriverWriter: Send {
    fn push(&mut self, batch: RowVector) -> exn::Result<(), ExecError>;
    fn finish(self: Box<Self>) -> exn::Result<(), ExecError>;
}

/// Producer-side streaming shuffle sink passed into [`crate::engine::execute_streaming_stage`].
pub trait StageShuffleSink: Sync {
    fn concurrent_writers(&self) -> bool;
    fn writer_capacity(&self) -> usize;
    fn needs_reproducible_output(&self) -> bool;
    fn boxed_writer<'a>(&'a self) -> Box<dyn StageDriverWriter + 'a>;
}

/// Dynamically leased work-unit cursor injected into worker stage execution.
pub trait StageWorkLease: Send + Sync {
    fn next_unit(&self) -> exn::Result<Option<u32>, ExecError>;
    fn next_batch(&self, max_units: usize) -> exn::Result<Vec<u32>, ExecError>;
}

/// Opens a [`StageWorkLease`] consumer for a stage scan's [`WorkLeaseSpec`].
pub trait StageWorkLeaseOpener: Send + Sync {
    fn open_work_lease(
        &self,
        lease: &WorkLeaseSpec,
        shard: u32,
        cancelled: Arc<AtomicBool>,
    ) -> Arc<dyn StageWorkLease>;
}

/// Pure in-memory static work-lease queue used when `WorkLeaseSpec::is_static` holds without
/// an external RPC opener.
pub struct StaticWorkLease {
    units: Mutex<VecDeque<u32>>,
}

impl StaticWorkLease {
    pub(crate) fn new(initial_units: Vec<u32>) -> Self {
        Self {
            units: Mutex::new(VecDeque::from(initial_units)),
        }
    }
}

impl StageWorkLease for StaticWorkLease {
    fn next_unit(&self) -> exn::Result<Option<u32>, ExecError> {
        Ok(self.units.lock().pop_front())
    }

    fn next_batch(&self, max_units: usize) -> exn::Result<Vec<u32>, ExecError> {
        let mut guard = self.units.lock();
        let take = max_units.max(1).min(guard.len());
        Ok(guard.drain(..take).collect())
    }
}
