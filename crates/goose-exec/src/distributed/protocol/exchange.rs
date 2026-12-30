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

//! Distributed exchange descriptors, bucket statistics, split policies, and scan specs.

use std::sync::Arc;

use goose_ir::Partitioning;
use goose_ir::Schema;

use crate::distributed::protocol::key_range::KeyRange;

pub(crate) struct RedactedGrants<'a>(pub(crate) &'a [goose_vector::WireGrantEntry]);

impl std::fmt::Debug for RedactedGrants<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let prefixes: Vec<std::borrow::Cow<'_, str>> = self
            .0
            .iter()
            .map(goose_vector::WireGrantEntry::redacted_prefix)
            .collect();
        f.debug_struct("Grants")
            .field("count", &self.0.len())
            .field("prefixes", &prefixes)
            .finish()
    }
}

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ObjectStoreShuffleSpec {
    pub shuffle_uri: String,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

impl std::fmt::Debug for ObjectStoreShuffleSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreShuffleSpec")
            .field(
                "shuffle_uri",
                &goose_vector::redact_wire_uri(&self.shuffle_uri),
            )
            .field("credentials", &RedactedGrants(&self.credentials))
            .finish()
    }
}

/// Per-bucket shuffle volume reported by a producer worker in `StageResult`.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct BucketStat {
    pub key_ranges: Vec<(u32, KeyRange)>,
    /// Multi-column composite equality key 64-bit hash Bloom summaries, emitted once per
    /// producer stage (aligned with `OutgoingExchange::composite_filter_keys`).
    pub composite_key_blooms: Vec<(Vec<u32>, KeyRange)>,
    /// Reservoir-sampled sort-key tuples emitted once per producer stage when
    /// `OutgoingExchange::sort_sample_exprs` is non-empty.
    pub sort_samples: Vec<crate::distributed::range_sort::SortSample>,
    pub bucket_id: u16,
    pub rows: u64,
    pub bytes: u64,
    pub digest: u64,
    pub has_null_key: bool,
    pub output: Option<ChunkRun>,
}

/// Immutable contiguous chunks of one completed producer attempt in one virtual bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ChunkRun {
    pub attempt: u64,
    pub fragment: u32,
    pub bucket: u16,
    pub count: u64,
}

/// Bucket IDs are strictly below num_buckets (u16). The final value names the
/// completion record written only after every data chunk has been acknowledged.
pub const COMPLETION_BUCKET: u16 = u16::MAX;

/// Sub-bucket chunk range `(bucket_id, chunk_offset, chunk_stride)` used by AQE skew-split to
/// partition a hot probe bucket's committed frames disjointly across `chunk_stride` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SkewChunkSlice {
    pub bucket_id: u16,
    pub chunk_offset: u16,
    pub chunk_stride: u16,
}

/// Assigned virtual buckets, optional skew slices, and pull directory for one incoming
/// `ExchangeSource` on a worker.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IncomingExchangeSpec {
    pub exchange_id: u64,
    pub total_buckets: u16,
    pub is_broadcast: bool,
    pub assigned_buckets: Vec<u16>,
    pub skew_slices: Vec<SkewChunkSlice>,
    pub committed: Vec<ChunkRun>,
    pub producer_addrs: Vec<String>,
    /// Pre-serialized `ExchangeDirectory` (`P x 8B` per producer) broadcast zero-copy to
    /// consumers for pull-based `ShufflePartitionStore` exchanges.
    pub pull_directory: Option<Arc<[u8]>>,
    /// True when pulling from a concurrently executing producer stage (pipelined-over-pull).
    pub pipelined: bool,
    /// Globally reduced empty/NULL facts for hash-partitioned uncorrelated `LeftMarkIn` builds.
    pub membership_facts: Option<crate::operators::subquery_join::BuildDomainFacts>,
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct OutgoingExchange {
    /// Columns to summarize during shuffle: `(column_slot, membership_words)`.
    /// `membership_words == 0` tracks only `min`/`max`/presence for range bounds.
    pub filter_keys: Vec<(u32, u32)>,
    /// Multi-column composite equality keys to summarize into 64-bit hash Blooms:
    /// `(column_slots, membership_words)`.
    pub composite_filter_keys: Vec<(Vec<u32>, u32)>,
    /// True when producers must track whether any active row has a NULL hash key 0.
    pub track_null_key: bool,
    /// Optional sort-key expressions to reservoir-sample during shuffle for downstream
    /// sampled range-partitioned global sorting.
    pub sort_sample_exprs: Vec<goose_ir::SortExpr>,
    /// Optional ordered range-partition specification overriding `partitioning` during scatter.
    pub range_partition: Option<Box<crate::distributed::range_sort::RangePartitionSpec>>,
    pub attempt: Option<u64>,
    pub local_target_idx: Option<usize>,
    pub exchange_id: u64,
    pub partitioning: Partitioning,
    pub target_addrs: Vec<String>,
    pub num_buckets: u16,
    pub bucket_owners: Vec<u16>,
    pub wire_compression: crate::ShuffleWireCompression,
    pub stream_overlap: bool,
    pub object_store: Option<ObjectStoreShuffleSpec>,
    /// Optional remote object store used for three-tier reservoir overflow (`Memory -> Local Disk
    /// -> S3 Overflow`) in `ShuffleMode::Auto` on direct-TCP clusters.
    pub overflow_object_store: Option<ObjectStoreShuffleSpec>,
}

impl OutgoingExchange {
    pub(crate) fn profile_receiver(&self, bucket: usize) -> Option<u32> {
        if matches!(self.partitioning, Partitioning::Broadcast) {
            None
        } else {
            self.bucket_owners.get(bucket).copied().map(u32::from)
        }
    }
    pub fn for_targets(
        exchange_id: u64,
        partitioning: Partitioning,
        target_addrs: Vec<String>,
        hash_buckets: usize,
        object_store: Option<ObjectStoreShuffleSpec>,
        wire_compression: crate::ShuffleWireCompression,
    ) -> Self {
        let num_targets = target_addrs.len().max(1);
        let num_buckets = match &partitioning {
            Partitioning::Single | Partitioning::Broadcast => 1u16,
            Partitioning::RoundRobin(n) => (*n).min(num_targets).clamp(1, u16::MAX as usize) as u16,
            Partitioning::Hash(_, _) => hash_buckets.clamp(1, u16::MAX as usize) as u16,
        };
        let bucket_owners: Vec<u16> =
            if object_store.is_some() && usize::from(num_buckets) > num_targets {
                // Assign contiguous bucket blocks per consumer so producer flushes emit each
                // consumer's frames back-to-back inside the packed segment for range coalescing.
                let nb = usize::from(num_buckets).max(1);
                (0..num_buckets)
                    .map(|b| ((usize::from(b) * num_targets) / nb) as u16)
                    .collect()
            } else {
                (0..num_buckets)
                    .map(|b| (b as usize % num_targets) as u16)
                    .collect()
            };
        Self {
            filter_keys: Vec::new(),
            composite_filter_keys: Vec::new(),
            track_null_key: false,
            sort_sample_exprs: Vec::new(),
            range_partition: None,
            attempt: None,
            local_target_idx: None,
            exchange_id,
            partitioning,
            target_addrs,
            num_buckets,
            bucket_owners,
            wire_compression,
            stream_overlap: false,
            object_store,
            overflow_object_store: None,
        }
    }
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanCreditEndpoint {
    pub addr: String,
    pub instance: u64,
}

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct EncodedStageScan {
    pub table_name: String,
    pub schema: Schema,
    pub kind_tag: u8,
    /// Source descriptor, held once for every worker of the stage. A stage frame carries it
    /// after the control message (see `WireMessage::payload_parts`).
    #[rkyv(with = AfterControlMessage)]
    pub payload: Arc<[u8]>,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

impl std::fmt::Debug for EncodedStageScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedStageScan")
            .field("table_name", &self.table_name)
            .field("schema", &self.schema)
            .field("kind_tag", &self.kind_tag)
            .field("payload_len", &self.payload.len())
            .field("credentials", &RedactedGrants(&self.credentials))
            .finish()
    }
}

/// Leaves a payload out of the `rkyv` control message of a stage frame, whose sender appends
/// it and whose decoder restores it.
pub(crate) struct AfterControlMessage;

impl rkyv::with::ArchiveWith<Arc<[u8]>> for AfterControlMessage {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &Arc<[u8]>, _: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        out.write(());
    }
}

impl<S: rkyv::rancor::Fallible + ?Sized> rkyv::with::SerializeWith<Arc<[u8]>, S>
    for AfterControlMessage
{
    fn serialize_with(_: &Arc<[u8]>, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok(())
    }
}

impl<D: rkyv::rancor::Fallible + ?Sized> rkyv::with::DeserializeWith<(), Arc<[u8]>, D>
    for AfterControlMessage
{
    fn deserialize_with(_: &(), _: &mut D) -> Result<Arc<[u8]>, D::Error> {
        Ok(Arc::default())
    }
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
