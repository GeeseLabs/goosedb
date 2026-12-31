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

use std::ops::Deref;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::ErrorReport;

use crate::distributed::DistributedError;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::FetchChunkRequest;
use crate::distributed::partition_store::FetchChunkResponse;
use crate::distributed::partition_store::FetchStatus;
use crate::distributed::protocol::buf::BufReader;
use crate::distributed::protocol::buf::BufWriter;
pub use crate::distributed::protocol::exchange::BucketStat;
pub use crate::distributed::protocol::exchange::COMPLETION_BUCKET;
pub use crate::distributed::protocol::exchange::ChunkRun;
pub use crate::distributed::protocol::exchange::EncodedStageScan;
pub use crate::distributed::protocol::exchange::IncomingExchangeSpec;
pub use crate::distributed::protocol::exchange::ObjectStoreShuffleSpec;
pub use crate::distributed::protocol::exchange::OutgoingExchange;
use crate::distributed::protocol::exchange::RedactedGrants;
pub use crate::distributed::protocol::exchange::ScanCreditEndpoint;
pub use crate::distributed::protocol::exchange::SkewChunkSlice;
use crate::distributed::protocol::exchange::StageSplitPolicy;
pub use crate::distributed::protocol::key_range::KeyRange;
pub(crate) use crate::distributed::protocol::key_range::TypedBounds;
use crate::distributed::protocol::plan_codec::decode_rkyv_bytes;
use crate::distributed::protocol::plan_codec::encode_rkyv_bytes;
use crate::distributed::protocol::validate::validate_wire_message;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;

/// Shared committed frame whose backing owner may hold a memory reservation.
/// An incoming encoded RPC frame can expose its body without copying it.
#[derive(Clone)]
pub struct ChunkPayload {
    owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
    offset: usize,
    len: usize,
    pub(crate) reserved: bool,
}

impl ChunkPayload {
    pub(crate) fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        let len = owner.as_ref().len();
        Self {
            owner: Arc::new(owner),
            offset: 0,
            reserved: false,
            len,
        }
    }

    pub(crate) fn from_arc_vec(bytes: Arc<Vec<u8>>) -> Self {
        let len = bytes.len();
        Self {
            owner: bytes,
            offset: 0,
            reserved: false,
            len,
        }
    }

    pub(crate) fn from_reserved(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        Self {
            reserved: true,
            ..Self::from_owner(owner)
        }
    }

    // The transport owns the receive reservation until the last frame slice drops.
    pub(crate) fn from_arc_slice(
        owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
        offset: usize,
        len: usize,
    ) -> Self {
        Self {
            owner,
            offset,
            len,
            reserved: true,
        }
    }
}

impl From<Vec<u8>> for ChunkPayload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from_owner(bytes)
    }
}

impl Deref for ChunkPayload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.owner.as_ref().as_ref()[self.offset..self.offset + self.len]
    }
}

impl std::fmt::Debug for ChunkPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkPayload")
            .field("len", &self.len())
            .finish()
    }
}

/// Physical transport lane separating low-latency control messages from stage execution
/// and bulk shuffle data fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum RpcLane {
    /// Heartbeats, job open/cancel/clear, dynamic work leases, progress, and runtime filters.
    #[default]
    Control,
    /// Blocking stage execution (`RunStage`, `RunSinkStage`, compaction, coalescing).
    Stage,
    /// Bulk pull-based shuffle partition fetches (`FetchShuffleChunk`).
    Data,
}

/// Rejects bulk data-plane variants inside `rkyv` control frames: `StageResultBatch`,
/// `FetchShuffleChunkReply`, and `FetchShuffleBatchReply` always use their dedicated
/// zero-copy raw framing tags (`RESULT_BATCH_TAG`, `FETCH_SHUFFLE_CHUNK_REPLY_TAG`,
/// `FETCH_SHUFFLE_BATCH_REPLY_TAG`).
struct RejectBulkInRkyv;

impl<T> rkyv::with::ArchiveWith<T> for RejectBulkInRkyv {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &T, _: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        out.write(());
    }
}

impl<T, S> rkyv::with::SerializeWith<T, S> for RejectBulkInRkyv
where
    S: rkyv::rancor::Fallible + ?Sized,
    S::Error: rkyv::rancor::Source,
{
    fn serialize_with(_: &T, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Err(<S::Error as rkyv::rancor::Source>::new(
            goose_ir::rkyv_ext::WireDecodeError(
                "Bulk shuffle data frame must use raw zero-copy framing",
            ),
        ))
    }
}

impl<T, D> rkyv::with::DeserializeWith<(), T, D> for RejectBulkInRkyv
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize_with(_: &(), _: &mut D) -> Result<T, D::Error> {
        Err(<D::Error as rkyv::rancor::Source>::new(
            goose_ir::rkyv_ext::WireDecodeError(
                "Bulk shuffle data frame must use raw zero-copy framing",
            ),
        ))
    }
}

/// Coordinator and worker messages. Declaration order determines the rkyv wire tags.
#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum WireMessage {
    Authenticate {
        token: crate::distributed::transport::RpcAuthToken,
    },

    ChargeScanBytes {
        job_id: u64,
        worker: String,
        bytes: u64,
        desired_bytes: u64,
        refund_bytes: u64,
    },
    ScanCreditGranted {
        granted_bytes: u64,
    },

    ShuffleProfile {
        instance_id: u64,
        active_tasks: u32,
        #[rkyv(with = rkyv::with::AsBox)]
        edges: crate::metrics::shuffle::ShuffleProfile,
    },

    OpenJob {
        required_udfs: Vec<goose_ir::FunctionId>,
        profile_shuffle: bool,
        job_id: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        scan_credit: Option<(String, ScanCreditEndpoint)>,
        #[rkyv(with = rkyv::with::AsBox)]
        read_limits: goose_vector::ReadLimits,
    },
    CancelJob {
        job_id: u64,
    },

    StageResultBatch {
        #[rkyv(with = RejectBulkInRkyv)]
        bytes: ChunkPayload,
    },
    ResultCredit,
    StopResultStream,

    RunStage {
        stream_results: bool,
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,

        plan: Arc<PhysicalPlan>,
        stage_scans: Vec<EncodedStageScan>,

        outgoing: Option<Box<OutgoingExchange>>,
        #[rkyv(with = rkyv::with::AsBox)]
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,

        #[rkyv(with = rkyv::with::AsBox)]
        split_policy: Option<StageSplitPolicy>,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        /// Bounds this attempt of the stage; a recovery attempt may end before the query.
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
        /// The query's own deadline. Shuffle transfers of the stage's output stop with it,
        /// never with an earlier attempt-specific `deadline`.
        #[rkyv(with = rkyv::with::AsBox)]
        query_deadline: goose_vector::QueryDeadline,
        #[rkyv(with = rkyv::with::AsBox)]
        max_scan_bytes: Option<u64>,

        tenant: goose_ir::TenantTag,
        /// Identifies this execution of the fragment to [`Self::CancelAttempt`].
        #[rkyv(with = rkyv::with::AsBox)]
        attempt: Option<u64>,
    },
    StageResult {
        #[rkyv(with = rkyv::with::AsBox)]
        task_path: Option<goose_ir::task_path::Sample>,
        #[rkyv(with = rkyv::with::AsBox)]
        progress: goose_vector::WorkerScanSnapshot,

        batches_bytes: Vec<u8>,
        #[rkyv(with = rkyv::with::AsBox)]
        profile: ExecutionProfileNode,

        peak_memory_bytes: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        effective_memory_limit_bytes: Option<u64>,

        bucket_stats: Vec<BucketStat>,
        /// Compact `P x 8B` byte-offset table emitted by pull-based `ShufflePartitionStore`
        /// producers for zero-copy coordinator directory broadcast.
        #[rkyv(with = rkyv::with::AsBox)]
        partition_table: Option<CompactPartitionTable>,
    },

    ReadStaticProgress {
        job_id: u64,
    },
    StaticProgress {
        #[rkyv(with = rkyv::with::AsBox)]
        sample: goose_vector::WorkerScanSnapshot,
    },

    ClearJob {
        job_id: u64,
    },
    Ack,
    Error {
        code: ErrorCode,
        message: String,
        report: Option<Box<ErrorReport>>,
    },

    Shutdown,
    Ping {
        version: u32,
    },

    PreparePipelineStage {
        job_id: u64,
        stage_id: u64,
        reserve: bool,
        tenant: goose_ir::TenantTag,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
    },
    PipelineBusy,

    ReadWorkerSlots {
        after: u64,
    },
    WorkerSlots {
        instance_id: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        snapshot: crate::distributed::slots::SlotSnapshot,
    },

    Pong {
        instance_id: u64,
        cpu_cores: u32,
        slot_capacity: u32,
        active_tasks: u32,
    },

    RunSinkStage {
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,
        run_id: String,

        plan: Arc<PhysicalPlan>,
        stage_scans: Vec<EncodedStageScan>,
        sink_credentials: Vec<goose_vector::WireGrantEntry>,

        #[rkyv(with = rkyv::with::AsBox)]
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a sink stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,

        #[rkyv(with = rkyv::with::AsBox)]
        split_policy: Option<StageSplitPolicy>,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
        #[rkyv(with = rkyv::with::AsBox)]
        max_scan_bytes: Option<u64>,

        tenant: goose_ir::TenantTag,
    },
    SinkStageResult {
        #[rkyv(with = rkyv::with::AsBox)]
        task_path: Option<goose_ir::task_path::Sample>,
        #[rkyv(with = rkyv::with::AsBox)]
        progress: goose_vector::WorkerScanSnapshot,

        outcomes_json: Vec<u8>,
        #[rkyv(with = rkyv::with::AsBox)]
        profile: ExecutionProfileNode,

        peak_memory_bytes: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        effective_memory_limit_bytes: Option<u64>,
    },

    CompactionTaskResult {
        outcome_json: Vec<u8>,
    },

    /// Tier-1 object-store shuffle coalescing task merging a group of committed producer
    /// segments into one coalesced segment without decoding row payloads.
    CoalesceShuffleSegments {
        job_id: u64,
        exchange_id: u64,
        output_attempt: u64,
        output_fragment: u32,
        num_buckets: u16,
        bucket_owners: Vec<u16>,
        input_runs: Vec<ChunkRun>,
        #[rkyv(with = rkyv::with::AsBox)]
        object_store: ObjectStoreShuffleSpec,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
    },
    /// Committed chunk runs produced by one Tier-1 object-store shuffle coalescing task.
    CoalescedShuffleResult {
        runs: Vec<ChunkRun>,
    },

    /// Upgrades a freshly authenticated TCP connection to the isolated `RpcLane::Data`
    /// pull-shuffle fetch server, removing it permanently from the control-plane reactor.
    OpenDataChannel,
    /// Confirms the socket has been transferred to the worker's isolated `DataFetchServer`.
    OpenDataChannelAck,

    /// Pull-based byte-range fetch request over `RpcLane::Data`.
    FetchShuffleChunk {
        #[rkyv(with = rkyv::with::AsBox)]
        req: FetchChunkRequest,
    },
    /// Zero-copy vectored chunk response for [`Self::FetchShuffleChunk`].
    FetchShuffleChunkReply {
        #[rkyv(with = RejectBulkInRkyv)]
        resp: FetchChunkResponse,
    },

    /// Batched pull-based byte-range fetch request over `RpcLane::Data` targeting one producer.
    FetchShuffleBatch {
        /// Shared response byte cap across all `reqs` in this batch.
        max_total_bytes: u32,
        /// Stop after the first response whose status is not `FetchStatus::Eof`.
        stop_on_incomplete: bool,
        reqs: Vec<FetchChunkRequest>,
    },
    /// Zero-copy vectored chunk responses for a processed prefix of [`Self::FetchShuffleBatch`].
    FetchShuffleBatchReply {
        #[rkyv(with = RejectBulkInRkyv)]
        resps: Vec<FetchChunkResponse>,
    },

    /// Guided Self-Scheduling dynamic work-lease request sent over `RpcLane::Control`.
    LeaseWork {
        job_id: u64,
        stage_id: u64,
        worker_id: u32,
    },
    /// Guided Self-Scheduling work-lease reply containing leased split/slice IDs.
    WorkLeaseReply {
        unit_ids: Vec<u32>,
        exhausted: bool,
    },

    /// Stops one execution of a fragment and drops its output, leaving the job and its other
    /// stages untouched. Valid before, during and after the execution.
    CancelAttempt {
        job_id: u64,
        attempt: u64,
    },

    /// Scheduled form of RunCompactionTask. Keep the original wire tag for legacy callers.
    RunCompactionTaskV2 {
        job_id: u64,
        group_id: u64,
        task_json: Vec<u8>,
        tenant: goose_ir::TenantTag,
        deadline: goose_vector::QueryDeadline,
    },
}

impl std::fmt::Debug for WireMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authenticate { token } => f
                .debug_struct("Authenticate")
                .field("token", token)
                .finish(),
            Self::ChargeScanBytes {
                job_id,
                worker,
                bytes,
                desired_bytes,
                refund_bytes,
            } => f
                .debug_struct("ChargeScanBytes")
                .field("job_id", job_id)
                .field("worker", worker)
                .field("bytes", bytes)
                .field("desired_bytes", desired_bytes)
                .field("refund_bytes", refund_bytes)
                .finish(),
            Self::ScanCreditGranted { granted_bytes } => f
                .debug_struct("ScanCreditGranted")
                .field("granted_bytes", granted_bytes)
                .finish(),
            Self::ShuffleProfile {
                instance_id,
                active_tasks,
                edges,
            } => f
                .debug_struct("ShuffleProfile")
                .field("instance_id", instance_id)
                .field("active_tasks", active_tasks)
                .field("edges", edges)
                .finish(),
            Self::OpenJob {
                required_udfs,
                profile_shuffle,
                job_id,
                scan_credit,
                read_limits,
            } => f
                .debug_struct("OpenJob")
                .field("required_udfs", required_udfs)
                .field("profile_shuffle", profile_shuffle)
                .field("job_id", job_id)
                .field("scan_credit", scan_credit)
                .field("read_limits", read_limits)
                .finish(),
            Self::CancelJob { job_id } => {
                f.debug_struct("CancelJob").field("job_id", job_id).finish()
            }
            Self::StageResultBatch { bytes } => f
                .debug_struct("StageResultBatch")
                .field("bytes", bytes)
                .finish(),
            Self::ResultCredit => f.write_str("ResultCredit"),
            Self::StopResultStream => f.write_str("StopResultStream"),
            Self::RunStage {
                stream_results,
                job_id,
                stage_id,
                worker_id,
                num_workers,
                plan: _,
                stage_scans,
                outgoing,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                query_deadline,
                max_scan_bytes,
                tenant,
                attempt,
            } => f
                .debug_struct("RunStage")
                .field("stream_results", stream_results)
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .field("num_workers", num_workers)
                .field("stage_scans", stage_scans)
                .field("outgoing", outgoing)
                .field("incoming_shuffle", incoming_shuffle)
                .field(
                    "incoming_object_store_exchanges",
                    incoming_object_store_exchanges,
                )
                .field("incoming_exchanges", incoming_exchanges)
                .field("split_policy", split_policy)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .field("query_deadline", query_deadline)
                .field("max_scan_bytes", max_scan_bytes)
                .field("tenant", tenant)
                .field("attempt", attempt)
                .finish_non_exhaustive(),
            Self::StageResult {
                task_path,
                progress,
                batches_bytes,
                profile: _,
                peak_memory_bytes,
                effective_memory_limit_bytes,
                bucket_stats,
                partition_table,
            } => f
                .debug_struct("StageResult")
                .field("task_path", task_path)
                .field("progress", progress)
                .field("batches_bytes_len", &batches_bytes.len())
                .field("peak_memory_bytes", peak_memory_bytes)
                .field("effective_memory_limit_bytes", effective_memory_limit_bytes)
                .field("bucket_stats_len", &bucket_stats.len())
                .field("has_partition_table", &partition_table.is_some())
                .finish_non_exhaustive(),
            Self::ReadStaticProgress { job_id } => f
                .debug_struct("ReadStaticProgress")
                .field("job_id", job_id)
                .finish(),
            Self::StaticProgress { sample } => f
                .debug_struct("StaticProgress")
                .field("sample", sample)
                .finish(),
            Self::ClearJob { job_id } => {
                f.debug_struct("ClearJob").field("job_id", job_id).finish()
            }
            Self::Ack => f.write_str("Ack"),
            Self::Error {
                code,
                message,
                report,
            } => f
                .debug_struct("Error")
                .field("code", code)
                .field("message", message)
                .field("has_report", &report.is_some())
                .finish(),
            Self::Shutdown => f.write_str("Shutdown"),
            Self::Ping { version } => f.debug_struct("Ping").field("version", version).finish(),
            Self::PreparePipelineStage {
                job_id,
                stage_id,
                reserve,
                tenant,
                deadline,
            } => f
                .debug_struct("PreparePipelineStage")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("reserve", reserve)
                .field("tenant", tenant)
                .field("deadline", deadline)
                .finish(),
            Self::PipelineBusy => f.write_str("PipelineBusy"),
            Self::ReadWorkerSlots { after } => f
                .debug_struct("ReadWorkerSlots")
                .field("after", after)
                .finish(),
            Self::WorkerSlots {
                instance_id,
                snapshot,
            } => f
                .debug_struct("WorkerSlots")
                .field("instance_id", instance_id)
                .field("snapshot", snapshot)
                .finish(),
            Self::Pong {
                instance_id,
                cpu_cores,
                slot_capacity,
                active_tasks,
            } => f
                .debug_struct("Pong")
                .field("instance_id", instance_id)
                .field("cpu_cores", cpu_cores)
                .field("slot_capacity", slot_capacity)
                .field("active_tasks", active_tasks)
                .finish(),
            Self::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                num_workers,
                run_id,
                plan: _,
                stage_scans,
                sink_credentials,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                max_scan_bytes,
                tenant,
            } => f
                .debug_struct("RunSinkStage")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .field("num_workers", num_workers)
                .field("run_id", run_id)
                .field("stage_scans", stage_scans)
                .field("sink_credentials", &RedactedGrants(sink_credentials))
                .field("incoming_shuffle", incoming_shuffle)
                .field(
                    "incoming_object_store_exchanges",
                    incoming_object_store_exchanges,
                )
                .field("incoming_exchanges", incoming_exchanges)
                .field("split_policy", split_policy)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .field("max_scan_bytes", max_scan_bytes)
                .field("tenant", tenant)
                .finish_non_exhaustive(),
            Self::SinkStageResult {
                task_path,
                progress,
                outcomes_json,
                profile: _,
                peak_memory_bytes,
                effective_memory_limit_bytes,
            } => f
                .debug_struct("SinkStageResult")
                .field("task_path", task_path)
                .field("progress", progress)
                .field("outcomes_json_len", &outcomes_json.len())
                .field("peak_memory_bytes", peak_memory_bytes)
                .field("effective_memory_limit_bytes", effective_memory_limit_bytes)
                .finish_non_exhaustive(),
            Self::RunCompactionTaskV2 {
                job_id, task_json, ..
            } => f
                .debug_struct("RunCompactionTaskV2")
                .field("job_id", job_id)
                .field("task_json_len", &task_json.len())
                .finish(),
            Self::CompactionTaskResult { outcome_json } => f
                .debug_struct("CompactionTaskResult")
                .field("outcome_json_len", &outcome_json.len())
                .finish(),
            Self::CoalesceShuffleSegments {
                job_id,
                exchange_id,
                output_attempt,
                output_fragment,
                num_buckets,
                bucket_owners,
                input_runs,
                object_store,
                memory_limit_bytes,
                deadline,
            } => f
                .debug_struct("CoalesceShuffleSegments")
                .field("job_id", job_id)
                .field("exchange_id", exchange_id)
                .field("output_attempt", output_attempt)
                .field("output_fragment", output_fragment)
                .field("num_buckets", num_buckets)
                .field("bucket_owners_len", &bucket_owners.len())
                .field("input_runs_len", &input_runs.len())
                .field("object_store", object_store)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .finish(),
            Self::CoalescedShuffleResult { runs } => f
                .debug_struct("CoalescedShuffleResult")
                .field("runs_len", &runs.len())
                .finish(),
            Self::OpenDataChannel => f.write_str("OpenDataChannel"),
            Self::OpenDataChannelAck => f.write_str("OpenDataChannelAck"),
            Self::FetchShuffleChunk { req } => f
                .debug_struct("FetchShuffleChunk")
                .field("req", req)
                .finish(),
            Self::FetchShuffleChunkReply { resp } => f
                .debug_struct("FetchShuffleChunkReply")
                .field("resp", resp)
                .finish(),
            Self::FetchShuffleBatch {
                max_total_bytes,
                stop_on_incomplete,
                reqs,
            } => f
                .debug_struct("FetchShuffleBatch")
                .field("max_total_bytes", max_total_bytes)
                .field("stop_on_incomplete", stop_on_incomplete)
                .field("reqs_len", &reqs.len())
                .finish(),
            Self::FetchShuffleBatchReply { resps } => f
                .debug_struct("FetchShuffleBatchReply")
                .field("resps_len", &resps.len())
                .finish(),
            Self::LeaseWork {
                job_id,
                stage_id,
                worker_id,
            } => f
                .debug_struct("LeaseWork")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .finish(),
            Self::WorkLeaseReply {
                unit_ids,
                exhausted,
            } => f
                .debug_struct("WorkLeaseReply")
                .field("unit_ids_len", &unit_ids.len())
                .field("exhausted", exhausted)
                .finish(),
            Self::CancelAttempt { job_id, attempt } => f
                .debug_struct("CancelAttempt")
                .field("job_id", job_id)
                .field("attempt", attempt)
                .finish(),
        }
    }
}

/// Current worker RPC envelope version.
pub const PROTOCOL_VERSION: u32 = 3;

/// Peers must agree on the derived `rkyv` control layout and the stage frame layout. Every
/// control and stage frame ends with this tag.
const WORKER_LAYOUT: [u8; 4] = *b"XAR3";

pub(crate) fn incompatible_version(peer: u32) -> DistributedError {
    DistributedError::data_corruption(format!(
        "Incompatible distributed protocol version {peer}, expected {PROTOCOL_VERSION}"
    ))
}

impl WireMessage {
    pub fn ping() -> Self {
        Self::Ping {
            version: PROTOCOL_VERSION,
        }
    }

    pub fn stage_tenant(&self) -> goose_ir::TenantTag {
        match self {
            Self::RunCompactionTaskV2 { tenant, .. }
            | Self::RunStage { tenant, .. }
            | Self::RunSinkStage { tenant, .. } => tenant.clone(),
            _ => goose_ir::TenantTag::default(),
        }
    }

    pub(crate) fn stage_scan_limit(&self) -> Option<u64> {
        match self {
            Self::RunStage { max_scan_bytes, .. } | Self::RunSinkStage { max_scan_bytes, .. } => {
                *max_scan_bytes
            }
            _ => None,
        }
    }

    pub(crate) fn stage_deadline(&self) -> goose_vector::QueryDeadline {
        match self {
            Self::RunCompactionTaskV2 { deadline, .. }
            | Self::PreparePipelineStage { deadline, .. }
            | Self::RunStage { deadline, .. }
            | Self::RunSinkStage { deadline, .. } => *deadline,
            _ => Default::default(),
        }
    }

    /// The deadline of the query a stage belongs to, which outlives a recovery attempt's own.
    pub(crate) fn query_deadline(&self) -> goose_vector::QueryDeadline {
        match self {
            Self::RunStage { query_deadline, .. } => *query_deadline,
            _ => self.stage_deadline(),
        }
    }

    /// Classifies this message into its physical transport lane (`Control`, `Stage`, or `Data`).
    pub fn lane(&self) -> RpcLane {
        match self {
            Self::OpenDataChannel
            | Self::OpenDataChannelAck
            | Self::FetchShuffleChunk { .. }
            | Self::FetchShuffleChunkReply { .. }
            | Self::FetchShuffleBatch { .. }
            | Self::FetchShuffleBatchReply { .. } => RpcLane::Data,
            _ if self.is_blocking_stage_message() => RpcLane::Stage,
            _ => RpcLane::Control,
        }
    }

    /// These leaf handlers can wait for a bulk transfer.
    pub(crate) fn transfers_shuffle(&self) -> bool {
        matches!(
            self,
            Self::FetchShuffleChunk { .. } | Self::FetchShuffleBatch { .. }
        )
    }

    /// The job of a pull-shuffle transfer request.
    pub(crate) fn transfer_job(&self) -> Option<u64> {
        match self {
            Self::FetchShuffleChunk { req } => Some(req.job_id),
            Self::FetchShuffleBatch { reqs, .. } => reqs.first().map(|r| r.job_id),
            _ => None,
        }
    }

    pub(crate) fn drains_job(&self) -> bool {
        matches!(self, Self::CancelJob { .. } | Self::ClearJob { .. })
    }

    pub(crate) fn stage_identity(&self) -> Option<(u64, u64)> {
        match self {
            Self::RunCompactionTaskV2 {
                job_id, group_id, ..
            } => Some((*job_id, *group_id)),
            Self::CoalesceShuffleSegments { job_id, .. } => Some((*job_id, 0)),
            Self::RunStage {
                job_id, stage_id, ..
            }
            | Self::RunSinkStage {
                job_id, stage_id, ..
            } => Some((*job_id, *stage_id)),
            _ => None,
        }
    }

    pub(crate) fn is_blocking_stage_message(&self) -> bool {
        self.stage_identity().is_some()
    }

    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code,
            message: message.into(),
            report: None,
        }
    }

    pub fn from_distributed(err: DistributedError) -> Self {
        Self::Error {
            code: err.code,
            message: err.message,
            report: err.report,
        }
    }

    fn stage_scans(&self) -> Option<&[EncodedStageScan]> {
        match self {
            Self::RunStage { stage_scans, .. } | Self::RunSinkStage { stage_scans, .. } => {
                Some(stage_scans)
            }
            _ => None,
        }
    }

    /// Splits this message's frame into bytes built for this send and slices it borrows, so
    /// retained result bytes and the scan payloads shared by a stage's workers are written to
    /// each socket without a copy.
    pub(crate) fn payload_parts(&self) -> (Vec<u8>, Vec<&[u8]>) {
        if let Self::StageResultBatch { bytes } = self {
            let mut header = BufWriter::new();
            header.u8(Self::RESULT_BATCH_TAG);
            header.u32(bytes.len() as u32);
            return (header.buf, vec![bytes]);
        }
        let Some(scans) = self.stage_scans() else {
            return (self.encode(), Vec::new());
        };
        // The transport rejects a frame above its size limit, far below `u32::MAX`.
        let control = encode_rkyv_bytes(self);
        let mut header = BufWriter::new();
        header.u8(Self::STAGE_FRAME_TAG);
        header.u32(PROTOCOL_VERSION);
        header.u32(scans.len() as u32);
        header.u32(control.len() as u32);
        for scan in scans {
            header.u32(scan.payload.len() as u32);
        }
        header.buf.extend_from_slice(&control);
        let shared = scans
            .iter()
            .map(|scan| &*scan.payload)
            .chain([&WORKER_LAYOUT[..]])
            .collect();
        (header.buf, shared)
    }

    /// Single derived `rkyv` control-frame tag (`b'R'`). Bulk data-plane replies keep their
    /// dedicated zero-copy raw tags so `transport::framing` can schedule and scatter-gather
    /// `ChunkPayload` slices without copying.
    const RKYV_FRAME_TAG: u8 = b'R';
    /// `RunStage` and `RunSinkStage`: the control message and, after it, each scan's payload.
    const STAGE_FRAME_TAG: u8 = b'S';
    pub(crate) const RESULT_BATCH_TAG: u8 = 76;
    const RESULT_CREDIT_TAG: u8 = 77;
    const STOP_RESULT_STREAM_TAG: u8 = 78;
    pub(crate) const FETCH_SHUFFLE_CHUNK_REPLY_TAG: u8 = 91;
    pub(crate) const FETCH_SHUFFLE_BATCH_REPLY_TAG: u8 = 95;
    pub(crate) const MAX_FETCH_BATCH_REQS: usize = 256;

    /// Returns `true` when `tag` identifies a bulk shuffle/result-batch data frame.
    pub(crate) fn is_data_bulk_tag(tag: u8) -> bool {
        matches!(
            tag,
            Self::RESULT_BATCH_TAG
                | Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG
                | Self::FETCH_SHUFFLE_BATCH_REPLY_TAG
        )
    }

    /// Returns `true` when an encoded [`WireMessage`] payload carries a bulk data or stage frame
    /// that should be subject to outbound data-queue backpressure rather than the high-priority
    /// control lane.
    pub fn is_bulk_payload(payload: &[u8]) -> bool {
        payload
            .first()
            .copied()
            .is_some_and(|tag| Self::is_data_bulk_tag(tag) || tag == Self::STAGE_FRAME_TAG)
    }

    pub(crate) fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError> {
        let payload = owner.as_ref();
        match payload.first().copied() {
            Some(Self::FETCH_SHUFFLE_BATCH_REPLY_TAG) => {
                if payload.len() < 5 {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated fetch shuffle batch reply header"
                    ));
                }
                let resp_count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
                let mut pos = 5usize;
                if resp_count > Self::MAX_FETCH_BATCH_REQS
                    || resp_count > (payload.len() - pos) / 13
                {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid fetch shuffle batch reply count"
                    ));
                }
                let mut resp_meta = Vec::with_capacity(resp_count);
                for _ in 0..resp_count {
                    resp_meta.push(parse_fetch_resp_spans(payload, &mut pos)?);
                }
                if pos != payload.len() {
                    exn::bail!(DistributedError::data_corruption(
                        "Trailing bytes in fetch shuffle batch reply"
                    ));
                }
                let owner: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(owner);
                let resps = resp_meta
                    .into_iter()
                    .map(|parsed| parsed.materialize(&owner))
                    .collect();
                Ok(Self::FetchShuffleBatchReply { resps })
            }
            Some(Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG) => {
                let mut pos = 1usize;
                let parsed = parse_fetch_resp_spans(payload, &mut pos)?;
                if pos != payload.len() {
                    exn::bail!(DistributedError::data_corruption(
                        "Trailing bytes in fetch shuffle chunk reply"
                    ));
                }
                let owner: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(owner);
                Ok(Self::FetchShuffleChunkReply {
                    resp: parsed.materialize(&owner),
                })
            }
            Some(Self::RESULT_BATCH_TAG) => {
                let mut header = BufReader::new(&payload[1..]);
                let len = header.u32()? as usize;
                if len != header.remaining() {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid result batch length"
                    ));
                }
                Ok(Self::StageResultBatch {
                    bytes: ChunkPayload::from_arc_slice(Arc::new(owner), 5, len),
                })
            }
            _ => Self::decode(payload),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            WireMessage::StageResultBatch { bytes } => {
                let mut w = BufWriter::new();
                w.u8(Self::RESULT_BATCH_TAG);
                w.bytes(bytes);
                return w.buf;
            }
            WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. } => {
                let (mut frame, shared) = self.payload_parts();
                shared.iter().for_each(|part| frame.extend_from_slice(part));
                return frame;
            }
            WireMessage::ResultCredit => return vec![Self::RESULT_CREDIT_TAG],
            WireMessage::StopResultStream => return vec![Self::STOP_RESULT_STREAM_TAG],
            WireMessage::FetchShuffleChunkReply { resp } => {
                let mut w = BufWriter::new();
                w.u8(Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG);
                write_fetch_chunk_resp(&mut w, resp);
                return w.buf;
            }
            WireMessage::FetchShuffleBatchReply { resps } => {
                let mut w = BufWriter::new();
                w.u8(Self::FETCH_SHUFFLE_BATCH_REPLY_TAG);
                w.write_slice(resps, write_fetch_chunk_resp);
                return w.buf;
            }
            _ => {}
        }

        let version = match self {
            WireMessage::Ping { version } => *version,
            _ => PROTOCOL_VERSION,
        };
        let body = if let WireMessage::Error {
            code,
            message,
            report: Some(report),
        } = self
        {
            let mut bounded = (**report).clone();
            bounded.code = *code;
            bounded.category = code.category();
            bounded.retryable = code.is_retryable();
            bounded.message = message.clone();
            bounded.enforce_bounds();
            let normalized = WireMessage::Error {
                code: *code,
                message: message.clone(),
                report: Some(Box::new(bounded)),
            };
            encode_rkyv_bytes(&normalized)
        } else {
            encode_rkyv_bytes(self)
        };

        let mut out = Vec::with_capacity(1 + 4 + body.len() + 4);
        out.push(Self::RKYV_FRAME_TAG);
        out.extend_from_slice(&version.to_le_bytes());
        out.extend_from_slice(&body);
        out.extend_from_slice(&WORKER_LAYOUT);
        out
    }

    pub fn decode(data: &[u8]) -> exn::Result<Self, DistributedError> {
        let Some(&tag) = data.first() else {
            exn::bail!(DistributedError::data_corruption("EOF reading wire tag"));
        };
        match tag {
            Self::RESULT_BATCH_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let bytes = r.bytes()?.into();
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::StageResultBatch { bytes })
            }
            Self::RESULT_CREDIT_TAG => {
                if data.len() != 1 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::ResultCredit)
            }
            Self::STOP_RESULT_STREAM_TAG => {
                if data.len() != 1 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::StopResultStream)
            }
            Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let resp = read_fetch_chunk_resp(&mut r)?;
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::FetchShuffleChunkReply { resp })
            }
            Self::FETCH_SHUFFLE_BATCH_REPLY_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let resps = r.read_vec(read_fetch_chunk_resp)?;
                if resps.len() > Self::MAX_FETCH_BATCH_REQS {
                    exn::bail!(DistributedError::data_corruption(
                        "Fetch shuffle batch reply count exceeds limit"
                    ));
                }
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::FetchShuffleBatchReply { resps })
            }
            Self::RKYV_FRAME_TAG => {
                if data.len() < 9 {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated wire frame header or layout trailer"
                    ));
                }
                let version = u32::from_le_bytes(data[1..5].try_into().unwrap());
                let mut msg: WireMessage = decode_rkyv_bytes(strip_layout(&data[5..])?)?;
                if msg.stage_scans().is_some() {
                    exn::bail!(DistributedError::data_corruption(
                        "Stage request must use stage framing"
                    ));
                }
                match &msg {
                    WireMessage::Ping { version: ping_v } => {
                        if *ping_v != version {
                            return Err(incompatible_version(version).into());
                        }
                    }
                    _ => {
                        if version != PROTOCOL_VERSION {
                            return Err(incompatible_version(version).into());
                        }
                    }
                }
                validate_wire_message(&mut msg)?;
                Ok(msg)
            }
            Self::STAGE_FRAME_TAG => {
                let mut msg = decode_stage_frame(strip_layout(&data[1..])?)?;
                validate_wire_message(&mut msg)?;
                Ok(msg)
            }
            t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
                "Incompatible worker layout (unknown wire tag {t}); use matching worker and coordinator versions"
            )))),
        }
    }
}

/// Removes the layout tag that ends a control or stage frame.
fn strip_layout(frame: &[u8]) -> exn::Result<&[u8], DistributedError> {
    match frame.split_last_chunk() {
        Some((body, &WORKER_LAYOUT)) => Ok(body),
        _ => exn::bail!(DistributedError::data_corruption(
            "Incompatible worker layout"
        )),
    }
}

/// Decodes a stage frame after its tag: the protocol version, the scan count, the control
/// message length, each scan payload's length, the control message and the payloads.
fn decode_stage_frame(frame: &[u8]) -> exn::Result<WireMessage, DistributedError> {
    let truncated = || DistributedError::data_corruption("Truncated stage frame");
    let u32_at = |at: usize| {
        let bytes = frame.get(at..)?.first_chunk()?;
        Some(u32::from_le_bytes(*bytes))
    };
    let version = u32_at(0).ok_or_else(truncated)?;
    if version != PROTOCOL_VERSION {
        return Err(incompatible_version(version).into());
    }
    let count = u32_at(4).ok_or_else(truncated)? as usize;
    let control_len = u32_at(8).ok_or_else(truncated)? as usize;
    let lengths_end = count
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(12))
        .filter(|&end| end <= frame.len())
        .ok_or_else(truncated)?;
    let (control, mut payloads) = frame[lengths_end..]
        .split_at_checked(control_len)
        .ok_or_else(truncated)?;
    let mut msg: WireMessage = decode_rkyv_bytes(control)?;
    let (WireMessage::RunStage { stage_scans, .. } | WireMessage::RunSinkStage { stage_scans, .. }) =
        &mut msg
    else {
        exn::bail!(DistributedError::data_corruption(
            "Stage frame holds another message"
        ));
    };
    if stage_scans.len() != count {
        exn::bail!(DistributedError::data_corruption(
            "Stage frame payload count does not match its scans"
        ));
    }
    for (idx, scan) in stage_scans.iter_mut().enumerate() {
        let len = u32_at(12 + idx * 4).ok_or_else(truncated)? as usize;
        let (payload, rest) = payloads.split_at_checked(len).ok_or_else(truncated)?;
        scan.payload = payload.into();
        payloads = rest;
    }
    if !payloads.is_empty() {
        exn::bail!(DistributedError::data_corruption(
            "Trailing bytes in stage frame"
        ));
    }
    Ok(msg)
}

struct ParsedFetchResp {
    next_offset: u64,
    status: FetchStatus,
    spans: Vec<(usize, usize)>,
}

impl ParsedFetchResp {
    fn materialize(self, owner: &Arc<dyn AsRef<[u8]> + Send + Sync>) -> FetchChunkResponse {
        FetchChunkResponse {
            chunks: self
                .spans
                .into_iter()
                .map(|(offset, len)| ChunkPayload::from_arc_slice(Arc::clone(owner), offset, len))
                .collect(),
            next_offset: self.next_offset,
            status: self.status,
        }
    }
}

fn parse_fetch_resp_spans(
    payload: &[u8],
    pos: &mut usize,
) -> exn::Result<ParsedFetchResp, DistributedError> {
    if payload.len().saturating_sub(*pos) < 13 {
        exn::bail!(DistributedError::data_corruption(
            "Truncated fetch shuffle reply entry"
        ));
    }
    let next_offset = u64::from_le_bytes(payload[*pos..*pos + 8].try_into().unwrap());
    let status = FetchStatus::from_wire(payload[*pos + 8])?;
    let count = u32::from_le_bytes(payload[*pos + 9..*pos + 13].try_into().unwrap()) as usize;
    *pos += 13;
    if count > (payload.len() - *pos) / 4 {
        exn::bail!(DistributedError::data_corruption(
            "Invalid fetch shuffle reply chunk count"
        ));
    }
    let mut spans = Vec::with_capacity(count);
    for _ in 0..count {
        if payload.len().saturating_sub(*pos) < 4 {
            exn::bail!(DistributedError::data_corruption(
                "Truncated fetch shuffle chunk length"
            ));
        }
        let len = u32::from_le_bytes(payload[*pos..*pos + 4].try_into().unwrap()) as usize;
        *pos += 4;
        if payload.len().saturating_sub(*pos) < len {
            exn::bail!(DistributedError::data_corruption(
                "Invalid fetch shuffle chunk length"
            ));
        }
        spans.push((*pos, len));
        *pos += len;
    }
    Ok(ParsedFetchResp {
        next_offset,
        status,
        spans,
    })
}

fn write_fetch_chunk_resp(w: &mut BufWriter, resp: &FetchChunkResponse) {
    w.u64(resp.next_offset);
    w.u8(resp.status.to_wire());
    w.u32(resp.chunks.len() as u32);
    for chunk in &resp.chunks {
        w.bytes(chunk);
    }
}

fn read_fetch_chunk_resp(
    r: &mut BufReader<'_>,
) -> exn::Result<FetchChunkResponse, DistributedError> {
    let next_offset = r.u64()?;
    let status = FetchStatus::from_wire(r.u8()?)?;
    let count = r.collection_len()?;
    let mut chunks = Vec::with_capacity(count);
    for _ in 0..count {
        chunks.push(ChunkPayload::from(r.bytes()?));
    }
    Ok(FetchChunkResponse {
        chunks,
        next_offset,
        status,
    })
}
