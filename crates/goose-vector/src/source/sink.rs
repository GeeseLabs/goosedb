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

use std::any::Any;
use std::fmt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;

use super::error::IoError;
use super::error::WireGrantEntry;
use super::scan::IoWakeSignal;
use super::spill::SpillRuntime;
use crate::batch::RowVector;
use crate::error::VectorError;

/// Serde-free summary produced by a [`SinkRuntime`] commit and propagated through `goose-exec`.
///
/// Storage backends can attach their rich format-specific summary (such as `goose_io`'s
/// `SinkCommitSummary` with `ParquetEncodeReport`s) via `payload` for zero-copy retrieval by
/// higher layers without pulling `serde` into `goose-exec`.
#[derive(Clone)]
pub struct SinkCommitInfo {
    pub target_path: String,
    pub format: SinkFormat,
    pub write_mode: SinkWriteMode,
    pub rows_written: u64,
    pub files_written: u64,
    pub bytes_written: u64,
    pub output_files: Vec<String>,
    pub snapshot_id: Option<i64>,
    pub format_version: Option<u8>,
    pub detail_summary: Option<String>,
    pub payload: Option<Arc<dyn Any + Send + Sync>>,
}

impl fmt::Debug for SinkCommitInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkCommitInfo")
            .field("target_path", &self.target_path)
            .field("format", &self.format)
            .field("write_mode", &self.write_mode)
            .field("rows_written", &self.rows_written)
            .field("files_written", &self.files_written)
            .field("bytes_written", &self.bytes_written)
            .field("output_files", &self.output_files)
            .field("snapshot_id", &self.snapshot_id)
            .field("format_version", &self.format_version)
            .finish()
    }
}

impl SinkCommitInfo {
    pub fn payload_as<T: 'static>(&self) -> Option<&T> {
        self.payload.as_ref().and_then(|p| p.downcast_ref::<T>())
    }
}

/// Deferred encoding performed after releasing the shared sink lock.
pub type SinkEncodeTask = Box<dyn FnOnce() -> exn::Result<(), IoError> + Send>;

/// Makes one independently releasable query-pool charge per staged sink part.
pub struct SinkMemoryReservations {
    pub create: Arc<dyn Fn() -> SinkMemoryReservation + Send + Sync>,
    /// Soft row-group working target lets concurrent producers, readers and writers share the
    /// pool.
    pub target_work_bytes: usize,
}

/// Resizes an absolute byte reservation. Dropping the callback releases its charge.
pub type SinkMemoryReservation = Box<dyn FnMut(usize) -> exn::Result<(), IoError> + Send>;

/// Yield a driver until the pending upload changes its observed generation.
pub type SinkIoWait = fn(Arc<dyn IoWakeSignal>, u64) -> exn::Result<(), IoError>;

/// Streaming per-driver sink writer handle injected into `goose-exec` by a [`SinkRuntime`].
pub trait SinkDriverWriter: Send {
    fn set_io_wait(&mut self, _wait: SinkIoWait) {}

    fn set_memory_reservations(&mut self, _reservations: SinkMemoryReservations) {}

    /// Accepts a batch in arrival order. Expensive deferred encoding runs on the calling
    /// pipeline driver after releasing the shared single-file writer.
    fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<SinkEncodeTask>, IoError> {
        self.write_batch(batch)?;
        Ok(None)
    }

    /// Supplies the worker's cancellation flag to writers that publish staged objects.
    fn set_cancelled(&mut self, _cancelled: Option<Arc<AtomicBool>>) {}

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError>;
    /// Finalizes the driver's staged files and returns an opaque serialized driver outcome.
    fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError>;
}

/// Pluggable block codec for compressing and decompressing wire [`crate::RowVectorChunkEncoder`]
/// payloads without adding compression crate dependencies to `goose-vector` or `goose-exec`.
pub trait WireChunkCompression: Send + Sync {
    /// Compresses `raw` into a codec block payload, or returns `None` when compression should be
    /// skipped.
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>>;

    /// Decompresses `src` into an exact byte buffer of length `uncompressed_len`.
    fn decompress(&self, src: &[u8], uncompressed_len: usize) -> exn::Result<Vec<u8>, VectorError>;

    /// Decompresses `src` directly into `dst`, avoiding per-frame allocation and zero-fill.
    fn decompress_into(&self, src: &[u8], dst: &mut [u8]) -> exn::Result<(), VectorError> {
        let bytes = self.decompress(src, dst.len())?;
        if bytes.len() != dst.len() {
            exn::bail!(VectorError::data_corruption(format!(
                "Decompressed wire chunk length {} does not match expected {}",
                bytes.len(),
                dst.len()
            )));
        }
        dst.copy_from_slice(&bytes);
        Ok(())
    }
}

struct WireCodec(Arc<dyn WireChunkCompression>);

impl goose_ir::runtime::Service for WireCodec {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.wire_chunks;
}

impl goose_ir::runtime::Service for WireColumnCodecSlot {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.wire_columns;
}

/// Installs the codec in the current context and supplies a process default.
pub fn install_wire_chunk_compression(codec: Arc<dyn WireChunkCompression>) {
    let current = goose_ir::GlobalContext::current();
    current.extension_or_init(|_| WireCodec(codec.clone()));
    goose_ir::GlobalContext::global().extension_or_init(|_| WireCodec(codec));
}

/// Returns the active context's codec or the process default.
pub fn wire_chunk_compression() -> Option<Arc<dyn WireChunkCompression>> {
    let current = goose_ir::GlobalContext::current();
    current
        .extension::<WireCodec>()
        .or_else(|| goose_ir::GlobalContext::global().extension::<WireCodec>())
        .map(|codec| codec.0.clone())
}

/// Column-level lightweight encodings supported inside [`crate::GooseFrame`]
/// (`tags 4..=7`; `8..=15` reserved).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WireColumnEncoding {
    ForBitPack = 4,
    DeltaBitPack = 5,
    PforFastLanes1024 = 6,
    Rle = 7,
}

impl WireColumnEncoding {
    #[inline]
    pub const fn tag(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            4 => Some(Self::ForBitPack),
            5 => Some(Self::DeltaBitPack),
            6 => Some(Self::PforFastLanes1024),
            7 => Some(Self::Rle),
            _ => None,
        }
    }
}

/// Pluggable column-level lightweight encoder/decoder for [`crate::GooseFrame`]
/// (`tags 4..=7`), implemented in `goose-format` and installed by `goose-io` without
/// adding format dependencies to `goose-vector` or `goose-exec`.
pub trait WireColumnCodec: Send + Sync {
    /// Encodes a flat numeric column's values (nulls are encoded separately by
    /// [`crate::GooseFrame`]) using `encoding` into `out`.
    ///
    /// Returns `Ok(true)` when encoded, or `Ok(false)` when this vector/encoding pair
    /// cannot be represented (leaving `out` unchanged so the caller falls back to `FLAT`).
    fn encode_flat_values(
        &self,
        flat: &crate::vector::FlatVector,
        encoding: WireColumnEncoding,
        out: &mut Vec<u8>,
    ) -> exn::Result<bool, VectorError>;

    /// Decodes a [`WireColumnEncoding`] payload of `num_rows` rows into a [`crate::FlatVector`]
    /// with `dt` and `nulls`. When `validate_untrusted` is `true`, validates decoded domain
    /// invariants (e.g. `Decimal128` precision/scale bounds). Rejects truncated, trailing, or
    /// malformed payloads with [`goose_ir::ErrorCode::DataCorruption`].
    fn decode_flat_values(
        &self,
        encoding: WireColumnEncoding,
        dt: &goose_ir::DataType,
        num_rows: usize,
        nulls: Option<crate::bitmap::Bitmap>,
        body: &[u8],
        validate_untrusted: bool,
    ) -> exn::Result<crate::vector::FlatVector, VectorError>;
}

struct WireColumnCodecSlot(Arc<dyn WireColumnCodec>);

/// Installs the column codec in the current context and supplies a process default.
pub fn install_wire_column_codec(codec: Arc<dyn WireColumnCodec>) {
    let current = goose_ir::GlobalContext::current();
    current.extension_or_init(|_| WireColumnCodecSlot(codec.clone()));
    goose_ir::GlobalContext::global().extension_or_init(|_| WireColumnCodecSlot(codec));
}

/// Returns the active context's column codec or the process default.
pub fn wire_column_codec() -> Option<Arc<dyn WireColumnCodec>> {
    let current = goose_ir::GlobalContext::current();
    current
        .extension::<WireColumnCodecSlot>()
        .or_else(|| goose_ir::GlobalContext::global().extension::<WireColumnCodecSlot>())
        .map(|codec| codec.0.clone())
}

/// Serde-free object-store shuffle backend injected from `goose-io` into `goose-exec` without
/// coupling the execution engine to `opendal` or `tokio`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ShuffleSegmentId {
    pub job: u64,
    pub attempt: u64,
    pub fragment: u32,
}

/// An attempt is published only after finish has sealed both data and index.
pub trait ShuffleSegmentWriter: Send {
    fn append(&mut self, data: Vec<u8>) -> exn::Result<(), IoError>;
    fn finish(&mut self) -> exn::Result<(), IoError>;
}

/// Observes each GET or PUT sent by the HTTP transport, including retries.
/// GET bytes are consumed response bytes. PUT bytes are submitted request-body bytes.
pub type ShuffleRequestObserver = Arc<dyn Fn(bool, u64, std::time::Duration, bool) + Send + Sync>;

/// One coalesced segment byte-range fetch submitted to an async [`ShuffleRangePrefetcher`].
pub struct ShuffleRangeRequest {
    pub tag: u64,
    pub id: ShuffleSegmentId,
    pub start: u64,
    pub len: usize,
    pub coalesced_extra: usize,
    pub observer: Option<ShuffleRequestObserver>,
}

/// Completed segment byte-range fetch delivered from an async [`ShuffleRangePrefetcher`].
pub struct ShuffleRangeResult {
    pub tag: u64,
    pub elapsed_ns: u64,
    pub bytes: exn::Result<Vec<u8>, IoError>,
}

/// Async-producer -> bounded-channel -> sync-consumer range prefetcher for object-store shuffle.
/// Dropping this handle immediately aborts all in-flight async range fetches without blocking.
pub trait ShuffleRangePrefetcher: Send + Sync {
    /// Submits a range fetch to the async runtime (`false` if the channel is closed).
    fn submit(&self, req: ShuffleRangeRequest) -> bool;
    /// Non-blocking poll for completed range fetches.
    fn try_recv(&self) -> Option<ShuffleRangeResult>;
    /// Returns `true` when the async prefetcher has closed and no further results can arrive.
    fn is_disconnected(&self) -> bool {
        false
    }
}

pub trait ShuffleStore: Send + Sync {
    /// Bind an observer to a view of this store while sharing the original cache,
    /// credentials, admission budgets, and cancellation state.
    fn with_request_observer(
        &self,
        _observer: ShuffleRequestObserver,
    ) -> Option<Arc<dyn ShuffleStore>> {
        None
    }
    /// Returns the currently bound request observer, if any.
    fn request_observer(&self) -> Option<ShuffleRequestObserver> {
        None
    }
    /// Maximum size of each upload block. At most `concurrency + 1` blocks coexist during a write.
    fn segment_block_bytes(&self) -> usize;
    /// Preferred concurrent multipart upload parts for this store (`1` for local filesystems).
    fn segment_upload_concurrency(&self) -> usize {
        1
    }
    /// Preferred bucket-sorted write staging buffer in bytes before flushing a segment run
    /// (`0` disables staging for local filesystems).
    fn segment_stage_bytes(&self) -> usize {
        0
    }
    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError>;
    /// Opens a segment writer with up to `concurrency` in-flight upload parts.
    fn segment_writer_concurrent(
        &self,
        id: ShuffleSegmentId,
        _concurrency: usize,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        self.segment_writer(id)
    }
    /// Publishes the durable index and completion together after data is sealed.
    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), IoError>;
    fn completion(&self, id: ShuffleSegmentId, max_bytes: usize) -> exn::Result<Vec<u8>, IoError>;
    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, IoError>;
    /// Speculatively reads the 8-byte index length header plus up to `prefix_bytes` of index
    /// bytes in a single request when supported by the backend.
    fn segment_index_prefix(
        &self,
        id: ShuffleSegmentId,
        prefix_bytes: usize,
    ) -> exn::Result<(u64, Vec<u8>), IoError> {
        let index_len = self.segment_index_len(id)?;
        let want = usize::try_from(index_len)
            .unwrap_or(usize::MAX)
            .min(prefix_bytes);
        let bytes = if want > 0 {
            self.segment_range(id, true, 0, want)?
        } else {
            Vec::new()
        };
        Ok((index_len, bytes))
    }
    /// Fetches `(index_len, prefix_bytes)` for a batch of segments concurrently
    /// (up to `concurrency` in flight) on an async backend without spawning OS threads.
    fn segment_index_prefixes(
        &self,
        requests: &[(ShuffleSegmentId, usize, Option<ShuffleRequestObserver>)],
        _concurrency: usize,
    ) -> exn::Result<Vec<(u64, Vec<u8>)>, IoError> {
        requests
            .iter()
            .map(|(id, prefix_bytes, observer)| {
                if let Some(obs) = observer.clone()
                    && let Some(observed) = self.with_request_observer(obs)
                {
                    return observed.segment_index_prefix(*id, *prefix_bytes);
                }
                self.segment_index_prefix(*id, *prefix_bytes)
            })
            .collect()
    }
    /// Opens an async-producer -> bounded-channel range prefetcher backed by the I/O runtime.
    /// Calls `notify` whenever a range fetch completes so waiting consumers wake immediately.
    fn open_range_prefetcher(
        &self,
        _concurrency: usize,
        _notify: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Box<dyn ShuffleRangePrefetcher>> {
        None
    }
    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError>;
    /// Maximum inter-frame byte gap to bridge when coalescing segment range reads.
    fn segment_coalesce_gap_bytes(&self) -> usize {
        64 << 10
    }
    /// Maximum total-span / useful-bytes ratio (percent, e.g. `125` = 1.25x) for range coalescing.
    fn segment_coalesce_max_amplification_pct(&self) -> u64 {
        125
    }
    /// Counts additional frames served by the same segment range read.
    fn record_coalesced_ranges(&self, _additional: usize) {}

    /// The coordinator records attempted outputs before dispatch, including attempts
    /// whose worker later disappears without returning a manifest.
    fn register_attempt(&self, _id: ShuffleSegmentId) {}

    /// Best-effort deletion of all shuffle objects under `job_<job_id>/`.
    fn cleanup_job(&self, job_id: u64) -> exn::Result<(), IoError>;
}

/// Pluggable sink execution and atomic commit runtime injected into `goose-exec`.
pub trait SinkRuntime: Send + Sync {
    /// Per-writer buffer size for remote uploads that support cooperative waits.
    fn upload_buffer_bytes(&self, _spec: &SinkSpec) -> Option<usize> {
        None
    }

    fn is_single_file_target(&self, spec: &SinkSpec) -> bool {
        spec.is_single_file_target()
    }

    /// Opens an optional object-store [`ShuffleStore`] rooted at `shuffle_uri` using
    /// `credentials`. Providers with blocking remote operations can use `cancelled` to interrupt
    /// queued and in-flight transfers.
    fn open_shuffle_store(
        &self,
        _shuffle_uri: &str,
        _credentials: Vec<WireGrantEntry>,
        _cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        Ok(None)
    }

    /// Creates a fresh per-query [`SpillRuntime`] rooted under the configured scratch directory,
    /// or returns `Ok(None)` when local disk spill is disabled (`--scratch-dir` unset).
    fn open_spill_runtime(&self) -> exn::Result<Option<Arc<dyn SpillRuntime>>, IoError> {
        Ok(None)
    }
    fn new_run_id(&self) -> String;
    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError>;
    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf;
    fn cleanup_staging_dir(&self, staging_dir: &Path);
    /// Resolves scoped wire credentials to ship to distributed sink workers for `spec`; an
    /// invalid grant aborts the stage before dispatch.
    fn sink_credentials_wire(&self, _spec: &SinkSpec) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        Ok(Vec::new())
    }
    /// Pre-validates remote sink preconditions (such as `ErrorIfExists` or `Append` schema
    /// compatibility) on the Coordinator before dispatching remote workers.
    fn prepare_remote_sink(&self, _spec: &SinkSpec, _schema: &Schema) -> exn::Result<(), IoError> {
        Ok(())
    }
    /// Best-effort cleanup of uncommitted remote objects written for `run_id` when a distributed
    /// sink stage fails or is cancelled before commit.
    fn cleanup_aborted_remote_sink(&self, _spec: &SinkSpec, _run_id: &str) {}
    /// Best-effort cleanup of worker-local staging files for remote sink targets (local targets
    /// keep their staging directory intact until Coordinator commit).
    fn cleanup_worker_remote_staging(
        &self,
        _target_location: &str,
        _staging_dir: &Path,
        _worker_id: usize,
    ) {
    }
    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError>;
    /// Packs one worker's driver outcomes into an opaque wire payload for `SinkStageResult`.
    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError>;
    /// Commits driver outcomes produced in a single-node local sink execution.
    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError>;
    /// Validates worker staging ownership and commits outcomes from distributed sink workers.
    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError>;
}
