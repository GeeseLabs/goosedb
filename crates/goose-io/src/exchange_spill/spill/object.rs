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

//! Diskless object-store spill runtime (`ObjectStoreSpillRuntime`) with bounded
//! multipart upload concurrency, aggregate staging workspace caps, CRC32/range-length
//! verification, cancellation-safe aborts, and deferred remote cleanup reconciliation.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::SpillWorkspace;
use goose_vector::WireChunkSpan;
use parking_lot::Condvar;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::spill::codec;
use crate::spill::codec::BatchIndex;
use crate::spill::codec::ChunkIndex;
use crate::spill::governor::QuerySpillAccount;
use crate::spill::governor::SpillGovernor;

pub(crate) mod backend;
pub(crate) mod budget;

use backend::CLEANUP_DEADLINE_MS;
pub use backend::OpenDalSpillBackend;
pub use backend::RemoteSpillBackend;
pub use backend::RemoteSpillUpload;
pub use budget::DEFAULT_MAX_PART_RETRIES;
pub use budget::DEFAULT_MAX_REMOTE_SPILL_WORKSPACE_BYTES;
pub use budget::DEFAULT_REMOTE_SPILL_PART_BYTES;
use budget::PendingRemoteCleanup;
use budget::QueryUploadBudget;
pub(crate) use budget::RemoteCleanupQueue;
pub use budget::SpillUploadPolicy;
pub use budget::SpillUploadStats;
pub(crate) use budget::WorkerUploadSlots;

const REMOTE_COALESCE_MAX_GAP_BYTES: u64 = 64 * 1024;
const REMOTE_COALESCE_MAX_SPAN_BYTES: u64 = 8 * 1024 * 1024;

pub(crate) struct ObjectSpillShared {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    backend: Arc<dyn RemoteSpillBackend>,
    prefix: String,
    account: Arc<QuerySpillAccount>,
    budget: Arc<QueryUploadBudget>,
    cancelled: Option<Arc<AtomicBool>>,
    bytes_spilled: AtomicU64,
    live_bytes: AtomicU64,
    files_created: AtomicU64,
    next_file_seq: AtomicU64,
    open_writers: AtomicUsize,
    governor: Arc<SpillGovernor>,
    pending: Arc<AtomicUsize>,
}

impl ObjectSpillShared {
    pub(crate) fn check_active(&self) -> exn::Result<(), IoError> {
        self.account.check_active(self.account.generation())?;
        if self
            .cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
            || goose_vector::ScanByteBudget::current()
                .read_cancellation()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            || crate::object_store::io_deadline().remaining_ms_for_host(&self.host) == Some(0)
        {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Remote spill cancelled"));
        }
        Ok(())
    }

    pub(crate) fn wait_for_slot<T>(
        &self,
        cv: &Condvar,
        state: &mut parking_lot::MutexGuard<'_, T>,
    ) -> exn::Result<(), IoError> {
        self.check_active()?;
        // Atomic cancellation has no condvar notification. Bound both waits
        // even when a query has no deadline and the current uploader is stuck.
        let timeout = crate::object_store::io_deadline()
            .cap_for_host(&self.host, std::time::Duration::from_millis(5));
        self.budget.waiting_uploads.fetch_add(1, Ordering::Release);
        cv.wait_for(state, timeout);
        self.budget.waiting_uploads.fetch_sub(1, Ordering::Release);
        self.check_active()
    }

    fn delete_or_defer(&self, key: String, bytes: u64) {
        self.pending.fetch_add(1, Ordering::Release);
        let item = PendingRemoteCleanup {
            backend: self.backend.clone(),
            account: Arc::downgrade(&self.account),
            pending: self.pending.clone(),
            key,
            bytes,
        };
        if self.io.is_io_runtime_thread_in() {
            self.governor.remote.queue.lock().push_back(item);
        } else {
            let _scope = QueryDeadline::after_ms_for_host(&self.host, Some(CLEANUP_DEADLINE_MS))
                .replace_for_host(Arc::clone(&self.host));
            self.governor.remote.attempt(item);
        }
    }
}

impl Drop for ObjectSpillShared {
    fn drop(&mut self) {
        if self.pending.load(Ordering::Acquire) != 0 && !self.io.is_io_runtime_thread_in() {
            self.governor.remote.reconcile(Some(&self.pending));
        }
    }
}

/// Concrete object-store [`SpillRuntime`] storing immutable spill segments under
/// `<root_uri>/spill/v1/<generation>/<file_seq>/seg_<seg_seq>.gsf`.
#[derive(Clone)]
pub struct ObjectStoreSpillRuntime {
    shared: Arc<ObjectSpillShared>,
}

impl ObjectStoreSpillRuntime {
    /// Opens an OpenDAL-backed remote spill runtime rooted at `root_uri`.
    pub fn open(
        root_uri: &str,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_for_host(host, io, root_uri, credentials, account)
    }

    /// Opens an OpenDAL-backed remote spill runtime bound explicitly to `host` and `io`.
    pub fn open_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
    ) -> exn::Result<Self, IoError> {
        let trimmed = root_uri.trim_end_matches('/');
        if trimmed.is_empty() {
            exn::bail!(IoError::invalid_sql("Remote spill URI must not be empty"));
        }
        let policy = SpillUploadPolicy::for_host(&host);
        let backend = Arc::new(OpenDalSpillBackend::open_for_host(
            Arc::clone(&host),
            Arc::clone(&io),
            trimmed,
            credentials,
        )?);
        Ok(Self::with_backend_for_host(
            host, io, trimmed, backend, account, policy, None,
        ))
    }

    /// Creates a remote spill runtime backed by an explicit [`RemoteSpillBackend`] and policy.
    pub fn with_backend(
        root_uri: &str,
        backend: Arc<dyn RemoteSpillBackend>,
        account: Arc<QuerySpillAccount>,
        policy: SpillUploadPolicy,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::with_backend_for_host(host, io, root_uri, backend, account, policy, cancelled)
    }

    /// Creates a remote spill runtime backed by an explicit `host`, `io`,
    /// [`RemoteSpillBackend`], and policy.
    pub fn with_backend_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        backend: Arc<dyn RemoteSpillBackend>,
        account: Arc<QuerySpillAccount>,
        policy: SpillUploadPolicy,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> Self {
        let trimmed = root_uri.trim_end_matches('/');
        let generation = crate::new_run_id_for_host(&host);
        let prefix = format!("{trimmed}/spill/v1/{generation}");
        let shared_slots = io.spill_upload_slots();
        let worker_slots = if policy.max_worker_uploads == shared_slots.limit {
            shared_slots
        } else {
            Arc::new(WorkerUploadSlots::new(policy.max_worker_uploads))
        };
        let budget = Arc::new(QueryUploadBudget::new(
            policy,
            worker_slots,
            io.container_memory(),
        ));
        let governor = io.spill_governor().clone();
        Self {
            shared: Arc::new(ObjectSpillShared {
                host,
                io,
                backend,
                prefix,
                account,
                budget,
                cancelled,
                bytes_spilled: AtomicU64::new(0),
                live_bytes: AtomicU64::new(0),
                files_created: AtomicU64::new(0),
                next_file_seq: AtomicU64::new(1),
                open_writers: AtomicUsize::new(0),
                governor,
                pending: Arc::default(),
            }),
        }
    }

    pub fn with_cancellation(mut self, cancelled: Option<Arc<AtomicBool>>) -> Self {
        if let Some(shared) = Arc::get_mut(&mut self.shared) {
            shared.cancelled = cancelled;
            return self;
        }
        let run_id = crate::new_run_id_for_host(&self.shared.host);
        let shared = Arc::new(ObjectSpillShared {
            host: Arc::clone(&self.shared.host),
            io: Arc::clone(&self.shared.io),
            backend: Arc::clone(&self.shared.backend),
            prefix: format!("{}/{run_id}", self.shared.prefix),
            account: Arc::clone(&self.shared.account),
            budget: Arc::clone(&self.shared.budget),
            cancelled,
            bytes_spilled: AtomicU64::new(0),
            live_bytes: AtomicU64::new(0),
            files_created: AtomicU64::new(0),
            next_file_seq: AtomicU64::new(1),
            open_writers: AtomicUsize::new(0),
            governor: self.shared.governor.clone(),
            pending: Arc::default(),
        });
        Self { shared }
    }

    pub fn prefix(&self) -> &str {
        &self.shared.prefix
    }

    pub fn account(&self) -> &Arc<QuerySpillAccount> {
        &self.shared.account
    }

    pub fn upload_stats(&self) -> SpillUploadStats {
        let pending = self.shared.pending.load(Ordering::Acquire);
        self.shared.budget.stats(pending)
    }

    /// Retries deferred remote object deletions whose initial delete failed.
    /// Returns the number of objects reconciled.
    pub fn reconcile_cleanup(&self) -> usize {
        self.shared
            .governor
            .remote
            .reconcile(Some(&self.shared.pending))
    }

    pub fn create_object_spill_file(
        &self,
        tag: &str,
    ) -> exn::Result<ObjectSpillFileWriter, IoError> {
        self.shared.check_active()?;
        let file_seq = self.shared.next_file_seq.fetch_add(1, Ordering::Relaxed);
        let safe_tag: String = tag
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let file_prefix = format!("{}/{safe_tag}_{file_seq}", self.shared.prefix);
        self.shared.files_created.fetch_add(1, Ordering::Relaxed);
        self.shared.open_writers.fetch_add(1, Ordering::AcqRel);
        let spill_workspace = self
            .shared
            .io
            .container_memory()
            .map(|b| b.spill_workspace());
        Ok(ObjectSpillFileWriter {
            shared: Arc::clone(&self.shared),
            file_prefix,
            next_seg_seq: 0,
            segments: Vec::new(),
            staging: Vec::new(),
            staging_reserved_workspace: 0,
            staging_reserved_quota: 0,
            spill_workspace,
            frame_scratch: Vec::new(),
            index: Vec::new(),
            index_chunks_bytes: 0,
            uncompressed_bytes: 0,
            compressed_bytes: 0,
            failed: None,
        })
    }
}

impl SpillRuntime for ObjectStoreSpillRuntime {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        Ok(Box::new(self.create_object_spill_file(tag)?))
    }

    fn bytes_spilled(&self) -> u64 {
        self.shared.bytes_spilled.load(Ordering::Relaxed)
    }

    fn files_created(&self) -> u64 {
        self.shared.files_created.load(Ordering::Relaxed)
    }

    fn live_bytes(&self) -> u64 {
        self.shared.live_bytes.load(Ordering::Relaxed)
    }
}

struct SealedRemoteSegment {
    shared: Arc<ObjectSpillShared>,
    key: String,
    length: u64,
}

impl Drop for SealedRemoteSegment {
    fn drop(&mut self) {
        sub_saturating(&self.shared.live_bytes, self.length);
        self.shared.account.release_remote_live(self.length);
        self.shared
            .delete_or_defer(std::mem::take(&mut self.key), self.length);
    }
}

#[derive(Debug, Clone)]
struct RemoteBatchEntry {
    segment_idx: usize,
    batch: BatchIndex,
}

/// Sequential writer compressing [`goose_vector::GooseFrame`] batches and flushing bounded
/// immutable multipart segments to object storage.
pub struct ObjectSpillFileWriter {
    shared: Arc<ObjectSpillShared>,
    file_prefix: String,
    next_seg_seq: u64,
    segments: Vec<Arc<SealedRemoteSegment>>,
    staging: Vec<u8>,
    staging_reserved_workspace: usize,
    staging_reserved_quota: u64,
    spill_workspace: Option<Arc<SpillWorkspace>>,
    frame_scratch: Vec<u8>,
    index: Vec<RemoteBatchEntry>,
    index_chunks_bytes: usize,
    uncompressed_bytes: u64,
    compressed_bytes: u64,
    failed: Option<IoError>,
}

impl ObjectSpillFileWriter {
    pub(crate) fn num_batches(&self) -> usize {
        self.index.len()
    }

    pub fn uncompressed_bytes(&self) -> u64 {
        self.uncompressed_bytes
    }

    pub fn compressed_bytes(&self) -> u64 {
        self.compressed_bytes
    }

    pub fn finish_object(mut self) -> exn::Result<ObjectSpillFileReader, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;
        if !self.staging.is_empty() {
            self.flush_staging()?;
        }
        let segments = std::mem::take(&mut self.segments);
        let index = std::mem::take(&mut self.index);
        Ok(ObjectSpillFileReader { segments, index })
    }

    fn next_segment_key(&mut self) -> String {
        let seq = self.next_seg_seq;
        self.next_seg_seq += 1;
        format!("{}/seg_{seq}.gsf", self.file_prefix)
    }

    fn upload_bytes_as_segment(
        &mut self,
        payload: Vec<u8>,
        quota_reserved: u64,
    ) -> exn::Result<usize, IoError> {
        let total_len = payload.len() as u64;
        let key = self.next_segment_key();
        let part_bytes = self.shared.budget.policy.part_bytes;
        let max_retries = self.shared.budget.policy.max_part_retries;

        let _scan = self
            .shared
            .account
            .upload_budget(self.shared.cancelled.clone())
            .enter();
        let result: exn::Result<(), IoError> = (|| {
            let _permit = self.shared.budget.acquire_upload(&self.shared)?;
            let _workspace_guard = self.shared.budget.track_transient_workspace(payload.len());
            self.shared.check_active()?;
            let mut upload = self.shared.backend.start_upload(&key, part_bytes)?;
            let raw = Bytes::from(payload);
            let mut offset = 0usize;
            while offset < raw.len() {
                if let Err(err) = self.shared.check_active() {
                    upload.abort();
                    self.shared
                        .budget
                        .aborted_uploads
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                let end = offset.saturating_add(part_bytes).min(raw.len());
                let part = raw.slice(offset..end);
                let mut attempts = 0usize;
                loop {
                    match upload.write_part(part.clone()) {
                        Ok(()) => break,
                        Err(err) => {
                            if is_retryable_part_error(&err)
                                && attempts < max_retries
                                && self.shared.check_active().is_ok()
                            {
                                attempts += 1;
                                continue;
                            }
                            upload.abort();
                            self.shared
                                .budget
                                .aborted_uploads
                                .fetch_add(1, Ordering::Relaxed);
                            return Err(err);
                        }
                    }
                }
                offset = end;
            }
            if let Err(err) = self.shared.check_active() {
                upload.abort();
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
            if !self.shared.governor.reserve_remote_segment() {
                upload.abort();
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                exn::bail!(IoError::new(
                    ErrorCode::QuotaExceeded,
                    "Remote spill cleanup capacity exhausted"
                ));
            }
            if let Err(err) = upload.complete() {
                self.shared
                    .budget
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
                // A lost completion acknowledgement may still have published the object.
                self.shared.account.defer_remote_cleanup(total_len);
                self.shared.delete_or_defer(key.clone(), total_len);
                return Err(err);
            }
            Ok(())
        })();

        if let Err(err) = result {
            self.shared.account.release_remote_pending(quota_reserved);
            self.failed = Some((*err).clone());
            return Err(err);
        }

        self.shared.account.commit_remote(quota_reserved, total_len);
        self.shared
            .live_bytes
            .fetch_add(total_len, Ordering::Relaxed);
        self.shared
            .budget
            .uploaded_segments
            .fetch_add(1, Ordering::Relaxed);
        let seg_idx = self.segments.len();
        self.segments.push(Arc::new(SealedRemoteSegment {
            shared: Arc::clone(&self.shared),
            key,
            length: total_len,
        }));
        self.shared.check_active()?;
        Ok(seg_idx)
    }

    fn flush_staging(&mut self) -> exn::Result<usize, IoError> {
        let payload = std::mem::take(&mut self.staging);
        let reserved_ws = std::mem::take(&mut self.staging_reserved_workspace);
        let reserved_quota = std::mem::take(&mut self.staging_reserved_quota);
        self.shared.budget.release_workspace(reserved_ws);
        self.upload_bytes_as_segment(payload, reserved_quota)
    }

    /// Ensures space for a contiguous batch of `total_bytes` inside either the current
    /// staging segment or a freshly flushed segment, returning `(segment_idx, start_offset)`.
    fn stage_or_upload_blocks(
        &mut self,
        blocks: Vec<(Vec<u8>, u32, u32)>,
    ) -> exn::Result<(usize, Vec<ChunkIndex>), IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;

        let total_len: usize = blocks.iter().map(|(b, _, _)| b.len()).sum();
        let total_len_u64 = total_len as u64;
        self.shared.account.reserve_remote(total_len_u64)?;

        let open_writers = self.shared.open_writers.load(Ordering::Acquire);
        let can_stage = self
            .shared
            .budget
            .try_reserve_staging(total_len, open_writers);

        if can_stage
            && self.staging.len().saturating_add(total_len) <= self.shared.budget.policy.part_bytes
        {
            let seg_idx = self.segments.len();
            let chunks = append_staged_blocks(&mut self.staging, blocks).inspect_err(|_| {
                self.shared.account.release_remote_pending(total_len_u64);
                self.shared.budget.release_workspace(total_len);
            })?;
            self.staging_reserved_workspace =
                self.staging_reserved_workspace.saturating_add(total_len);
            self.staging_reserved_quota = self.staging_reserved_quota.saturating_add(total_len_u64);
            if self.staging.len() >= self.shared.budget.policy.part_bytes {
                self.flush_staging()?;
            }
            return Ok((seg_idx, chunks));
        }

        if can_stage {
            // We reserved staging workspace for `total_len`, but staging + total_len exceeds
            // one segment target -> release the temporary staging reservation before flushing.
            self.shared.budget.release_workspace(total_len);
        }

        // Flush existing staging first (if non-empty) so segment indices remain monotonic.
        if !self.staging.is_empty()
            && let Err(err) = self.flush_staging()
        {
            self.shared.account.release_remote_pending(total_len_u64);
            return Err(err);
        }

        // Now either stage in the fresh empty buffer if it fits within budget, or upload directly
        // as an immutable segment without retaining staging workspace across idle writers.
        if total_len < self.shared.budget.policy.part_bytes
            && self
                .shared
                .budget
                .try_reserve_staging(total_len, open_writers)
        {
            let seg_idx = self.segments.len();
            let chunks = append_staged_blocks(&mut self.staging, blocks).inspect_err(|_| {
                self.shared.account.release_remote_pending(total_len_u64);
                self.shared.budget.release_workspace(total_len);
            })?;
            self.staging_reserved_workspace = total_len;
            self.staging_reserved_quota = total_len_u64;
            return Ok((seg_idx, chunks));
        }

        // Upload directly as a dedicated immutable segment (supports multi-part streaming!).
        let mut payload = Vec::with_capacity(total_len);
        let chunks = append_staged_blocks(&mut payload, blocks).inspect_err(|_| {
            self.shared.account.release_remote_pending(total_len_u64);
        })?;
        let seg_idx = self.upload_bytes_as_segment(payload, total_len_u64)?;
        Ok((seg_idx, chunks))
    }

    fn append(&mut self, batch: &RowVector, streaming: bool) -> exn::Result<u64, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;

        let mut all_blocks: Vec<(Vec<u8>, u32, u32)> = Vec::new();
        let mut batch_spans: Vec<(usize, usize, usize)> = Vec::new();
        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        let res = {
            let mut emit_block = |compressed: &[u8], uncompressed_len: u32, crc32: u32| {
                let comp_len = u32::try_from(compressed.len())
                    .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
                all_blocks.push((compressed.to_vec(), uncompressed_len, crc32));
                Ok(ChunkIndex {
                    file_offset: 0,
                    compressed_len: comp_len,
                    uncompressed_len,
                    crc32,
                })
            };
            let mut finish_batch = |rows: usize,
                                    total_uncompressed: usize,
                                    chunks: Vec<ChunkIndex>,
                                    _compressed: u64,
                                    _is_lz4: bool| {
                batch_spans.push((rows, total_uncompressed, chunks.len()));
            };
            codec::encode_row_batch_with_workspace(
                batch,
                streaming,
                codec::CompressionMode::ForceLz4,
                &mut frame_scratch,
                self.spill_workspace.as_ref(),
                &mut emit_block,
                &mut finish_batch,
            )
        };
        self.frame_scratch = frame_scratch;
        res?;

        let mut blocks_iter = all_blocks.into_iter();
        let mut total_written = 0u64;
        for (rows, total_uncompressed, block_count) in batch_spans {
            let blocks: Vec<_> = blocks_iter.by_ref().take(block_count).collect();
            let batch_compressed: u64 = blocks.iter().map(|(b, _, _)| b.len() as u64).sum();
            let (seg_idx, chunks) = self.stage_or_upload_blocks(blocks)?;
            self.uncompressed_bytes = self
                .uncompressed_bytes
                .saturating_add(total_uncompressed as u64);
            self.compressed_bytes = self.compressed_bytes.saturating_add(batch_compressed);
            goose_vector::ScanByteBudget::current().observe_spill(batch_compressed);
            self.shared
                .bytes_spilled
                .fetch_add(batch_compressed, Ordering::Relaxed);
            self.index_chunks_bytes = self
                .index_chunks_bytes
                .saturating_add(chunks.capacity() * size_of::<ChunkIndex>());
            self.index.push(RemoteBatchEntry {
                segment_idx: seg_idx,
                batch: BatchIndex::Rows {
                    rows,
                    total_uncompressed_len: total_uncompressed,
                    chunks,
                },
            });
            total_written = total_written.saturating_add(batch_compressed);
        }
        Ok(total_written)
    }
}

impl Drop for ObjectSpillFileWriter {
    fn drop(&mut self) {
        self.shared.open_writers.fetch_sub(1, Ordering::AcqRel);
        if self.staging_reserved_workspace != 0 {
            self.shared
                .budget
                .release_workspace(self.staging_reserved_workspace);
            self.staging_reserved_workspace = 0;
        }
        if self.staging_reserved_quota != 0 {
            self.shared
                .account
                .release_remote_pending(self.staging_reserved_quota);
            self.staging_reserved_quota = 0;
        }
        // Dropping `self.segments` automatically deletes any sealed segments belonging to an
        // aborted writer (and is empty after `finish_object` moves ownership to the reader).
    }
}

impl SpillFileWriter for ObjectSpillFileWriter {
    fn retained_bytes(&self) -> usize {
        self.staging
            .capacity()
            .saturating_add(self.frame_scratch.capacity())
            .saturating_add(self.index.capacity() * size_of::<RemoteBatchEntry>())
            .saturating_add(self.index_chunks_bytes)
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, false)
    }

    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append(batch, true)
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        if let Some(err) = self.failed.clone() {
            return Err(exn::Exn::new(err));
        }
        self.shared.check_active()?;
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill chunk exceeds u32::MAX"))?;
        let crc = crc32fast::hash(bytes);
        let (seg_idx, mut chunks) =
            self.stage_or_upload_blocks(vec![(bytes.to_vec(), len, crc)])?;
        let block = chunks.pop().expect("single wire chunk");
        self.index.push(RemoteBatchEntry {
            segment_idx: seg_idx,
            batch: BatchIndex::Wire(block),
        });
        let written = u64::from(len);
        self.compressed_bytes = self.compressed_bytes.saturating_add(written);
        self.uncompressed_bytes = self.uncompressed_bytes.saturating_add(written);
        goose_vector::ScanByteBudget::current().observe_spill(written);
        self.shared
            .bytes_spilled
            .fetch_add(written, Ordering::Relaxed);
        Ok(written)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new((*self).finish_object()?))
    }
}

/// Thread-safe random-access spill reader over immutable remote segment objects.
pub struct ObjectSpillFileReader {
    segments: Vec<Arc<SealedRemoteSegment>>,
    index: Vec<RemoteBatchEntry>,
}

impl ObjectSpillFileReader {
    pub fn segment_keys(&self) -> Vec<&str> {
        self.segments.iter().map(|s| s.key.as_str()).collect()
    }

    fn read_exact_range(
        segment: &SealedRemoteSegment,
        offset: u64,
        len: usize,
    ) -> exn::Result<Bytes, IoError> {
        segment.shared.check_active()?;
        let data = {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            segment
                .shared
                .backend
                .read_range(&segment.key, offset, len)?
        };
        if data.len() != len {
            exn::bail!(IoError::data_corruption(format!(
                "Truncated remote spill range for '{}' at offset {offset}: expected {len} bytes, got {}",
                crate::redact_uri(&segment.key),
                data.len()
            )));
        }
        Ok(data)
    }
}

impl SpillFileReader for ObjectSpillFileReader {
    fn num_batches(&self) -> usize {
        self.index.len()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        self.index.get(idx)?.batch.batch_rows()
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.batch.decoded_batch_bytes())
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        Some(self.index.get(idx)?.batch.read_working_bytes())
    }

    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let BatchIndex::Wire(block) = entry.batch else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        let segment = self
            .segments
            .get(entry.segment_idx)
            .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
        let data =
            Self::read_exact_range(segment, block.file_offset, block.uncompressed_len as usize)?;
        codec::verify_wire_chunk(&data, block.crc32)?;
        Ok(data.to_vec())
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        if indices.len() <= 1 {
            return indices
                .iter()
                .map(|&idx| {
                    let bytes = self.read_wire_chunk(idx)?;
                    let len = bytes.len();
                    Ok(WireChunkSpan {
                        bytes,
                        ranges: std::iter::once(0..len).collect(),
                    })
                })
                .collect();
        }
        let mut items = Vec::with_capacity(indices.len());
        for &idx in indices {
            let Some(entry) = self.index.get(idx) else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            let BatchIndex::Wire(block) = entry.batch else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            items.push((entry.segment_idx, block));
        }

        codec::read_coalesced_wire_chunks(
            &items,
            REMOTE_COALESCE_MAX_GAP_BYTES,
            REMOTE_COALESCE_MAX_SPAN_BYTES,
            |seg_idx, span_start, span_len| {
                let segment = self
                    .segments
                    .get(seg_idx)
                    .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
                Ok(Self::read_exact_range(segment, span_start, span_len)?.to_vec())
            },
        )
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        let Some(entry) = self.index.get(idx) else {
            exn::bail!(IoError::data_corruption(format!(
                "Spill batch index {idx} out of bounds (len {})",
                self.index.len()
            )));
        };
        let BatchIndex::Rows {
            total_uncompressed_len,
            chunks,
            ..
        } = &entry.batch
        else {
            exn::bail!(IoError::data_corruption("Expected a spilled batch"));
        };
        let segment = self
            .segments
            .get(entry.segment_idx)
            .ok_or_else(|| IoError::data_corruption("Missing remote spill segment"))?;
        codec::decode_row_batch(
            crate::redact_uri(&segment.key),
            *total_uncompressed_len,
            chunks,
            |offset, dst| {
                let data = Self::read_exact_range(segment, offset, dst.len())?;
                dst.copy_from_slice(&data);
                Ok(())
            },
        )
    }
}

fn append_staged_blocks(
    dst: &mut Vec<u8>,
    blocks: Vec<(Vec<u8>, u32, u32)>,
) -> exn::Result<Vec<ChunkIndex>, IoError> {
    let mut chunks = Vec::with_capacity(blocks.len());
    for (bytes, uncompressed_len, crc32) in blocks {
        let offset = dst.len() as u64;
        let comp_len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Spill block exceeds u32::MAX"))?;
        dst.extend_from_slice(&bytes);
        chunks.push(ChunkIndex {
            file_offset: offset,
            compressed_len: comp_len,
            uncompressed_len,
            crc32,
        });
    }
    Ok(chunks)
}

fn is_retryable_part_error(err: &IoError) -> bool {
    matches!(err.code, ErrorCode::Transport | ErrorCode::Timeout)
}

fn sub_saturating(counter: &AtomicU64, delta: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}
