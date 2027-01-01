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

//! Tiered local-to-object-store spill runtime (`TieredSpillRuntime`) supporting diskless
//! object-store spill, local-only NVMe spill, and seamless mid-file local-to-remote segment
//! overflow when local scratch headroom or pressure thresholds are reached.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::WireChunkSpan;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::spill::DiskSpillFileReader;
use crate::spill::DiskSpillFileWriter;
use crate::spill::DiskSpillRuntime;
use crate::spill::governor::QuerySpillAccount;
use crate::spill::governor::SpillPressureState;
use crate::spill::object::ObjectSpillFileReader;
use crate::spill::object::ObjectSpillFileWriter;
use crate::spill::object::ObjectStoreSpillRuntime;

/// Tiered [`SpillRuntime`] combining an optional local [`DiskSpillRuntime`] with an optional
/// remote [`ObjectStoreSpillRuntime`] under one shared [`QuerySpillAccount`].
///
/// - When only `remote` is configured, executes completely diskless with zero local writes.
/// - When both tiers are configured, writes locally first and seamlessly seals the local segment
///   and continues into remote segments mid-file if local capacity hits `QuotaExceeded` or enters
///   `Overflow`/`Critical` pressure.
#[derive(Clone)]
pub struct TieredSpillRuntime {
    local: Option<DiskSpillRuntime>,
    remote: Option<ObjectStoreSpillRuntime>,
    account: Arc<QuerySpillAccount>,
    logical_files_created: Arc<AtomicU64>,
}

impl TieredSpillRuntime {
    pub fn new(local: Option<DiskSpillRuntime>, remote: Option<ObjectStoreSpillRuntime>) -> Self {
        let account = local
            .as_ref()
            .map(|l| Arc::clone(l.account()))
            .or_else(|| remote.as_ref().map(|r| Arc::clone(r.account())))
            .unwrap_or_else(QuerySpillAccount::anonymous);
        Self {
            local,
            remote,
            account,
            logical_files_created: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Opens a configured local, remote-only, or tiered spill runtime sharing `account`.
    pub fn open(
        local_root: Option<PathBuf>,
        remote_uri: Option<&str>,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Self>, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_for_host(
            host,
            io,
            local_root,
            remote_uri,
            credentials,
            account,
            cancelled,
        )
    }

    /// Opens a configured local, remote-only, or tiered spill runtime bound explicitly to `host`
    /// and `io`.
    pub fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        local_root: Option<PathBuf>,
        remote_uri: Option<&str>,
        credentials: StorageCredentials,
        account: Arc<QuerySpillAccount>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Self>, IoError> {
        let local = local_root.map(|dir| {
            DiskSpillRuntime::new_with_account_for_host(
                Arc::clone(&host),
                Arc::clone(&io),
                dir,
                Arc::clone(&account),
            )
        });
        let remote = match remote_uri {
            Some(uri) => Some(
                ObjectStoreSpillRuntime::open_for_host(
                    host,
                    io,
                    uri,
                    credentials,
                    Arc::clone(&account),
                )?
                .with_cancellation(cancelled),
            ),
            None => None,
        };
        if local.is_none() && remote.is_none() {
            return Ok(None);
        }
        Ok(Some(Self {
            local,
            remote,
            account,
            logical_files_created: Arc::new(AtomicU64::new(0)),
        }))
    }

    pub fn local(&self) -> Option<&DiskSpillRuntime> {
        self.local.as_ref()
    }

    pub fn remote(&self) -> Option<&ObjectStoreSpillRuntime> {
        self.remote.as_ref()
    }

    pub fn account(&self) -> &Arc<QuerySpillAccount> {
        &self.account
    }

    pub fn create_tiered_spill_file(
        &self,
        tag: &str,
    ) -> exn::Result<TieredSpillFileWriter, IoError> {
        let (Some(local_rt), Some(remote_rt)) = (&self.local, &self.remote) else {
            exn::bail!(IoError::internal(
                "create_tiered_spill_file requires both local and remote spill tiers"
            ));
        };
        self.logical_files_created.fetch_add(1, Ordering::Relaxed);
        let start_remote = matches!(
            local_rt.governor().pressure_for_path(local_rt.query_dir()),
            SpillPressureState::Overflow | SpillPressureState::Critical
        );
        let active = if start_remote {
            ActiveTier::Remote(None)
        } else {
            ActiveTier::Local(None)
        };
        Ok(TieredSpillFileWriter {
            tag: tag.to_owned(),
            local_rt: local_rt.clone(),
            remote_rt: remote_rt.clone(),
            completed: Vec::new(),
            batch_map: Vec::new(),
            active,
        })
    }
}

impl SpillRuntime for TieredSpillRuntime {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        match (&self.local, &self.remote) {
            (Some(local), None) => {
                self.logical_files_created.fetch_add(1, Ordering::Relaxed);
                local.create_spill_file(tag)
            }
            (None, Some(remote)) => {
                self.logical_files_created.fetch_add(1, Ordering::Relaxed);
                remote.create_spill_file(tag)
            }
            (Some(_), Some(_)) => Ok(Box::new(self.create_tiered_spill_file(tag)?)),
            (None, None) => {
                exn::bail!(IoError::invalid_sql(
                    "Spill runtime has neither local nor remote storage configured"
                ))
            }
        }
    }

    fn bytes_spilled(&self) -> u64 {
        let local = self.local.as_ref().map_or(0, SpillRuntime::bytes_spilled);
        let remote = self.remote.as_ref().map_or(0, SpillRuntime::bytes_spilled);
        local.saturating_add(remote)
    }

    fn files_created(&self) -> u64 {
        self.logical_files_created.load(Ordering::Relaxed)
    }

    fn live_bytes(&self) -> u64 {
        let local = self.local.as_ref().map_or(0, SpillRuntime::live_bytes);
        let remote = self.remote.as_ref().map_or(0, SpillRuntime::live_bytes);
        local.saturating_add(remote)
    }

    fn local_disk_usage(&self) -> Option<(u64, u64)> {
        self.local.as_ref().and_then(SpillRuntime::local_disk_usage)
    }
}

enum TieredSegment {
    Local(DiskSpillFileReader),
    Remote(ObjectSpillFileReader),
}

impl TieredSegment {
    fn is_local(&self) -> bool {
        matches!(self, Self::Local(_))
    }

    fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }

    fn as_reader(&self) -> &dyn SpillFileReader {
        match self {
            Self::Local(r) => r,
            Self::Remote(r) => r,
        }
    }
}

enum ActiveTier {
    Local(Option<DiskSpillFileWriter>),
    Remote(Option<ObjectSpillFileWriter>),
}

/// Logical spill writer spanning local and remote segments within one spill file.
pub struct TieredSpillFileWriter {
    tag: String,
    local_rt: DiskSpillRuntime,
    remote_rt: ObjectStoreSpillRuntime,
    completed: Vec<TieredSegment>,
    batch_map: Vec<(usize, usize)>,
    active: ActiveTier,
}

impl TieredSpillFileWriter {
    pub fn finish_tiered(mut self) -> exn::Result<TieredSpillFileReader, IoError> {
        match std::mem::replace(&mut self.active, ActiveTier::Remote(None)) {
            ActiveTier::Local(Some(local)) if local.num_batches() > 0 => {
                let reader = local.finish_disk()?;
                self.completed.push(TieredSegment::Local(reader));
            }
            ActiveTier::Remote(Some(remote)) if remote.num_batches() > 0 => {
                let reader = remote.finish_object()?;
                self.completed.push(TieredSegment::Remote(reader));
            }
            ActiveTier::Local(_) | ActiveTier::Remote(_) => {}
        }
        Ok(TieredSpillFileReader {
            segments: self.completed,
            batch_map: self.batch_map,
        })
    }

    fn ensure_local(&mut self) -> exn::Result<Option<&mut DiskSpillFileWriter>, IoError> {
        let ActiveTier::Local(slot) = &mut self.active else {
            return Ok(None);
        };
        if slot.is_none() {
            let pressure = self
                .local_rt
                .governor()
                .pressure_for_path(self.local_rt.query_dir());
            if matches!(
                pressure,
                SpillPressureState::Overflow | SpillPressureState::Critical
            ) {
                self.active = ActiveTier::Remote(None);
                return Ok(None);
            }
            match self.local_rt.create_disk_spill_file(&self.tag) {
                Ok(writer) => *slot = Some(writer),
                Err(err) if err.code == ErrorCode::QuotaExceeded => {
                    self.active = ActiveTier::Remote(None);
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }
        let ActiveTier::Local(Some(local)) = &mut self.active else {
            unreachable!("local writer initialized");
        };
        Ok(Some(local))
    }

    fn ensure_remote(&mut self) -> exn::Result<&mut ObjectSpillFileWriter, IoError> {
        if !matches!(self.active, ActiveTier::Remote(_)) {
            self.active = ActiveTier::Remote(None);
        }
        let ActiveTier::Remote(slot) = &mut self.active else {
            unreachable!("remote tier selected");
        };
        if slot.is_none() {
            *slot = Some(self.remote_rt.create_object_spill_file(&self.tag)?);
        }
        Ok(slot.as_mut().expect("remote writer initialized"))
    }

    /// Transitions from local to remote tier after `QuotaExceeded`. Seals any committed
    /// local batches into `self.completed` and returns the number of active rows already
    /// persisted from the current call (nonzero only if streaming subdivision wrote a prefix).
    fn transition_to_remote(&mut self, before_batches: usize) -> exn::Result<usize, IoError> {
        let ActiveTier::Local(Some(local)) =
            std::mem::replace(&mut self.active, ActiveTier::Remote(None))
        else {
            return Ok(0);
        };
        let after_batches = local.num_batches();
        if after_batches == 0 {
            // No batches committed to this local segment -> drop & unlink cleanly.
            drop(local);
            return Ok(0);
        }
        let seg_idx = self.completed.len();
        let reader = local.finish_disk()?;
        let mut partial_rows = 0usize;
        for local_idx in before_batches..after_batches {
            self.batch_map.push((seg_idx, local_idx));
            partial_rows = partial_rows.saturating_add(reader.batch_rows(local_idx).unwrap_or(0));
        }
        self.completed.push(TieredSegment::Local(reader));
        Ok(partial_rows)
    }

    fn write_remote_batch(
        &mut self,
        batch: &RowVector,
        streaming: bool,
    ) -> exn::Result<u64, IoError> {
        let seg_idx = self.completed.len();
        let remote = self.ensure_remote()?;
        let before = remote.num_batches();
        let written = if streaming {
            remote.write_streaming_batch(batch)?
        } else {
            remote.write_batch(batch)?
        };
        let after = remote.num_batches();
        for local_idx in before..after {
            self.batch_map.push((seg_idx, local_idx));
        }
        Ok(written)
    }

    fn write_remote_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        let seg_idx = self.completed.len();
        let remote = self.ensure_remote()?;
        let before = remote.num_batches();
        let written = remote.write_wire_chunk(bytes)?;
        let after = remote.num_batches();
        for local_idx in before..after {
            self.batch_map.push((seg_idx, local_idx));
        }
        Ok(written)
    }

    fn append_batch(&mut self, batch: &RowVector, streaming: bool) -> exn::Result<u64, IoError> {
        let seg_idx = self.completed.len();
        if let Some(local) = self.ensure_local()? {
            let before = local.num_batches();
            let before_compressed = local.compressed_bytes();
            let res = if streaming {
                local.write_streaming_batch(batch)
            } else {
                local.write_batch(batch)
            };
            match res {
                Ok(written) => {
                    let after = local.num_batches();
                    let device_id = local.device_id();
                    for local_idx in before..after {
                        self.batch_map.push((seg_idx, local_idx));
                    }
                    // If local volume just crossed into Overflow pressure, proactively seal
                    // so subsequent batches flow to remote without stalling local headroom.
                    if matches!(
                        self.local_rt.governor().device_pressure(device_id),
                        SpillPressureState::Overflow | SpillPressureState::Critical
                    ) {
                        let _ = self.transition_to_remote(after)?;
                    }
                    return Ok(written);
                }
                Err(err) if err.code == ErrorCode::QuotaExceeded => {
                    let local_written = local.compressed_bytes().saturating_sub(before_compressed);
                    let rows_already_written = self.transition_to_remote(before)?;
                    if rows_already_written == 0 {
                        return self.write_remote_batch(batch, streaming);
                    }
                    let tail = slice_remaining_active_rows(batch, rows_already_written);
                    if tail.active_rows() == 0 {
                        return Ok(local_written);
                    }
                    let remote_written = self.write_remote_batch(&tail, streaming)?;
                    return Ok(local_written.saturating_add(remote_written));
                }
                Err(err) => return Err(err),
            }
        }
        self.write_remote_batch(batch, streaming)
    }
}

impl SpillFileWriter for TieredSpillFileWriter {
    fn retained_bytes(&self) -> usize {
        let active = match &self.active {
            ActiveTier::Local(Some(local)) => local.retained_bytes(),
            ActiveTier::Remote(Some(remote)) => remote.retained_bytes(),
            ActiveTier::Local(None) | ActiveTier::Remote(None) => 0,
        };
        active.saturating_add(self.batch_map.capacity() * size_of::<(usize, usize)>())
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append_batch(batch, false)
    }

    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.append_batch(batch, true)
    }

    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        let seg_idx = self.completed.len();
        if let Some(local) = self.ensure_local()? {
            let before = local.num_batches();
            match local.write_wire_chunk(bytes) {
                Ok(written) => {
                    let after = local.num_batches();
                    for local_idx in before..after {
                        self.batch_map.push((seg_idx, local_idx));
                    }
                    return Ok(written);
                }
                Err(err) if err.code == ErrorCode::QuotaExceeded => {
                    let _ = self.transition_to_remote(before)?;
                    return self.write_remote_wire_chunk(bytes);
                }
                Err(err) => return Err(err),
            }
        }
        self.write_remote_wire_chunk(bytes)
    }

    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
        Ok(Box::new((*self).finish_tiered()?))
    }
}

/// Thread-safe random-access spill reader spanning heterogeneous local and remote segments.
pub struct TieredSpillFileReader {
    segments: Vec<TieredSegment>,
    batch_map: Vec<(usize, usize)>,
}

impl TieredSpillFileReader {
    pub fn local_segment_count(&self) -> usize {
        self.segments.iter().filter(|s| s.is_local()).count()
    }

    pub fn remote_segment_count(&self) -> usize {
        self.segments.iter().filter(|s| s.is_remote()).count()
    }

    fn resolve(&self, idx: usize) -> Option<(&dyn SpillFileReader, usize)> {
        let &(seg_idx, local_idx) = self.batch_map.get(idx)?;
        Some((self.segments.get(seg_idx)?.as_reader(), local_idx))
    }
}

impl SpillFileReader for TieredSpillFileReader {
    fn num_batches(&self) -> usize {
        self.batch_map.len()
    }

    fn batch_rows(&self, idx: usize) -> Option<usize> {
        let (reader, local_idx) = self.resolve(idx)?;
        reader.batch_rows(local_idx)
    }

    fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
        let (reader, local_idx) = self.resolve(idx)?;
        reader.decoded_batch_bytes(local_idx)
    }

    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        let (reader, local_idx) = self.resolve(idx)?;
        reader.read_working_bytes(local_idx)
    }

    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let Some((reader, local_idx)) = self.resolve(idx) else {
            exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
        };
        reader.read_wire_chunk(local_idx)
    }

    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        if indices.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut pos = 0usize;
        while pos < indices.len() {
            let Some(&(seg_idx, first_local)) = self.batch_map.get(indices[pos]) else {
                exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
            };
            let mut group = vec![first_local];
            let mut end = pos + 1;
            while end < indices.len() {
                let Some(&(next_seg, next_local)) = self.batch_map.get(indices[end]) else {
                    exn::bail!(IoError::data_corruption("Invalid wire chunk spill index"));
                };
                if next_seg != seg_idx {
                    break;
                }
                group.push(next_local);
                end += 1;
            }
            let segment = self
                .segments
                .get(seg_idx)
                .ok_or_else(|| IoError::data_corruption("Missing tiered spill segment"))?;
            out.extend(segment.as_reader().read_wire_chunks(&group)?);
            pos = end;
        }
        Ok(out)
    }

    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
        let Some((reader, local_idx)) = self.resolve(idx) else {
            exn::bail!(IoError::data_corruption(format!(
                "Spill batch index {idx} out of bounds (len {})",
                self.batch_map.len()
            )));
        };
        reader.read_batch(local_idx)
    }
}

fn slice_remaining_active_rows(batch: &RowVector, skip_active_rows: usize) -> RowVector {
    let compacted = batch.compact();
    let start = skip_active_rows.min(compacted.num_rows);
    compacted.slice(start, compacted.num_rows - start)
}
