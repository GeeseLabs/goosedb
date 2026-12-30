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

//! Local filesystem [`ObjectStore`] implementation and file-version fingerprinting.

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::IoError;
use crate::caching::CacheHint;
use crate::object_store::BoxFuture;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::ObjectStore;
use crate::object_store::ObjectStoreMetrics;
use crate::object_store::prepare_coalesced_requests;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::verify_pinned_metadata;
use crate::object_store::verify_pinned_ranges;

#[derive(Default)]
pub struct LocalFileStore {
    pub(crate) metrics: ObjectStoreMetrics,
    local_policy: crate::LocalPathPolicy,
    handles: Mutex<HashMap<PathBuf, (u64, crate::PreadFile)>>,
}

impl LocalFileStore {
    pub fn with_policy(local_policy: crate::LocalPathPolicy) -> Self {
        Self {
            local_policy,
            ..Self::default()
        }
    }

    fn checked_path(&self, key: &str) -> exn::Result<PathBuf, IoError> {
        let path = crate::local_path_from_location(key)?;
        self.local_policy.check_path(&path)?;
        Ok(path)
    }

    fn open_pread(&self, path: &Path) -> exn::Result<crate::PreadFile, IoError> {
        let (_, ver) = file_version(path)?;
        {
            let guard = self.handles.lock();
            if let Some((cached_ver, pread)) = guard.get(path)
                && *cached_ver == ver
            {
                return Ok(pread.clone());
            }
        }
        let pread = crate::PreadFile::open(path)?;
        let mut guard = self.handles.lock();
        if guard.len() >= 256 && !guard.contains_key(path) {
            guard.clear();
        }
        guard.insert(path.to_owned(), (ver, pread.clone()));
        Ok(pread)
    }
}

pub fn file_version(path: &Path) -> exn::Result<(u64, u64), IoError> {
    #[cfg(windows)]
    {
        let file = crate::windows_file::open_metadata_handle(path)
            .map_err(|e| crate::local_access_error(path, e))?;
        file_handle_version_for_path(path, &file)
    }
    #[cfg(not(windows))]
    {
        let m = std::fs::metadata(path).map_err(|e| crate::local_access_error(path, e))?;
        metadata_version(&m)
    }
}

pub(crate) fn file_handle_version_for_path(
    path: &Path,
    file: &File,
) -> exn::Result<(u64, u64), IoError> {
    let m = file
        .metadata()
        .map_err(|e| crate::local_access_error(path, e))?;
    metadata_version_inner(
        &m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        Some(path),
    )
}

pub(crate) fn file_handle_version(file: &File) -> exn::Result<(u64, u64), IoError> {
    let m = file
        .metadata()
        .map_err(|e| IoError::transport(e.to_string()))?;
    metadata_version_inner(
        &m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        None,
    )
}

// Keep the regular-file check and the Unix snapshot on the same stat.
pub(crate) fn regular_file_version(path: &Path) -> Option<(u64, u64)> {
    #[cfg(windows)]
    {
        regular_file_handle_version(&crate::windows_file::open_metadata_handle(path).ok()?)
    }
    #[cfg(not(windows))]
    {
        let m = std::fs::metadata(path).ok()?;
        m.is_file().then(|| metadata_version(&m).ok()).flatten()
    }
}

pub(crate) fn regular_file_handle_version(file: &File) -> Option<(u64, u64)> {
    let m = file.metadata().ok()?;
    if !m.is_file() {
        return None;
    }
    metadata_version(
        &m,
        #[cfg(windows)]
        file,
    )
    .ok()
}

pub(crate) fn metadata_version(
    m: &std::fs::Metadata,
    #[cfg(windows)] file: &File,
) -> exn::Result<(u64, u64), IoError> {
    metadata_version_inner(
        m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        None,
    )
}

fn metadata_version_inner(
    m: &std::fs::Metadata,
    #[cfg(windows)] file: &File,
    #[cfg(windows)] path: Option<&Path>,
) -> exn::Result<(u64, u64), IoError> {
    let mut hash = goose_ir::hash::Xxh3_64::new();
    hash.update(&m.len().to_le_bytes());
    let modified = m
        .modified()
        .map_err(|e| IoError::transport(e.to_string()))?;
    let ns = modified
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| IoError::transport("Unsupported file modification timestamp"))?
        .as_nanos();
    hash.update(&ns.to_le_bytes());
    #[cfg(unix)]
    {
        hash.update(&std::os::unix::fs::MetadataExt::dev(m).to_le_bytes());
        hash.update(&std::os::unix::fs::MetadataExt::ino(m).to_le_bytes());
        hash.update(&std::os::unix::fs::MetadataExt::ctime(m).to_le_bytes());
        hash.update(&std::os::unix::fs::MetadataExt::ctime_nsec(m).to_le_bytes());
    }
    #[cfg(windows)]
    {
        let id = crate::windows_file::file_handle_identity(file).map_err(|e| match path {
            Some(path) => crate::local_access_error(path, e),
            None => IoError::transport(e.to_string()),
        })?;
        hash.update(&std::os::windows::fs::MetadataExt::creation_time(m).to_le_bytes());
        hash.update(&std::os::windows::fs::MetadataExt::last_write_time(m).to_le_bytes());
        id.update_hash(&mut hash);
    }
    Ok((m.len(), hash.digest()))
}

impl ObjectStore for LocalFileStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn supports_local_replay(&self) -> bool {
        true
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.checked_path(key).map(|_| ())
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            file_version(&path).map(Some)
        })
    }
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            Ok(file_version(&path)?.0)
        })
    }
    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let (length, version) = file_version(&path)?;
            Ok(ObjectReadMetadata {
                length,
                version: Some(version),
            })
        })
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let pread = self.open_pread(&path)?;
            let t0 = fastant::Instant::now();
            let request = IoRequestContext::for_poll().await;
            let (host, io) = request.resolved_host_and_io();
            let pread = pread.with_tenant(request.tenant.clone());
            let data = crate::object_store::spawn_blocking_io_for_host(
                &io,
                host,
                request.deadline,
                move || {
                    pread
                        .read_column_chunk(start, len)
                        .map(|slice| slice.data().clone())
                },
            )
            .await
            .map_err(|e| IoError::transport(e.to_string()))??;
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
            self.metrics.record_read(len, t0).await;
            Ok(data)
        })
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        _hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            verify_pinned_ranges(ranges, expected)?;
            let as_metadata = |(length, version)| ObjectReadMetadata {
                length,
                version: Some(version),
            };
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let pread = match self.open_pread(&path) {
                Err(error) if error.code == ErrorCode::TableNotFound => {
                    exn::bail!(IoError::cas_conflict(
                        "Object disappeared during a pinned read"
                    ));
                }
                result => result?,
            };
            let fd_metadata = || pread.version().map(as_metadata);
            verify_pinned_metadata(fd_metadata(), expected)?;
            let Some(plan) = prepare_coalesced_requests(ranges, opts, Some(&self.metrics), true)?
            else {
                return Ok(vec![Bytes::new(); ranges.len()]);
            };
            let count = ranges.len();
            let t0 = fastant::Instant::now();
            let request = IoRequestContext::for_poll().await;
            let (host, io) = request.resolved_host_and_io();
            let reader = pread.clone().with_tenant(request.tenant.clone());
            let result = crate::object_store::spawn_blocking_io_for_host(
                &io,
                host,
                request.deadline,
                move || -> exn::Result<_, IoError> {
                    let mut stripes = vec![Vec::new(); plan.spans.len()];
                    let mut transferred = 0;
                    let requests = plan.requests.len();
                    for (span, _, start, len) in plan.requests {
                        let bytes = reader.read_column_chunk(start, len)?.data().clone();
                        stripes[span].push((start, bytes));
                        transferred += len as u64;
                    }
                    let mut outputs = vec![Bytes::new(); count];
                    for (span, stripes) in plan.spans.iter().zip(&stripes) {
                        reassemble_span_into_outputs(span, stripes, &mut outputs)?;
                    }
                    Ok((outputs, transferred, requests))
                },
            )
            .await
            .map_err(|e| IoError::transport(e.to_string()))?;
            let elapsed_ns = t0.elapsed().as_nanos() as u64;
            verify_pinned_metadata(fd_metadata(), expected)?;
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let (outputs, transferred, requests) = result?;
            self.metrics
                .get_requests
                .fetch_add(requests as u64, Ordering::Relaxed);
            self.metrics
                .bytes_transferred
                .fetch_add(transferred, Ordering::Relaxed);
            self.metrics
                .io_wait_ns
                .fetch_add(elapsed_ns, Ordering::Relaxed);
            Ok(outputs)
        })
    }
    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}
