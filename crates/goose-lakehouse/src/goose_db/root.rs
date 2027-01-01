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

//! Local and remote byte-range reader + 1-GET tail footer opener for `.goose` v3 files.

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_format::file::DEFAULT_TAIL_READ_BYTES;
use goose_format::file::FILE_HEADER_BYTES;
use goose_format::file::FILE_TRAILER_BYTES;
use goose_format::file::FileHeader;
use goose_format::file::FileTrailer;
use goose_format::file::MAX_FOOTER_BYTES;
use goose_format::file::MIN_FILE_BYTES;
use goose_vector::eval_memory::ReadBudget;

use crate::IoError;
use crate::PreadFile;
use crate::credentials::StorageCredentials;
use crate::decoded_cache::Key;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::GooseFileView;
use crate::goose_db::io_error;
use crate::is_remote_uri;
use crate::local_path_from_location;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::object_store::admitted_file_len;
use crate::object_store::admitted_metadata_range;
use crate::object_store::admitted_try_read_suffix;
use crate::object_store::run_io;

/// Default tail read window for 1-GET remote and local `.goose` opens (64 KiB).
pub(crate) const REMOTE_TAIL_BYTES: u64 = DEFAULT_TAIL_READ_BYTES;

fn with_location(error: exn::Exn<IoError>, key: &str) -> exn::Exn<IoError> {
    let mut detail = (*error).clone();
    detail.message = format!("{}: {}", crate::redact_uri(key), detail.message);
    error.raise(detail)
}

/// Opens a local `.goose` v3 file using a single tail read (plus a 12-byte header check when the
/// file is larger than [`REMOTE_TAIL_BYTES`]).
pub(crate) fn read_local_file_view(
    file: &PreadFile,
    len: u64,
) -> Result<Arc<GooseFileView>, IoError> {
    if len < MIN_FILE_BYTES {
        exn::bail!(IoError::data_corruption(
            "Goose file is too small to contain header and trailer"
        ));
    }
    let tail_start = len.saturating_sub(REMOTE_TAIL_BYTES);
    let tail_len = (len - tail_start) as usize;
    let mut tail = vec![0u8; tail_len];
    file.read_exact_at(tail_start, &mut tail)?;
    if tail_start > 0 {
        let mut header = [0u8; FILE_HEADER_BYTES];
        file.read_exact_at(0, &mut header)?;
        FileHeader::decode(&header).into_io()?;
    }
    let view = GooseFileView::open_from_tail_with_reserve(
        len,
        &tail,
        |offset, size| {
            let mut buf = vec![0u8; size];
            file.read_exact_at(offset, &mut buf)?;
            Ok(Bytes::from(buf))
        },
        |bytes| {
            ReadBudget::current_with_memory(file.container_memory()).reserve(bytes, "Goose footer")
        },
    )?;
    Ok(Arc::new(view))
}

/// Opens a remote `.goose` v3 file with one suffix GET returning both object length and tail.
/// Stores without suffix reads fall back to `file_len` + one tail range GET.
pub(crate) fn read_remote_file_view(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> Result<Arc<GooseFileView>, IoError> {
    let (len, tail) = match admitted_try_read_suffix(store, key, REMOTE_TAIL_BYTES as usize)? {
        Some(suffix) => suffix,
        None => {
            let len = admitted_file_len(store, key)?;
            let start = len.saturating_sub(REMOTE_TAIL_BYTES);
            let tail = admitted_metadata_range(store, key, start, (len - start) as usize)?;
            (len, tail)
        }
    };
    remote_file_view_from_tail(store, key, len, tail)
}

/// Opens a remote `.goose` v3 file of known length with one tail range GET and no HEAD request.
pub(crate) fn read_remote_file_view_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    len: u64,
) -> Result<Arc<GooseFileView>, IoError> {
    let (start, size) = remote_tail_range(len);
    let tail = admitted_metadata_range(store, key, start, size)?;
    remote_file_view_from_tail(store, key, len, tail)
}

/// The byte range `[start, start + size)` holding the tail that a remote open of a `len`-byte
/// `.goose` file reads first. A footer larger than [`REMOTE_TAIL_BYTES`] costs one extra range GET.
pub(crate) fn remote_tail_range(len: u64) -> (u64, usize) {
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    (start, (len - start) as usize)
}

/// Opens a remote `.goose` v3 file from a prefetched tail; see [`remote_tail_range`].
pub(crate) fn remote_file_view_from_tail(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    len: u64,
    tail: Bytes,
) -> Result<Arc<GooseFileView>, IoError> {
    decode_remote_tail(store, key, len, tail).map_err(|e| with_location(e, key))
}

fn decode_remote_tail(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    len: u64,
    tail: Bytes,
) -> Result<Arc<GooseFileView>, IoError> {
    if len < MIN_FILE_BYTES || tail.len() < FILE_TRAILER_BYTES {
        exn::bail!(IoError::data_corruption("Short Goose object tail"));
    }
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    if tail.len() as u64 != len - start && tail.len() != FILE_TRAILER_BYTES {
        exn::bail!(IoError::data_corruption("Short Goose object tail"));
    }
    // The complete footer, including its trailer and any fetched prefix,
    // identifies this decode even when the store supplies no version token.
    let trailer = FileTrailer::decode(&tail, len).into_io()?;
    let offset = trailer.footer_offset;
    let size = trailer.footer_comp_len as usize;
    let tail_start = len - tail.len() as u64;
    let payload = if offset < tail_start {
        admitted_metadata_range(store, key, offset, size)?
    } else {
        tail.slice((offset - tail_start) as usize..tail.len() - FILE_TRAILER_BYTES)
    };
    if tail_start == 0 {
        FileHeader::decode(&tail).into_io()?;
    }
    let version = Key::new(key, len, &payload, &tail[tail.len() - FILE_TRAILER_BYTES..]);
    let host = crate::object_store::default_host();
    let cache = Arc::clone(&crate::LakehouseGlobalContext::of(&host).goose_views);
    if let Some(view) = cache.get(version) {
        return Ok(view);
    }
    let view = Arc::new(GooseFileView::open_from_tail_with_reserve(
        len,
        &tail,
        |_, _| Ok(payload.clone()),
        |bytes| ReadBudget::current_for_host(&host).reserve(bytes, "Goose footer"),
    )?);
    cache.insert(
        version,
        view.clone(),
        view.raw_footer_bytes().len().saturating_mul(2),
    );
    Ok(view)
}

#[derive(Clone)]
pub(crate) enum LocationReader {
    Local(Arc<PreadFile>),
    Remote(Arc<dyn ObjectStore>),
}

impl LocationReader {
    pub(crate) fn open(
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<(Self, Option<u64>), IoError> {
        if crate::is_stdin_location(location) || crate::contains_glob(location) {
            exn::bail!(IoError::invalid_sql("Expected a single Goose data file"));
        }
        credentials.location_policy().check_read_path(location)?;
        if is_remote_uri(location) {
            let store = crate::open_store_for_location(location, credentials)?;
            Ok((Self::Remote(store), None))
        } else {
            let path = local_path_from_location(location)?;
            Self::open_local(&path)
        }
    }

    pub(crate) fn open_local(path: &Path) -> Result<(Self, Option<u64>), IoError> {
        let meta = std::fs::metadata(path).map_err(io_error)?;
        if !meta.is_file() {
            exn::bail!(IoError::invalid_sql("Goose file must be a regular file"));
        }
        let pread = PreadFile::open(path)?;
        let len = parquet::file::reader::Length::len(&pread);
        Ok((Self::Local(Arc::new(pread)), Some(len)))
    }

    pub(crate) fn as_local(&self) -> Option<&Arc<PreadFile>> {
        match self {
            Self::Local(file) => Some(file),
            Self::Remote(_) => None,
        }
    }

    pub(crate) fn read_file_view(
        &self,
        key: &str,
        len: Option<u64>,
    ) -> Result<Arc<GooseFileView>, IoError> {
        match self {
            Self::Local(file) => read_local_file_view(
                file,
                len.ok_or_else(|| IoError::internal("Missing Goose file size"))?,
            )
            .map_err(|e| with_location(e, key)),
            Self::Remote(store) => match len {
                Some(len) => read_remote_file_view_with_len(store, key, len),
                None => read_remote_file_view(store, key),
            },
        }
    }

    /// Opens the footer that another process planned from, named by the file length, footer
    /// offset and footer checksum it observed. A cache hit still reads the trailer to verify
    /// that the file ends in the planned footer. A file that no longer ends in it
    /// fails with a CAS conflict, so every reader of one plan sees the same stripes.
    pub(crate) fn read_pinned_file_view(
        &self,
        key: &str,
        len: u64,
        footer_offset: u64,
        footer_crc32: u32,
    ) -> Result<Arc<GooseFileView>, IoError> {
        let size = len
            .checked_sub(footer_offset)
            .and_then(|size| usize::try_from(size).ok())
            .filter(|&size| size > FILE_TRAILER_BYTES && size <= 2 * MAX_FOOTER_BYTES)
            .ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Invalid Goose stage footer bounds for {}",
                    crate::redact_uri(key)
                ))
            })?;
        let cache = Arc::clone(
            &crate::LakehouseGlobalContext::of(&crate::object_store::default_host()).goose_views,
        );
        let version = Key::new(
            key,
            len,
            &footer_crc32.to_le_bytes(),
            ("pinned", footer_offset),
        );
        let cached = cache.get(version);
        let size = if cached.is_some() {
            FILE_TRAILER_BYTES
        } else {
            size
        };
        let start = len - size as u64;
        let tail = match self {
            Self::Local(file) => {
                let mut tail = vec![0u8; size];
                file.read_exact_at(start, &mut tail)?;
                Bytes::from(tail)
            }
            Self::Remote(store) => admitted_metadata_range(store, key, start, size)?,
        };
        let trailer = FileTrailer::decode(&tail, len)
            .into_io()
            .map_err(|e| with_location(e, key))?;
        let changed = || IoError::cas_conflict("Goose file changed after its scan was planned");
        if (trailer.footer_offset, trailer.footer_crc32) != (footer_offset, footer_crc32) {
            exn::bail!(changed());
        }
        if let Some(view) = cached {
            if trailer != view.trailer {
                exn::bail!(changed());
            }
            return Ok(view);
        }
        let view = GooseFileView::open_from_tail(len, &tail, |_, _| Err(changed().into()))
            .map_err(|e| with_location(e, key))?;
        view.validate_all_stripes()
            .map_err(|e| with_location(e, key))?;
        let view = Arc::new(view);
        cache.insert(
            version,
            Arc::clone(&view),
            view.raw_footer_bytes().len().saturating_mul(2),
        );
        Ok(view)
    }

    /// Reads multiple byte ranges, coalescing ranges separated by <= `max_gap_bytes` into single
    /// I/O calls via [`crate::coalesce::CoalescedReadPlan`].
    pub(crate) fn read_ranges_coalesced_with_gap(
        &self,
        key: &str,
        ranges: &[(u64, usize)],
        max_gap_bytes: u64,
    ) -> Result<(Vec<Bytes>, u64), IoError> {
        const COALESCE_MAX_RUN_BYTES: u64 = 16 << 20;
        if ranges.is_empty() {
            return Ok((Vec::new(), 0));
        }
        match self {
            Self::Local(file) => {
                let policy = goose_io::coalesce::CoalescePolicy::gap_bounded(
                    max_gap_bytes,
                    COALESCE_MAX_RUN_BYTES,
                );
                let plan = goose_io::coalesce::CoalescedReadPlan::build(ranges, policy)?;
                let mut chunks = Vec::with_capacity(plan.physical_ranges().len());
                for phys in plan.physical_ranges() {
                    let chunk = if phys.len == 0 {
                        Bytes::new()
                    } else {
                        file.read_column_chunk(phys.start, phys.len)?.data().clone()
                    };
                    chunks.push(chunk);
                }
                let out = plan.scatter(&chunks)?;
                Ok((out, plan.total_physical_bytes()))
            }
            Self::Remote(store) => {
                let store = Arc::clone(store);
                let key = key.to_owned();
                let byte_ranges: Vec<_> = ranges
                    .iter()
                    .map(|&(off, len)| ByteRange::new(off, len))
                    .collect();
                let opts = CoalesceOptions {
                    max_gap_bytes: max_gap_bytes as usize,
                    ..Default::default()
                };
                let res =
                    run_io(
                        async move { store.get_ranges_coalesced(&key, &byte_ranges, opts).await },
                    )?;
                let total_bytes: u64 = res.iter().map(|b| b.len() as u64).sum();
                Ok((res, total_bytes))
            }
        }
    }
}
