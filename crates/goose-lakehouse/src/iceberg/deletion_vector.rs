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

use std::path::Path;
use std::sync::Arc;

pub(crate) use goose_iceberg_spec::puffin::PUFFIN_MAGIC;
pub use goose_iceberg_spec::puffin::WrittenDeletionVector;
use goose_iceberg_spec::puffin::{self};
use goose_vector::eval_memory::ReadBudget;
use goose_vector::eval_memory::ReadReservation;
use roaring::RoaringTreemap;

use crate::CacheHint;
use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;

/// Encodes one or more Iceberg v3 `deletion-vector-v1` blobs into spec-compliant Puffin bytes.
///
/// Each item in `deletes_by_file` is `(referenced_data_file_path, deleted_row_positions)`.
pub fn encode_puffin_deletion_vectors_to_bytes(
    deletes_by_file: &[(String, Vec<u64>)],
) -> exn::Result<(Vec<u8>, Vec<WrittenDeletionVector>), IoError> {
    puffin::encode_deletion_vectors(
        deletes_by_file
            .iter()
            .map(|(r, p)| (r.as_str(), p.as_slice())),
    )
    .map_err(|e| exn::Exn::new(IoError::data_corruption(e.to_string())))
}

/// Writes one or more Iceberg v3 `deletion-vector-v1` blobs into a spec-compliant Puffin file.
///
/// Each item in `deletes_by_file` is `(referenced_data_file_path, deleted_row_positions)`.
pub fn write_puffin_deletion_vectors(
    path: &Path,
    _snapshot_id: i64,
    _sequence_number: i64,
    deletes_by_file: &[(String, Vec<u64>)],
) -> exn::Result<Vec<WrittenDeletionVector>, IoError> {
    let (file, written) = encode_puffin_deletion_vectors_to_bytes(deletes_by_file)?;

    // A bare file name has an empty parent; it lives in the working directory.
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", parent.display()))
        })?;
    }

    AdmittedFile::replace_file(path, &file).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to write Puffin DV file {}: {e}",
            path.display()
        ))
    })?;

    Ok(written)
}

/// Reads an Iceberg v3 `deletion-vector-v1` blob from a local Puffin file at the given byte range
/// into a compact 64-bit Roaring bitmap ([`RoaringTreemap`]).
#[cfg(feature = "test-utils")]
pub fn read_puffin_deletion_vector(
    path: &Path,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    read_puffin_deletion_vector_with_budget(
        path,
        content_offset,
        content_size_in_bytes,
        &ReadBudget::current_with_memory(None),
    )
}

pub(crate) fn read_puffin_deletion_vector_with_budget(
    path: &Path,
    content_offset: i64,
    content_size_in_bytes: i64,
    memory: &ReadBudget,
) -> exn::Result<RoaringTreemap, IoError> {
    let bounds = puffin::validate_dv_bounds(content_offset, content_size_in_bytes)
        .map_err(|e| IoError::data_corruption(e.to_string()))?;
    let mut file = AdmittedFile::open(path).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to open Puffin DV file {}: {e}",
            path.display()
        ))
    })?;
    let file_len = file
        .metadata()
        .map_err(|e| IoError::data_corruption(format!("Puffin stat failed: {e}")))?
        .len();
    if file_len < puffin::MIN_PUFFIN_FILE_SIZE
        || bounds
            .end
            .checked_add(16)
            .is_none_or(|min_len| min_len > file_len)
    {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    let _input = memory.reserve(bounds.size, "Puffin deletion vector input")?;
    let _bitmap = memory.reserve(
        bounds.size.max(size_of::<RoaringTreemap>()),
        "Puffin deletion bitmap",
    )?;
    puffin::read_dv_from_reader(&mut file, file_len, content_offset, content_size_in_bytes)
        .map_err(|e| IoError::data_corruption(e.to_string()).into())
}

/// Fetches raw Iceberg v3 `deletion-vector-v1` blob bytes asynchronously from an [`ObjectStore`]
/// without performing Roaring decoding on the async I/O runtime.
pub(crate) async fn fetch_puffin_dv_blob_async(
    memory: &ReadBudget,
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<(bytes::Bytes, ReadReservation), IoError> {
    let bounds = puffin::validate_dv_bounds(content_offset, content_size_in_bytes)
        .map_err(|e| IoError::data_corruption(e.to_string()))?;
    // The cache checks the authorized version lease before probing the origin.
    // Reuse its length for the hot read so read_all never requests it again.
    let file_len = store.file_metadata(key).await?.length;
    if file_len < puffin::MIN_PUFFIN_FILE_SIZE {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    let input_size = if file_len <= 512 * 1024 {
        file_len as usize
    } else {
        bounds.size
    };
    let input = memory.reserve(input_size, "Puffin deletion vector input")?;
    if file_len <= 512 * 1024 {
        let (_, io) = crate::object_store::IoRequestContext::for_poll()
            .await
            .resolved_host_and_io();
        let all = io
            .read_transferred(
                store.as_ref(),
                file_len,
                store.get_with_hint(key, 0, file_len as usize, CacheHint::HotMetadata),
                |bytes| bytes.len() as u64,
            )
            .await?;
        if all.len() as u64 != file_len {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Puffin file read",
            )));
        }
        let slice =
            puffin::extract_dv_blob_from_puffin(&all, content_offset, content_size_in_bytes)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
        return Ok((all.slice_ref(slice), input));
    }

    let head = store
        .get_with_hint(key, 0, 4, CacheHint::HotMetadata)
        .await?;
    if head.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin file magic",
        )));
    }
    let tail = store
        .get_with_hint(key, file_len - 12, 12, CacheHint::HotMetadata)
        .await?;
    let footer_start = validate_puffin_tail(tail.as_ref(), file_len, bounds.end)?;
    let footer_magic = store
        .get_with_hint(key, footer_start, 4, CacheHint::HotMetadata)
        .await?;
    if footer_magic.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    let blob = store
        .get_with_hint(key, bounds.offset, bounds.size, CacheHint::HotMetadata)
        .await?;
    if blob.len() != bounds.size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    Ok((blob, input))
}

/// Reads an Iceberg v3 `deletion-vector-v1` blob from an [`ObjectStore`] (routing through
/// `CacheHint::HotMetadata` for `cache2` L1 caching) into a compact [`RoaringTreemap`].
#[cfg(feature = "test-utils")]
pub fn read_puffin_deletion_vector_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    read_puffin_deletion_vector_from_store_with_budget(
        store,
        key,
        content_offset,
        content_size_in_bytes,
        &ReadBudget::current_with_memory(None),
    )
}

pub(crate) fn read_puffin_deletion_vector_from_store_with_budget(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
    memory: &ReadBudget,
) -> exn::Result<RoaringTreemap, IoError> {
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = crate::object_store::io_deadline();
    let fetch_memory = memory.clone();
    let (blob, _input) =
        crate::run_io(crate::object_store::before_deadline(deadline, async move {
            fetch_puffin_dv_blob_async(
                &fetch_memory,
                &store,
                &key,
                content_offset,
                content_size_in_bytes,
            )
            .await
        }))?;
    Ok(decode_puffin_dv_blob(&blob, memory)?.0)
}

pub(crate) fn validate_puffin_tail(
    tail: &[u8],
    file_len: u64,
    end: u64,
) -> exn::Result<u64, IoError> {
    puffin::validate_file_tail_for_blob(tail, file_len, end)
        .map_err(|e| exn::Exn::new(IoError::data_corruption(e.to_string())))
}

/// Encodes sorted, deduplicated 64-bit row positions into the Apache Iceberg v3
/// `deletion-vector-v1` binary payload: `[be32 len][magic 0xD1D33964][Roaring64 portable][be32
/// crc32]`.
#[cfg(feature = "test-utils")]
pub fn encode_deletion_vector_v1(sorted_positions: &[u64]) -> exn::Result<Vec<u8>, IoError> {
    puffin::encode_vector_positions(sorted_positions)
        .map_err(|e| exn::Exn::new(IoError::data_corruption(e.to_string())))
}

/// Decodes an Apache Iceberg v3 `deletion-vector-v1` binary blob into a compact [`RoaringTreemap`].
#[cfg(feature = "test-utils")]
pub fn decode_deletion_vector_v1(blob: &[u8]) -> exn::Result<RoaringTreemap, IoError> {
    Ok(decode_puffin_dv_blob(blob, &ReadBudget::current_with_memory(None))?.0)
}

#[cfg(feature = "test-utils")]
pub fn decode_deletion_vector_v1_for_host(
    blob: &[u8],
    host: &goose_ir::GlobalContext,
) -> exn::Result<RoaringTreemap, IoError> {
    Ok(decode_puffin_dv_blob(blob, &ReadBudget::current_for_host(host))?.0)
}

pub(crate) fn decode_puffin_dv_blob(
    blob: &[u8],
    memory: &ReadBudget,
) -> exn::Result<(RoaringTreemap, ReadReservation), IoError> {
    // Use the serialized size estimate before constructing the Roaring containers.
    let charge = memory.reserve(
        blob.len().max(size_of::<RoaringTreemap>()),
        "Puffin deletion bitmap",
    )?;
    let bitmap = puffin::read_vector(blob).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Invalid Iceberg v3 deletion vector: {e}"
        )))
    })?;
    Ok((bitmap, charge))
}
