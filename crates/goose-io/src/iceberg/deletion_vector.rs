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

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;

use goose_iceberg_spec::puffin;
use goose_vector::eval_memory::ReadBudget;
use goose_vector::eval_memory::ReadReservation;
use roaring::RoaringTreemap;

use crate::CacheHint;
use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;

pub(super) const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";

/// Describes a single Deletion Vector blob written inside an Apache Iceberg v3 Puffin file.
#[derive(Debug, Clone)]
pub struct WrittenDeletionVector {
    pub referenced_data_file: String,
    pub content_offset: i64,
    pub content_size_in_bytes: i64,
    pub cardinality: u64,
}

/// Encodes one or more Iceberg v3 `deletion-vector-v1` blobs into spec-compliant Puffin bytes.
///
/// Each item in `deletes_by_file` is `(referenced_data_file_path, deleted_row_positions)`.
pub fn encode_puffin_deletion_vectors_to_bytes(
    deletes_by_file: &[(String, Vec<u64>)],
) -> exn::Result<(Vec<u8>, Vec<WrittenDeletionVector>), IoError> {
    let mut references = HashSet::new();
    let mut ordered_refs = Vec::new();
    let mut vectors = puffin::Vectors::new();

    for (reference, positions) in deletes_by_file {
        if positions.is_empty() {
            continue;
        }
        if !references.insert(reference) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "More than one deletion vector references the same data file",
            )));
        }
        if positions.iter().any(|&pos| pos > i64::MAX as u64) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Deletion vector row positions must fit in a non-negative i64",
            )));
        }
        let bitmap: RoaringTreemap = positions.iter().copied().collect();
        ordered_refs.push((reference.clone(), bitmap.len()));
        vectors.insert(reference.clone(), bitmap);
    }

    let file = puffin::write_puffin(&vectors)
        .map_err(|e| IoError::data_corruption(format!("Failed to encode Puffin DV file: {e}")))?;
    let blobs = puffin::puffin_blobs(&file)
        .map_err(|e| IoError::data_corruption(format!("Failed to index Puffin DV blobs: {e}")))?;
    let mut by_ref: HashMap<String, (i64, i64)> = HashMap::with_capacity(blobs.len());
    for blob in blobs {
        let Some(ref_file) = blob.properties.get("referenced-data-file") else {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Missing referenced-data-file in encoded Puffin blob",
            )));
        };
        let offset = i64::try_from(blob.offset)
            .map_err(|_| IoError::data_corruption("Puffin DV offset exceeds i64"))?;
        let length = i64::try_from(blob.length)
            .map_err(|_| IoError::data_corruption("Puffin DV length exceeds i64"))?;
        by_ref.insert(ref_file.clone(), (offset, length));
    }

    let mut written = Vec::with_capacity(ordered_refs.len());
    for (ref_file, cardinality) in ordered_refs {
        let (content_offset, content_size_in_bytes) =
            by_ref.remove(&ref_file).ok_or_else(|| {
                IoError::data_corruption("Encoded Puffin file missing expected deletion vector")
            })?;
        written.push(WrittenDeletionVector {
            referenced_data_file: ref_file,
            content_offset,
            content_size_in_bytes,
            cardinality,
        });
    }
    Ok((file, written))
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
pub fn read_puffin_deletion_vector(
    path: &Path,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    let (start, size, end) = validate_puffin_dv_bounds(content_offset, content_size_in_bytes)?;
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
    if file_len < 20 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic)
        .map_err(|e| IoError::data_corruption(format!("Failed to read Puffin magic: {e}")))?;
    if &magic != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin file magic",
        )));
    }
    let mut tail = [0u8; 12];
    file.seek(SeekFrom::End(-12))
        .map_err(|e| IoError::data_corruption(format!("Puffin footer seek failed: {e}")))?;
    file.read_exact(&mut tail)
        .map_err(|e| IoError::data_corruption(format!("Puffin footer read failed: {e}")))?;
    let footer_start = validate_puffin_tail(&tail, file_len, end)?;
    file.seek(SeekFrom::Start(footer_start))
        .map_err(|e| IoError::data_corruption(format!("Puffin footer seek failed: {e}")))?;
    file.read_exact(&mut magic)
        .map_err(|e| IoError::data_corruption(format!("Puffin footer read failed: {e}")))?;
    if &magic != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    file.seek(SeekFrom::Start(start))
        .map_err(|e| IoError::data_corruption(format!("Puffin DV seek failed: {e}")))?;
    let _input = ReadBudget::current().reserve(size, "Puffin deletion vector input")?;
    let mut blob = Vec::new();
    blob.try_reserve_exact(size).map_err(|e| {
        IoError::data_corruption(format!("Could not allocate Puffin DV buffer: {e}"))
    })?;
    file.take(size as u64)
        .read_to_end(&mut blob)
        .map_err(|e| IoError::data_corruption(format!("Puffin DV read failed: {e}")))?;
    if blob.len() != size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    decode_deletion_vector_v1(&blob)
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
    let (start, size, end) = validate_puffin_dv_bounds(content_offset, content_size_in_bytes)?;
    // The cache checks the authorized version lease before probing the origin.
    // Reuse its length for the hot read so read_all never requests it again.
    let file_len = store.file_metadata(key).await?.length;
    if file_len < 20 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    let input_size = if file_len <= 512 * 1024 {
        file_len as usize
    } else {
        size
    };
    let input = memory.reserve(input_size, "Puffin deletion vector input")?;
    if file_len <= 512 * 1024 {
        let all = crate::IoGlobalContext::current()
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
        if &all[..4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin file magic",
            )));
        }
        let footer_start = validate_puffin_tail(&all[all.len() - 12..], file_len, end)? as usize;
        if &all[footer_start..footer_start + 4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin footer prefix",
            )));
        }
        let start_u = start as usize;
        return Ok((all.slice(start_u..start_u + size), input));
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
    let footer_start = validate_puffin_tail(tail.as_ref(), file_len, end)?;
    let footer_magic = store
        .get_with_hint(key, footer_start, 4, CacheHint::HotMetadata)
        .await?;
    if footer_magic.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    let blob = store
        .get_with_hint(key, start, size, CacheHint::HotMetadata)
        .await?;
    if blob.len() != size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    Ok((blob, input))
}

/// Reads an Iceberg v3 `deletion-vector-v1` blob from an [`ObjectStore`] (routing through
/// `CacheHint::HotMetadata` for `cache2` L1 caching) into a compact [`RoaringTreemap`].
pub fn read_puffin_deletion_vector_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = crate::object_store::io_deadline();
    let memory = ReadBudget::current();
    let (blob, _input) =
        crate::run_io(crate::object_store::before_deadline(deadline, async move {
            fetch_puffin_dv_blob_async(&memory, &store, &key, content_offset, content_size_in_bytes)
                .await
        }))?;
    decode_deletion_vector_v1(&blob)
}

fn validate_puffin_dv_bounds(
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<(u64, usize, u64), IoError> {
    let start = u64::try_from(content_offset)
        .ok()
        .filter(|&start| start >= 4)
        .ok_or_else(|| IoError::data_corruption("Invalid Puffin DV offset"))?;
    let size = usize::try_from(content_size_in_bytes)
        .ok()
        .filter(|&size| (1..=256 * 1024 * 1024).contains(&size))
        .ok_or_else(|| IoError::data_corruption("Invalid Puffin DV size"))?;
    let end = start
        .checked_add(size as u64)
        .ok_or_else(|| IoError::data_corruption("Puffin DV range overflow"))?;
    Ok((start, size, end))
}

pub(super) fn validate_puffin_tail(
    tail: &[u8],
    file_len: u64,
    end: u64,
) -> exn::Result<u64, IoError> {
    let (footer_range, _) = puffin::parse_footer_tail(tail, file_len)
        .map_err(|e| IoError::data_corruption(format!("Invalid Puffin footer: {e}")))?;
    let footer_start = footer_range.start;
    if end > footer_start {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Puffin DV extends past the blob section",
        )));
    }
    Ok(footer_start)
}

/// Encodes sorted, deduplicated 64-bit row positions into the Apache Iceberg v3
/// `deletion-vector-v1` binary payload: `[be32 len][magic 0xD1D33964][Roaring64 portable][be32
/// crc32]`.
pub fn encode_deletion_vector_v1(sorted_positions: &[u64]) -> exn::Result<Vec<u8>, IoError> {
    let bitmap: RoaringTreemap = sorted_positions.iter().copied().collect();
    let vectors = puffin::Vectors::from([("_".to_string(), bitmap)]);
    let file = puffin::write_puffin(&vectors)
        .map_err(|e| IoError::data_corruption(format!("Failed to encode deletion vector: {e}")))?;
    let blobs = puffin::puffin_blobs(&file)
        .map_err(|e| IoError::data_corruption(format!("Failed to index deletion vector: {e}")))?;
    let blob = blobs
        .first()
        .ok_or_else(|| IoError::data_corruption("Encoded Puffin missing deletion vector blob"))?;
    Ok(file[blob.offset..blob.offset + blob.length].to_vec())
}

/// Decodes an Apache Iceberg v3 `deletion-vector-v1` binary blob into a compact [`RoaringTreemap`].
pub fn decode_deletion_vector_v1(blob: &[u8]) -> exn::Result<RoaringTreemap, IoError> {
    Ok(decode_puffin_dv_blob(blob, &ReadBudget::current())?.0)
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
