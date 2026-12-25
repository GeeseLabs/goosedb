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

//! Commit-layer physical-semantic invariants for `MAINTAIN` privilege enforcement:
//!
//! 1. Only Iceberg `replace` commits are permitted for data maintenance (rejecting `append`,
//!    `overwrite`, `delete`).
//! 2. Order-independent cryptographic multiset digest ([`RowsetDigest`]) verifies that a `replace`
//!    rewrite preserves the exact logical rowset across binpacking, sorting, Z-Order, or Hilbert
//!    clustering, rejecting any row addition, deletion, duplication, or single-cell mutation even
//!    when row counts match.
//! 3. Snapshot GC validation ([`validate_snapshot_gc_transition`]) ensures `current-snapshot-id`,
//!    active schemas, all named branches/tags (`refs`), and every file referenced by retained
//!    snapshots remain untouched.

use std::collections::HashSet;
use std::hash::Hash;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_vector::RowVector;

use super::CompactBackend;
use super::FileRefKey;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::reader::IcebergTableSource;
use crate::table_source::TableSource;

const VERIFY_BATCH_ROWS: usize = 8192;
const CANONICAL_F32_NAN_BITS: u32 = 0x7fc0_0000;
const CANONICAL_F64_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;

/// Order-independent 256-bit multiset digest over logical rows.
///
/// Each row is domain-hashed with `blake3` into two 128-bit unsigned lanes that accumulate via
/// wrapping addition (`Z / 2^128 Z x Z / 2^128 Z`), preserving commutativity across arbitrary row
/// reorderings while remaining sensitive to duplicate multiplicity (unlike XOR).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowsetDigest {
    pub lane_lo: u128,
    pub lane_hi: u128,
    pub row_count: u64,
}

impl RowsetDigest {
    pub fn update_batch(&mut self, batch: &RowVector) {
        let num_cols = batch.columns.len();
        for row in batch.active_indices() {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"goosedb-maintain-row-v1");
            hasher.update(&(num_cols as u64).to_le_bytes());
            for col in 0..num_cols {
                let value = batch.column(col).get_scalar(row);
                hash_scalar(&mut hasher, &value);
            }
            let bytes = *hasher.finalize().as_bytes();
            let lo = u128::from_le_bytes(bytes[..16].try_into().expect("16-byte blake3 half"));
            let hi = u128::from_le_bytes(bytes[16..].try_into().expect("16-byte blake3 half"));
            self.lane_lo = self.lane_lo.wrapping_add(lo);
            self.lane_hi = self.lane_hi.wrapping_add(hi);
            self.row_count = self.row_count.saturating_add(1);
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.lane_lo = self.lane_lo.wrapping_add(other.lane_lo);
        self.lane_hi = self.lane_hi.wrapping_add(other.lane_hi);
        self.row_count = self.row_count.saturating_add(other.row_count);
    }

    pub fn from_table_source(src: &dyn TableSource) -> exn::Result<Self, IoError> {
        let mut digest = Self::default();
        let (morsels, _) = src.plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            VERIFY_BATCH_ROWS,
        ))?;
        for morsel in morsels {
            for batch in src.read_morsel(&morsel, VERIFY_BATCH_ROWS)? {
                digest.update_batch(&batch);
            }
        }
        Ok(digest)
    }
}

fn hash_scalar(h: &mut blake3::Hasher, value: &ScalarValue) {
    match value {
        ScalarValue::Null(_) => {
            h.update(&[0]);
        }
        ScalarValue::Boolean(b) => {
            h.update(&[1, u8::from(*b)]);
        }
        ScalarValue::Int8(v) => {
            h.update(&[2, *v as u8]);
        }
        ScalarValue::Int16(v) => {
            h.update(&[3]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Int32(v) => {
            h.update(&[4]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Int64(v) => {
            h.update(&[5]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::UInt8(v) => {
            h.update(&[6, *v]);
        }
        ScalarValue::UInt16(v) => {
            h.update(&[7]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::UInt32(v) => {
            h.update(&[8]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::UInt64(v) => {
            h.update(&[9]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Float32(v) => {
            h.update(&[10]);
            let bits = if v.is_nan() {
                CANONICAL_F32_NAN_BITS
            } else {
                v.to_bits()
            };
            h.update(&bits.to_le_bytes());
        }
        ScalarValue::Float64(v) => {
            h.update(&[11]);
            let bits = if v.is_nan() {
                CANONICAL_F64_NAN_BITS
            } else {
                v.to_bits()
            };
            h.update(&bits.to_le_bytes());
        }
        ScalarValue::Decimal128(v, p, s) => {
            h.update(&[12, *p, *s as u8]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Utf8(s) => {
            h.update(&[13]);
            h.update(&(s.len() as u64).to_le_bytes());
            h.update(s.as_bytes());
        }
        ScalarValue::Binary(b) => {
            h.update(&[14]);
            h.update(&(b.len() as u64).to_le_bytes());
            h.update(b);
        }
        ScalarValue::Date32(v) => {
            h.update(&[15]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::TimestampMicros(v) => {
            h.update(&[16]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Variant(v) => {
            h.update(&[17]);
            let bytes = v.as_bytes();
            h.update(&(bytes.len() as u64).to_le_bytes());
            h.update(bytes);
        }
        other => {
            h.update(&[255]);
            let repr = format!("{other:?}");
            h.update(&(repr.len() as u64).to_le_bytes());
            h.update(repr.as_bytes());
        }
    }
}

/// Enforces that maintenance data commits only emit Iceberg `replace` snapshots.
pub fn validate_maintain_commit_operation(operation: &str) -> exn::Result<(), IoError> {
    if operation != "replace" {
        exn::bail!(IoError::access_denied(format!(
            "MAINTAIN privilege only permits 'replace' compaction snapshots, rejected operation '{operation}'"
        )));
    }
    Ok(())
}

/// Enforces exact logical rowset equivalence between pre-compaction and post-compaction digests.
pub fn validate_replace_rowset_equivalence(
    before: RowsetDigest,
    after: RowsetDigest,
    context: &str,
) -> exn::Result<(), IoError> {
    if before != after {
        exn::bail!(IoError::access_denied(format!(
            "MAINTAIN logical rowset equivalence violation ({context}): before_rows={}, after_rows={}, digest_match={}",
            before.row_count,
            after.row_count,
            before.lane_lo == after.lane_lo && before.lane_hi == after.lane_hi
        )));
    }
    Ok(())
}

/// Verifies at the commit boundary that compacted output files in `next_snapshot_id` contain the
/// exact logical rowset (and Iceberg v3 row lineage) of the replaced input files in
/// `prev_snapshot_id` after applying all active deletes.
pub(super) fn verify_compaction_rowset_equivalence(
    backend: &CompactBackend,
    metadata: &IcebergTableMetadata,
    prev_snapshot_id: i64,
    next_snapshot_id: i64,
    input_keys: &HashSet<FileRefKey>,
    output_keys: &HashSet<FileRefKey>,
) -> exn::Result<(), IoError> {
    let (table_dir, store, credentials) = match backend {
        CompactBackend::Local(dir) => (dir.clone(), None, StorageCredentials::default()),
        CompactBackend::Remote {
            obj_store, catalog, ..
        } => (
            PathBuf::new(),
            Some(Arc::clone(obj_store)),
            catalog
                .as_ref()
                .map(|(_, creds)| creds.clone())
                .unwrap_or_default(),
        ),
    };
    let to_key_strings = |keys: &HashSet<FileRefKey>| -> HashSet<String> {
        keys.iter()
            .map(|k| match k {
                FileRefKey::Local(p) => p.to_string_lossy().into_owned(),
                FileRefKey::Remote(u) => u.clone(),
            })
            .collect()
    };
    let before_keys = to_key_strings(input_keys);
    let after_keys = to_key_strings(output_keys);

    let before_count = before_keys.len();
    let after_count = after_keys.len();

    let before_src = IcebergTableSource::open_snapshot_files_for_compaction(
        "maintain_verify_before".to_owned(),
        table_dir.clone(),
        metadata.clone(),
        prev_snapshot_id,
        before_keys,
        store.clone(),
        credentials.clone(),
    )?;
    let after_src = IcebergTableSource::open_snapshot_files_for_compaction(
        "maintain_verify_after".to_owned(),
        table_dir,
        metadata.clone(),
        next_snapshot_id,
        after_keys,
        store,
        credentials,
    )?;
    if before_src.try_data_files()?.len() != before_count
        || after_src.try_data_files()?.len() != after_count
    {
        exn::bail!(IoError::access_denied(
            "MAINTAIN compaction verification failed: snapshot data files did not match expected rewrite keys"
        ));
    }

    let before_digest = RowsetDigest::from_table_source(&before_src)?;
    let after_digest = RowsetDigest::from_table_source(&after_src)?;
    validate_replace_rowset_equivalence(
        before_digest,
        after_digest,
        &format!("snapshot {prev_snapshot_id} -> {next_snapshot_id}"),
    )
}

/// Validates snapshot expiration (`EXPIRE SNAPSHOTS`) metadata transition and GC deletion set
/// before publishing metadata or deleting files.
pub fn validate_snapshot_gc_transition<K: Eq + Hash>(
    before: &IcebergTableMetadata,
    after: &IcebergTableMetadata,
    kept_files: &HashSet<K>,
    files_to_delete: &HashSet<K>,
) -> exn::Result<(), IoError> {
    if after.table_uuid != before.table_uuid || after.format_version != before.format_version {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC cannot change table-uuid or format-version"
        ));
    }
    if after.current_snapshot_id != before.current_snapshot_id {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC cannot change current-snapshot-id"
        ));
    }
    if after.current_schema_id != before.current_schema_id
        || after.schemas.len() != before.schemas.len()
    {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC cannot modify table schemas"
        ));
    }
    if after.extra.get("refs") != before.extra.get("refs") {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC cannot modify branch or tag refs"
        ));
    }
    let before_ids: HashSet<i64> = before.snapshots.iter().map(|s| s.snapshot_id).collect();
    let after_ids: HashSet<i64> = after.snapshots.iter().map(|s| s.snapshot_id).collect();
    if let Some(current_id) = before.current_snapshot_id
        && !after_ids.contains(&current_id)
    {
        exn::bail!(IoError::access_denied(format!(
            "MAINTAIN snapshot GC cannot expire current snapshot {current_id}"
        )));
    }
    if let Some(refs) = before.extra.get("refs").and_then(|v| v.as_object()) {
        for (ref_name, spec) in refs {
            if let Some(sid) = spec.get("snapshot-id").and_then(|v| v.as_i64())
                && !after_ids.contains(&sid)
            {
                exn::bail!(IoError::access_denied(format!(
                    "MAINTAIN snapshot GC cannot expire snapshot {sid} referenced by '{ref_name}'"
                )));
            }
        }
    }
    for sid in &after_ids {
        if !before_ids.contains(sid) {
            exn::bail!(IoError::access_denied(format!(
                "MAINTAIN snapshot GC cannot introduce new snapshot {sid}"
            )));
        }
    }
    if !files_to_delete.is_disjoint(kept_files) {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC attempted to delete a file still referenced by retained snapshots"
        ));
    }
    Ok(())
}
