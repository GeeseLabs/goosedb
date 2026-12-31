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
//! 2. Order-independent keyed cryptographic multiset digest ([`RowsetDigest`]) with a fresh
//!    post-commitment CSPRNG 256-bit key verifies that a `replace` rewrite preserves the exact
//!    logical rowset across binpacking, sorting, Z-Order, or Hilbert clustering, defeating offline
//!    Wagner k-tree birthday forgeries as well as any row addition, deletion, duplication, or
//!    single-cell mutation even when row counts match.
//! 3. Snapshot GC validation ([`validate_snapshot_gc_transition`]) ensures immutable table
//!    metadata, schemas, partition specs, `current-snapshot-id`, all named branches/tags (`refs`),
//!    retained snapshot records, and every file referenced by retained snapshots remain untouched.

use std::collections::HashSet;
use std::hash::Hash;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_vector::RowVector;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::normalize_data_file_key;
use crate::table_source::TableSource;

const VERIFY_BATCH_ROWS: usize = 8192;
const CANONICAL_F32_NAN_BITS: u32 = 0x7fc0_0000;
const CANONICAL_F64_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;
const DEFAULT_DIGEST_KEY_DOMAIN: &[u8] = b"goosedb-maintain-rowset-default-v1";

/// Order-independent 256-bit keyed multiset digest over logical rows.
///
/// Each row is hashed with keyed `blake3` into two 128-bit unsigned lanes that accumulate via
/// wrapping addition (`Z / 2^128 Z x Z / 2^128 Z`), preserving commutativity across arbitrary row
/// reorderings while remaining sensitive to duplicate multiplicity (unlike XOR). Commit-time
/// compaction verification draws a fresh 256-bit CSPRNG key *after* receiving worker outputs so
/// offline Wagner k-tree collision search cannot target the commit verifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowsetDigest {
    key: [u8; 32],
    pub lane_lo: u128,
    pub lane_hi: u128,
    pub row_count: u64,
}

impl Default for RowsetDigest {
    fn default() -> Self {
        Self::new_keyed(*blake3::hash(DEFAULT_DIGEST_KEY_DOMAIN).as_bytes())
    }
}

impl RowsetDigest {
    pub fn new_keyed(key: [u8; 32]) -> Self {
        Self {
            key,
            lane_lo: 0,
            lane_hi: 0,
            row_count: 0,
        }
    }

    pub fn random_key() -> exn::Result<[u8; 32], IoError> {
        let mut key = [0u8; 32];
        aws_lc_rs::rand::fill(&mut key)
            .map_err(|_| IoError::internal("Failed to generate CSPRNG key for rowset digest"))?;
        Ok(key)
    }

    pub fn update_batch(&mut self, batch: &RowVector) {
        let cols: Vec<usize> = (0..batch.columns.len()).collect();
        self.update_batch_columns(batch, &cols);
    }

    pub fn update_batch_columns(&mut self, batch: &RowVector, col_indices: &[usize]) {
        for row in batch.active_indices() {
            self.update_row(batch, row, col_indices);
        }
    }

    pub(crate) fn update_row(&mut self, batch: &RowVector, row: usize, col_indices: &[usize]) {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(b"goosedb-maintain-row-v1");
        hasher.update(&(col_indices.len() as u64).to_le_bytes());
        for &col in col_indices {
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

    pub fn merge(&mut self, other: Self) {
        debug_assert_eq!(
            self.key, other.key,
            "Cannot merge RowsetDigests computed under different keys"
        );
        self.lane_lo = self.lane_lo.wrapping_add(other.lane_lo);
        self.lane_hi = self.lane_hi.wrapping_add(other.lane_hi);
        self.row_count = self.row_count.saturating_add(other.row_count);
    }

    pub fn from_table_source(src: &dyn TableSource) -> exn::Result<Self, IoError> {
        let cols: Vec<usize> = (0..src.schema().len()).collect();
        Self::from_table_source_keyed_columns(
            src,
            *blake3::hash(DEFAULT_DIGEST_KEY_DOMAIN).as_bytes(),
            &cols,
        )
    }

    pub fn from_table_source_keyed_columns(
        src: &dyn TableSource,
        key: [u8; 32],
        col_indices: &[usize],
    ) -> exn::Result<Self, IoError> {
        let mut digest = Self::new_keyed(key);
        let (morsels, _) = src.plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            VERIFY_BATCH_ROWS,
        ))?;
        for morsel in morsels {
            for batch in src.read_morsel(&morsel, VERIFY_BATCH_ROWS)? {
                digest.update_batch_columns(&batch, col_indices);
            }
        }
        Ok(digest)
    }
}

fn hash_tagged(h: &mut blake3::Hasher, tag: u8, bytes: &[u8]) {
    h.update(&[tag]);
    h.update(bytes);
}

fn hash_len_prefixed(h: &mut blake3::Hasher, tag: u8, bytes: &[u8]) {
    h.update(&[tag]);
    h.update(&(bytes.len() as u64).to_le_bytes());
    h.update(bytes);
}

fn hash_scalar(h: &mut blake3::Hasher, value: &ScalarValue) {
    match value {
        ScalarValue::Null(_) => hash_tagged(h, 0, &[]),
        ScalarValue::Boolean(b) => hash_tagged(h, 1, &[u8::from(*b)]),
        ScalarValue::Int8(v) => hash_tagged(h, 2, &[*v as u8]),
        ScalarValue::Int16(v) => hash_tagged(h, 3, &v.to_le_bytes()),
        ScalarValue::Int32(v) => hash_tagged(h, 4, &v.to_le_bytes()),
        ScalarValue::Int64(v) => hash_tagged(h, 5, &v.to_le_bytes()),
        ScalarValue::UInt8(v) => hash_tagged(h, 6, &[*v]),
        ScalarValue::UInt16(v) => hash_tagged(h, 7, &v.to_le_bytes()),
        ScalarValue::UInt32(v) => hash_tagged(h, 8, &v.to_le_bytes()),
        ScalarValue::UInt64(v) => hash_tagged(h, 9, &v.to_le_bytes()),
        ScalarValue::Float32(v) => {
            let bits = if v.is_nan() {
                CANONICAL_F32_NAN_BITS
            } else {
                v.to_bits()
            };
            hash_tagged(h, 10, &bits.to_le_bytes());
        }
        ScalarValue::Float64(v) => {
            let bits = if v.is_nan() {
                CANONICAL_F64_NAN_BITS
            } else {
                v.to_bits()
            };
            hash_tagged(h, 11, &bits.to_le_bytes());
        }
        ScalarValue::Decimal128(v, p, s) => {
            h.update(&[12, *p, *s as u8]);
            h.update(&v.to_le_bytes());
        }
        ScalarValue::Utf8(s) => hash_len_prefixed(h, 13, s.as_bytes()),
        ScalarValue::Binary(b) => hash_len_prefixed(h, 14, b),
        ScalarValue::Date32(v) => hash_tagged(h, 15, &v.to_le_bytes()),
        ScalarValue::TimestampMicros(v) => hash_tagged(h, 16, &v.to_le_bytes()),
        ScalarValue::Variant(v) => hash_len_prefixed(h, 17, v.as_bytes()),
        other => hash_len_prefixed(h, 255, format!("{other:?}").as_bytes()),
    }
}

/// Enforces that maintenance data commits only emit Iceberg `replace` snapshots.
pub fn validate_maintain_commit_operation(operation: &str) -> exn::Result<(), IoError> {
    goose_iceberg_spec::maintenance::validate_maintain_commit_operation(operation)
        .map_err(|e| IoError::access_denied(e.to_string()).into())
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
            before.key == after.key
                && before.lane_lo == after.lane_lo
                && before.lane_hi == after.lane_hi
        )));
    }
    Ok(())
}

fn validate_v3_manifest_row_id_ranges(
    manifest_list: &[ManifestListEntry],
    manifest_unassigned_rows: &[i64],
    next_snap: i64,
    snapshot_first_row_id: Option<i64>,
    next_row_id: Option<i64>,
) -> exn::Result<(), IoError> {
    if manifest_list.len() != manifest_unassigned_rows.len() {
        exn::bail!(IoError::internal(
            "Manifest list length did not match unassigned row counts"
        ));
    }
    let floor = u64::try_from(snapshot_first_row_id.unwrap_or(0))
        .map_err(|_| IoError::access_denied("Negative v3 snapshot first_row_id"))?;
    let ceiling = u64::try_from(next_row_id.unwrap_or(0))
        .map_err(|_| IoError::access_denied("Negative v3 next_row_id"))?;
    let mut ranges: Vec<(Option<u64>, u64)> = Vec::new();
    for (entry, &unassigned_rows) in manifest_list.iter().zip(manifest_unassigned_rows) {
        if entry.content != 0 || entry.added_snapshot_id != next_snap || unassigned_rows <= 0 {
            continue;
        }
        let first = entry
            .first_row_id
            .map(u64::try_from)
            .transpose()
            .map_err(|_| IoError::access_denied("Negative v3 manifest first_row_id"))?;
        ranges.push((first, unassigned_rows as u64));
    }
    goose_iceberg_spec::maintenance::validate_v3_manifest_row_id_ranges(&ranges, floor, ceiling)
        .map_err(|e| IoError::access_denied(e.to_string()).into())
}

fn verify_mixed_v3_rowset_and_lineage(
    before_src: &dyn TableSource,
    after_src: &dyn TableSource,
    commit_key: [u8; 32],
    row_id_col: usize,
    floor: i64,
    ceiling: i64,
    context: &str,
) -> exn::Result<(), IoError> {
    let ncols = before_src.schema().len();
    let all_cols: Vec<usize> = (0..ncols).collect();
    let user_and_seq_cols: Vec<usize> = (0..ncols).filter(|&i| i != row_id_col).collect();

    let mut before_user = RowsetDigest::new_keyed(commit_key);
    let mut before_v3_lineage = RowsetDigest::new_keyed(commit_key);
    let mut before_v2_unassigned: u64 = 0;
    let (before_morsels, _) = before_src.plan_morsels(goose_vector::ScanPlanRequest::new(
        None,
        &[],
        VERIFY_BATCH_ROWS,
    ))?;
    for morsel in before_morsels {
        for batch in before_src.read_morsel(&morsel, VERIFY_BATCH_ROWS)? {
            for row in batch.active_indices() {
                before_user.update_row(&batch, row, &user_and_seq_cols);
                match batch.column(row_id_col).get_scalar(row) {
                    ScalarValue::Null(_) => {
                        before_v2_unassigned = before_v2_unassigned.saturating_add(1);
                    }
                    ScalarValue::Int64(_) => {
                        before_v3_lineage.update_row(&batch, row, &all_cols);
                    }
                    _ => exn::bail!(IoError::access_denied(
                        "MAINTAIN compaction input contained non-integer _row_id"
                    )),
                }
            }
        }
    }

    let mut after_user = RowsetDigest::new_keyed(commit_key);
    let mut after_v3_lineage = RowsetDigest::new_keyed(commit_key);
    let mut seen_fresh_row_ids: HashSet<i64> = HashSet::new();
    let (after_morsels, _) = after_src.plan_morsels(goose_vector::ScanPlanRequest::new(
        None,
        &[],
        VERIFY_BATCH_ROWS,
    ))?;
    for morsel in after_morsels {
        for batch in after_src.read_morsel(&morsel, VERIFY_BATCH_ROWS)? {
            for row in batch.active_indices() {
                after_user.update_row(&batch, row, &user_and_seq_cols);
                let ScalarValue::Int64(rid) = batch.column(row_id_col).get_scalar(row) else {
                    exn::bail!(IoError::access_denied(
                        "MAINTAIN v3 compaction output contained NULL or non-integer _row_id"
                    ));
                };
                if rid < 0 || rid >= ceiling {
                    exn::bail!(IoError::access_denied(format!(
                        "MAINTAIN v3 compaction output _row_id {rid} outside [0, {ceiling})"
                    )));
                }
                if rid >= floor {
                    if !seen_fresh_row_ids.insert(rid) {
                        exn::bail!(IoError::access_denied(format!(
                            "MAINTAIN v3 compaction output contained duplicate fresh _row_id {rid}"
                        )));
                    }
                } else {
                    after_v3_lineage.update_row(&batch, row, &all_cols);
                }
            }
        }
    }

    validate_replace_rowset_equivalence(before_user, after_user, context)?;
    validate_replace_rowset_equivalence(
        before_v3_lineage,
        after_v3_lineage,
        &format!("{context} (existing v3 lineage)"),
    )?;
    if seen_fresh_row_ids.len() as u64 != before_v2_unassigned {
        exn::bail!(IoError::access_denied(format!(
            "MAINTAIN v3 compaction fresh _row_id count mismatch: expected {before_v2_unassigned}, got {}",
            seen_fresh_row_ids.len()
        )));
    }
    Ok(())
}

pub(crate) struct RowsetVerifyCtx<'a> {
    pub(crate) backend: &'a CompactBackend,
    pub(crate) metadata: &'a IcebergTableMetadata,
    pub(crate) prev_snapshot_id: i64,
    pub(crate) next_snapshot_id: i64,
    pub(crate) input_keys: &'a HashSet<FileRefKey>,
    pub(crate) output_keys: &'a HashSet<FileRefKey>,
    pub(crate) manifest_list: &'a [ManifestListEntry],
    pub(crate) manifest_unassigned_rows: &'a [i64],
    pub(crate) snapshot_first_row_id: Option<i64>,
    pub(crate) input_has_complete_lineage: bool,
}

/// Verifies at the commit boundary that compacted output files in `next_snapshot_id` contain the
/// exact logical rowset (and preserved Iceberg v3 row lineage when inputs carry lineage) of the
/// replaced input files in `prev_snapshot_id` after applying all active deletes.
pub(crate) fn verify_compaction_rowset_equivalence(
    ctx: &RowsetVerifyCtx<'_>,
) -> exn::Result<(), IoError> {
    let RowsetVerifyCtx {
        backend,
        metadata,
        prev_snapshot_id,
        next_snapshot_id,
        input_keys,
        output_keys,
        manifest_list,
        manifest_unassigned_rows,
        snapshot_first_row_id,
        input_has_complete_lineage,
    } = *ctx;
    let (table_dir, store, credentials) = match backend {
        CompactBackend::Local(dir) => (dir.clone(), None, StorageCredentials::default()),
        CompactBackend::Remote {
            base_uri,
            store,
            obj_store,
            catalog,
            ..
        } => {
            let local_dir = if crate::is_remote_uri(base_uri) {
                PathBuf::new()
            } else {
                crate::local_path_from_location(base_uri)?
            };
            let creds = catalog
                .as_ref()
                .map(|(_, creds)| creds.clone())
                .unwrap_or_else(|| store.storage_credentials().clone());
            (local_dir, Some(Arc::clone(obj_store)), creds)
        }
    };
    let normalize_keys = |keys: &HashSet<FileRefKey>| -> HashSet<String> {
        keys.iter()
            .map(|k| {
                let raw = match k {
                    FileRefKey::Local(p) => p.to_string_lossy(),
                    FileRefKey::Remote(u) => std::borrow::Cow::Borrowed(u.as_str()),
                };
                normalize_data_file_key(&table_dir, Some(&metadata.location), &raw)
            })
            .collect()
    };
    let before_keys = normalize_keys(input_keys);
    let after_keys = normalize_keys(output_keys);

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

    let compare_lineage = metadata.format_version >= 3 && input_has_complete_lineage;
    let commit_key = RowsetDigest::random_key()?;
    let context = format!("snapshot {prev_snapshot_id} -> {next_snapshot_id}");

    if metadata.format_version >= 3 && !compare_lineage {
        let before_rid = before_src
            .schema()
            .fields()
            .iter()
            .position(|f| f.name == "_row_id");
        let after_rid = after_src
            .schema()
            .fields()
            .iter()
            .position(|f| f.name == "_row_id");
        let (Some(row_id_col), Some(after_col)) = (before_rid, after_rid) else {
            exn::bail!(IoError::access_denied(
                "MAINTAIN v3 compaction verification failed: missing _row_id lineage column"
            ));
        };
        if row_id_col != after_col || before_src.schema().len() != after_src.schema().len() {
            exn::bail!(IoError::access_denied(
                "MAINTAIN compaction verification failed: input and output schemas differ"
            ));
        }
        let floor = snapshot_first_row_id.unwrap_or(0);
        let ceiling = metadata.next_row_id.unwrap_or(0);
        verify_mixed_v3_rowset_and_lineage(
            &before_src,
            &after_src,
            commit_key,
            row_id_col,
            floor,
            ceiling,
            &context,
        )?;
        validate_v3_manifest_row_id_ranges(
            manifest_list,
            manifest_unassigned_rows,
            next_snapshot_id,
            snapshot_first_row_id,
            metadata.next_row_id,
        )?;
    } else {
        if before_src.schema().len() != after_src.schema().len() {
            exn::bail!(IoError::access_denied(
                "MAINTAIN compaction verification failed: input and output schemas differ"
            ));
        }
        let cols: Vec<usize> = (0..before_src.schema().len()).collect();
        let before_digest =
            RowsetDigest::from_table_source_keyed_columns(&before_src, commit_key, &cols)?;
        let after_digest =
            RowsetDigest::from_table_source_keyed_columns(&after_src, commit_key, &cols)?;
        validate_replace_rowset_equivalence(before_digest, after_digest, &context)?;
    }
    Ok(())
}

/// Validates snapshot expiration (`EXPIRE SNAPSHOTS`) metadata transition and GC deletion set
/// before publishing metadata or deleting files.
pub fn validate_snapshot_gc_transition<K: Eq + Hash>(
    before: &IcebergTableMetadata,
    after: &IcebergTableMetadata,
    kept_files: &HashSet<K>,
    files_to_delete: &HashSet<K>,
) -> exn::Result<(), IoError> {
    if !files_to_delete.is_disjoint(kept_files) {
        exn::bail!(IoError::access_denied(
            "MAINTAIN snapshot GC attempted to delete a file still referenced by retained snapshots"
        ));
    }
    let before_spec = before
        .to_spec_metadata()
        .map_err(|e| IoError::access_denied(e.to_string()))?;
    let after_spec = after
        .to_spec_metadata()
        .map_err(|e| IoError::access_denied(e.to_string()))?;
    let empty: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    goose_iceberg_spec::maintenance::validate_snapshot_gc_transition(
        &before_spec,
        &after_spec,
        &empty,
        &empty,
    )
    .map_err(|e| IoError::access_denied(e.to_string()).into())
}
