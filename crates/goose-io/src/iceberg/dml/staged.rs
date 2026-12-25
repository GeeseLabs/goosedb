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

//! Staged data file ingestion for atomic Iceberg `UPDATE` and `MERGE` DML commits.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_ir::Schema;

use crate::child_uri;
use crate::error::IoError;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::writer::IcebergStagedFile;
use crate::iceberg::writer::compute_data_file_stats;
use crate::iceberg::writer::move_file;
use crate::iceberg::writer::validate_precomputed_footer_stats;
use crate::iceberg::writer::validate_staged_partition_map;
use crate::local_io::AdmittedFile;
use crate::sink::validate_relative_file;

pub(super) struct StagedIngestCtx<'a> {
    pub(super) backend: &'a CompactBackend,
    pub(super) base_uri: &'a str,
    pub(super) ir_schema: &'a Schema,
    pub(super) active_schema: &'a IcebergSchema,
    pub(super) spec_id: i32,
    pub(super) part_spec: Option<&'a PartitionSpec>,
    pub(super) next_snap: i64,
    pub(super) next_seq: i64,
    pub(super) commit_id: &'a str,
    pub(super) live_keys: &'a HashSet<FileRefKey>,
}

fn validate_claimed_rows(claimed: u64, actual: i64) -> exn::Result<(), IoError> {
    if actual < 0 || u64::try_from(actual) != Ok(claimed) {
        exn::bail!(IoError::data_corruption(format!(
            "Staged DML file row count mismatch: claimed {claimed}, footer reported {actual}"
        )));
    }
    Ok(())
}

/// Validates and ingests a staged data file into the new DML snapshot, returning `None` if a
/// local staged file legitimately has zero rows. Validates stats, row counts, URI containment,
/// and partition values BEFORE moving or uploading any bytes.
pub(super) fn ingest_staged_file(
    ctx: &StagedIngestCtx<'_>,
    idx: usize,
    staged: &IcebergStagedFile,
    seen_remote_uris: &mut HashSet<String>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<Option<TrackedManifestEntry>, IoError> {
    validate_relative_file(Path::new(&staged.relative_name))?;
    let format = IcebergDataFormat::of_path(&staged.relative_name);
    let (data_uri, stats, file_len) = match ctx.backend {
        CompactBackend::Local(dir) => {
            if staged.remote_uri.is_some() {
                exn::bail!(IoError::invalid_sql(
                    "Local Iceberg DML commit cannot reference a remote staged file URI"
                ));
            }
            // Always verify actual local file footer/catalog stats before moving.
            let stats =
                compute_data_file_stats(&staged.staged_path, ctx.ir_schema, ctx.active_schema)?;
            validate_claimed_rows(staged.rows_written, stats.record_count)?;
            validate_staged_partition_map(
                &staged.partition_values,
                ctx.active_schema,
                ctx.part_spec,
                Some(&stats),
            )?;
            if stats.record_count == 0 {
                return Ok(None);
            }
            let rel = format!(
                "data/dml-{}-{}-{idx:05}.{}",
                ctx.next_snap,
                ctx.commit_id,
                format.extension()
            );
            let dst = dir.join(&rel);
            move_file(&staged.staged_path, &dst)?;
            guard.track_local_path(dst.clone());
            let len = i64::try_from(
                std::fs::metadata(&dst)
                    .map_err(|e| crate::local_access_error(&dst, e))?
                    .len(),
            )
            .map_err(|_| IoError::overflow("Staged data file size overflow"))?;
            (child_uri(ctx.base_uri, &rel), stats, len)
        }
        CompactBackend::Remote { store, .. } => {
            if let Some(remote_uri) = staged.remote_uri.as_deref() {
                let canonical = crate::canonicalize_remote_uri(remote_uri)?;
                let canonical_base = crate::canonicalize_remote_uri(ctx.base_uri)?;
                let data_prefix = format!("{}/data/", canonical_base.trim_end_matches('/'));
                if !canonical.starts_with(&data_prefix) {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file URI must reside under the table data/ directory"
                    ));
                }
                if IcebergDataFormat::of_path(&canonical) != format {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file extension does not match relative_name format"
                    ));
                }
                let remote_key = ctx.backend.file_key(ctx.base_uri, &canonical);
                if ctx.live_keys.contains(&remote_key) {
                    crate::IoGlobalContext::current()
                        .retain_uncertain_uploads([canonical.as_str()]);
                    exn::bail!(IoError::cas_conflict(
                        "Remote staged DML file URI is already live in base snapshot"
                    ));
                }
                if !seen_remote_uris.insert(canonical.clone()) {
                    exn::bail!(IoError::cas_conflict(
                        "Duplicate remote staged DML file URI"
                    ));
                }
                let stats = staged.precomputed_stats.as_ref().ok_or_else(|| {
                    IoError::invalid_sql("Remote staged DML file requires precomputed_stats")
                })?;
                validate_precomputed_footer_stats(stats, ctx.active_schema)?;
                validate_claimed_rows(staged.rows_written, stats.record_count)?;
                validate_staged_partition_map(
                    &staged.partition_values,
                    ctx.active_schema,
                    ctx.part_spec,
                    Some(stats),
                )?;
                if stats.record_count == 0 {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file must contain at least one row"
                    ));
                }
                if staged.bytes_written == 0 {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file must record positive bytes_written"
                    ));
                }
                let len = i64::try_from(staged.bytes_written)
                    .map_err(|_| IoError::overflow("Remote staged file size overflow"))?;
                (canonical, stats.clone(), len)
            } else {
                let stats =
                    compute_data_file_stats(&staged.staged_path, ctx.ir_schema, ctx.active_schema)?;
                validate_claimed_rows(staged.rows_written, stats.record_count)?;
                validate_staged_partition_map(
                    &staged.partition_values,
                    ctx.active_schema,
                    ctx.part_spec,
                    Some(&stats),
                )?;
                if stats.record_count == 0 {
                    return Ok(None);
                }
                let bytes = AdmittedFile::read_file(&staged.staged_path)
                    .map_err(|e| crate::local_access_error(&staged.staged_path, e))?;
                let len = i64::try_from(bytes.len())
                    .map_err(|_| IoError::overflow("Uploaded staged file size overflow"))?;
                let rel = format!(
                    "data/dml-{}-{}-{idx:05}.{}",
                    ctx.next_snap,
                    ctx.commit_id,
                    format.extension()
                );
                let uri = child_uri(ctx.base_uri, &rel);
                let st = Arc::clone(store);
                let dst = uri.clone();
                guard.track_remote_uri(uri.clone());
                crate::run_io(async move { st.write_all(&dst, bytes).await })?;
                (uri, stats, len)
            }
        }
    };
    Ok(Some(TrackedManifestEntry {
        spec_id: ctx.spec_id,
        effective_seq: ctx.next_seq,
        legacy_mixed_manifest: false,
        source_manifest: None,
        entry: ManifestEntry {
            status: 1,
            snapshot_id: Some(ctx.next_snap),
            sequence_number: Some(ctx.next_seq),
            file_sequence_number: Some(ctx.next_seq),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: data_uri,
                file_format: format.manifest_name().to_owned(),
                partition: staged.partition_values.clone(),
                record_count: stats.record_count,
                file_size_in_bytes: file_len,
                column_sizes: stats.column_sizes,
                value_counts: stats.value_counts,
                null_value_counts: stats.null_value_counts,
                nan_value_counts: stats.nan_value_counts,
                lower_bounds: stats.lower_bounds,
                upper_bounds: stats.upper_bounds,
                split_offsets: stats.split_offsets,
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        },
    }))
}
