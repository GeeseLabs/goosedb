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

//! Streaming Copy-on-Write (CoW) Parquet rewrite for Iceberg row-level DML.

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::data_file_key;
use crate::iceberg::writer::compute_data_file_stats;
use crate::iceberg::writer::compute_parquet_footer_stats_from_metadata;

pub(super) struct CowRewriteCtx<'a> {
    pub(super) backend: &'a CompactBackend,
    pub(super) metadata: &'a IcebergTableMetadata,
    pub(super) active_schema: &'a IcebergSchema,
    pub(super) ir_schema: &'a Schema,
    pub(super) base_snapshot_id: i64,
    pub(super) base_uri: &'a str,
    pub(super) next_snap: i64,
    pub(super) next_seq: i64,
    pub(super) commit_id: &'a str,
    pub(super) credentials: &'a StorageCredentials,
}

fn unique_locator_names(schema: &Schema) -> (String, String) {
    let mut suffix = 0usize;
    loop {
        let file = if suffix == 0 {
            "__goose_dml_file".to_owned()
        } else {
            format!("__goose_dml_file_{suffix}")
        };
        let pos = if suffix == 0 {
            "__goose_dml_pos".to_owned()
        } else {
            format!("__goose_dml_pos_{suffix}")
        };
        let collides = |n: &str| schema.fields.iter().any(|f| f.name.eq_ignore_ascii_case(n));
        if !collides(&file) && !collides(&pos) {
            return (file, pos);
        }
        suffix += 1;
    }
}

/// Rewrites surviving rows of a single Iceberg data file into a fresh Parquet file, stripping
/// both existing deletes (via compaction scan) and `delete_positions`, while preserving Iceberg
/// v3 Row Lineage (`_row_id`, `_last_updated_sequence_number`) and Iceberg logical types.
pub(super) fn rewrite_file_cow(
    ctx: &CowRewriteCtx<'_>,
    item: &TrackedManifestEntry,
    delete_positions: &RoaringTreemap,
    has_non_dv: bool,
    seq: usize,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<(Option<TrackedManifestEntry>, u64), IoError> {
    let (table_dir, canonical_key) = match ctx.backend {
        CompactBackend::Local(dir) => (
            dir.clone(),
            data_file_key(dir, Some(ctx.base_uri), &item.entry.data_file.file_path)
                .to_string_lossy()
                .into_owned(),
        ),
        CompactBackend::Remote { .. } => (
            PathBuf::new(),
            resolve_iceberg_location(
                Path::new(""),
                Some(ctx.base_uri),
                &item.entry.data_file.file_path,
            ),
        ),
    };
    let mut allowed = HashSet::with_capacity(1);
    allowed.insert(canonical_key);
    let compaction_src = IcebergTableSource::open_snapshot_files_for_compaction(
        format!("dml_cow_{seq}"),
        table_dir,
        ctx.metadata.clone(),
        ctx.base_snapshot_id,
        allowed,
        ctx.backend.store_ref().cloned(),
        ctx.credentials.clone(),
    )?;
    if compaction_src.try_data_files()?.len() != 1 {
        exn::bail!(IoError::internal(
            "Iceberg DML CoW rewrite could not uniquely resolve target data file in base snapshot"
        ));
    }
    let write_schema = compaction_src.schema().clone();
    let field_ids = compaction_src.field_ids();
    let ice_fields = compaction_src.iceberg_fields().to_vec();
    if field_ids.len() != write_schema.len() || ice_fields.len() != write_schema.len() {
        exn::bail!(IoError::internal(
            "Iceberg DML CoW schema/field-id count mismatch"
        ));
    }
    let (file_col, pos_col) = unique_locator_names(&write_schema);
    let pos_idx = write_schema.len() + 1;
    let src = compaction_src.with_row_locator_columns(&file_col, &pos_col)?;

    let (morsels, _) = src.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 8192))?;
    let write_schema_arc = Arc::new(write_schema.clone());
    let rel = format!(
        "data/dml-cow-{}-{}-{seq:05}.parquet",
        ctx.next_snap, ctx.commit_id
    );
    let data_uri = child_uri(ctx.base_uri, &rel);
    let mut enc = AdaptiveEncoderConfig::default();
    if field_ids.contains(&ROW_ID) {
        enc.column_encodings
            .entry("_row_id".into())
            .or_insert_with(|| "delta_binary_packed".into());
    }

    // When `!has_non_dv`, caller already proved `newly_deleted > 0`, so stream immediately with
    // zero buffering. When `has_non_dv`, buffer up to 16 MiB while `live_deleted == 0` so no-op
    // rewrites on small files create zero artifacts while large files remain strictly bounded.
    const MAX_PENDING_BYTES: usize = 16 * 1024 * 1024;
    let mut pending_before_delete: Vec<RowVector> = Vec::new();
    let mut pending_bytes: usize = 0;
    let mut writer: Option<AdaptiveParquetWriter> = None;
    let mut local_abs: Option<PathBuf> = None;
    let mut live_deleted = 0u64;
    let mut surviving_rows = 0u64;

    let open_writer = |local_abs: &mut Option<PathBuf>,
                       guard: &mut ManifestWriteGuard<'_>|
     -> exn::Result<AdaptiveParquetWriter, IoError> {
        let mut w = match ctx.backend {
            CompactBackend::Local(table_dir) => {
                let abs = table_dir.join(&rel);
                guard.track_local_path(abs.clone());
                *local_abs = Some(abs.clone());
                AdaptiveParquetWriter::new_with_field_ids(
                    &abs,
                    &write_schema,
                    enc.clone(),
                    Some(&field_ids),
                )?
                .require_new_file()
            }
            CompactBackend::Remote { store, .. } => {
                guard.track_remote_uri(data_uri.clone());
                let upload = crate::opendal_store::upload::ObjectWriter::open(
                    Arc::clone(store),
                    data_uri.clone(),
                    false,
                    None,
                    None,
                    None,
                )?;
                AdaptiveParquetWriter::new_remote(
                    upload,
                    &write_schema,
                    enc.clone(),
                    Some(&field_ids),
                )?
            }
        };
        w.set_iceberg_types(&ice_fields)?;
        Ok(w)
    };

    for morsel in morsels {
        src.read_morsel_streaming(&morsel, 8192, 16 * 1024 * 1024, &mut |batch| {
            let pos_vec = &batch.columns[pos_idx];
            let mut keep_indices: Vec<u32> = Vec::with_capacity(batch.num_rows);
            for r in 0..batch.num_rows {
                let pos = match pos_vec.get_scalar(r) {
                    ScalarValue::Int64(p) if p >= 0 => p as u64,
                    _ => exn::bail!(IoError::data_corruption(
                        "Invalid Iceberg row position during CoW rewrite"
                    )),
                };
                if delete_positions.contains(pos) {
                    live_deleted = live_deleted
                        .checked_add(1)
                        .ok_or_else(|| IoError::overflow("CoW deleted row count overflow"))?;
                } else {
                    keep_indices.push(r as u32);
                }
            }
            if !keep_indices.is_empty() {
                let kept = u64::try_from(keep_indices.len())
                    .map_err(|_| IoError::overflow("CoW batch row count overflow"))?;
                surviving_rows = surviving_rows
                    .checked_add(kept)
                    .ok_or_else(|| IoError::overflow("CoW surviving row count overflow"))?;
                let cols = if keep_indices.len() == batch.num_rows {
                    batch.columns[..write_schema.len()].to_vec()
                } else {
                    batch.columns[..write_schema.len()]
                        .iter()
                        .map(|c| c.take(&keep_indices))
                        .collect()
                };
                let out = RowVector::new_with_rows(
                    Arc::clone(&write_schema_arc),
                    cols,
                    keep_indices.len(),
                )
                .map_err(IoError::from_vector)?;
                if has_non_dv && live_deleted == 0 && writer.is_none() {
                    let batch_bytes = out.decoded_bytes();
                    if pending_bytes.saturating_add(batch_bytes) <= MAX_PENDING_BYTES {
                        pending_bytes = pending_bytes.saturating_add(batch_bytes);
                        pending_before_delete.push(out);
                    } else {
                        let mut w = open_writer(&mut local_abs, guard)?;
                        for buffered in pending_before_delete.drain(..) {
                            w.write_batch(&buffered)?;
                        }
                        pending_bytes = 0;
                        w.write_batch(&out)?;
                        writer = Some(w);
                    }
                } else {
                    if writer.is_none() {
                        let mut w = open_writer(&mut local_abs, guard)?;
                        for buffered in pending_before_delete.drain(..) {
                            w.write_batch(&buffered)?;
                        }
                        pending_bytes = 0;
                        writer = Some(w);
                    }
                    if let Some(w) = writer.as_mut() {
                        w.write_batch(&out)?;
                    }
                }
            } else if live_deleted > 0 && !pending_before_delete.is_empty() && writer.is_none() {
                let mut w = open_writer(&mut local_abs, guard)?;
                for buffered in pending_before_delete.drain(..) {
                    w.write_batch(&buffered)?;
                }
                pending_bytes = 0;
                writer = Some(w);
            }
            Ok(true)
        })?;
    }

    if live_deleted == 0 || surviving_rows == 0 {
        if writer.is_some() {
            drop(writer);
            if let Some(abs) = local_abs {
                let _ = std::fs::remove_file(&abs);
                guard.untrack_local_path(&abs);
            } else {
                guard.untrack_remote_uri(&data_uri);
            }
        }
        return Ok((None, live_deleted));
    }
    if writer.is_none() {
        let mut w = open_writer(&mut local_abs, guard)?;
        for buffered in pending_before_delete.drain(..) {
            w.write_batch(&buffered)?;
        }
        writer = Some(w);
    }

    let writer = writer.ok_or_else(|| IoError::internal("CoW writer unexpectedly missing"))?;
    let (stats, file_len) = match ctx.backend {
        CompactBackend::Local(_) => {
            let summary = writer.finish()?;
            let abs = local_abs
                .as_ref()
                .ok_or_else(|| IoError::internal("CoW local path missing"))?;
            let stats = compute_data_file_stats(abs, ctx.ir_schema, ctx.active_schema)?;
            let len = i64::try_from(summary.bytes_written)
                .map_err(|_| IoError::overflow("Rewritten Parquet file size overflow"))?;
            (stats, len)
        }
        CompactBackend::Remote { .. } => {
            let (_, summary, pq_meta) = writer.finish_remote()?;
            let stats = compute_parquet_footer_stats_from_metadata(
                &pq_meta,
                ctx.ir_schema,
                ctx.active_schema,
            )?;
            let len = i64::try_from(summary.bytes_written)
                .map_err(|_| IoError::overflow("Rewritten Parquet file size overflow"))?;
            (stats, len)
        }
    };
    if u64::try_from(stats.record_count) != Ok(surviving_rows) {
        exn::bail!(IoError::data_corruption(format!(
            "Iceberg CoW rewrite row count mismatch: expected {surviving_rows}, footer reported {}",
            stats.record_count
        )));
    }

    Ok((
        Some(TrackedManifestEntry {
            spec_id: item.spec_id,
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
                    file_format: "PARQUET".to_owned(),
                    partition: item.entry.data_file.partition.clone(),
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
        }),
        live_deleted,
    ))
}
