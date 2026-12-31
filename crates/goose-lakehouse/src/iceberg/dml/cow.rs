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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use parking_lot::Mutex;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetMemory;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotFileIndex;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::dml::Execution;
use crate::iceberg::dml::checkpoint;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::reject_nanosecond_fields;
use crate::iceberg::writer::compute_data_file_stats;
use crate::iceberg::writer::compute_parquet_footer_stats_from_metadata;

pub(crate) struct CowRewriteCtx<'a> {
    pub(crate) index: &'a SnapshotFileIndex,
    pub(crate) execution: &'a Execution<'a>,
    pub(crate) backend: &'a CompactBackend,
    pub(crate) metadata: &'a IcebergTableMetadata,
    pub(crate) active_schema: &'a IcebergSchema,
    pub(crate) ir_schema: &'a Schema,
    pub(crate) base_snapshot_id: i64,
    pub(crate) base_uri: &'a str,
    pub(crate) next_snap: i64,
    pub(crate) next_seq: i64,
    pub(crate) commit_id: &'a str,
    pub(crate) credentials: &'a StorageCredentials,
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

type Rewrite = (Option<TrackedManifestEntry>, u64);
type Job<'a> = (FileRefKey, &'a RoaringTreemap);

pub(crate) fn rewrite_files(
    ctx: &CowRewriteCtx<'_>,
    jobs: &[Job<'_>],
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<Vec<Rewrite>, IoError> {
    if jobs.is_empty() {
        return Ok(Vec::new());
    }
    reject_nanosecond_fields(&ctx.active_schema.fields)?;
    let execution = ctx.execution;
    let limit = execution
        .parallel
        .map_or(1, |(n, _)| n.max(1))
        .min(jobs.len());
    let mut slots = Vec::new();
    // Admit a scan batch and its selection per driver before scheduling.
    // ParquetMemory independently charges each encoder as it grows.
    if let Some(memory) = execution.memory {
        for _ in 0..limit {
            let mut reserve = (memory.create)();
            if let Err(e) = reserve(memory.target_work_bytes) {
                if slots.is_empty() || e.code != goose_ir::ErrorCode::MemoryLimitExceeded {
                    return Err(e);
                }
                break;
            }
            slots.push(reserve);
        }
    }
    let guard = Mutex::new(guard);
    let next = AtomicUsize::new(0);
    let stopped = AtomicBool::new(false);
    let results = Mutex::new(Vec::with_capacity(jobs.len()));
    let deadline = goose_vector::QueryDeadline::current();
    let budget = goose_vector::ScanByteBudget::current();
    let run = |_: usize| {
        let _deadline = deadline.enter();
        let _budget = budget.enter();
        while !stopped.load(Ordering::Acquire) {
            let seq = next.fetch_add(1, Ordering::Relaxed);
            let Some(job) = jobs.get(seq) else { break };
            let result = rewrite_file_cow(ctx, job, seq, &guard);
            if result.is_err() {
                stopped.store(true, Ordering::Release);
            }
            results.lock().push((seq, result));
        }
    };
    if let Some((_, scope)) = execution.parallel
        && slots.len() > 1
    {
        scope(slots.len(), &run);
    } else {
        run(0);
    }
    let mut results = results.into_inner();
    if results.len() != jobs.len() && !stopped.load(Ordering::Acquire) {
        exn::bail!(IoError::internal("Incomplete Iceberg DML rewrite scope"));
    }
    results.sort_unstable_by_key(|(seq, _)| *seq);
    results.into_iter().map(|(_, result)| result).collect()
}

/// Rewrites surviving rows of a single Iceberg data file into a fresh Parquet file, stripping
/// both existing deletes (via compaction scan) and `delete_positions`, while preserving Iceberg
/// v3 Row Lineage (`_row_id`, `_last_updated_sequence_number`) and Iceberg logical types.
fn rewrite_file_cow(
    ctx: &CowRewriteCtx<'_>,
    (key, delete_positions): &Job<'_>,
    seq: usize,
    guard: &Mutex<&mut ManifestWriteGuard<'_>>,
) -> exn::Result<Rewrite, IoError> {
    checkpoint()?;
    let item = &ctx.index.entries.data[ctx.index.files[key]];
    let table_dir = match ctx.backend {
        CompactBackend::Local(dir) => dir.as_path(),
        CompactBackend::Remote { .. } => Path::new(""),
    };
    let compaction_src = ctx.index.source(
        ctx.metadata,
        table_dir,
        ctx.base_snapshot_id,
        [key],
        ctx.credentials,
    )?;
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

    let mut memory = ctx
        .execution
        .memory
        .map(|m| ParquetMemory::new(m, &write_schema))
        .transpose()?;
    let batch_bytes = ctx
        .execution
        .memory
        .map_or(16 << 20, |m| m.target_work_bytes / 2);
    let mut writer: Option<AdaptiveParquetWriter> = None;
    let mut local_abs: Option<PathBuf> = None;
    let mut live_deleted = 0u64;
    let mut surviving_rows = 0u64;

    let open_writer =
        |local_abs: &mut Option<PathBuf>| -> exn::Result<AdaptiveParquetWriter, IoError> {
            let mut w = match ctx.backend {
                CompactBackend::Local(table_dir) => {
                    let abs = table_dir.join(&rel);
                    guard.lock().track_local_path(abs.clone());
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
                    guard.lock().track_remote_uri(data_uri.clone());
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
            w.transform_arrow_schema(|plan, schema| {
                crate::iceberg::nested_parquet::apply_iceberg_types_to_arrow_schema(
                    plan,
                    schema,
                    &ice_fields,
                )
            })?;
            Ok(w)
        };

    for morsel in morsels {
        checkpoint()?;
        src.read_morsel_streaming(&morsel, 8192, batch_bytes, &mut |batch| {
            checkpoint()?;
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
                let w = match &mut writer {
                    Some(w) => w,
                    None => writer.insert(open_writer(&mut local_abs)?),
                };
                if let Some(m) = &mut memory {
                    m.write(w, &out, false, &mut || Ok(false))?;
                } else {
                    w.write_batch(&out)?;
                }
            }
            Ok(true)
        })?;
    }

    if live_deleted == 0 || surviving_rows == 0 {
        if writer.is_some() {
            drop(writer);
            if let Some(abs) = local_abs {
                if let Err(err) = std::fs::remove_file(&abs)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(crate::local_access_error(&abs, err).into());
                }
                guard.lock().untrack_local_path(&abs);
            } else {
                guard.lock().untrack_remote_uri(&data_uri);
            }
        }
        return Ok((None, live_deleted));
    }
    checkpoint()?;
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
