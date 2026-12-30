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

//! Manifests, the manifest list and the snapshot entry that a commit adds.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::PathBuf;

use goose_ir::ScalarValue;
use goose_ir::SinkOptions;

use crate::IoError;
use crate::child_uri;
use crate::iceberg::health::PhysicalHealthWatermarks;
use crate::iceberg::health::SMALL_DATA_FILE_BYTES;
use crate::iceberg::health::compute_unclustered_bytes_for_entries;
use crate::iceberg::health::delete_row_ratio_micros;
use crate::iceberg::health::has_default_identity_sort_order;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::PartitionFieldSummary;
use crate::iceberg::manifest::encode_iceberg_bound;
use crate::iceberg::manifest::identity_stored_type;
use crate::iceberg::manifest::normalize_partition_value;
use crate::iceberg::manifest::write_manifest_file_to_bytes;
use crate::iceberg::manifest::write_manifest_list_to_bytes;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionFieldExt;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::snapshot_counter;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::transform_stored_value;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergCommitResult;
use crate::iceberg::writer::prepare::PreparedCommitState;
use crate::iceberg::writer::prepare::SnapshotTotals;
use crate::iceberg::writer::stats::ParquetFooterStats;
use crate::iceberg::writer::stats::is_nan_scalar;

/// A data file stored at its final location, ready to enter the snapshot's manifest.
pub(crate) struct PreparedStagedEntry<'a> {
    pub(crate) data_uri: String,
    pub(crate) file_len: i64,
    pub(crate) partition_values: &'a HashMap<String, Option<ScalarValue>>,
    pub(crate) footer_stats: ParquetFooterStats,
}

/// Location, format, size, and partition values for a data file manifest entry.
pub(crate) struct DataFileDescriptor {
    pub(crate) file_path: String,
    pub(crate) file_format: IcebergDataFormat,
    pub(crate) partition: HashMap<String, Option<ScalarValue>>,
    pub(crate) file_size_in_bytes: i64,
}

pub(crate) fn build_data_manifest_entry(
    snapshot_id: i64,
    sequence_number: i64,
    desc: DataFileDescriptor,
    stats: ParquetFooterStats,
) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(snapshot_id),
        sequence_number: Some(sequence_number),
        file_sequence_number: Some(sequence_number),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: desc.file_path,
            file_format: desc.file_format.manifest_name().to_owned(),
            partition: desc.partition,
            record_count: stats.record_count,
            file_size_in_bytes: desc.file_size_in_bytes,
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
    }
}

pub(crate) fn build_commit_summary(
    mode: IcebergCommitMode,
    added_files: usize,
    added_rows: i64,
    added_bytes: i64,
    totals: SnapshotTotals,
    custom_summary: &BTreeMap<String, String>,
) -> exn::Result<goose_iceberg_spec::Summary, IoError> {
    let mut summary = goose_iceberg_spec::Summary::new();
    summary.insert(
        "operation".to_string(),
        match mode {
            IcebergCommitMode::Append => "append".to_string(),
            IcebergCommitMode::Overwrite => "overwrite".to_string(),
        },
    );
    summary.insert("added-data-files".to_string(), added_files.to_string());
    summary.insert("added-records".to_string(), added_rows.to_string());
    summary.insert("added-files-size".to_string(), added_bytes.to_string());
    summary.insert("total-data-files".to_string(), totals.files.to_string());
    summary.insert("total-records".to_string(), totals.records.to_string());
    for (key, total) in [
        ("total-files-size", totals.bytes),
        ("total-delete-files", totals.delete_files),
        ("total-position-deletes", totals.pos_deletes),
        ("total-equality-deletes", totals.eq_deletes),
    ] {
        if let Some(total) = total {
            summary.insert(key.to_owned(), total.to_string());
        }
    }
    let deleted_rows = u64::try_from(totals.pos_deletes.unwrap_or(0).max(0))
        .unwrap_or(0)
        .saturating_add(u64::try_from(totals.eq_deletes.unwrap_or(0).max(0)).unwrap_or(0));
    let total_records = u64::try_from(totals.records.max(0)).unwrap_or(0);
    let health = PhysicalHealthWatermarks {
        small_data_files: totals.small_data_files,
        puffin_dv_files: totals.puffin_dv_files,
        delete_row_ratio_micros: delete_row_ratio_micros(total_records, deleted_rows),
        unclustered_bytes: totals.unclustered_bytes,
    };
    health.write_to_summary(&mut summary);
    for (key, value) in custom_summary {
        SinkOptions::validate_commit_property_entry(key, value)
            .map_err(|e| IoError::invalid_sql(e.to_string()))?;
        if summary.contains_key(key) {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot overwrite reserved Iceberg snapshot summary key '{key}'"
            )));
        }
        summary.insert(key.clone(), value.clone());
    }
    Ok(summary)
}

pub(crate) fn apply_snapshot_to_metadata(
    metadata: &mut IcebergTableMetadata,
    snapshot: IcebergSnapshot,
    next_row_id: Option<i64>,
) {
    metadata.last_sequence_number = snapshot.sequence_number as i64;
    metadata.last_updated_ms = snapshot.timestamp_ms;
    metadata.current_snapshot_id = Some(snapshot.snapshot_id);
    if let Some(next_id) = next_row_id {
        metadata.next_row_id = Some(next_id);
    }
    metadata.snapshots.push(snapshot);
}

/// Validates every staged file's partition map against the active spec and footer stats before
/// moving or publishing any file, rejecting missing keys, wrong value types, mixed-null files,
/// out-of-range buckets, and provably inconsistent tuples.
pub(crate) fn validate_staged_partition_map(
    partition_values: &HashMap<String, Option<ScalarValue>>,
    active_schema: &IcebergSchema,
    active_part_spec: Option<&PartitionSpec>,
    footer_stats: Option<&ParquetFooterStats>,
) -> exn::Result<(), IoError> {
    validate_staged_partition_map_with_lookup(
        partition_values,
        active_schema,
        active_schema,
        active_part_spec,
        footer_stats,
    )
}

pub(crate) fn validate_staged_partition_map_with_lookup(
    partition_values: &HashMap<String, Option<ScalarValue>>,
    active_schema: &IcebergSchema,
    partition_schema: &IcebergSchema,
    active_part_spec: Option<&PartitionSpec>,
    footer_stats: Option<&ParquetFooterStats>,
) -> exn::Result<(), IoError> {
    let expected_part_fields = active_part_spec
        .map(|spec| spec.fields.as_slice())
        .unwrap_or_default();
    if partition_values.len() != expected_part_fields.len()
        || expected_part_fields
            .iter()
            .any(|pf| !partition_values.contains_key(&pf.name))
    {
        for pf in expected_part_fields {
            if !partition_values.contains_key(&pf.name) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Missing Iceberg partition value for field '{}'",
                    pf.name
                )));
            }
        }
        exn::bail!(IoError::invalid_sql(format!(
            "Unexpected Iceberg partition values: expected {} fields, got {}",
            expected_part_fields.len(),
            partition_values.len()
        )));
    }
    for pf in expected_part_fields {
        let raw = &partition_values[&pf.name];
        let sv = raw.as_ref().filter(|v| !v.is_null());
        let resolved = pf.resolve_field(&partition_schema.fields);
        let normalized = match (sv, &resolved) {
            (Some(value), Some((_, _, target))) => Some(
                crate::iceberg::manifest::normalize_partition_value(value, target)?,
            ),
            (Some(_), None) => exn::bail!(IoError::invalid_sql(format!(
                "Cannot write unsupported Iceberg partition field '{}'",
                pf.name
            ))),
            (None, _) => None,
        };
        if let (
            Some(ScalarValue::Int32(bucket)),
            Some((_, goose_ir::PartitionTransform::Bucket(n), _)),
        ) = (normalized.as_deref(), &resolved)
            && (*bucket < 0 || (*bucket as u32) >= *n)
        {
            exn::bail!(IoError::data_corruption(format!(
                "Staged file bucket value {bucket} for '{}' is outside [0, {n})",
                pf.name
            )));
        }
        if let (Some(stats), Some((source_field, transform, target))) = (footer_stats, resolved)
            && stats.record_count > 0
            && active_schema.fields.iter().any(|f| f.id == source_field.id)
        {
            let null_count = stats.null_value_counts.get(&source_field.id).copied();
            if normalized.is_none() {
                if source_field.required || null_count.is_some_and(|n| n < stats.record_count) {
                    exn::bail!(IoError::data_corruption(format!(
                        "Staged file claims NULL for Iceberg partition field '{}' but source column '{}' contains non-null rows",
                        pf.name, source_field.name
                    )));
                }
            } else if null_count.is_some_and(|n| n > 0) {
                exn::bail!(IoError::data_corruption(format!(
                    "Staged file claims non-null Iceberg partition field '{}' but source column '{}' contains NULL rows",
                    pf.name, source_field.name
                )));
            } else if let (Some(claimed), Some(lo), Some(hi), Ok(src_dt)) = (
                normalized.as_deref(),
                stats.lower_bounds.get(&source_field.id),
                stats.upper_bounds.get(&source_field.id),
                crate::iceberg::metadata::typed_to_ir(&source_field.ty),
            ) {
                let stored = source_field.stored_type();
                if lo == hi {
                    if let Some(singleton) = source_field.decode_bound(lo, &src_dt) {
                        let computed = transform_stored_value(stored, transform, singleton)?;
                        let expected = crate::iceberg::manifest::normalize_partition_value(
                            &computed, &target,
                        )?;
                        if expected.as_ref() != claimed {
                            exn::bail!(IoError::data_corruption(format!(
                                "Staged file partition value for '{}' ({claimed:?}) disagrees with file bounds ({expected:?})",
                                pf.name
                            )));
                        }
                    }
                } else if !matches!(transform, goose_ir::PartitionTransform::Bucket(_))
                    && let (Some(lo_val), Some(hi_val)) = (
                        source_field.decode_bound(lo, &src_dt),
                        source_field.decode_bound(hi, &src_dt),
                    )
                {
                    let raw_lo = transform_stored_value(stored, transform, lo_val)?;
                    let raw_hi = transform_stored_value(stored, transform, hi_val)?;
                    let t_lo =
                        crate::iceberg::manifest::normalize_partition_value(&raw_lo, &target)?;
                    let t_hi =
                        crate::iceberg::manifest::normalize_partition_value(&raw_hi, &target)?;
                    if claimed < t_lo.as_ref() || claimed > t_hi.as_ref() {
                        exn::bail!(IoError::data_corruption(format!(
                            "Staged file partition value for '{}' ({claimed:?}) lies outside file transformed bounds [{t_lo:?}, {t_hi:?}]",
                            pf.name
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn build_snapshot_artifacts(
    mut state: PreparedCommitState,
    commit_id: &str,
    staged: Vec<PreparedStagedEntry<'_>>,
    committed_files: Vec<PathBuf>,
    custom_summary: &BTreeMap<String, String>,
    mut write_metadata_blob: impl FnMut(&str, Vec<u8>) -> exn::Result<i64, IoError>,
) -> exn::Result<(IcebergTableMetadata, IcebergCommitResult), IoError> {
    let is_v3 = state.effective_format_version >= 3;
    let snapshot_first_row_id = is_v3.then_some(state.metadata.next_row_id.unwrap_or(0));
    let mut manifest_entries = Vec::with_capacity(staged.len());
    let mut total_added_rows = 0i64;
    let mut total_added_bytes = 0i64;
    let mut added_small_files = 0u64;

    for item in staged {
        let stats = item.footer_stats;
        validate_staged_partition_map(
            item.partition_values,
            &state.active_schema,
            state.active_part_spec.as_ref(),
            Some(&stats),
        )?;
        total_added_rows = total_added_rows
            .checked_add(stats.record_count)
            .ok_or_else(|| IoError::overflow("Iceberg added row count overflow"))?;
        total_added_bytes = total_added_bytes
            .checked_add(item.file_len)
            .ok_or_else(|| IoError::overflow("Iceberg added byte count overflow"))?;
        if u64::try_from(item.file_len.max(0)).unwrap_or(0) < SMALL_DATA_FILE_BYTES {
            added_small_files = added_small_files.saturating_add(1);
        }

        let file_format = IcebergDataFormat::of_path(&item.data_uri);
        manifest_entries.push(build_data_manifest_entry(
            state.next_snapshot_id,
            state.next_seq,
            DataFileDescriptor {
                file_path: item.data_uri,
                file_format,
                partition: item.partition_values.clone(),
                file_size_in_bytes: item.file_len,
            },
            stats,
        ));
    }

    let mut manifest_list_entries = std::mem::take(&mut state.prior_manifests);
    let mut inherited_rows = 0i64;
    if is_v3 {
        for manifest in &mut manifest_list_entries {
            if manifest.content != 0 || manifest.first_row_id.is_some() {
                continue;
            }
            manifest.first_row_id = state.next_row_id_after(inherited_rows)?;
            // Per the Iceberg v3 Row Lineage spec, inherited manifest row ID ranges advance only
            // across live (`added` + `existing`) entries and exclude `deleted_rows_count`.
            for count in [manifest.added_rows_count, manifest.existing_rows_count] {
                let rows = count.filter(|&n| n >= 0).ok_or_else(|| {
                    IoError::data_corruption("Invalid inherited manifest row count")
                })?;
                inherited_rows = inherited_rows
                    .checked_add(rows)
                    .ok_or_else(|| IoError::overflow("Iceberg inherited row count overflow"))?;
            }
        }
    }
    let assigned_rows = inherited_rows
        .checked_add(total_added_rows)
        .ok_or_else(|| IoError::overflow("Iceberg assigned row count overflow"))?;
    let new_next_row_id = state.next_row_id_after(assigned_rows)?;
    let added_files = manifest_entries.len();
    let active_spec_id = state
        .active_part_spec
        .as_ref()
        .map_or(state.metadata.default_spec_id, |p| p.spec_id);
    let unclustered_bytes = if !has_default_identity_sort_order(&state.metadata) {
        0
    } else if state.prior_totals.files == 0 {
        let added_refs: Vec<(i32, &ManifestEntry)> = manifest_entries
            .iter()
            .map(|entry| (active_spec_id, entry))
            .collect();
        compute_unclustered_bytes_for_entries(&state.metadata, &added_refs)
    } else {
        state
            .prior_totals
            .unclustered_bytes
            .saturating_add(u64::try_from(total_added_bytes.max(0)).unwrap_or(0))
    };
    let existing_files = state.existing_entries.len();
    let mut min_sequence_number = state.next_seq;
    let mut existing_rows = 0i64;
    for entry in &state.existing_entries {
        min_sequence_number = min_sequence_number.min(entry.sequence_number.unwrap_or(0));
        existing_rows = existing_rows
            .checked_add(entry.data_file.record_count)
            .ok_or_else(|| IoError::overflow("Iceberg existing row count overflow"))?;
    }
    manifest_entries.append(&mut state.existing_entries);
    if !manifest_entries.is_empty() {
        let manifest_rel = format!(
            "metadata/snap-{}-{commit_id}-manifest.avro",
            state.next_snapshot_id
        );
        let manifest_uri = child_uri(&state.metadata.location, &manifest_rel);
        let manifest_bytes = write_manifest_file_to_bytes(
            &state.active_schema,
            state.active_part_spec.as_ref(),
            &manifest_entries,
            state.effective_format_version,
        )?;
        let manifest_len = write_metadata_blob(&manifest_rel, manifest_bytes)?;
        let part_summaries = compute_partition_summaries(
            &state.active_schema,
            state.active_part_spec.as_ref(),
            &manifest_entries,
        )?;

        manifest_list_entries.push(ManifestListEntry {
            manifest_path: manifest_uri,
            manifest_length: manifest_len,
            partition_spec_id: state
                .active_part_spec
                .as_ref()
                .map(|p| p.spec_id)
                .unwrap_or(0),
            content: 0,
            sequence_number: state.next_seq,
            min_sequence_number,
            added_snapshot_id: state.next_snapshot_id,
            added_files_count: Some(added_files as i32),
            existing_files_count: Some(existing_files as i32),
            deleted_files_count: Some(0),
            added_rows_count: Some(total_added_rows),
            existing_rows_count: Some(existing_rows),
            deleted_rows_count: Some(0),
            partitions: part_summaries,
            first_row_id: state.next_row_id_after(inherited_rows)?,
        });
    }

    let ml_rel = format!(
        "metadata/snap-{}-{commit_id}-manifest-list.avro",
        state.next_snapshot_id
    );
    let ml_uri = child_uri(&state.metadata.location, &ml_rel);
    let ml_bytes = write_manifest_list_to_bytes(
        &manifest_list_entries,
        state.effective_format_version,
        state.next_snapshot_id,
        state.parent_snapshot_id,
        state.next_seq,
    )?;
    write_metadata_blob(&ml_rel, ml_bytes)?;

    let totals = SnapshotTotals {
        files: state.prior_totals.files + added_files as i64,
        records: state.prior_totals.records + total_added_rows,
        bytes: state.prior_totals.bytes.map(|b| b + total_added_bytes),
        small_data_files: state
            .prior_totals
            .small_data_files
            .saturating_add(added_small_files),
        puffin_dv_files: state.prior_totals.puffin_dv_files,
        unclustered_bytes,
        ..state.prior_totals
    };
    let summary = build_commit_summary(
        state.mode,
        added_files,
        total_added_rows,
        total_added_bytes,
        totals,
        custom_summary,
    )?;
    apply_snapshot_to_metadata(
        &mut state.metadata,
        IcebergSnapshot {
            snapshot_id: state.next_snapshot_id,
            parent_snapshot_id: state.parent_snapshot_id,
            sequence_number: snapshot_counter(state.next_seq)?,
            timestamp_ms: state.now_ms,
            manifest_list: ml_uri,
            schema_id: Some(state.active_schema.schema_id),
            summary,
            first_row_id: snapshot_first_row_id.map(snapshot_counter).transpose()?,
            added_rows: is_v3
                .then_some(assigned_rows)
                .map(snapshot_counter)
                .transpose()?,
        },
        new_next_row_id,
    );

    let result = IcebergCommitResult {
        format_version: state.effective_format_version,
        snapshot_id: state.next_snapshot_id,
        sequence_number: state.next_seq,
        metadata_version: state.next_version,
        first_row_id: snapshot_first_row_id,
        next_row_id: new_next_row_id,
        committed_files,
    };
    Ok((state.metadata, result))
}

// Iceberg bounds distinguish signed zeros. NaNs are tracked separately.
fn partition_cmp(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    match (a, b) {
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.total_cmp(y),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.total_cmp(y),
        _ => a.cmp(b),
    }
}

pub fn compute_partition_summaries(
    schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
) -> exn::Result<Option<Vec<PartitionFieldSummary>>, IoError> {
    let Some(ps) = part_spec else {
        return Ok(None);
    };
    let mut summaries = Vec::with_capacity(ps.fields.len());
    for pf in &ps.fields {
        let Some((source, transform, target)) = pf.resolve_field(&schema.fields) else {
            // An unknown result type cannot supply trustworthy bounds.
            return Ok(None);
        };
        let mut contains_null = false;
        let mut contains_nan = false;
        let mut min_v: Option<Cow<'_, ScalarValue>> = None;
        let mut max_v: Option<Cow<'_, ScalarValue>> = None;
        for entry in entries {
            let Some(Some(value)) = entry.data_file.partition.get(&pf.name) else {
                contains_null = true;
                continue;
            };
            if value.is_null() {
                contains_null = true;
                continue;
            }
            let value = normalize_partition_value(value, &target)?;
            if is_nan_scalar(&value) {
                contains_nan = true;
                continue;
            }
            if min_v
                .as_ref()
                .is_none_or(|min| partition_cmp(&value, min).is_lt())
            {
                min_v = Some(value.clone());
            }
            if max_v
                .as_ref()
                .is_none_or(|max| partition_cmp(&value, max).is_gt())
            {
                max_v = Some(value);
            }
        }
        let stored = identity_stored_type(source, transform);
        let encode = |value: &ScalarValue| match stored {
            Some(stored) => stored.encode(value),
            None => encode_iceberg_bound(value),
        };
        summaries.push(PartitionFieldSummary {
            contains_null,
            contains_nan: Some(contains_nan),
            lower_bound: min_v.as_deref().and_then(encode),
            upper_bound: max_v.as_deref().and_then(encode),
        });
    }
    Ok(Some(summaries))
}
