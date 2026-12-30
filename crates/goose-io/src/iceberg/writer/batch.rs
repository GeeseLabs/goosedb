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

//! Complete tables written from in-memory batches, with optional positional deletes.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::IoError;
use crate::child_uri;
use crate::goose_db::GooseFragment;
use crate::goose_db::GooseWriteOptions;
use crate::iceberg::deletion_vector::write_puffin_deletion_vectors;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::write_manifest_file_with_version;
use crate::iceberg::manifest::write_manifest_list_with_meta;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::snapshot_counter;
use crate::iceberg::partition::transform_value;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::iceberg::writer::PartitionConfig;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::commit::validate_format_version;
use crate::iceberg::writer::prepare::SnapshotTotals;
use crate::iceberg::writer::prepare::new_empty_metadata;
use crate::iceberg::writer::publish::CommitArtifacts;
use crate::iceberg::writer::publish::current_timestamp_ms;
use crate::iceberg::writer::publish::load_existing_metadata_version;
use crate::iceberg::writer::publish::local_file_len;
use crate::iceberg::writer::publish::write_metadata_and_hint;
use crate::iceberg::writer::schema::build_partition_spec;
use crate::iceberg::writer::schema::ir_schema_to_iceberg;
use crate::iceberg::writer::snapshot::DataFileDescriptor;
use crate::iceberg::writer::snapshot::apply_snapshot_to_metadata;
use crate::iceberg::writer::snapshot::build_commit_summary;
use crate::iceberg::writer::snapshot::build_data_manifest_entry;
use crate::iceberg::writer::snapshot::compute_partition_summaries;
use crate::iceberg::writer::stats::compute_batch_bounds;
use crate::iceberg::writer::stats::compute_parquet_footer_stats;
use crate::iceberg::writer::stats::goose_file_stats;
use crate::parquet_writer::write_parquet_file_with_field_ids;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;

struct DeleteEntryParams<'a> {
    snapshot_id: i64,
    sequence_number: i64,
    data: &'a DataFileEntry,
    path: &'a str,
    format: &'a str,
    bytes: i64,
    count: i64,
    blob: Option<(i64, i64)>,
}

/// Options for [`IcebergTableWriter::write_table_with_options`].
#[derive(Debug, Clone)]
pub struct BatchTableWriteOptions<'a> {
    pub partition: Option<PartitionConfig>,
    pub max_row_group_size: usize,
    pub positional_deletes: &'a [(usize, Vec<u64>)],
    pub format_version: u8,
    pub data_format: IcebergDataFormat,
}

impl IcebergTableWriter {
    /// Writes a backward-compatible Iceberg v2 table (used by existing v2 tests).
    pub fn write_table(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        partition: Option<PartitionConfig>,
        max_row_group_size: usize,
        positional_deletes: &[(usize, Vec<u64>)],
    ) -> exn::Result<(), IoError> {
        Self::write_table_with_options(
            table_dir,
            schema,
            batches,
            BatchTableWriteOptions {
                partition,
                max_row_group_size,
                positional_deletes,
                format_version: 2,
                data_format: IcebergDataFormat::Parquet,
            },
        )
    }

    /// Writes a local Iceberg v3 table (`format-version: 3`) with Row Lineage
    /// (`next-row-id`, `first-row-id`, `added-rows`) and v3 Puffin Roaring64 Deletion Vectors.
    pub fn write_table_v3(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        partition: Option<PartitionConfig>,
        max_row_group_size: usize,
        deletion_vectors: &[(usize, Vec<u64>)],
    ) -> exn::Result<(), IoError> {
        Self::write_table_with_options(
            table_dir,
            schema,
            batches,
            BatchTableWriteOptions {
                partition,
                max_row_group_size,
                positional_deletes: deletion_vectors,
                format_version: 3,
                data_format: IcebergDataFormat::Parquet,
            },
        )
    }

    /// Writes a local table configured by `options`, recording `data_format` as the table's
    /// `write.format.default`. For `.goose` data files `max_row_group_size` is the stripe row
    /// count, and each column stores its Iceberg field ID.
    pub fn write_table_with_options(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        options: BatchTableWriteOptions<'_>,
    ) -> exn::Result<(), IoError> {
        let BatchTableWriteOptions {
            partition,
            max_row_group_size,
            positional_deletes,
            format_version,
            data_format,
        } = options;
        validate_format_version(format_version)?;
        let _lock = lock_sink_target(table_dir)?;
        if load_existing_metadata_version(table_dir)?.is_some() {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                table_dir.display()
            ))));
        }
        let mut artifacts = CommitArtifacts::default();
        let is_v3 = format_version >= 3;

        let meta_dir = table_dir.join("metadata");
        ensure_directories(table_dir, Path::new("data"))?;
        ensure_directories(table_dir, Path::new("metadata"))?;
        let table_uri = path_to_file_uri(table_dir)?;

        let ice_schema = ir_schema_to_iceberg(schema, 0, &goose_ir::SinkOptions::default())?;
        let field_ids: Vec<i32> = ice_schema.fields.iter().map(|f| f.id).collect();
        let part_spec = Some(build_partition_spec(
            &ice_schema,
            &[],
            partition.as_slice(),
            0,
        )?);

        let compact_all =
            RowVector::concat(Arc::new(schema.clone()), batches).map_err(IoError::from_vector)?;
        if compact_all.num_rows > u32::MAX as usize {
            return Err(exn::Exn::new(IoError::internal(
                "Too many rows for Iceberg writer partition indices",
            )));
        }

        let groups = group_rows_by_partition(schema, &compact_all, partition.as_ref())?;

        let snapshot_id = allocate_snapshot_id(None, None)?;
        let mut manifest_entries = Vec::new();
        let mut total_rows = 0i64;
        let mut total_bytes = 0i64;

        for (file_idx, (part_key, row_indices)) in groups.into_iter().enumerate() {
            let sub_batch = compact_all.take(&row_indices);
            let rel_path = format!("data/part-{file_idx:05}.{}", data_format.extension());
            let abs_path = table_dir.join(&rel_path);
            let file = create_artifact(&abs_path, &mut artifacts)?;
            let mut footer_stats = match data_format {
                IcebergDataFormat::Parquet => {
                    drop(file);
                    write_parquet_file_with_field_ids(
                        &abs_path,
                        schema,
                        &field_ids,
                        std::slice::from_ref(&sub_batch),
                        max_row_group_size,
                    )?;
                    compute_parquet_footer_stats(&abs_path, schema, &ice_schema)?
                }
                IcebergDataFormat::Goose => write_goose_data_file(
                    file,
                    &abs_path,
                    schema,
                    &field_ids,
                    &sub_batch,
                    max_row_group_size,
                    &ice_schema,
                )?,
            };
            let file_len = local_file_len(&abs_path)?;
            let file_uri = child_uri(&table_uri, &rel_path);

            if footer_stats.lower_bounds.is_empty() && sub_batch.num_rows > 0 {
                let (lower_bounds, upper_bounds, null_value_counts, nan_value_counts) =
                    compute_batch_bounds(schema, &sub_batch);
                footer_stats.lower_bounds = lower_bounds;
                footer_stats.upper_bounds = upper_bounds;
                footer_stats.null_value_counts = null_value_counts;
                footer_stats.nan_value_counts = nan_value_counts;
            }

            let mut part_map = HashMap::new();
            if let Some(pc) = &partition {
                part_map.insert(pc.partition_field_name.clone(), part_key);
            }

            let rec_cnt = sub_batch.num_rows as i64;
            footer_stats.record_count = rec_cnt;
            total_rows += rec_cnt;
            total_bytes += file_len;

            manifest_entries.push(build_data_manifest_entry(
                snapshot_id,
                1,
                DataFileDescriptor {
                    file_path: file_uri,
                    file_format: data_format,
                    partition: part_map,
                    file_size_in_bytes: file_len,
                },
                footer_stats,
            ));
        }

        let deletes_by_index = normalize_positional_deletes(positional_deletes, &manifest_entries)?;
        let (delete_entries, total_pos_deletes) = write_table_deletes(
            table_dir,
            &table_uri,
            snapshot_id,
            is_v3,
            &manifest_entries,
            deletes_by_index,
            &mut artifacts,
        )?;

        let mut manifests = Vec::new();
        for (content, entries, suffix) in [
            (0, &manifest_entries, "data"),
            (1, &delete_entries, "deletes"),
        ] {
            if entries.is_empty() {
                continue;
            }
            let manifest_rel = format!("metadata/snap-{snapshot_id}-{suffix}.avro");
            let manifest_abs = table_dir.join(&manifest_rel);
            let manifest_uri = child_uri(&table_uri, &manifest_rel);
            create_artifact(&manifest_abs, &mut artifacts)?;
            write_manifest_file_with_version(
                &manifest_abs,
                &ice_schema,
                part_spec.as_ref(),
                entries,
                format_version,
            )?;
            let part_summaries =
                compute_partition_summaries(&ice_schema, part_spec.as_ref(), entries)?;
            manifests.push(ManifestListEntry {
                manifest_path: manifest_uri,
                manifest_length: local_file_len(&manifest_abs)?,
                partition_spec_id: 0,
                content,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: snapshot_id,
                added_files_count: Some(entries.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(entries.iter().map(|e| e.data_file.record_count).sum()),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: part_summaries,
                first_row_id: (is_v3 && content == 0).then_some(0),
            });
        }

        let ml_rel = format!("metadata/snap-{snapshot_id}-manifest-list.avro");
        let ml_abs = table_dir.join(&ml_rel);
        let ml_uri = child_uri(&table_uri, &ml_rel);
        create_artifact(&ml_abs, &mut artifacts)?;
        write_manifest_list_with_meta(&ml_abs, &manifests, format_version, snapshot_id, None, 1)?;

        let ts = current_timestamp_ms();
        let mut metadata = new_empty_metadata(
            format_version,
            table_uri,
            ts,
            ice_schema,
            part_spec,
            schema.len() as i32,
        );
        if data_format != IcebergDataFormat::Parquet {
            metadata.properties.insert(
                WRITE_FORMAT_DEFAULT.to_owned(),
                data_format.property_value().to_owned(),
            );
        }
        let data_refs: Vec<(i32, &ManifestEntry)> = manifest_entries
            .iter()
            .map(|e| (metadata.default_spec_id, e))
            .collect();
        let del_refs: Vec<&ManifestEntry> = delete_entries.iter().collect();
        let health =
            crate::iceberg::health::compute_physical_health(&metadata, &data_refs, &del_refs);
        let totals = SnapshotTotals {
            files: manifest_entries.len() as i64,
            records: total_rows,
            bytes: Some(total_bytes),
            delete_files: Some(delete_entries.len() as i64),
            pos_deletes: Some(total_pos_deletes),
            eq_deletes: Some(0),
            small_data_files: health.small_data_files,
            puffin_dv_files: health.puffin_dv_files,
            unclustered_bytes: health.unclustered_bytes,
        };
        let summary = build_commit_summary(
            IcebergCommitMode::Append,
            manifest_entries.len(),
            total_rows,
            total_bytes,
            totals,
            &BTreeMap::new(),
        )?;
        apply_snapshot_to_metadata(
            &mut metadata,
            IcebergSnapshot {
                snapshot_id,
                parent_snapshot_id: None,
                sequence_number: 1,
                timestamp_ms: ts,
                manifest_list: ml_uri,
                schema_id: Some(0),
                summary,
                first_row_id: is_v3.then_some(0),
                added_rows: is_v3
                    .then_some(total_rows)
                    .map(snapshot_counter)
                    .transpose()?,
            },
            is_v3.then_some(total_rows),
        );

        artifacts.sync(table_dir)?;
        write_metadata_and_hint(&meta_dir, 1, &metadata, None)?;
        artifacts.paths.clear();
        Ok(())
    }
}

// Reserve each name under the table lock before a path-based writer opens it.
fn create_artifact(
    path: &Path,
    artifacts: &mut CommitArtifacts,
) -> exn::Result<std::fs::File, IoError> {
    let file = std::fs::File::create_new(path).map_err(|e| crate::local_access_error(path, e))?;
    artifacts.paths.push(path.to_owned());
    Ok(file)
}

/// Writes one `.goose` data file holding `batch` and returns its Iceberg statistics, taken
/// from the catalog summary the writer produced.
fn write_goose_data_file(
    file: std::fs::File,
    path: &Path,
    schema: &Schema,
    field_ids: &[i32],
    batch: &RowVector,
    stripe_rows: usize,
    ice_schema: &crate::iceberg::metadata::IcebergSchema,
) -> exn::Result<crate::iceberg::writer::ParquetFooterStats, IoError> {
    let options = GooseWriteOptions {
        stripe_rows: Some(stripe_rows.clamp(1, 1 << 20)),
        ..GooseWriteOptions::default()
    };
    let mut fragment = GooseFragment::new_with_field_ids(file, schema, &options, field_ids)?;
    fragment.write_batch(batch)?;
    let (file, rows, _, columns) = fragment.finish_with_columns()?;
    file.sync_all()
        .map_err(|e| IoError::internal(format!("Failed to sync {}: {e}", path.display())))?;
    goose_file_stats(rows, schema, &columns, schema, ice_schema)
}

fn group_rows_by_partition(
    schema: &Schema,
    batch: &RowVector,
    partition: Option<&PartitionConfig>,
) -> exn::Result<BTreeMap<Option<ScalarValue>, Vec<u32>>, IoError> {
    let mut groups: BTreeMap<Option<ScalarValue>, Vec<u32>> = BTreeMap::new();
    let Some(pc) = partition else {
        groups.insert(None, (0..batch.num_rows as u32).collect());
        return Ok(groups);
    };
    let src_idx = schema.index_of(&pc.source_col).ok_or_else(|| {
        IoError::table_not_found(format!("Partition column '{}' not found", pc.source_col))
    })?;
    let col = batch.column(src_idx);
    for r in 0..batch.num_rows {
        let value = transform_value(pc.transform, col.get_scalar(r))?;
        let key = (!value.is_null()).then_some(value);
        groups.entry(key).or_default().push(r as u32);
    }
    Ok(groups)
}

fn normalize_positional_deletes(
    positional_deletes: &[(usize, Vec<u64>)],
    manifest_entries: &[ManifestEntry],
) -> exn::Result<BTreeMap<usize, Vec<u64>>, IoError> {
    let mut deletes_by_index = BTreeMap::<usize, Vec<u64>>::new();
    for (idx, positions) in positional_deletes {
        let file = manifest_entries.get(*idx).ok_or_else(|| {
            IoError::internal("Positional delete references an unknown data file")
        })?;
        if positions
            .iter()
            .any(|&pos| pos >= file.data_file.record_count as u64)
        {
            return Err(exn::Exn::new(IoError::internal(
                "Positional delete lies outside its data file",
            )));
        }
        deletes_by_index
            .entry(*idx)
            .or_default()
            .extend_from_slice(positions);
    }
    for positions in deletes_by_index.values_mut() {
        positions.sort_unstable();
        positions.dedup();
    }
    deletes_by_index.retain(|_, positions| !positions.is_empty());
    Ok(deletes_by_index)
}

fn write_table_deletes(
    table_dir: &Path,
    table_uri: &str,
    snapshot_id: i64,
    is_v3: bool,
    manifest_entries: &[ManifestEntry],
    deletes_by_index: BTreeMap<usize, Vec<u64>>,
    artifacts: &mut CommitArtifacts,
) -> exn::Result<(Vec<ManifestEntry>, i64), IoError> {
    let mut delete_entries = Vec::new();
    let mut total_pos_deletes = 0i64;
    if deletes_by_index.is_empty() {
        return Ok((delete_entries, total_pos_deletes));
    }

    if is_v3 {
        let by_file: Vec<_> = deletes_by_index
            .iter()
            .map(|(&idx, positions)| {
                (
                    manifest_entries[idx].data_file.file_path.clone(),
                    positions.clone(),
                )
            })
            .collect();
        let rel_path = "data/deletes.puffin";
        let abs = table_dir.join(rel_path);
        let puffin_uri = child_uri(table_uri, rel_path);
        create_artifact(&abs, artifacts)?;
        let dv_refs = write_puffin_deletion_vectors(&abs, snapshot_id, 1, &by_file)?;
        let bytes = local_file_len(&abs)?;
        for (idx, dv) in deletes_by_index.keys().zip(dv_refs) {
            total_pos_deletes += dv.cardinality as i64;
            delete_entries.push(delete_entry(DeleteEntryParams {
                snapshot_id,
                sequence_number: 1,
                data: &manifest_entries[*idx].data_file,
                path: &puffin_uri,
                format: "PUFFIN",
                bytes,
                count: dv.cardinality as i64,
                blob: Some((dv.content_offset, dv.content_size_in_bytes)),
            }));
        }
        return Ok((delete_entries, total_pos_deletes));
    }

    let del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let del_field_ids = [POS_DELETE_FILE_PATH_FIELD_ID, POS_DELETE_POS_FIELD_ID];
    for (idx, positions) in deletes_by_index {
        let data = &manifest_entries[idx].data_file;
        let paths = vec![ScalarValue::Utf8(data.file_path.clone()); positions.len()];
        let pos: Vec<_> = positions
            .into_iter()
            .map(|pos| ScalarValue::Int64(pos as i64))
            .collect();
        let c0 = goose_vector::Vector::from_scalars(&DataType::Utf8, &paths)
            .map_err(IoError::from_vector)?;
        let c1 = goose_vector::Vector::from_scalars(&DataType::Int64, &pos)
            .map_err(IoError::from_vector)?;
        let batch =
            RowVector::new(Arc::clone(&del_schema), vec![c0, c1]).map_err(IoError::from_vector)?;
        let rel_path = format!("data/deletes-{idx:05}.parquet");
        let abs = table_dir.join(&rel_path);
        let del_uri = child_uri(table_uri, &rel_path);
        create_artifact(&abs, artifacts)?;
        write_parquet_file_with_field_ids(&abs, &del_schema, &del_field_ids, &[batch], 65_536)?;
        let bytes = local_file_len(&abs)?;
        total_pos_deletes += pos.len() as i64;
        delete_entries.push(delete_entry(DeleteEntryParams {
            snapshot_id,
            sequence_number: 1,
            data,
            path: &del_uri,
            format: "PARQUET",
            bytes,
            count: pos.len() as i64,
            blob: None,
        }));
    }
    Ok((delete_entries, total_pos_deletes))
}

fn delete_entry(params: DeleteEntryParams<'_>) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(params.snapshot_id),
        sequence_number: Some(params.sequence_number),
        file_sequence_number: Some(params.sequence_number),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 1,
            file_path: params.path.to_owned(),
            file_format: params.format.to_owned(),
            partition: params.data.partition.clone(),
            record_count: params.count,
            file_size_in_bytes: params.bytes,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: Some(params.data.file_path.clone()),
            content_offset: params.blob.map(|b| b.0),
            content_size_in_bytes: params.blob.map(|b| b.1),
        },
    }
}
