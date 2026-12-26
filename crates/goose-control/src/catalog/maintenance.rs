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

use goose_io::ParquetTableSource;
use goose_io::iceberg::metadata::IcebergTableMetadata;

use super::*;

#[derive(Default)]
struct CompactionMeta {
    format_version: Option<i32>,
    delete_file_count: usize,
    current_snapshot_id: Option<i64>,
    next_row_id: Option<i64>,
    snapshots: Vec<IcebergSnapshotDto>,
}

fn finish_compaction_report(
    record: &TableRecord,
    files: Vec<FileDiagnosticDto>,
    meta: CompactionMeta,
) -> TableMaintenanceReport {
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    let mut total_row_groups = 0usize;
    let mut small_file_count = 0usize;
    for f in &files {
        if f.is_small_file {
            small_file_count += 1;
        }
        total_bytes += f.size_bytes;
        total_rows += f.num_rows;
        total_row_groups += f.num_row_groups;
    }
    let file_count = files.len();
    let avg_file_size_bytes = total_bytes.checked_div(file_count as u64).unwrap_or(0);
    let avg_row_group_rows = total_rows.checked_div(total_row_groups as u64).unwrap_or(0);
    let (compaction_recommended, compaction_reason) = evaluate_compaction(
        file_count,
        small_file_count,
        meta.delete_file_count,
        avg_file_size_bytes,
        total_row_groups,
        avg_row_group_rows,
    );
    TableMaintenanceReport {
        table_name: record.name.clone(),
        format: record.kind.as_str().into(),
        format_version: meta.format_version,
        location: crate::catalog::public_location(&record.location),
        file_count,
        total_bytes,
        total_rows,
        total_row_groups,
        avg_file_size_bytes,
        avg_row_group_rows,
        small_file_count,
        small_file_threshold_bytes: SMALL_FILE_THRESHOLD_BYTES,
        delete_file_count: meta.delete_file_count,
        compaction_recommended,
        compaction_reason,
        current_snapshot_id: meta.current_snapshot_id,
        next_row_id: meta.next_row_id,
        snapshots: meta.snapshots,
        files,
    }
}

impl ControlCatalog {
    pub fn maintenance_report(
        &self,
        name: &str,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let _context = self.read_session().global_context().enter();
        let (record, source) = {
            let state = self.state.read();
            let record = state.table_record(name).ok_or_else(|| {
                ControlError::table_not_found(format!("Table '{name}' not found"))
            })?;
            let source = state.session.catalog().get(name).cloned();
            (record, source)
        };

        Self::maintenance_report_for(record, source)
    }

    pub(crate) fn maintenance_report_for(
        record: TableRecord,
        source: Option<Arc<dyn TableSource>>,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let name = &record.name;
        match record.kind {
            TableKind::Parquet => {
                let pq = source
                    .as_deref()
                    .and_then(|s| s.as_any().downcast_ref::<ParquetTableSource>())
                    .ok_or_else(|| {
                        ControlError::internal(format!(
                            "Catalog invariant violation: Parquet source missing for '{name}'"
                        ))
                    })?;
                let loaded_files = pq.load_all_files().map_err(ControlError::from_io)?;
                let files = loaded_files
                    .iter()
                    .map(|f| FileDiagnosticDto {
                        path: f.path.to_string_lossy().to_string(),
                        size_bytes: f.file_size,
                        num_rows: f.total_rows,
                        num_row_groups: f.metadata.num_row_groups(),
                        is_small_file: f.file_size < SMALL_FILE_THRESHOLD_BYTES,
                    })
                    .collect();
                Ok(finish_compaction_report(
                    &record,
                    files,
                    CompactionMeta::default(),
                ))
            }
            TableKind::Iceberg | TableKind::IcebergRest => {
                let ice = source
                    .as_deref()
                    .and_then(|s| s.as_any().downcast_ref::<IcebergTableSource>())
                    .ok_or_else(|| {
                        ControlError::internal(format!(
                            "Catalog invariant violation: Iceberg source missing for '{name}'"
                        ))
                    })?;

                let meta = if goose_io::is_remote_uri(&record.location) {
                    if record.location.trim_end_matches('/').ends_with(".json") {
                        let st = ice.object_store().cloned().ok_or_else(|| {
                            ControlError::internal(
                                "Remote Iceberg table missing backing ObjectStore",
                            )
                        })?;
                        IcebergTableMetadata::load_from_store(&st, &record.location)
                            .map_err(ControlError::from_io)?
                    } else {
                        let od = goose_io::OpenDalObjectStore::from_uri(
                            &record.location,
                            record.storage_credentials(),
                        )
                        .map_err(ControlError::from_io)?;
                        let Some((_, _, meta)) =
                            goose_io::iceberg::metadata::find_latest_metadata_location_in_store(
                                &od,
                                &record.location,
                            )
                            .map_err(ControlError::from_io)?
                        else {
                            return Err(exn::Exn::new(ControlError::table_not_found(format!(
                                "No Iceberg metadata found at '{}'",
                                goose_io::redact_uri(&record.location)
                            ))));
                        };
                        meta
                    }
                } else {
                    let meta_path = goose_io::local_path_from_location(&record.location)
                        .map_err(ControlError::from_io)?;
                    if meta_path.is_dir() {
                        IcebergTableMetadata::load_from_table_dir(&meta_path)
                            .map_err(ControlError::from_io)?
                    } else {
                        IcebergTableMetadata::load_from_file(&meta_path)
                            .map_err(ControlError::from_io)?
                    }
                };

                let snapshots: Vec<IcebergSnapshotDto> = meta
                    .snapshots
                    .iter()
                    .map(|s| IcebergSnapshotDto {
                        snapshot_id: s.snapshot_id,
                        parent_snapshot_id: s.parent_snapshot_id,
                        sequence_number: s.sequence_number,
                        timestamp_ms: s.timestamp_ms,
                        manifest_list: crate::catalog::public_location(&s.manifest_list),
                        summary: s.summary.clone(),
                        first_row_id: s.first_row_id,
                        added_rows: s.added_rows,
                    })
                    .collect();

                let data_files = ice.try_data_files().map_err(ControlError::from_io)?;
                let mut files = Vec::with_capacity(data_files.len());
                for df in &data_files {
                    let size_bytes = df.file_size_in_bytes.max(0) as u64;
                    let num_rows = df.record_count.max(0) as u64;
                    let num_row_groups = ice.data_file_row_group_count(df).map_err(|e| {
                        let code = e.code;
                        let msg = format!(
                            "Failed to inspect Iceberg data file '{}': {e}",
                            df.file_path
                        );
                        e.raise(ControlError::new(code, msg))
                    })?;
                    files.push(FileDiagnosticDto {
                        path: crate::catalog::public_location(&df.file_path),
                        size_bytes,
                        num_rows,
                        num_row_groups,
                        is_small_file: size_bytes < SMALL_FILE_THRESHOLD_BYTES,
                    });
                }
                let delete_file_count =
                    ice.try_delete_file_count().map_err(ControlError::from_io)?;
                Ok(finish_compaction_report(
                    &record,
                    files,
                    CompactionMeta {
                        format_version: Some(meta.format_version),
                        delete_file_count,
                        current_snapshot_id: meta.current_snapshot_id,
                        next_row_id: meta.next_row_id,
                        snapshots,
                    },
                ))
            }
            TableKind::Goose
            | TableKind::Custom
            | TableKind::View
            | TableKind::Temp
            | TableKind::Sample
            | TableKind::Memory
            | TableKind::Csv
            | TableKind::Tsv
            | TableKind::Jsonl => Ok(non_compacting_report(
                &record,
                "Table format does not require Iceberg/Parquet storage compaction.",
            )),
        }
    }
}

fn non_compacting_report(record: &TableRecord, reason: &str) -> TableMaintenanceReport {
    TableMaintenanceReport {
        table_name: record.name.clone(),
        format: record.kind.as_str().into(),
        format_version: None,
        location: crate::catalog::public_location(&record.location),
        file_count: record.paths.len(),
        total_bytes: record.estimated_bytes.unwrap_or(0),
        total_rows: record.estimated_rows.unwrap_or(0),
        total_row_groups: 0,
        avg_file_size_bytes: 0,
        avg_row_group_rows: 0,
        small_file_count: 0,
        small_file_threshold_bytes: SMALL_FILE_THRESHOLD_BYTES,
        delete_file_count: 0,
        compaction_recommended: false,
        compaction_reason: reason.to_owned(),
        current_snapshot_id: None,
        next_row_id: None,
        snapshots: Vec::new(),
        files: Vec::new(),
    }
}

fn evaluate_compaction(
    file_count: usize,
    small_file_count: usize,
    delete_file_count: usize,
    avg_file_size_bytes: u64,
    total_row_groups: usize,
    avg_row_group_rows: u64,
) -> (bool, String) {
    let mut reasons = Vec::new();
    if small_file_count >= 2 {
        reasons.push(format!(
            "{small_file_count}/{file_count} files are smaller than 16 MiB (avg {:.2} MiB); bin-pack compaction recommended",
            avg_file_size_bytes as f64 / (1024.0 * 1024.0)
        ));
    }
    if delete_file_count > 0 {
        reasons.push(format!(
            "{delete_file_count} Iceberg v2 positional delete file(s) present; rewrite data files to eliminate read-time delete overhead"
        ));
    }
    if total_row_groups > 4 && avg_row_group_rows < 65_536 {
        reasons.push(format!(
            "{total_row_groups} small row groups (avg {avg_row_group_rows} rows/RG); coalesce to 128K-1M rows/RG for better scan throughput"
        ));
    }
    if reasons.is_empty() {
        (
            false,
            format!(
                "Healthy layout ({file_count} file(s), {total_row_groups} row group(s), {small_file_count} small file(s))."
            ),
        )
    } else {
        (true, reasons.join("; "))
    }
}
