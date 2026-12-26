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

use std::sync::Arc;

use goose_control::ControlCatalog;
use goose_exec::ExecutionConfig;
use goose_io::IcebergTableMetadata;
use goose_io::iceberg::manifest::read_manifest_file;
use goose_io::iceberg::manifest::read_manifest_list;
use goose_io::iceberg::manifest::write_manifest_file;
use goose_io::iceberg::metadata::resolve_iceberg_path_with_location;
use goose_io::iceberg::writer::IcebergTableWriter;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn maintenance_report_resolves_relocated_custom_iceberg_data_file() {
    let base = std::env::temp_dir().join(format!("goose_reloc_maint_{}", goose_io::new_run_id()));
    let orig = base.join("orig");
    let moved = base.join("moved");
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap()],
    )
    .unwrap();
    IcebergTableWriter::write_table(&orig, &schema, &[batch], None, 1024, &[]).unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&orig).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&orig, Some(&meta.location), &snap.manifest_list);
    let m_entry = &read_manifest_list(&ml_path).unwrap()[0];
    let m_path =
        resolve_iceberg_path_with_location(&orig, Some(&meta.location), &m_entry.manifest_path);
    let mut entries = read_manifest_file(&m_path).unwrap();
    let old_data = resolve_iceberg_path_with_location(
        &orig,
        Some(&meta.location),
        &entries[0].data_file.file_path,
    );
    std::fs::create_dir_all(orig.join("custom")).unwrap();
    std::fs::rename(&old_data, orig.join("custom/one.parquet")).unwrap();
    entries[0].data_file.file_path =
        format!("{}/custom/one.parquet", meta.location.trim_end_matches('/'));
    write_manifest_file(
        &m_path,
        meta.current_schema().unwrap(),
        meta.active_partition_spec().unwrap(),
        &entries,
    )
    .unwrap();
    // Rewriting the manifest changes its length; the manifest list records it,
    // so keep the two consistent or the reader (rightly) reports a mismatch.
    let mut list = read_manifest_list(&ml_path).unwrap();
    list[0].manifest_length = std::fs::metadata(&m_path).unwrap().len() as i64;
    goose_io::iceberg::manifest::write_manifest_list_with_meta(
        &ml_path,
        &list,
        meta.format_version as u8,
        snap.snapshot_id,
        snap.parent_snapshot_id,
        snap.sequence_number,
    )
    .unwrap();
    std::fs::rename(&orig, &moved).unwrap();

    let catalog = ControlCatalog::new(ExecutionConfig::default());
    catalog.register_iceberg("reloc", &moved, None).unwrap();
    let report = catalog.maintenance_report("reloc").unwrap();
    assert_eq!(report.file_count, 1);
    assert_eq!(report.total_row_groups, 1);

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn maintenance_report_inspects_iceberg_goose_data_files() {
    let dir = std::env::temp_dir().join(format!(
        "goose_maint_ice_goose_{}_{}",
        std::process::id(),
        goose_io::sink::new_run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut cfg = goose_io::sink::SinkConfig::new(&dir)
        .with_iceberg_data_format(goose_io::iceberg::metadata::IcebergDataFormat::Goose);
    cfg.format = goose_io::sink::SinkFormat::Iceberg;
    cfg.write_mode = goose_io::sink::SinkWriteMode::ErrorIfExists;
    let stage = goose_io::sink::staging_dir_for(&dir, &goose_io::sink::new_run_id());
    let mut writer =
        goose_io::sink::DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    goose_io::sink::commit_sink(&cfg, &schema, vec![writer.finish().unwrap()]).unwrap();

    let catalog = ControlCatalog::new(ExecutionConfig::default());
    catalog.register_iceberg("ice_goose", &dir, None).unwrap();
    let report = catalog.maintenance_report("ice_goose").unwrap();
    assert_eq!(report.file_count, 1);
    assert_eq!(report.total_rows, 2);
    assert_eq!(report.total_row_groups, 1);

    let _ = std::fs::remove_dir_all(&dir);
}
