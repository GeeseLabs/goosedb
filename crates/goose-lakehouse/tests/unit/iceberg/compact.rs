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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::IcebergTableSource;
use goose_lakehouse::iceberg::IcebergTableWriter;
use goose_lakehouse::iceberg::PartitionConfig;
use goose_lakehouse::iceberg::PartitionTransform;
use goose_lakehouse::iceberg::compact::*;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::read_manifest_list;
use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn compaction_resolves_unrecorded_size_of_untouched_partition() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let schema = Schema::new(vec![Field::new("p", DataType::Int32, false)]);
    let values = [1, 1, 2].map(ScalarValue::Int32);
    let column = Vector::from_scalars(&DataType::Int32, &values).unwrap();
    let rows = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    IcebergTableWriter::write_table_v3(
        root,
        &schema,
        &[rows],
        Some(PartitionConfig {
            source_col: "p".into(),
            partition_field_name: "p".into(),
            transform: PartitionTransform::Identity,
        }),
        1024,
        &[(0, vec![0])],
    )
    .unwrap();
    // Only the first partition has a delete. Simulate an imported manifest
    // with no length for the file that survives the rewrite unchanged.
    let metadata = IcebergTableMetadata::load_from_table_dir(root).unwrap();
    let snapshot = metadata.resolve_snapshot(None).unwrap().unwrap();
    let list = resolve_iceberg_path(root, &snapshot.manifest_list);
    let mut manifests = read_manifest_list(&list).unwrap();
    let data = manifests.iter_mut().find(|m| m.content == 0).unwrap();
    let path = resolve_iceberg_path(root, &data.manifest_path);
    let mut entries = read_manifest_file(&path).unwrap();
    let size = |file: &str| resolve_iceberg_path(root, file).metadata().unwrap().len();
    let untouched = entries[1].data_file.file_path.clone();
    let before = size(&entries[0].data_file.file_path) + size(&untouched);
    entries[1].data_file.file_size_in_bytes = 0;
    write_manifest_file_with_version(
        &path,
        metadata.current_schema().unwrap(),
        metadata.active_partition_spec().unwrap(),
        &entries,
        3,
    )
    .unwrap();
    data.manifest_length = path.metadata().unwrap().len() as i64;
    write_manifest_list_with_meta(
        &list,
        &manifests,
        3,
        snapshot.snapshot_id,
        snapshot.parent_snapshot_id,
        snapshot.sequence_number.try_into().unwrap(),
    )
    .unwrap();

    let config = DataCompactionConfig::default();
    let plan = plan_data_compaction(root, &config).unwrap();
    assert_eq!(plan.total_data_bytes_before, before);
    assert_eq!(plan.groups.len(), 1);
    let group = &plan.groups[0];
    assert!(!group.input_file_paths.contains(&untouched));
    let run = CompactionRun::start(root, true).unwrap().unwrap();
    let outcome = execute_compaction_group(&CompactionGroupTask {
        table_dir: root.to_owned(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: vec![],
        base_snapshot_id: plan.base_snapshot_id,
        group_id: group.group_id,
        partition_spec_id: group.partition_spec_id,
        input_file_paths: group.input_file_paths.clone(),
        target_file_size_bytes: config.target_file_size_bytes,
        sort_by: config.sort_by,
        encoder: config.encoder,
        staging_dir: run.staging_dir().to_owned(),
        run_id: run.run_id().into(),
        worker_id: 0,
    })
    .unwrap();
    let report = commit_data_compaction(&plan, vec![outcome]).unwrap();
    let table = IcebergTableSource::open("t", root, None).unwrap();
    let files = table.try_data_files().unwrap();
    let kept = files.iter().find(|f| f.file_path == untouched).unwrap();
    assert_eq!(kept.file_size_in_bytes as u64, size(&untouched));
    let after = files.iter().map(|f| size(&f.file_path)).sum::<u64>();
    assert_eq!((report.bytes_before, report.bytes_after), (before, after));
}
