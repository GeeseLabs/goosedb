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

use goose_exec::ExecutionConfig;
use goose_ir::ScalarValue;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::PartitionConfig;
use goose_lakehouse::PartitionTransform;
use goose_lakehouse::iceberg::IcebergTableMetadata;
use goose_lakehouse::iceberg::manifest::read_manifest_file;
use goose_lakehouse::iceberg::manifest::read_manifest_list;
use goose_lakehouse::iceberg::manifest::write_manifest_file_with_version;
use goose_lakehouse::iceberg::manifest::write_manifest_list_with_meta;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_path;
use goose_session::SessionContext;
use goose_session::SqlOutput;

use crate::sql_fixture::SqlFixture;

#[path = "../common/iceberg.rs"]
mod checks;

#[test]
fn explain_iceberg_static_and_runtime_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    checks::create_readings(&mut ctx, dir.path().to_str().unwrap());
    checks::check_pruning(&mut ctx, || {});
}

#[test]
fn explain_iceberg_before_first_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE readings(id BIGINT) USING iceberg LOCATION '{}'",
        dir.path().display()
    ))
    .unwrap();
    let metadata = IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    assert!(metadata.snapshots.is_empty());
    let plan = checks::explain(&mut ctx, "EXPLAIN SELECT * FROM readings");
    assert!(plan.contains("planned_pruned_files=0/0"), "{plan}");
    let text = checks::explain(
        &mut ctx,
        "EXPLAIN ANALYZE SELECT id FROM readings WHERE id > 0",
    );
    assert!(
        text.contains(
            "planned_pruned_files=0/0   executed_pruned_files=0   executed_pruned_row_groups=0"
        ),
        "{text}"
    );
}

#[test]
fn explain_analyze_keeps_execution_counts_with_cold_manifests() {
    let dir = tempfile::tempdir().unwrap();
    let mut setup = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    checks::create_readings(&mut setup, dir.path().to_str().unwrap());
    // A long historical column name expands the Avro header beyond the cold
    // planning budget while preserving the field ID and all file statistics.
    let metadata = IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let snapshot = metadata.resolve_snapshot(None).unwrap().unwrap();
    let list = resolve_iceberg_path(dir.path(), &snapshot.manifest_list);
    let mut manifests = read_manifest_list(&list).unwrap();
    let manifest = &mut manifests[0];
    let path = resolve_iceberg_path(dir.path(), &manifest.manifest_path);
    let entries = read_manifest_file(&path).unwrap();
    let mut schema = metadata.current_schema().unwrap().clone();
    schema.fields[0].name = "x".repeat(256 * 1024);
    let version = metadata.format_version as u8;
    write_manifest_file_with_version(&path, &schema, None, &entries, version).unwrap();
    manifest.manifest_length = path.metadata().unwrap().len() as i64;
    assert!(manifest.manifest_length > 256 * 1024);
    write_manifest_list_with_meta(
        &list,
        &manifests,
        version,
        snapshot.snapshot_id,
        snapshot.parent_snapshot_id,
        snapshot.sequence_number.try_into().unwrap(),
    )
    .unwrap();

    let mut ctx = SessionContext::new();
    ctx.register_iceberg("readings", dir.path(), None).unwrap();
    let sql = "EXPLAIN ANALYZE SELECT id FROM readings WHERE id = 5100";
    let cold = checks::explain(&mut ctx, sql);
    assert!(!cold.contains("planned_pruned_files"), "{cold}");
    let warm = checks::explain(&mut ctx, sql);
    assert!(warm.contains("planned_pruned_files=2/3"), "{warm}");
    for text in [cold, warm] {
        assert!(
            text.contains("executed_pruned_files=2   executed_pruned_row_groups=3"),
            "{text}"
        );
        assert!(text.contains("Output rows: 1"), "{text}");
    }
}

#[test]
fn explain_analyze_self_join_keeps_both_scan_measurements() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    checks::create_readings(&mut ctx, dir.path().to_str().unwrap());
    let text = checks::explain(
        &mut ctx,
        "EXPLAIN ANALYZE VERBOSE SELECT l.id, r.id AS matched FROM readings l
         LEFT JOIN (SELECT id FROM readings WHERE id = 5100) r ON l.id = r.id
         WHERE l.id >= 4096",
    );
    let (physical, profile) = text.split_once("Execution Profile").unwrap();
    assert!(physical.contains("planned_pruned_files=1/3"), "{text}");
    assert!(physical.contains("planned_pruned_files=2/3"), "{text}");
    let scans = profile
        .split("MorselScanExec (readings)")
        .skip(1)
        .collect::<Vec<_>>();
    assert_eq!(scans.len(), 2, "{text}");
    for (scan, (files, groups)) in scans.iter().zip([(1, 0), (2, 3)]) {
        assert_eq!(scan.matches("planned_pruned_files=").count(), 1, "{text}");
        assert_eq!(scan.matches("executed_pruned_files=").count(), 1, "{text}");
        assert!(
            scan.contains(&format!(
                "planned_pruned_files={files}/3   executed_pruned_files={files}   executed_pruned_row_groups={groups}"
            )),
            "{text}"
        );
    }
}

#[test]
fn explain_analyze_materializes_temp_table_with_iceberg_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    checks::create_readings(&mut ctx, dir.path().to_str().unwrap());
    let text = checks::explain(
        &mut ctx,
        "EXPLAIN ANALYZE CREATE TEMP TABLE selected AS
         SELECT id FROM readings WHERE id = 5100",
    );
    assert!(
        text.contains(
            "planned_pruned_files=2/3   executed_pruned_files=2   executed_pruned_row_groups=3"
        ),
        "{text}"
    );
    assert!(text.contains("Sink Commit Summary"), "{text}");
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql("SELECT id FROM selected").unwrap()
    else {
        panic!("expected the materialized TEMP table");
    };
    assert_eq!(batches[0].get_row(0), [ScalarValue::Int64(5100)]);
}

#[test]
fn optimize_iceberg_codec_and_row_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    checks::check_codec(&mut ctx, dir.path().to_str().unwrap());
}

#[test]
fn optimize_iceberg_counts_untouched_partition_and_absorbs_delete() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let rows = ctx.fixture_query(
        "SELECT CAST(k AS BIGINT) AS id, region FROM (VALUES (1,'us'), (2,'us'), (3,'us'), (10,'eu'), (20,'eu')) t(k,region)"
    ).unwrap();
    IcebergTableWriter::write_table_v3(
        dir.path(),
        &rows.schema(),
        &rows.collect().unwrap(),
        Some(PartitionConfig {
            source_col: "region".into(),
            partition_field_name: "region".into(),
            transform: PartitionTransform::Identity,
        }),
        1024,
        &[(1, vec![1])],
    )
    .unwrap();
    ctx.register_iceberg("orders", dir.path(), None).unwrap();
    checks::check_delete_compaction(&mut ctx, dir.path().to_str().unwrap());
}
