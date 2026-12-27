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

//! The `goose.managed_by` fence on local Iceberg writes and maintenance.

use std::collections::HashMap;
use std::path::Path;

use goose_io::IoError;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::DataCompactionConfig;
use goose_io::iceberg::IcebergCommitResult;
use goose_io::iceberg::IcebergStagedFile;
use goose_io::iceberg::IcebergTableMetadata;
use goose_io::iceberg::IcebergTableWriter;
use goose_io::iceberg::expire_snapshots;
use goose_io::iceberg::expire_snapshots_location;
use goose_io::iceberg::plan_data_compaction;
use goose_io::iceberg::remove_orphan_files;
use goose_io::iceberg::remove_orphan_files_location;
use goose_io::iceberg::rewrite_manifests;
use goose_io::iceberg::rewrite_manifests_location;
use goose_io::sink::SinkWriteMode;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;

const MANAGED_BY: &str = "goose.managed_by";
const OWNER: &str = "postberg";

fn schema() -> Schema {
    Schema::new(vec![Field::new("id", DataType::Int64, false)])
}

fn metadata_versions(table: &Path) -> usize {
    std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".metadata.json")
        })
        .count()
}

struct ManagedTable {
    _root: tempfile::TempDir,
    stage: tempfile::TempDir,
    table: std::path::PathBuf,
}

impl ManagedTable {
    /// Creates an empty table owned by [`OWNER`] using its matching managed origin.
    fn create() -> Self {
        let root = tempfile::tempdir().unwrap();
        let table = root.path().join("orders");
        IcebergTableWriter::create_empty_table_with_options(
            table.to_str().unwrap(),
            &schema(),
            &[],
            &SinkOptions::default()
                .with_write_origin(WriteOriginWire::Managed(OWNER.into()))
                .with_iceberg_table_property(MANAGED_BY, OWNER),
            false,
            &StorageCredentials::default(),
        )
        .unwrap();
        Self {
            _root: root,
            stage: tempfile::tempdir().unwrap(),
            table,
        }
    }

    fn location(&self) -> &str {
        self.table.to_str().unwrap()
    }

    fn write(
        &self,
        name: &str,
        mode: SinkWriteMode,
        origin: WriteOriginWire,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let staged_path = self.stage.path().join(name);
        write_parquet_file_with_field_ids(&staged_path, &schema(), &[1], &[], 1024).unwrap();
        let staged = IcebergStagedFile {
            staged_path,
            relative_name: name.into(),
            partition_values: HashMap::new(),
            rows_written: 0,
            bytes_written: 0,
            remote_uri: None,
            precomputed_stats: None,
        };
        IcebergTableWriter::commit_parquet_files_location_with_options(
            self.location(),
            &schema(),
            &[],
            &[staged],
            mode,
            &SinkOptions::default().with_write_origin(origin),
            &StorageCredentials::default(),
        )
    }
}

fn assert_ownership_conflict(error: &IoError, writer: &str) {
    assert_eq!(error.code, ErrorCode::AccessDenied, "{}", error.message);
    for part in ["orders", "'postberg'", writer] {
        assert!(error.message.contains(part), "{}", error.message);
    }
}

#[test]
fn managed_tables_reject_writes_from_other_writers() {
    let managed = ManagedTable::create();
    let created = IcebergTableMetadata::load_from_table_dir(&managed.table).unwrap();
    assert_eq!(
        created.properties.get(MANAGED_BY).map(String::as_str),
        Some(OWNER)
    );

    for (name, mode, origin) in [
        (
            "append.parquet",
            SinkWriteMode::Append,
            WriteOriginWire::Adhoc,
        ),
        (
            "overwrite.parquet",
            SinkWriteMode::Overwrite,
            WriteOriginWire::Adhoc,
        ),
        (
            "other.parquet",
            SinkWriteMode::Append,
            WriteOriginWire::Managed("gooseflow".into()),
        ),
    ] {
        let error = managed.write(name, mode, origin.clone()).unwrap_err();
        assert_ownership_conflict(&error, origin.label());
    }
    let replace = IcebergTableWriter::create_empty_table_with_options(
        managed.location(),
        &schema(),
        &[],
        &SinkOptions::default(),
        true,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_ownership_conflict(&replace, "adhoc");
    assert_eq!(metadata_versions(&managed.table), 1);

    let owned = managed
        .write(
            "owner.parquet",
            SinkWriteMode::Append,
            WriteOriginWire::Managed(OWNER.into()),
        )
        .unwrap();
    let overridden = managed
        .write(
            "override.parquet",
            SinkWriteMode::Overwrite,
            WriteOriginWire::Override,
        )
        .unwrap();
    assert_eq!(metadata_versions(&managed.table), 3);
    let current = IcebergTableMetadata::load_from_table_dir(&managed.table).unwrap();
    assert_eq!(current.current_snapshot_id, Some(overridden.snapshot_id));
    assert!(
        current
            .snapshots
            .iter()
            .any(|s| s.snapshot_id == owned.snapshot_id)
    );
    // Writes never change the recorded owner.
    assert_eq!(
        current.properties.get(MANAGED_BY).map(String::as_str),
        Some(OWNER)
    );
}

#[test]
fn managed_tables_reject_maintenance_from_other_writers() {
    let managed = ManagedTable::create();
    let owner = WriteOriginWire::Managed(OWNER.into());
    for name in ["a.parquet", "b.parquet"] {
        managed
            .write(name, SinkWriteMode::Append, owner.clone())
            .unwrap();
    }
    let versions = metadata_versions(&managed.table);

    let rejected = [
        expire_snapshots(&managed.table, 1, None).map(drop),
        rewrite_manifests(&managed.table, 1 << 20).map(drop),
        remove_orphan_files(&managed.table, None, true).map(drop),
        plan_data_compaction(&managed.table, &DataCompactionConfig::default()).map(drop),
    ];
    for result in rejected {
        assert_ownership_conflict(&result.unwrap_err(), "adhoc");
    }
    let other = DataCompactionConfig {
        write_origin: WriteOriginWire::Managed("gooseflow".into()),
        ..DataCompactionConfig::default()
    };
    assert_ownership_conflict(
        &plan_data_compaction(&managed.table, &other).unwrap_err(),
        "gooseflow",
    );
    assert_eq!(metadata_versions(&managed.table), versions);

    let credentials = StorageCredentials::default();
    let config = DataCompactionConfig {
        write_origin: owner.clone(),
        ..DataCompactionConfig::default()
    };
    let plan = plan_data_compaction(&managed.table, &config).unwrap();
    assert_eq!(plan.write_options.write_origin, owner);
    rewrite_manifests_location(managed.location(), 1 << 20, &credentials, &owner).unwrap();
    remove_orphan_files_location(managed.location(), None, true, &credentials, &owner).unwrap();
    let expired =
        expire_snapshots_location(managed.location(), 1, None, &credentials, &owner).unwrap();
    assert!(expired.snapshots_expired > 0);
    assert!(metadata_versions(&managed.table) > versions);
}

#[test]
fn create_records_identity_order_by_schema_id() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("ordered");
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, true),
    ]);
    let mut options = SinkOptions::default();
    options.sort_order.push(goose_ir::SinkSortField {
        name: "y".into(),
        asc: false,
        nulls_first: true,
    });
    IcebergTableWriter::create_empty_table_with_options(
        table.to_str().unwrap(),
        &schema,
        &[],
        &options,
        false,
        &StorageCredentials::default(),
    )
    .unwrap();
    let m = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
    assert_eq!(m.extra["default-sort-order-id"], 1);
    assert_eq!(
        m.extra["sort-orders"],
        serde_json::json!([{"order-id":0,"fields":[]},{"order-id":1,"fields":[{"source-id":2,"transform":"identity","direction":"desc","null-order":"nulls-first"}]}])
    );
}

#[test]
fn managed_writers_own_the_tables_they_create() {
    let root = tempfile::tempdir().unwrap();
    let create = |name: &str, options: &SinkOptions| {
        IcebergTableWriter::create_empty_table_with_options(
            root.path().join(name).to_str().unwrap(),
            &schema(),
            &[],
            options,
            false,
            &StorageCredentials::default(),
        )
    };
    let managed = SinkOptions::default().with_write_origin(WriteOriginWire::Managed(OWNER.into()));

    create("implicit", &managed).unwrap();
    let implicit =
        IcebergTableMetadata::load_from_table_dir(&root.path().join("implicit")).unwrap();
    assert_eq!(
        implicit.properties.get(MANAGED_BY).map(String::as_str),
        Some(OWNER)
    );

    create(
        "explicit",
        &managed
            .clone()
            .with_iceberg_table_property(MANAGED_BY, OWNER),
    )
    .unwrap();

    let error = create(
        "foreign",
        &managed
            .clone()
            .with_iceberg_table_property(MANAGED_BY, "gooseflow"),
    )
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied, "{}", error.message);
    assert!(!root.path().join("foreign/metadata").exists());

    // Ad-hoc and override writers keep creating tables without an implicit owner.
    for (name, origin) in [
        ("adhoc", WriteOriginWire::Adhoc),
        ("override", WriteOriginWire::Override),
    ] {
        create(name, &SinkOptions::default().with_write_origin(origin)).unwrap();
        let metadata = IcebergTableMetadata::load_from_table_dir(&root.path().join(name)).unwrap();
        assert!(!metadata.properties.contains_key(MANAGED_BY));
    }

    // Override may explicitly create a managed table with a recorded owner.
    create(
        "override_managed",
        &SinkOptions::default()
            .with_write_origin(WriteOriginWire::Override)
            .with_iceberg_table_property(MANAGED_BY, "gooseflow"),
    )
    .unwrap();
    let overridden =
        IcebergTableMetadata::load_from_table_dir(&root.path().join("override_managed")).unwrap();
    assert_eq!(
        overridden.properties.get(MANAGED_BY).map(String::as_str),
        Some("gooseflow")
    );
}

#[test]
fn adhoc_cannot_squat_managed_by_on_create_or_replace() {
    let root = tempfile::tempdir().unwrap();
    let stage = tempfile::tempdir().unwrap();
    let creds = StorageCredentials::default();

    // 1. Ad-hoc CREATE TABLE (empty or with staged data) declaring `goose.managed_by` (including
    //    whitespace-padded owner values) must fail closed and leave no artifacts.
    for (name, value) in [
        ("squat_empty", "gooseflow"),
        ("squat_padded", " gooseflow "),
    ] {
        let table = root.path().join(name);
        let err = IcebergTableWriter::create_empty_table_with_options(
            table.to_str().unwrap(),
            &schema(),
            &[],
            &SinkOptions::default().with_iceberg_table_property(MANAGED_BY, value),
            false,
            &creds,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{name}: {}", err.message);
        assert!(err.message.contains("'gooseflow'"), "{}", err.message);
        assert!(err.message.contains("adhoc"), "{}", err.message);
        assert!(!table.join("metadata").exists(), "{name} left metadata");
    }

    let ctas_table = root.path().join("squat_ctas");
    let staged_path = stage.path().join("ctas.parquet");
    write_parquet_file_with_field_ids(&staged_path, &schema(), &[1], &[], 1024).unwrap();
    let staged = IcebergStagedFile {
        staged_path,
        relative_name: "ctas.parquet".into(),
        partition_values: HashMap::new(),
        rows_written: 0,
        bytes_written: 0,
        remote_uri: None,
        precomputed_stats: None,
    };
    let ctas_err = IcebergTableWriter::commit_parquet_files_location_with_options(
        ctas_table.to_str().unwrap(),
        &schema(),
        &[],
        std::slice::from_ref(&staged),
        SinkWriteMode::Overwrite,
        &SinkOptions::default().with_iceberg_table_property(MANAGED_BY, "gooseflow"),
        &creds,
    )
    .unwrap_err();
    assert_eq!(ctas_err.code, ErrorCode::AccessDenied);
    assert!(!ctas_table.join("metadata").exists());

    // 2. Managed writer declaring blank or padded mismatched `goose.managed_by` is rejected.
    for bad_owner in ["", " gooseflow ", "postberg"] {
        let table = root.path().join(format!("bad_{}", bad_owner.len()));
        let err = IcebergTableWriter::create_empty_table_with_options(
            table.to_str().unwrap(),
            &schema(),
            &[],
            &SinkOptions::default()
                .with_write_origin(WriteOriginWire::Managed("gooseflow".into()))
                .with_iceberg_table_property(MANAGED_BY, bad_owner),
            false,
            &creds,
        )
        .unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::AccessDenied,
            "{bad_owner:?}: {}",
            err.message
        );
        assert!(!table.join("metadata").exists());
    }

    // 3. Ad-hoc CREATE OR REPLACE on an existing unmanaged table cannot inject `goose.managed_by`.
    let unmanaged = root.path().join("unmanaged");
    IcebergTableWriter::create_empty_table_with_options(
        unmanaged.to_str().unwrap(),
        &schema(),
        &[],
        &SinkOptions::default(),
        false,
        &creds,
    )
    .unwrap();
    let replace_empty_err = IcebergTableWriter::create_empty_table_with_options(
        unmanaged.to_str().unwrap(),
        &schema(),
        &[],
        &SinkOptions::default().with_iceberg_table_property(MANAGED_BY, "gooseflow"),
        true,
        &creds,
    )
    .unwrap_err();
    assert_eq!(replace_empty_err.code, ErrorCode::AccessDenied);

    let replace_data_err = IcebergTableWriter::commit_parquet_files_location_with_options(
        unmanaged.to_str().unwrap(),
        &schema(),
        &[],
        &[staged],
        SinkWriteMode::Overwrite,
        &SinkOptions::default().with_iceberg_table_property(MANAGED_BY, "gooseflow"),
        &creds,
    )
    .unwrap_err();
    assert_eq!(replace_data_err.code, ErrorCode::AccessDenied);
    assert_eq!(metadata_versions(&unmanaged), 1);
    let intact = IcebergTableMetadata::load_from_table_dir(&unmanaged).unwrap();
    assert!(!intact.properties.contains_key(MANAGED_BY));
}
