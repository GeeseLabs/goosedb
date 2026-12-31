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

//! Iceberg test-only internal hooks re-exported under the `test-utils` feature.

use std::collections::HashMap;
use std::path::Path;
/// Writes a self-contained Iceberg v2 table at `table_dir` containing `list`, `struct`, and
/// `map` columns (matching external PyIceberg metadata & Parquet field-ID layout) for
/// `REGISTER TABLE` + `DESCRIBE` + `SELECT` end-to-end tests.
use std::sync::Arc;

use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::Schema as ArrowSchema;
use parquet::arrow::ArrowWriter;

use crate::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::write_manifest_file_with_version;
use crate::iceberg::manifest::write_manifest_list_with_meta;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::path_to_file_uri;

pub fn write_nested_iceberg_table_fixture(table_dir: &Path) -> exn::Result<(), IoError> {
    let data_dir = table_dir.join("data");
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&data_dir).map_err(|e| IoError::internal(e.to_string()))?;
    std::fs::create_dir_all(&meta_dir).map_err(|e| IoError::internal(e.to_string()))?;

    let with_id = |field: ArrowField, id: i32| {
        field.with_metadata(HashMap::from([(
            "PARQUET:field_id".to_owned(),
            id.to_string(),
        )]))
    };

    let id_field = with_id(ArrowField::new("id", ArrowDataType::Int64, true), 1);
    let tags_elem = Arc::new(with_id(
        ArrowField::new("element", ArrowDataType::Int32, true),
        3,
    ));
    let tags_field = with_id(
        ArrowField::new("tags", ArrowDataType::List(Arc::clone(&tags_elem)), true),
        2,
    );
    let profile_fields = ArrowFields::from(vec![
        with_id(ArrowField::new("name", ArrowDataType::Utf8, true), 5),
        with_id(ArrowField::new("score", ArrowDataType::Int32, true), 6),
    ]);
    let profile_field = with_id(
        ArrowField::new(
            "profile",
            ArrowDataType::Struct(profile_fields.clone()),
            true,
        ),
        4,
    );
    let map_entries_fields = ArrowFields::from(vec![
        with_id(ArrowField::new("key", ArrowDataType::Utf8, false), 8),
        with_id(ArrowField::new("value", ArrowDataType::Int32, true), 9),
    ]);
    let map_entries = Arc::new(ArrowField::new(
        "entries",
        ArrowDataType::Struct(map_entries_fields.clone()),
        false,
    ));
    let attrs_field = with_id(
        ArrowField::new(
            "attrs",
            ArrowDataType::Map(Arc::clone(&map_entries), false),
            true,
        ),
        7,
    );

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        id_field,
        tags_field,
        profile_field,
        attrs_field,
    ]));

    let id_col = Arc::new(Int64Array::from(vec![Some(1), Some(2)]));
    let tags_col = Arc::new(ListArray::new(
        tags_elem,
        OffsetBuffer::new(vec![0i32, 2, 2].into()),
        Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
        None,
    ));
    let profile_col = Arc::new(StructArray::new(
        profile_fields,
        vec![
            Arc::new(StringArray::from(vec![Some("alice"), None])),
            Arc::new(Int32Array::from(vec![Some(42), None])),
        ],
        Some(NullBuffer::from(vec![true, false])),
    ));
    let map_entries_array = StructArray::new(
        map_entries_fields,
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2"])),
            Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
        ],
        None,
    );
    let attrs_col = Arc::new(MapArray::new(
        map_entries,
        OffsetBuffer::new(vec![0i32, 2, 2].into()),
        map_entries_array,
        None,
        false,
    ));

    let batch = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![id_col, tags_col, profile_col, attrs_col],
    )
    .map_err(|e| IoError::internal(e.to_string()))?;

    let data_path = data_dir.join("00000-nested.parquet");
    let file = std::fs::File::create(&data_path).map_err(|e| IoError::internal(e.to_string()))?;
    let mut writer = ArrowWriter::try_new(file, arrow_schema, None)
        .map_err(|e| IoError::internal(e.to_string()))?;
    writer
        .write(&batch)
        .map_err(|e| IoError::internal(e.to_string()))?;
    writer
        .close()
        .map_err(|e| IoError::internal(e.to_string()))?;
    let file_size = std::fs::metadata(&data_path)
        .map_err(|e| IoError::internal(e.to_string()))?
        .len() as i64;

    let table_uri = path_to_file_uri(table_dir)?;
    let data_uri = path_to_file_uri(&data_path)?;
    let manifest_path = meta_dir.join("manifest-1.avro");
    let manifest_uri = path_to_file_uri(&manifest_path)?;
    let ml_path = meta_dir.join("snap-1.avro");
    let ml_uri = path_to_file_uri(&ml_path)?;

    let ice_schema = IcebergSchema {
        schema_type: "struct".to_owned(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".to_owned(),
                required: false,
                ty: "long".into(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 2,
                name: "tags".to_owned(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "list",
                    "element-id": 3,
                    "element": "int",
                    "element-required": false,
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 4,
                name: "profile".to_owned(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "struct",
                    "fields": [
                        {"id": 5, "name": "name", "required": false, "type": "string"},
                        {"id": 6, "name": "score", "required": false, "type": "int"},
                    ],
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 7,
                name: "attrs".to_owned(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "map",
                    "key-id": 8,
                    "key": "string",
                    "value-id": 9,
                    "value": "int",
                    "value-required": false,
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
        identifier_field_ids: Vec::new(),
    };

    let entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: data_uri,
            file_format: "PARQUET".to_owned(),
            record_count: 2,
            file_size_in_bytes: file_size,
            partition: HashMap::new(),
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    write_manifest_file_with_version(&manifest_path, &ice_schema, None, &[entry], 2)?;
    let manifest_len = std::fs::metadata(&manifest_path)
        .map_err(|e| IoError::internal(e.to_string()))?
        .len() as i64;
    let ml_entry = ManifestListEntry {
        manifest_path: manifest_uri,
        manifest_length: manifest_len,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(2),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: Some(Vec::new()),
        first_row_id: None,
    };
    write_manifest_list_with_meta(&ml_path, &[ml_entry], 2, 1, None, 1)?;

    let meta_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "11111111-2222-4333-8444-555555555555",
        "location": table_uri,
        "last-sequence-number": 1,
        "last-updated-ms": 1700000000000_i64,
        "last-column-id": 9,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 1,
        "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        "snapshots": [{
            "snapshot-id": 1,
            "sequence-number": 1,
            "timestamp-ms": 1700000000000_i64,
            "manifest-list": ml_uri,
            "summary": {"operation": "append"},
            "schema-id": 0,
        }],
        "snapshot-log": [{"timestamp-ms": 1700000000000_i64, "snapshot-id": 1}],
        "metadata-log": [],
    });
    let meta_bytes =
        serde_json::to_vec_pretty(&meta_json).map_err(|e| IoError::internal(e.to_string()))?;
    std::fs::write(meta_dir.join("v1.metadata.json"), meta_bytes)
        .map_err(|e| IoError::internal(e.to_string()))?;
    Ok(())
}

pub mod manifest {

    pub fn check_manifest_entry_count(
        key: &str,
        manifest: &crate::iceberg::manifest::ManifestListEntry,
        entries: &[crate::iceberg::manifest::ManifestEntry],
    ) -> exn::Result<(), crate::IoError> {
        crate::iceberg::manifest::check_manifest_entry_count(key, manifest, entries)
    }

    pub fn parse_manifest_file_bytes(
        bytes: &[u8],
        label: &str,
    ) -> exn::Result<Vec<crate::iceberg::manifest::ManifestEntry>, crate::IoError> {
        crate::iceberg::manifest::parse_manifest_file_bytes(bytes, label)
    }

    pub fn parse_manifest_file_bytes_with_schemas(
        bytes: &[u8],
        label: &str,
        historical_schemas: &[crate::iceberg::metadata::IcebergSchema],
    ) -> exn::Result<Vec<crate::iceberg::manifest::ManifestEntry>, crate::IoError> {
        crate::iceberg::manifest::parse_manifest_file_bytes_with_schemas(
            bytes,
            label,
            historical_schemas,
        )
    }

    pub fn encode_timestamp_nanos_partition_value(
        utc: bool,
        value: &goose_ir::ScalarValue,
    ) -> Option<goose_iceberg_spec::manifest::raw::RawPartitionValue> {
        crate::iceberg::manifest::encode_stored_partition_value(
            crate::iceberg::stored_type::StoredType::TimestampNanos { utc },
            value,
        )
    }

    pub fn parse_manifest_list_bytes(
        bytes: &[u8],
        label: &str,
    ) -> exn::Result<Vec<crate::iceberg::manifest::ManifestListEntry>, crate::IoError> {
        crate::iceberg::manifest::parse_manifest_list_bytes(bytes, label)
    }

    pub fn resolve_file_row_ids(
        entries: &mut [crate::iceberg::manifest::ManifestEntry],
        content: i32,
        cursor: Option<i64>,
    ) -> exn::Result<(), crate::IoError> {
        crate::iceberg::manifest::resolve_file_row_ids(entries, content, cursor)
    }

    pub fn read_snapshot_manifest_at(
        store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
        key: &str,
        manifest: &crate::iceberg::manifest::ManifestListEntry,
        expected_bytes: Option<usize>,
    ) -> exn::Result<Vec<crate::iceberg::manifest::ManifestEntry>, crate::IoError> {
        crate::iceberg::manifest::read_snapshot_manifest_at(store, key, manifest, expected_bytes)
    }
}

pub mod metadata {

    pub fn child_mapping_key(parent: i32, name: &str) -> String {
        crate::iceberg::metadata::child_mapping_key(parent, name)
    }

    pub trait IcebergTableMetadataTestExt {
        fn last_partition_id(&self) -> exn::Result<i32, crate::IoError>;
    }

    impl IcebergTableMetadataTestExt for crate::iceberg::metadata::IcebergTableMetadata {
        fn last_partition_id(&self) -> exn::Result<i32, crate::IoError> {
            self.last_partition_id()
        }
    }
}

pub mod partition {

    pub use crate::iceberg::partition::MICROS_PER_DAY;
    pub use crate::iceberg::partition::transform_value;

    pub fn partition_hash(value: &goose_ir::ScalarValue) -> Option<u32> {
        let literal = crate::iceberg::partition::scalar_to_transform_literal(value)?;
        goose_iceberg_spec::transform::hash(&literal).ok()
    }
}

pub mod reader {
    pub use crate::iceberg::manifest::DataFileEntry;
    pub use crate::iceberg::manifest::ManifestEntry;
    pub use crate::iceberg::metadata::IcebergField;
    pub use crate::iceberg::reader::IcebergAdaptedMorsel;
    pub use crate::iceberg::reader::evolution::FileColumnSource;
    pub use crate::iceberg::reader::goose_file::IcebergGooseMorsel;
    pub use crate::iceberg::reader::test_internal::FileOrigin;
    pub use crate::iceberg::reader::test_internal::ParsedManifest;
    pub use crate::iceberg::reader::test_internal::TrackedFile;

    pub fn pos_delete_applies(delete: &TrackedFile, data: &TrackedFile) -> bool {
        crate::iceberg::reader::pos_delete_applies(delete, data)
    }

    pub fn eq_delete_applies(
        delete: &TrackedFile,
        data: &TrackedFile,
        partition_specs: &std::collections::HashMap<i32, crate::iceberg::metadata::PartitionSpec>,
    ) -> bool {
        crate::iceberg::reader::eq_delete_applies(delete, data, partition_specs)
    }

    pub mod deletes {
        pub use crate::iceberg::reader::deletes::BoundEqualityDelete;
        pub use crate::iceberg::reader::deletes::EqKeyValue;
        pub use crate::iceberg::reader::deletes::EqualityDeleteSet;
        pub use crate::iceberg::reader::deletes::ROW_KEY_READS;
        pub use crate::iceberg::reader::deletes::bind_equality_deletes;
        pub use crate::iceberg::reader::deletes::partition_bucket_key;
    }

    pub mod evolution {
        pub use crate::iceberg::reader::evolution::FileColumnSource;
        pub use crate::iceberg::reader::evolution::absent_column_source;
    }

    pub mod partition {
        pub use crate::iceberg::reader::partition::PartitionPruner;
        pub use crate::iceberg::reader::partition::source_bounds;
        pub use crate::iceberg::reader::partition::truncate_upper;
    }

    pub trait IcebergAdaptedMorselTestExt {
        fn eq_deletes_ref(&self) -> &std::sync::Arc<Vec<deletes::BoundEqualityDelete>>;
        fn eq_deletes_mut(&mut self) -> &mut std::sync::Arc<Vec<deletes::BoundEqualityDelete>>;
    }

    impl IcebergAdaptedMorselTestExt for IcebergAdaptedMorsel {
        fn eq_deletes_ref(&self) -> &std::sync::Arc<Vec<deletes::BoundEqualityDelete>> {
            &self.eq_deletes
        }
        fn eq_deletes_mut(&mut self) -> &mut std::sync::Arc<Vec<deletes::BoundEqualityDelete>> {
            &mut self.eq_deletes
        }
    }

    pub trait IcebergTableSourceTestExt: Sized {
        fn from_stage_scan(
            name: &str,
            schema: goose_ir::Schema,
            scan: crate::stage_scan::IcebergStageScan,
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<Self, crate::IoError>;
        fn open_local_metadata(
            name: String,
            table_dir: std::path::PathBuf,
            metadata: crate::iceberg::metadata::IcebergTableMetadata,
            snapshot_id: Option<i64>,
        ) -> exn::Result<Self, crate::IoError>;
        fn load_manifest_cached(
            &self,
            manifest_idx: usize,
        ) -> exn::Result<std::sync::Arc<ParsedManifest>, crate::IoError>;
        fn build_parsed_manifest(
            &self,
            manifest_idx: usize,
            entries: Vec<crate::iceberg::manifest::ManifestEntry>,
        ) -> exn::Result<std::sync::Arc<ParsedManifest>, crate::IoError>;
        fn can_prune_manifest(
            &self,
            manifest: &crate::iceberg::manifest::ManifestListEntry,
            zone_filters: &[goose_ir::Expr],
        ) -> bool;
        fn manifest_column_stats<'a>(
            &self,
            index: usize,
            files: impl Iterator<Item = &'a crate::iceberg::manifest::DataFileEntry>,
        ) -> Option<goose_ir::ColumnStatistics>;
        fn loaded_manifest_count(&self) -> usize;
        fn loaded_delete_file_count(&self) -> usize;
        fn cached_footer_count(&self) -> usize;
        fn parquet_footer_reads(&self) -> usize;
        fn partition_specs_ref(
            &self,
        ) -> &std::collections::HashMap<i32, crate::iceberg::metadata::PartitionSpec>;
        fn partition_specs_mut(
            &mut self,
        ) -> &mut std::collections::HashMap<i32, crate::iceberg::metadata::PartitionSpec>;
        fn manifest_list_ref(&self) -> &[crate::iceberg::manifest::ManifestListEntry];
        fn manifest_list_mut(&mut self) -> &mut Vec<crate::iceberg::manifest::ManifestListEntry>;
        fn data_manifest_indices_ref(&self) -> &[usize];
        fn delete_manifest_indices_ref(&self) -> &[usize];
        fn delete_manifest_indices_mut(&mut self) -> &mut Vec<usize>;
        fn active_snapshot_summary_ref(&self) -> &goose_iceberg_spec::Summary;
        fn active_snapshot_summary_mut(&mut self) -> &mut goose_iceberg_spec::Summary;
        fn all_data_files_ref(
            &self,
        ) -> &parking_lot::RwLock<Option<Vec<crate::iceberg::manifest::DataFileEntry>>>;
        fn metadata_location_ref(&self) -> Option<&str>;
        fn ice_fields_ref(&self) -> &[crate::iceberg::metadata::IcebergField];
        fn ice_fields_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergField>;
        fn manifest_cache_ref(
            &self,
        ) -> &parking_lot::RwLock<std::collections::HashMap<usize, std::sync::Arc<ParsedManifest>>>;
        fn snapshots_ref(&self) -> &[crate::iceberg::metadata::IcebergSnapshot];
        fn snapshots_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergSnapshot>;
        fn all_schemas_ref(&self) -> &[crate::iceberg::metadata::IcebergSchema];
        fn all_schemas_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergSchema>;
        fn table_dir_ref(&self) -> &std::path::PathBuf;
        fn table_location_ref(&self) -> &str;
        fn schema_ref(&self) -> &goose_ir::Schema;
    }

    impl IcebergTableSourceTestExt for crate::iceberg::reader::IcebergTableSource {
        fn from_stage_scan(
            name: &str,
            schema: goose_ir::Schema,
            scan: crate::stage_scan::IcebergStageScan,
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<Self, crate::IoError> {
            Self::from_stage_scan(name, schema, scan, credentials)
        }
        fn open_local_metadata(
            name: String,
            table_dir: std::path::PathBuf,
            metadata: crate::iceberg::metadata::IcebergTableMetadata,
            snapshot_id: Option<i64>,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_local_metadata(name, table_dir, metadata, snapshot_id)
        }
        fn load_manifest_cached(
            &self,
            manifest_idx: usize,
        ) -> exn::Result<std::sync::Arc<ParsedManifest>, crate::IoError> {
            self.load_manifest_cached(manifest_idx)
        }
        fn build_parsed_manifest(
            &self,
            manifest_idx: usize,
            entries: Vec<crate::iceberg::manifest::ManifestEntry>,
        ) -> exn::Result<std::sync::Arc<ParsedManifest>, crate::IoError> {
            self.build_parsed_manifest(manifest_idx, entries)
        }
        fn can_prune_manifest(
            &self,
            manifest: &crate::iceberg::manifest::ManifestListEntry,
            zone_filters: &[goose_ir::Expr],
        ) -> bool {
            self.can_prune_manifest(manifest, zone_filters)
        }
        fn manifest_column_stats<'a>(
            &self,
            index: usize,
            files: impl Iterator<Item = &'a crate::iceberg::manifest::DataFileEntry>,
        ) -> Option<goose_ir::ColumnStatistics> {
            self.manifest_column_stats(index, files)
        }
        fn loaded_manifest_count(&self) -> usize {
            self.loaded_manifest_count()
        }
        fn loaded_delete_file_count(&self) -> usize {
            self.loaded_delete_file_count()
        }
        fn cached_footer_count(&self) -> usize {
            self.cached_footer_count()
        }
        fn parquet_footer_reads(&self) -> usize {
            self.parquet_footer_reads()
        }
        fn partition_specs_ref(
            &self,
        ) -> &std::collections::HashMap<i32, crate::iceberg::metadata::PartitionSpec> {
            &self.partition_specs
        }
        fn partition_specs_mut(
            &mut self,
        ) -> &mut std::collections::HashMap<i32, crate::iceberg::metadata::PartitionSpec> {
            &mut self.partition_specs
        }
        fn manifest_list_ref(&self) -> &[crate::iceberg::manifest::ManifestListEntry] {
            &self.manifest_list
        }
        fn manifest_list_mut(&mut self) -> &mut Vec<crate::iceberg::manifest::ManifestListEntry> {
            &mut self.manifest_list
        }
        fn data_manifest_indices_ref(&self) -> &[usize] {
            &self.data_manifest_indices
        }
        fn delete_manifest_indices_ref(&self) -> &[usize] {
            &self.delete_manifest_indices
        }
        fn delete_manifest_indices_mut(&mut self) -> &mut Vec<usize> {
            &mut self.delete_manifest_indices
        }
        fn active_snapshot_summary_ref(&self) -> &goose_iceberg_spec::Summary {
            &self.active_snapshot_summary
        }
        fn active_snapshot_summary_mut(&mut self) -> &mut goose_iceberg_spec::Summary {
            &mut self.active_snapshot_summary
        }
        fn all_data_files_ref(
            &self,
        ) -> &parking_lot::RwLock<Option<Vec<crate::iceberg::manifest::DataFileEntry>>> {
            &self.all_data_files
        }
        fn metadata_location_ref(&self) -> Option<&str> {
            self.metadata_location.as_deref()
        }
        fn ice_fields_ref(&self) -> &[crate::iceberg::metadata::IcebergField] {
            &self.ice_fields
        }
        fn ice_fields_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergField> {
            &mut self.ice_fields
        }
        fn manifest_cache_ref(
            &self,
        ) -> &parking_lot::RwLock<std::collections::HashMap<usize, std::sync::Arc<ParsedManifest>>>
        {
            &self.manifest_cache
        }
        fn snapshots_ref(&self) -> &[crate::iceberg::metadata::IcebergSnapshot] {
            &self.snapshots
        }
        fn snapshots_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergSnapshot> {
            &mut self.snapshots
        }
        fn all_schemas_ref(&self) -> &[crate::iceberg::metadata::IcebergSchema] {
            &self.all_schemas
        }
        fn all_schemas_mut(&mut self) -> &mut Vec<crate::iceberg::metadata::IcebergSchema> {
            &mut self.all_schemas
        }
        fn table_dir_ref(&self) -> &std::path::PathBuf {
            &self.table_dir
        }
        fn table_location_ref(&self) -> &str {
            &self.table_location
        }
        fn schema_ref(&self) -> &goose_ir::Schema {
            &self.schema
        }
    }
}

pub mod rest_client {

    pub fn derive_table_prefix(location: &str) -> Option<String> {
        crate::iceberg::rest_client::derive_table_prefix(location)
    }

    pub fn normalize_metadata_location(location: &str) -> exn::Result<String, crate::IoError> {
        crate::iceberg::rest_client::normalize_metadata_location(location)
    }

    pub trait RestCatalogClientTestExt {
        fn resolve_bearer_token<'a>(
            &'a self,
            failed_token: Option<&'a str>,
        ) -> impl Future<Output = exn::Result<(Option<String>, bool), crate::IoError>> + Send + 'a;
    }

    impl RestCatalogClientTestExt for crate::iceberg::rest_client::IcebergRestClient {
        fn resolve_bearer_token<'a>(
            &'a self,
            failed_token: Option<&'a str>,
        ) -> impl Future<Output = exn::Result<(Option<String>, bool), crate::IoError>> + Send + 'a
        {
            self.resolve_bearer_token(failed_token)
        }
    }
}

pub mod writer {
    pub use crate::iceberg::writer::IcebergCommitMode;
    pub use crate::iceberg::writer::IcebergStagedFile;
    pub use crate::iceberg::writer::ParquetFooterStats;
    pub use crate::iceberg::writer::publish::CommitArtifacts;
    pub use crate::iceberg::writer::publish::load_existing_metadata_version;
    pub use crate::iceberg::writer::publish::move_file;
    pub use crate::iceberg::writer::publish::write_metadata_and_hint;
    pub use crate::iceberg::writer::snapshot::compute_partition_summaries;

    pub fn allocate_snapshot_id_with(
        metadata: Option<&crate::iceberg::metadata::IcebergTableMetadata>,
        retry_id: Option<i64>,
        next_id: impl FnMut() -> exn::Result<i64, crate::IoError>,
    ) -> exn::Result<i64, crate::IoError> {
        crate::iceberg::writer::allocate_snapshot_id_with(metadata, retry_id, next_id)
    }

    pub trait ParquetFooterStatsTestExt {
        fn record_count_ref(&self) -> i64;
        fn lower_bounds_ref(&self) -> &std::collections::HashMap<i32, Vec<u8>>;
        fn upper_bounds_ref(&self) -> &std::collections::HashMap<i32, Vec<u8>>;
        fn null_value_counts_ref(&self) -> &std::collections::HashMap<i32, i64>;
    }

    impl ParquetFooterStatsTestExt for ParquetFooterStats {
        fn record_count_ref(&self) -> i64 {
            self.record_count
        }
        fn lower_bounds_ref(&self) -> &std::collections::HashMap<i32, Vec<u8>> {
            &self.lower_bounds
        }
        fn upper_bounds_ref(&self) -> &std::collections::HashMap<i32, Vec<u8>> {
            &self.upper_bounds
        }
        fn null_value_counts_ref(&self) -> &std::collections::HashMap<i32, i64> {
            &self.null_value_counts
        }
    }

    pub mod prepare {
        pub use crate::iceberg::writer::prepare::new_empty_metadata;
    }
    pub mod schema {
        pub use crate::iceberg::writer::schema::build_partition_spec;
        pub use crate::iceberg::writer::schema::evolve_overwrite_partition_spec;
        pub use crate::iceberg::writer::schema::iceberg_schema_for_write;
        pub use crate::iceberg::writer::schema::resolve_iceberg_write_layout_location;
    }
    pub mod stats {
        pub use crate::iceberg::writer::stats::compute_data_file_stats;
        pub use crate::iceberg::writer::stats::goose_file_stats;
        pub use crate::iceberg::writer::stats::validate_precomputed_footer_stats;
    }
}
