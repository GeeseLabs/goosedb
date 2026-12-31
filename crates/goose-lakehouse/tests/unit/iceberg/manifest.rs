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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_iceberg_spec::manifest::raw as spec_raw;
use goose_ir::ScalarValue;
use goose_lakehouse::iceberg::manifest::*;
use goose_lakehouse::iceberg::metadata::IcebergField;
use goose_lakehouse::iceberg::metadata::IcebergSchema;
use goose_lakehouse::iceberg::metadata::PartitionField;
use goose_lakehouse::iceberg::metadata::PartitionSpec;
use goose_lakehouse::test_utils::iceberg::manifest::*;
use goose_lakehouse::test_utils::iceberg::reader::TrackedFile;
use goose_lakehouse::test_utils::iceberg::reader::eq_delete_applies;

use super::test_ocf::*;

#[test]
fn fixed_keys_scope_equality_deletes_under_an_unknown_transform() {
    let spec: PartitionSpec = serde_json::from_value(serde_json::json!({
        "spec-id": 5,
        "fields": [
            {"source-id": 1, "field-id": 1000, "name": "key", "transform": "unknown[2]"}
        ]
    }))
    .unwrap();
    let schema = r#"{"name":"entry","type":"record","fields":[
        {"name":"data_file","type":{"name":"file","type":"record","fields":[
            {"name":"file_path","type":"string"},
            {"name":"content","type":"int"},
            {"name":"partition","type":{"name":"part","type":"record","fields":[
                {"name":"key","field-id":1000,"type":["null",
                    {"type":"fixed","name":"token","size":2},
                    {"type":"array","items":"int"}]}
            ]}}
        ]}}
    ]}"#;
    let specs = HashMap::from([(spec.spec_id, spec)]);
    let spec_bytes = serde_json::to_vec(&specs[&5].fields).unwrap();
    let decode = |content: i32, key_body: &[u8]| {
        let mut body = Vec::new();
        write_avro_bytes(&mut body, b"file.parquet");
        write_varint(&mut body, i64::from(content));
        body.extend_from_slice(key_body);
        let bytes = write_test_ocf(
            schema,
            &[
                ("format-version", b"3"),
                ("partition-spec", spec_bytes.as_slice()),
            ],
            1,
            &body,
        );
        parse_manifest_file_bytes(&bytes, "opaque partition")
    };
    let tracked = |content, byte, sequence_number| {
        let mut key = Vec::new();
        write_varint(&mut key, 1); // union index 1 = fixed(2)
        key.extend_from_slice(&[0, byte]);
        let entry = decode(content, &key).unwrap().pop().unwrap();
        TrackedFile {
            file: entry.data_file,
            spec_id: 5,
            sequence_number,
            legacy_mixed_manifest: false,
        }
    };
    let delete = tracked(2, 1, 2);
    assert_eq!(
        delete.file.partition["key"],
        Some(ScalarValue::Binary(vec![0, 1]))
    );
    assert!(eq_delete_applies(&delete, &tracked(0, 1, 1), &specs));
    assert!(!eq_delete_applies(&delete, &tracked(0, 2, 1), &specs));

    let mut array = Vec::new();
    write_varint(&mut array, 2); // union index 2 = array<int>
    write_varint(&mut array, 1);
    write_varint(&mut array, 1);
    write_varint(&mut array, 0);
    let error = decode(0, &array).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption, "{error}");
}

#[test]
fn partition_avro_names_are_valid_and_distinct_even_when_escapes_collide() {
    let names = [
        "event date_month",
        "event_x20date_month",
        "a-b",
        "1雪",
        "_1_x96EA",
    ];
    let fields: Vec<_> = names
        .iter()
        .enumerate()
        .map(|(i, name)| PartitionField {
            source_id: Some(i as i32 + 1),
            source_ids: None,
            field_id: i as i32 + 1000,
            name: (*name).into(),
            transform: "month".into(),
        })
        .collect();
    let spec = PartitionSpec { spec_id: 0, fields };
    let schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 0,
        schema_type: "struct".into(),
        fields: spec
            .fields
            .iter()
            .map(|f| IcebergField {
                doc: None,
                id: f.source_id.unwrap(),
                name: format!("date_{}", f.source_id.unwrap()),
                required: true,
                ty: "date".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            })
            .collect(),
    };
    let mut data_file = test_data_file();
    for field in &spec.fields {
        data_file.partition.insert(
            field.name.clone(),
            Some(ScalarValue::Int32(field.source_id.unwrap())),
        );
    }
    let entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
        data_file,
    };
    let bytes = write_manifest_file_to_bytes(&schema, Some(&spec), std::slice::from_ref(&entry), 2)
        .unwrap();
    let (header, _) = spec_raw::decode_manifest(&bytes).unwrap();
    assert_eq!(header.partition_field_ids.len(), names.len());
    let mut used = HashSet::new();
    for original in &spec.fields {
        let physical_name = header.partition_field_ids.get(&original.field_id).unwrap();
        assert!(used.insert(physical_name));
        assert!(physical_name.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic()));
        assert!(
            physical_name
                .chars()
                .all(|c| c == '_' || c.is_ascii_alphanumeric())
        );
    }
    assert_eq!(header.partition_field_ids[&1001], "event_x20date_month");
    let logical: Vec<PartitionField> =
        serde_json::from_slice(&header.metadata["partition-spec"]).unwrap();
    assert!(logical.iter().map(|f| f.name.as_str()).eq(names));
    let decoded = parse_manifest_file_bytes(&bytes, "escaped names").unwrap();
    assert_eq!(decoded[0].data_file.partition, entry.data_file.partition);
}

#[test]
fn optional_v1_manifest_list_counts_distinguish_zero_from_missing() {
    let schema = r#"{"name":"legacy","type":"record","fields":[{"name":"manifest_path","type":"string"},{"name":"added_rows_count","type":["null","long"]}]}"#;
    let mut body = Vec::new();
    for count in [None, Some(0_i64), Some(12)] {
        write_avro_bytes(&mut body, b"legacy.avro");
        match count {
            None => write_varint(&mut body, 0),
            Some(n) => {
                write_varint(&mut body, 1);
                write_varint(&mut body, n);
            }
        }
    }
    let bytes = write_test_ocf(schema, &[], 3, &body);
    let entries = parse_manifest_list_bytes(&bytes, "v1 fixture").unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|m| m.added_rows_count)
            .collect::<Vec<_>>(),
        [None, Some(0), Some(12)]
    );
    assert!(entries.iter().all(|m| m.existing_rows_count.is_none()));
}

fn test_data_file() -> DataFileEntry {
    DataFileEntry {
        content: 0,
        file_path: String::new(),
        file_format: "PARQUET".into(),
        partition: Default::default(),
        record_count: 3,
        file_size_in_bytes: 0,
        column_sizes: Default::default(),
        value_counts: Default::default(),
        null_value_counts: Default::default(),
        nan_value_counts: Default::default(),
        lower_bounds: Default::default(),
        upper_bounds: Default::default(),
        split_offsets: vec![],
        equality_ids: vec![],
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
    }
}

#[test]
fn inherited_ids_exclude_deleted_entries_and_skip_already_assigned_files() {
    let data = test_data_file();
    let mut entries =
        [(2, None), (0, Some(3)), (1, None), (0, None)].map(|(status, first_row_id)| {
            ManifestEntry {
                status,
                first_row_id,
                snapshot_id: None,
                sequence_number: None,
                file_sequence_number: None,
                data_file: data.clone(),
            }
        });
    resolve_file_row_ids(&mut entries, 0, Some(42)).unwrap();
    assert_eq!(
        entries.map(|e| e.first_row_id),
        [None, Some(3), Some(42), Some(45)]
    );
}

#[test]
fn a_manifest_list_without_counts_reports_them_as_unstated() {
    let schema = r#"{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"}
        ]
    }"#;
    let mut body = Vec::new();
    write_avro_bytes(&mut body, b"snap-1.avro");
    write_varint(&mut body, 128);
    write_varint(&mut body, 0);
    let bytes = write_test_ocf(schema, &[], 1, &body);
    let dir = std::env::temp_dir().join(format!("goose_v1_list_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("snap-1.avro");
    std::fs::write(&path, bytes).unwrap();
    let entries = read_manifest_list(&path).unwrap();
    assert_eq!(entries.len(), 1);
    let entry = &entries[0];
    assert_eq!(entry.manifest_length, 128);
    assert_eq!(entry.added_files_count, None);
    assert_eq!(entry.existing_files_count, None);
    assert_eq!(entry.deleted_files_count, None);
    check_manifest_entry_count("snap-1.avro", entry, &[]).unwrap();
}

mod manifest_length_tests {
    use std::sync::Arc;

    use goose_io::IoError;
    use goose_lakehouse::iceberg::manifest::*;
    use goose_lakehouse::test_utils::iceberg::manifest::*;

    /// An object store holding one manifest at a fixed length.
    struct FixedStore {
        bytes: bytes::Bytes,
    }

    impl goose_io::ObjectStore for FixedStore {
        fn file_len<'a>(
            &'a self,
            _key: &'a str,
        ) -> goose_io::BoxFuture<'a, exn::Result<u64, IoError>> {
            let len = self.bytes.len() as u64;
            Box::pin(async move { Ok(len) })
        }

        fn get_range<'a>(
            &'a self,
            _key: &'a str,
            start: u64,
            len: usize,
        ) -> goose_io::BoxFuture<'a, exn::Result<bytes::Bytes, IoError>> {
            let bytes = self.bytes.clone();
            Box::pin(async move {
                let start = start as usize;
                let end = (start + len).min(bytes.len());
                if start > bytes.len() {
                    exn::bail!(IoError::transport("out of bounds"));
                }
                Ok(bytes.slice(start..end))
            })
        }
    }

    fn entry(length: i64) -> ManifestListEntry {
        ManifestListEntry {
            manifest_path: "manifest.avro".into(),
            manifest_length: length,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: Some(0),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(0),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            first_row_id: None,
        }
    }

    fn read_with_stored_len(
        stored: usize,
        recorded: usize,
        counts: (i32, i32, i32),
    ) -> exn::Result<Vec<ManifestEntry>, IoError> {
        let mut list_entry = entry(recorded as i64);
        list_entry.added_files_count = Some(counts.0);
        list_entry.existing_files_count = Some(counts.1);
        list_entry.deleted_files_count = Some(counts.2);
        let store: Arc<dyn goose_io::ObjectStore> = Arc::new(FixedStore {
            bytes: bytes::Bytes::from(vec![0u8; stored]),
        });
        read_snapshot_manifest_at(Some(&store), "manifest.avro", &list_entry, Some(recorded))
    }

    #[test]
    fn a_manifest_shorter_than_the_list_records_is_reported() {
        let error = read_with_stored_len(32, 64, (1, 0, 0)).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::DataCorruption,
            "{}",
            error.message
        );
        assert!(
            error.message.contains("manifest list records 64"),
            "{}",
            error.message
        );
    }

    #[test]
    fn a_truncated_manifest_is_reported_against_the_recorded_counts() {
        let mut list_entry = entry(1024);
        list_entry.added_files_count = Some(2);
        let error = check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::DataCorruption,
            "{}",
            error.message
        );
        assert!(
            error
                .message
                .contains("has 0 entries, but manifest list records 2"),
            "{}",
            error.message
        );
        list_entry.added_files_count = Some(0);
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
        list_entry.added_files_count = Some(-1);
        list_entry.existing_files_count = Some(-1);
        list_entry.deleted_files_count = Some(-1);
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
        list_entry.added_files_count = Some(0);
        list_entry.existing_files_count = Some(0);
        list_entry.deleted_files_count = Some(0);
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
    }
}

#[test]
fn day_partition_writes_avro_date_logical_type() {
    let schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 0,
        schema_type: "struct".into(),
        fields: vec![IcebergField {
            doc: None,
            id: 1,
            name: "ts".into(),
            required: false,
            ty: "timestamp".into(),
            initial_default: serde_json::Value::Null,
            write_default: serde_json::Value::Null,
        }],
    };
    let spec = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            source_id: Some(1),
            source_ids: None,
            field_id: 1000,
            name: "ts_day".into(),
            transform: "day".into(),
        }],
    };
    let mut data_file = test_data_file();
    data_file
        .partition
        .insert("ts_day".into(), Some(ScalarValue::Date32(20_123)));
    let entry = ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
        data_file,
    };
    let bytes = write_manifest_file_to_bytes(&schema, Some(&spec), &[entry], 3).unwrap();
    let (header, raw_entries) = spec_raw::decode_manifest(&bytes).unwrap();
    let avro_schema: serde_json::Value =
        serde_json::from_slice(&header.metadata["avro.schema"]).unwrap();
    let r102_fields = avro_schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "data_file")
        .unwrap()["type"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "partition")
        .unwrap()["type"]["fields"]
        .as_array()
        .unwrap();
    assert_eq!(
        r102_fields[0]["type"],
        serde_json::json!(["null", {"type": "int", "logicalType": "date"}])
    );
    assert_eq!(
        raw_entries[0].data_file.partition,
        vec![("ts_day".into(), spec_raw::RawPartitionValue::Date(20_123))]
    );
    let decoded = parse_manifest_file_bytes(&bytes, "day logicalType date").unwrap();
    assert_eq!(
        decoded[0].data_file.partition["ts_day"],
        Some(ScalarValue::Date32(20_123))
    );
}

#[test]
fn timestamp_nanos_encodes_as_avro_long_and_decodes_after_drop_column() {
    let micros = 1_700_000_000_123_456_i64;
    let nanos = micros * 1_000;
    let encoded =
        encode_timestamp_nanos_partition_value(false, &ScalarValue::TimestampMicros(micros))
            .unwrap();
    assert_eq!(encoded, spec_raw::RawPartitionValue::Long(nanos));

    let historical_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 0,
        schema_type: "struct".into(),
        fields: vec![
            IcebergField {
                doc: None,
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 2,
                name: "ts_ns".into(),
                required: false,
                ty: "timestamp_ns".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                doc: None,
                id: 3,
                name: "uid".into(),
                required: false,
                ty: "uuid".into(),
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let post_drop_schema = IcebergSchema {
        identifier_field_ids: Vec::new(),
        schema_id: 1,
        schema_type: "struct".into(),
        fields: vec![historical_schema.fields[0].clone()],
    };
    let spec_fields = vec![
        PartitionField {
            source_id: Some(2),
            source_ids: None,
            field_id: 1000,
            name: "ts_ns".into(),
            transform: "identity".into(),
        },
        PartitionField {
            source_id: Some(3),
            source_ids: None,
            field_id: 1001,
            name: "uid".into(),
            transform: "identity".into(),
        },
    ];
    let uuid_bytes: [u8; 16] = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32,
        0x10,
    ];
    let raw_entry = spec_raw::RawManifestEntry {
        status: 0,
        snapshot_id: Some(1),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: Some(0),
        data_file: spec_raw::RawDataFile {
            content: 0,
            file_path: "data/part.parquet".into(),
            file_format: "PARQUET".into(),
            partition: vec![
                ("ts_ns".into(), encoded),
                (
                    "uid".into(),
                    spec_raw::RawPartitionValue::Fixed(uuid_bytes.to_vec()),
                ),
            ],
            record_count: 1,
            file_size_in_bytes: 128,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    let part_specs = vec![
        spec_raw::RawPartitionFieldSpec {
            avro_name: "ts_ns".into(),
            field_id: 1000,
            avro_type: serde_json::json!({
                "type": "long",
                "logicalType": "timestamp-nanos",
                "adjust-to-utc": false,
            }),
        },
        spec_raw::RawPartitionFieldSpec {
            avro_name: "uid".into(),
            field_id: 1001,
            avro_type: serde_json::json!({
                "type": "fixed",
                "name": "uuid_1001",
                "size": 16,
            }),
        },
    ];
    let user_metadata = [
        ("schema", serde_json::to_string(&post_drop_schema).unwrap()),
        ("schema-id", "1".to_owned()),
        (
            "partition-spec",
            serde_json::to_string(&spec_fields).unwrap(),
        ),
        ("partition-spec-id", "0".to_owned()),
        ("format-version", "3".to_owned()),
        ("content", "data".to_owned()),
    ];
    let bytes = spec_raw::encode_manifest(&[raw_entry], &part_specs, 3, &user_metadata).unwrap();
    let decoded = parse_manifest_file_bytes_with_schemas(
        &bytes,
        "post-drop stored types",
        &[historical_schema, post_drop_schema],
    )
    .unwrap();
    assert_eq!(
        decoded[0].data_file.partition["ts_ns"],
        Some(ScalarValue::TimestampMicros(micros))
    );
    assert_eq!(
        decoded[0].data_file.partition["uid"],
        Some(ScalarValue::Utf8(
            "01234567-89ab-cdef-fedc-ba9876543210".into()
        ))
    );
}
