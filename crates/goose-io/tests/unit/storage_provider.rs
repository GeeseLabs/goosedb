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

use goose_io::SinkRuntime;
use goose_io::WorkerStorageProvider;
use goose_io::credentials::StorageCredentials;
use goose_io::storage_provider::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_vector::COMPRESSED_CHUNK_FLAG;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk_compressed;

#[test]
fn named_iceberg_workers_receive_only_the_table_prefix() {
    let warehouse = "s3://fixture/lake";
    let table = "s3://fixture/lake/sales/events";
    let credentials = StorageCredentials::from_wire_entries(vec![goose_io::WireGrantEntry::new(
        warehouse,
        Vec::new(),
        None,
    )])
    .unwrap();
    let provider = IoStorageProvider::with_credentials(credentials);
    let mut spec = SinkSpec::new(
        table,
        goose_ir::SinkFormat::Iceberg,
        goose_ir::SinkWriteMode::Append,
    );
    spec.options.iceberg_catalog = Some(Box::new(goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: warehouse.into(),
        namespace: vec!["sales".into()],
        name: "events".into(),
        base: None,
    }));
    assert_eq!(
        provider.sink_credentials_wire(&spec).unwrap(),
        vec![goose_io::WireGrantEntry::new(table, Vec::new(), None)]
    );
}

/// Workers overwriting an existing catalog-owned generic table write the next version beside the
/// current one. Initial creates, appends, explicit locations, custom formats, user paths without
/// a catalog UUID suffix, and `_catalog` namespaces stay strictly scoped to their own path.
#[test]
fn generic_table_workers_receive_the_namespace_or_their_own_directory() {
    let warehouse = "s3://fixture/lake";
    let entry = |root: &str| goose_io::WireGrantEntry::new(root, Vec::new(), None);
    let credentials = StorageCredentials::from_wire_entries(vec![entry("s3://fixture")]).unwrap();
    let provider = IoStorageProvider::with_credentials(credentials);
    let managed_base = goose_ir::CasGenericCatalogBase {
        etag: "etag-1".into(),
        table_uuid: "11111111-1111-4111-8111-111111111111".into(),
        format: "parquet".into(),
        properties: std::collections::BTreeMap::from([(
            "goose.catalog.managed_location".into(),
            "true".into(),
        )]),
    };
    let unmanaged_base = goose_ir::CasGenericCatalogBase {
        etag: "etag-1".into(),
        table_uuid: "11111111-1111-4111-8111-111111111111".into(),
        format: "parquet".into(),
        properties: Default::default(),
    };
    let owned_uuid = "s3://fixture/lake/sales/events-11111111-1111-4111-8111-111111111111";
    let owned_versioned =
        "s3://fixture/lake/sales/events-11111111-1111-4111-8111-111111111111-v-run1";
    let nil_uuid = "s3://fixture/lake/sales/events-00000000-0000-0000-0000-000000000000";
    let v1_uuid = "s3://fixture/lake/sales/events-11111111-1111-1111-8111-111111111111";
    let bad_variant_uuid = "s3://fixture/lake/sales/events-11111111-1111-4111-1111-111111111111";
    let catalog_ns_uuid = "s3://fixture/lake/_catalog/events-11111111-1111-4111-8111-111111111111";
    for (label, namespace, format, mode, explicit_location, base, target, granted) in [
        (
            "existing catalog-owned overwrite grants namespace",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            owned_uuid,
            "s3://fixture/lake/sales",
        ),
        (
            "already-versioned catalog-owned overwrite grants namespace",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            owned_versioned,
            "s3://fixture/lake/sales",
        ),
        (
            "UUID-suffixed table without managed_location property stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(unmanaged_base),
            owned_uuid,
            owned_uuid,
        ),
        (
            "nil UUID suffix fails v4 validation and stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            nil_uuid,
            nil_uuid,
        ),
        (
            "non-v4 UUID suffix fails v4 validation and stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            v1_uuid,
            v1_uuid,
        ),
        (
            "non-RFC4122 variant UUID suffix stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            bad_variant_uuid,
            bad_variant_uuid,
        ),
        (
            "initial create with base=None stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            None,
            owned_uuid,
            owned_uuid,
        ),
        (
            "explicit LOCATION stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            true,
            Some(managed_base.clone()),
            owned_uuid,
            owned_uuid,
        ),
        (
            "user directory without catalog UUID stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            "s3://fixture/lake/sales/fixed_export",
            "s3://fixture/lake/sales/fixed_export",
        ),
        (
            "_catalog namespace never widens to _catalog parent",
            vec!["_catalog".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            catalog_ns_uuid,
            catalog_ns_uuid,
        ),
        (
            "append stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Append,
            false,
            Some(managed_base.clone()),
            owned_uuid,
            owned_uuid,
        ),
        (
            "custom format stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Custom("myfmt".into()),
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            owned_uuid,
            owned_uuid,
        ),
        (
            "warehouse path outside namespace stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base.clone()),
            "s3://fixture/lake/imported",
            "s3://fixture/lake/imported",
        ),
        (
            "external path outside warehouse stays scoped to target",
            vec!["sales".into()],
            goose_ir::SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
            false,
            Some(managed_base),
            "s3://fixture/ext/events",
            "s3://fixture/ext/events",
        ),
    ] {
        let mut spec = SinkSpec::new(target, format, mode);
        spec.options.explicit_location = explicit_location;
        spec.options.cas_generic_catalog = Some(Box::new(goose_ir::CasGenericCatalogWrite {
            warehouse: warehouse.into(),
            namespace,
            name: "events".into(),
            base,
            is_dml_write: false,
        }));
        assert_eq!(
            provider.sink_credentials_wire(&spec).unwrap(),
            [entry(granted)],
            "{label}"
        );
    }
}

#[test]
fn wire_credentials_keep_worker_policy_for_shuffle_and_sink() {
    let policy = goose_io::LocationPolicy::confined(Vec::new());
    let provider = IoStorageProvider::with_credentials(
        StorageCredentials::default().with_location_policy(policy),
    );
    let grants = vec![goose_io::WireGrantEntry::new(
        "s3://fixture-bucket",
        Vec::new(),
        None,
    )];
    let target = std::env::temp_dir().join(goose_io::new_run_id());
    let location = target.to_str().unwrap();
    assert_eq!(
        provider
            .open_shuffle_store(location, grants.clone(), None)
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );
    let runtime = provider
        .sink_runtime_with_credentials(grants)
        .unwrap()
        .unwrap();
    let spec = SinkSpec::new(
        location,
        goose_ir::SinkFormat::Parquet,
        goose_ir::SinkWriteMode::Overwrite,
    );
    let staging = runtime.staging_dir_for(location, "fixture-run");
    assert_eq!(
        runtime
            .open_driver_writer(&spec, &Schema::new(Vec::new()), &staging, 1, 0)
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );
    assert!(!target.exists());
    assert!(!staging.exists());
}

#[test]
fn lz4_wire_chunk_compression_roundtrip_and_corruption_bounds() {
    ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let n = 512usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64 % 8)).collect();
    let tags: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "compressible_wire_exchange_payload_segment_{:02}",
                i % 4
            ))
        })
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
        ],
    )
    .unwrap();

    let raw_wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let comp_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
    let header = u32::from_le_bytes(comp_wire[0..4].try_into().unwrap());
    assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
    assert!(
        comp_wire.len() * 2 < raw_wire.len(),
        "expected LZ4 wire chunk < 50% of raw size: comp={}, raw={}",
        comp_wire.len(),
        raw_wire.len()
    );
    let decoded = decode_row_vector_chunk(&comp_wire).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0], batch);

    // Corrupt uncompressed_len above MAX_DECOMPRESSED_CHUNK_BYTES -> DataCorruption.
    let mut zip_bomb = comp_wire.clone();
    let over_cap = (MAX_DECOMPRESSED_CHUNK_BYTES as u32) + 1;
    zip_bomb[4..8].copy_from_slice(&over_cap.to_le_bytes());
    assert_eq!(
        decode_row_vector_chunk(&zip_bomb).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}

#[test]
fn worker_storage_provider_blocks_loopback_http_and_keeps_scratch_spill() {
    let dir = tempfile::tempdir().unwrap();
    let spill_dir = dir.path().join("spill");
    let provider = io_storage_provider_with_spill_dir(Some(spill_dir.clone()));

    // 1. Local scratch spill works cleanly under the tightened worker HTTP policy.
    let sink_rt = provider
        .sink_runtime_with_credentials(Vec::new())
        .unwrap()
        .unwrap();
    let spill_rt = sink_rt.open_spill_runtime().unwrap().unwrap();
    let writer = spill_rt.create_spill_file("worker_policy_test").unwrap();
    writer.finish().unwrap();

    // 2. Ungranted loopback/private HTTP destinations are denied on worker shuffle and sink paths.
    for blocked in [
        "http://127.0.0.1:18080/shuffle",
        "http://localhost:18080/shuffle",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.1/internal",
    ] {
        assert_eq!(
            sink_rt
                .open_shuffle_store(blocked, Vec::new(), None)
                .err()
                .unwrap()
                .code,
            ErrorCode::AccessDenied,
            "expected AccessDenied for worker shuffle URI {blocked}"
        );
    }
}

#[test]
fn compaction_task_debug_redacts_credentials_and_json_roundtrips() {
    use goose_io::iceberg::compact::CompactionGroupTask;
    use goose_io::iceberg::compact::decode_compaction_task_json;
    use goose_io::iceberg::compact::encode_compaction_task_json;

    let secret = "COMPACTION_AWS_SECRET_KEY_VALUE_999";
    let token = "COMPACTION_SESSION_TOKEN_VALUE_888";
    let task = CompactionGroupTask {
        table_dir: std::path::PathBuf::from("/tmp/lake/t"),
        table_location: Some("s3://lake/t".into()),
        base_metadata_location: None,
        storage_credentials: vec![goose_io::WireGrantEntry::new(
            "s3://lake/t",
            vec![
                ("s3.secret-access-key".into(), secret.into()),
                ("s3.session-token".into(), token.into()),
            ],
            Some(1_900_000_000_000),
        )],
        base_snapshot_id: 1,
        group_id: 0,
        partition_spec_id: 0,
        input_file_paths: vec![],
        target_file_size_bytes: 1024 * 1024,
        sort_by: vec![],
        encoder: Default::default(),
        staging_dir: std::path::PathBuf::from("/tmp/stage"),
        run_id: "run-1".into(),
        worker_id: 0,
    };

    let rendered = format!("{task:?}");
    assert!(rendered.contains("s3://lake/t"));
    assert!(!rendered.contains(secret), "leaked secret: {rendered}");
    assert!(!rendered.contains(token), "leaked token: {rendered}");

    let encoded = encode_compaction_task_json(&task).unwrap();
    let decoded = decode_compaction_task_json(&encoded).unwrap();
    assert_eq!(decoded.storage_credentials, task.storage_credentials);
}
