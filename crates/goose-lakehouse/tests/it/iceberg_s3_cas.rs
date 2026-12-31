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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::Ordering;

use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::ViewRepresentation;
use goose_iceberg_spec::manifest;
use goose_io::OpenDalObjectStore;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::run_io;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::CatalogTableTarget;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_lakehouse::iceberg::writer::IcebergCommitResult;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write;
use goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::remote_storage::mock_s3;
use crate::remote_storage::mock_s3::MockS3Server;

const BUCKET: &str = "s3-cas-bucket";

fn s3_credentials(addr: std::net::SocketAddr) -> StorageCredentials {
    StorageCredentials::from_properties(
        format!("s3://{BUCKET}"),
        HashMap::from([
            ("s3.endpoint".into(), format!("http://{addr}")),
            ("s3.access-key-id".into(), "test-ak".into()),
            ("s3.secret-access-key".into(), "test-sk".into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap()
}

fn empty_table_metadata(location: &str, uuid: &str) -> TableMetadata {
    TableMetadata::new(
        3,
        uuid,
        location,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap()
}

fn append_snapshot_to_s3(
    store: &OpenDalObjectStore,
    prior: &TableMetadata,
    snapshot_id: i64,
    attempt: usize,
    extra_summary: &[(&str, &str)],
) -> TableMetadata {
    let location = prior.json()["location"].as_str().unwrap();
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
    let base = format!("{location}/metadata/snap-{snapshot_id}-{attempt}");
    let mut summary = BTreeMap::from([("operation".to_owned(), "append".to_owned())]);
    for (k, v) in extra_summary {
        summary.insert((*k).to_owned(), (*v).to_owned());
    }
    let mut snap = Snapshot {
        snapshot_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 1_700_000_000_000 + snapshot_id,
        manifest_list: format!("{base}.list"),
        summary,
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let data = Entry {
        path: format!("{location}/data/part-{snapshot_id}-{attempt}.parquet"),
        size: 64,
        snapshot: snapshot_id,
        count: 5,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };
    let (m, manifest_bytes) =
        manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [3; 16])
            .unwrap();
    let m_path = m.manifest_path.clone();
    let st = store.clone();
    run_io(async move { st.write_all(&m_path, manifest_bytes).await }).unwrap();
    let mut list = [m];
    manifest::allocate_list(prior, &mut snap, &mut list).unwrap();
    let ml_bytes = manifest::encode_list(&snap, &list, [5; 16]).unwrap();
    let ml_path = snap.manifest_list.clone();
    let st = store.clone();
    run_io(async move { st.write_all(&ml_path, ml_bytes).await }).unwrap();
    prior.with_snapshot(&snap).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_adapter_namespace_table_crud_and_rename_over_mock_s3() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_check = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let creds = s3_credentials(addr);
        let warehouse = format!("s3://{BUCKET}/warehouse");

        // Local warehouses use the same catalog. HTTP requires the REST adapter.
        let dir = tempfile::tempdir().unwrap();
        assert!(
            S3CasCatalogAdapter::open(dir.path().to_str().unwrap(), creds.clone())
                .unwrap()
                .warehouse()
                .starts_with("file://")
        );
        assert_eq!(
            S3CasCatalogAdapter::open("http://127.0.0.1:8080/wh", creds.clone())
                .err()
                .unwrap()
                .code,
            ErrorCode::InvalidSql
        );

        let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();
        let store = OpenDalObjectStore::with_credentials(creds);

        // Namespace CRUD, nesting, and properties CAS updates.
        let ns_root = vec!["analytics".to_owned()];
        let ns_nested = vec!["analytics".to_owned(), "prod".to_owned()];
        catalog
            .create_namespace(&ns_root, BTreeMap::from([("owner".into(), "data".into())]))
            .unwrap();
        catalog
            .create_namespace(&ns_nested, BTreeMap::new())
            .unwrap();
        assert!(catalog.namespace_exists(&ns_root).unwrap());
        assert_eq!(
            catalog.list_all_namespaces().unwrap(),
            vec![ns_root.clone(), ns_nested.clone()]
        );
        catalog
            .update_namespace_properties(
                &ns_root,
                BTreeMap::from([("tier".into(), "gold".into())]),
                &[],
            )
            .unwrap();
        assert_eq!(
            catalog.load_namespace_properties(&ns_root).unwrap()["tier"],
            "gold"
        );
        // Non-empty namespace drop fails closed.
        assert_eq!(
            catalog.drop_namespace(&ns_root).unwrap_err().code,
            ErrorCode::InvalidSql
        );

        // Table CRUD, duplicate create conflict + orphan cleanup, custom snapshot.summary.
        let loc = S3CasCatalogAdapter::default_location(&warehouse, &ns_nested, "orders").unwrap();
        let v1 = empty_table_metadata(&loc, "11111111-1111-4111-8111-111111111111");
        let created = catalog.create_table(&ns_nested, "orders", &v1).unwrap();
        assert_eq!(created.pointer.metadata_version, 1);

        let dup_err = catalog.create_table(&ns_nested, "orders", &v1).unwrap_err();
        assert_eq!(dup_err.code, ErrorCode::CasConflict);
        let meta_prefix = format!(
            "{}/metadata/v",
            loc.strip_prefix(&format!("s3://{BUCKET}/")).unwrap()
        );
        assert_eq!(state_check.keys_with_prefix(&meta_prefix).len(), 1);

        let v2 = append_snapshot_to_s3(
            &store,
            &created.metadata,
            101,
            0,
            &[("custom.batch", "b-01")],
        );
        let committed = catalog
            .commit_table(&ns_nested, "orders", &created.etag, &v2)
            .unwrap();
        assert_eq!(committed.pointer.metadata_version, 2);

        // Stale ETag commit fails with CasConflict and leaves 0 orphan metadata JSONs.
        let stale = append_snapshot_to_s3(&store, &committed.metadata, 102, 0, &[]);
        assert_eq!(
            catalog
                .commit_table(&ns_nested, "orders", &created.etag, &stale)
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );
        assert_eq!(state_check.keys_with_prefix(&meta_prefix).len(), 2);

        let loaded = catalog.load_table(&ns_nested, "orders").unwrap().unwrap();
        assert_eq!(
            loaded.metadata.current().unwrap().summary["custom.batch"],
            "b-01"
        );

        // Rename across namespaces and purge drop.
        catalog
            .rename_table(&ns_nested, "orders", &ns_root, "orders_archived")
            .unwrap();
        assert!(!catalog.table_exists(&ns_nested, "orders").unwrap());
        assert!(catalog.table_exists(&ns_root, "orders_archived").unwrap());
        assert_eq!(
            catalog.list_all_tables().unwrap(),
            vec![(ns_root.clone(), "orders_archived".to_owned())]
        );

        catalog
            .drop_table_with_origin(&ns_root, "orders_archived", true, &WriteOriginWire::Adhoc)
            .unwrap();
        assert_eq!(state_check.keys_with_prefix(&meta_prefix).len(), 0);
        catalog.drop_namespace(&ns_nested).unwrap();
        catalog.drop_namespace(&ns_root).unwrap();
        assert!(catalog.list_all_namespaces().unwrap().is_empty());
        assert!(state_check.if_none_match_requests.load(Ordering::Relaxed) > 0);
        assert!(state_check.if_none_match_conflicts.load(Ordering::Relaxed) >= 1);
        assert!(state_check.if_match_requests.load(Ordering::Relaxed) > 0);
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_cas_adapter_eight_concurrent_writers_zero_lost_writes_over_mock_s3() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let state_check = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let creds = s3_credentials(addr);
        let warehouse = format!("s3://{BUCKET}/race");
        let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();
        let ns = vec!["bench".to_owned()];
        catalog.create_namespace(&ns, BTreeMap::new()).unwrap();
        let loc = S3CasCatalogAdapter::default_location(&warehouse, &ns, "events").unwrap();
        let initial = empty_table_metadata(&loc, "22222222-2222-4222-8222-222222222222");
        catalog.create_table(&ns, "events", &initial).unwrap();

        const WRITERS: usize = 8;
        const COMMITS_PER_WRITER: usize = 2;
        let barrier = Barrier::new(WRITERS);

        std::thread::scope(|s| {
            let mut threads = Vec::with_capacity(WRITERS);
            for worker in 0..WRITERS {
                let catalog = catalog.clone();
                let ns = ns.clone();
                let store = OpenDalObjectStore::with_credentials(creds.clone());
                let barrier = &barrier;
                threads.push(s.spawn(move || {
                    barrier.wait();
                    for step in 0..COMMITS_PER_WRITER {
                        let snap_id = (worker as i64) * 100 + (step as i64) + 1;
                        let mut attempt = 0usize;
                        loop {
                            let loaded = catalog.load_table(&ns, "events").unwrap().unwrap();
                            let next = append_snapshot_to_s3(
                                &store,
                                &loaded.metadata,
                                snap_id,
                                attempt,
                                &[("worker", &worker.to_string())],
                            );
                            match catalog.commit_table(&ns, "events", &loaded.etag, &next) {
                                Ok(_) => break,
                                Err(err) if err.code == ErrorCode::CasConflict => {
                                    attempt += 1;
                                    assert!(attempt < 256, "exceeded CAS retry budget");
                                }
                                Err(err) => panic!("unexpected commit error: {err}"),
                            }
                        }
                    }
                }));
            }
            for t in threads {
                t.join().unwrap();
            }
        });

        let expected_commits = (WRITERS * COMMITS_PER_WRITER) as u64;
        let final_table = catalog.load_table(&ns, "events").unwrap().unwrap();
        assert_eq!(final_table.pointer.metadata_version, 1 + expected_commits);
        assert_eq!(
            final_table.metadata.snapshots().len(),
            WRITERS * COMMITS_PER_WRITER
        );

        let mut seqs = BTreeSet::new();
        for worker in 0..WRITERS {
            for step in 0..COMMITS_PER_WRITER {
                let snap_id = (worker as i64) * 100 + (step as i64) + 1;
                let snap = final_table.metadata.snapshots().get(&snap_id).unwrap();
                assert_eq!(snap.summary["worker"], worker.to_string());
                seqs.insert(snap.sequence_number);
            }
        }
        assert_eq!(
            seqs.into_iter().collect::<Vec<_>>(),
            (1..=expected_commits).collect::<Vec<_>>()
        );

        let meta_prefix = format!(
            "{}/metadata/v",
            loc.strip_prefix(&format!("s3://{BUCKET}/")).unwrap()
        );
        assert_eq!(
            state_check.keys_with_prefix(&meta_prefix).len(),
            (1 + expected_commits) as usize
        );
        assert!(state_check.if_match_requests.load(Ordering::Relaxed) >= expected_commits as usize);
        assert!(state_check.if_match_conflicts.load(Ordering::Relaxed) >= 1);
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

fn view_schema() -> Schema {
    Schema::new(0, vec![Field::new(1, "id", "long", true)])
}

fn create_view_request(sql: &str) -> CreateViewRequest {
    CreateViewRequest::new(
        view_schema(),
        vec![ViewRepresentation::goose_sql(sql)],
        vec!["analytics".into()],
        1_700_000_000_000,
    )
}

fn replace_view_request(sql: &str, expected_etag: &str) -> ReplaceViewRequest {
    ReplaceViewRequest::new(
        view_schema(),
        vec![ViewRepresentation::goose_sql(sql)],
        vec!["analytics".into()],
        1_700_000_000_001,
    )
    .with_expected_etag(expected_etag)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_adapter_view_crud_and_table_name_collisions_over_mock_s3() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;

    tokio::task::spawn_blocking(move || {
        let warehouse = format!("s3://{BUCKET}/views");
        let catalog = S3CasCatalogAdapter::open(&warehouse, s3_credentials(addr)).unwrap();
        let ns = vec!["analytics".to_owned()];
        catalog.create_namespace(&ns, BTreeMap::new()).unwrap();

        let created = catalog
            .create_view(&ns, "recent", create_view_request("SELECT 1 AS id"))
            .unwrap();
        let etag = created.etag.clone().unwrap();
        let loaded = catalog.load_view(&ns, "recent").unwrap().unwrap();
        assert_eq!(loaded.metadata, created.metadata);
        assert_eq!(loaded.etag.as_deref(), Some(etag.as_str()));
        assert!(catalog.view_exists(&ns, "recent").unwrap());
        assert!(catalog.load_view(&ns, "missing").unwrap().is_none());
        assert_eq!(
            catalog
                .create_view(&ns, "recent", create_view_request("SELECT 2 AS id"))
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );

        // A replacement appends a version and keeps the first one.
        let replaced = catalog
            .replace_view(&ns, "recent", replace_view_request("SELECT 2 AS id", &etag))
            .unwrap();
        assert_eq!(replaced.metadata.current_version_id, 2);
        assert_eq!(
            replaced.metadata.version_by_id(1).unwrap().representations,
            [ViewRepresentation::goose_sql("SELECT 1 AS id")]
        );
        assert_eq!(
            replaced.metadata.sql_for_dialect("goose"),
            Some("SELECT 2 AS id")
        );
        assert_eq!(
            catalog
                .replace_view(&ns, "recent", replace_view_request("SELECT 3 AS id", &etag))
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );

        // Tables and views share one set of names.
        let orders = S3CasCatalogAdapter::default_location(&warehouse, &ns, "orders").unwrap();
        catalog
            .create_table(
                &ns,
                "orders",
                &empty_table_metadata(&orders, "33333333-3333-4333-8333-333333333333"),
            )
            .unwrap();
        assert_eq!(
            catalog
                .create_view(&ns, "orders", create_view_request("SELECT 1 AS id"))
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );
        let recent = S3CasCatalogAdapter::default_location(&warehouse, &ns, "recent").unwrap();
        assert_eq!(
            catalog
                .create_table(
                    &ns,
                    "recent",
                    &empty_table_metadata(&recent, "44444444-4444-4444-8444-444444444444"),
                )
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );

        catalog
            .create_view(&ns, "daily", create_view_request("SELECT 3 AS id"))
            .unwrap();
        assert_eq!(catalog.list_views(&ns).unwrap(), ["daily", "recent"]);
        assert_eq!(
            catalog.list_all_views().unwrap(),
            vec![
                (ns.clone(), "daily".to_owned()),
                (ns.clone(), "recent".to_owned())
            ]
        );
        assert_eq!(catalog.list_tables(&ns).unwrap(), ["orders"]);

        catalog.drop_view(&ns, "recent").unwrap();
        assert!(catalog.load_view(&ns, "recent").unwrap().is_none());
        assert_eq!(
            catalog.drop_view(&ns, "recent").unwrap_err().code,
            ErrorCode::TableNotFound
        );
        assert_eq!(catalog.list_views(&ns).unwrap(), ["daily"]);
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_managed_tables_reject_foreign_writers_over_mock_s3() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;

    tokio::task::spawn_blocking(move || {
        let creds = s3_credentials(addr);
        let warehouse = format!("s3://{BUCKET}/managed");
        let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();
        let store = OpenDalObjectStore::with_credentials(creds.clone());
        let ns = vec!["managed".to_owned()];
        let location = S3CasCatalogAdapter::default_location(&warehouse, &ns, "events").unwrap();
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "id",
            goose_ir::DataType::Int64,
            false,
        )]);
        let target = |replace| {
            Some(Box::new(
                catalog
                    .bind_write(&ns, "events", &location, replace)
                    .unwrap(),
            ))
        };
        let squatted = IcebergTableWriter::create_empty_table_with_options(
            &location,
            &schema,
            &[],
            &SinkOptions {
                iceberg_catalog: target(false),
                ..SinkOptions::default().with_table_property(MANAGED_BY_PROPERTY, "postberg")
            },
            false,
            &creds,
        )
        .unwrap_err();
        assert_eq!(squatted.code, ErrorCode::AccessDenied);
        assert!(catalog.load_table(&ns, "events").unwrap().is_none());

        IcebergTableWriter::create_empty_table_with_options(
            &location,
            &schema,
            &[],
            &SinkOptions {
                iceberg_catalog: target(false),
                ..SinkOptions::default()
                    .with_write_origin(WriteOriginWire::Managed("postberg".into()))
                    .with_table_property(MANAGED_BY_PROPERTY, "postberg")
            },
            false,
            &creds,
        )
        .unwrap();
        let created = catalog.load_table(&ns, "events").unwrap().unwrap();
        assert_eq!(
            goose_iceberg_catalog::table_properties(&created.metadata)[MANAGED_BY_PROPERTY],
            "postberg"
        );

        let append = |origin: WriteOriginWire| {
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[],
                SinkWriteMode::Append,
                &SinkOptions {
                    iceberg_catalog: target(true),
                    ..SinkOptions::default().with_write_origin(origin)
                },
                &creds,
            )
        };
        for origin in [
            WriteOriginWire::Adhoc,
            WriteOriginWire::Managed("gooseflow".into()),
        ] {
            let err = append(origin.clone()).unwrap_err();
            assert_eq!(err.code, ErrorCode::AccessDenied);
            assert!(err.message.contains("managed.events"), "{}", err.message);
            assert!(err.message.contains("'postberg'"), "{}", err.message);
            assert!(err.message.contains(origin.label()), "{}", err.message);
        }
        let unchanged = catalog.load_table(&ns, "events").unwrap().unwrap();
        assert_eq!(unchanged.etag, created.etag);

        // The catalog repeats the check for direct commits.
        let next = append_snapshot_to_s3(&store, &created.metadata, 7, 0, &[]);
        let err = catalog
            .commit_table(&ns, "events", &created.etag, &next)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied);
        assert!(err.message.contains("'postberg'"), "{}", err.message);
        assert_eq!(
            catalog.load_table(&ns, "events").unwrap().unwrap().etag,
            created.etag
        );

        // The owner and an override publish through the writer and the catalog.
        let owned = append(WriteOriginWire::Managed("postberg".into())).unwrap();
        let overridden = append(WriteOriginWire::Override).unwrap();
        let current = catalog.load_table(&ns, "events").unwrap().unwrap();
        assert_eq!(current.pointer.metadata_version, 3);
        assert_eq!(
            current.metadata.current().unwrap().snapshot_id,
            overridden.snapshot_id
        );
        assert!(
            current
                .metadata
                .snapshots()
                .contains_key(&owned.snapshot_id)
        );
        assert_eq!(
            goose_iceberg_catalog::table_properties(&current.metadata)[MANAGED_BY_PROPERTY],
            "postberg"
        );
        let err = catalog
            .drop_table_with_origin(&ns, "events", false, &WriteOriginWire::Adhoc)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied);
        assert!(err.message.contains("postberg"));
        catalog
            .drop_table_with_origin(
                &ns,
                "events",
                false,
                &WriteOriginWire::Managed("postberg".into()),
            )
            .unwrap();
        assert!(catalog.load_table(&ns, "events").unwrap().is_none());

        // Direct catalog table/view creation and view replacement also enforce `goose.managed_by`.
        let direct_table_err = catalog
            .create_table(&ns, "direct_squat", &created.metadata)
            .unwrap_err();
        assert_eq!(direct_table_err.code, ErrorCode::AccessDenied);
        assert!(catalog.load_table(&ns, "direct_squat").unwrap().is_none());

        let view_schema =
            goose_lakehouse::iceberg::writer::ir_schema_to_iceberg_spec_schema(&schema).unwrap();
        let mut managed_view_req = goose_lakehouse::iceberg::CreateViewRequest::new(
            view_schema.clone(),
            vec![goose_lakehouse::iceberg::ViewRepresentation::goose_sql(
                "SELECT 1 AS id",
            )],
            ns.clone(),
            1_700_000_000_000,
        );
        managed_view_req
            .properties
            .insert(MANAGED_BY_PROPERTY.into(), "gooseflow".into());
        let adhoc_view_err = catalog
            .create_view(&ns, "managed_v", managed_view_req.clone())
            .unwrap_err();
        assert_eq!(adhoc_view_err.code, ErrorCode::AccessDenied);
        assert!(catalog.load_view(&ns, "managed_v").unwrap().is_none());

        catalog
            .create_view_with_origin(
                &ns,
                "managed_v",
                managed_view_req.clone(),
                &WriteOriginWire::Managed("gooseflow".into()),
            )
            .unwrap();
        catalog
            .create_view_with_origin(
                &ns,
                "override_v",
                managed_view_req,
                &WriteOriginWire::Override,
            )
            .unwrap();

        let unmanaged_view_req = goose_lakehouse::iceberg::CreateViewRequest::new(
            view_schema.clone(),
            vec![goose_lakehouse::iceberg::ViewRepresentation::goose_sql(
                "SELECT 1 AS id",
            )],
            ns.clone(),
            1_700_000_000_000,
        );
        let free_v = catalog
            .create_view(&ns, "free_v", unmanaged_view_req)
            .unwrap();
        let mut hijack_req = goose_lakehouse::iceberg::ReplaceViewRequest::new(
            view_schema,
            vec![goose_lakehouse::iceberg::ViewRepresentation::goose_sql(
                "SELECT 2 AS id",
            )],
            ns.clone(),
            1_700_000_000_001,
        )
        .with_expected_etag(free_v.etag.clone().unwrap());
        hijack_req.properties = Some(std::collections::BTreeMap::from([(
            MANAGED_BY_PROPERTY.to_owned(),
            "gooseflow".to_owned(),
        )]));
        let hijack_err = catalog.replace_view(&ns, "free_v", hijack_req).unwrap_err();
        assert_eq!(hijack_err.code, ErrorCode::AccessDenied);
        assert_eq!(
            catalog.load_view(&ns, "free_v").unwrap().unwrap().etag,
            free_v.etag
        );
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[test]
fn s3_cas_durability_uncertain_maps_to_non_retryable_commit_unknown() {
    use goose_iceberg_catalog::CatalogStoreError;
    use goose_lakehouse::iceberg::s3_cas_catalog::map_cas_error_for_test;

    for (code, expected) in [
        (u32::from(ErrorCode::Overflow.as_u8()), ErrorCode::Overflow),
        (u32::MAX, ErrorCode::Transport),
    ] {
        let store = CatalogStoreError::transport("store rejected request").set_code(code);
        let mapped = map_cas_error_for_test(store);
        assert_eq!(mapped.code, expected);
        assert_eq!(mapped.message, "store rejected request");
    }

    let direct = map_cas_error_for_test(
        CatalogStoreError::transport("connection reset after conditional put").into_uncertain(),
    );
    assert_eq!(direct.code, ErrorCode::CommitUnknown);
    assert!(!direct.code.is_retryable());
    assert_eq!(direct.code.as_str(), "commit_unknown");
    assert_eq!(direct.code.http_status(), 500);

    let wrapped = map_cas_error_for_test(
        CatalogStoreError::transport("response lost")
            .set_code(u32::from(ErrorCode::Transport.as_u8()))
            .into_uncertain()
            .with_context_msg("commit_table failed for snapshot_id=42"),
    );
    assert_eq!(wrapped.code, ErrorCode::CommitUnknown);
    assert!(!wrapped.code.is_retryable());
    assert!(wrapped.message.contains("snapshot_id=42"), "{wrapped:?}");
}

const REBASE_POINTER: &str = "rebase/_catalog/tables/ns/events.json";

/// One catalog table of 64-bit `id` values and the writers that append to it.
struct RebaseTable {
    state: Arc<MockS3Server>,
    creds: StorageCredentials,
    catalog: S3CasCatalogAdapter,
    ns: Vec<String>,
    location: String,
    staging: tempfile::TempDir,
}

impl RebaseTable {
    fn create(state: &Arc<MockS3Server>, addr: std::net::SocketAddr) -> Self {
        let creds = s3_credentials(addr);
        let warehouse = format!("s3://{BUCKET}/rebase");
        let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();
        let ns = vec!["ns".to_owned()];
        let location = S3CasCatalogAdapter::default_location(&warehouse, &ns, "events").unwrap();
        let table = Self {
            state: Arc::clone(state),
            creds,
            catalog,
            ns,
            location,
            staging: tempfile::tempdir().unwrap(),
        };
        table.create_empty();
        table
    }

    fn create_empty(&self) {
        IcebergTableWriter::create_empty_table_with_options(
            &self.location,
            &Self::schema("id"),
            &[],
            &self.bound(false),
            false,
            &self.creds,
        )
        .unwrap();
    }

    fn schema(column: &str) -> goose_ir::Schema {
        goose_ir::Schema::new(vec![goose_ir::Field::new(
            column,
            goose_ir::DataType::Int64,
            false,
        )])
    }

    /// Options of a statement bound to the current revision.
    fn bound(&self, replace: bool) -> SinkOptions {
        SinkOptions {
            iceberg_catalog: Some(Box::new(
                self.catalog
                    .bind_write(&self.ns, "events", &self.location, replace)
                    .unwrap(),
            )),
            ..SinkOptions::default()
        }
    }

    fn stage(&self, schema: &goose_ir::Schema, id: i64) -> IcebergStagedFile {
        let staged_path = self.staging.path().join(format!("{id}.parquet"));
        let column =
            Vector::from_scalars(&goose_ir::DataType::Int64, &[ScalarValue::Int64(id)]).unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
        // A replacement gives a new column the next field ID.
        let field_id = if schema.fields[0].name == "id" { 1 } else { 2 };
        goose_io::write_parquet_file_with_field_ids(&staged_path, schema, &[field_id], &[batch], 8)
            .unwrap();
        IcebergStagedFile {
            bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
            staged_path,
            relative_name: format!("{id}.parquet"),
            partition_values: HashMap::new(),
            rows_written: 1,
            remote_uri: None,
            precomputed_stats: None,
        }
    }

    fn write(
        &self,
        column: &str,
        id: i64,
        mode: SinkWriteMode,
        options: &SinkOptions,
    ) -> exn::Result<IcebergCommitResult, goose_io::IoError> {
        let schema = Self::schema(column);
        let staged = self.stage(&schema, id);
        self.commit(&schema, &staged, mode, options)
    }

    fn commit(
        &self,
        schema: &goose_ir::Schema,
        staged: &IcebergStagedFile,
        mode: SinkWriteMode,
        options: &SinkOptions,
    ) -> exn::Result<IcebergCommitResult, goose_io::IoError> {
        IcebergTableWriter::commit_parquet_files_location_with_options(
            &self.location,
            schema,
            &[],
            std::slice::from_ref(staged),
            mode,
            options,
            &self.creds,
        )
    }

    fn append(&self, id: i64) -> exn::Result<IcebergCommitResult, goose_io::IoError> {
        self.write("id", id, SinkWriteMode::Append, &self.bound(true))
    }

    /// Stops an append of `id` before its pointer update, runs `competitor`, then resumes it.
    fn append_against(
        &self,
        id: i64,
        competitor: impl FnOnce(),
    ) -> exn::Result<IcebergCommitResult, goose_io::IoError> {
        let runtime = tokio::runtime::Handle::current();
        let gate = self.state.pause_next("PUT", REBASE_POINTER);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| self.append(id));
            runtime.block_on(gate.wait());
            competitor();
            gate.release.set();
            writer.join().unwrap()
        })
    }

    fn reject_pointer_updates(&self, count: usize) {
        let rejection = (REBASE_POINTER, Some("412 Precondition Failed"));
        *self.state.put_errors.lock() = vec![rejection; count];
    }

    fn metadata(&self) -> TableMetadata {
        let table = self.catalog.load_table(&self.ns, "events").unwrap();
        table.unwrap().metadata
    }

    fn ids(&self) -> Vec<i64> {
        let table = self.catalog.load_table(&self.ns, "events").unwrap();
        let metadata_location = table.unwrap().pointer.metadata_location;
        let source = IcebergTableSource::open_location(
            "events",
            &metadata_location,
            None,
            self.creds.clone(),
        )
        .unwrap();
        let mut ids = Vec::new();
        for morsel in source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
            .unwrap()
            .0
        {
            for batch in source.read_morsel(&morsel, 64).unwrap() {
                let batch = batch.compact();
                for row in 0..batch.num_rows {
                    let ScalarValue::Int64(id) = batch.column(0).get_scalar(row) else {
                        panic!("expected an id");
                    };
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        ids
    }

    fn table_prefix(&self) -> String {
        format!(
            "{}/",
            self.location
                .strip_prefix(&format!("s3://{BUCKET}/"))
                .expect("s3 bucket prefix")
        )
    }

    /// Checks one linear history of `commits` appends and that no other object remains.
    fn assert_linear_history(&self, commits: usize) {
        let metadata = self.metadata();
        let mut snapshots: Vec<_> = metadata.snapshots().values().collect();
        snapshots.sort_by_key(|snapshot| snapshot.sequence_number);
        assert_eq!(snapshots.len(), commits);
        let mut parent = None;
        for (index, snapshot) in snapshots.into_iter().enumerate() {
            assert_eq!(snapshot.sequence_number, index as u64 + 1);
            assert_eq!(snapshot.parent_snapshot_id, parent);
            parent = Some(snapshot.snapshot_id);
        }
        assert_eq!(metadata.current().map(|s| s.snapshot_id), parent);

        let keys = self.state.keys_with_prefix(&self.table_prefix());
        let count = |suffix: &str| keys.iter().filter(|key| key.ends_with(suffix)).count();
        assert_eq!(count(".metadata.json"), commits + 1, "{keys:?}");
        assert_eq!(count(".parquet"), commits, "{keys:?}");
        // One manifest and one manifest list per append.
        assert_eq!(count(".avro"), 2 * commits, "{keys:?}");
    }
}

async fn with_rebase_table(test: impl FnOnce(&RebaseTable) + Send + 'static) {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    tokio::task::spawn_blocking(move || test(&RebaseTable::create(&state, addr)))
        .await
        .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_cas_concurrent_appends_rebase_and_keep_every_row() {
    with_rebase_table(|table| {
        // A competitor commits between the first attempt's manifests and its pointer update.
        let conflicts_before = table.state.if_match_conflicts.load(Ordering::Relaxed);
        let first = table
            .append_against(1, || {
                table.append(2).unwrap();
            })
            .unwrap();
        assert_eq!(first.sequence_number, 2);
        assert_eq!(
            table.state.if_match_conflicts.load(Ordering::Relaxed) - conflicts_before,
            1
        );
        assert_eq!(table.ids(), [1, 2]);
        table.assert_linear_history(2);

        // A statement bound before another commit starts from the newer revision.
        let stale = table.bound(true);
        table.append(3).unwrap();
        let rebased = table.write("id", 4, SinkWriteMode::Append, &stale).unwrap();
        assert_eq!(rebased.sequence_number, 4);

        // Each append can lose to at most the four commits of the other two writers.
        const WRITERS: i64 = 3;
        const COMMITS: i64 = 2;
        let barrier = Barrier::new(WRITERS as usize);
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for commit in 0..COMMITS {
                        table.append(10 + writer * COMMITS + commit).unwrap();
                    }
                });
            }
        });
        let raced = 10..10 + WRITERS * COMMITS;
        assert_eq!(table.ids(), (1..=4).chain(raced).collect::<Vec<_>>());
        table.assert_linear_history(4 + (WRITERS * COMMITS) as usize);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_conflicts_exhaust_attempts_without_changing_the_table() {
    with_rebase_table(|table| {
        let committed = table.append(1).unwrap();
        let before = table.state.keys_with_prefix("rebase/");
        let pointer = || table.state.objects.read().unwrap()[REBASE_POINTER].clone();
        let pointer_before = pointer();
        let pinned =
            table
                .bound(true)
                .with_expected_version(goose_ir::CommitPrecondition::RequireVersion(
                    committed.snapshot_id,
                ));
        // Only an unpinned append may repeat its pointer update.
        for (mode, options, attempts) in [
            (SinkWriteMode::Append, table.bound(true), 5),
            (SinkWriteMode::Append, pinned, 1),
            (SinkWriteMode::Overwrite, table.bound(true), 1),
        ] {
            table.reject_pointer_updates(attempts + 1);
            let error = table.write("id", 2, mode, &options).unwrap_err();
            assert_eq!(error.code, ErrorCode::CasConflict, "{mode:?}");
            assert_eq!(table.state.put_errors.lock().len(), 1, "{mode:?}");
            table.reject_pointer_updates(0);
            assert_eq!(pointer(), pointer_before, "{mode:?}");
            assert_eq!(table.state.keys_with_prefix("rebase/"), before, "{mode:?}");
        }
        assert_eq!(table.ids(), [1]);
        table.append(2).unwrap();
        assert_eq!(table.ids(), [1, 2]);
        table.assert_linear_history(2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_append_does_not_rebase_onto_a_different_table() {
    with_rebase_table(|table| {
        // A replacement keeps the table UUID but changes the columns.
        let error = table
            .append_against(1, || {
                table
                    .write("other", 2, SinkWriteMode::Overwrite, &table.bound(true))
                    .unwrap();
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict);
        assert!(
            error.message.contains("schema changed"),
            "{}",
            error.message
        );
        assert_eq!(table.ids(), [2]);

        // A new table under the same name has another UUID.
        let drop_table = || {
            table
                .catalog
                .drop_table_with_origin(&table.ns, "events", true, &WriteOriginWire::Adhoc)
                .unwrap();
        };
        drop_table();
        table.create_empty();
        let stale = table.bound(true);
        let error = table
            .append_against(3, || {
                drop_table();
                table.create_empty();
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict);
        let error = table
            .write("id", 4, SinkWriteMode::Append, &stale)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict);
        assert!(table.metadata().snapshots().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_append_recognizes_its_own_commit_and_keeps_published_files() {
    with_rebase_table(|table| {
        // The first pointer update takes effect, but the client repeats it and gets a conflict.
        let landed = table
            .append_against(1, || {
                let current = table.catalog.load_table(&table.ns, "events").unwrap();
                let current = current.unwrap();
                let staged = table
                    .state
                    .keys_with_prefix(&format!("{}metadata/v", table.table_prefix()));
                let next = staged
                    .iter()
                    .map(|key| table.state.objects.read().unwrap()[key].clone())
                    .map(|bytes| TableMetadata::parse(&bytes).unwrap())
                    .find(|metadata| !metadata.snapshots().is_empty())
                    .unwrap();
                table
                    .catalog
                    .commit_table(&table.ns, "events", &current.etag, &next)
                    .unwrap();
            })
            .unwrap();
        assert_eq!(landed.sequence_number, 1);
        assert_eq!(table.metadata().snapshots().len(), 1);
        assert_eq!(table.ids(), [1]);

        // A repeated statement refers to a worker file that the table already holds. It must
        // neither publish the rows twice nor delete the file.
        let schema = RebaseTable::schema("id");
        let mut staged = table.stage(&schema, 2);
        let key = format!("{}data/worker/2.parquet", table.table_prefix());
        table
            .state
            .insert(key.clone(), std::fs::read(&staged.staged_path).unwrap());
        let fields = iceberg_schema_for_write(&schema, &[1]).unwrap();
        staged.precomputed_stats =
            Some(compute_data_file_stats(&staged.staged_path, &schema, &fields).unwrap());
        staged.remote_uri = Some(format!("s3://{BUCKET}/{key}"));
        let statement = table.bound(true);
        let commit = || table.commit(&schema, &staged, SinkWriteMode::Append, &statement);
        commit().unwrap();
        let error = commit().unwrap_err();
        assert!(error.message.contains("live file"), "{error}");
        assert_eq!(table.metadata().snapshots().len(), 2);
        assert_eq!(table.ids(), [1, 2]);
    })
    .await;
}

#[test]
fn directory_catalog_append_rebases_on_stale_binding_and_rejects_spec_change() {
    let warehouse_dir = tempfile::tempdir().unwrap();
    let staging = tempfile::tempdir().unwrap();
    let warehouse = warehouse_dir.path().to_str().unwrap();
    let creds = StorageCredentials::default();
    let catalog = S3CasCatalogAdapter::open(warehouse, creds.clone()).unwrap();
    let ns = vec!["ns".to_owned()];
    let location = S3CasCatalogAdapter::default_location(warehouse, &ns, "events").unwrap();
    let schema = RebaseTable::schema("id");

    let bind = |replace| SinkOptions {
        iceberg_catalog: Some(Box::new(
            catalog
                .bind_write(&ns, "events", &location, replace)
                .unwrap(),
        )),
        ..SinkOptions::default()
    };
    let stage = |value: i64| {
        let path = staging.path().join(format!("{value}.parquet"));
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&goose_ir::DataType::Int64, &[ScalarValue::Int64(value)])
                    .unwrap(),
            ],
        )
        .unwrap();
        goose_io::write_parquet_file_with_field_ids(&path, &schema, &[1], &[batch], 8).unwrap();
        IcebergStagedFile {
            bytes_written: std::fs::metadata(&path).unwrap().len(),
            staged_path: path,
            relative_name: format!("part-{value}.parquet"),
            partition_values: HashMap::new(),
            rows_written: 1,
            remote_uri: None,
            precomputed_stats: None,
        }
    };

    // Create empty table in local directory warehouse.
    IcebergTableWriter::create_empty_table_with_options(
        &location,
        &schema,
        &[],
        &bind(false),
        false,
        &creds,
    )
    .unwrap();

    // Two appends bind to the same initial revision; the second commits after the first advances
    // the local directory pointer and must rebase instead of failing with CasConflict.
    let stale_append = bind(true);
    let fresh_append = bind(true);
    let first = IcebergTableWriter::commit_parquet_files_location_with_options(
        &location,
        &schema,
        &[],
        &[stage(1)],
        SinkWriteMode::Append,
        &fresh_append,
        &creds,
    )
    .unwrap();
    assert_eq!(first.sequence_number, 1);

    let rebased = IcebergTableWriter::commit_parquet_files_location_with_options(
        &location,
        &schema,
        &[],
        &[stage(2)],
        SinkWriteMode::Append,
        &stale_append,
        &creds,
    )
    .unwrap();
    assert_eq!(rebased.sequence_number, 2);

    // Overwrite and expected_snapshot_id against a stale binding must still fail fast.
    let overwrite_err = IcebergTableWriter::commit_parquet_files_location_with_options(
        &location,
        &schema,
        &[],
        &[stage(3)],
        SinkWriteMode::Overwrite,
        &stale_append,
        &creds,
    )
    .unwrap_err();
    assert_eq!(overwrite_err.code, ErrorCode::CasConflict);

    let pinned_err =
        IcebergTableWriter::commit_parquet_files_location_with_options(
            &location,
            &schema,
            &[],
            &[stage(4)],
            SinkWriteMode::Append,
            &stale_append.clone().with_expected_version(
                goose_ir::CommitPrecondition::RequireVersion(first.snapshot_id),
            ),
            &creds,
        )
        .unwrap_err();
    assert_eq!(pinned_err.code, ErrorCode::CasConflict);

    // Changing the partition spec must prevent a stale append from rebasing.
    let before_spec_change = bind(true);
    let mut part_stage = stage(5);
    part_stage.partition_values = HashMap::from([("id".to_owned(), Some(ScalarValue::Int64(5)))]);
    IcebergTableWriter::commit_parquet_files_location_with_options(
        &location,
        &schema,
        &["id".to_owned()],
        &[part_stage],
        SinkWriteMode::Overwrite,
        &bind(true),
        &creds,
    )
    .unwrap();
    let spec_err = IcebergTableWriter::commit_parquet_files_location_with_options(
        &location,
        &schema,
        &[],
        &[stage(6)],
        SinkWriteMode::Append,
        &before_spec_change,
        &creds,
    )
    .unwrap_err();
    assert_eq!(spec_err.code, ErrorCode::CasConflict);
    assert!(
        spec_err.message.contains("partition spec changed"),
        "{}",
        spec_err.message
    );

    // Verify table state has only row 5 from the overwrite (no orphan rows).
    let loaded = catalog.load_table(&ns, "events").unwrap().unwrap();
    let source =
        IcebergTableSource::open_location("events", &loaded.pointer.metadata_location, None, creds)
            .unwrap();
    let mut ids = Vec::new();
    for morsel in source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap()
        .0
    {
        for batch in source.read_morsel(&morsel, 64).unwrap() {
            let batch = batch.compact();
            for row in 0..batch.num_rows {
                if let ScalarValue::Int64(v) = batch.column(0).get_scalar(row) {
                    ids.push(v);
                }
            }
        }
    }
    assert_eq!(ids, [5]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_fast_paths_exists_commit_from_loaded_and_delete_many() {
    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let metrics = Arc::clone(&state);

    tokio::task::spawn_blocking(move || {
        let creds = s3_credentials(addr);
        let warehouse = format!("s3://{BUCKET}/warehouse-fast");
        let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();
        let store = OpenDalObjectStore::with_credentials(creds);
        let ns = vec!["perf".to_owned()];
        catalog.create_namespace(&ns, BTreeMap::new()).unwrap();

        let location = S3CasCatalogAdapter::default_location(&warehouse, &ns, "events").unwrap();
        let initial = empty_table_metadata(&location, "22222222-3333-4444-8555-666666666666");
        catalog.create_table(&ns, "events", &initial).unwrap();

        // 1. Existence checks use HEAD (`stat`) with zero GET requests.
        let gets_before = metrics.get_requests.load(Ordering::Relaxed);
        let heads_before = metrics.head_requests.load(Ordering::Relaxed);
        assert!(catalog.namespace_exists(&ns).unwrap());
        assert!(catalog.table_exists(&ns, "events").unwrap());
        assert!(!catalog.view_exists(&ns, "events").unwrap());
        assert_eq!(
            metrics.get_requests.load(Ordering::Relaxed) - gets_before,
            0,
            "exists() must use HEAD/stat without GET body transfers"
        );
        assert!(
            metrics.head_requests.load(Ordering::Relaxed) - heads_before >= 2,
            "expected HEAD requests for existing namespace and table"
        );

        // 2. 15 cumulative append commits via `commit_table_from_loaded_with_origin` stay O(1).
        let mut loaded = catalog.load_table(&ns, "events").unwrap().unwrap();
        let mut prior_manifests = Vec::new();
        let mut gets_per_commit = Vec::with_capacity(15);
        let mut heads_per_commit = Vec::with_capacity(15);
        for snap_id in 1..=15_i64 {
            let seq = loaded.metadata.json()["last-sequence-number"]
                .as_u64()
                .unwrap()
                + 1;
            let base = format!("{location}/metadata/snap-{snap_id}");
            let mut snap = Snapshot {
                snapshot_id: snap_id,
                parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
                sequence_number: seq,
                timestamp_ms: 1_700_000_000_000 + snap_id,
                manifest_list: format!("{base}.list"),
                summary: BTreeMap::from([("operation".to_owned(), "append".to_owned())]),
                schema_id: Some(0),
                first_row_id: None,
                added_rows: None,
            };
            let data = Entry {
                path: format!("{location}/data/part-{snap_id}.parquet"),
                size: 64,
                snapshot: snap_id,
                count: 1,
                sequence: seq,
                file_sequence: seq,
                ..Entry::default()
            };
            let (m, manifest_bytes) = manifest::encode_manifest(
                &loaded.metadata,
                &snap,
                format!("{base}.avro"),
                &[data],
                &[],
                [7; 16],
            )
            .unwrap();
            let m_path = m.manifest_path.clone();
            let st = store.clone();
            run_io(async move { st.write_all(&m_path, manifest_bytes).await }).unwrap();

            let mut list = prior_manifests.clone();
            list.push(m);
            manifest::allocate_list(&loaded.metadata, &mut snap, &mut list).unwrap();
            let ml_bytes = manifest::encode_list(&snap, &list, [9; 16]).unwrap();
            let ml_path = snap.manifest_list.clone();
            let st = store.clone();
            run_io(async move { st.write_all(&ml_path, ml_bytes).await }).unwrap();
            prior_manifests = list;
            let next = loaded.metadata.with_snapshot(&snap).unwrap();

            let gets_before = metrics.get_requests.load(Ordering::Relaxed);
            let heads_before = metrics.head_requests.load(Ordering::Relaxed);
            loaded = catalog
                .commit_table_from_loaded_with_origin(
                    &ns,
                    "events",
                    &loaded,
                    &next,
                    &WriteOriginWire::Adhoc,
                )
                .unwrap();
            gets_per_commit.push(metrics.get_requests.load(Ordering::Relaxed) - gets_before);
            heads_per_commit.push(metrics.head_requests.load(Ordering::Relaxed) - heads_before);
        }

        // Commit #15 runs Tier-2b O(M_cur + ΔM) validation (parent list + new list + 15 live
        // manifests = 17 GETs, 0 HEADs), checking live path uniqueness across M_cur without
        // re-loading pointer/metadata or walking O(S·M) historical snapshots.
        assert_eq!(
            *gets_per_commit.last().unwrap(),
            17,
            "expected exactly 17 GETs on commit #15 (2 lists + 15 live manifests), \
             got gets={gets_per_commit:?}"
        );
        assert_eq!(
            *heads_per_commit.last().unwrap(),
            0,
            "expected 0 HEADs on commit_table_from_loaded, got heads={heads_per_commit:?}"
        );
        assert_eq!(gets_per_commit[4], 7);
        assert_eq!(gets_per_commit[14], 17);

        // 3. DROP TABLE with purge exercises `OpenDalCasStore::delete_many`.
        catalog.drop_table(&ns, "events", true).unwrap();
        assert!(!catalog.table_exists(&ns, "events").unwrap());
        let remaining: Vec<String> = metrics
            .objects
            .read()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with("warehouse-fast/perf/events/"))
            .cloned()
            .collect();
        assert!(
            remaining.is_empty(),
            "expected purged table objects to be deleted, remaining={remaining:?}"
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FaultyS3Mode {
    IgnoreIfMatch,
    IgnoreIfNoneMatch,
    NotImplementedIfMatch,
    AuthDeniedOnce,
}

struct FaultyS3Gateway {
    mode: FaultyS3Mode,
    objects: parking_lot::RwLock<HashMap<String, Vec<u8>>>,
    put_requests: std::sync::atomic::AtomicUsize,
    delete_requests: std::sync::atomic::AtomicUsize,
    injected_once: std::sync::atomic::AtomicBool,
}

impl FaultyS3Gateway {
    fn new(mode: FaultyS3Mode) -> Arc<Self> {
        Arc::new(Self {
            mode,
            objects: parking_lot::RwLock::new(HashMap::new()),
            put_requests: std::sync::atomic::AtomicUsize::new(0),
            delete_requests: std::sync::atomic::AtomicUsize::new(0),
            injected_once: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn etag(bytes: &[u8]) -> String {
        format!("\"{}\"", &blake3::hash(bytes).to_hex()[..16])
    }
}

async fn start_faulty_s3_gateway(
    state: Arc<FaultyS3Gateway>,
    bucket: &'static str,
) -> (
    std::net::SocketAddr,
    asyncband::shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::AsyncReadExt as _;
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, guard) = asyncband::shutdown::new();
    let rx = guard.watch();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.shutdown_requested() => break,
                Ok((mut sock, _)) = listener.accept() => {
                    let st = Arc::clone(&state);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(8192);
                        let mut tmp = [0u8; 4096];
                        loop {
                            let header_end = loop {
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    break pos;
                                }
                                match sock.read(&mut tmp).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                }
                            };
                            let hdr = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                            let mut lines = hdr.split("\r\n");
                            let Some(req_line) = lines.next() else { return };
                            let mut parts = req_line.split_whitespace();
                            let method = parts.next().unwrap_or("").to_ascii_uppercase();
                            let target = parts.next().unwrap_or("/").to_owned();
                            let mut headers = HashMap::new();
                            for line in lines {
                                if let Some((k, v)) = line.split_once(':') {
                                    headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                                }
                            }
                            let content_len = headers
                                .get("content-length")
                                .and_then(|v| v.parse::<usize>().ok())
                                .unwrap_or(0);
                            let body_start = header_end + 4;
                            while buf.len() < body_start + content_len {
                                match sock.read(&mut tmp).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                }
                            }
                            let body = buf[body_start..body_start + content_len].to_vec();
                            buf.drain(..body_start + content_len);

                            let (path_only, query) = match target.split_once('?') {
                                Some((p, q)) => (p, Some(q)),
                                None => (target.as_str(), None),
                            };
                            let trimmed = path_only.trim_start_matches('/');
                            let (req_bucket, raw_key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
                            let obj_key = goose_io::percent::decode_lossy(raw_key);
                            if req_bucket != bucket {
                                let _ = sock.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n").await;
                                continue;
                            }

                            if method == "PUT" {
                                st.put_requests.fetch_add(1, Ordering::Relaxed);
                                if st.mode == FaultyS3Mode::AuthDeniedOnce
                                    && !st.injected_once.swap(true, Ordering::AcqRel)
                                {
                                    let xml = "<Error><Code>AccessDenied</Code></Error>";
                                    let resp = format!(
                                        "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                                        xml.len()
                                    );
                                    let _ = sock.write_all(resp.as_bytes()).await;
                                    return;
                                }
                                let if_none_match = headers
                                    .get("if-none-match")
                                    .is_some_and(|v| v.trim() == "*");
                                let if_match = headers.get("if-match").map(|v| v.trim().to_owned());
                                if st.mode == FaultyS3Mode::NotImplementedIfMatch
                                    && if_match.is_some()
                                {
                                    let xml = "<Error><Code>NotImplemented</Code></Error>";
                                    let resp = format!(
                                        "HTTP/1.1 501 Not Implemented\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                                        xml.len()
                                    );
                                    if sock.write_all(resp.as_bytes()).await.is_err() {
                                        return;
                                    }
                                    continue;
                                }
                                let conflict = {
                                    let mut objs = st.objects.write();
                                    let exists = objs.contains_key(&obj_key);
                                    if if_none_match
                                        && exists
                                        && st.mode != FaultyS3Mode::IgnoreIfNoneMatch
                                    {
                                        true
                                    } else if let Some(expected_etag) = if_match.as_deref()
                                        && st.mode != FaultyS3Mode::IgnoreIfMatch
                                    {
                                        let matched = objs
                                            .get(&obj_key)
                                            .is_some_and(|cur| FaultyS3Gateway::etag(cur) == expected_etag);
                                        if matched {
                                            objs.insert(obj_key.clone(), body.clone());
                                            false
                                        } else {
                                            true
                                        }
                                    } else {
                                        objs.insert(obj_key.clone(), body.clone());
                                        false
                                    }
                                };
                                let resp = if conflict {
                                    let xml = "<Error><Code>PreconditionFailed</Code></Error>";
                                    format!(
                                        "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                                        xml.len()
                                    )
                                } else {
                                    let etag = FaultyS3Gateway::etag(&body);
                                    format!("HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: 0\r\n\r\n")
                                };
                                if sock.write_all(resp.as_bytes()).await.is_err() {
                                    return;
                                }
                                continue;
                            }

                            if method == "DELETE" {
                                st.delete_requests.fetch_add(1, Ordering::Relaxed);
                                st.objects.write().remove(&obj_key);
                                if sock
                                    .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                continue;
                            }

                            if method == "GET" && query.is_some_and(|q| q.contains("list-type=2")) {
                                let xml = format!(
                                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                                     <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                                     <Name>{bucket}</Name><Prefix></Prefix><IsTruncated>false</IsTruncated>\
                                     </ListBucketResult>"
                                );
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                                    xml.len()
                                );
                                if sock.write_all(resp.as_bytes()).await.is_err() {
                                    return;
                                }
                                continue;
                            }

                            let existing = st.objects.read().get(&obj_key).cloned();
                            let resp = if let Some(data) = existing {
                                let etag = FaultyS3Gateway::etag(&data);
                                if method == "HEAD" {
                                    format!(
                                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\n\r\n",
                                        data.len()
                                    )
                                } else {
                                    let mut hdr = format!(
                                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\n\r\n",
                                        data.len()
                                    )
                                    .into_bytes();
                                    hdr.extend_from_slice(&data);
                                    if sock.write_all(&hdr).await.is_err() {
                                        return;
                                    }
                                    continue;
                                }
                            } else {
                                let xml = "<Error><Code>NoSuchKey</Code></Error>";
                                format!(
                                    "HTTP/1.1 404 Not Found\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                                    xml.len()
                                )
                            };
                            if sock.write_all(resp.as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        }
    });
    (addr, shutdown, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_conditional_write_probe_rejects_broken_gateways_and_caches_compliant_stores() {
    // 1. Broken S3 gateway that silently ignores If-Match -> rejected, probe key cleaned up, cached
    //    refusal avoids extra probe PUTs, and read-only calls still never probe.
    {
        let gw = FaultyS3Gateway::new(FaultyS3Mode::IgnoreIfMatch);
        let (addr, shutdown, handle) = start_faulty_s3_gateway(Arc::clone(&gw), BUCKET).await;
        let gw_check = Arc::clone(&gw);
        tokio::task::spawn_blocking(move || {
            let creds = s3_credentials(addr);
            let warehouse = format!("s3://{BUCKET}/broken-if-match");
            let catalog = S3CasCatalogAdapter::open(&warehouse, creds.clone()).unwrap();

            // Read-only catalog queries never run write probes.
            assert!(catalog.list_namespaces(None).unwrap().is_empty());
            assert_eq!(gw_check.put_requests.load(Ordering::Relaxed), 0);

            // First writable mutation triggers the probe and rejects the broken gateway.
            let err = catalog
                .create_namespace(&["prod".into()], BTreeMap::new())
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
            assert!(
                err.message.contains("If-Match"),
                "error must explain If-Match failure: {err}"
            );
            assert!(
                gw_check.objects.read().is_empty(),
                "temporary probe object must be deleted even when probe fails"
            );
            assert_eq!(gw_check.delete_requests.load(Ordering::Relaxed), 1);

            // Cached refusal avoids redundant probe PUTs on subsequent write attempts.
            let puts_after_first = gw_check.put_requests.load(Ordering::Relaxed);
            let store = OpenDalObjectStore::with_credentials(creds);
            let second_err =
                run_io(async move { store.verify_s3_conditional_write_support(&warehouse).await })
                    .unwrap_err();
            assert_eq!(second_err.code, ErrorCode::InvalidSql);
            assert_eq!(
                gw_check.put_requests.load(Ordering::Relaxed),
                puts_after_first
            );
        })
        .await
        .unwrap();
        shutdown.request_shutdown();
        let _ = handle.await;
    }

    // 2. Broken gateway ignoring If-None-Match: * and gateway returning 501 NotImplemented on
    //    If-Match -> both rejected and leave zero probe objects behind.
    for (mode, expected_substr) in [
        (FaultyS3Mode::IgnoreIfNoneMatch, "If-None-Match"),
        (FaultyS3Mode::NotImplementedIfMatch, ""),
    ] {
        let gw = FaultyS3Gateway::new(mode);
        let (addr, shutdown, handle) = start_faulty_s3_gateway(Arc::clone(&gw), BUCKET).await;
        let gw_check = Arc::clone(&gw);
        tokio::task::spawn_blocking(move || {
            let creds = s3_credentials(addr);
            let warehouse = format!("s3://{BUCKET}/broken-mode");
            let catalog = S3CasCatalogAdapter::open(&warehouse, creds).unwrap();
            let err = catalog
                .create_namespace(&["prod".into()], BTreeMap::new())
                .unwrap_err();
            if !expected_substr.is_empty() {
                assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
                assert!(err.message.contains(expected_substr), "{err}");
            }
            assert!(
                gw_check.objects.read().is_empty(),
                "probe key must be cleaned up on rejection"
            );
        })
        .await
        .unwrap();
        shutdown.request_shutdown();
        let _ = handle.await;
    }

    // 3. Transient/auth failure is never cached; subsequent compliant probe succeeds, caches
    //    (endpoint, bucket, catalog_root), and isolates distinct catalog roots.
    {
        let gw = FaultyS3Gateway::new(FaultyS3Mode::AuthDeniedOnce);
        let (addr, shutdown, handle) = start_faulty_s3_gateway(Arc::clone(&gw), BUCKET).await;
        let gw_check = Arc::clone(&gw);
        tokio::task::spawn_blocking(move || {
            let creds = s3_credentials(addr);
            let wh_a = format!("s3://{BUCKET}/wh-a");
            let wh_b = format!("s3://{BUCKET}/wh-b");
            let store = OpenDalObjectStore::with_credentials(creds);

            // First call hits transient 403 and fails without poisoning the cache.
            let st = store.clone();
            let root_a = wh_a.clone();
            let first_err =
                run_io(async move { st.verify_s3_conditional_write_support(&root_a).await })
                    .unwrap_err();
            assert_eq!(first_err.code, ErrorCode::AuthRequired, "{first_err}");

            // Retry succeeds cleanly and caches `wh-a`.
            let st = store.clone();
            let root_a = wh_a.clone();
            run_io(async move { st.verify_s3_conditional_write_support(&root_a).await }).unwrap();
            assert!(
                gw_check.objects.read().is_empty(),
                "probe object must be removed on success"
            );

            // Repeat probe on wh-a (with trailing slash) hits the in-process cache with zero extra
            // PUT/DELETE calls.
            let puts_before = gw_check.put_requests.load(Ordering::Relaxed);
            let deletes_before = gw_check.delete_requests.load(Ordering::Relaxed);
            let st = store.clone();
            let root_a = format!("{wh_a}/");
            run_io(async move { st.verify_s3_conditional_write_support(&root_a).await }).unwrap();
            assert_eq!(gw_check.put_requests.load(Ordering::Relaxed), puts_before);
            assert_eq!(
                gw_check.delete_requests.load(Ordering::Relaxed),
                deletes_before
            );

            // Distinct catalog_root (`wh-b`) executes its own probe cleanly.
            let st = store.clone();
            let root_b = wh_b.clone();
            run_io(async move { st.verify_s3_conditional_write_support(&root_b).await }).unwrap();
            assert!(gw_check.put_requests.load(Ordering::Relaxed) > puts_before);
            assert!(gw_check.delete_requests.load(Ordering::Relaxed) > deletes_before);
            assert!(gw_check.objects.read().is_empty());
        })
        .await
        .unwrap();
        shutdown.request_shutdown();
        let _ = handle.await;
    }

    // 4. Real pinned `s1` S3 server passes the active conditional-write probe cleanly.
    {
        let root = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let config = s1::Config {
            bucket: BUCKET.into(),
            root: root.path().to_path_buf(),
            faults: s1::ReadFaults::default(),
            min_part_size: 0,
        };
        let stats = Arc::new(s1::Stats::new());
        let s1_handle = tokio::spawn(s1::serve(config, listener, Arc::clone(&stats)));
        tokio::task::spawn_blocking(move || {
            let creds = s3_credentials(addr);
            let warehouse = format!("s3://{BUCKET}/s1-wh");
            let catalog = S3CasCatalogAdapter::open(&warehouse, creds).unwrap();
            catalog
                .create_namespace(&["s1_ns".into()], BTreeMap::new())
                .unwrap();
            assert!(catalog.namespace_exists(&["s1_ns".into()]).unwrap());
            assert!(
                !root
                    .path()
                    .join("s1-wh/_catalog")
                    .read_dir()
                    .unwrap()
                    .filter_map(Result::ok)
                    .any(|e| e
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".goose_cas_probe_")),
                "s1 must not retain temporary probe files"
            );
        })
        .await
        .unwrap();
        s1_handle.abort();
    }
}

/// The manifests of a commit are deleted only when the catalog proves that nothing refers to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cas_creations_delete_manifests_only_after_a_proven_failure() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fault {
        /// The pointer write succeeds, but the check that follows it does not.
        Landed,
        /// The pointer write gets no usable answer.
        Unanswered,
        /// The catalog fails before the pointer write.
        NotSent,
    }
    with_rebase_table(|table| {
        table.append(1).unwrap();
        let runtime = tokio::runtime::Handle::current();
        let source = CatalogTableTarget::S3Cas(S3CasTableTarget {
            warehouse: format!("s3://{BUCKET}/rebase"),
            namespace: table.ns.clone(),
            name: "events".into(),
        });
        let mut destination = 0;
        for clone in [false, true] {
            for fault in [Fault::Landed, Fault::Unanswered, Fault::NotSent] {
                destination += 1;
                let name = format!("copy{destination}");
                let location = format!("s3://{BUCKET}/rebase/ns/{name}");
                let prefix = format!("rebase/ns/{name}/");
                let bound = table
                    .catalog
                    .bind_write(&table.ns, &name, &location, false)
                    .unwrap();
                let schema = RebaseTable::schema("id");
                let staged = table.stage(&schema, 2);
                let create = || {
                    if clone {
                        return goose_lakehouse::iceberg::clone_iceberg_table(
                            &table.location,
                            Some(source.clone()),
                            &table.creds,
                            &location,
                            &table.creds,
                            goose_lakehouse::iceberg::IcebergCloneRequest {
                                target_catalog: Some(bound.clone()),
                                ..Default::default()
                            },
                        )
                        .map(drop);
                    }
                    IcebergTableWriter::commit_parquet_files_location_with_options(
                        &location,
                        &schema,
                        &[],
                        std::slice::from_ref(&staged),
                        SinkWriteMode::Append,
                        &SinkOptions {
                            iceberg_catalog: Some(Box::new(bound.clone())),
                            ..SinkOptions::default()
                        },
                        &table.creds,
                    )
                    .map(drop)
                };
                let pointer = format!("rebase/_catalog/tables/ns/{name}.json");
                let gate = match fault {
                    Fault::NotSent => table.state.pause_next("PUT", format!("{prefix}metadata/")),
                    _ => table.state.pause_next("PUT", &pointer),
                };
                let result = std::thread::scope(|scope| {
                    let writer = scope.spawn(create);
                    runtime.block_on(gate.wait());
                    if fault == Fault::Unanswered {
                        let suffix: &'static str = pointer.clone().leak();
                        table
                            .state
                            .put_errors
                            .lock()
                            .push((suffix, Some("403 Forbidden")));
                    } else {
                        let suffix: &'static str = format!("views/ns/{name}.json").leak();
                        table
                            .state
                            .head_errors
                            .lock()
                            .push((suffix, "403 Forbidden"));
                    }
                    gate.release.set();
                    writer.join().unwrap()
                });
                assert!(
                    table.state.put_errors.lock().is_empty(),
                    "{clone} {fault:?}"
                );
                assert!(
                    table.state.head_errors.lock().is_empty(),
                    "{clone} {fault:?}"
                );
                let kept = table.state.keys_with_prefix(&prefix);
                let manifests = kept.iter().filter(|key| key.ends_with(".avro")).count();
                match fault {
                    Fault::Landed => {
                        result.unwrap();
                        assert!(manifests > 0, "{clone}: {kept:?}");
                        let loaded = table.catalog.load_table(&table.ns, &name).unwrap();
                        assert_eq!(loaded.unwrap().metadata.snapshots().len(), 1);
                    }
                    Fault::Unanswered => {
                        let error = result.unwrap_err();
                        assert_eq!(error.code, ErrorCode::CommitUnknown, "{clone}: {error}");
                        assert!(manifests > 0, "{clone}: {kept:?}");
                    }
                    Fault::NotSent => {
                        let error = result.unwrap_err();
                        assert_eq!(error.code, ErrorCode::AuthRequired, "{clone}: {error}");
                        assert_eq!(kept, Vec::<String>::new(), "{clone}");
                    }
                }
            }
        }
    })
    .await;
}

/// Errors keep the code and message of the request that failed, also through catalog calls that
/// flatten them to text and while other requests fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_cas_errors_keep_their_own_code_and_message() {
    with_rebase_table(|table| {
        let clean = |error: &goose_io::IoError| {
            assert!(!error.message.contains(char::is_control), "{error:?}");
            assert!(!error.message.contains("goose-io-error"), "{error:?}");
        };
        // Two callers fail at the same time for different reasons.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..32 {
                    let denied = ("denied/_namespace.json", "403 Forbidden");
                    table.state.head_errors.lock().push(denied);
                    let error = table
                        .catalog
                        .namespace_exists(&["denied".to_owned()])
                        .unwrap_err();
                    assert_eq!(error.code, ErrorCode::AuthRequired, "{error}");
                    clean(&error);
                }
            });
            scope.spawn(|| {
                for _ in 0..32 {
                    let missing = table.catalog.drop_table(&table.ns, "missing", false);
                    let error = missing.unwrap_err();
                    assert_eq!(error.code, ErrorCode::TableNotFound, "{error}");
                    clean(&error);
                }
            });
        });

        // The check after a rejected pointer write fails as well. The report names the write.
        table.append(1).unwrap();
        let garbage = format!("s3://{BUCKET}/rebase/garbage.json");
        table
            .state
            .insert("rebase/garbage.json", b"not json".to_vec());
        let error = table
            .append_against(2, || {
                let pointer = serde_json::json!({ "metadata_location": garbage });
                table
                    .state
                    .insert(REBASE_POINTER, serde_json::to_vec(&pointer).unwrap());
                *table.state.put_errors.lock() = vec![(REBASE_POINTER, Some("403 Forbidden"))];
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::CommitUnknown, "{error}");
        assert!(error.message.contains("write rejected"), "{error}");
        assert!(!error.message.contains("Failed to parse"), "{error}");
        clean(&error);
    })
    .await;
}

/// Only a missing bucket carries the marker. A missing object does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_bucket_is_told_apart_from_a_missing_object() {
    for (served, bucket_missing) in [(BUCKET, false), ("another-bucket", true)] {
        let state = Arc::new(MockS3Server::new(HashMap::new()));
        let (addr, shutdown, handle) = mock_s3::start(state, served, None).await;
        let error = tokio::task::spawn_blocking(move || {
            let store = OpenDalObjectStore::with_credentials(s3_credentials(addr));
            let uri = format!("s3://{BUCKET}/none.json");
            run_io(async move { store.read_all(&uri).await }).unwrap_err()
        })
        .await
        .unwrap();
        assert_eq!(error.code, ErrorCode::TableNotFound, "{error}");
        let marked = goose_io::is_missing_bucket_or_container(&error);
        assert_eq!(marked, bucket_missing, "{error}");
        shutdown.request_shutdown();
        let _ = handle.await;
    }
}

#[test]
fn storage_location_canonicalizes_s3a_and_text_purge_is_fail_closed() {
    // 1. StorageLocation normalizes s3a://, s3n://, trailing slashes, and child containment.
    let s3 = goose_lakehouse::StorageLocation::parse_s3_warehouse("s3://bucket/wh/").unwrap();
    let s3a = goose_lakehouse::StorageLocation::parse_s3_warehouse("s3a://bucket/wh").unwrap();
    let s3n = goose_lakehouse::StorageLocation::parse_s3_warehouse("s3n://bucket/wh/").unwrap();
    assert_eq!(s3, s3a);
    assert_eq!(s3, s3n);
    let child = goose_lakehouse::StorageLocation::parse("s3a://bucket/wh/ns/tbl/").unwrap();
    assert!(child.is_child_of(&s3));
    assert!(!s3.is_child_of(&child));
    #[cfg(unix)]
    {
        let root_fs = goose_lakehouse::StorageLocation::parse("/").unwrap();
        assert_eq!(root_fs.as_str(), "file:///");
        assert_eq!(
            goose_lakehouse::StorageLocation::parse("file:///").unwrap(),
            root_fs
        );
        let child_fs = goose_lakehouse::StorageLocation::parse("/tmp/goose-root-child").unwrap();
        assert!(child_fs.is_child_of(&root_fs));
        assert!(!root_fs.is_child_of(&child_fs));
    }

    // 2. Text dataset purge deletes owned part files (including .ndjson.gz) or refuses everything
    //    if a foreign file (including notes$folder$.gz) sits inside the directory.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("csv_tbl");
    let part = root.join("p=A/part-00000.csv");
    std::fs::create_dir_all(part.parent().unwrap()).unwrap();
    std::fs::write(&part, "id\n1\n").unwrap();
    let foreign = root.join("notes.txt");
    std::fs::write(&foreign, "keep me").unwrap();

    let loc = root.to_str().unwrap();
    let source = goose_io::TextTableSource::open_locations(
        "csv_tbl",
        vec![loc.to_owned()],
        StorageCredentials::default(),
    )
    .unwrap();
    assert!(goose_lakehouse::is_text_dataset(loc, source.keys(), "csv").unwrap());
    let err = goose_lakehouse::purge_dataset_directory_with_outcome(
        loc,
        &source,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert!(part.exists() && foreign.exists());

    std::fs::remove_file(&foreign).unwrap();
    let fake_marker = root.join("notes$folder$.gz");
    std::fs::write(&fake_marker, b"not a benign marker").unwrap();
    let err = goose_lakehouse::purge_dataset_directory_with_outcome(
        loc,
        &source,
        &StorageCredentials::default(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert!(part.exists() && fake_marker.exists());

    std::fs::remove_file(&fake_marker).unwrap();
    let outcome = goose_lakehouse::purge_dataset_directory_with_outcome(
        loc,
        &source,
        &StorageCredentials::default(),
    )
    .unwrap();
    assert_eq!(
        outcome,
        goose_lakehouse::PurgeOutcome::Purged { files_deleted: 1 }
    );
    assert!(!root.exists());

    // 3. Generic CAS purge handles .ndjson.gz, enforces DatasetInventory via drop_table(), blocks
    //    symlink/ancestor escapes, avoids tombstone side-effects on denied drops, and keeps legacy
    //    `.json.lock` discovery compatibility.
    let wh = dir.path().join("wh");
    let catalog =
        S3CasCatalogAdapter::open(wh.to_str().unwrap(), StorageCredentials::default()).unwrap();
    let ns = vec!["db".to_owned()];
    catalog.ensure_namespace_path(&ns).unwrap();

    // 3a. .ndjson + .ndjson.gz purge succeeds, is_text_dataset accepts .ndjson.gz under "jsonl",
    //     and drop_table(..., true) on generic refuses foreign files.
    let ndjson_dir = wh.join("db/events");
    std::fs::create_dir_all(&ndjson_dir).unwrap();
    let run_id = goose_io::new_run_id();
    let ndjson_part = ndjson_dir.join(format!("part-{run_id}-w0-d0-00000.ndjson"));
    let ndjson_gz = ndjson_dir.join(format!("part-{run_id}-w0-d0-00001.ndjson.gz"));
    std::fs::write(&ndjson_part, "{\"id\":1}\n").unwrap();
    std::fs::write(&ndjson_gz, b"gz-bytes").unwrap();
    assert!(
        goose_lakehouse::is_text_dataset(
            ndjson_dir.to_str().unwrap(),
            &[
                ndjson_part.to_str().unwrap().to_owned(),
                ndjson_gz.to_str().unwrap().to_owned(),
            ],
            "jsonl",
        )
        .unwrap()
    );
    let ndjson_foreign = ndjson_dir.join("keep.txt");
    std::fs::write(&ndjson_foreign, "foreign").unwrap();
    let ptr = goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer::with_generated_uuid(
        "jsonl",
        goose_lakehouse::StorageLocation::parse(ndjson_dir.to_str().unwrap()).unwrap(),
        BTreeMap::new(),
    )
    .unwrap();
    catalog
        .create_generic_table_with_origin(&ns, "events", &ptr, &WriteOriginWire::Adhoc)
        .unwrap();
    let err = catalog
        .drop_table_with_origin(&ns, "events", true, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    assert!(ndjson_foreign.exists());
    assert!(catalog.load_generic_table(&ns, "events").unwrap().is_some());

    std::fs::remove_file(&ndjson_foreign).unwrap();
    catalog
        .drop_table_with_origin(&ns, "events", true, &WriteOriginWire::Adhoc)
        .unwrap();
    assert!(!ndjson_dir.exists());

    // 3b. Unauthorized drop/rename on a managed generic table leaves zero `.tombstone`.
    let managed_dir = wh.join("db/managed_tbl");
    std::fs::create_dir_all(&managed_dir).unwrap();
    std::fs::write(managed_dir.join("part-00000.csv"), "id\n1\n").unwrap();
    let mut managed_props = BTreeMap::new();
    managed_props.insert("goose.managed_by".to_owned(), "etl".to_owned());
    let managed_ptr =
        goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer::with_generated_uuid(
            "csv",
            goose_lakehouse::StorageLocation::parse(managed_dir.to_str().unwrap()).unwrap(),
            managed_props,
        )
        .unwrap();
    let etl = WriteOriginWire::Managed("etl".to_owned());
    catalog
        .create_generic_table_with_origin(&ns, "managed_tbl", &managed_ptr, &etl)
        .unwrap();
    let tombstone = wh.join("_catalog/tables/db/.managed_tbl.tombstone");
    let denied_drop = catalog
        .drop_generic_table_with_origin(&ns, "managed_tbl", false, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(denied_drop.code, ErrorCode::AccessDenied, "{denied_drop}");
    assert!(!tombstone.exists(), "denied drop must not write tombstone");
    let denied_rename = catalog
        .rename_generic_table_with_origin(
            &ns,
            "managed_tbl",
            &ns,
            "managed_renamed",
            &WriteOriginWire::Adhoc,
        )
        .unwrap_err();
    assert_eq!(
        denied_rename.code,
        ErrorCode::AccessDenied,
        "{denied_rename}"
    );
    assert!(
        !tombstone.exists(),
        "denied rename must not write tombstone"
    );
    // Authorized self-rename (`from == to`) remains a no-op instead of returning CasConflict.
    let same = catalog
        .rename_generic_table_with_origin(&ns, "managed_tbl", &ns, "managed_tbl", &etl)
        .unwrap();
    assert_eq!(same.ident.name, "managed_tbl");

    // External local path outside the warehouse returns InvalidSql (not AccessDenied) on PURGE.
    let external_dir = dir.path().join("external_csv");
    std::fs::create_dir_all(&external_dir).unwrap();
    std::fs::write(external_dir.join("part-00000.csv"), "id\n7\n").unwrap();
    let ext_ptr =
        goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer::with_generated_uuid(
            "csv",
            goose_lakehouse::StorageLocation::parse(external_dir.to_str().unwrap()).unwrap(),
            BTreeMap::new(),
        )
        .unwrap();
    catalog
        .create_generic_table_with_origin(&ns, "ext_tbl", &ext_ptr, &WriteOriginWire::Adhoc)
        .unwrap();
    let ext_err = catalog
        .drop_generic_table_with_outcome(&ns, "ext_tbl", true, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(ext_err.code, ErrorCode::InvalidSql, "{ext_err}");
    assert!(external_dir.join("part-00000.csv").exists());

    // 3c. Hive partition subdir registered as a generic table is blocked by ancestor validation.
    let parent_ds = wh.join("db/parent_ds");
    let child_part = parent_ds.join("p=1");
    std::fs::create_dir_all(&child_part).unwrap();
    std::fs::write(child_part.join("part-00000.csv"), "id\n1\n").unwrap();
    let child_ptr =
        goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer::with_generated_uuid(
            "csv",
            goose_lakehouse::StorageLocation::parse(child_part.to_str().unwrap()).unwrap(),
            BTreeMap::new(),
        )
        .unwrap();
    catalog
        .create_generic_table_with_origin(&ns, "child_part", &child_ptr, &WriteOriginWire::Adhoc)
        .unwrap();
    let err = catalog
        .drop_generic_table_with_outcome(&ns, "child_part", true, &WriteOriginWire::Adhoc)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert!(child_part.join("part-00000.csv").exists());

    // 3d. Replacing a registered local generic directory with a symlink is refused by PURGE.
    #[cfg(unix)]
    {
        let victim = wh.join("db/victim");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("part-00000.csv"), "id\n9\n").unwrap();
        let link_tbl = wh.join("db/link_tbl");
        std::fs::create_dir_all(&link_tbl).unwrap();
        std::fs::write(link_tbl.join("part-00000.csv"), "id\n2\n").unwrap();
        let link_ptr =
            goose_lakehouse::iceberg::s3_cas_catalog::GenericTablePointer::with_generated_uuid(
                "csv",
                goose_lakehouse::StorageLocation::parse(link_tbl.to_str().unwrap()).unwrap(),
                BTreeMap::new(),
            )
            .unwrap();
        catalog
            .create_generic_table_with_origin(&ns, "link_tbl", &link_ptr, &WriteOriginWire::Adhoc)
            .unwrap();
        std::fs::remove_dir_all(&link_tbl).unwrap();
        std::os::unix::fs::symlink(&victim, &link_tbl).unwrap();
        let err = catalog
            .drop_generic_table_with_outcome(&ns, "link_tbl", true, &WriteOriginWire::Adhoc)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
        assert!(victim.join("part-00000.csv").exists());
    }

    // 3e. Legacy warehouse upgraded with `.<table>.json.lock` still blocks `discover()`.
    let legacy_meta = wh.join("db/legacy_dropped/metadata");
    std::fs::create_dir_all(&legacy_meta).unwrap();
    std::fs::write(legacy_meta.join("v1.metadata.json"), "{}").unwrap();
    let legacy_lock = wh.join("_catalog/tables/db/.legacy_dropped.json.lock");
    std::fs::create_dir_all(legacy_lock.parent().unwrap()).unwrap();
    std::fs::write(&legacy_lock, b"").unwrap();
    assert!(
        catalog.discover(&ns, "legacy_dropped").unwrap().is_none(),
        "legacy lock sidecar must suppress discovery after upgrade"
    );
}
