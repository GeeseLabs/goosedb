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
use goose_io::IcebergTableWriter;
use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_io::run_io;
use goose_io::sink::SinkWriteMode;
use goose_ir::ErrorCode;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;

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
        IcebergTableWriter::create_empty_table_with_options(
            &location,
            &schema,
            &[],
            &SinkOptions {
                iceberg_catalog: target(false),
                ..SinkOptions::default()
                    .with_iceberg_table_property(MANAGED_BY_PROPERTY, "postberg")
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
    })
    .await
    .unwrap();

    shutdown.request_shutdown();
    let _ = handle.await;
}

#[test]
fn s3_cas_durability_uncertain_maps_to_non_retryable_commit_unknown() {
    use goose_io::iceberg::s3_cas_catalog::map_cas_error_for_test;

    let direct = map_cas_error_for_test(
        anyhow::anyhow!("connection reset after conditional put")
            .context(goose_iceberg_catalog::DurabilityUncertain),
    );
    assert_eq!(direct.code, ErrorCode::CommitUnknown);
    assert!(!direct.code.is_retryable());
    assert_eq!(direct.code.as_str(), "commit_unknown");
    assert_eq!(direct.code.http_status(), 500);

    let wrapped = map_cas_error_for_test(
        anyhow::anyhow!("response lost")
            .context(goose_iceberg_catalog::DurabilityUncertain)
            .context("commit_table failed for snapshot_id=42"),
    );
    assert_eq!(wrapped.code, ErrorCode::CommitUnknown);
    assert!(!wrapped.code.is_retryable());
    assert!(wrapped.message.contains("snapshot_id=42"), "{wrapped:?}");
}
