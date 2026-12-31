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

use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::ConditionalWrite;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_lakehouse::iceberg::rest_client::TableIdentifier;
use goose_lakehouse::iceberg::s3_cas_catalog::LocalFsCasStore;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;

fn name(table: &str) -> TableIdentifier {
    TableIdentifier {
        namespace: vec!["sales".into()],
        name: table.into(),
    }
}
fn create(warehouse: &Path, dir: &str) -> PathBuf {
    let path = warehouse.join(dir);
    goose_lakehouse::IcebergTableWriter::create_empty_table_location(
        path.to_str().unwrap(),
        &Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        &[],
        2,
        false,
        &StorageCredentials::default(),
    )
    .unwrap()
    .into()
}
fn view_schema() -> goose_iceberg_spec::Schema {
    goose_iceberg_spec::Schema::new(
        0,
        vec![goose_iceberg_spec::Field::new(1, "id", "long", true)],
    )
}

fn create_view(sql: &str) -> goose_iceberg_catalog::CreateViewRequest {
    goose_iceberg_catalog::CreateViewRequest::new(
        view_schema(),
        vec![goose_iceberg_spec::ViewRepresentation::goose_sql(sql)],
        vec!["sales".into()],
        1_700_000_000_000,
    )
}

fn replace_view(sql: &str, expected_etag: &str) -> goose_iceberg_catalog::ReplaceViewRequest {
    goose_iceberg_catalog::ReplaceViewRequest::new(
        view_schema(),
        vec![goose_iceberg_spec::ViewRepresentation::goose_sql(sql)],
        vec!["sales".into()],
        1_700_000_000_001,
    )
    .with_expected_etag(expected_etag)
}

#[test]
fn views_are_stored_under_the_catalog_directory() {
    let temp = tempfile::tempdir().unwrap();
    let catalog =
        S3CasCatalogAdapter::open(temp.path().to_str().unwrap(), StorageCredentials::default())
            .unwrap();
    let id = name("recent");
    catalog.ensure_namespace_path(&id.namespace).unwrap();
    let created = catalog
        .create_view(&id.namespace, &id.name, create_view("SELECT 1 AS id"))
        .unwrap();
    let etag = created.etag.clone().unwrap();
    let stored = temp.path().join("_catalog/views/sales/recent.json");
    assert_eq!(
        goose_iceberg_spec::ViewMetadata::parse(&std::fs::read(&stored).unwrap()).unwrap(),
        created.metadata
    );
    assert!(
        Path::new(created.metadata_location.as_deref().unwrap())
            .ends_with("_catalog/views/sales/recent.json")
    );

    let loaded = catalog.load_view(&id.namespace, &id.name).unwrap().unwrap();
    assert_eq!(loaded.metadata, created.metadata);
    assert_eq!(loaded.etag.as_deref(), Some(etag.as_str()));
    assert_eq!(
        catalog.list_views(&["sales".to_owned()]).unwrap(),
        ["recent"]
    );
    assert!(
        catalog
            .list_views(&["other".to_owned()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog
            .create_view(&id.namespace, &id.name, create_view("SELECT 2 AS id"))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );

    let replaced = catalog
        .replace_view(
            &id.namespace,
            &id.name,
            replace_view("SELECT 2 AS id", &etag),
        )
        .unwrap();
    assert_eq!(replaced.metadata.current_version_id, 2);
    assert_eq!(replaced.metadata.versions.len(), 2);
    assert_eq!(
        replaced.metadata.sql_for_dialect("goose"),
        Some("SELECT 2 AS id")
    );
    assert_ne!(replaced.etag.as_deref(), Some(etag.as_str()));
    assert_eq!(
        catalog
            .replace_view(
                &id.namespace,
                &id.name,
                replace_view("SELECT 3 AS id", &etag)
            )
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );
    assert_eq!(
        catalog
            .load_view(&id.namespace, &id.name)
            .unwrap()
            .unwrap()
            .metadata,
        replaced.metadata
    );

    catalog.drop_view(&id.namespace, &id.name).unwrap();
    assert!(!stored.exists());
    assert!(
        catalog
            .load_view(&id.namespace, &id.name)
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .list_views(&["sales".to_owned()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog.drop_view(&id.namespace, &id.name).unwrap_err().code,
        goose_ir::ErrorCode::TableNotFound
    );
    // A dropped name can be reused.
    catalog
        .create_view(&id.namespace, &id.name, create_view("SELECT 4 AS id"))
        .unwrap();
}

#[test]
fn tables_and_views_never_share_a_name() {
    let temp = tempfile::tempdir().unwrap();
    let catalog =
        S3CasCatalogAdapter::open(temp.path().to_str().unwrap(), StorageCredentials::default())
            .unwrap();
    let orders = create(temp.path(), "orders");
    catalog
        .register_table(&["sales".into()], "orders", orders.to_str().unwrap())
        .unwrap();
    assert_eq!(
        catalog
            .create_view(&["sales".into()], "orders", create_view("SELECT 1 AS id"))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );
    assert!(
        catalog
            .load_view(&["sales".into()], "orders")
            .unwrap()
            .is_none()
    );

    catalog
        .create_view(&["sales".into()], "recent", create_view("SELECT 1 AS id"))
        .unwrap();
    let fresh = temp.path().join("fresh");
    assert_eq!(
        catalog
            .bind_write(&["sales".into()], "recent", fresh.to_str().unwrap(), false)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );
    let invoices = create(temp.path(), "invoices");
    assert_eq!(
        catalog
            .register_table(&["sales".into()], "recent", invoices.to_str().unwrap())
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );
    let ns = ["sales".into()];
    assert!(catalog.rename_table(&ns, "orders", &ns, "recent").is_err());
    assert_eq!(catalog.list_all_tables().unwrap().len(), 1);
}

#[test]
fn concurrent_view_replacements_publish_one_version() {
    let temp = tempfile::tempdir().unwrap();
    let open = || {
        S3CasCatalogAdapter::open(temp.path().to_str().unwrap(), StorageCredentials::default())
            .unwrap()
    };
    let id = name("recent");
    open().ensure_namespace_path(&id.namespace).unwrap();
    let etag = open()
        .create_view(&id.namespace, &id.name, create_view("SELECT 1 AS id"))
        .unwrap()
        .etag
        .unwrap();
    let barrier = std::sync::Barrier::new(2);
    let replace = |sql: &str| {
        let catalog = open();
        barrier.wait();
        catalog.replace_view(&id.namespace, &id.name, replace_view(sql, &etag))
    };
    let (a, b) = std::thread::scope(|s| {
        let a = s.spawn(|| replace("SELECT 2 AS id"));
        let b = s.spawn(|| replace("SELECT 3 AS id"));
        (a.join().unwrap(), b.join().unwrap())
    });
    let (winner, loser) = match (a, b) {
        (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
        _ => panic!("exactly one replacement must win"),
    };
    assert_eq!(loser.code, goose_ir::ErrorCode::CasConflict);
    let current = open().load_view(&id.namespace, &id.name).unwrap().unwrap();
    assert_eq!(current.metadata, winner.metadata);
    assert_eq!(current.metadata.versions.len(), 2);
}

#[test]
fn independent_processes_compare_the_same_revision() {
    use std::process::Command;
    const CHILD: &str = "GOOSE_TEST_LOCAL_CAS_CHILD";
    if let Some(root) = goose_ir::GlobalContext::current().env_var_os(CHILD) {
        let root = PathBuf::from(root);
        let store = LocalFsCasStore::new(root.to_str().unwrap(), Default::default()).unwrap();
        let key = root.join("pointer");
        let result = store
            .put_if_match(
                key.to_str().unwrap(),
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                b"new",
            )
            .unwrap();
        if matches!(result, ConditionalWrite::Written { .. }) {
            std::fs::write(root.join(std::process::id().to_string()), b"won").unwrap();
        }
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let store = LocalFsCasStore::new(root.to_str().unwrap(), Default::default()).unwrap();
    let path = root.join("pointer");
    let key = path.to_str().unwrap();
    let ConditionalWrite::Written { etag } = store.put_if_not_exists(key, b"abc").unwrap() else {
        panic!()
    };
    assert!(matches!(
        store.put_if_not_exists(key, b"duplicate").unwrap(),
        ConditionalWrite::PreconditionFailed
    ));
    let children: Vec<_> = (0..4)
        .map(|_| {
            Command::new(std::env::current_exe().unwrap())
                .arg("independent_processes_compare_the_same_revision")
                .env(CHILD, &root)
                .spawn()
                .unwrap()
        })
        .collect();
    let mut wins = 0;
    for mut child in children {
        assert!(child.wait().unwrap().success());
        wins += usize::from(root.join(child.id().to_string()).exists())
    }
    assert_eq!(wins, 1);
    assert!(matches!(
        store.delete_if_match(key, &etag).unwrap(),
        ConditionalWrite::PreconditionFailed
    ));
    assert_eq!(store.get_with_etag(key).unwrap().unwrap().bytes, b"new");
    store.delete(key).unwrap();
    store.delete(key).unwrap();
    assert!(store.get_with_etag(key).unwrap().is_none());
}

#[test]
fn concurrent_readers_and_cas_writers_never_fail_persist() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let store = LocalFsCasStore::new(root.to_str().unwrap(), Default::default()).unwrap();
    let path = root.join("pointer");
    let key = path.to_str().unwrap();
    let ConditionalWrite::Written { etag: initial } =
        store.put_if_not_exists(key, b"rev-0").unwrap()
    else {
        panic!("initial write must succeed");
    };

    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        // Hammer lockless readers while writers repeatedly replace the same pointer file,
        // exercising transient sharing/access-denied retry paths on Windows cleanly.
        for _ in 0..2 {
            let root_str = root.to_str().unwrap().to_owned();
            let key_str = key.to_owned();
            let done_ref = &done;
            s.spawn(move || {
                let reader = LocalFsCasStore::new(&root_str, Default::default()).unwrap();
                while !done_ref.load(Ordering::Acquire) {
                    let obj = reader.get_with_etag(&key_str).unwrap().unwrap();
                    assert!(obj.bytes.starts_with(b"rev-"));
                }
            });
        }
        let mut etag = initial;
        for rev in 1..=32u32 {
            let payload = format!("rev-{rev}");
            let ConditionalWrite::Written { etag: next } =
                store.put_if_match(key, &etag, payload.as_bytes()).unwrap()
            else {
                panic!("sequential CAS update rev-{rev} must succeed");
            };
            etag = next;
        }
        done.store(true, Ordering::Release);
    });
    assert_eq!(store.get_with_etag(key).unwrap().unwrap().bytes, b"rev-32");
}

#[test]
fn windows_transient_retry_recovers_and_preserves_state() {
    use std::io::ErrorKind;

    use goose_lakehouse::iceberg::s3_cas_catalog::is_transient_windows_fs_error;
    use goose_lakehouse::iceberg::s3_cas_catalog::retry_windows_transient_op;

    let mut sleeps = 0usize;
    let result = retry_windows_transient_op(
        0usize,
        |attempt| match attempt {
            0 => Err((
                attempt + 1,
                std::io::Error::new(ErrorKind::PermissionDenied, "access denied"),
            )),
            1 => Err((attempt + 1, std::io::Error::from_raw_os_error(5))),
            2 => Err((attempt + 1, std::io::Error::from_raw_os_error(32))),
            n => Ok(n),
        },
        is_transient_windows_fs_error,
        |_| sleeps += 1,
    )
    .unwrap();
    assert_eq!(result, 3);
    assert_eq!(sleeps, 3);
}

#[test]
fn windows_transient_retry_fails_immediately_and_caps_attempts() {
    use std::io::ErrorKind;

    use goose_lakehouse::iceberg::s3_cas_catalog::WINDOWS_FS_RETRY_DELAYS_MS;
    use goose_lakehouse::iceberg::s3_cas_catalog::is_transient_windows_fs_error;
    use goose_lakehouse::iceberg::s3_cas_catalog::retry_windows_transient_op;

    let mut sleeps = 0usize;
    let err = retry_windows_transient_op(
        (),
        |()| -> Result<(), ((), std::io::Error)> {
            Err(((), std::io::Error::new(ErrorKind::AlreadyExists, "exists")))
        },
        is_transient_windows_fs_error,
        |_| sleeps += 1,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AlreadyExists);
    assert_eq!(sleeps, 0);

    let mut attempts = 0usize;
    let err = retry_windows_transient_op(
        (),
        |()| -> Result<(), ((), std::io::Error)> {
            attempts += 1;
            Err((
                (),
                std::io::Error::new(ErrorKind::PermissionDenied, "still locked"),
            ))
        },
        is_transient_windows_fs_error,
        |_| sleeps += 1,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(sleeps, WINDOWS_FS_RETRY_DELAYS_MS.len());
    assert_eq!(attempts, WINDOWS_FS_RETRY_DELAYS_MS.len() + 1);
}

#[test]
fn abandoned_stage_does_not_replace_pointer_or_appear_in_listing() {
    const CHILD: &str = "GOOSE_TEST_CRASH_BEFORE_RENAME";
    if let Some(root) = goose_ir::GlobalContext::current().env_var_os(CHILD) {
        use std::io::Write;
        let root = PathBuf::from(root);
        let lock = std::fs::File::open(root.join(".pointer.lock")).unwrap();
        lock.lock().unwrap();
        let mut stage = tempfile::NamedTempFile::new_in(&root).unwrap();
        stage.write_all(b"partial").unwrap();
        stage.as_file().sync_all().unwrap();
        // Exit without running destructors, leaving the temp file and releasing the OS lock.
        std::process::exit(19);
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let store = LocalFsCasStore::new(root.to_str().unwrap(), Default::default()).unwrap();
    let path = root.join("pointer");
    let key = path.to_str().unwrap();
    store.put_if_not_exists(key, b"old").unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("abandoned_stage_does_not_replace_pointer_or_appear_in_listing")
        .env(CHILD, &root)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(19));
    assert_eq!(store.get_with_etag(key).unwrap().unwrap().bytes, b"old");
    let native = format!("{}{}", root.display(), std::path::MAIN_SEPARATOR);
    let uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(&root).unwrap();
    assert_eq!(store.list_prefix(&native).unwrap(), [key]);
    assert_eq!(
        store.list_prefix(&format!("{uri}/")).unwrap(),
        [format!("{uri}/pointer")]
    );
    let old = store.get_with_etag(key).unwrap().unwrap();
    assert!(matches!(
        store
            .put_if_match(key, &old.etag, b"after restart")
            .unwrap(),
        ConditionalWrite::Written { .. }
    ));
    assert!(
        store
            .put_if_not_exists(root.join("../escape").to_str().unwrap(), b"x")
            .is_err()
    );
}
#[test]
fn orphan_retention_default_floor_and_override() {
    use goose_ir::WriteOriginWire;
    use goose_lakehouse::iceberg::orphan_cutoff_ms;
    let now = orphan_cutoff_ms(Some(0), &WriteOriginWire::Override).unwrap();
    let default = orphan_cutoff_ms(None, &WriteOriginWire::Adhoc).unwrap();
    // The two calls read the wall clock separately; allow for it to advance between them.
    assert!((259_199_000..259_201_000).contains(&(now - default)));
    for origin in [
        WriteOriginWire::Adhoc,
        WriteOriginWire::Managed("owner".into()),
    ] {
        assert_eq!(
            orphan_cutoff_ms(Some(86_399_999), &origin)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::InvalidSql
        );
        assert!(orphan_cutoff_ms(Some(86_400_000), &origin).is_ok());
    }
}

#[test]
fn encoded_catalog_keys_round_trip_without_path_aliasing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let store = LocalFsCasStore::new(root.to_str().unwrap(), Default::default()).unwrap();
    let uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(&root).unwrap();
    let prefix = format!("{uri}/_catalog/tables/a%2Fb/");
    let key = format!("{prefix}c%2Ed.json");
    store.put_if_not_exists(&key, b"pointer").unwrap();
    assert!(root.join("_catalog/tables/a%2Fb/c%2Ed.json").is_file());
    assert_eq!(store.list_prefix(&prefix).unwrap(), [key]);
    assert!(
        store
            .put_if_not_exists(&format!("{prefix}../escape"), b"bad")
            .is_err()
    );
}

#[test]
fn registration_rejects_overlaps_and_aliases() {
    let warehouse = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let cat =
        S3CasCatalogAdapter::open(warehouse.path().to_str().unwrap(), Default::default()).unwrap();
    let file = create(warehouse.path(), "events");
    let ns = ["sales".into()];
    let first = cat
        .register_table(&ns, "events", file.to_str().unwrap())
        .unwrap();
    let again = cat
        .register_table(&ns, "events", file.to_str().unwrap())
        .unwrap();
    assert_eq!(again.etag, first.etag);
    for path in [
        create(warehouse.path(), "events/child"),
        create(outside.path(), "outside"),
        file,
    ] {
        assert!(
            cat.register_table(&ns, "new", path.to_str().unwrap())
                .is_err()
        );
    }
    assert_eq!(cat.list_tables(&ns).unwrap(), ["events"]);
}

#[test]
fn truncated_catalog_metadata_error_includes_metadata_path() {
    let warehouse = tempfile::tempdir().unwrap();
    let cat =
        S3CasCatalogAdapter::open(warehouse.path().to_str().unwrap(), Default::default()).unwrap();
    let file = create(warehouse.path(), "corrupt_events");
    let ns = ["sales".into()];
    let committed = cat
        .register_table(&ns, "corrupt_events", file.to_str().unwrap())
        .unwrap();
    let meta_path =
        goose_io::local_path_from_location(&committed.pointer.metadata_location).unwrap();
    let meta_file_name = meta_path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let raw = std::fs::read(&meta_path).unwrap();
    assert!(raw.len() > 100);

    // 1. The catalog classifies an invalid proposed location as invalid input.
    let mut bad_next_json = committed.metadata.json().clone();
    bad_next_json["location"] = serde_json::json!("file:///wrong/location");
    let bad_next =
        goose_iceberg_spec::TableMetadata::parse(&serde_json::to_vec(&bad_next_json).unwrap())
            .unwrap();
    let commit_err = cat
        .commit_table(&ns, "corrupt_events", &committed.etag, &bad_next)
        .unwrap_err();
    assert_eq!(
        commit_err.code,
        goose_ir::ErrorCode::InvalidSql,
        "{commit_err}"
    );

    // 2. Truncated metadata.json reports DataCorruption with the metadata path exactly once.
    std::fs::write(&meta_path, &raw[..100]).unwrap();
    let err = cat.load_table(&ns, "corrupt_events").unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    assert_eq!(
        err.message.matches(&meta_file_name).count(),
        1,
        "expected metadata.json path exactly once in error: {err}"
    );
    assert!(
        err.message.contains("corrupt_events"),
        "expected table path in error: {err}"
    );

    // 3. Missing metadata.json behind a live pointer reports DataCorruption without duplicating the
    //    path already attached by LocalFsCasStore::get.
    std::fs::remove_file(&meta_path).unwrap();
    let missing_err = cat.load_table(&ns, "corrupt_events").unwrap_err();
    assert_eq!(missing_err.code, goose_ir::ErrorCode::DataCorruption);
    assert_eq!(
        missing_err.message.matches(&meta_file_name).count(),
        1,
        "expected missing metadata.json path exactly once in error: {missing_err}"
    );
}
