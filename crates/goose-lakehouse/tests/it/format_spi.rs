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

pub(super) mod bcol;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bcol::BcolDriver;
use bcol::BcolSource;
use bcol::dataset;
use bcol::encode_file;
use goose_io::HttpUrlPolicy;
use goose_io::LocationPolicy;
use goose_io::credentials::StorageCredentials;
use goose_io::run_io;
use goose_ir::ErrorCode;
use goose_lakehouse::FormatRegistry;
use goose_lakehouse::open_any_location_with_registry;
use goose_lakehouse::open_with_format;

use crate::common::TestDir;

#[test]
fn custom_directory_commit_is_reentrant_and_preserves_unrecognized_entries() {
    let dir = TestDir::new("bcol-protected-commit");
    let target = dir.join("dataset");
    std::fs::create_dir(&target).unwrap();
    let existing = target.join("part.PARQUET");
    let unrelated = target.join("notes.txt");
    std::fs::write(&existing, b"old format data").unwrap();
    std::fs::write(&unrelated, b"important notes").unwrap();
    let registry = Arc::new(FormatRegistry::default());
    registry.register(Arc::new(BcolDriver::default())).unwrap();
    let config = goose_lakehouse::SinkConfig::new(&target)
        .with_custom_driver("bcol")
        .with_format_registry(registry)
        .with_credentials(StorageCredentials::default().with_location_policy(
            LocationPolicy::confined(vec![dir.path().canonicalize().unwrap()]),
        ));
    assert!(
        goose_lakehouse::SinkConfig {
            target_path: dir.join("alias.PARQUET"),
            ..config.clone()
        }
        .is_single_file_target()
    );
    let (schema, _) = dataset(2, 5);
    let error = goose_lakehouse::commit_sink(&config, &schema, Vec::new()).unwrap_err();
    assert_eq!(error.code, ErrorCode::CasConflict);
    assert_eq!(std::fs::read(&unrelated).unwrap(), b"important notes");
    assert!(existing.is_file());
    std::fs::remove_file(unrelated).unwrap();
    let summary = goose_lakehouse::commit_sink(&config, &schema, Vec::new()).unwrap();
    assert_eq!(summary.files_written, 1);
    assert!(!existing.exists());
    assert!(!dir.join(".goose-lock-dataset").exists());
}

#[test]
fn direct_custom_commits_reject_outside_staged_files_and_traversal() {
    let root = TestDir::new("bcol-confined-commit");
    let outside = TestDir::new("bcol-outside-commit");
    let staged_path = outside.join("private.bcol");
    std::fs::write(&staged_path, b"private data").unwrap();
    let registry = Arc::new(FormatRegistry::default());
    registry.register(Arc::new(BcolDriver::default())).unwrap();
    let config = goose_lakehouse::SinkConfig::new(root.join("output.bcol"))
        .with_custom_driver("bcol")
        .with_format_registry(registry)
        .with_credentials(StorageCredentials::default().with_location_policy(
            LocationPolicy::confined(vec![root.path().canonicalize().unwrap()]),
        ));
    let (schema, batches) = dataset(1, 1);
    let staging = goose_lakehouse::staging_dir_for(&config.target_path, &goose_io::new_run_id());
    let mut writer =
        goose_lakehouse::DriverSinkWriter::new(config.clone(), schema, &staging, 0, 0).unwrap();
    writer.write_batch(&batches[0]).unwrap();
    let mut part = writer.finish().unwrap().staged_files.pop().unwrap();
    part.staged_path = staged_path.clone();
    let error =
        goose_lakehouse::commit_custom_single_file(&config, vec![part.clone()], || unreachable!())
            .unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied);
    assert!(!config.target_path.exists());
    assert_eq!(std::fs::read(&staged_path).unwrap(), b"private data");
    let part = goose_lakehouse::sink::StagedDataFile {
        relative_path: "part/../escape.bcol".into(),
        ..part
    };
    let directory = goose_lakehouse::SinkConfig {
        target_path: root.join("output"),
        ..config
    };
    assert!(
        goose_lakehouse::commit_custom_local_directory(&directory, vec![part], || unreachable!())
            .is_err()
    );
    assert!(!directory.target_path.exists());
}

#[test]
fn builtin_priority_and_custom_extension_and_magic() {
    let dir = TestDir::new("bcol-routing");
    let (schema, batches) = dataset(2, 5);
    let bytes = encode_file(&schema, &batches).unwrap();
    let driver = Arc::new(BcolDriver::default());
    let registry = FormatRegistry::default();
    registry.register(driver.clone()).unwrap();

    for name in ["values.bcol", "unnamed.data", "extensionless"] {
        let path = dir.join(name);
        std::fs::write(&path, &bytes).unwrap();
        let opened = open_any_location_with_registry(
            "custom",
            path.to_str().unwrap(),
            StorageCredentials::default(),
            &registry,
        )
        .unwrap();
        assert_eq!(
            opened
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            Some(10)
        );
        assert!(opened.as_any().downcast_ref::<BcolSource>().is_some());
    }
    let builtin = dir.join("builtin.parquet");
    goose_io::write_parquet_file(&builtin, &schema, &batches, 32).unwrap();
    let opened = open_any_location_with_registry(
        "builtin",
        builtin.to_str().unwrap(),
        StorageCredentials::default(),
        &registry,
    )
    .unwrap();
    assert!(
        opened
            .as_any()
            .downcast_ref::<goose_io::ParquetTableSource>()
            .is_some()
    );
    assert_eq!(driver.opens.load(Ordering::Relaxed), 3);
}

#[test]
fn confinement_and_ssrf_fail_before_driver_open() {
    let dir = TestDir::new("bcol-policy");
    let outside = TestDir::new("bcol-denied");
    let registry = FormatRegistry::default();
    let driver = Arc::new(BcolDriver::default());
    registry.register(driver.clone()).unwrap();
    let credentials =
        StorageCredentials::default().with_location_policy(LocationPolicy::confined(vec![
            dir.path().canonicalize().unwrap(),
        ]));
    let outside_path = outside.join("forbidden.bcol");

    for location in [
        outside_path.to_str().unwrap(),
        "http://127.0.0.1:1/data.bcol",
        "http://169.254.169.254/data.bcol",
    ] {
        let error =
            open_any_location_with_registry("blocked", location, credentials.clone(), &registry)
                .err()
                .unwrap();
        assert_eq!(error.code, ErrorCode::AccessDenied);
        let error = open_with_format(
            "blocked",
            location,
            "bcol",
            &BTreeMap::new(),
            credentials.clone(),
            &registry,
        )
        .err()
        .unwrap();
        assert_eq!(error.code, ErrorCode::AccessDenied);
    }
    assert_eq!(driver.opens.load(Ordering::Relaxed), 0);

    let allowed = dir.join("allowed.bcol");
    let options = BTreeMap::from([(
        "redirect".into(),
        outside_path.to_string_lossy().into_owned(),
    )]);
    let error = open_with_format(
        "blocked-helper",
        allowed.to_str().unwrap(),
        "bcol",
        &options,
        credentials,
        &registry,
    )
    .err()
    .unwrap();
    assert_eq!(error.code, ErrorCode::AccessDenied);
    assert_eq!(driver.opens.load(Ordering::Relaxed), 1);
}

#[cfg(feature = "test-utils")]
#[test]
fn cached_bcol_scan_reads_only_surviving_projected_chunks() {
    use goose_io::CacheSettings;
    use goose_io::CachedObjectReader;
    use goose_io::CachingObjectStore;
    use goose_io::ObjectStore;
    use goose_io::SimulatedObjectStore;
    use goose_io::SimulatedObjectStoreConfig;
    use goose_io::TableSource;
    use goose_ir::BinaryOp;
    use goose_ir::ColumnId;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;

    let dir = TestDir::new("bcol-cache");
    let path = dir.join("table.bcol");
    let (schema, batches) = dataset(4, 256);
    std::fs::write(&path, encode_file(&schema, &batches).unwrap()).unwrap();
    let inner = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        ..Default::default()
    }));
    let settings = CacheSettings {
        cache_disk_bytes: 64 << 20,
        cache_memory_bytes: 128 << 20,
        cache_l1_bytes: 2 << 20,
        cache_block_bytes: 4 << 10,
        ..Default::default()
    };
    let location = path.to_str().unwrap();
    let open = || {
        let cache = Arc::new({
            let cache_dir = dir.join("cache");
            let settings = settings.clone();
            let inner = inner.clone();
            run_io(async move { CachingObjectStore::open(&cache_dir, &settings, inner).await })
                .unwrap()
        });
        let reader = CachedObjectReader::new(cache.clone(), location);
        let table = BcolSource::open(
            "table",
            location,
            reader.clone(),
            HttpUrlPolicy::default(),
            Vec::new(),
        )
        .unwrap();
        (cache, reader, table)
    };
    let (cache, reader, table) = open();
    let filter = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: ColumnId(0),
            qualifier: None,
            name: "id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::GtEq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(768))),
        data_type: DataType::Boolean,
    };
    let (_, all) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let (chosen, projected) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[1]),
            &[filter],
            1024,
        ))
        .unwrap();
    assert_eq!(projected.pruned_row_groups, 3);
    assert_eq!(chosen.len(), 1);
    assert_eq!(projected.bytes_scanned * 12, all.bytes_scanned);
    let before = reader.bytes_read();
    let values = table.read_morsel(&chosen[0], 100).unwrap();
    assert_eq!(
        values.iter().map(|batch| batch.num_rows).sum::<usize>(),
        256
    );
    assert_eq!(reader.bytes_read() - before, projected.bytes_scanned);
    assert_eq!(values[0].get_row(0), vec![ScalarValue::Int64(-768)]);
    let requests = inner.metrics().unwrap().snapshot().get_requests;
    assert_eq!(table.read_morsel(&chosen[0], 100).unwrap(), values);
    assert_eq!(inner.metrics().unwrap().snapshot().get_requests, requests);
    // The immediate reread can share a completed flight while its disk write is pending.
    drop((table, reader));
    {
        let c = cache.clone();
        run_io(async move { c.close_warm().await }).unwrap();
    }
    drop(cache);
    let (warm, _, table) = open();
    let hits = warm.stats().unwrap().l2_hits;
    assert_eq!(table.read_morsel(&chosen[0], 100).unwrap(), values);
    assert_eq!(inner.metrics().unwrap().snapshot().get_requests, requests);
    assert!(warm.stats().unwrap().l2_hits > hits);
    drop(table);
    run_io(async move { warm.close_warm().await }).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_http_custom_extension_and_magic_do_not_list() {
    use std::sync::Mutex;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    let (schema, batches) = dataset(2, 5);
    let bytes = Arc::new(encode_file(&schema, &batches).unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received = requests.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut buffer = [0; 1024];
                let n = socket.read(&mut buffer).await.unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..n]);
            }
            let request = std::str::from_utf8(&request).unwrap();
            let mut parts = request.lines().next().unwrap().split_whitespace();
            let method = parts.next().unwrap();
            let target = parts.next().unwrap();
            let range = request.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case("range").then_some(value.trim())
            });
            received
                .lock()
                .unwrap()
                .push((target.to_owned(), range.map(str::to_owned)));
            let reply = if method == "HEAD" {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                )
            } else {
                let (start, end) = range
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let start = start.parse::<usize>().unwrap();
                let end = end.parse::<usize>().unwrap();
                let reply = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",
                    end - start + 1,
                    start,
                    end,
                    bytes.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.write_all(&bytes[start..=end]).await.unwrap();
                continue;
            };
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });

    tokio::task::spawn_blocking(move || {
        let registry = FormatRegistry::default();
        registry.register(Arc::new(BcolDriver::default())).unwrap();
        for path in ["/file.bcol", "/opaque?fixture=only"] {
            let uri = format!("http://{addr}{path}");
            let source =
                open_any_location_with_registry("bcol", &uri, Default::default(), &registry)
                    .unwrap();
            assert_eq!(
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value),
                Some(10)
            );
        }
    })
    .await
    .unwrap();
    let requests = requests.lock().unwrap();
    assert!(
        requests
            .iter()
            .all(|(path, _)| matches!(path.as_str(), "/file.bcol" | "/opaque?fixture=only"))
    );
    let opaque = requests
        .iter()
        .filter(|(path, _)| path.starts_with("/opaque"))
        .find_map(|(_, range)| range.as_deref());
    assert_eq!(opaque, Some("bytes=0-7"));
    server.abort();
}

#[test]
fn worker_applies_custom_stage_location_policy_before_decoding() {
    use goose_io::WorkerStorageProvider;
    use goose_io::encode_custom_stage_source;
    use goose_lakehouse::IoStorageProvider;

    let dir = TestDir::new("bcol-worker-policy");
    let outside = TestDir::new("bcol-worker-denied").join("data.bcol");
    let driver = Arc::new(BcolDriver::default());
    let registry = Arc::new(FormatRegistry::default());
    registry.register(driver.clone()).unwrap();
    let provider =
        IoStorageProvider::with_credentials(StorageCredentials::default().with_location_policy(
            LocationPolicy::confined(vec![dir.path().canonicalize().unwrap()]),
        ))
        .with_format_registry(registry);
    let (schema, _) = dataset(0, 0);
    for location in [outside.to_str().unwrap(), "http://127.0.0.1:1/data.bcol"] {
        let bytes =
            encode_custom_stage_source("bcol", Some(location), &[], HttpUrlPolicy::default())
                .unwrap();
        let error = provider
            .decode_stage_source("bcol", &schema, &bytes, Vec::new(), false)
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::AccessDenied);
    }
    assert_eq!(driver.decodes.load(Ordering::Relaxed), 0);
}

#[test]
fn worker_provider_registry_precedes_global_registry_and_can_fall_back() {
    use goose_io::WorkerStorageProvider;
    use goose_lakehouse::IoStorageProvider;
    use goose_lakehouse::LakehouseGlobalContext;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _scope = host.enter();
    let global = Arc::new(BcolDriver::default());
    LakehouseGlobalContext::of(&host)
        .format_registry()
        .register(global.clone())
        .unwrap();
    let local = Arc::new(BcolDriver::default());
    let registry = Arc::new(FormatRegistry::default());
    registry.register(local.clone()).unwrap();

    let dir = TestDir::new("bcol-worker-priority");
    let path = dir.join("table.bcol");
    let (schema, batches) = dataset(1, 2);
    std::fs::write(&path, encode_file(&schema, &batches).unwrap()).unwrap();
    let table = goose_lakehouse::open_any_location_for_host(
        &host,
        "table",
        path.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let payload = table.encode_stage_source(&[]).unwrap().unwrap();

    let provider = IoStorageProvider::default().with_format_registry(registry.clone());
    let opened = provider
        .decode_stage_source("table", &schema, &payload, Vec::new(), false)
        .unwrap();
    assert_eq!(
        opened
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(2)
    );
    assert_eq!(local.decodes.load(Ordering::Relaxed), 1);
    assert_eq!(global.decodes.load(Ordering::Relaxed), 0);

    assert!(registry.unregister("bcol").is_some());
    let opened = provider
        .decode_stage_source("table", &schema, &payload, Vec::new(), false)
        .unwrap();
    assert_eq!(
        opened
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(2)
    );
    assert_eq!(global.decodes.load(Ordering::Relaxed), 1);
}

#[test]
fn remote_custom_commit_and_opendal_store_enforce_write_and_staging_confinement() {
    use goose_io::OpenDalObjectStore;
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkWriteMode;

    let root = TestDir::new("bcol-remote-single-confinement");
    let canonical_root = root.path().canonicalize().unwrap();
    let outside = TestDir::new("bcol-remote-outside");
    let sibling = canonical_root.join("protected.bcol");
    let outside_file = outside.join("secret.bcol");
    std::fs::write(&sibling, b"protected").unwrap();
    std::fs::write(&outside_file, b"outside").unwrap();

    let registry = Arc::new(FormatRegistry::default());
    registry.register(Arc::new(BcolDriver::default())).unwrap();
    let policy = LocationPolicy::confined(vec![canonical_root.clone()]);
    let creds = StorageCredentials::default().with_location_policy(policy);
    let (schema, batches) = dataset(1, 1);
    let mut config = SinkConfig::new("s3://fixture-bucket/warehouse/out.bcol")
        .with_custom_driver("bcol")
        .with_format_registry(registry)
        .with_credentials(creds.clone());
    let local_template = SinkConfig::new(canonical_root.join("template.bcol"))
        .with_custom_driver("bcol")
        .with_format_registry(config.format_registry.clone().unwrap())
        .with_credentials(creds.clone());
    let staging =
        goose_lakehouse::staging_dir_for(&local_template.target_path, &goose_io::new_run_id());
    let mut writer =
        goose_lakehouse::DriverSinkWriter::new(local_template, schema, &staging, 0, 0).unwrap();
    writer.write_batch(&batches[0]).unwrap();
    let template = writer.finish().unwrap().staged_files.pop().unwrap();
    goose_lakehouse::cleanup_staging_dir(&staging);

    config.write_mode = SinkWriteMode::Append;
    let forged = goose_lakehouse::sink::StagedDataFile {
        staged_path: std::path::PathBuf::new(),
        relative_path: "part-0.data".into(),
        remote_uri: Some(sibling.to_string_lossy().into_owned()),
        ..template
    };
    assert!(
        goose_lakehouse::commit_custom_single_file(&config, vec![forged], || unreachable!())
            .is_err()
    );
    assert_eq!(std::fs::read(&sibling).unwrap(), b"protected");

    let store = OpenDalObjectStore::from_uri(sibling.to_str().unwrap(), creds).unwrap();
    for path in [&outside_file, &canonical_root] {
        let p = path.to_str().unwrap().to_owned();
        let st1 = store.clone();
        let p1 = p.clone();
        let st2 = store.clone();
        for result in [
            run_io(async move { st1.write_all(&p1, b"overwrite".to_vec()).await }),
            run_io(async move { st2.delete_object(&p).await }),
        ] {
            assert_eq!(result.unwrap_err().code, ErrorCode::AccessDenied);
        }
    }
    assert_eq!(std::fs::read(&outside_file).unwrap(), b"outside");
}

#[cfg(unix)]
#[test]
fn local_parquet_bounds_follow_same_length_in_place_writes() {
    let dir = TestDir::new("parquet-rewrite");
    let path = dir.join("data.parquet");
    let (schema, batches) = dataset(3, 1);
    let images = [1, 2].map(|i| {
        goose_io::write_parquet_file(&path, &schema, &batches[i..=i], 32).unwrap();
        std::fs::read(&path).unwrap()
    });
    assert_eq!(images[0].len(), images[1].len());
    let registry = FormatRegistry::default();
    // Reuse one inode and prebuilt images so consecutive opens can share a timestamp tick.
    for i in (0..2).cycle().take(16) {
        std::fs::write(&path, &images[i]).unwrap();
        let table = open_any_location_with_registry(
            "t",
            path.to_str().unwrap(),
            StorageCredentials::default(),
            &registry,
        )
        .unwrap();
        let id = i as i128 + 1;
        assert_eq!(table.integer_bounds("id"), Some((id, id)));
    }
}

#[cfg(unix)]
#[test]
fn local_parquet_snapshots_follow_files_and_authority() {
    let dir = TestDir::new("parquet-snapshot");
    let first = dir.join("a.parquet");
    let second = dir.join("b.parquet");
    let registry = FormatRegistry::default();
    let credentials = StorageCredentials::default();
    let write = |path: &std::path::Path, rows| {
        let (schema, batches) = dataset(1, rows);
        goose_io::write_parquet_file(path, &schema, &batches, 32).unwrap();
    };
    let open = |path: &std::path::Path, credentials| {
        open_any_location_with_registry("t", path.to_str().unwrap(), credentials, &registry)
    };
    let load = |path: &std::path::Path| open(path, credentials.clone()).unwrap();
    let host = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(None)
        .build();
    let _host = host.enter();
    write(&first, 5);
    let original = load(&dir);
    assert!(Arc::ptr_eq(&original, &load(&dir)));
    let single = load(&first);
    assert!(Arc::ptr_eq(&single, &load(&first)));
    let restricted = credentials
        .clone()
        .with_location_policy(LocationPolicy::confined(vec![
            dir.path().canonicalize().unwrap(),
        ]));
    assert!(!Arc::ptr_eq(&single, &open(&first, restricted).unwrap()));
    let denied = credentials
        .clone()
        .with_location_policy(LocationPolicy::confined(vec![]));
    assert!(open(&first, denied).is_err());
    let replacement = dir.join("staged");
    std::fs::copy(&first, &replacement).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_modified(first.metadata().unwrap().modified().unwrap())
        .unwrap();
    std::fs::rename(replacement, &first).unwrap();
    assert!(!Arc::ptr_eq(&single, &load(&first)));
    assert!(!Arc::ptr_eq(&original, &load(&dir)));
    write(&second, 7);
    assert_eq!(
        load(&dir)
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(12)
    );
    write(&first, 3);
    assert_eq!(
        load(&dir)
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(10)
    );
    std::fs::remove_file(&second).unwrap();
    assert_eq!(
        load(&dir)
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(3)
    );
    std::fs::write(&first, []).unwrap();
    assert!(open(&first, credentials.clone()).is_err());
    std::fs::remove_file(first).unwrap();
    assert!(open(&dir, credentials).is_err());
}

#[cfg(unix)]
#[test]
fn deleting_through_an_alias_releases_cached_readers() {
    let dir = TestDir::new("parquet-alias");
    let data = dir.join("data");
    let alias = dir.join("alias");
    std::fs::create_dir(&data).unwrap();
    std::os::unix::fs::symlink(&data, &alias).unwrap();
    let file = data.join("a.parquet");
    let (schema, batches) = dataset(1, 2);
    let registry = FormatRegistry::default();
    let host = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(None)
        .build();
    let _host = host.enter();
    for delete_dir in [false, true] {
        goose_io::write_parquet_file(&file, &schema, &batches, 32).unwrap();
        let uri = format!("file://{}", alias.join("a.parquet").display());
        let read =
            || open_any_location_with_registry("t", &uri, Default::default(), &registry).unwrap();
        let source = read();
        assert!(Arc::ptr_eq(&source, &read()));
        let weak = Arc::downgrade(&source);
        drop(source);
        assert!(weak.upgrade().is_some());
        if delete_dir {
            goose_lakehouse::delete_location_directory(data.to_str().unwrap(), &Default::default())
                .unwrap();
        } else {
            goose_lakehouse::delete_location_files(
                &[file.to_string_lossy().into_owned()],
                &Default::default(),
            )
            .unwrap();
        }
        assert!(weak.upgrade().is_none());
    }
}
