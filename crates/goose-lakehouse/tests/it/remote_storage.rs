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
use std::net::SocketAddr;
use std::sync::Arc;

use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::Value;
use serde_json::json;

use crate::common::TestDir;

#[expect(
    dead_code,
    reason = "The I/O and coordinator suites exercise different mock routes"
)]
#[path = "../../../goose-control/tests/it/common/mock_s3.rs"]
pub(crate) mod mock_s3;
use mock_s3::MockS3Server;

const BUCKET: &str = "fixture-bucket";
const EXPECTED_AK: &str = "fixture-access-key";
const EXPECTED_SK: &str = "fixture-secret-key";
const EXPECTED_TOKEN: &str = "fixture-session-token";

fn s3_creds(s3_addr: SocketAddr) -> StorageCredentials {
    let mut cfg = HashMap::new();
    cfg.insert("s3.endpoint".into(), format!("http://{s3_addr}"));
    cfg.insert("s3.region".into(), "us-east-1".into());
    cfg.insert("s3.access-key-id".into(), EXPECTED_AK.into());
    cfg.insert("s3.secret-access-key".into(), EXPECTED_SK.into());
    cfg.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(format!("s3://{BUCKET}"), cfg).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_loopback_secret_survives_confined_custom_scan_and_worker_decode() {
    use std::collections::BTreeMap;

    use goose_lakehouse::secrets::SecretRegistry;
    use goose_lakehouse::secrets::SecretSpec;
    use goose_vector::WorkerStorageProvider;

    use crate::format_spi::bcol::BcolDriver;
    use crate::format_spi::bcol::dataset;
    use crate::format_spi::bcol::encode_file;

    let (schema, batches) = dataset(1, 2);
    let data = encode_file(&schema, &batches).unwrap();
    let state = Arc::new(MockS3Server::new(HashMap::from([(
        "rows.bcol".into(),
        data,
    )])));
    let (addr, shutdown, handle) = mock_s3::start(state, BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let base = format!("s3://{BUCKET}");
        let location = format!("{base}/rows.bcol");
        let endpoint = format!("http://{addr}");
        let secret = SecretSpec::new(
            "operator",
            [
                ("type", "s3"),
                ("key_id", EXPECTED_AK),
                ("secret", EXPECTED_SK),
                ("endpoint", &endpoint),
                ("region", "us-east-1"),
                ("url_style", "path"),
                ("scope", &base),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
        )
        .unwrap();
        let policy = goose_io::LocationPolicy::confined(Vec::new());
        let credentials = secret
            .storage_credentials(&location)
            .unwrap()
            .with_location_policy(policy.clone());
        let mut secrets = SecretRegistry::default();
        secrets.insert(secret);
        let reader = goose_lakehouse::open_cached_reader_with_secrets(
            location.as_str(),
            &secrets,
            &policy,
            false,
        )
        .unwrap();
        assert_eq!(reader.read_range_sync(0, 8).unwrap(), "BCOL0001");

        let registry = Arc::new(goose_lakehouse::FormatRegistry::default());
        registry.register(Arc::new(BcolDriver::default())).unwrap();
        let source = goose_lakehouse::open_with_format(
            "fixture",
            &location,
            "bcol",
            &BTreeMap::new(),
            credentials,
            &registry,
        )
        .unwrap();
        let payload = source.encode_stage_source(&[]).unwrap().unwrap();
        let provider = goose_lakehouse::IoStorageProvider::with_credentials(
            StorageCredentials::default().with_location_policy(policy),
        )
        .with_format_registry(registry);
        let worker = provider
            .decode_stage_source(
                "fixture",
                &schema,
                &payload,
                source.storage_credentials_wire(),
                false,
            )
            .unwrap();
        let (morsels, _) = worker
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 2))
            .unwrap();
        assert_eq!(
            worker.read_morsel(&morsels[0], 2).unwrap()[0].get_row(0),
            batches[0].get_row(0)
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_sink_commit_sweeps_only_uncommitted_run_objects() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use goose_lakehouse::sink::DriverSinkWriter;
    use goose_lakehouse::sink::SinkConfig;
    use goose_lakehouse::sink::SinkFormat;
    use goose_lakehouse::sink::SinkWriteMode;
    use goose_lakehouse::sink::commit_sink;
    use goose_lakehouse::sink::staging_dir_for_location;
    use goose_vector::SinkRuntime;

    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(state.clone(), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::new_constant(ScalarValue::Int64(10), 1)],
        )
        .unwrap();
        let credentials = s3_creds(addr);
        let prefix = format!("s3://{BUCKET}/");
        {
            let location = format!("{prefix}iceberg");
            let config = SinkConfig {
                format: SinkFormat::Iceberg,
                write_mode: SinkWriteMode::Append,
                credentials: credentials.clone(),
                ..SinkConfig::new(&location)
            };
            let stage = |run, worker| {
                let staging = staging_dir_for_location(&location, run);
                let mut writer =
                    DriverSinkWriter::new(config.clone(), schema.clone(), staging, worker, 0)
                        .unwrap();
                writer.write_batch(&batch).unwrap();
                let outcome = writer.finish().unwrap();
                let key = outcome.staged_files[0]
                    .remote_uri
                    .as_deref()
                    .unwrap()
                    .strip_prefix(&prefix)
                    .unwrap()
                    .to_owned();
                (outcome, key)
            };
            let (accepted, committed_key) = stage("run-active", 0);
            let (_, fenced_key) = stage("run-active", 1);
            let (_, other_key) = stage("run-active-other", 1);
            assert!(state.objects.read().unwrap().contains_key(&fenced_key));
            assert_eq!(
                commit_sink(&config, &schema, vec![accepted])
                    .unwrap()
                    .rows_written,
                1
            );
            let objects = state.objects.read().unwrap();
            assert!(objects.contains_key(&committed_key));
            assert!(objects.contains_key(&other_key));
            assert!(!objects.contains_key(&fenced_key));
        }

        let spec = goose_ir::SinkSpec::new(
            format!("{prefix}cancelled/data.jsonl"),
            goose_ir::SinkFormat::Jsonl,
            goose_ir::SinkWriteMode::Overwrite,
        );
        let runtime = goose_lakehouse::IoStorageProvider::with_credentials(credentials);
        let staging = runtime.staging_dir_for(&spec.target_path, "cancelled");
        let mut writer = runtime
            .open_driver_writer(&spec, &schema, &staging, 0, 0)
            .unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        writer.set_cancelled(Some(cancelled.clone()));
        writer.write_batch(&batch).unwrap();
        cancelled.store(true, Ordering::Release);
        assert_eq!(
            writer.finish().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
        assert!(
            !state
                .objects
                .read()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("cancelled/"))
        );
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_overwrites_publish_staged_files_and_report_delete_errors() {
    use goose_lakehouse::sink::DriverSinkWriter;
    use goose_lakehouse::sink::SinkConfig;
    use goose_lakehouse::sink::SinkFormat;
    use goose_lakehouse::sink::cleanup_aborted_remote_sink;
    use goose_lakehouse::sink::commit_sink;
    use goose_lakehouse::sink::staging_dir_for_location;

    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (addr, shutdown, handle) = mock_s3::start(
        Arc::clone(&state),
        BUCKET,
        Some((EXPECTED_AK, EXPECTED_TOKEN)),
    )
    .await;
    let credentials = StorageCredentials::from_properties(
        format!("s3://{BUCKET}"),
        HashMap::from([
            ("s3.access-key-id".into(), EXPECTED_AK.into()),
            ("s3.secret-access-key".into(), EXPECTED_SK.into()),
            ("s3.session-token".into(), EXPECTED_TOKEN.into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.endpoint".into(), format!("http://{addr}")),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap();
    tokio::task::spawn_blocking(move || {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(10)]).unwrap()],
        )
        .unwrap();
        for (format, ext) in [
            (SinkFormat::Parquet, "parquet"),
            (SinkFormat::Csv, "csv"),
            (SinkFormat::Jsonl, "jsonl"),
        ] {
            let key = format!("lake/single.{ext}");
            let location = format!("s3://{BUCKET}/{key}");
            state
                .objects
                .write()
                .unwrap()
                .insert(key.clone(), b"prior object".to_vec());
            let config = SinkConfig {
                format: format.clone(),
                credentials: credentials.clone(),
                ..SinkConfig::new(&location)
            };
            let stage = |run: &str, attempt| {
                let staging =
                    staging_dir_for_location(&location, run).join(format!("w0-a{attempt}"));
                let mut writer =
                    DriverSinkWriter::new(config.clone(), schema.clone(), staging, 0, 0).unwrap();
                writer.write_batch(&batch).unwrap();
                writer.finish().unwrap()
            };
            let abandoned = stage(&format!("aborted-{ext}"), 0);
            assert_eq!(state.objects.read().unwrap()[&key], b"prior object");
            assert!(
                abandoned.staged_files[0]
                    .remote_uri
                    .as_ref()
                    .unwrap()
                    .contains(".goose-staged-")
            );
            cleanup_aborted_remote_sink(&config, &format!("aborted-{ext}"));
            assert_eq!(state.objects.read().unwrap()[&key], b"prior object");
            assert!(
                !state
                    .objects
                    .read()
                    .unwrap()
                    .keys()
                    .any(|key| key.contains(".goose-staged-"))
            );
            let run = format!("commit-{ext}");
            let stale = stage(&run, 0);
            let outcome = stage(&run, 1);
            assert_ne!(
                stale.staged_files[0].remote_uri,
                outcome.staged_files[0].remote_uri
            );
            let staged = outcome.staged_files[0]
                .remote_uri
                .as_ref()
                .unwrap()
                .strip_prefix(&format!("s3://{BUCKET}/"))
                .unwrap();
            let expected = state.objects.read().unwrap()[staged].clone();
            state.clear_get_log();
            let summary = commit_sink(&config, &schema, vec![outcome]).unwrap();
            assert_eq!(summary.rows_written, 1);
            assert_eq!(state.objects.read().unwrap()[&key], expected);
            assert!(state.recorded_gets().is_empty());
            assert!(
                !state
                    .objects
                    .read()
                    .unwrap()
                    .keys()
                    .any(|key| key.contains(".goose-staged-"))
            );

            let dir = format!("s3://{BUCKET}/lake/dataset-{ext}");
            let config = SinkConfig {
                format,
                credentials: credentials.clone(),
                ..SinkConfig::new(&dir)
            };
            {
                let foreign = format!("lake/dataset-{ext}/old.{ext}");
                state.insert(&foreign, b"prior data".to_vec());
                for table_name in [Some("events".into()), None] {
                    let target = SinkConfig {
                        table_name,
                        ..config.clone()
                    };
                    let error = commit_sink(&target, &schema, Vec::new()).unwrap_err();
                    assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
                    assert!(!goose_vector::IoError::sink_output_published(&error));
                    assert_eq!(state.objects.read().unwrap()[&foreign], b"prior data");
                }
                state.objects.write().unwrap().remove(&foreign);
            }
            let run = goose_io::new_run_id();
            let old = format!("lake/dataset-{ext}/part-{run}-w0-d0-00000.{ext}");
            state.insert(&old, b"prior data".to_vec());
            state.deny_delete.write().unwrap().insert(old.clone());
            let err = commit_sink(&config, &schema, Vec::new()).unwrap_err();
            assert!(goose_vector::IoError::sink_output_published(&err));
            assert_eq!(err.code, goose_ir::ErrorCode::AuthRequired);
            assert_eq!(state.objects.read().unwrap()[&old], b"prior data");
        }
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[test]
fn unhinted_catalog_metadata_is_never_selected_by_a_directory_scan() {
    use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
    let dir = TestDir::new("managed-metadata");
    for prefix in ["v00001", "catalog-v1"] {
        let metadata = dir.path().join(prefix);
        std::fs::create_dir(&metadata).unwrap();
        let staged = format!("{prefix}-12345678-1234-1234-1234-123456789012.metadata.json");
        std::fs::write(metadata.join(&staged), b"uncommitted").unwrap();
        let error = find_latest_metadata_file_with_version(&metadata).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
        assert!(error.message.contains("version-hint.text"));
        assert!(error.message.contains("committed metadata JSON"));
        let standalone = metadata.join("v1.metadata.json");
        std::fs::write(&standalone, b"committed").unwrap();
        assert_eq!(
            find_latest_metadata_file_with_version(&metadata).unwrap(),
            (1, standalone)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_readers_and_writer_resolve_highest_metadata_with_stale_hint() {
    use goose_io::OpenDalObjectStore;
    use goose_lakehouse::IcebergTableWriter;
    use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
    use goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store;
    let dir = TestDir::new("goose-iceberg-discovery");
    let root = dir.path().to_str().unwrap();
    let local_creds = StorageCredentials::default();
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let write = |replace| {
        IcebergTableWriter::create_empty_table_location(
            root,
            &schema,
            &[],
            2,
            replace,
            &local_creds,
        )
        .unwrap()
    };
    write(false);
    write(true);
    let meta = dir.path().join("metadata");
    let v2 = std::fs::read(meta.join("v2.metadata.json")).unwrap();
    std::fs::write(meta.join("version-hint.text"), "1").unwrap();
    let objects = ["v1.metadata.json", "v2.metadata.json", "version-hint.text"]
        .into_iter()
        .map(|name| {
            (
                format!("ice/metadata/{name}"),
                std::fs::read(meta.join(name)).unwrap(),
            )
        })
        .collect();
    let state = Arc::new(MockS3Server::new(objects));
    let (addr, shutdown, handle) = mock_s3::start(state.clone(), BUCKET, None).await;
    let uri = format!("s3://{BUCKET}/ice");
    let store = OpenDalObjectStore::from_uri(&uri, s3_creds(addr)).unwrap();
    let check = |version: u64, name: &str| {
        assert_eq!(
            find_latest_metadata_file_with_version(&meta).unwrap(),
            (version, meta.join(name))
        );
        let (remote_version, remote_path, _) = find_latest_metadata_location_in_store(&store, &uri)
            .unwrap()
            .unwrap();
        assert_eq!(
            (remote_version, remote_path),
            (version, format!("{uri}/metadata/{name}"))
        );
    };
    check(2, "v2.metadata.json");

    let put = |name: &str, bytes: &[u8]| {
        std::fs::write(meta.join(name), bytes).unwrap();
        state
            .objects
            .write()
            .unwrap()
            .insert(format!("ice/metadata/{name}"), bytes.to_vec());
    };
    let mut competing: Value = serde_json::from_slice(&v2).unwrap();
    competing["last-updated-ms"] = json!(competing["last-updated-ms"].as_i64().unwrap() + 1000);
    put(
        "00002-other.metadata.json",
        &serde_json::to_vec(&competing).unwrap(),
    );
    check(2, "00002-other.metadata.json");
    put(
        "00002-tie.metadata.json",
        &serde_json::to_vec(&competing).unwrap(),
    );
    check(2, "00002-tie.metadata.json");
    put("version-hint.text", b"v2.metadata.json");
    check(2, "v2.metadata.json");
    put("version-hint.text", b"1");
    assert!(write(true).ends_with("v3.metadata.json"));
    assert_eq!(std::fs::read(meta.join("v2.metadata.json")).unwrap(), v2);
    let (pinned, _, _) =
        find_latest_metadata_location_in_store(&store, &format!("{uri}/metadata/v1.metadata.json"))
            .unwrap()
            .unwrap();
    assert_eq!(pinned, 1);
    put("v4.metadata.json", b"incomplete");
    assert_eq!(
        goose_lakehouse::IcebergTableMetadata::load_from_table_dir(dir.path())
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
    assert_eq!(
        find_latest_metadata_location_in_store(&store, &uri)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
    for name in [
        "00002-other.metadata.json",
        "00002-tie.metadata.json",
        "v1.metadata.json",
        "v2.metadata.json",
        "v3.metadata.json",
        "v4.metadata.json",
    ] {
        std::fs::remove_file(meta.join(name)).unwrap();
        state
            .objects
            .write()
            .unwrap()
            .remove(&format!("ice/metadata/{name}"));
    }
    put("custom.metadata.json", &v2);
    put("version-hint.text", b"custom.metadata.json");
    check(0, "custom.metadata.json");
    put("version-hint.text", b"nested/custom.metadata.json");
    assert_eq!(
        find_latest_metadata_file_with_version(&meta)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
    assert_eq!(
        find_latest_metadata_location_in_store(&store, &uri)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::DataCorruption
    );
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_iceberg_replace_publishes_under_requested_root_when_location_differs() {
    use goose_io::OpenDalObjectStore;
    use goose_lakehouse::IcebergTableWriter;
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let dir = TestDir::new("goose-iceberg-replace-root");
    let local_creds = StorageCredentials::default();
    let v1_path = IcebergTableWriter::create_empty_table_location(
        dir.path().to_str().unwrap(),
        &schema,
        &[],
        2,
        false,
        &local_creds,
    )
    .unwrap();
    let mut v1_doc: Value = serde_json::from_slice(&std::fs::read(&v1_path).unwrap()).unwrap();
    // Simulate metadata copied to a new prefix whose internal `location` still names another URI.
    v1_doc["location"] = json!(format!("s3://{BUCKET}/original_root"));
    let v1_bytes = serde_json::to_vec(&v1_doc).unwrap();
    let objects = [("copied_root/metadata/v1.metadata.json".to_owned(), v1_bytes)]
        .into_iter()
        .collect();
    let state = Arc::new(MockS3Server::new(objects));
    let (addr, shutdown, handle) = mock_s3::start(state.clone(), BUCKET, None).await;
    let target_uri = format!("s3://{BUCKET}/copied_root");
    let published = IcebergTableWriter::create_empty_table_location(
        &target_uri,
        &schema,
        &[],
        2,
        true,
        &s3_creds(addr),
    )
    .unwrap();
    assert_eq!(published, format!("{target_uri}/metadata/v2.metadata.json"));
    {
        let guard = state.objects.read().unwrap();
        let v2_bytes = guard
            .get("copied_root/metadata/v2.metadata.json")
            .expect("v2 written under requested root");
        let v2_doc: Value = serde_json::from_slice(v2_bytes).unwrap();
        assert_eq!(
            v2_doc["location"].as_str(),
            Some(format!("s3://{BUCKET}/original_root").as_str())
        );
        assert_eq!(
            guard
                .get("copied_root/metadata/version-hint.text")
                .map(Vec::as_slice),
            Some(b"2".as_slice())
        );
        assert!(!guard.contains_key("original_root/metadata/v2.metadata.json"));
    }
    let store = OpenDalObjectStore::from_uri(&target_uri, s3_creds(addr)).unwrap();
    let (latest_ver, _, _) =
        goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store(
            &store,
            &target_uri,
        )
        .unwrap()
        .unwrap();
    assert_eq!(latest_ver, 2);
    shutdown.request_shutdown();
    handle.await.unwrap();
}

async fn read_http_headers(
    reader: &mut (impl tokio::io::AsyncBufRead + Unpin),
) -> std::io::Result<(Vec<u8>, usize)> {
    use tokio::io::AsyncBufReadExt;
    let mut head = Vec::new();
    let mut content_length = 0;
    loop {
        let start = head.len();
        if reader.read_until(b'\n', &mut head).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let line = &head[start..];
        if line == b"\r\n" {
            return Ok((head, content_length));
        }
        if let Ok(line) = std::str::from_utf8(line)
            && let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap();
        }
    }
}

struct PublishFaults {
    lost_response: std::sync::atomic::AtomicBool,
    denied_readback: Option<std::sync::atomic::AtomicBool>,
}

// Simulate a lost successful conditional PUT response without changing the shared S3 fixture.
async fn inject_publish_failure(
    socket: tokio::net::TcpStream,
    upstream: SocketAddr,
    faults: Arc<PublishFaults>,
) -> std::io::Result<()> {
    use std::sync::atomic::Ordering;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;

    let mut client = BufReader::new(socket);
    let (headers, len) = read_http_headers(&mut client).await?;
    let mut body = vec![0; len];
    client.read_exact(&mut body).await?;
    let mut server = BufReader::new(tokio::net::TcpStream::connect(upstream).await?);
    server.write_all(&headers).await?;
    server.write_all(&body).await?;
    let (mut response, len) = read_http_headers(&mut server).await?;
    let mut body = vec![
        0;
        if headers.starts_with(b"HEAD ") {
            0
        } else {
            len
        }
    ];
    server.read_exact(&mut body).await?;
    let request_line = headers.split(|&byte| byte == b'\n').next().unwrap();
    let metadata = b"/metadata/v1.metadata.json";
    let is_metadata = request_line
        .windows(metadata.len())
        .any(|part| part == metadata);
    let fault = if is_metadata
        && request_line.starts_with(b"PUT ")
        && response.starts_with(b"HTTP/1.1 200")
        && !faults.lost_response.swap(true, Ordering::AcqRel)
    {
        Some(("503 Service Unavailable", "ServiceUnavailable"))
    } else if is_metadata
        && request_line.starts_with(b"GET ")
        && faults.lost_response.load(Ordering::Acquire)
    {
        faults.denied_readback.as_ref().map(|denied| {
            denied.store(true, Ordering::Release);
            ("403 Forbidden", "AccessDenied")
        })
    } else {
        None
    };
    if let Some((status, code)) = fault {
        let error = format!(
            "<Error><Code>{code}</Code><Message>Injected publish failure</Message></Error>"
        );
        response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n",
            error.len()
        )
        .into_bytes();
        body = error.into_bytes();
    }
    response.truncate(response.len() - 2);
    response.extend_from_slice(b"Connection: close\r\n\r\n");
    client.write_all(&response).await?;
    client.write_all(&body).await?;
    client.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_iceberg_retains_artifacts_when_publish_response_is_lost() {
    assert_remote_publish_retention(PublishCheck::Verified).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_iceberg_ambiguous_publish_keeps_worker_file_after_abort_cleanup() {
    assert_remote_publish_retention(PublishCheck::Ambiguous).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_iceberg_create_replay_preserves_published_worker_files() {
    assert_remote_publish_retention(PublishCheck::ReplayCreate).await;
}

enum PublishCheck {
    Verified,
    Ambiguous,
    ReplayCreate,
}

async fn assert_remote_publish_retention(check: PublishCheck) {
    let deny_readback = matches!(check, PublishCheck::Ambiguous);
    let replay_create = matches!(check, PublishCheck::ReplayCreate);
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use goose_lakehouse::IcebergTableWriter;
    use goose_lakehouse::SinkWriteMode;
    use goose_lakehouse::iceberg::writer::IcebergStagedFile;
    use goose_lakehouse::sink::SinkConfig;
    use goose_lakehouse::sink::SinkFormat;
    use goose_lakehouse::sink::cleanup_aborted_remote_sink;

    let state = Arc::new(MockS3Server::new(HashMap::new()));
    let (upstream, shutdown, server) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let faults = Arc::new(PublishFaults {
        lost_response: AtomicBool::new(false),
        denied_readback: deny_readback.then(AtomicBool::default),
    });
    let proxy_faults = faults.clone();
    let proxy = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let faults = proxy_faults.clone();
            tokio::spawn(async move {
                let _ = inject_publish_failure(socket, upstream, faults).await;
            });
        }
    });
    let credentials = s3_creds(proxy_addr);
    let dir = TestDir::new("iceberg-ambiguous-publish");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap()],
    )
    .unwrap();
    let staged_path = dir.path().join("rows.parquet");
    goose_io::write_parquet_file(&staged_path, &schema, std::slice::from_ref(&batch), 10).unwrap();
    let (result, worker_key) = tokio::task::spawn_blocking(move || {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host_guard = host.enter();
        let location = format!("s3://{BUCKET}/lost-response");
        let run_id = goose_io::new_run_id();
        let config = SinkConfig {
            format: SinkFormat::Iceberg,
            format_version: 2,
            credentials: credentials.clone(),
            ..SinkConfig::new(&location)
        };
        let mut file = IcebergStagedFile {
            bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
            staged_path,
            relative_name: "rows.parquet".into(),
            partition_values: HashMap::new(),
            rows_written: 1,
            remote_uri: None,
            precomputed_stats: None,
        };
        let commit = |mode, staged_file: &IcebergStagedFile| {
            IcebergTableWriter::commit_parquet_files_location(
                &location,
                &schema,
                &[],
                std::slice::from_ref(staged_file),
                mode,
                2,
                &credentials,
            )
        };
        if deny_readback || replay_create {
            let staging = goose_lakehouse::staging_dir_for_location(&location, &run_id);
            let mut writer = goose_lakehouse::DriverSinkWriter::new(
                config.clone(),
                schema.clone(),
                &staging,
                0,
                0,
            )
            .unwrap();
            writer.write_batch(&batch).unwrap();
            let staged = writer.finish().unwrap().staged_files.pop().unwrap();
            file.relative_name = staged.relative_path;
            file.bytes_written = staged.bytes_written;
            file.remote_uri = staged.remote_uri;
            assert_eq!(
                commit(SinkWriteMode::Append, &file).unwrap_err().code,
                goose_ir::ErrorCode::Internal
            );
            file.precomputed_stats = staged.iceberg_footer_stats;
        }
        let result = commit(
            if replay_create {
                SinkWriteMode::ErrorIfExists
            } else {
                SinkWriteMode::Append
            },
            &file,
        );
        if replay_create {
            assert!(result.is_ok());
            assert_eq!(
                commit(SinkWriteMode::ErrorIfExists, &file)
                    .unwrap_err()
                    .code,
                goose_ir::ErrorCode::CasConflict,
            );
        }
        if deny_readback {
            let err = result
                .as_ref()
                .expect_err("a failed verification must report uncertainty");
            assert_eq!(err.code, goose_ir::ErrorCode::CommitUnknown, "{err:?}");
            assert!(!err.code.is_retryable());
            assert!(err.message.contains("snapshot_id="), "{err:?}");
        }
        if deny_readback || replay_create {
            cleanup_aborted_remote_sink(&config, &run_id);
        }
        let worker_key = file.remote_uri.map(|uri| {
            uri.strip_prefix(&format!("s3://{BUCKET}/"))
                .unwrap()
                .to_owned()
        });
        (result, worker_key)
    })
    .await
    .unwrap();
    assert!(faults.lost_response.load(Ordering::Acquire));
    {
        let objects = state.objects.read().unwrap();
        assert!(objects.contains_key("lost-response/metadata/v1.metadata.json"));
        if let Some(denied) = &faults.denied_readback {
            assert!(
                denied.load(Ordering::Acquire),
                "expected a failed verification GET"
            );
        } else {
            assert_eq!(result.unwrap().committed_files.len(), 1);
            assert_eq!(objects["lost-response/metadata/version-hint.text"], b"1");
        }
        if let Some(worker_key) = worker_key {
            assert!(
                objects.contains_key(&worker_key),
                "abort cleanup deleted the published worker file"
            );
        } else {
            assert!(
                objects
                    .keys()
                    .any(|name| name.starts_with("lost-response/data/")
                        && name.ends_with("/rows.parquet"))
            );
        }
        assert!(
            objects
                .keys()
                .filter(
                    |name| name.starts_with("lost-response/metadata/") && name.ends_with(".avro")
                )
                .count()
                >= 2
        );
    }
    assert_eq!(state.delete_requests.load(Ordering::Acquire), 0);
    proxy.abort();
    shutdown.request_shutdown();
    server.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn builtin_s3_prefix_precedes_custom_magic_and_opaque_object_can_probe() {
    use goose_io::ParquetTableSource;
    use goose_lakehouse::FormatRegistry;
    use goose_lakehouse::open_any_location_with_registry;

    use crate::format_spi::bcol::BcolDriver;
    use crate::format_spi::bcol::BcolSource;
    use crate::format_spi::bcol::dataset;
    use crate::format_spi::bcol::encode_file;

    let dir = TestDir::new("spi-s3-prefix");
    let parquet = dir.join("part.parquet");
    let (schema, batches) = dataset(2, 9);
    goose_io::write_parquet_file(&parquet, &schema, &batches, 32).unwrap();
    let state = Arc::new(MockS3Server::new(HashMap::from([
        (
            "lake/prices/part.parquet".into(),
            std::fs::read(parquet).unwrap(),
        ),
        (
            "lake/opaque".into(),
            encode_file(&schema, &batches).unwrap(),
        ),
    ])));
    let (addr, shutdown, handle) = mock_s3::start(state, BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let driver = Arc::new(BcolDriver::default());
        let registry = FormatRegistry::default();
        registry.register(driver.clone()).unwrap();
        let credentials = s3_creds(addr);
        let source = open_any_location_with_registry(
            "prices",
            &format!("s3://{BUCKET}/lake/prices"),
            credentials.clone(),
            &registry,
        )
        .unwrap();
        assert!(source.as_any().is::<ParquetTableSource>());
        assert_eq!(driver.opens.load(std::sync::atomic::Ordering::Relaxed), 0);
        let source = open_any_location_with_registry(
            "opaque",
            &format!("s3://{BUCKET}/lake/opaque"),
            credentials,
            &registry,
        )
        .unwrap();
        assert!(source.as_any().is::<BcolSource>());
        assert_eq!(
            source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            Some(18)
        );
        assert_eq!(driver.opens.load(std::sync::atomic::Ordering::Relaxed), 1);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_custom_single_file_rejects_unowned_s3_staging_uri_without_deleting_it() {
    use goose_lakehouse::FormatRegistry;
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkWriteMode;
    use goose_lakehouse::sink::StagedDataFile;

    use crate::format_spi::bcol::BcolDriver;
    use crate::format_spi::bcol::dataset;

    let sibling_key = "warehouse/orders/part-0.bcol";
    let state = Arc::new(MockS3Server::new(HashMap::from([(
        sibling_key.to_owned(),
        br"protected sibling".to_vec(),
    )])));
    let (addr, shutdown, handle) = mock_s3::start(state.clone(), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let dir = TestDir::new("bcol-s3-confinement");
        let registry = Arc::new(FormatRegistry::default());
        registry.register(Arc::new(BcolDriver::default())).unwrap();
        let (schema, batches) = dataset(1, 1);
        let template_cfg = SinkConfig::new(dir.join("template.bcol"))
            .with_custom_driver("bcol")
            .with_format_registry(registry.clone());
        let staging =
            goose_lakehouse::staging_dir_for(&template_cfg.target_path, &goose_io::new_run_id());
        let mut writer =
            goose_lakehouse::DriverSinkWriter::new(template_cfg, schema, &staging, 0, 0).unwrap();
        writer.write_batch(&batches[0]).unwrap();
        let template = writer.finish().unwrap().staged_files.pop().unwrap();
        goose_lakehouse::cleanup_staging_dir(&staging);

        let mut config = SinkConfig::new(format!("s3://{BUCKET}/warehouse/out.bcol"))
            .with_custom_driver("bcol")
            .with_format_registry(registry)
            .with_credentials(s3_creds(addr));
        let forged = StagedDataFile {
            staged_path: std::path::PathBuf::new(),
            relative_path: "part-0.data".into(),
            remote_uri: Some(format!("s3://{BUCKET}/{sibling_key}")),
            ..template
        };
        for mode in [SinkWriteMode::Overwrite, SinkWriteMode::Append] {
            config.write_mode = mode;
            assert!(
                goose_lakehouse::commit_custom_single_file(&config, vec![forged.clone()], || {
                    unreachable!()
                })
                .is_err()
            );
        }
    })
    .await
    .unwrap();
    assert!(state.objects.read().unwrap().contains_key(sibling_key));
    shutdown.request_shutdown();
    handle.await.unwrap();
}

fn csv_upload(
    addr: SocketAddr,
    rows: usize,
    width: usize,
) -> goose_lakehouse::sink::DriverSinkOutcome {
    try_csv_upload(addr, rows, width, None).unwrap()
}

fn try_csv_upload(
    addr: SocketAddr,
    rows: usize,
    width: usize,
    cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> exn::Result<goose_lakehouse::sink::DriverSinkOutcome, goose_io::IoError> {
    use goose_lakehouse::sink::DriverSinkWriter;
    use goose_lakehouse::sink::SinkConfig;
    use goose_lakehouse::sink::SinkFormat;
    use goose_lakehouse::sink::staging_dir_for_location;
    use goose_vector::SinkDriverWriter;

    struct Ready(std::sync::mpsc::Sender<()>);
    impl goose_vector::IoSignalWaker for Ready {
        fn wake(&self) {
            let _ = self.0.send(());
        }
    }
    let location = format!("s3://{BUCKET}/output");
    let config = SinkConfig {
        format: SinkFormat::Csv,
        credentials: s3_creds(addr),
        ..SinkConfig::new(&location)
    };
    let schema = Schema::new(vec![Field::new("v", DataType::Utf8, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(
            ScalarValue::Utf8("x".repeat(width)),
            rows,
        )],
    )
    .unwrap();
    let stage = staging_dir_for_location(&location, "upload");
    let mut writer = DriverSinkWriter::new(config, schema, stage, 0, 0).unwrap();
    writer.set_cancelled(cancel);
    writer.set_io_wait(|signal, observed| {
        let (tx, rx) = std::sync::mpsc::channel();
        if signal.subscribe(Arc::new(Ready(tx)), observed) {
            rx.recv_timeout(std::time::Duration::from_secs(10))
                .expect("upload must wake its driver");
        }
        Ok(())
    });
    writer.write_batch(&batch)?;
    writer.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_sink_aborts_multipart_and_wakes_driver() {
    use std::time::Duration;
    for deadline in [None, Some(3000)] {
        let dir = TestDir::new("interrupted_sink");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(s1::Stats::new());
        let config = s1::Config {
            bucket: BUCKET.into(),
            root: dir.path().to_owned(),
            min_part_size: s1::DEFAULT_MIN_PART_SIZE,
            faults: s1::ReadFaults {
                write_bytes_per_second: 64 << 10,
                ..Default::default()
            },
        };
        let server = tokio::spawn(s1::serve(config, listener, stats.clone()));
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel = flag.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _scope = goose_vector::QueryDeadline::after_ms(deadline).enter();
            try_csv_upload(addr, 2304, 8192, Some(cancel)).expect_err("interrupted upload")
        });
        if deadline.is_none() {
            tokio::time::timeout(Duration::from_secs(10), async {
                while stats.snapshot(None)["by_request_type"]["multipart_init"]["requests"] != 1 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
        let error = tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled, "{error:?}");
        let counters = &stats.snapshot(None)["by_request_type"];
        assert_eq!(counters["multipart_abort"]["requests"], 1, "{counters}");
        assert_eq!(counters["multipart_complete"]["requests"], 0);
        assert!(
            std::fs::read_dir(dir.join("output"))
                .unwrap()
                .next()
                .is_none()
        );
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn throttled_sink_streams_multiple_parts_and_wakes_driver() {
    let dir = TestDir::new("multipart_sink");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(s1::Stats::new());
    let config = s1::Config {
        bucket: BUCKET.into(),
        root: dir.path().to_owned(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: s1::ReadFaults {
            write_bytes_per_second: 20 << 20,
            ..Default::default()
        },
    };
    let server = tokio::spawn(s1::serve(config, listener, stats.clone()));
    let outcome = tokio::task::spawn_blocking(move || csv_upload(addr, 2304, 8192))
        .await
        .unwrap();
    assert_eq!(outcome.bytes_written, 2 + 2304 * 8193);
    let counters = &stats.snapshot(None)["by_request_type"];
    assert_eq!(counters["multipart_complete"]["requests"], 1);
    assert_eq!(counters["upload_part"]["requests"], 3);
    let path = dir
        .join("output")
        .join(&outcome.staged_files[0].relative_path);
    assert_eq!(
        std::fs::metadata(path).unwrap().len(),
        outcome.bytes_written
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_put_replays_identical_bytes_after_slow_down() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut first = None;
        for attempt in 0..=4 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let (headers, len) = read_http_headers(&mut reader).await.unwrap();
            let mut data = vec![0; len];
            reader.read_exact(&mut data).await.unwrap();
            assert_eq!(data, b"v\nxxx\n");
            let line = String::from_utf8(headers)
                .unwrap()
                .lines()
                .next()
                .unwrap()
                .to_owned();
            assert!(line.starts_with("PUT "));
            assert_eq!(&line, first.get_or_insert(line.clone()));
            let (status, body) = if attempt < 4 {
                (
                    "503 Service Unavailable",
                    "<Error><Code>SlowDown</Code></Error>",
                )
            } else {
                ("200 OK", "")
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nRetry-After: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            reader
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });
    let out = tokio::task::spawn_blocking(move || csv_upload(addr, 1, 3))
        .await
        .unwrap();
    assert_eq!(out.rows_written, 1);
    server.await.unwrap();
}

/// A worker reads the footer named by a `.goose` stage descriptor in one request, and later
/// stages over the same file reuse the decoded footer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn goose_stage_workers_read_each_footer_once() {
    use std::sync::atomic::Ordering;

    use goose_lakehouse::GooseFileWriter;
    use goose_lakehouse::GooseTableSource;
    use goose_lakehouse::GooseWriteOptions;
    use goose_vector::TableSource;

    let dir = TestDir::new("goose_stage_footer");
    let path = dir.path().join("rows.goose");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mut writer = GooseFileWriter::create(
        &path,
        &schema,
        GooseWriteOptions {
            stripe_rows: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let ids: Vec<_> = (0..2_000).map(ScalarValue::Int64).collect();
    writer
        .write_batch(
            &RowVector::new(
                Arc::new(schema.clone()),
                vec![Vector::from_scalars(&DataType::Int64, &ids).unwrap()],
            )
            .unwrap(),
        )
        .unwrap();
    writer.finish().unwrap();
    let state = Arc::new(MockS3Server::new(HashMap::from([(
        "rows.goose".into(),
        std::fs::read(&path).unwrap(),
    )])));
    let (addr, shutdown, handle) = mock_s3::start(Arc::clone(&state), BUCKET, None).await;
    tokio::task::spawn_blocking(move || {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _host_guard = host.enter();
        let credentials = s3_creds(addr);
        let source = GooseTableSource::open_location(
            "t",
            &format!("s3://{BUCKET}/rows.goose"),
            credentials.clone(),
        )
        .unwrap();
        let payload = source.encode_stage_source(&[]).unwrap().unwrap();
        assert!(payload.len() < 4 << 10, "{}", payload.len());
        let requests = || {
            (
                state.get_requests.load(Ordering::Relaxed),
                state.head_requests.load(Ordering::Relaxed),
            )
        };
        let open = || {
            goose_lakehouse::test_utils::stage_scan::decode_stage_source(
                "t",
                &schema,
                &payload,
                credentials.to_wire_entries(),
            )
            .unwrap()
        };
        let before = requests();
        let worker = open();
        let opened = requests();
        assert!(opened.0 - before.0 <= 1 && opened.1 == before.1);
        assert_eq!(worker.row_count_upper_bound(), Some(2_000));
        assert_eq!(
            worker
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1_024))
                .unwrap()
                .0
                .len(),
            2_000
        );
        let bytes = state.bytes_served.load(Ordering::Relaxed);
        open();
        assert_eq!(requests(), (opened.0 + 1, opened.1));
        assert_eq!(
            state.bytes_served.load(Ordering::Relaxed) - bytes,
            goose_format::file::FILE_TRAILER_BYTES as u64
        );

        let filter = [goose_ir::col("id").eq(goose_ir::lit(1_234_i64))];
        let (morsels, _) = worker
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 1_024))
            .unwrap();
        assert_eq!(morsels.len(), 1);
        let rows = worker.read_morsel(&morsels[0], 1_024).unwrap();
        assert_eq!(rows[0].get_row(0), [ScalarValue::Int64(1_234)]);
    })
    .await
    .unwrap();
    shutdown.request_shutdown();
    handle.await.unwrap();
}
