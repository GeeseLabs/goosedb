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
use std::sync::Arc;

use goose_io::credentials::StorageCredentials;
use goose_io::object_store::ObjectStore;
use goose_io::opendal_store::OpenDalObjectStore;
use goose_io::opendal_store::is_remote_uri;
use goose_io::opendal_store::local_path_from_location;
use goose_io::opendal_store::redact_uri;
use goose_io::test_utils::credentials::ScopedGrantTestExt;
use goose_io::test_utils::opendal_store::OpenDalObjectStoreTestExt;
use goose_io::test_utils::opendal_store::map_opendal_error;
use goose_io::test_utils::opendal_store::uri::ParsedScheme;
use goose_io::test_utils::opendal_store::uri::parse_location;
use goose_ir::ErrorCode;
use opendal::ErrorKind;

#[test]
fn service_errors_keep_diagnostics_without_echoed_credentials() {
    use goose_io::test_utils::opendal_store::service_detail;

    assert_eq!(
        service_detail(
            "<Error><Code>Denied</Code><Message>write failed</Message><AccessKeyId>private</AccessKeyId></Error>"
        ),
        "Denied write failed"
    );
    assert_eq!(
        service_detail(
            r#"{"error":{"code":500,"message":"write failed","SecretAccessKey":"private"}}"#
        ),
        "500 write failed"
    );
    assert_eq!(
        service_detail(r#"{"error":"rejected","SessionToken":"private"}"#),
        "rejected"
    );
    for field in [
        "Authorization: private",
        "X-Amz-Security-Token: private",
        "X-Amz-Credential=private",
        "x-amz-signature=private",
        "<AccessKeyId>private</AccessKeyId>",
        "SecretAccessKey: private",
        r#""SessionToken":"private""#,
        "Bearer private",
        "Basic private",
        "AWS4-HMAC-SHA256 Credential=private",
        "sig=private",
        "token=private",
    ] {
        let safe = service_detail(&format!("rejected {field}"));
        assert!(safe.starts_with("rejected") && !safe.contains("private"));
    }
    let uri = format!("custom://{}@host/path", "private".repeat(200));
    assert_eq!(
        service_detail(&format!("denied {uri}")),
        "denied custom://host/path"
    );
}

fn try_read_headers(reader: &mut impl std::io::BufRead) -> Option<String> {
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        match reader.read_line(&mut headers) {
            Ok(0) | Err(_) => return None,
            Ok(_) => {}
        }
    }
    Some(headers)
}

fn read_headers(reader: &mut impl std::io::BufRead) -> String {
    try_read_headers(reader).expect("complete HTTP request headers")
}

#[test]
fn try_read_headers_handles_early_eof_and_connection_reset() {
    use std::io::BufReader;
    use std::io::Cursor;
    use std::io::Error;
    use std::io::ErrorKind;
    use std::io::Read;

    struct ResetAfterPartial {
        partial: &'static [u8],
        sent: bool,
    }

    impl Read for ResetAfterPartial {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if !self.sent {
                self.sent = true;
                let n = self.partial.len().min(buf.len());
                buf[..n].copy_from_slice(&self.partial[..n]);
                return Ok(n);
            }
            Err(Error::new(ErrorKind::ConnectionReset, "peer reset"))
        }
    }

    let complete = "PUT /part HTTP/1.1\r\nHost: localhost\r\n\r\n";
    assert_eq!(
        try_read_headers(&mut Cursor::new(complete.as_bytes())).as_deref(),
        Some(complete)
    );
    assert_eq!(try_read_headers(&mut Cursor::new(b"".as_slice())), None);
    assert_eq!(
        try_read_headers(&mut Cursor::new(
            b"PUT /part HTTP/1.1\r\nHost: localhost\r\n".as_slice()
        )),
        None
    );
    let mut immediate_reset = BufReader::new(ResetAfterPartial {
        partial: b"",
        sent: true,
    });
    assert_eq!(try_read_headers(&mut immediate_reset), None);
    let mut partial_reset = BufReader::new(ResetAfterPartial {
        partial: b"PUT /part HTTP/1.1\r\n",
        sent: false,
    });
    assert_eq!(try_read_headers(&mut partial_reset), None);
}

fn fixture_s3(endpoint: String) -> OpenDalObjectStore {
    let credentials = StorageCredentials::from_properties(
        "s3://fixture-bucket",
        HashMap::from([
            ("s3.endpoint".into(), endpoint),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.access-key-id".into(), "fixture".into()),
            ("s3.secret-access-key".into(), "fixture".into()),
        ]),
    )
    .unwrap();
    OpenDalObjectStore::with_credentials(credentials)
}

// Serve the same protocol script to the signed-URL and plain HTTP readers.
fn range_server(
    request_range: &'static str,
    responses: &'static [(&str, &str, &[u8])],
    versioned: bool,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::BufReader;
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/data", listener.local_addr().unwrap());
    let peer = std::thread::spawn(move || {
        for &(status, range, body) in responses {
            let (mut socket, _) = listener.accept().unwrap();
            let headers = read_headers(&mut BufReader::new(&socket));
            assert!(
                headers
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case(request_range)),
                "{headers}"
            );
            write!(socket, "HTTP/1.1 {status}\r\n").unwrap();
            if !range.is_empty() {
                write!(socket, "Content-Range: {range}\r\n").unwrap();
            }
            if versioned {
                write!(socket, "ETag: \"{}\"\r\n", blake3::hash(body)).unwrap();
                write!(socket, "Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n").unwrap();
            }
            write!(
                socket,
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            socket.write_all(body).unwrap();
        }
    });
    (url, peer)
}

#[test]
fn get_only_signed_url_recovers_size_from_the_representation() {
    use std::io::BufReader;
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "http://{}/data?view=fixture",
        listener.local_addr().unwrap()
    );
    let peer = std::thread::spawn(move || {
        for (method, status, range) in [
            ("HEAD", "403 Forbidden", ""),
            ("GET", "206 Partial Content", "BYTES 0-0/4096"),
            ("HEAD", "405 Method Not Allowed", ""),
            ("GET", "416 Range Not Satisfiable", "bytes */0"),
            ("HEAD", "501 Not Implemented", ""),
            ("GET", "206 Partial Content", "bytes 1-1/4096"),
            ("HEAD", "405 Method Not Allowed", ""),
            ("GET", "206 Partial Content", "Bytes 0-0/256"),
        ] {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_headers(&mut BufReader::new(&socket));
            assert!(request.starts_with(method));
            if method == "GET" {
                assert!(request.to_ascii_lowercase().contains("range: bytes=0-0"));
            }
            write!(socket, "HTTP/1.1 {status}\r\nContent-Range: {range}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        }
    });
    let store = OpenDalObjectStore::from_uri(&url, Default::default()).unwrap();
    for expected in [4096, 0] {
        let st = store.clone();
        let u = url.clone();
        assert_eq!(
            goose_io::run_io(async move { st.http_direct_head(&u).await })
                .unwrap()
                .0,
            expected
        );
    }
    {
        let st = store.clone();
        let u = url.clone();
        assert!(goose_io::run_io(async move { st.http_direct_head(&u).await }).is_err());
    }
    let plain = url.split_once('?').unwrap().0.to_owned();
    let st = store.clone();
    assert_eq!(
        goose_io::run_io(async move { st.file_len(&plain).await }).unwrap(),
        256
    );
    peer.join().unwrap();
}

#[test]
fn direct_http_ranges_retry_and_enforce_the_requested_length() {
    let (plain, peer) = range_server(
        "Range: bytes=2-3",
        &[
            ("503 Service Unavailable", "bytes 2-3/6", b""),
            ("206 Partial Content", "bytes 2-3/6", b"cd"),
            ("200 OK", "bytes 2-3/6", b"abcdef"),
            ("206 Partial Content", "bytes 2-3/6", b"c"),
            ("206 Partial Content", "bytes 2-3/6", b"cde"),
            ("204 No Content", "bytes 2-3/6", b""),
            ("206 Partial Content", "bytes 0-1/6", b"ab"),
            ("206 Partial Content", "bytes 0-1/6", b"ab"),
        ],
        false,
    );
    let url = format!("{plain}?view=fixture");
    let store = OpenDalObjectStore::from_uri(&url, Default::default()).unwrap();
    let budget =
        goose_vector::ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    budget
        .set_read_limits(goose_vector::ReadLimits {
            max_inflight: std::num::NonZeroU32::new(1),
            ..Default::default()
        })
        .unwrap();
    let _scope = budget.enter();
    for _ in 0..2 {
        let st = store.clone();
        let u = url.clone();
        let result = goose_io::run_io(async move { st.get_range(&u, 2, 2).await }).unwrap();
        assert_eq!(&result[..], b"cd");
    }
    for _ in 0..3 {
        let st = store.clone();
        let u = url.clone();
        let error = goose_io::run_io(async move { st.get_range(&u, 2, 2).await }).unwrap_err();
        assert_eq!(error.code, ErrorCode::Transport);
        assert!(!error.message.contains("view=fixture"));
    }
    // Correct length with the wrong offset must fail through both transports.
    for key in [&url, &plain] {
        let st = store.clone();
        let k = key.clone();
        let error = goose_io::run_io(async move { st.get_range(&k, 2, 2).await }).unwrap_err();
        assert_eq!(error.code, ErrorCode::Transport);
    }
    peer.join().unwrap();
}

#[test]
fn mutable_goose_objects_and_signed_urls_do_not_use_version_leases() {
    let store = OpenDalObjectStore::new();
    for key in [
        "s3://bucket/table.GOOSE",
        "s3a://bucket/table%2eGOOSE",
        "s3://bucket/escaped%3Fname%2eGOOSE",
        "https://sample.example/table%2egOoSE",
        "https://sample.example/data?sig=fixture",
        "file:///tmp/table.goose",
    ] {
        assert_eq!(store.version_lease_ttl(key), None, "{key}");
    }
    assert!(
        store
            .version_lease_ttl("s3://bucket/immutable.parquet")
            .is_some()
    );
}

#[tokio::test]
async fn conditional_failures_evict_the_cached_version() {
    use std::io::BufReader;
    use std::io::Write as _;

    let context = goose_ir::GlobalContext::isolated().build();
    let _global = context.enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let responses = [
        ("HEAD", "200 OK", 8, b"".as_slice()),
        (
            "PUT",
            "412 Precondition Failed",
            0,
            b"<Error><Code>PreconditionFailed</Code></Error>",
        ),
        ("HEAD", "200 OK", 13, b""),
        (
            "GET",
            "404 Not Found",
            0,
            b"<Error><Code>NoSuchKey</Code></Error>",
        ),
        ("HEAD", "200 OK", 21, b""),
        ("HEAD", "200 OK", 24, b""),
    ];
    let peer = std::thread::spawn(move || {
        for (method, status, object_len, body) in responses {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_headers(&mut BufReader::new(&socket));
            assert!(
                request.starts_with(&format!("{method} /fixture-bucket/object ")),
                "{request}"
            );
            if method == "PUT" || method == "GET" {
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("if-match: \"obsolete\"")
                );
            }
            let content_len = if method == "HEAD" {
                object_len
            } else {
                body.len()
            };
            write!(
                socket,
                "HTTP/1.1 {status}\r\nContent-Length: {content_len}\r\n"
            )
            .unwrap();
            if object_len < 21 {
                write!(socket, "ETag: \"generation-{object_len}\"\r\n").unwrap();
            }
            socket
                .write_all(b"Content-Type: application/xml\r\nConnection: close\r\n\r\n")
                .unwrap();
            socket.write_all(body).unwrap();
        }
    });
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let origin = std::sync::Arc::new(fixture_s3(endpoint));
    let cache_dir = std::env::temp_dir().join(goose_io::new_run_id());
    let cache = std::sync::Arc::new(
        goose_io::caching::CachingObjectStore::open_for_host(
            std::sync::Arc::clone(&host),
            &cache_dir,
            &goose_io::caching::CacheSettings {
                cache_disk_bytes: 32 << 20,
                cache_l1_bytes: 2 << 20,
                cache_memory_bytes: 96 << 20,
                ..Default::default()
            },
            origin.clone(),
        )
        .await
        .unwrap(),
    );
    let io = goose_io::IoGlobalContext::of(&host);
    goose_io::caching::install_process_cache_in(&io, cache.clone()).unwrap();

    let key = "s3://fixture-bucket/object";
    assert_eq!(cache.file_len(key).await.unwrap(), 8);
    assert_eq!(cache.file_len(key).await.unwrap(), 8);
    assert_eq!(
        origin
            .write_if_match(key, "\"obsolete\"", vec![0])
            .await
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    assert_eq!(cache.file_len(key).await.unwrap(), 13);
    assert_eq!(
        origin
            .read_if_match(key, "\"obsolete\"")
            .await
            .unwrap_err()
            .code,
        ErrorCode::TableNotFound
    );
    assert_eq!(cache.file_len(key).await.unwrap(), 21);
    assert_eq!(cache.file_len(key).await.unwrap(), 24);
    goose_io::caching::close_process_cache_in(&io)
        .await
        .unwrap();
    assert!(!cache_dir.exists());
    peer.join().unwrap();
}

#[test]
fn canonical_list_keys_and_scoped_error_details_preserve_object_identity() {
    assert_eq!(
        goose_io::canonicalize_remote_uri("S3A://bucket/log/a%25%3f%23.parquet").unwrap(),
        "s3://bucket/log/a%25%3F%23.parquet"
    );
    assert_eq!(
        goose_io::canonicalize_remote_uri("ABFSS://container@account.example/a.parquet").unwrap(),
        "az://container@account.example/a.parquet"
    );
    let error = map_opendal_error(
        opendal::Error::new(
            ErrorKind::PermissionDenied,
            "ExpiredToken while reading /data?view=fixture",
        ),
        "read",
        "https://sample.example/data?view=fixture",
    );
    assert_eq!(error.code, ErrorCode::Expired);
    assert!(error.message.contains("ExpiredToken"));
    assert!(!error.message.contains("view=fixture"));
}

#[test]
fn uri_redaction_preserves_multibyte_prefixes() {
    assert_eq!(
        goose_io::opendal_store::redact_uri_in_text(
            "“https://sample.example/data?view=fixture after"
        ),
        "“https://sample.example/data after"
    );
    assert_eq!(
        goose_io::opendal_store::redact_uri_in_text("éhttp://sample.example/data?view=fixture"),
        "éhttp://sample.example/data"
    );
}

#[test]
fn catalog_connection_settings_do_not_grant_storage_access() {
    let catalog = |config| {
        StorageCredentials::from_catalog(
            vec![],
            "s3://bucket".into(),
            serde_json::from_value(config).unwrap(),
        )
        .unwrap()
    };
    let mut config = serde_json::json!({"client.region":"west", "s3.region":"west"});
    assert!(catalog(config.clone()).is_empty());
    config["s3.endpoint"] = "https://storage.example".into();
    config["s3.path-style-access"] = "true".into();
    assert!(catalog(config.clone()).is_empty());
    config["s3.access-key-id"] = "fixture".into();
    let grants = catalog(config);
    let grant = grants.for_location_now("s3://bucket/file").unwrap();
    assert_eq!(grant.config["s3.region"], "west");
}

#[test]
fn scoped_grants_preserve_endpoint_policy_across_session_and_wire_boundaries() {
    let policy = goose_io::LocationPolicy::confined(Vec::new());
    let operator = StorageCredentials::from_properties(
        "s3://example",
        HashMap::from([("s3.endpoint".into(), "http://127.0.0.1:9".into())]),
    )
    .unwrap();
    let object = "s3://example/object";
    assert!(
        OpenDalObjectStore::from_uri(
            object,
            operator.clone().with_location_policy(policy.clone())
        )
        .is_ok()
    );

    let confined = operator.with_endpoint_policy(policy.http);
    let decoded = StorageCredentials::from_wire_entries(confined.to_wire_entries())
        .unwrap()
        .with_location_policy(Default::default());
    let result = OpenDalObjectStore::from_uri(object, decoded);
    assert_eq!(result.unwrap_err().code, ErrorCode::AccessDenied);

    let result = OpenDalObjectStore::from_uri(
        "http://127.0.0.1:9",
        StorageCredentials::default().with_location_policy(policy),
    );
    assert_eq!(result.unwrap_err().code, ErrorCode::AccessDenied);
}

#[test]
fn object_store_ignores_ambient_provider_configuration() {
    const CHILD: &str = "GOOSE_TEST_OBJECT_STORE_ENV";
    if goose_ir::GlobalContext::current()
        .env_var_os(CHILD)
        .is_none()
    {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unit::opendal_store::object_store_ignores_ambient_provider_configuration",
            ])
            .env(CHILD, "1")
            .env("AWS_REGION", "us-west-2")
            .env("AWS_ENDPOINT_URL", "http://169.254.169.254")
            .env("AWS_ACCESS_KEY_ID", "sample-ambient-id")
            .env("AWS_SECRET_ACCESS_KEY", "sample-ambient-value")
            .env("AZURE_STORAGE_ENDPOINT", "http://169.254.169.254")
            .env("GOOGLE_APPLICATION_CREDENTIALS", "/never/read/this.json")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    let key = "s3://archive/sample.parquet";
    let store = OpenDalObjectStore::from_uri(key, Default::default()).unwrap();
    assert!(ObjectStore::cache_namespace(&store, key).is_none());
    assert!(
        OpenDalObjectStore::from_uri("gs://archive/sample.parquet", Default::default()).is_ok()
    );
    assert!(
        OpenDalObjectStore::from_uri("az://account@archive/sample.parquet", Default::default())
            .is_ok()
    );
}

#[test]
fn storage_http_user_agent_matches_package_version() {
    use std::io::BufRead;
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/data?version=1", listener.local_addr().unwrap());
    let responder = std::thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        conn.set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let headers = std::io::BufReader::new(&conn)
            .lines()
            .map(Result::unwrap)
            .take_while(|l| !l.is_empty())
            .collect::<Vec<_>>();
        conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
            .unwrap();
        headers
    });
    let store = OpenDalObjectStore::from_uri(&url, Default::default()).unwrap();
    assert_eq!(
        goose_io::run_io(async move { store.get_range(&url, 0, 1).await })
            .unwrap()
            .as_ref(),
        b"x"
    );
    assert!(responder.join().unwrap().iter().any(|s| {
        s.eq_ignore_ascii_case(concat!("User-Agent: goose-io/", env!("CARGO_PKG_VERSION")))
    }));
}

#[test]
fn query_deadline_caps_storage_read_and_releases_inflight_request() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/data?version=1", listener.local_addr().unwrap());
    let store = OpenDalObjectStore::from_uri(&url, Default::default()).unwrap();
    let _scope = goose_vector::QueryDeadline::after_ms(Some(40)).enter();
    let start = fastant::Instant::now();
    let st = store.clone();
    let error = goose_io::run_io(async move { st.get_range(&url, 0, 1).await }).unwrap_err();
    assert!(matches!(
        error.code,
        ErrorCode::Cancelled | ErrorCode::Transport
    ));
    assert!(start.elapsed() < std::time::Duration::from_secs(1));
    assert_eq!(
        store
            .metrics_ref()
            .inflight_current
            .load(std::sync::atomic::Ordering::Acquire),
        0
    );
}

#[test]
fn parses_cloud_http_and_local_uris() {
    assert!(is_remote_uri("s3://my-bucket/path/to/file.parquet"));
    assert!(is_remote_uri("s3a://my-bucket/path/file.parquet"));
    assert!(is_remote_uri("gs://gcs-bucket/prefix/data.parquet"));
    assert!(is_remote_uri("az://container/dir/file.parquet"));
    assert!(is_remote_uri("https://example.com/data/file.parquet"));
    assert!(!is_remote_uri("file:///tmp/data.parquet"));
    assert!(!is_remote_uri("/tmp/data.parquet"));

    let s3 = parse_location("s3://bucket-a/tbl/city=San%20Jose/part.parquet").unwrap();
    assert_eq!(
        s3.scheme,
        ParsedScheme::S3 {
            bucket: "bucket-a".into()
        }
    );
    assert_eq!(s3.rel_key, "tbl/city=San Jose/part.parquet");
    assert_eq!(s3.base_uri, "s3://bucket-a");

    // Rejects encoded slash traversal in cloud URIs.
    assert!(parse_location("s3://bucket-a/tbl/%2e%2e/secret.parquet").is_err());
    assert!(parse_location("s3://bucket-a/tbl/a%2Fb/part.parquet").is_err());

    let gs = parse_location("gs://bucket-g/x/y.parquet").unwrap();
    assert_eq!(
        gs.scheme,
        ParsedScheme::Gcs {
            bucket: "bucket-g".into()
        }
    );
    assert_eq!(gs.rel_key, "x/y.parquet");

    let az = parse_location("abfss://cont@acct.dfs.core.windows.net/a/b").unwrap();
    assert_eq!(
        az.scheme,
        ParsedScheme::Azblob {
            container: "cont".into(),
            account: Some("acct".into()),
        }
    );
    assert_eq!(az.rel_key, "a/b");

    let http = parse_location("http://127.0.0.1:9000/bucket/my%20file.parquet").unwrap();
    assert_eq!(
        http.scheme,
        ParsedScheme::Http {
            endpoint: "http://127.0.0.1:9000".into()
        }
    );
    assert_eq!(http.rel_key, "bucket/my file.parquet");

    let presigned =
        parse_location("https://example.com/bucket/obj?X-Amz-Signature=secret123").unwrap();
    assert!(matches!(presigned.scheme, ParsedScheme::HttpDirect { .. }));
    assert_eq!(
        redact_uri("https://user:pass@example.com/bucket/obj?X-Amz-Signature=secret123#frag"),
        "https://example.com/bucket/obj"
    );
    assert_eq!(
        local_path_from_location("file:///tmp/city=San%20Jose/data.parquet")
            .unwrap()
            .to_string_lossy(),
        "/tmp/city=San Jose/data.parquet"
    );
}

#[test]
fn scoped_credentials_reject_expired_and_out_of_prefix_without_host_fallback() {
    let mut props = HashMap::new();
    props.insert("s3.access-key-id".into(), "ak".into());
    props.insert("s3.secret-access-key".into(), "sk".into());
    props.insert("s3.endpoint".into(), "http://127.0.0.1:1".into());
    let creds =
        StorageCredentials::from_properties("s3://allowed-bucket/warehouse", props).unwrap();

    // Percent-encoded partition path under the allowed prefix is accepted.
    assert!(
        creds
            .lookup_location_now("s3://allowed-bucket/warehouse/city=San%20Jose/part.parquet")
            .unwrap()
            .is_some()
    );
    // Traversal via %2e%2e or %2f is rejected.
    assert_eq!(
        creds
            .lookup_location_now("s3://allowed-bucket/warehouse/%2e%2e/secret.parquet")
            .unwrap_err()
            .code,
        ErrorCode::AuthRequired
    );

    let store = OpenDalObjectStore::with_credentials(creds);
    // Out-of-prefix bucket AND query-bearing HTTP URL MUST fail with AuthRequired instead of
    // falling back to host IAM / direct HTTP.
    let out_err = {
        let st = store.clone();
        goose_io::run_io(async move { st.file_len("s3://other-private-bucket/data.parquet").await })
            .unwrap_err()
    };
    assert_eq!(out_err.code, ErrorCode::AuthRequired);
    let http_err = {
        let st = store.clone();
        goose_io::run_io(
            async move { st.file_len("http://127.0.0.1:1/data.parquet?sig=abc").await },
        )
        .unwrap_err()
    };
    assert_eq!(http_err.code, ErrorCode::AuthRequired);

    // Expired grant MUST fail with AuthRequired instead of falling back to host IAM.
    let mut expired_props = HashMap::new();
    expired_props.insert("s3.access-key-id".into(), "ak".into());
    expired_props.insert("s3.secret-access-key".into(), "sk".into());
    expired_props.insert("expiration-time".into(), "1".into());
    let expired_creds =
        StorageCredentials::from_properties("s3://allowed-bucket/warehouse", expired_props)
            .unwrap();
    let expired_store = OpenDalObjectStore::with_credentials(expired_creds);
    let exp_err = goose_io::run_io(async move {
        expired_store
            .file_len("s3://allowed-bucket/warehouse/a.parquet")
            .await
    })
    .unwrap_err();
    assert_eq!(exp_err.code, ErrorCode::AuthRequired);
}

#[test]
fn maps_opendal_error_kinds_to_typed_io_errors() {
    assert_eq!(
        map_opendal_error(
            opendal::Error::new(ErrorKind::NotFound, "missing"),
            "stat",
            "https://u:p@host/k?sig=secret"
        )
        .code,
        ErrorCode::TableNotFound
    );
    let err = map_opendal_error(
        opendal::Error::new(ErrorKind::PermissionDenied, "denied"),
        "read",
        "https://u:p@host/k?sig=secret",
    );
    assert_eq!(err.code, ErrorCode::AuthRequired);
    assert!(!err.message.contains("sig=secret"));
    assert!(!err.message.contains("u:p"));

    assert_eq!(
        map_opendal_error(
            opendal::Error::new(ErrorKind::ConfigInvalid, "bad"),
            "init",
            "k"
        )
        .code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        map_opendal_error(
            opendal::Error::new(ErrorKind::ConditionNotMatch, "etag"),
            "write",
            "k"
        )
        .code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        map_opendal_error(
            opendal::Error::new(ErrorKind::Unexpected, "timeout"),
            "read",
            "k"
        )
        .code,
        ErrorCode::Transport
    );

    // Raw OpenDAL HTTP response headers must never leak into diagnostics.
    let header_err = map_opendal_error(
        opendal::Error::new(
            ErrorKind::PermissionDenied,
            r#"PermissionDenied at stat, context: { uri: https://bucket.s3.amazonaws.com/f.parquet, response: Parts { status: 403, version: HTTP/1.1, headers: {"x-amz-request-id": "REQ123", "server": "AmazonS3"} }, service: s3 } => 403 Forbidden"#,
        ),
        "stat",
        "s3://bucket/f.parquet",
    );
    assert_eq!(header_err.code, ErrorCode::AuthRequired);
    assert!(
        !header_err.message.contains("x-amz-request-id"),
        "{}",
        header_err.message
    );
    assert!(
        !header_err.message.contains("response: Parts"),
        "{}",
        header_err.message
    );
}

#[test]
fn s3_403_anonymous_request_explains_auth_config_without_dumping_headers() {
    use std::io::BufReader;
    use std::io::Write;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let peer = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = read_headers(&mut BufReader::new(&socket));
            write!(
                socket,
                "HTTP/1.1 403 Forbidden\r\nx-amz-request-id: SECRETREQID\r\nx-amz-id-2: SECRETID2\r\nserver: AmazonS3\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        }
    });

    // Anonymous S3 request (endpoint configured without credentials).
    let anon_creds = StorageCredentials::from_properties(
        "s3://fixture-bucket",
        HashMap::from([
            ("s3.endpoint".into(), endpoint.clone()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap();
    let anon_store = OpenDalObjectStore::with_credentials(anon_creds);
    let anon_err = goose_io::run_io(async move {
        anon_store
            .file_len("s3://fixture-bucket/data.parquet")
            .await
    })
    .unwrap_err();
    assert_eq!(anon_err.code, ErrorCode::AuthRequired);
    assert!(
        anon_err.message.contains("anonymous request")
            && anon_err.message.contains("[auth.<name>]")
            && anon_err.message.contains("aws_chain")
            && !anon_err.message.contains("SECRETREQID")
            && !anon_err.message.contains("response: Parts"),
        "{}",
        anon_err.message
    );

    // Authenticated S3 request returning 403 must strip headers and not claim anonymous.
    let auth_store = fixture_s3(endpoint);
    let auth_err = goose_io::run_io(async move {
        auth_store
            .file_len("s3://fixture-bucket/data.parquet")
            .await
    })
    .unwrap_err();
    assert_eq!(auth_err.code, ErrorCode::AuthRequired);
    assert!(
        !auth_err.message.contains("anonymous request")
            && !auth_err.message.contains("SECRETREQID")
            && !auth_err.message.contains("response: Parts"),
        "{}",
        auth_err.message
    );

    peer.join().unwrap();
}

#[test]
fn opendal_fs_round_trip_and_version_hash() {
    fn file_uri(path: &std::path::Path) -> String {
        #[cfg(windows)]
        {
            format!("file:///{}", path.display().to_string().replace('\\', "/"))
        }
        #[cfg(not(windows))]
        {
            format!("file://{}", path.display())
        }
    }

    let dir = std::env::temp_dir().join(format!("goose_opendal_fs_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("sample.bin");
    std::fs::write(&file, b"hello opendal world!").unwrap();
    let uri = file_uri(&file);

    let store = OpenDalObjectStore::new();
    let (len, ver) = {
        let st = store.clone();
        let u = uri.clone();
        goose_io::run_io(async move { st.version(&u).await })
            .unwrap()
            .unwrap()
    };
    assert_eq!(len, 20);
    assert_ne!(ver, 0);
    let slice = {
        let st = store.clone();
        let u = uri.clone();
        goose_io::run_io(async move { st.get_range(&u, 6, 7).await }).unwrap()
    };
    assert_eq!(slice.as_ref(), b"opendal");
    let all = {
        let st = store.clone();
        let u = uri.clone();
        goose_io::run_io(async move { st.read_all(&u).await }).unwrap()
    };
    assert_eq!(all.as_ref(), b"hello opendal world!");

    // Write, CAS write_if_not_exists, list_entries, and delete_object round-trip.
    let nested_uri = file_uri(&dir.join("sub").join("v1.metadata.json"));
    {
        let st = store.clone();
        let u = nested_uri.clone();
        goose_io::run_io(async move { st.write_if_not_exists(&u, b"first".to_vec()).await })
            .unwrap();
    }
    let cas_err = {
        let st = store.clone();
        let u = nested_uri.clone();
        goose_io::run_io(async move { st.write_if_not_exists(&u, b"second".to_vec()).await })
            .unwrap_err()
    };
    assert_eq!(cas_err.code, ErrorCode::CasConflict);
    assert_eq!(
        {
            let st = store.clone();
            let u = nested_uri.clone();
            goose_io::run_io(async move { st.read_all(&u).await }).unwrap()
        }
        .as_ref(),
        b"first"
    );
    {
        let st = store.clone();
        let u = nested_uri.clone();
        goose_io::run_io(async move { st.write_all(&u, b"overwritten".to_vec()).await }).unwrap();
    }
    assert_eq!(
        {
            let st = store.clone();
            let u = nested_uri.clone();
            goose_io::run_io(async move { st.read_all(&u).await }).unwrap()
        }
        .as_ref(),
        b"overwritten"
    );

    let dir_uri = file_uri(&dir);
    let shallow = {
        let st = store.clone();
        let u = dir_uri.clone();
        goose_io::run_io(async move { st.list_entries(&u, false).await }).unwrap()
    };
    assert!(
        shallow
            .iter()
            .any(|e| !e.is_dir && e.uri.ends_with("sample.bin"))
    );
    assert!(shallow.iter().any(|e| e.is_dir && e.uri.ends_with("/sub")));
    let deep = {
        let st = store.clone();
        let u = dir_uri.clone();
        goose_io::run_io(async move { st.list_entries(&u, true).await }).unwrap()
    };
    assert!(
        deep.iter()
            .any(|e| !e.is_dir && e.uri.ends_with("/sub/v1.metadata.json"))
    );

    {
        let st = store.clone();
        let u = nested_uri.clone();
        goose_io::run_io(async move { st.delete_object(&u).await }).unwrap();
    }
    let missing = {
        let st = store.clone();
        let u = nested_uri.clone();
        goose_io::run_io(async move { st.read_all(&u).await }).unwrap_err()
    };
    assert_eq!(missing.code, ErrorCode::TableNotFound);

    // Query-bearing HttpDirect URLs cannot be written or listed.
    let http_err = goose_io::run_io(async move {
        store
            .write_all(
                "https://example.com/bucket/k?X-Amz-Signature=abc",
                b"x".to_vec(),
            )
            .await
    })
    .unwrap_err();
    assert_eq!(http_err.code, ErrorCode::InvalidSql);

    std::fs::remove_dir_all(&dir).unwrap();
}

mod backoff;
mod multipart;

#[tokio::test]
async fn suffix_reads_validate_the_tail_and_allow_unsupported_servers_to_fall_back() {
    let (url, server) = range_server(
        "Range: bytes=-2",
        &[
            ("206 Partial Content", "bytes 4-5/6", b"ef"),
            ("200 OK", "", b"a"),
            ("200 OK", "", b"abcdef"),
            ("405 Method Not Allowed", "", b""),
            ("206 Partial Content", "bytes 4-5/*", b"ef"),
            ("206 Partial Content", "bytes 0-1/6", b"ab"),
        ],
        false,
    );
    let store = OpenDalObjectStore::new();
    for (len, data) in [(6, &b"ef"[..]), (1, &b"a"[..])] {
        let (observed, tail) = store.try_read_suffix(&url, 2).await.unwrap().unwrap();
        assert_eq!((observed, tail.as_ref()), (len, data));
    }
    for _ in 0..3 {
        assert!(store.try_read_suffix(&url, 2).await.unwrap().is_none());
    }
    assert_eq!(
        store.try_read_suffix(&url, 2).await.unwrap_err().code,
        ErrorCode::Transport
    );
    server.join().unwrap();
}

#[tokio::test]
async fn cached_http_suffix_uses_one_get_and_tracks_response_versions() {
    for versioned in [true, false] {
        let (url, server) = range_server(
            "Range: bytes=-2",
            &[
                ("206 Partial Content", "bytes 4-5/6", b"ef"),
                ("206 Partial Content", "bytes 4-5/6", b"yz"),
            ],
            versioned,
        );
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let inner = Arc::new(OpenDalObjectStore::new());
        let settings = goose_io::CacheSettings {
            cache_disk_bytes: 32 << 20,
            cache_memory_bytes: 96 << 20,
            cache_l1_bytes: 2 << 20,
            ..Default::default()
        };
        let cache = goose_io::CachingObjectStore::open(&dir, &settings, inner.clone())
            .await
            .unwrap();
        let (first, bytes) = cache
            .try_read_suffix_with_metadata(&url, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((first.length, bytes.as_ref()), (6, &b"ef"[..]));
        assert_eq!(first.version.is_some(), versioned);
        if versioned {
            assert_eq!(cache.file_metadata(&url).await.unwrap(), first);
            assert_eq!(
                cache.try_read_suffix(&url, 2).await.unwrap().unwrap().1,
                bytes
            );
            assert_eq!(inner.metrics().unwrap().snapshot().get_requests, 1);
            cache.invalidate_version(&url);
        }
        let (second, bytes) = cache
            .try_read_suffix_with_metadata(&url, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((second.length, bytes.as_ref()), (6, &b"yz"[..]));
        assert_eq!(first.version != second.version, versioned);
        assert_eq!(inner.metrics().unwrap().snapshot().get_requests, 2);
        assert_eq!(dir.exists(), versioned);
        cache.close_warm().await.unwrap();
        if versioned {
            std::fs::remove_dir_all(dir).unwrap();
        }
        server.join().unwrap();
    }
}

#[tokio::test]
async fn reopened_http_suffix_revalidates_the_etag_before_using_persisted_bytes() {
    use std::io::BufReader;
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "http://{}/data?view=fixture",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        for (method, tag, body) in [
            ("GET", "v1", "ef"),
            ("HEAD", "v1", ""),
            ("HEAD", "v2", ""),
            ("GET", "v2", "yz"),
        ] {
            let (mut socket, _) = listener.accept().unwrap();
            let request = read_headers(&mut BufReader::new(&socket));
            assert_eq!(request.split_whitespace().next(), Some(method));
            let (status, length) = if method == "GET" {
                assert!(
                    request
                        .lines()
                        .any(|line| line.eq_ignore_ascii_case("Range: bytes=-2"))
                );
                (
                    "206 Partial Content\r\nContent-Range: bytes 4-5/6",
                    body.len(),
                )
            } else {
                ("200 OK", 6)
            };
            write!(socket, "HTTP/1.1 {status}\r\nETag: \"{tag}\"\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}").unwrap();
        }
    });

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let settings = goose_io::CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_memory_bytes: 96 << 20,
        cache_l1_bytes: 2 << 20,
        ..Default::default()
    };
    for expected in [&["ef"][..], &["ef", "yz"][..]] {
        let origin = Arc::new(OpenDalObjectStore::new());
        let cache = goose_io::CachingObjectStore::open(&dir, &settings, origin.clone())
            .await
            .unwrap();
        for &tail in expected {
            let (length, bytes) = cache.try_read_suffix(&url, 2).await.unwrap().unwrap();
            assert_eq!((length, bytes.as_ref()), (6, tail.as_bytes()));
        }
        assert_eq!(origin.metrics().unwrap().snapshot().get_requests, 1);
        cache.close_warm().await.unwrap();
    }
    server.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scoped_gcs_credential_file_reaches_opendal_configuration() {
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&path).unwrap();
    let fixture = br#"{"type":"service_account","client_email":"fixture@example.invalid"}"#;
    std::fs::write(path.join("account.json"), fixture).unwrap();
    let secret = goose_lakehouse::secrets::SecretSpec::new(
        "storage",
        [
            ("type".into(), "gcs".into()),
            (
                "credential_path".into(),
                path.join("account.json").to_string_lossy().into_owned(),
            ),
        ],
    )
    .unwrap();
    let uri = "gs://example/data";
    let credentials = secret.storage_credentials(uri).unwrap();
    let grant = credentials.for_location_now(uri).unwrap();
    let cfg = goose_io::test_utils::opendal_store::gcs_config(
        "example",
        Some(grant),
        grant.endpoint_policy(),
    )
    .unwrap();
    assert_eq!(
        cfg.credential.as_deref(),
        Some(
            "eyJ0eXBlIjoic2VydmljZV9hY2NvdW50IiwiY2xpZW50X2VtYWlsIjoiZml4dHVyZUBleGFtcGxlLmludmFsaWQifQ=="
        )
    );
    assert!(cfg.disable_config_load && cfg.disable_vm_metadata && !cfg.skip_signature);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tail_cut_layer_cancels_and_retries_stalled_remote_reads_without_cutting_writes() {
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use fastant::Instant;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let get_calls = Arc::new(AtomicUsize::new(0));
    let put_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_srv = Arc::clone(&get_calls);
    let put_calls_srv = Arc::clone(&put_calls);

    // 128 fast GETs warm up this operator's per-endpoint TailCutLayer (min_samples = 128,
    // min_deadline = 1500ms); 129th GET stalls for 2400ms (> 1500ms tail-cut deadline) and gets
    // cut; 130th GET (RetryLayer retry) returns immediately; final PUT sleeps 1700ms (> 1500ms
    // read deadline) and succeeds in 1 attempt because writes use the retry-only operator.
    let peer = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..131 {
            let (mut socket, _) = listener.accept().unwrap();
            let get_calls_srv = Arc::clone(&get_calls_srv);
            let put_calls_srv = Arc::clone(&put_calls_srv);
            workers.push(std::thread::spawn(move || {
                let mut reader = BufReader::new(&mut socket);
                let headers = read_headers(&mut reader);
                if headers.starts_with("GET ") {
                    let n = get_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == 129 {
                        std::thread::sleep(Duration::from_millis(2400));
                        let _ = socket.write_all(
                            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow",
                        );
                    } else {
                        let body: &[u8] = if n == 130 { b"good" } else { b"fast" };
                        let _ = write!(
                            socket,
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = socket.write_all(body);
                    }
                } else if headers.starts_with("PUT ") {
                    put_calls_srv.fetch_add(1, Ordering::SeqCst);
                    let content_len: usize = headers
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    let mut sink = vec![0_u8; content_len];
                    reader.read_exact(&mut sink).unwrap();
                    std::thread::sleep(Duration::from_millis(1700));
                    let _ = socket.write_all(
                        b"HTTP/1.1 200 OK\r\nETag: \"put-ok\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                }
            }));
        }
        for w in workers {
            w.join().unwrap();
        }
    });

    let isolated = goose_ir::GlobalContext::builder_from_host().build();
    isolated
        .scope(async {
            let store = fixture_s3(endpoint);
            // Warm the initial opendal operator entry before the 10s windowed-histogram slice
            // rotates onto a non-zero epoch timestamp.
            assert_eq!(
                store
                    .get_range("s3://fixture-bucket/item", 0, 4)
                    .await
                    .unwrap()
                    .as_ref(),
                b"fast"
            );
            tokio::time::sleep(Duration::from_millis(10_050)).await;
            for _ in 0..127 {
                let bytes = store
                    .get_range("s3://fixture-bucket/item", 0, 4)
                    .await
                    .unwrap();
                assert_eq!(bytes.as_ref(), b"fast");
            }
            let started = Instant::now();
            let recovered = store
                .get_range("s3://fixture-bucket/item", 0, 4)
                .await
                .unwrap();
            let elapsed = started.elapsed();
            assert_eq!(recovered.as_ref(), b"good");
            assert_eq!(get_calls.load(Ordering::SeqCst), 130);
            assert!(
                elapsed < Duration::from_millis(2250),
                "TailCutLayer should cancel stalled 2400ms GET around ~1500ms and retry quickly, took {elapsed:?}"
            );

            store
                .write_buffer(
                    "s3://fixture-bucket/out",
                    opendal::Buffer::from(&b"payload"[..]),
                )
                .await
                .unwrap();
            assert_eq!(
                put_calls.load(Ordering::SeqCst),
                1,
                "1700ms write must not be cut by the 1500ms read TailCutLayer"
            );
        })
        .await;
    peer.join().unwrap();
}

mod transport_tests {
    use std::time::Duration;

    use goose_io::test_utils::opendal_store::transport::*;
    use goose_ir::ErrorCode;

    #[tokio::test(start_paused = true)]
    async fn write_cooldown_keeps_the_http_error_when_time_runs_out() {
        for (remaining, interrupt, expected) in [
            (0, None, ErrorCode::QuotaExceeded),
            (
                2000,
                Some(opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "cancelled",
                )),
                ErrorCode::Cancelled,
            ),
            (2000, Some(deadline_expired()), ErrorCode::QuotaExceeded),
            (2000, None, ErrorCode::Transport),
        ] {
            let mut stop: Option<Interrupted> =
                interrupt.map(|err| Box::pin(async move { err }) as Interrupted);
            let error = write_failure(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "busy".into(),
                Duration::from_secs(1),
                goose_vector::QueryDeadline::after_ms(Some(remaining)),
                &mut stop,
            )
            .await;
            let error = goose_io::opendal_store::map_opendal_error(error, "write", "manifest");
            assert!(error.message.contains("503") && error.message.contains("busy"));
            assert_eq!(error.code, expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn transport_deadlines_use_host_monotonic_clock_not_process_uptime() {
        use std::sync::Arc;
        use std::task::Context;
        use std::task::Poll;
        use std::task::Waker;

        use goose_ir::GlobalContext;
        use goose_ir::runtime::SimClock;
        use goose_vector::QueryDeadline;

        // Touch the real process clock so its monotonic origin is strictly ahead of a
        // freshly-created simulation clock at 0ns.
        let _ = GlobalContext::host_monotonic_ns();
        let sim_behind = GlobalContext::isolated()
            .monotonic_clock(Arc::new(SimClock::new(0)))
            .build();
        let live_on_sim = QueryDeadline::after_ms_for_host(&sim_behind, Some(1));
        let mut stop = interruption(&sim_behind, "cancelled", None, live_on_sim)
            .expect("deadline produces an interruption future");
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(
            matches!(stop.as_mut().poll(&mut cx), Poll::Pending),
            "a live virtual-clock deadline must not expire against a larger process uptime"
        );

        // Reverse skew: virtual clock is far ahead of process uptime and the deadline is expired.
        let sim_ahead = GlobalContext::isolated()
            .monotonic_clock(Arc::new(SimClock::new(120_000_000_000)))
            .build();
        let expired_on_sim = QueryDeadline::after_ms_for_host(&sim_ahead, Some(0));
        let mut stop_expired = interruption(&sim_ahead, "cancelled", None, expired_on_sim)
            .expect("expired deadline produces an interruption future");
        assert!(
            matches!(stop_expired.as_mut().poll(&mut cx), Poll::Ready(_)),
            "an expired virtual-clock deadline must fire immediately even when process uptime is smaller"
        );

        let mut no_stop: Option<Interrupted> = None;
        let err = write_failure_for_host(
            &sim_ahead,
            http::StatusCode::SERVICE_UNAVAILABLE,
            "busy".into(),
            Duration::from_secs(1),
            expired_on_sim,
            &mut no_stop,
        )
        .await;
        let err = goose_io::opendal_store::map_opendal_error(err, "write", "manifest");
        assert_eq!(err.code, ErrorCode::QuotaExceeded);
    }

    #[test]
    fn remote_commit_artifacts_drop_uses_store_host_cleanup_io() {
        use std::collections::HashMap;
        use std::io::BufReader;
        use std::io::Write;
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use goose_io::OpenDalObjectStore;
        use goose_io::credentials::StorageCredentials;
        use goose_io::opendal_store::RemoteCommitArtifacts;
        use goose_ir::GlobalContext;
        use goose_ir::runtime::SimClock;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls_srv = Arc::clone(&delete_calls);
        let peer = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&mut socket);
            let headers = super::read_headers(&mut reader);
            if headers.starts_with("DELETE ") {
                delete_calls_srv.fetch_add(1, Ordering::SeqCst);
            }
            let _ = socket.write_all(
                b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        });

        let sim_host = GlobalContext::isolated()
            .monotonic_clock(Arc::new(SimClock::new(0)))
            .build();
        let creds = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            HashMap::from([
                ("s3.endpoint".into(), endpoint),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "fixture".into()),
                ("s3.secret-access-key".into(), "fixture".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap();
        let store = Arc::new(OpenDalObjectStore::with_credentials_for_host(
            Arc::clone(&sim_host),
            creds,
        ));
        let mut artifacts = RemoteCommitArtifacts::new(store);
        artifacts.push("s3://fixture-bucket/staged/orphan.parquet".to_owned());
        // Drop outside `sim_host.enter()` to prove cleanup routes onto `store.host`.
        drop(artifacts);

        peer.join().unwrap();
        assert_eq!(delete_calls.load(Ordering::SeqCst), 1);
    }
}

mod uri_tests {
    use goose_io::test_utils::opendal_store::uri::split_fs_root_and_rel;
    use goose_io::test_utils::opendal_store::uri::strip_windows_file_uri_leading_slash;

    #[test]
    fn windows_file_uri_leading_slash_strips_drive_prefix_only() {
        assert_eq!(
            strip_windows_file_uri_leading_slash("/C:/Users/test/events".to_owned()),
            "C:/Users/test/events"
        );
        assert_eq!(
            strip_windows_file_uri_leading_slash("/d:".to_owned()),
            "d:/"
        );
        assert_eq!(
            strip_windows_file_uri_leading_slash("/tmp/events".to_owned()),
            "/tmp/events"
        );
    }

    #[test]
    fn split_fs_root_and_rel_handles_unix_windows_drive_verbatim_and_unc() {
        assert_eq!(
            split_fs_root_and_rel("/tmp/shuffle/seg-0.bin", "/tmp/shuffle/seg-0.bin").unwrap(),
            ("/".to_owned(), "tmp/shuffle/seg-0.bin".to_owned())
        );
        assert_eq!(
            split_fs_root_and_rel(
                r"C:\Users\RUNNER~1\AppData\Local\Temp\seg-0.bin",
                r"C:\Users\RUNNER~1\AppData\Local\Temp\seg-0.bin"
            )
            .unwrap(),
            (
                "C:/".to_owned(),
                "Users/RUNNER~1/AppData/Local/Temp/seg-0.bin".to_owned()
            )
        );
        assert_eq!(
            split_fs_root_and_rel(
                "d:/work/table/part-0.parquet",
                "d:/work/table/part-0.parquet"
            )
            .unwrap(),
            ("D:/".to_owned(), "work/table/part-0.parquet".to_owned())
        );
        assert_eq!(
            split_fs_root_and_rel(
                r"\\?\c:\work\table\part-0.parquet",
                r"\\?\c:\work\table\part-0.parquet"
            )
            .unwrap(),
            ("C:/".to_owned(), "work/table/part-0.parquet".to_owned())
        );
        assert_eq!(
            split_fs_root_and_rel(
                r"\\server\share\dir\file.parquet",
                r"\\server\share\dir\file.parquet"
            )
            .unwrap(),
            (r"\\server\share\".to_owned(), "dir/file.parquet".to_owned())
        );
        assert_eq!(
            split_fs_root_and_rel(
                r"\\?\UNC\server\share\dir\file.parquet",
                r"\\?\UNC\server\share\dir\file.parquet"
            )
            .unwrap(),
            (r"\\server\share\".to_owned(), "dir/file.parquet".to_owned())
        );
        assert!(split_fs_root_and_rel(r"\\server", r"\\server").is_err());
        assert!(split_fs_root_and_rel(r"\\?\Volume{1234}\a", r"\\?\Volume{1234}\a").is_err());
        assert!(split_fs_root_and_rel(r"\\.\PhysicalDrive0", r"\\.\PhysicalDrive0").is_err());
        assert!(split_fs_root_and_rel(r"C:\D:\escape", r"C:\D:\escape").is_err());
        assert!(split_fs_root_and_rel("C:", "C:").is_err());
        assert!(split_fs_root_and_rel("C:relative", "C:relative").is_err());
    }
}

#[test]
fn finish_version_hash_normalizes_quoted_and_weak_etags() {
    use goose_io::test_utils::opendal_store::finish_version_hash;

    let unquoted = finish_version_hash(1024, Some("abc123-1"), None, None).unwrap();
    assert_eq!(
        finish_version_hash(1024, Some("\"abc123-1\""), None, None),
        Some(unquoted),
        "quoted ETag must match unquoted ETag"
    );
    assert_eq!(
        finish_version_hash(1024, Some("W/\"abc123-1\""), None, None),
        Some(unquoted),
        "weak quoted ETag must match strong ETag"
    );
    assert_eq!(
        finish_version_hash(1024, Some("W/abc123-1"), None, None),
        Some(unquoted),
        "weak unquoted ETag must match strong ETag"
    );
    assert_eq!(
        finish_version_hash(1024, Some("  \"abc123-1\"  "), None, None),
        Some(unquoted),
        "surrounding whitespace must be normalized"
    );
    assert_ne!(
        finish_version_hash(1024, Some("\"different\""), None, None),
        Some(unquoted),
        "distinct ETags must produce distinct hashes"
    );
    assert_eq!(finish_version_hash(1024, Some(""), None, None), None);
    assert_eq!(finish_version_hash(1024, Some("\"\""), None, None), None);
    assert_eq!(finish_version_hash(1024, Some("W/\"\""), None, None), None);
}

#[test]
fn cloud_storage_first_run_diagnostics_cover_auth_redirect_path_addressing_and_gcs_without_secrets()
{
    use std::io::BufReader;
    use std::io::Write;

    let secret_key = "SUPER_SECRET_AWS_KEY_VALUE_DO_NOT_ECHO";
    let gcs_secret_token = "SUPER_SECRET_GCS_TOKEN_DO_NOT_ECHO";

    // 1. S3/R2 authenticated 403 SignatureDoesNotMatch + 301 PermanentRedirect +
    //    AuthorizationHeaderMalformed (expecting 'us-west-2') via mock HTTP server.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let responses = [
            (
                "403 Forbidden",
                "application/xml",
                "<Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated does not match.</Message><AccessKeyId>AKIA_SECRET</AccessKeyId></Error>",
            ),
            (
                "301 Moved Permanently",
                "application/xml",
                "<Error><Code>PermanentRedirect</Code><Message>The bucket you are attempting to access must be addressed using the specified endpoint.</Message></Error>",
            ),
            (
                "400 Bad Request",
                "application/xml",
                "<Error><Code>AuthorizationHeaderMalformed</Code><Message>The authorization header is malformed; the region 'us-east-1' is wrong; expecting 'us-west-2'</Message></Error>",
            ),
            (
                "404 Not Found",
                "application/xml",
                "<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>",
            ),
        ];
        for (status, content_type, body) in responses {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = read_headers(&mut BufReader::new(&socket));
            write!(
                socket,
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    let make_s3 = |ep: &str, path_style: &str| {
        let creds = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            HashMap::from([
                ("s3.endpoint".into(), ep.to_owned()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "AKIA_TEST".into()),
                ("s3.secret-access-key".into(), secret_key.to_owned()),
                ("s3.path-style-access".into(), path_style.to_owned()),
            ]),
        )
        .unwrap();
        OpenDalObjectStore::with_credentials(creds)
    };

    // (a) Authenticated 403 -> names Goosefile [auth.<name>] keys and AWS env vars, never echoes
    // secret.
    let s3_auth = make_s3(&endpoint, "true");
    let auth_err =
        goose_io::run_io(
            async move { s3_auth.read_all("s3://fixture-bucket/orders.parquet").await },
        )
        .unwrap_err();
    assert_eq!(auth_err.code, ErrorCode::AuthRequired);
    assert!(
        auth_err.message.contains("access_key_id")
            && auth_err.message.contains("secret_access_key")
            && auth_err.message.contains("AWS_ACCESS_KEY_ID")
            && auth_err.message.contains("AWS_REGION")
            && !auth_err.message.contains(secret_key)
            && !auth_err.message.contains("AKIA_SECRET"),
        "{}",
        auth_err.message
    );

    // (b) 301 PermanentRedirect -> names region/endpoint keys & AWS_REGION / AWS_ENDPOINT_URL.
    let s3_redirect = make_s3(&endpoint, "true");
    let redirect_err = goose_io::run_io(async move {
        s3_redirect
            .read_all("s3://fixture-bucket/orders.parquet")
            .await
    })
    .unwrap_err();
    assert!(
        redirect_err.message.contains("region")
            && redirect_err.message.contains("endpoint")
            && redirect_err.message.contains("AWS_REGION")
            && redirect_err.message.contains("AWS_ENDPOINT_URL")
            && !redirect_err.message.contains(secret_key),
        "{}",
        redirect_err.message
    );

    // (c) AuthorizationHeaderMalformed with expecting 'us-west-2' -> extracts exact expected
    // region.
    let s3_region = make_s3(&endpoint, "true");
    let region_err = goose_io::run_io(async move {
        s3_region
            .read_all("s3://fixture-bucket/orders.parquet")
            .await
    })
    .unwrap_err();
    assert_eq!(region_err.code, ErrorCode::AuthRequired);
    assert!(
        region_err.message.contains("region = \"us-west-2\"")
            && region_err.message.contains("AWS_REGION=us-west-2")
            && !region_err.message.contains(secret_key),
        "{}",
        region_err.message
    );

    // (d) Custom S3 endpoint with virtual-host addressing failing -> recommends `url_style =
    // "path"`. Use 127.0.0.1 loopback directly with path_style="false" via synthetic context
    // test + live custom endpoint.
    let s3_vhost = make_s3(&endpoint, "true");
    let vhost_not_found = goose_io::run_io(async move {
        s3_vhost
            .read_all("s3://fixture-bucket/orders.parquet")
            .await
    })
    .unwrap_err();
    assert_eq!(vhost_not_found.code, ErrorCode::TableNotFound);
    assert!(
        !vhost_not_found.message.contains("url_style = \"path\""),
        "path-addressed endpoint should not print virtual-host hint: {}",
        vhost_not_found.message
    );
    server.join().unwrap();

    // Custom S3 endpoint with `s3.path-style-access = "false"` triggers DNS/host failure on
    // `fixture-bucket.127.0.0.1`, which must surface the `url_style = "path"` hint!
    let vhost_store = make_s3("http://127.0.0.1:1", "false");
    let vhost_err = goose_io::run_io(async move {
        vhost_store
            .read_all("s3://fixture-bucket/orders.parquet")
            .await
    })
    .unwrap_err();
    assert!(
        vhost_err.message.contains("url_style = \"path\"")
            && vhost_err.message.contains("s3.path-style-access")
            && !vhost_err.message.contains(secret_key),
        "{}",
        vhost_err.message
    );

    // 2. GCS anonymous 401 and authenticated 403 via mock GCS HTTP server.
    let gcs_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let gcs_endpoint = format!("http://{}", gcs_listener.local_addr().unwrap());
    let gcs_server = std::thread::spawn(move || {
        let responses = [
            (
                "401 Unauthorized",
                r#"{"error":{"code":401,"message":"Anonymous caller does not have storage.objects.get access"}}"#,
            ),
            (
                "403 Forbidden",
                r#"{"error":{"code":403,"message":"Caller does not have storage.objects.get access"}}"#,
            ),
        ];
        for (status, body) in responses {
            let (mut socket, _) = gcs_listener.accept().unwrap();
            let _ = read_headers(&mut BufReader::new(&socket));
            write!(
                socket,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    let gcs_anon_creds = StorageCredentials::from_properties(
        "gs://gcs-bucket",
        HashMap::from([("gcs.service.host".into(), gcs_endpoint.clone())]),
    )
    .unwrap();
    let gcs_anon = OpenDalObjectStore::with_credentials(gcs_anon_creds);
    let gcs_anon_err =
        goose_io::run_io(async move { gcs_anon.read_all("gs://gcs-bucket/data.parquet").await })
            .unwrap_err();
    assert_eq!(gcs_anon_err.code, ErrorCode::AuthRequired);
    assert!(
        gcs_anon_err
            .message
            .contains("GOOGLE_APPLICATION_CREDENTIALS")
            && gcs_anon_err.message.contains("type = \"gcs\"")
            && gcs_anon_err.message.contains("credential_file"),
        "{}",
        gcs_anon_err.message
    );

    let gcs_auth_creds = StorageCredentials::from_properties(
        "gs://gcs-bucket",
        HashMap::from([
            ("gcs.service.host".into(), gcs_endpoint),
            ("gcs.oauth2.token".into(), gcs_secret_token.to_owned()),
        ]),
    )
    .unwrap();
    let gcs_auth = OpenDalObjectStore::with_credentials(gcs_auth_creds);
    let gcs_auth_err =
        goose_io::run_io(async move { gcs_auth.read_all("gs://gcs-bucket/data.parquet").await })
            .unwrap_err();
    assert_eq!(gcs_auth_err.code, ErrorCode::AuthRequired);
    assert!(
        gcs_auth_err
            .message
            .contains("GOOGLE_APPLICATION_CREDENTIALS")
            && gcs_auth_err.message.contains("credential_file")
            && !gcs_auth_err.message.contains(gcs_secret_token),
        "{}",
        gcs_auth_err.message
    );
    gcs_server.join().unwrap();
}
