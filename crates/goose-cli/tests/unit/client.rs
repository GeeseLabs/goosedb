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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use api::client::*;
use goose_cli::test_utils as api;
use reqwest::Method;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;

#[test]
fn remote_catalog_cache_times_out_applies_backoff_and_resets() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let respond_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_attempts = attempts.clone();
    let server_respond_ok = respond_ok.clone();
    runtime.spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            server_attempts.fetch_add(1, Ordering::SeqCst);
            let ok = server_respond_ok.load(Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    head.starts_with("POST /api/v1/query "),
                    "expected ephemeral POST /api/v1/query, got: {head}"
                );
                if ok {
                    assert!(head.contains("\"ephemeral\":true"), "{head}");
                    assert!(head.contains("system.catalogs"), "{head}");
                    assert!(head.contains("system.schemas"), "{head}");
                    assert!(head.contains("system.tables"), "{head}");
                    assert!(head.contains("system.columns"), "{head}");
                    let body = r#"{"job_id":"job_cat_1","state":"SUCCEEDED","columns":["kind","catalog_name","schema_name","table_name","column_name","detail","ord"],"types":["VARCHAR","VARCHAR","VARCHAR","VARCHAR","VARCHAR","VARCHAR","BIGINT"],"rows":[["catalog","c1","","","","directory",0],["schema","c1","default","","","",0],["table","c1","default","orders","","parquet",0],["column","c1","default","orders","id","BIGINT",1]],"truncated":false}"#;
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(reply.as_bytes()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            });
        }
    });

    let ctx = goose_ir::GlobalContext::isolated().build();
    let remote = Remote::from_endpoint_and_token(&ctx, &format!("http://{addr}"), None).unwrap();
    let cache = RemoteCatalogCache::with_timeout(
        remote,
        runtime.handle(),
        std::time::Duration::from_millis(80),
    );

    let t0 = goose_ir::GlobalContext::isolated()
        .unix_micros(1_000_000)
        .build();
    assert!(cache.snapshot(&t0).tables.is_empty());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // Within the 5s backoff window, repeated Tab completion does not hit the server.
    let t1 = goose_ir::GlobalContext::isolated()
        .unix_micros(3_000_000)
        .build();
    assert!(cache.snapshot(&t1).tables.is_empty());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    respond_ok.store(true, Ordering::SeqCst);
    // Past the 5s backoff window, the next snapshot refreshes automatically.
    let t2 = goose_ir::GlobalContext::isolated()
        .unix_micros(6_500_000)
        .build();
    let snap = cache.snapshot(&t2);
    assert_eq!(snap.tables, ["c1.orders"]);
    assert_eq!(snap.columns_by_table["c1.orders"], ["id"]);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    // Subsequent calls hit the warm cache without issuing a request.
    assert_eq!(cache.snapshot(&t2).tables, ["c1.orders"]);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    cache.reset();
    assert_eq!(cache.snapshot(&t2).tables, ["c1.orders"]);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn state_id_affinity_survives_coordinator_restart_and_rejects_mismatch() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let submitted = r#"{"job_id":"job_1","coordinator_id":"coord-1","state_id":"state-1"}"#;
        let restarted = r#"{"job_id":"job_2","coordinator_id":"coord-2","state_id":"state-1"}"#;
        let cancelled = r#"{"job_id":"job_1","state":"CANCELLED","coordinator_id":"coord-2","state_id":"state-1"}"#;
        let cases: &[(&str, Option<&str>, &str, &str, &str)] = &[
            (
                "POST /api/v1/jobs ",
                None,
                "200 OK",
                "X-Goose-Coordinator-Id: coord-1\r\nX-Goose-State-Id: state-1\r\n",
                submitted,
            ),
            (
                "POST /api/v1/jobs ",
                Some("state-1"),
                "200 OK",
                "X-Goose-Coordinator-Id: coord-2\r\nX-Goose-State-Id: state-1\r\n",
                restarted,
            ),
            (
                "DELETE /api/v1/jobs/job_1 ",
                Some("state-1"),
                "200 OK",
                "X-Goose-Coordinator-Id: coord-2\r\nX-Goose-State-Id: state-1\r\n",
                cancelled,
            ),
            (
                "DELETE /api/v1/jobs/job_1 ",
                Some("state-1"),
                "200 OK",
                "X-Goose-Coordinator-Id: coord-2\r\nX-Goose-State-Id: state-2\r\n",
                cancelled,
            ),
            (
                "DELETE /api/v1/jobs/job_1 ",
                Some("coord-2"),
                "200 OK",
                "X-Goose-Coordinator-Id: coord-2\r\nX-Goose-State-Id: state-2\r\n",
                cancelled,
            ),
            (
                "GET /api/v1/jobs/job_1/results ",
                Some("state-1"),
                "409 Conflict",
                "X-Goose-Coordinator-Id: coord-2\r\nX-Goose-State-Id: state-2\r\n",
                "{}",
            ),
            (
                "DELETE /api/v1/jobs/job_1 ",
                Some("state-1"),
                "200 OK",
                "",
                cancelled,
            ),
        ];
        for (prefix, expected_header, status, extra_headers, body) in cases {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert!(line.starts_with(prefix), "{line}");
            let mut length = 0usize;
            let mut seen_affinity = None;
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                    if name.eq_ignore_ascii_case("x-goose-coordinator-id") {
                        seen_affinity = Some(value.trim().to_owned());
                    }
                }
            }
            assert_eq!(seen_affinity.as_deref(), *expected_header);
            stream.read_exact(&mut vec![0; length]).await.unwrap();
            let response = format!(
                "HTTP/1.1 {status}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });

    let ctx = goose_ir::GlobalContext::isolated().build();
    let remote = Remote::from_endpoint_and_token(&ctx, &format!("http://{address}"), None).unwrap();

    // submit promotes state_id as the durable affinity scope on JobRef.
    let reference = remote.submit("SELECT 1").await.unwrap();
    assert_eq!(reference.id, "job_1");
    assert_eq!(reference.coordinator.as_deref(), Some("state-1"));

    // After coordinator restart (new X-Goose-Coordinator-Id, same X-Goose-State-Id),
    // follow-up requests pinned to state_id succeed.
    let pinned = reference.coordinator.as_deref();
    let body = json!({"sql": "SELECT 2", "inputs": {"prior": "job_1"}});
    let reply = remote
        .call_on(Method::POST, "/api/v1/jobs", Some(&body), pinned)
        .await
        .unwrap();
    assert_eq!(reply["job_id"], "job_2");

    let cancelled = remote
        .call_on(Method::DELETE, "/api/v1/jobs/job_1", None, pinned)
        .await
        .unwrap();
    assert_eq!(cancelled["state"], "CANCELLED");

    // When neither X-Goose-State-Id nor X-Goose-Coordinator-Id matches, reject with HTTP 409.
    let mismatch = remote
        .call_on(Method::DELETE, "/api/v1/jobs/job_1", None, pinned)
        .await
        .unwrap_err()
        .to_string();
    assert!(mismatch.contains("Coordinator changed"), "{mismatch}");
    assert!(mismatch.contains("state-1"), "{mismatch}");
    assert!(mismatch.contains("state-2"), "{mismatch}");

    // Matching X-Goose-Coordinator-Id still satisfies affinity even if state_id differs.
    let by_coordinator = remote
        .call_on(Method::DELETE, "/api/v1/jobs/job_1", None, Some("coord-2"))
        .await
        .unwrap();
    assert_eq!(by_coordinator["state"], "CANCELLED");

    // Result fetch error path also reports affinity mismatch when neither header matches.
    let fetch_err = remote
        .fetch_results(&reference, None, pinned)
        .await
        .unwrap_err()
        .to_string();
    assert!(fetch_err.contains("Coordinator changed"), "{fetch_err}");

    // Responses without affinity headers do not spuriously fail.
    let no_headers = remote
        .call_on(Method::DELETE, "/api/v1/jobs/job_1", None, pinned)
        .await
        .unwrap();
    assert_eq!(no_headers["state"], "CANCELLED");

    server.await.unwrap();
}

#[tokio::test]
async fn only_transient_job_status_failures_are_retried() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctx = goose_ir::GlobalContext::isolated().build();
    let remote = Remote::from_endpoint_and_token(
        &ctx,
        &format!("http://{}", listener.local_addr().unwrap()),
        None,
    )
    .unwrap();
    let server = tokio::spawn(async move {
        for (job, statuses) in [
            ("a", &[0, 503, 200][..]),
            ("b", &[404]),
            ("c", &[500; 4]),
            ("d", &[200]),
        ] {
            for status in statuses {
                let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert!(
                    line.starts_with(&format!("GET /api/v1/jobs/{job}?wait_ms=")),
                    "{line}"
                );
                if *status == 0 {
                    continue;
                }
                let body = format!(r#"{{"job_id":"{job}","state":"SUCCEEDED"}}"#);
                let reply = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
            }
        }
    });
    for (id, success) in [("a", true), ("b", false), ("c", false), ("d", true)] {
        let reply = remote.wait(&JobRef::from(id.to_owned()), false).await;
        assert_eq!(reply.is_ok(), success, "{reply:?}");
    }
    server.await.unwrap();
}

#[tokio::test]
async fn oauth2_token_bounds_response_size_and_redacts_credentials() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // 1. Oversized 200 OK body (> 1 MiB) must be rejected by read_bounded_body.
        {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = stream.read(&mut req_buf).await;
            let body = vec![b'x'; 1024 * 1024 + 512];
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&body).await;
        }
        // 2. Immediate connection close triggers transport error with credentialed token_url.
        {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        }
        // 3. Oversized 500 error body is truncated without failing on size limit.
        {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = stream.read(&mut req_buf).await;
            let body = vec![b'E'; 32 * 1024];
            let header = format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&body).await;
        }
    });

    let make_creds =
        |endpoint: String| goose_lakehouse::iceberg::rest_client::OAuthClientCredentials {
            client_id: "cid".into(),
            client_secret: "csecret".into(),
            scope: None,
            audience: None,
            token_endpoint: Some(endpoint),
        };

    let oversized = fetch_oauth2_token(&make_creds(format!("http://{addr}/token")))
        .await
        .unwrap_err()
        .to_string();
    assert!(oversized.contains("size limit"), "{oversized}");

    let transport_err = fetch_oauth2_token(&make_creds(format!(
        "http://alice:supersecret@{addr}/token?client_secret=leakme"
    )))
    .await
    .unwrap_err()
    .to_string();
    assert!(!transport_err.contains("supersecret"), "{transport_err}");
    assert!(!transport_err.contains("alice"), "{transport_err}");
    assert!(!transport_err.contains("leakme"), "{transport_err}");

    let status_err = fetch_oauth2_token(&make_creds(format!("http://{addr}/token")))
        .await
        .unwrap_err()
        .to_string();
    assert!(status_err.contains("HTTP 500"), "{status_err}");
    assert!(
        status_err.len() < 4096,
        "error snippet not bounded: {}",
        status_err.len()
    );

    server.await.unwrap();
}
