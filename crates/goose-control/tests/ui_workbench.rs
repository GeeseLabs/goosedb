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

use std::net::SocketAddr;
use std::sync::Arc;

use asyncband::shutdown as async_shutdown;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    host_override: Option<&str>,
    body: Option<&[u8]>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
    let host = host_override
        .map(str::to_owned)
        .unwrap_or_else(|| addr.to_string());
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
    if let Some(payload) = body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    if let Some(payload) = body {
        stream.write_all(payload).await.unwrap();
    }
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_text) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, body_text.to_owned())
}

#[tokio::test]
async fn ui_preset_serves_console_enforces_confinement_and_exposes_no_local_files_route() {
    let mount_dir = tempfile::tempdir().unwrap();
    let outside_dir = tempfile::tempdir().unwrap();

    let orders_csv = mount_dir.path().join("orders.csv");
    std::fs::write(&orders_csv, "id,amount\n1,10.5\n2,25.0\n").unwrap();
    let outside_csv = outside_dir.path().join("outside.csv");
    std::fs::write(&outside_csv, "secret\n42\n").unwrap();

    let canonical_mount = mount_dir.path().canonicalize().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "ui".into(),
        allow_local_paths: false,
        allowed_local_roots: vec![canonical_mount.clone()],
        num_threads: 2,
        memory_limit_bytes: Some(256 * 1024 * 1024),
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(32)), JobOptions::default())
    .unwrap();

    let server = HttpControlServer::bind("127.0.0.1:0", control)
        .await
        .unwrap();
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback());

    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let task = tokio::spawn(async move { server.serve(watch).await });

    // 1. Embedded console HTML is served on /
    let (status, html) = send_http(addr, "GET", "/", None, None).await;
    assert_eq!(status, 200);
    assert!(html.contains("<!doctype html>") || html.contains("<!DOCTYPE html>"));

    // 2. Host rebinding guard rejects non-matching Host header
    let (status, _) = send_http(
        addr,
        "GET",
        "/api/v1/cluster",
        Some("evil.example:8080"),
        None,
    )
    .await;
    assert_eq!(status, 403);

    // 3. `/api/v1/local-files` and `/api/v1/tables` are permanently removed (return 404).
    for retired in ["/api/v1/local-files", "/api/v1/tables"] {
        let (status, body) = send_http(addr, "GET", retired, None, None).await;
        assert_eq!(status, 404, "unexpected body for {retired}: {body}");
    }

    // 4. Cluster endpoint exposes local engine posture without local_files_root or notebooks.
    let (status, cluster_body) = send_http(addr, "GET", "/api/v1/cluster", None, None).await;
    assert_eq!(status, 200);
    let cluster_json: Value = serde_json::from_str(&cluster_body).unwrap();
    assert_eq!(cluster_json["mode"], "ui");
    assert_eq!(cluster_json["sandbox"]["local_path_confinement"], true);
    assert_eq!(cluster_json["local_engine"]["threads"], 2);
    assert_eq!(
        cluster_json["sandbox"]["memory_limit_bytes"],
        256 * 1024 * 1024
    );
    assert!(
        cluster_json["local_engine"]
            .get("local_files_root")
            .is_none()
    );
    assert!(cluster_json["sandbox"].get("notebooks_enabled").is_none());
    assert_eq!(cluster_json["sandbox"]["max_input_rows"], 1_000_000);
    assert_eq!(cluster_json["sandbox"]["max_input_bytes"], 134_217_728);

    // 5. Query confined CSV via /api/v1/jobs returns rows + physical plan + spill telemetry
    let orders_canon = orders_csv.canonicalize().unwrap();
    let query_body = serde_json::to_vec(&json!({
        "sql": format!("SELECT id, amount FROM '{}' ORDER BY id", orders_canon.display()),
        "wait_ms": 5000
    }))
    .unwrap();
    let (status, job_body) = send_http(addr, "POST", "/api/v1/jobs", None, Some(&query_body)).await;
    assert!(
        status == 200 || status == 201,
        "unexpected HTTP {status}: {job_body}"
    );
    let job_json: Value = serde_json::from_str(&job_body).unwrap();
    assert_eq!(job_json["state"], "SUCCEEDED", "job failed: {job_json}");
    assert_eq!(job_json["total_rows"], 2);
    assert!(
        job_json["physical_plan"]
            .as_str()
            .is_some_and(|p| !p.is_empty())
    );
    assert!(job_json["profile"].is_object());
    assert_eq!(job_json["progress"]["spilled_bytes"], 0);

    // 6. Confined server refuses reading files outside mounted directory
    let outside_canon = outside_csv.canonicalize().unwrap();
    let escape_body = serde_json::to_vec(&json!({
        "sql": format!("SELECT * FROM '{}'", outside_canon.display()),
        "wait_ms": 5000
    }))
    .unwrap();
    let (_status, escape_resp) =
        send_http(addr, "POST", "/api/v1/jobs", None, Some(&escape_body)).await;
    let escape_json: Value = serde_json::from_str(&escape_resp).unwrap();
    assert_ne!(
        escape_json.get("state").and_then(Value::as_str),
        Some("SUCCEEDED"),
        "expected confined ui server to reject outside file: {escape_json}"
    );

    shutdown.request_shutdown();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn local_files_endpoint_is_removed_in_serve_mode() {
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();
    let server = HttpControlServer::bind("127.0.0.1:0", control)
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let task = tokio::spawn(async move { server.serve(watch).await });

    let (status, body) = send_http(addr, "GET", "/api/v1/local-files", None, None).await;
    assert_eq!(status, 404, "{body}");

    shutdown.request_shutdown();
    task.await.unwrap().unwrap();
}
