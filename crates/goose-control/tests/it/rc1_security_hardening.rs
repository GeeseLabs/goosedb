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
use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::worker_channel::WorkerChannelClient;
use goose_control::worker_channel::WorkerChannelConfig;
use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

struct RunningServer {
    addr: SocketAddr,
    shutdown: async_shutdown::Shutdown,
    task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
}

impl RunningServer {
    async fn start(control: ControlPlane) -> Self {
        let server = HttpControlServer::bind("127.0.0.1:0", control)
            .await
            .expect("bind loopback");
        let addr = server.local_addr();
        let (shutdown, guard) = async_shutdown::new();
        let watch = guard.watch();
        let task = tokio::spawn(async move { server.serve(watch).await });
        Self {
            addr,
            shutdown,
            task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn stop(self) {
        self.shutdown.request_shutdown();
        let _ = self.task.await;
    }
}

async fn raw_http_exchange(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> (u16, Vec<(String, String)>, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(payload) = body {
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
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let headers = lines
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        })
        .collect();
    (status, headers, body_text.to_owned())
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn assert_security_headers(headers: &[(String, String)], context: &str) {
    assert_eq!(
        header_value(headers, "x-content-type-options"),
        Some("nosniff"),
        "missing X-Content-Type-Options: nosniff on {context}: {headers:?}"
    );
    assert_eq!(
        header_value(headers, "x-frame-options"),
        Some("DENY"),
        "missing X-Frame-Options: DENY on {context}: {headers:?}"
    );
}

#[tokio::test]
async fn worker_channel_rejects_any_origin_header_and_allows_native_worker() {
    let cluster_key = "rc1-b-cluster-key-fixture";
    let allowed_origin = "https://console.example.com";

    // Case 1: unauthenticated loopback coordinator (classic CSWSH target from browser tabs).
    let open_control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        cors_allow_origins: vec![allowed_origin.into()],
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();
    let open_server = RunningServer::start(open_control).await;
    let same_origin = format!("http://{}", open_server.addr);

    for origin in [
        "https://evil.example",
        "null",
        allowed_origin,
        same_origin.as_str(),
        "",
    ] {
        let (status, headers, body) = raw_http_exchange(
            open_server.addr,
            "GET",
            "/api/v1/internal/worker/channel",
            &[
                ("Upgrade", "websocket"),
                ("Connection", "Upgrade"),
                ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
                ("Sec-WebSocket-Version", "13"),
                ("Origin", origin),
            ],
            None,
        )
        .await;
        assert_eq!(
            status, 403,
            "expected 403 for Origin={origin:?} on unauthenticated worker channel: {body}"
        );
        assert_security_headers(&headers, "worker_channel Origin rejection");
    }

    // Native worker without Origin connects cleanly.
    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default().with_num_drivers(1),
        goose_lakehouse::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let client = WorkerChannelClient::connect(
        &worker,
        &WorkerChannelConfig {
            coordinator_url: open_server.base_url(),
            worker_id: "native-tunnel-w1".into(),
            memory_budget_bytes: None,
            direct_tcp_addr: None,
            http_addr: None,
            auth_token: None,
        },
    )
    .await
    .expect("native worker without Origin must upgrade");
    client.close().await;
    tokio::task::spawn_blocking(move || worker.stop())
        .await
        .unwrap();
    open_server.stop().await;

    // Case 2: authenticated coordinator still rejects Origin even when valid cluster token is sent.
    let auth_control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        cors_allow_origins: vec![allowed_origin.into()],
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(16)),
        JobOptions {
            cluster_auth: BearerToken::new(cluster_key.into()).unwrap().into(),
            ..Default::default()
        },
    )
    .unwrap();
    let auth_server = RunningServer::start(auth_control).await;
    let bearer = format!("Bearer {cluster_key}");
    let (status, headers, body) = raw_http_exchange(
        auth_server.addr,
        "GET",
        "/api/v1/internal/worker/channel",
        &[
            ("Authorization", &bearer),
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
            ("Origin", allowed_origin),
        ],
        None,
    )
    .await;
    assert_eq!(
        status, 403,
        "expected 403 even with valid cluster token when Origin is present: {body}"
    );
    assert_security_headers(&headers, "authenticated worker_channel Origin rejection");

    // All other /api/v1/internal/worker/* routes also reject any Origin header, even when
    // cors_allow_origins lists that origin and a valid cluster token is supplied.
    for (method, path, body_bytes) in [
        ("GET", "/api/v1/internal/worker/bootstrap", None),
        ("OPTIONS", "/api/v1/internal/worker/bootstrap", None),
        (
            "POST",
            "/api/v1/internal/worker/register",
            Some(&br#"{"worker_id":"w1","rpc_addr":"127.0.0.1:9001","cpu_cores":1}"#[..]),
        ),
        (
            "POST",
            "/api/v1/internal/worker/heartbeat",
            Some(&br#"{"worker_id":"w1","generation":"1","active_tasks":0}"#[..]),
        ),
        ("POST", "/api/v1/internal/worker/w1/drain", Some(&b"{}"[..])),
        (
            "POST",
            "/api/v1/internal/worker/w1/undrain",
            Some(&b"{}"[..]),
        ),
    ] {
        let mut req_headers = vec![
            ("Authorization", bearer.as_str()),
            ("Origin", allowed_origin),
        ];
        if body_bytes.is_some() {
            req_headers.push(("Content-Type", "application/json"));
        }
        let (status, headers, resp_body) =
            raw_http_exchange(auth_server.addr, method, path, &req_headers, body_bytes).await;
        assert_eq!(
            status, 403,
            "expected 403 for {method} {path} with Origin header: {resp_body}"
        );
        assert!(
            header_value(&headers, "access-control-allow-origin").is_none(),
            "internal worker route {method} {path} must never emit CORS headers: {headers:?}"
        );
        assert_security_headers(&headers, path);
    }
    auth_server.stop().await;
}

#[tokio::test]
async fn ui_mode_disables_all_remote_worker_endpoints_and_registration() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "ui".into(),
        num_threads: 1,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();
    assert!(!control.allows_remote_workers());

    // Direct Rust API registration is refused in ui mode.
    let err = control
        .register_worker("ui-w1".into(), "127.0.0.1:9001".into(), None, 1)
        .expect_err("register_worker must fail in ui mode");
    assert_eq!(err.code, ErrorCode::AccessDenied);

    let server = RunningServer::start(control).await;

    // WebSocket worker channel upgrade is refused in ui mode even without Origin.
    let (status, headers, body) = raw_http_exchange(
        server.addr,
        "GET",
        "/api/v1/internal/worker/channel",
        &[
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ],
        None,
    )
    .await;
    assert_eq!(
        status, 403,
        "expected 403 on ui worker channel upgrade: {body}"
    );
    assert_security_headers(&headers, "ui worker channel rejection");

    // All other /api/v1/internal/worker/* endpoints are also refused in ui mode.
    let cases = [
        ("GET", "/api/v1/internal/worker/bootstrap", None),
        (
            "POST",
            "/api/v1/internal/worker/register",
            Some(&br#"{"worker_id":"w1","rpc_addr":"127.0.0.1:9001","cpu_cores":1}"#[..]),
        ),
        (
            "POST",
            "/api/v1/internal/worker/heartbeat",
            Some(&br#"{"worker_id":"w1","generation":"1","active_tasks":0}"#[..]),
        ),
        ("POST", "/api/v1/internal/worker/w1/drain", Some(&b"{}"[..])),
        (
            "POST",
            "/api/v1/internal/worker/w1/undrain",
            Some(&b"{}"[..]),
        ),
    ];
    for (method, path, body) in cases {
        let extra = if body.is_some() {
            vec![("Content-Type", "application/json")]
        } else {
            Vec::new()
        };
        let (status, headers, resp_body) =
            raw_http_exchange(server.addr, method, path, &extra, body).await;
        assert_eq!(
            status, 403,
            "expected 403 for {method} {path} in ui mode: {resp_body}"
        );
        assert_security_headers(&headers, path);
    }

    server.stop().await;
}

#[tokio::test]
async fn http_responses_always_include_security_headers() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 1,
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
    .unwrap();
    let server = RunningServer::start(control).await;

    // 1. HTML console
    let (status, headers, _) = raw_http_exchange(server.addr, "GET", "/", &[], None).await;
    assert_eq!(status, 200);
    assert_security_headers(&headers, "GET /");

    // 2. JSON health & cluster endpoints
    for path in ["/healthz", "/api/v1/cluster"] {
        let (status, headers, _) = raw_http_exchange(server.addr, "GET", path, &[], None).await;
        assert_eq!(status, 200, "unexpected status for {path}");
        assert_security_headers(&headers, path);
    }

    // 3. Error response (404)
    let (status, headers, _) =
        raw_http_exchange(server.addr, "GET", "/api/v1/does-not-exist", &[], None).await;
    assert_eq!(status, 404);
    assert_security_headers(&headers, "404 error");

    // 4. Synchronous query response
    let query_body = br#"{"sql":"SELECT 1 AS a"}"#;
    let (status, headers, _) = raw_http_exchange(
        server.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        Some(query_body),
    )
    .await;
    assert_eq!(status, 200);
    assert_security_headers(&headers, "POST /api/v1/query");

    // 5. Streamed job results response (chunked NDJSON)
    let job_body = br#"{"sql":"SELECT 1 AS a","wait_ms":5000}"#;
    let (status, headers, resp_text) = raw_http_exchange(
        server.addr,
        "POST",
        "/api/v1/jobs",
        &[("Content-Type", "application/json")],
        Some(job_body),
    )
    .await;
    assert_eq!(status, 200);
    assert_security_headers(&headers, "POST /api/v1/jobs");
    let job_json: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
    let job_id = job_json["job_id"].as_str().unwrap();
    let (status, headers, _) = raw_http_exchange(
        server.addr,
        "GET",
        &format!("/api/v1/jobs/{job_id}/results"),
        &[("Accept", "application/x-ndjson")],
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_security_headers(&headers, "GET /api/v1/jobs/{id}/results stream");

    server.stop().await;
}

#[test]
fn session_overlay_filters_local_roots_by_rbac_and_denies_internal_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let public_dir = dir.path().join("public_mount");
    let secret_dir = dir.path().join("secret_mount");
    let internal_state = public_dir.join("_goose_state");
    std::fs::create_dir_all(&internal_state).unwrap();
    std::fs::create_dir_all(&secret_dir).unwrap();

    let ws_toml = format!(
        r#"
[catalogs.pub_cat]
type = "directory"
uri = '{}'

[catalogs.sec_cat]
type = "directory"
uri = '{}'
"#,
        public_dir.display(),
        secret_dir.display()
    );
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&ws_toml).unwrap();

    let mut rules = std::collections::BTreeMap::new();
    rules.insert(
        "pub_cat".to_owned(),
        goose_control::CatalogAccessRule {
            public: false,
            allow_roles: vec!["analyst".to_owned()],
            maintain_roles: vec![],
            write_roles: vec![],
        },
    );
    rules.insert(
        "sec_cat".to_owned(),
        goose_control::CatalogAccessRule {
            public: false,
            allow_roles: vec!["finance".to_owned()],
            maintain_roles: vec![],
            write_roles: vec![],
        },
    );
    let access_policy = goose_control::CatalogAccessPolicy::deny_by_default(rules);

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 1,
        allow_local_paths: false,
        warehouse_dir: Some(secret_dir.clone()),
        remote_spill_uri: Some("s3://bucket/_goose_spill".into()),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(16)),
        JobOptions {
            state_uri: Some("s3://bucket/_goose_state".into()),
            scratch_dir: Some(internal_state.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(access_policy));

    let mut analyst_ctrl = control.clone();
    let mut principal = (*analyst_ctrl.principal_mut_for_test()).as_ref().clone();
    principal.roles = vec!["analyst".into()];
    principal.scopes.clear();
    principal.scopes.insert("query:read".into());
    *analyst_ctrl.principal_mut_for_test() = Arc::new(principal);
    let overlay = analyst_ctrl.session_overlay();
    let loc_policy = overlay.catalog.location_policy();

    // Permitted mount root is readable; unauthorized mount & warehouse_dir are excluded (P1-2).
    assert!(
        loc_policy
            .check_read_path(&public_dir.join("ok.parquet").to_string_lossy())
            .is_ok()
    );
    assert!(
        loc_policy
            .check_read_path(&secret_dir.join("secret.parquet").to_string_lossy())
            .is_err(),
        "unauthorized mount and warehouse_dir must not be granted to session_overlay"
    );
    // Coordinator internal local scratch_dir nested under an authorized mount AND remote
    // state_uri/remote_spill_uri are denied at the LocationPolicy boundary (P1-1), while
    // SHOW TABLES on the parent public mount still succeeds without AccessDenied (P1-5).
    assert!(
        loc_policy
            .check_read_path(&internal_state.join("results/job.parquet").to_string_lossy())
            .is_err(),
        "coordinator internal scratch_dir must be denied even inside an authorized mount"
    );
    assert!(
        loc_policy
            .check_read_path("s3://bucket/_goose_state/results/job.parquet")
            .is_err(),
        "coordinator internal remote state_uri must be denied"
    );
    assert!(
        loc_policy
            .check_read_path("s3a://bucket/%5fgoose_spill/run0.bin")
            .is_err(),
        "coordinator remote_spill_uri must be denied across scheme aliases & percent-encoding"
    );
    let show_res = overlay.execute_sql("SHOW TABLES", None);
    assert!(
        show_res.is_ok(),
        "SHOW TABLES on public mount containing denied _goose_state subdir must succeed: {show_res:?}"
    );

    // P1-1: A durable sink query (`COPY TO`) on a coordinator with a configured `spill_dir`
    // must open internal spill via the operator-level runtime rather than self-denying, while
    // writing directly into the denied `spill_dir` remains rejected.
    let spill_dir = dir.path().join("internal_spill");
    std::fs::create_dir_all(&spill_dir).unwrap();
    let spill_control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 1,
        allow_local_paths: true,
        spill_dir: Some(spill_dir.clone()),
        ..Default::default()
    });
    let spill_overlay = spill_control.session_overlay();
    let copy_ok_path = public_dir.join("out.parquet");
    let copy_ok = spill_overlay.execute_sql(
        &format!("COPY (SELECT 1 AS a) TO '{}'", copy_ok_path.display()),
        None,
    );
    assert!(
        copy_ok.is_ok(),
        "durable COPY TO authorized mount must not self-deny internal spill: {copy_ok:?}"
    );
    let copy_denied_path = spill_dir.join("escape.parquet");
    let copy_denied = spill_overlay.execute_sql(
        &format!("COPY (SELECT 1 AS a) TO '{}'", copy_denied_path.display()),
        None,
    );
    assert!(
        copy_denied.is_err(),
        "COPY TO coordinator internal spill_dir must be denied"
    );

    // P0-1: A RemoteUntrusted workspace overlay must still inherit coordinator internal storage
    // denials even when `set_location_policy` is applied after workspace binding.
    let mut remote_session = goose_session::SessionContext::new();
    remote_session
        .apply_workspace(
            &goose_lakehouse::workspace::WorkspaceSpec::default(),
            goose_lakehouse::workspace::TrustPosture::RemoteUntrusted,
        )
        .unwrap();
    remote_session.set_location_policy(
        goose_io::LocationPolicy::default()
            .with_denied_local_roots(vec![internal_state.clone()])
            .with_denied_remote_prefixes(vec![
                "https://internal.example.com/_goose_state".into(),
                "abfss://cont@myacct.dfs.core.windows.net/_goose_state".into(),
                "s3://bucket/dir%252f_secret".into(),
            ]),
    );
    let remote_pol = remote_session.location_policy();
    assert!(
        remote_pol
            .check_read_path("https://internal.example.com/_goose_state/job.parquet")
            .is_err(),
        "RemoteUntrusted workspace must not mask coordinator remote denials"
    );
    // P1-2: Trailing dot FQDN on HTTP(S) host must not bypass denied remote prefix.
    assert!(
        remote_pol
            .check_read_path("https://internal.example.com./_goose_state/job.parquet")
            .is_err(),
        "HTTP(S) trailing-dot FQDN must not bypass denied remote prefix"
    );
    // P1-3: Azure accountless `az://cont/...` must fail-closed against `abfss://cont@acct...`.
    assert!(
        remote_pol
            .check_read_path("az://cont/_goose_state/job.parquet")
            .is_err(),
        "accountless az:// URI must not bypass abfss://...@acct denial"
    );
    let rev_az = goose_io::LocationPolicy::default()
        .with_denied_remote_prefixes(vec!["az://cont/_goose_state".into()]);
    assert!(
        rev_az
            .check_read_path("abfss://cont@myacct.dfs.core.windows.net/_goose_state/job.parquet")
            .is_err(),
        "abfss://...@acct URI must not bypass accountless az:// denial"
    );
    // P2: Pre-normalized `%25` literal must not double-decode into a `/` false match.
    assert!(
        remote_pol
            .check_read_path("s3://bucket/dir/_secret/file.parquet")
            .is_ok(),
        "percent-encoded %252f denied prefix must not double-decode to match /"
    );
}
