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
use goose_control::AuthState;
use goose_control::BearerToken;
use goose_control::CatalogAccessPolicy;
use goose_control::ClusterTokens;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::LocalWorkspaceSource;
use goose_control::MemoryJobStore;
use goose_control::REDACTED_SECRET_PLACEHOLDER;
use goose_control::RemoteWorkspaceSource;
use goose_control::WorkspaceCandidateCheck;
use goose_control::WorkspaceLoad;
use goose_control::WorkspaceSource;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::credentials::StorageCredentials;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    let mut has_ct = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("content-type") {
            has_ct = true;
        }
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(payload) = body {
        if !has_ct {
            req.push_str("Content-Type: application/json\r\n");
        }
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
    (status, head.to_owned(), body_text.to_owned())
}

async fn start_server(
    control: ControlPlane,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    let server = HttpControlServer::bind("127.0.0.1:0", control)
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let task = tokio::spawn(async move {
        let _ = server.serve(watch).await;
    });
    (addr, shutdown, task)
}

#[tokio::test]
async fn get_workspace_without_file_reports_not_editable_and_put_returns_403() {
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200, "body: {body}");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["editable"], false);
    assert_eq!(doc["path_basename"], Value::Null);
    assert_eq!(doc["content"], "");
    assert_eq!(doc["etag"], "");
    assert_eq!(doc["has_auth_section"], false);
    assert_eq!(doc["read_only"], false);

    let payload = serde_json::to_vec(&json!({
        "content": "[defaults]\n",
        "expected_etag": ""
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(status, 403, "expected 403 when not editable, got: {body}");

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn get_workspace_redacts_inline_secrets_and_put_rejects_placeholders_or_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let raw_secret_doc = r#"[auth.s3_prod]
type = "s3"
region = "us-east-1"
access_key_id = { literal = "AKIA_LITERAL_KEY_999" }
secret_access_key = { literal = "TOP_SECRET_VALUE_XYZ" }

[auth.api_tok]
type = "bearer"
token = { literal = "BEARER_SECRET_TOKEN_777" }

[catalogs.demo]
type = "sample"
dataset = "tpch"
sf = 0.01
"#;
    std::fs::write(&ws_path, raw_secret_doc).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let (addr, shutdown, task) = start_server(control).await;

    let (status, head, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200, "body: {body}");
    assert!(head.contains("ETag:"), "expected ETag header: {head}");
    assert!(!body.contains("AKIA_LITERAL_KEY_999"));
    assert!(!body.contains("TOP_SECRET_VALUE_XYZ"));
    assert!(!body.contains("BEARER_SECRET_TOKEN_777"));

    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["editable"], true);
    assert_eq!(doc["path_basename"], "Goosefile.toml");
    assert_eq!(doc["has_auth_section"], true);
    assert_eq!(doc["has_redacted_secrets"], true);
    assert_eq!(doc["read_only"], false);
    let etag = doc["etag"].as_str().unwrap().to_owned();
    assert_eq!(etag.len(), 64, "SHA-256 hex etag expected");
    let redacted_content = doc["content"].as_str().unwrap();
    assert!(redacted_content.contains(REDACTED_SECRET_PLACEHOLDER));

    // 1. Submitting redacted placeholder back is rejected with 400.
    let payload_placeholder = serde_json::to_vec(&json!({
        "content": redacted_content,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace",
        &[],
        Some(&payload_placeholder),
    )
    .await;
    assert_eq!(status, 400, "placeholder must return 400: {body}");

    // 2. Trying to overwrite or remove the redacted secret section is rejected with 400.
    let overwrite_doc = r#"[auth.s3_prod]
type = "s3"
region = "us-east-1"
access_key_id = { env = "AWS_KEY" }
secret_access_key = { env = "AWS_SECRET" }

[catalogs.demo]
type = "sample"
dataset = "tpch"
sf = 0.01
"#;
    let payload_overwrite = serde_json::to_vec(&json!({
        "content": overwrite_doc,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace",
        &[],
        Some(&payload_overwrite),
    )
    .await;
    assert_eq!(
        status, 400,
        "overwriting redacted auth section must return 400: {body}"
    );

    // Disk file must remain completely untouched.
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), raw_secret_doc);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn read_only_allows_get_and_reload_but_rejects_put_with_403() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let initial = "[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    std::fs::write(&ws_path, initial).unwrap();

    let ws_for_reload = ws_path.clone();
    let base = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(16)),
            JobOptions {
                read_only: true,
                ..Default::default()
            },
        )
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let target = base.clone();
    let control = base.with_reloader(Arc::new(move || {
        let loaded = goose_io::workspace::load_from_path(
            &ws_for_reload,
            None,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .map_err(ControlError::from_io)?;
        target.reload_workspace_with_summary(None, Some(&loaded.spec))
    }));
    let (addr, shutdown, task) = start_server(control).await;

    // GET succeeds with editable=false, read_only=true.
    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200, "body: {body}");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["editable"], false);
    assert_eq!(doc["read_only"], true);
    assert_eq!(doc["content"], initial);

    // POST /api/v1/cluster/reload STILL succeeds in read_only mode!
    let (status, _, body) =
        send_http(addr, "POST", "/api/v1/cluster/reload", &[], Some(b"{}")).await;
    assert_eq!(status, 200, "reload must succeed in read-only mode: {body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 1);

    // PUT /api/v1/workspace is blocked with 403 Forbidden.
    let payload = serde_json::to_vec(&json!({
        "content": initial,
        "expected_etag": doc["etag"],
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(status, 403, "PUT must be 403 in read-only mode: {body}");

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn put_workspace_optimistic_lock_dry_run_atomic_save_and_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let v1 =
        "# Initial workspace\n[catalogs.alpha]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    std::fs::write(&ws_path, v1).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&ws_path, std::fs::Permissions::from_mode(0o640)).unwrap();
    }

    let ws_for_reload = ws_path.clone();
    let global = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_TEST_AUTH_ENV_ONLY", "secret-from-env")
        .build();
    let base = ControlPlane::new(ControlPlaneConfig::default())
        .with_global_context(global)
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let target = base.clone();
    let control = base.with_reloader(Arc::new(move || {
        let loaded = goose_io::workspace::load_from_path(
            &ws_for_reload,
            None,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .map_err(ControlError::from_io)?;
        target.reload_workspace_with_summary(None, Some(&loaded.spec))
    }));
    control.reload().unwrap();
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200);
    let doc: Value = serde_json::from_str(&body).unwrap();
    let etag1 = doc["etag"].as_str().unwrap().to_owned();

    let v2 = "# Updated workspace\n[catalogs.alpha]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n\n[catalogs.beta]\ntype = \"sample\"\ndataset = \"market\"\n";

    // 1. Dry-run validates and returns diff without writing to disk or mutating mounts.
    let dry_payload = serde_json::to_vec(&json!({
        "content": v2,
        "expected_etag": etag1,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace?dry_run=true",
        &[],
        Some(&dry_payload),
    )
    .await;
    assert_eq!(status, 200, "dry-run failed: {body}");
    let dry_res: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(dry_res["valid"], true);
    assert_eq!(dry_res["saved"], false);
    assert_eq!(dry_res["dry_run"], true);
    assert_eq!(dry_res["reloaded"], false);
    assert_eq!(dry_res["mounts"], 2);
    assert!(
        dry_res["diff"]
            .as_str()
            .unwrap()
            .contains("+ catalogs.beta")
    );
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    // 2. Stale etag returns 409 Conflict.
    let stale_payload = serde_json::to_vec(&json!({
        "content": v2,
        "expected_etag": "0000000000000000000000000000000000000000000000000000000000000000",
    }))
    .unwrap();
    let (status, _, body) =
        send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&stale_payload)).await;
    assert_eq!(status, 409, "stale etag must return 409: {body}");
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    // 3. Invalid TOML returns 400 and leaves disk untouched.
    let bad_toml = serde_json::to_vec(&json!({
        "content": "[catalogs.broken\ntype = ",
        "expected_etag": etag1,
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&bad_toml)).await;
    assert_eq!(status, 400, "invalid TOML must return 400: {body}");
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    // 4. Formal save writes atomically, preserves file mode 0o640, and reloads live mounts.
    let (status, _, body) =
        send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&dry_payload)).await;
    assert_eq!(status, 200, "formal save failed: {body}");
    let save_res: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(save_res["saved"], true);
    assert_eq!(save_res["dry_run"], false);
    assert_eq!(save_res["reloaded"], true);
    assert_eq!(save_res["mounts"], 2);
    let etag2 = save_res["etag"].as_str().unwrap().to_owned();
    assert_ne!(etag1, etag2);
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v2);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&ws_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o640, "original file permissions must be preserved");
    }
    let leftover_tmps: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
        .collect();
    assert!(leftover_tmps.is_empty(), "no temp files should remain");

    // Verify new catalog `beta` is live on `/api/v1/tables`.
    let (status, _, tables_body) = send_http(addr, "GET", "/api/v1/tables", &[], None).await;
    assert_eq!(status, 200);
    let tables: Value = serde_json::from_str(&tables_body).unwrap();
    assert!(tables["catalogs"]["beta"].is_array());

    // 5. External disk modification invalidates etag2 -> 409 Conflict.
    std::fs::write(&ws_path, format!("{v2}\n# external edit\n")).unwrap();
    let conflict_payload = serde_json::to_vec(&json!({
        "content": v1,
        "expected_etag": etag2,
    }))
    .unwrap();
    let (status, _, _) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace",
        &[],
        Some(&conflict_payload),
    )
    .await;
    assert_eq!(status, 409);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn put_workspace_rejects_security_downgrade_and_reports_shadowed_tables() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let parquet_dir = dir.path().join("data");
    std::fs::create_dir_all(&parquet_dir).unwrap();
    let csv_a = parquet_dir.join("orders_a.csv");
    let csv_b = parquet_dir.join("orders_b.csv");
    std::fs::write(&csv_a, "id\n1\n").unwrap();
    std::fs::write(&csv_b, "id\n2\n").unwrap();

    let wh_dir = dir.path().join("wh");
    std::fs::create_dir_all(&wh_dir).unwrap();
    let v1 = format!(
        "[defaults]\ncatalog = \"old_wh\"\n\n[catalogs.old_wh]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
        wh_dir.display()
    );
    std::fs::write(&ws_path, &v1).unwrap();

    // Configure auth + access policy and register a shared catalog table `orders`.
    let mut tokens = StaticTokens::default();
    tokens.add("admin-tok", Principal::operator()).unwrap();
    tokens
        .add(
            "reader-tok",
            Principal {
                subject: "reader".into(),
                scopes: ["query:read".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .unwrap();

    let base = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(16)),
        JobOptions {
            authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
            cluster_auth: ClusterTokens::new(vec![BearerToken::new("cluster-tok".into()).unwrap()]),
            ..Default::default()
        },
    )
    .unwrap();
    let v1_spec = goose_io::workspace::load_from_path(
        &ws_path,
        None,
        goose_io::workspace::TrustPosture::TrustedHost,
    )
    .unwrap()
    .spec;
    base.reload_workspace(None, Some(&v1_spec)).unwrap();
    // Register a table in the shared catalog whose name collides with Goosefile `[tables.orders]`.
    let orders_schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "id",
        goose_ir::DataType::Int64,
        false,
    )]);
    base.catalog
        .register_memory("Orders", orders_schema, Vec::new());
    base.set_access_policy(Some(CatalogAccessPolicy {
        default_deny: true,
        catalogs: Default::default(),
    }));

    // Validator that enforces auth downgrade checks when a special marker is present.
    let check_target = base.clone();
    let ws_for_reload = ws_path.clone();
    let reload_target = base.clone();
    let control = base
        .with_workspace_file(ws_path.clone(), None)
        .with_workspace_validator(Arc::new(move |raw, _path| {
            if raw.contains("# downgrade-auth") {
                check_target.check_auth_transition(&AuthState::default(), Some(&None))?;
            }
            Ok(WorkspaceCandidateCheck::default())
        }))
        .with_reloader(Arc::new(move || {
            let loaded = goose_io::workspace::load_from_path(
                &ws_for_reload,
                None,
                goose_io::workspace::TrustPosture::TrustedHost,
            )
            .map_err(ControlError::from_io)?;
            reload_target.reload_workspace_with_summary(None, Some(&loaded.spec))
        }));

    let (addr, shutdown, task) = start_server(control).await;
    let admin = [("Authorization", "Bearer admin-tok")];
    let reader = [("Authorization", "Bearer reader-tok")];

    // Authz checks: unauthenticated -> 401, non-admin -> 403, wrong method -> 405, wrong CT -> 415.
    assert_eq!(
        send_http(addr, "GET", "/api/v1/workspace", &[], None)
            .await
            .0,
        401
    );
    assert_eq!(
        send_http(addr, "GET", "/api/v1/workspace", &reader, None)
            .await
            .0,
        403
    );
    assert_eq!(
        send_http(addr, "DELETE", "/api/v1/workspace", &admin, None)
            .await
            .0,
        405
    );
    assert_eq!(
        send_http(
            addr,
            "PUT",
            "/api/v1/workspace",
            &[
                ("Authorization", "Bearer admin-tok"),
                ("Content-Type", "text/plain")
            ],
            Some(b"{}")
        )
        .await
        .0,
        415
    );

    // Admin GET succeeds.
    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &admin, None).await;
    assert_eq!(status, 200);
    let doc: Value = serde_json::from_str(&body).unwrap();
    let etag = doc["etag"].as_str().unwrap().to_owned();

    // Security downgrade check fails before touching disk.
    let downgrade_payload = serde_json::to_vec(&json!({
        "content": format!("# downgrade-auth\n{v1}"),
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace",
        &admin,
        Some(&downgrade_payload),
    )
    .await;
    assert_eq!(status, 400, "auth downgrade must be rejected: {body}");
    assert!(body.contains("cannot disable client or cluster authentication"));
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    // Shadowed table warning appears in BOTH dry-run AND reload summary!
    let shadowed_doc = format!(
        "[tables.orders]\nuri = \"{}\"\nformat = \"csv\"\n",
        csv_b.display()
    );
    let shadowed_payload = serde_json::to_vec(&json!({
        "content": shadowed_doc,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace?dry_run=true",
        &admin,
        Some(&shadowed_payload),
    )
    .await;
    assert_eq!(
        status, 200,
        "shadowed table dry-run should succeed with warning: {body}"
    );
    let dry: Value = serde_json::from_str(&body).unwrap();
    let warnings = dry["warnings"].as_array().expect("warnings array expected");
    assert!(
        warnings
            .iter()
            .any(|w| w.as_str().unwrap_or_default().contains("orders")
                && w.as_str().unwrap_or_default().contains("shadowed")),
        "expected shadowed table warning in dry-run, got: {dry}"
    );

    // Formal save + reload also reports the shadowing warning.
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace",
        &admin,
        Some(&shadowed_payload),
    )
    .await;
    assert_eq!(status, 200, "shadowed save failed: {body}");
    let saved: Value = serde_json::from_str(&body).unwrap();
    assert!(
        saved["warnings"].as_array().is_some_and(|w| w
            .iter()
            .any(|s| s.as_str().unwrap_or_default().contains("shadowed"))),
        "expected shadowed warning in save response, got: {saved}"
    );

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn put_workspace_forbids_adding_modifying_or_deleting_auth_sections_online() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let v1 = r#"[auth.lake_env]
type = "bearer"
token = { env = "GOOSE_TEST_AUTH_ENV_ONLY" }

[catalogs.demo]
type = "sample"
dataset = "tpch"
sf = 0.01
"#;
    std::fs::write(&ws_path, v1).unwrap();

    let ws_for_reload = ws_path.clone();
    let global = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_TEST_AUTH_ENV_ONLY", "secret-from-env")
        .build();
    let base = ControlPlane::new(ControlPlaneConfig::default())
        .with_global_context(global)
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let target = base.clone();
    let control = base.with_reloader(Arc::new(move || {
        let loaded = goose_io::workspace::load_from_path(
            &ws_for_reload,
            None,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .map_err(ControlError::from_io)?;
        target.reload_workspace_with_summary(None, Some(&loaded.spec))
    }));
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200);
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["has_auth_section"], true);
    assert_eq!(doc["has_redacted_secrets"], false);
    let etag1 = doc["etag"].as_str().unwrap().to_owned();

    // 1. Deleting `[auth.lake_env]` is rejected with 403.
    let del_auth = "[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    let payload =
        serde_json::to_vec(&json!({ "content": del_auth, "expected_etag": etag1 })).unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(status, 403, "deleting [auth] must return 403: {body}");

    // 2. Modifying `[auth.lake_env]` is rejected with 403.
    let mod_auth = v1.replace("GOOSE_TEST_AUTH_ENV_ONLY", "OTHER_ENV_VAR");
    let payload =
        serde_json::to_vec(&json!({ "content": mod_auth, "expected_etag": etag1 })).unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(status, 403, "modifying [auth] must return 403: {body}");

    // 3. Adding a new `[auth.extra]` is rejected with 403.
    let add_auth =
        format!("{v1}\n[auth.extra]\ntype = \"bearer\"\ntoken = {{ env = \"EXTRA_TOK\" }}\n");
    let payload =
        serde_json::to_vec(&json!({ "content": add_auth, "expected_etag": etag1 })).unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(status, 403, "adding [auth] must return 403: {body}");

    // 4. Editing ONLY catalogs while keeping `[auth.lake_env]` untouched SUCCEEDS!
    let edit_catalog = format!("{v1}\n[catalogs.added]\ntype = \"sample\"\ndataset = \"market\"\n");
    let payload =
        serde_json::to_vec(&json!({ "content": edit_catalog, "expected_etag": etag1 })).unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(
        status, 200,
        "editing catalogs with unchanged [auth] must succeed: {body}"
    );
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), edit_catalog);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[test]
fn local_workspace_source_etag_conditional_load_and_symlink_handling() {
    let dir = tempfile::tempdir().unwrap();
    let target_v1 = dir.path().join("v1.toml");
    let target_v2 = dir.path().join("v2.toml");
    std::fs::write(&target_v1, "[defaults]\n").unwrap();
    std::fs::write(&target_v2, "[defaults]\nread_only = true\n").unwrap();

    // Regular file load_if_changed & save_if_match.
    let src = LocalWorkspaceSource::new(target_v1.clone());
    assert_eq!(src.basename(), "v1.toml");
    assert!(src.is_writable());
    let doc1 = match src.load_if_changed(None).unwrap() {
        WorkspaceLoad::Loaded(d) => d,
        WorkspaceLoad::Unchanged => panic!("expected Loaded"),
    };
    assert_eq!(
        src.load_if_changed(Some(&doc1.etag)).unwrap(),
        WorkspaceLoad::Unchanged
    );
    let new_etag = src
        .save_if_match("[defaults]\nread_only = false\n", &doc1.etag)
        .unwrap();
    assert_ne!(new_etag, doc1.etag);
    assert!(src.save_if_match("[defaults]\n", &doc1.etag).is_err());

    // Symlink target: load_if_changed follows atomic symlink swap, is_writable is false, and
    // save_if_match refuses symlink.
    #[cfg(unix)]
    {
        let link = dir.path().join("Goosefile.toml");
        std::os::unix::fs::symlink(&target_v1, &link).unwrap();
        let sym_src = LocalWorkspaceSource::new(link.clone());
        assert!(
            !sym_src.is_writable(),
            "symlink source must report non-writable"
        );
        let loaded1 = match sym_src.load_if_changed(None).unwrap() {
            WorkspaceLoad::Loaded(d) => d,
            WorkspaceLoad::Unchanged => panic!("expected Loaded"),
        };
        // Swap symlink atomically to v2 (K8s ConfigMap pattern).
        let tmp_link = dir.path().join(".Goosefile.toml.next");
        std::os::unix::fs::symlink(&target_v2, &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &link).unwrap();
        let loaded2 = match sym_src.load_if_changed(Some(&loaded1.etag)).unwrap() {
            WorkspaceLoad::Loaded(d) => d,
            WorkspaceLoad::Unchanged => panic!("symlink swap must produce new etag"),
        };
        assert_ne!(loaded1.etag, loaded2.etag);
        assert!(loaded2.content.contains("read_only = true"));
        assert!(
            sym_src
                .save_if_match("[defaults]\n", &loaded2.etag)
                .is_err()
        );
    }
}

#[tokio::test]
async fn put_workspace_blocks_include_changes_before_reading_host_files() {
    let dir = tempfile::tempdir().unwrap();
    let host_secret = dir.path().join("host_secret.txt");
    std::fs::write(&host_secret, "SUPER_PRIVATE_HOST_LINE_999 = !invalid\n").unwrap();

    let extra_auth = dir.path().join("extra_auth.toml");
    std::fs::write(
        &extra_auth,
        "[profiles.inactive.auth.injected]\ntype = \"bearer\"\ntoken = { env = \"PWN\" }\n",
    )
    .unwrap();

    let ws_path = dir.path().join("Goosefile.toml");
    let v1 = "[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    std::fs::write(&ws_path, v1).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200);
    let etag = serde_json::from_str::<Value>(&body).unwrap()["etag"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Dry-run with include pointing at an arbitrary host file returns 403 and leaks nothing.
    let probe_doc = format!("include = [\"{}\"]\n{v1}", host_secret.display());
    let payload = serde_json::to_vec(&json!({
        "content": probe_doc,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(
        addr,
        "PUT",
        "/api/v1/workspace?dry_run=true",
        &[],
        Some(&payload),
    )
    .await;
    assert_eq!(status, 403, "adding include must return 403: {body}");
    assert!(
        !body.contains("SUPER_PRIVATE_HOST_LINE_999"),
        "host file contents must never leak: {body}"
    );

    // 2. Adding include that would pull in inactive profile auth returns 403.
    let auth_inc_doc = format!("include = [\"{}\"]\n{v1}", extra_auth.display());
    let payload = serde_json::to_vec(&json!({
        "content": auth_inc_doc,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(
        status, 403,
        "injecting auth via include must return 403: {body}"
    );
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn put_workspace_limits_memory_cannot_bypass_profile_auth_and_preserves_token_url() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let v1 = r#"[limits]
memory = "2 GiB"

[auth.oidc_app]
type = "oauth2"
token_url = "https://idp.example.com/oauth/token"
client_id = { env = "GOOSE_TEST_CID" }
client_secret = { env = "GOOSE_TEST_CSEC" }

[catalogs.demo]
type = "sample"
dataset = "tpch"
sf = 0.01

[profiles.prod.defaults]
read_only = true
"#;
    std::fs::write(&ws_path, v1).unwrap();

    let global = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_TEST_CID", "cid-val")
        .env("GOOSE_TEST_CSEC", "csec-val")
        .build();
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_global_context(global)
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), Some("prod".into()));
    let (addr, shutdown, task) = start_server(control).await;

    // GET must NOT falsely classify `token_url` as a redacted secret even with `limits.memory`.
    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200, "body: {body}");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["has_auth_section"], true);
    assert_eq!(doc["has_redacted_secrets"], false);
    assert!(
        doc["content"]
            .as_str()
            .unwrap()
            .contains("https://idp.example.com/oauth/token")
    );
    let etag = doc["etag"].as_str().unwrap().to_owned();

    // Trying to inject `[profiles.backdoor.auth.evil]` alongside `limits.memory` must return 403!
    let backdoor = format!(
        "{v1}\n[profiles.backdoor.auth.evil]\ntype = \"bearer\"\ntoken = {{ env = \"LEAKED_ENV\" }}\n"
    );
    let payload = serde_json::to_vec(&json!({
        "content": backdoor,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(
        status, 403,
        "limits.memory must not bypass [profiles.*.auth] immutability: {body}"
    );

    // Trying to alter `[auth.oidc_app]` alongside `limits.memory` and active profile must return
    // 403!
    let modified_auth = v1.replace("GOOSE_TEST_CID", "OTHER_CID");
    let payload = serde_json::to_vec(&json!({
        "content": modified_auth,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(
        status, 403,
        "limits.memory must not bypass [auth] immutability: {body}"
    );
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), v1);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn get_workspace_redacts_malformed_yaml_json_and_multiline_toml_inline_tables() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        (
            "Goosefile.yaml",
            "auth:\n  s3:\n    type: s3\n    secret_access_key:\n      literal: YAML_PLAIN_SECRET_111\n    access_key_id: YAML_PLAIN_SECRET_222\nbroken: [unclosed\n",
            vec!["YAML_PLAIN_SECRET_111", "YAML_PLAIN_SECRET_222"],
        ),
        (
            "Goosefile.json",
            "{\n  \"auth\": {\n    \"api\": {\n      \"type\": \"bearer\",\n      \"token\": { \"literal\": \"JSON_PLAIN_SECRET_333\" },\n      \"secret\": \"JSON_PLAIN_SECRET_444\"\n    }\n  },\n  \"broken\":\n",
            vec!["JSON_PLAIN_SECRET_333", "JSON_PLAIN_SECRET_444"],
        ),
        (
            "Goosefile.toml",
            "[auth.s3]\ntype = \"s3\"\nsecret_access_key = {\n  literal = \"TOML_MULTI_SECRET_555\"\n}\nbroken = [\n",
            vec!["TOML_MULTI_SECRET_555"],
        ),
    ];

    for (fname, raw, secrets) in cases {
        let ws_path = dir.path().join(fname);
        std::fs::write(&ws_path, raw).unwrap();
        let control = ControlPlane::new(ControlPlaneConfig::default())
            .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
            .unwrap()
            .with_workspace_file(ws_path, None);
        let (addr, shutdown, task) = start_server(control).await;

        let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
        assert_eq!(status, 200, "{fname}: {body}");
        for secret in secrets {
            assert!(
                !body.contains(secret),
                "{fname} leaked plaintext secret '{secret}': {body}"
            );
        }
        let doc: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(doc["has_redacted_secrets"], true, "{fname}: {doc}");
        assert!(
            doc["content"]
                .as_str()
                .unwrap()
                .contains(REDACTED_SECRET_PLACEHOLDER),
            "{fname}: {doc}"
        );

        shutdown.request_shutdown();
        let _ = task.await;
    }
}

#[tokio::test]
async fn get_workspace_shows_catalog_signing_scope_without_its_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let raw = r#"
[auth.signer]
type = "s3"
access_key_id.literal = "SIGNER_KEY_ID"
secret_access_key.literal = "SIGNER_SECRET"
session_token.literal = "SIGNER_SESSION"

[catalogs.lake]
type = "iceberg_rest"
uri = "https://s3tables.us-east-1.amazonaws.com/iceberg"
auth = "signer"
sigv4_region = "us-east-1"
sigv4_service = "s3tables"
"#;
    std::fs::write(&ws_path, raw).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path, None);
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200, "{body}");
    assert!(!body.contains("SIGNER_"), "{body}");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["has_redacted_secrets"], true);
    let content = doc["content"].as_str().unwrap();
    assert!(
        content.contains("sigv4_service = \"s3tables\""),
        "{content}"
    );

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn put_workspace_unconditionally_blocks_overwriting_uri_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let raw = "[catalogs.remote_ice]\ntype = \"iceberg_rest\"\nuri = \"https://alice:hunter2@catalog.example.com/v1\"\n";
    std::fs::write(&ws_path, raw).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path.clone(), None);
    let (addr, shutdown, task) = start_server(control).await;

    let (status, _, body) = send_http(addr, "GET", "/api/v1/workspace", &[], None).await;
    assert_eq!(status, 200);
    assert!(
        !body.contains("hunter2"),
        "URI password must not leak: {body}"
    );
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["has_redacted_secrets"], true);
    let etag = doc["etag"].as_str().unwrap().to_owned();

    // Even supplying another URI with fake credentials must NOT bypass the guard.
    let bypass_attempt = "[catalogs.remote_ice]\ntype = \"iceberg_rest\"\nuri = \"https://bob:fake@evil.example.com/v1\"\n";
    let payload = serde_json::to_vec(&json!({
        "content": bypass_attempt,
        "expected_etag": etag,
    }))
    .unwrap();
    let (status, _, body) = send_http(addr, "PUT", "/api/v1/workspace", &[], Some(&payload)).await;
    assert_eq!(
        status, 400,
        "overwriting workspace with URI credentials must return 400: {body}"
    );
    assert_eq!(std::fs::read_to_string(&ws_path).unwrap(), raw);

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn s3_workspace_conditional_load_and_http_cas() {
    const URI: &str = "s3://fixture/Goosefile.toml";
    const API: &str = "/api/v1/workspace";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("Goosefile.toml");
    std::fs::write(&path, "# initial").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let service = tokio::spawn(s1::serve(
        s1::Config {
            root: dir.path().into(),
            bucket: "fixture".into(),
            faults: s1::ReadFaults::default(),
            min_part_size: 0,
        },
        listener,
        Arc::new(s1::Stats::new()),
    ));
    let credentials = StorageCredentials::from_properties(
        "s3://fixture",
        [
            ("s3.endpoint".into(), format!("http://{endpoint}")),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
            ("s3.access-key-id".into(), "fixture".into()),
            ("s3.secret-access-key".into(), "fixture".into()),
        ]
        .into(),
    )
    .unwrap();
    let source = Arc::new(RemoteWorkspaceSource::new(URI, credentials.clone(), false).unwrap());
    let other = RemoteWorkspaceSource::new(URI, credentials.clone(), false).unwrap();
    let reader = source.clone();
    let etag = tokio::task::spawn_blocking(move || {
        let readonly = RemoteWorkspaceSource::new(URI, credentials, true).unwrap();
        assert!(!readonly.is_writable());
        assert!(readonly.save_if_match("blocked", "*").is_err());
        let first = reader.load().unwrap();
        assert_eq!(first.content, "# initial");
        assert!(!first.etag.contains('"'));
        assert_eq!(
            reader.load_if_changed(Some(&first.etag)).unwrap(),
            WorkspaceLoad::Unchanged
        );
        let next = other.save_if_match("# external", &first.etag).unwrap();
        let WorkspaceLoad::Loaded(updated) = reader.load_if_changed(Some(&first.etag)).unwrap()
        else {
            panic!()
        };
        assert_ne!(first.etag, next);
        assert_eq!(updated.etag, next);
        assert_eq!(updated.content, "# external");
        next
    })
    .await
    .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_source(source.clone(), None)
        .with_workspace_validator(Arc::new(move |text, _| {
            // A second operator wins after the HTTP token check but before publication.
            if text == "# race" {
                let current = source.load()?;
                source.save_if_match("# winner", &current.etag)?;
            }
            Ok(WorkspaceCandidateCheck::default())
        }));
    let (addr, shutdown, task) = start_server(control).await;
    let (status, _, body) = send_http(addr, "GET", API, &[], None).await;
    assert_eq!(status, 200, "{body}");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["etag"], etag);
    assert_eq!(doc["path_basename"], "Goosefile.toml");
    assert_eq!(doc["editable"], true);
    let put = async |content: &str, tag: &str| {
        let body = json!({"content": content, "expected_etag": tag}).to_string();
        send_http(addr, "PUT", API, &[], Some(body.as_bytes())).await
    };
    for invalid in [
        r#"include = ["/etc/hosts"]"#,
        r#"include = ["relative.toml"]"#,
        "[catalogs.host]\nuri = '/etc'",
        "[catalogs.host]\nuri = './data'",
        "[catalogs.host]\nuri = 'https://example.org/data?token=fixture'",
        "[auth.extra]\ntype = 'bearer'\ntoken.literal = 'fixture'",
        "[tables.host]\nuri = 'file:///etc/hosts'\nformat = 'csv'",
        "[views.host]\nsql = \"SELECT * FROM read_csv('/etc/hosts')\"",
    ] {
        let (status, _, body) = put(invalid, &etag).await;
        assert!(matches!(status, 400 | 403), "{status} {body}");
    }
    let (status, _, body) = put("# edited", &format!("\"{etag}\"")).await;
    assert_eq!(status, 200, "{body}");
    let saved: Value = serde_json::from_str(&body).unwrap();
    let next = saved["etag"].as_str().unwrap();
    assert_ne!(next, etag);
    assert_eq!(put("# stale", &etag).await.0, 409);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "# edited");
    assert_eq!(put("# race", next).await.0, 409);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "# winner");
    shutdown.request_shutdown();
    task.await.unwrap();
    service.abort();
}
