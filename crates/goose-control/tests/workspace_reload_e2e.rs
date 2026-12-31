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
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::LocalWorkspaceSource;
use goose_control::MemoryJobStore;
use goose_control::RemoteWorkspaceSource;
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
async fn workspace_editor_and_validate_routes_are_removed_returning_404() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    std::fs::write(&ws_path, "[defaults]\n").unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_file(ws_path);
    let (addr, shutdown, task) = start_server(control).await;

    for (method, path, body) in [
        ("GET", "/api/v1/workspace", None),
        (
            "PUT",
            "/api/v1/workspace",
            Some(br#"{"content":"[defaults]\n","expected_etag":""}"#.as_slice()),
        ),
        (
            "POST",
            "/api/v1/workspaces/validate",
            Some(br#"{"defaults":{"read_only":true}}"#.as_slice()),
        ),
    ] {
        let (status, _, resp_body) = send_http(addr, method, path, &[], body).await;
        assert_eq!(status, 404, "{method} {path}: {resp_body}");
    }

    shutdown.request_shutdown();
    let _ = task.await;
}

#[tokio::test]
async fn read_only_allows_declarative_cluster_reload_and_enforces_admin_scope() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    let v1 = "[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    let v2 = "[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n\n[catalogs.beta]\ntype = \"sample\"\ndataset = \"market\"\n";
    std::fs::write(&ws_path, v1).unwrap();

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

    let ws_for_reload = ws_path.clone();
    let base = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(16)),
            JobOptions {
                read_only: true,
                authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
                ..Default::default()
            },
        )
        .unwrap()
        .with_workspace_file(ws_path.clone());
    let target = base.clone();
    let control = base.with_reloader(Arc::new(move || {
        let loaded = goose_lakehouse::workspace::load_from_path(
            &ws_for_reload,
            None,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .map_err(ControlError::from_io)?;
        target.reload_workspace_with_summary(None, Some(&loaded.spec))
    }));
    let (addr, shutdown, task) = start_server(control).await;

    let admin = [("Authorization", "Bearer admin-tok")];
    let reader = [("Authorization", "Bearer reader-tok")];

    // Authz: anonymous -> 401, non-admin -> 403.
    assert_eq!(
        send_http(addr, "POST", "/api/v1/cluster/reload", &[], Some(b"{}"))
            .await
            .0,
        401
    );
    assert_eq!(
        send_http(addr, "POST", "/api/v1/cluster/reload", &reader, Some(b"{}"))
            .await
            .0,
        403
    );

    // POST /api/v1/cluster/reload succeeds in read_only mode for cluster:admin.
    let (status, _, body) =
        send_http(addr, "POST", "/api/v1/cluster/reload", &admin, Some(b"{}")).await;
    assert_eq!(status, 200, "reload must succeed in read-only mode: {body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 1);

    // Updating the declarative file on disk and reloading activates `beta`.
    std::fs::write(&ws_path, v2).unwrap();
    let (status, _, body) =
        send_http(addr, "POST", "/api/v1/cluster/reload", &admin, Some(b"{}")).await;
    assert_eq!(status, 200, "{body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 2);

    assert_eq!(
        send_http(addr, "GET", "/api/v1/tables", &admin, None)
            .await
            .0,
        404
    );
    let reader = [
        ("Authorization", "Bearer reader-tok"),
        ("Content-Type", "application/json"),
    ];
    let (status, _, cats_body) = send_http(
        addr,
        "POST",
        "/api/v1/query",
        &reader,
        Some(br#"{"sql":"SELECT catalog_name FROM system.catalogs","ephemeral":true}"#),
    )
    .await;
    assert_eq!(status, 200, "{cats_body}");
    let cats: Value = serde_json::from_str(&cats_body).unwrap();
    assert!(
        cats["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r[0] == "beta")
    );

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

    // Regular file load_if_changed detects disk updates.
    let src = LocalWorkspaceSource::new(target_v1.clone());
    assert_eq!(src.basename(), "v1.toml");
    let doc1 = match src.load_if_changed(None).unwrap() {
        WorkspaceLoad::Loaded(d) => d,
        WorkspaceLoad::Unchanged => panic!("expected Loaded"),
    };
    assert_eq!(
        src.load_if_changed(Some(&doc1.etag)).unwrap(),
        WorkspaceLoad::Unchanged
    );
    std::fs::write(&target_v1, "[defaults]\nread_only = false\n").unwrap();
    let doc2 = match src.load_if_changed(Some(&doc1.etag)).unwrap() {
        WorkspaceLoad::Loaded(d) => d,
        WorkspaceLoad::Unchanged => panic!("expected Loaded after file change"),
    };
    assert_ne!(doc2.etag, doc1.etag);

    // Symlink target: load_if_changed follows atomic symlink swap (K8s ConfigMap pattern).
    #[cfg(unix)]
    {
        let link = dir.path().join("Goosefile.toml");
        std::os::unix::fs::symlink(&target_v1, &link).unwrap();
        let sym_src = LocalWorkspaceSource::new(link.clone());
        let loaded1 = match sym_src.load_if_changed(None).unwrap() {
            WorkspaceLoad::Loaded(d) => d,
            WorkspaceLoad::Unchanged => panic!("expected Loaded"),
        };
        let tmp_link = dir.path().join(".Goosefile.toml.next");
        std::os::unix::fs::symlink(&target_v2, &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &link).unwrap();
        let loaded2 = match sym_src.load_if_changed(Some(&loaded1.etag)).unwrap() {
            WorkspaceLoad::Loaded(d) => d,
            WorkspaceLoad::Unchanged => panic!("symlink swap must produce new etag"),
        };
        assert_ne!(loaded1.etag, loaded2.etag);
        assert!(loaded2.content.contains("read_only = true"));
    }
}

#[tokio::test]
async fn s3_workspace_conditional_load_and_declarative_reload() {
    const URI: &str = "s3://fixture/Goosefile.toml";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("Goosefile.toml");
    let v1 = "[catalogs.alpha]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n";
    let v2 = "[catalogs.alpha]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n\n[catalogs.beta]\ntype = \"sample\"\ndataset = \"market\"\n";
    std::fs::write(&path, v1).unwrap();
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
    let source = Arc::new(RemoteWorkspaceSource::new(URI, credentials).unwrap());
    let reader = source.clone();
    let first = tokio::task::spawn_blocking(move || {
        assert_eq!(reader.basename(), "Goosefile.toml");
        let first = reader.load().unwrap();
        assert_eq!(first.content, v1);
        assert!(!first.etag.contains('"'));
        assert_eq!(
            reader.load_if_changed(Some(&first.etag)).unwrap(),
            WorkspaceLoad::Unchanged
        );
        first
    })
    .await
    .unwrap();
    let (put_status, _, put_body) = send_http(
        endpoint,
        "PUT",
        "/fixture/Goosefile.toml",
        &[("Content-Type", "application/toml")],
        Some(v2.as_bytes()),
    )
    .await;
    assert_eq!(put_status, 200, "S3 PUT failed: {put_body}");
    let reader2 = source.clone();
    let first_etag = first.etag.clone();
    tokio::task::spawn_blocking(move || {
        let WorkspaceLoad::Loaded(updated) = reader2.load_if_changed(Some(&first_etag)).unwrap()
        else {
            panic!("expected remote reload after backing object update");
        };
        assert_ne!(first_etag, updated.etag);
        assert_eq!(updated.content, v2);
    })
    .await
    .unwrap();

    // Wire remote source into ControlPlane reloader and verify POST /api/v1/cluster/reload works.
    let base = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap()
        .with_workspace_source(source.clone());
    let target = base.clone();
    let reload_source = source.clone();
    let control = base.with_reloader(Arc::new(move || {
        let doc = reload_source.load()?;
        let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&doc.content)
            .map_err(ControlError::from_io)?;
        target.reload_workspace_with_summary(None, Some(&spec))
    }));
    let (addr, shutdown, task) = start_server(control).await;
    let (status, _, body) =
        send_http(addr, "POST", "/api/v1/cluster/reload", &[], Some(b"{}")).await;
    assert_eq!(status, 200, "{body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 2);
    assert_eq!(
        send_http(addr, "GET", "/api/v1/workspace", &[], None)
            .await
            .0,
        404
    );

    assert_eq!(
        send_http(addr, "GET", "/api/v1/tables", &[], None).await.0,
        404
    );
    let (status, _, cats_body) = send_http(
        addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        Some(br#"{"sql":"SELECT catalog_name FROM system.catalogs","ephemeral":true}"#),
    )
    .await;
    assert_eq!(status, 200, "{cats_body}");
    let cats: Value = serde_json::from_str(&cats_body).unwrap();
    assert!(
        cats["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r[0] == "beta")
    );
    assert_eq!(json!(summary["reloaded"]), json!(true));

    shutdown.request_shutdown();
    task.await.unwrap();
    service.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_workspace_with_summary_is_atomic_under_concurrent_show_catalogs() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let spec_for = |name: &str| {
        goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
            "[catalogs.{name}]\ntype = \"sample\"\ndataset = \"market\"\n"
        ))
        .unwrap()
    };
    let spec_alpha = spec_for("alpha");
    let spec_beta = spec_for("beta");
    let invalid_spec =
        goose_lakehouse::workspace::WorkspaceSpec::parse("[defaults]\ncatalog = \"missing\"\n")
            .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(Arc::new(MemoryJobStore::new(32)), JobOptions::default())
        .unwrap();
    control
        .reload_workspace_with_summary(None, Some(&spec_alpha))
        .unwrap();

    let (addr, shutdown, server_task) = start_server(control.clone()).await;
    let stop = Arc::new(AtomicBool::new(false));
    let observed = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let stop = Arc::clone(&stop);
        let observed = Arc::clone(&observed);
        readers.push(tokio::spawn(async move {
            while !stop.load(Ordering::Acquire) {
                let (status, _, body) = send_http(
                    addr,
                    "POST",
                    "/api/v1/query",
                    &[("Content-Type", "application/json")],
                    Some(br#"{"sql":"SHOW CATALOGS","ephemeral":true}"#),
                )
                .await;
                assert_eq!(status, 200, "{body}");
                let payload: Value = serde_json::from_str(&body).unwrap();
                let rows = payload["rows"].as_array().unwrap();
                let has_alpha = rows.iter().any(|r| r[0] == "alpha");
                let has_beta = rows.iter().any(|r| r[0] == "beta");
                assert!(
                    has_alpha ^ has_beta,
                    "concurrent SHOW CATALOGS saw non-atomic generation: {payload}"
                );
                observed.fetch_add(1, Ordering::Release);
            }
        }));
    }

    // Wait until readers are actively serving HTTP queries before starting the reload loop so
    // reloads always overlap with concurrent `SHOW CATALOGS` traffic even on loaded CI runners.
    while observed.load(Ordering::Acquire) < 4 {
        tokio::task::yield_now().await;
    }

    let start_observed = observed.load(Ordering::Acquire);
    let observed_during_reload = Arc::clone(&observed);
    let reloader = tokio::task::spawn_blocking(move || {
        let mut round = 0usize;
        while round < 16 || observed_during_reload.load(Ordering::Acquire) < start_observed + 8 {
            let next = if round.is_multiple_of(2) {
                &spec_beta
            } else {
                &spec_alpha
            };
            let summary = control
                .reload_workspace_with_summary(None, Some(next))
                .unwrap();
            assert!(summary.reloaded);
            assert!(
                control
                    .reload_workspace_with_summary(None, Some(&invalid_spec))
                    .is_err()
            );
            round += 1;
            std::thread::yield_now();
        }
    });
    reloader.await.unwrap();
    stop.store(true, Ordering::Release);
    for reader in readers {
        reader.await.unwrap();
    }
    assert!(
        observed.load(Ordering::Acquire) >= start_observed + 8,
        "concurrent readers must execute SHOW CATALOGS during reloads"
    );

    shutdown.request_shutdown();
    server_task.await.unwrap();
}
