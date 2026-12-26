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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_control::ControlPlane;
use goose_io::auth::JwtClaimsPolicy;
use goose_io::auth::JwtVerifier;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn delegated_catalog_forwards_identity_without_a_tenant() {
    let global = goose_ir::GlobalContext::isolated()
        .fixed_time(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .build();
    let mut control = ControlPlane::new(goose_control::ControlPlaneConfig {
        mode: "cli".into(),
        allow_local_paths: true,
        ..Default::default()
    })
    .with_global_context(global.clone());
    let jwt = serde_json::from_str::<serde_json::Value>(include_str!("../it/auth_vectors.json"))
        .unwrap()["tokens"]["HS256"]
        .as_str()
        .unwrap()
        .to_owned();
    let verifier = JwtVerifier::hmac(
        JwtClaimsPolicy {
            issuer: "urn:goose:test".into(),
            audience: "goose".into(),
            tenant_claim: "tenant".into(),
        },
        &[23; 32],
    )
    .unwrap();
    let (_, identity) = global.scope(verifier.verify_caller(&jwt)).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let spec = WorkspaceSpec::parse(&format!(
        r#"[auth.delegated]
type="passthrough"
[catalogs.lake]
type="iceberg_rest"
uri="http://{endpoint}"
auth="delegated"
read_only=false"#
    ))
    .unwrap();
    // Use an existing session so session_overlay cannot install the caller on our behalf.
    control
        .apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
    control.set_caller_for_test(Some(identity));
    assert!(!control.has_tenant_for_test());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mock = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(socket);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            let mut authorized = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    authorized |= key.eq_ignore_ascii_case("authorization")
                        && value.trim() == format!("Bearer {jwt}");
                }
            }
            let (status, body) = if request.contains("/namespaces") {
                assert!(authorized);
                observed.fetch_add(1, Ordering::SeqCst);
                if request.contains("/tables/") {
                    ("404 Not Found", "{}")
                } else {
                    ("200 OK", r#"{"namespaces":[]}"#)
                }
            } else {
                ("200 OK", "{}")
            };
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
        }
    });
    tokio::task::spawn_blocking(move || {
        let _ = control.catalog_view();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            control
                .resolve_catalog_table_error_for_test("lake.default.missing")
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    })
    .await
    .unwrap();
    mock.abort();
}
