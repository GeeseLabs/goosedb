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

use goose_lakehouse::iceberg::rest_client::*;
use goose_lakehouse::test_utils::iceberg::rest_client::*;

#[test]
fn iceberg_metadata_locations_accept_remote_uris_and_local_file_uris() {
    #[cfg(unix)]
    {
        assert_eq!(
            normalize_metadata_location("file://localhost/tmp/ice%20berg.json").unwrap(),
            "/tmp/ice berg.json"
        );
        assert_eq!(
            normalize_metadata_location("/tmp/plain path.json").unwrap(),
            "/tmp/plain path.json"
        );
    }
    #[cfg(windows)]
    {
        assert_eq!(
            normalize_metadata_location("file://localhost/C:/tmp/ice%20berg.json").unwrap(),
            "C:/tmp/ice berg.json"
        );
        assert_eq!(
            normalize_metadata_location("C:/tmp/plain path.json").unwrap(),
            "C:/tmp/plain path.json"
        );
    }
    assert_eq!(
        normalize_metadata_location("s3://catalog/warehouse/tbl/metadata/v1.metadata.json")
            .unwrap(),
        "s3://catalog/warehouse/tbl/metadata/v1.metadata.json"
    );
    assert_eq!(
        normalize_metadata_location("gs://bucket/tbl/metadata/v1.metadata.json").unwrap(),
        "gs://bucket/tbl/metadata/v1.metadata.json"
    );
    assert_eq!(
        derive_table_prefix("s3://catalog/warehouse/tbl/metadata/v1.metadata.json").as_deref(),
        Some("s3://catalog/warehouse/tbl")
    );
    assert!(normalize_metadata_location("file://other-host/tmp/metadata.json").is_err());
    assert!(normalize_metadata_location("relative/metadata.json").is_err());
    assert!(normalize_metadata_location("s3://catalog/../escape.json").is_err());
}

#[tokio::test]
async fn oauth_client_credentials_refreshes_on_expiry_and_401() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token_issuance = Arc::new(AtomicUsize::new(0));
    let token_issuance_bg = Arc::clone(&token_issuance);

    let server = tokio::spawn(async move {
        // 1. First POST /v1/oauth/tokens -> tok-1 (expires_in=600)
        // 2. GET /v1/config with tok-1 -> 401 (forces refresh!)
        // 3. Second POST /v1/oauth/tokens -> tok-2 (expires_in=0 -> immediately expired!)
        // 4. Retry GET /v1/config with tok-2 -> 200 OK
        // 5. Next GET /v1/config -> tok-2 expired, triggers 3rd POST /v1/oauth/tokens -> tok-3
        // 6. GET /v1/config with tok-3 -> 200 OK
        for _ in 0..6 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("");
            let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens ") {
                assert!(req.contains("grant_type=client_credentials"));
                assert!(req.contains("client_id=goose-client"));
                assert!(req.contains("client_secret=super-secret"));
                let seq = token_issuance_bg.fetch_add(1, Ordering::SeqCst) + 1;
                let exp = if seq == 2 { 0 } else { 600 };
                (
                    200,
                    format!(r#"{{"access_token":"tok-{seq}","expires_in":{exp}}}"#),
                )
            } else if first_line.starts_with("GET /v1/config ") {
                if req.contains("Bearer tok-1") {
                    (401, r#"{"error":"expired"}"#.to_owned())
                } else if req.contains("Bearer tok-2") || req.contains("Bearer tok-3") {
                    (200, r#"{"defaults":{},"overrides":{}}"#.to_owned())
                } else {
                    (401, r#"{"error":"missing token"}"#.to_owned())
                }
            } else {
                (404, r#"{"error":"not found"}"#.to_owned())
            };
            let resp = format!(
                "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            sock.shutdown().await.unwrap();
        }
    });

    let client = IcebergRestClient::new(format!("http://{addr}")).with_oauth_client_credentials(
        "goose-client",
        "super-secret",
        Some("catalog".into()),
    );
    // First call gets tok-1, receives 401, refreshes to tok-2, succeeds.
    let cfg1 = client.get_config().await.unwrap();
    assert!(cfg1.defaults.is_empty());
    assert_eq!(token_issuance.load(Ordering::SeqCst), 2);
    // Second call sees tok-2 has expires_in=0, proactively refreshes to tok-3, succeeds.
    let cfg2 = client.get_config().await.unwrap();
    assert!(cfg2.defaults.is_empty());
    assert_eq!(token_issuance.load(Ordering::SeqCst), 3);

    server.await.unwrap();
}

#[tokio::test]
async fn oauth_401_stampede_dedup_and_large_expires_in_clamp() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token_issuance = Arc::new(AtomicUsize::new(0));
    let token_issuance_bg = Arc::clone(&token_issuance);
    let barrier = Arc::new(asyncband::event::ManualResetEvent::new());
    let first_wave = Arc::new(AtomicUsize::new(0));
    let first_wave_bg = Arc::clone(&first_wave);
    let barrier_bg = Arc::clone(&barrier);

    let server = tokio::spawn(async move {
        // Serve requests until 4 concurrent callers complete (1 initial token + 4x 401 + 1
        // deduplicated refresh token + 4x 200 = 10 requests).
        for _ in 0..10 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let token_cnt = Arc::clone(&token_issuance_bg);
            let wave = Arc::clone(&first_wave_bg);
            let notify = Arc::clone(&barrier_bg);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens ") {
                    let seq = token_cnt.fetch_add(1, Ordering::SeqCst) + 1;
                    // Return u64::MAX on refresh to prove Instant addition never overflows.
                    let exp = if seq == 1 { 600u64 } else { u64::MAX };
                    (
                        200,
                        format!(r#"{{"access_token":"tok-{seq}","expires_in":{exp}}}"#),
                    )
                } else if first_line.starts_with("GET /v1/config ") {
                    if req.contains("Bearer tok-1") {
                        // Synchronize all 4 callers so all 4 hit 401 simultaneously!
                        if wave.fetch_add(1, Ordering::SeqCst) + 1 == 4 {
                            notify.set();
                        } else {
                            notify.wait().await;
                        }
                        (401, r#"{"error":"rotated"}"#.to_owned())
                    } else if req.contains("Bearer tok-2") {
                        (200, r#"{"defaults":{},"overrides":{}}"#.to_owned())
                    } else {
                        (401, r#"{"error":"unexpected"}"#.to_owned())
                    }
                } else {
                    (404, r#"{"error":"not found"}"#.to_owned())
                };
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            });
        }
    });

    let client = IcebergRestClient::new(format!("http://{addr}")).with_oauth_client_credentials(
        "goose-client",
        "super-secret",
        None,
    );
    // Prime tok-1 first so all 4 concurrent callers share it and hit 401 together.
    let (tok, _) = client.resolve_bearer_token(None).await.unwrap();
    assert_eq!(tok.as_deref(), Some("tok-1"));

    let mut handles = Vec::new();
    for _ in 0..4 {
        let c = client.clone();
        handles.push(tokio::spawn(async move { c.get_config().await }));
    }
    for h in handles {
        let cfg = h.await.unwrap().unwrap();
        assert!(cfg.defaults.is_empty());
    }
    // Only ONE refresh after the 4 simultaneous 401s (total = 1 initial + 1 refresh = 2)!
    assert_eq!(token_issuance.load(Ordering::SeqCst), 2);
    server.await.unwrap();
}

#[tokio::test]
async fn iceberg_rest_first_run_diagnostics_guide_warehouse_and_token_fixes_without_secrets() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let secret_bearer = "BEARER_TOP_SECRET_99999";
    let secret_oauth = "OAUTH_CLIENT_SECRET_88888";

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        for _ in 0..5 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("");
            let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens ") {
                (
                    401,
                    r#"{"error":"invalid_client","error_description":"bad credentials"}"#,
                )
            } else if first_line.starts_with("GET /v1/config?warehouse=missing_wh ") {
                (
                    404,
                    r#"{"error":{"message":"Warehouse not found","type":"NoSuchWarehouseException","code":404}}"#,
                )
            } else if first_line.starts_with("GET /v1/config ") {
                if req.contains("Authorization: Bearer ") {
                    (
                        403,
                        r#"{"error":{"message":"Forbidden","type":"ForbiddenException","code":403}}"#,
                    )
                } else if req.contains("X-Test-Need-Wh") {
                    (
                        400,
                        r#"{"error":{"message":"Missing warehouse","type":"BadRequestException","code":400}}"#,
                    )
                } else {
                    (
                        401,
                        r#"{"error":{"message":"Unauthorized","type":"NotAuthorizedException","code":401}}"#,
                    )
                }
            } else {
                (404, r#"{"error":{"message":"not found"}}"#)
            };
            let resp = format!(
                "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            sock.shutdown().await.unwrap();
        }
    });

    // 1. Unauthenticated 401 -> guides configuring `[auth.<name>]` and `auth = "<name>"`.
    let anon = IcebergRestClient::new(format!("http://{addr}"));
    let anon_err = anon.get_config().await.unwrap_err();
    assert_eq!(anon_err.code, goose_ir::ErrorCode::AuthRequired);
    assert!(
        anon_err.message.contains("[auth.<name>]")
            && anon_err.message.contains("type = \"bearer\"")
            && anon_err.message.contains("auth = \"<name>\""),
        "{}",
        anon_err.message
    );

    // 2. Bearer 403 -> names `token` / `token_file` / `GOOSE_TOKEN` and never echoes bearer secret.
    let bearer = IcebergRestClient::new(format!("http://{addr}")).with_bearer_token(secret_bearer);
    let bearer_err = bearer.get_config().await.unwrap_err();
    assert_eq!(bearer_err.code, goose_ir::ErrorCode::AuthRequired);
    assert!(
        bearer_err.message.contains("token_file")
            && bearer_err.message.contains("GOOSE_TOKEN")
            && !bearer_err.message.contains(secret_bearer),
        "{}",
        bearer_err.message
    );

    // 3. OAuth2 token endpoint 401 -> names `token_url` / `client_id` / `client_secret` and never
    //    echoes secret.
    let oauth = IcebergRestClient::new(format!("http://{addr}")).with_oauth_client_credentials(
        "demo-client",
        secret_oauth,
        Some("catalog".into()),
    );
    let oauth_err = oauth.get_config().await.unwrap_err();
    assert_eq!(oauth_err.code, goose_ir::ErrorCode::AuthRequired);
    assert!(
        oauth_err.message.contains("token_url")
            && oauth_err.message.contains("client_id")
            && oauth_err.message.contains("client_secret")
            && !oauth_err.message.contains(secret_oauth),
        "{}",
        oauth_err.message
    );

    // 4. `/v1/config` 404 with wrong warehouse -> guides verifying `warehouse`, `uri`, `prefix`.
    let bad_wh = IcebergRestClient::new(format!("http://{addr}")).with_warehouse("missing_wh");
    let bad_wh_err = bad_wh.get_config().await.unwrap_err();
    assert_eq!(bad_wh_err.code, goose_ir::ErrorCode::TableNotFound);
    assert!(
        bad_wh_err.message.contains("warehouse")
            && bad_wh_err.message.contains("[catalogs.<name>]"),
        "{}",
        bad_wh_err.message
    );

    // 5. Missing warehouse on `/v1/config` 400 (second listener to keep request count
    //    deterministic).
    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap();
    let s2 = tokio::spawn(async move {
        let (mut sock, _) = l2.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = sock.read(&mut buf).await.unwrap();
        let body = r#"{"error":{"message":"warehouse parameter is required","type":"BadRequestException","code":400}}"#;
        let resp = format!(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
        sock.shutdown().await.unwrap();
    });
    let no_wh = IcebergRestClient::new(format!("http://{addr2}"));
    let no_wh_err = no_wh.get_config().await.unwrap_err();
    assert!(
        no_wh_err.message.contains("warehouse = \"<name-or-uri>\"")
            && no_wh_err.message.contains("[catalogs.<name>]"),
        "{}",
        no_wh_err.message
    );
    s2.await.unwrap();

    // Unblock the 5th accept in `server` cleanly.
    let _ = IcebergRestClient::new(format!("http://{addr}"))
        .get_config()
        .await;
    server.await.unwrap();

    // 6. Missing bearer token file -> guides checking `token_file` / `GOOSE_TOKEN_FILE`.
    let missing_file = IcebergRestClient::new("http://127.0.0.1:1").with_auth(
        RestCatalogAuth::BearerFile(std::path::PathBuf::from("/nonexistent/goose/catalog.token")),
    );
    let file_err = missing_file.get_config().await.unwrap_err();
    assert_eq!(file_err.code, goose_ir::ErrorCode::AuthRequired);
    assert!(
        file_err.message.contains("token_file") && file_err.message.contains("GOOSE_TOKEN_FILE"),
        "{}",
        file_err.message
    );
}
