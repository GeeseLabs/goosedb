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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_control::ControlPlane;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_io::auth::JwtClaimsPolicy;
use goose_io::auth::JwtVerifier;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;

async fn request(
    base: &str,
    method: &str,
    path: &str,
    token: &str,
    tenant: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    let auth = format!("Bearer {token}");
    let mut headers = vec![("Accept", "application/json")];
    if !token.is_empty() {
        headers.push(("Authorization", &auth));
    }
    if let Some(t) = tenant {
        headers.push(("X-Goose-Tenant", t));
    }
    let data = body.map(|b| b.to_string());
    let response = http_request(
        method,
        &format!("{base}{path}"),
        data.as_deref().map(str::as_bytes),
        &headers,
    )
    .await
    .unwrap();
    if response.status == 401 {
        assert_eq!(response.headers["www-authenticate"], "Bearer");
    }
    if response.status == 429 {
        assert_eq!(response.headers["retry-after"], "1");
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap()["error"]["code"],
            "quota_exceeded"
        );
    }
    if response.status >= 400 && !token.is_empty() {
        assert!(!String::from_utf8_lossy(&response.body).contains(token));
    }
    (
        response.status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}
fn control(auth: Authenticator) -> ControlPlane {
    let global = goose_ir::GlobalContext::isolated()
        .fixed_time(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .build();
    ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        ..Default::default()
    })
    .with_global_context(global)
    .with_job_store(
        Arc::new(MemoryJobStore::new(100)),
        JobOptions {
            authenticator: Some(auth),
            ..Default::default()
        },
    )
    .unwrap()
}
fn policy() -> JwtClaimsPolicy {
    JwtClaimsPolicy {
        // The pre-signed test vectors carry this issuer and audience.
        issuer: "urn:goose:test".into(),
        audience: "goose".into(),
        tenant_claim: "tenant".into(),
    }
}

#[tokio::test]
async fn jobs_bind_scopes_ownership_cache_and_quota_at_the_http_boundary() {
    let mut table = StaticTokens::default();
    for (user, tenant) in [
        ("first", "blue"),
        ("second", "blue"),
        ("third", "green"),
        ("operator", "default"),
    ] {
        let mut p = Principal::operator();
        p.subject = user.into();
        p.tenant = tenant.into();
        if user != "operator" {
            p.scopes = ["query:read".to_string()].into();
        }
        table.add(user, p).unwrap();
    }
    let mut restricted = Principal::operator();
    restricted.subject = "first".into();
    restricted.tenant = "blue".into();
    restricted.scopes.clear();
    table.add("inactive-fixture", restricted.clone()).unwrap();
    restricted.scopes.insert("query:write".into());
    table.add("writer-fixture", restricted.clone()).unwrap();
    restricted.subject = "analyst".into();
    restricted.scopes.insert("query:read".into());
    table.add("analyst-fixture", restricted).unwrap();
    let plane = control(Authenticator::Static(table));
    let http_server = crate::common::TestHttpServer::start(plane).await;
    let base = http_server.url();
    assert_eq!(
        http_request("GET", &format!("{base}/"), None, &[("Accept", "text/html")])
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(request(&base, "GET", "/", "", None, None).await.0, 401);
    for path in ["/healthz", "/readyz"] {
        assert_eq!(request(&base, "GET", path, "", None, None).await.0, 200);
    }
    for path in ["/api/v1", "/metrics", "/api/v1/jobs"] {
        for token in ["", "unknown"] {
            assert_eq!(request(&base, "GET", path, token, None, None).await.0, 401);
        }
    }
    assert_eq!(
        request(&base, "GET", "/api/v1", "inactive-fixture", None, None)
            .await
            .0,
        403
    );
    for token in ["first", "writer-fixture", "operator"] {
        assert_eq!(
            request(&base, "GET", "/api/v1", token, None, None).await.0,
            200,
            "{token}"
        );
    }
    for path in ["/metrics", "/api/v1/cluster", "/api/v1/workers/w1"] {
        assert_eq!(
            request(&base, "GET", path, "first", None, None).await.0,
            403
        );
    }
    let denied_metrics = request(&base, "GET", "/metrics", "first", None, None).await;
    assert_eq!(denied_metrics.0, 403);
    assert!(
        denied_metrics.1["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("metrics:read") && m.contains("cluster:admin")),
        "{:?}",
        denied_metrics.1
    );
    assert_eq!(
        request(
            &base,
            "PATCH",
            "/api/v1/workers/w1",
            "first",
            None,
            Some(json!({"state":"draining"}))
        )
        .await
        .0,
        403
    );
    for path in ["/api/v1/tables", "/api/v1/tables/missing"] {
        for (method, token) in [
            ("GET", "first"),
            ("POST", "first"),
            ("GET", "writer-fixture"),
        ] {
            assert_eq!(request(&base, method, path, token, None, None).await.0, 404);
        }
    }
    let jobs = "/api/v1/jobs";
    for sql in [
        "SELECT 1; DROP TABLE IF EXISTS absent_fixture",
        "DROP TABLE IF EXISTS absent_fixture; SELECT 1",
    ] {
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                "first",
                None,
                Some(json!({"sql": sql}))
            )
            .await
            .0,
            403
        );
    }
    let analyst_job = request(
        &base,
        "POST",
        jobs,
        "analyst-fixture",
        Some("blue"),
        Some(json!({"sql":"DROP TABLE IF EXISTS absent_fixture"})),
    )
    .await;
    assert_eq!(analyst_job.0, 200);
    assert_eq!(analyst_job.1["state"], "SUCCEEDED");
    assert_eq!(analyst_job.1["tenant_id"], "blue");
    assert_eq!(
        request(&base, "GET", "/metrics", "analyst-fixture", None, None)
            .await
            .0,
        403
    );
    let admin_job = request(
        &base,
        "POST",
        jobs,
        "operator",
        Some("green"),
        Some(json!({"sql":"SELECT 1"})),
    )
    .await;
    assert_eq!(admin_job.0, 200);
    assert_eq!(admin_job.1["tenant_id"], "green");
    let weight = http_request(
        "GET",
        &format!("{base}{jobs}"),
        None,
        &[
            ("Authorization", "Bearer first"),
            ("X-Goose-Tenant-Weight", "2"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(weight.status, 200);
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "first",
            None,
            Some(json!({"sql":"SELECT 1","workspace":{"defaults":{"read_only":true}}}))
        )
        .await
        .0,
        403
    );
    let query = json!({"sql":"SELECT 19", "idempotency_key":"shared"});
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "first",
            Some("green"),
            Some(query.clone())
        )
        .await
        .0,
        403
    );
    let mut ids = Vec::new();
    for user in ["first", "second", "third"] {
        let (status, record) = request(&base, "POST", jobs, user, None, Some(query.clone())).await;
        assert_eq!(status, 200, "{record}");
        assert_eq!(record["owner_subject"], user);
        assert_eq!(
            record["tenant_id"],
            if user == "third" { "green" } else { "blue" }
        );
        let id = record["job_id"].as_str().unwrap().to_owned();
        assert!(!ids.contains(&id));
        ids.push(id.clone());
        assert_eq!(
            request(&base, "POST", jobs, user, None, Some(query.clone()))
                .await
                .1["job_id"],
            id
        );
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                user,
                None,
                Some(json!({"sql":"SELECT 19"}))
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(
        request(&base, "GET", jobs, "second", None, None).await.1["total_count"],
        2
    );
    let owned = format!("{jobs}/{}", ids[0]);
    for (method, path) in [
        ("GET", jobs.to_owned()),
        ("GET", owned.clone()),
        ("GET", format!("{owned}/results")),
        ("DELETE", owned.clone()),
    ] {
        assert_eq!(
            request(&base, method, &path, "inactive-fixture", None, None)
                .await
                .0,
            403
        );
    }
    // `writer-fixture` holds only `query:write` for the same subject/tenant (`first`/`blue`), so
    // it can list, inspect, read results, and cancel its own subject's jobs, while remaining
    // isolated from other subjects' jobs (`404`) and blocked from submitting read queries (`403`).
    for (method, path) in [
        ("GET", jobs.to_owned()),
        ("GET", owned.clone()),
        ("GET", format!("{owned}/results")),
        ("DELETE", owned.clone()),
    ] {
        assert_eq!(
            request(&base, method, &path, "writer-fixture", None, None)
                .await
                .0,
            200,
            "{method} {path}"
        );
    }
    let other_job = format!("{jobs}/{}", ids[1]);
    for (method, op) in [("GET", ""), ("GET", "/results"), ("DELETE", "")] {
        assert_eq!(
            request(
                &base,
                method,
                &format!("{other_job}{op}"),
                "writer-fixture",
                None,
                None
            )
            .await
            .0,
            404
        );
    }
    for sql in [
        "SELECT 1",
        "CREATE TABLE hidden_source AS SELECT (SELECT max(o_orderkey) FROM sample.tpch.orders) AS k",
        "CREATE TABLE copied AS SELECT * FROM sample.tpch.orders",
        "COPY (SELECT * FROM sample.tpch.orders) TO '/tmp/fixture-export.parquet'",
    ] {
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                "writer-fixture",
                None,
                Some(json!({"sql":sql}))
            )
            .await
            .0,
            403,
            "{sql}"
        );
    }

    for (method, op) in [("GET", ""), ("GET", "/results"), ("DELETE", "")] {
        assert_eq!(
            request(&base, method, &format!("{owned}{op}"), "second", None, None)
                .await
                .0,
            404
        );
    }
    assert_eq!(
        request(&base, "GET", &owned, "operator", None, None)
            .await
            .0,
        200
    );
    assert_eq!(
        request(&base, "GET", &owned, "operator", Some("green"), None)
            .await
            .0,
        404
    );
    for sql in [
        "DROP TABLE sample.tpch.orders",
        "EXPLAIN ANALYZE INSERT INTO sample.tpch.orders VALUES (1)",
        "CALL load_sample('tpch', 0.01)",
        "OPTIMIZE TABLE sample.tpch.orders",
    ] {
        assert_eq!(
            request(&base, "POST", jobs, "first", None, Some(json!({"sql":sql})))
                .await
                .0,
            403,
            "{sql}"
        );
    }
    http_server.stop().await;
}

#[tokio::test]
async fn signed_hmac_claims_and_rotating_public_jwks() {
    let vectors: Value = serde_json::from_str(include_str!("auth_vectors.json")).unwrap();
    let tokens = &vectors["tokens"];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/keys", listener.local_addr().unwrap());
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = reads.clone();
    let keys = vectors["keys"].as_array().unwrap().clone();
    let jwks = tokio::spawn(async move {
        loop {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut request = tokio::io::BufReader::new(&mut tcp).lines();
            assert_eq!(
                request.next_line().await.unwrap().as_deref(),
                Some("GET /keys HTTP/1.1")
            );
            while let Some(header) = request.next_line().await.unwrap() {
                if header.is_empty() {
                    break;
                }
            }
            let idx = counter
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                .min(1);
            let body = json!({"keys":[keys[idx]]}).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tcp.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    for mode in ["HS256", "RS256"] {
        let verifier = if mode == "HS256" {
            JwtVerifier::hmac(policy(), &[23; 32]).unwrap()
        } else {
            JwtVerifier::oidc(policy(), &uri).unwrap()
        };
        let plane = control(Authenticator::Jwt(verifier));
        super::jobs_http::register_paced_source(&plane);
        let http_server = crate::common::TestHttpServer::start(plane).await;
        let base = http_server.url();
        let check = |key: &str| {
            request(
                &base,
                "GET",
                "/api/v1/jobs",
                tokens[key].as_str().unwrap(),
                None,
                None,
            )
        };
        assert_eq!(check(mode).await.0, 200);
        let signed = tokens[mode].as_str().unwrap();
        let (status, job) = request(
            &base,
            "POST",
            "/api/v1/jobs",
            signed,
            None,
            Some(json!({"sql":"SELECT n FROM paced","wait_ms":5000})),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(job["owner_subject"], "federated");
        assert_eq!(job["tenant_id"], "acme");
        assert!(job["error"].as_str().unwrap().contains("max_scan_bytes"));
        assert_eq!(
            request(&base, "GET", "/metrics", signed, None, None)
                .await
                .0,
            403
        );
        assert_eq!(
            request(
                &base,
                "GET",
                "/api/v1/internal/worker/bootstrap",
                signed,
                None,
                None
            )
            .await
            .0,
            401
        );
        let (frame, tag) = signed.rsplit_once('.').unwrap();
        let tampered = format!(
            "{frame}.{}{}",
            if tag.starts_with('A') { "B" } else { "A" },
            &tag[1..]
        );
        for invalid in ["eyJhbGciOiJub25lIn0.e30.", &tampered] {
            assert_eq!(
                request(&base, "GET", "/api/v1/jobs", invalid, None, None)
                    .await
                    .0,
                401
            );
        }
        if mode == "HS256" {
            for name in ["expired", "early", "iss", "aud", "RS256"] {
                assert_eq!(check(name).await.0, 401);
            }
        } else {
            for name in ["HS256", "rsa_expired", "rsa_early", "rsa_iss", "rsa_aud"] {
                assert_eq!(check(name).await.0, 401);
            }
            for _ in 0..3 {
                assert_eq!(check("ES256").await.0, 401);
            }
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
            tokio::time::sleep(Duration::from_millis(5100)).await;
            assert_eq!(check("ES256").await.0, 200);
            assert_eq!(check("RS256").await.0, 401);
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);
        }
        http_server.stop().await;
    }
    jwks.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_quotas_reach_execution_and_release_concurrency_on_cancel() {
    let mut tokens = StaticTokens::default();
    for name in ["slow", "peer", "scan", "deadline", "memory"] {
        let mut principal = Principal::operator();
        principal.subject = name.into();
        principal.tenant = "team".into();
        principal.scopes = ["query:read".to_owned()].into();
        match name {
            "scan" => principal.quota.max_scan_bytes = Some(1),
            "deadline" => principal.quota.max_timeout_ms = Some(1),
            "memory" => principal.quota.max_memory_bytes = Some(1),
            _ => principal.quota.max_concurrency = Some(1),
        }
        tokens.add(name, principal).unwrap();
    }
    let control = control(Authenticator::Static(tokens));
    super::jobs_http::register_paced_source(&control);
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();
    let jobs = "/api/v1/jobs";
    let body = json!({"sql":"SELECT n FROM paced","wait_ms":0,"idempotency_key":"slow"});
    let (status, record) = request(&base, "POST", jobs, "slow", None, Some(body.clone())).await;
    assert_eq!(status, 202);
    let id = record["job_id"].as_str().unwrap();
    assert_eq!(
        request(&base, "POST", jobs, "slow", None, Some(body))
            .await
            .1["job_id"],
        id
    );
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "slow",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        429
    );
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "peer",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        200
    );
    assert_eq!(
        request(&base, "DELETE", &format!("{jobs}/{id}"), "slow", None, None)
            .await
            .0,
        200
    );
    let terminal = request(
        &base,
        "GET",
        &format!("{jobs}/{id}?wait_ms=5000"),
        "slow",
        None,
        None,
    )
    .await
    .1;
    assert_eq!(terminal["state"], "CANCELLED");
    assert_eq!(terminal["error_code"], "cancelled");
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "slow",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        200
    );
    for (token, sql, code) in [
        ("scan", "SELECT n FROM paced", None),
        ("deadline", "SELECT n FROM paced", Some("timeout")),
        (
            "memory",
            "SELECT n FROM paced ORDER BY n",
            Some("memory_limit_exceeded"),
        ),
    ] {
        let (status,r)=request(&base,"POST",jobs,token,None,Some(json!({"sql":sql,"limits":{"memory_limit":100000000,"timeout_ms":60000,"max_scan_bytes":100000000},"wait_ms":5000}))).await;
        assert_eq!(status, 200);
        assert_eq!(r["state"], "FAILED", "{token} {r}");
        if let Some(expected) = code {
            assert_eq!(r["error_code"], expected, "{r}");
        } else {
            assert!(r["error"].as_str().unwrap().contains("max_scan_bytes"));
        }
    }
    http_server.stop().await;
}

/// The same signed identity that enters an HTTP job drives the coordinator's
/// catalog and STS exchanges. Only storage grants survive the worker encoding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_oidc_delegates_catalog_and_storage_access() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_lakehouse::workspace::TrustPosture;
    use goose_lakehouse::workspace::WorkspaceSpec;
    use tokio::io::AsyncReadExt;

    let vectors: Value = serde_json::from_str(include_str!("auth_vectors.json")).unwrap();
    let jwt = vectors["tokens"]["RS256"].as_str().unwrap().to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let exchanges = Arc::new(AtomicUsize::new(0));
    let assumes = Arc::new(AtomicUsize::new(0));
    let (count_exchange, count_sts) = (exchanges.clone(), assumes.clone());
    let incoming = jwt.clone();
    let mock = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let path = line.split_whitespace().nth(1).unwrap().to_owned();
            let mut headers = std::collections::BTreeMap::new();
            loop {
                line.clear();
                reader.read_line(&mut line).await.unwrap();
                if line.trim().is_empty() {
                    break;
                }
                let (k, v) = line.split_once(':').unwrap();
                headers.insert(k.to_ascii_lowercase(), v.trim().to_owned());
            }
            let size = headers
                .get("content-length")
                .map_or(0, |n| n.parse().unwrap());
            let mut body = vec![0; size];
            reader.read_exact(&mut body).await.unwrap();
            let form = std::str::from_utf8(&body).unwrap();
            let reply = match path.as_str() {
                "/keys" => json!({"keys": vectors["keys"]}).to_string(),
                "/exchange" => {
                    assert!(form.contains(
                        "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange"
                    ));
                    assert!(form.contains(&format!("subject_token={incoming}")));
                    assert!(form.contains("audience=catalog") && form.contains("scope=read"));
                    count_exchange.fetch_add(1, Ordering::SeqCst);
                    json!({"access_token":"catalog-fixture","token_type":"Bearer","expires_in":300})
                        .to_string()
                }
                "/wrong-token-type" => {
                    assert!(form.contains(&format!("subject_token={incoming}")));
                    json!({"access_token":"test-value","token_type":"Basic"}).to_string()
                }
                "/sts-error" | "/sts-expired" => {
                    assert!(form.contains("Action=AssumeRoleWithWebIdentity"));
                    assert!(form.contains(&format!("WebIdentityToken={incoming}")));
                    if path == "/sts-error" {
                        "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>"
                            .into()
                    } else {
                        "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>test</AccessKeyId><SecretAccessKey>test</SecretAccessKey><SessionToken>test</SessionToken><Expiration>2000-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into()
                    }
                }
                "/sts" => {
                    assert!(
                        form.contains("Action=AssumeRoleWithWebIdentity")
                            && form.contains("RoleSessionName=federated")
                    );
                    assert!(
                        form.contains(&format!("WebIdentityToken={incoming}"))
                            && form.contains("Policy=")
                    );
                    count_sts.fetch_add(1, Ordering::SeqCst);
                    "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>fixture-key</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>fixture-grant</SessionToken><Expiration>2023-11-14T22:19:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into()
                }
                "/v1/config" => "{}".into(),
                "/v1/namespaces/default/tables" => {
                    assert!(
                        headers
                            .get("authorization")
                            .is_some_and(|s| s.strip_prefix("Bearer ") == Some(incoming.as_str()))
                    );
                    json!({"identifiers":[{"name":"events","namespace":["default"]}]}).to_string()
                }
                "/v1/namespaces/default/views" => {
                    assert!(
                        headers
                            .get("authorization")
                            .is_some_and(|s| s.strip_prefix("Bearer ") == Some(incoming.as_str()))
                    );
                    json!({"error":"unsupported"}).to_string()
                }
                "/v1/namespaces/default/tables/events" => {
                    assert!(
                        headers
                            .get("authorization")
                            .is_some_and(|s| s == "Bearer catalog-fixture")
                    );
                    assert_eq!(headers["x-iceberg-access-delegation"], "vended-credentials");
                    json!({"metadata-location":"s3://bucket/events/metadata/v1.json","metadata":{"location":"s3://bucket/events"},
                        "storage-credentials":[{"prefix":"s3://bucket","config":{"s3.access-key-id":"table-fixture","s3.secret-access-key":"storage-fixture"}}]}).to_string()
                }
                _ => panic!("Unexpected test request path"),
            };
            let status = if path == "/sts-error" {
                "403 Forbidden"
            } else if path == "/v1/namespaces/default/views" {
                "405 Method Not Allowed"
            } else {
                "200 OK"
            };
            let wire = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                reply.len(),
                reply
            );
            reader.get_mut().write_all(wire.as_bytes()).await.unwrap();
        }
    });
    let config = json!({"catalogs":{
        "direct":{"type":"iceberg_rest","uri":endpoint,"auth":"direct"},
        "exchanged":{"type":"iceberg_rest","uri":endpoint,"auth":"exchanged"},
        "cloud":{"type":"directory","uri":"s3://bucket/events","auth":"cloud"}
    },"auth":{
        "direct":{"type":"passthrough"},
        "exchanged":{"type":"passthrough","token_exchange_uri":format!("{endpoint}/exchange"),"scope":"read","audience":"catalog"},
        "cloud":{"type":"oidc_sts","region":"us-east-1","sts_endpoint":format!("{endpoint}/sts"),"role_arn":"arn:aws:iam::123456789012:role/reader","session_policy":"{\"Version\":\"2012-10-17\"}"}
    }});
    let spec: WorkspaceSpec = serde_json::from_value(config.clone()).unwrap();
    let keys = format!("{endpoint}/keys");
    let plane = control(Authenticator::Jwt(
        JwtVerifier::oidc(policy(), &keys).unwrap(),
    ));
    plane.reload_workspace(None, Some(&spec)).unwrap();
    let global = plane.global_context().clone();
    let http_server = crate::common::TestHttpServer::start(plane).await;
    let base = http_server.url();
    let (status, job) = request(
        &base,
        "POST",
        "/api/v1/jobs",
        &jwt,
        None,
        Some(json!({
            "sql":"SHOW TABLES FROM direct.default","wait_ms":5000
        })),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(job["state"], "SUCCEEDED", "{}", job["error"]);
    assert!(!job.to_string().contains(&jwt));

    global
        .scope(async {
            let verifier = JwtVerifier::oidc(policy(), &keys).unwrap();
            let (_, identity) = verifier.verify_caller(&jwt).await.unwrap();
            assert!(!format!("{identity:?}").contains(&jwt));
            let mount = |config: &serde_json::Value, name: &str| {
                let spec: WorkspaceSpec = serde_json::from_value(config.clone()).unwrap();
                let mut ctx = goose_session::SessionContext::new();
                ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
                    .unwrap();
                ctx.runtime_context().mounts().get(name).unwrap().clone()
            };
            let rest = mount(&config, "exchanged");
            let cloud = mount(&config, "cloud");
            for _ in 0..2 {
                let client = rest
                    .rest_client_for(&Default::default(), Some(&identity))
                    .unwrap();
                let (location, table) =
                    client.load_registration("default", "events").await.unwrap();
                let aws = cloud.delegated_storage(Some(&identity), &location).unwrap();
                for grant in [table, aws] {
                    let wire = grant.to_wire_entries();
                    assert_eq!(wire[0].0, "s3://bucket/events");
                    assert!(wire[0].2.is_some());
                    assert!(!wire.iter().any(|entry| {
                        entry.0.contains(&jwt)
                            || entry
                                .1
                                .iter()
                                .any(|(k, v)| k.contains(&jwt) || v.contains(&jwt))
                    }));
                    assert!(!format!("{wire:?}").contains(&jwt));
                    let worker =
                        goose_io::credentials::StorageCredentials::from_wire_entries(wire).unwrap();
                    assert!(worker.lookup_location_now(&location).unwrap().is_some());
                    assert!(worker.lookup_location_now("s3://bucket/other").is_err());
                }
            }
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
            assert_eq!(assumes.load(Ordering::SeqCst), 1);
            let mut invalid = config.clone();
            invalid["auth"]["exchanged"]["token_exchange_uri"] =
                json!(format!("{endpoint}/wrong-token-type"));
            let invalid_exchange = mount(&invalid, "exchanged");
            let error = invalid_exchange
                .rest_client_for(&Default::default(), Some(&identity))
                .expect_err("invalid token type rejected");
            assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired);
            for (path, message) in [
                ("sts-error", "Credential exchange rejected"),
                ("sts-expired", "Invalid or expired STS credentials"),
            ] {
                let mut changed = config.clone();
                changed["auth"]["cloud"]["sts_endpoint"] = json!(format!("{endpoint}/{path}"));
                let cloud = mount(&changed, "cloud");
                let error = cloud
                    .delegated_storage(Some(&identity), "s3://bucket/events/data")
                    .unwrap_err();
                assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired);
                assert_eq!(error.message, message);
            }
            let mut second_role = config.clone();
            second_role["auth"]["cloud"]["role_arn"] =
                json!("arn:aws:iam::123456789012:role/SecondReader");
            let second = mount(&second_role, "cloud");
            second
                .delegated_storage(Some(&identity), "s3://bucket/events/data")
                .unwrap();
            assert_eq!(assumes.load(Ordering::SeqCst), 2);
            second_role["auth"]["cloud"]["session_policy"] = json!("{\"Statement\":[]}");
            mount(&second_role, "cloud")
                .delegated_storage(Some(&identity), "s3://bucket/events/data")
                .unwrap();
            assert_eq!(assumes.load(Ordering::SeqCst), 3);

            assert!(spec.validate(TrustPosture::RemoteUntrusted).is_err());
        })
        .await;
    http_server.stop().await;
    mock.abort();
}

#[tokio::test]
async fn mount_policies_cover_catalog_jobs_paths_and_workspace_overrides() {
    use goose_lakehouse::workspace::WorkspaceSpec;

    let mut tokens = StaticTokens::default();
    for (token, role, scopes) in [
        ("reader-key", "analyst", vec!["query:read"]),
        (
            "writer-key",
            "accountant",
            vec!["query:read", "query:write"],
        ),
        ("sql-key", "guest", vec!["query:read", "query:write"]),
        (
            "overlay-key",
            "guest",
            vec!["query:read", "workspace:override"],
        ),
        ("admin-key", "guest", vec!["cluster:admin"]),
    ] {
        let mut p = Principal::operator();
        p.subject = role.into();
        p.roles = vec![role.into()];
        p.scopes = scopes.into_iter().map(str::to_owned).collect();
        tokens.add(token, p).unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("ledger.jsonl");
    std::fs::write(&input, "{\"amount\":42}\n").unwrap();
    let dsl = format!(
        r#"[catalogs.finance]
type="directory"
uri={}
read_only=false"#,
        json!(dir.path())
    );
    let spec = WorkspaceSpec::parse(&dsl).unwrap();
    let plane = control(Authenticator::Static(tokens));
    plane.reload_workspace(None, Some(&spec)).unwrap();
    plane.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        [(
            "finance".into(),
            goose_control::CatalogAccessRule {
                public: false,
                allow_roles: vec!["analyst".into()],
                maintain_roles: Vec::new(),
                write_roles: vec!["accountant".into()],
            },
        )]
        .into_iter()
        .collect(),
    )));
    let http_server = crate::common::TestHttpServer::start(plane).await;
    let base = http_server.url();
    for (key, visible) in [
        ("reader-key", true),
        ("writer-key", true),
        ("sql-key", false),
    ] {
        let (status, cats) = request(
            &base,
            "POST",
            "/api/v1/query",
            key,
            None,
            Some(json!({"sql": "SELECT catalog_name FROM system.catalogs", "ephemeral": true})),
        )
        .await;
        assert_eq!(status, 200, "{cats}");
        assert_eq!(
            cats["rows"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r[0] == "finance"),
            visible
        );
        let (status, tbls) = request(
            &base,
            "POST",
            "/api/v1/query",
            key,
            None,
            Some(
                json!({"sql": "SELECT catalog_name, table_name FROM system.tables", "ephemeral": true}),
            ),
        )
        .await;
        assert_eq!(status, 200, "{tbls}");
        assert_eq!(
            tbls["rows"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r[0] == "finance" && r[1] == "ledger"),
            visible
        );
    }
    for key in ["sql-key", "admin-key"] {
        assert_eq!(
            request(
                &base,
                "POST",
                "/api/v1/query",
                key,
                None,
                Some(json!({"sql": "DESCRIBE finance.ledger", "ephemeral": true}))
            )
            .await
            .0,
            403
        );
    }
    let jobs = "/api/v1/jobs";
    let workspace = json!({"defaults":{"read_only":true}});
    for (key, status) in [("sql-key", 403), ("overlay-key", 200)] {
        assert_eq!(
            request(
                &base,
                "POST",
                "/api/v1/query",
                key,
                None,
                Some(json!({"sql":"SELECT 1","workspace":workspace,"dry_run":true}))
            )
            .await
            .0,
            status
        );
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                key,
                None,
                Some(json!({"sql":"SELECT 1","workspace":workspace,"wait_ms":5000}))
            )
            .await
            .0,
            status
        );
    }
    assert_eq!(
        request(
            &base,
            "POST",
            "/api/v1/cluster/reload",
            "sql-key",
            None,
            None
        )
        .await
        .0,
        403
    );
    for sql in [
        "SELECT * FROM 's3://unmounted/data.parquet'".to_owned(),
        "SELECT * FROM finance.ledger".to_owned(),
        "DESCRIBE finance.ledger".to_owned(),
        format!("SELECT * FROM '{}'", input.display()),
        format!(
            "COPY (SELECT 1 AS id) TO '{}/out.parquet'",
            dir.path().display()
        ),
        "DROP TABLE IF EXISTS finance.ledger".to_owned(),
    ] {
        let (status, body) = request(
            &base,
            "POST",
            jobs,
            "sql-key",
            None,
            Some(json!({"sql":sql})),
        )
        .await;
        assert_eq!(status, 403, "{sql}: {body}");
    }
    let shadow = json!({"sql":"SELECT * FROM finance.orders","workspace":{"catalogs":{"finance":{"type":"sample","dataset":"tpch"}}}});
    assert_eq!(
        request(&base, "POST", jobs, "overlay-key", None, Some(shadow))
            .await
            .0,
        403
    );
    let (_, job) = request(
        &base,
        "POST",
        jobs,
        "writer-key",
        None,
        Some(json!({"sql":"SELECT amount FROM finance.ledger","wait_ms":5000})),
    )
    .await;
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    http_server.stop().await;
}

#[tokio::test]
async fn sql_views_hide_definitions_and_require_invoker_access() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = format!(
        r#"[defaults]
catalog="lake.sales"
[catalogs.lake]
type="iceberg"
uri={}
read_only=false
[catalogs.hidden]
type="iceberg"
uri={}
read_only=false
"#,
        json!(dir.path().join("lake")),
        json!(dir.path().join("hidden"))
    );
    {
        let mut ctx = goose_session::SessionContext::new();
        ctx.apply_workspace_text(
            &workspace,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
        ctx.execute_etl_sql("CREATE TABLE hidden.sales.orders AS SELECT 1 AS id")
            .unwrap();
        ctx.execute_etl_sql(
            "CREATE VIEW summary_v AS SELECT id FROM hidden.sales.orders WHERE id <> 817263",
        )
        .unwrap();
    }
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&workspace).unwrap();
    let mut tokens = StaticTokens::default();
    let mut reader = Principal::operator();
    reader.roles = vec!["reader".into()];
    reader.scopes = ["query:read".into()].into();
    let mut owner = reader.clone();
    owner.roles = vec!["owner".into()];
    tokens.add("owner-key", owner).unwrap();
    tokens.add("reader-key", reader).unwrap();
    let plane = ControlPlane::new(goose_control::ControlPlaneConfig {
        allowed_local_roots: vec![dir.path().to_owned()],
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(8)),
        JobOptions {
            authenticator: Some(Authenticator::Static(tokens)),
            ..Default::default()
        },
    )
    .unwrap();
    plane.reload_workspace(None, Some(&spec)).unwrap();
    plane.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        [
            (
                "lake".into(),
                goose_control::CatalogAccessRule {
                    public: true,
                    allow_roles: Vec::new(),
                    maintain_roles: Vec::new(),
                    write_roles: Vec::new(),
                },
            ),
            (
                "hidden".into(),
                goose_control::CatalogAccessRule {
                    public: false,
                    allow_roles: vec!["owner".into()],
                    maintain_roles: Vec::new(),
                    write_roles: Vec::new(),
                },
            ),
        ]
        .into_iter()
        .collect(),
    )));
    let server = crate::common::TestHttpServer::start(plane).await;
    let base = server.url();
    for sql in [
        "SELECT catalog_name FROM system.catalogs",
        "SELECT catalog_name, schema_name, table_name FROM system.tables",
        "SHOW VIEWS",
        "SELECT * FROM information_schema.views",
        "SELECT * FROM summary_v",
    ] {
        let (status, page) = request(
            &base,
            "POST",
            "/api/v1/query",
            "reader-key",
            None,
            Some(json!({"sql": sql, "ephemeral": true})),
        )
        .await;
        if sql == "SELECT * FROM summary_v" {
            assert_eq!(status, 403, "{page}");
        } else {
            assert_eq!(status, 200, "{sql} {page}");
            let text = page.to_string();
            if sql == "SELECT catalog_name FROM system.catalogs" {
                assert!(
                    page["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|r| r[0] == "lake"),
                    "{page}"
                );
                assert!(
                    !page["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|r| r[0] == "hidden"),
                    "{page}"
                );
            } else {
                assert!(text.contains("summary_v"), "{sql}: {page}");
            }
            assert!(
                !text.contains("817263") && !text.contains("hidden.sales.orders"),
                "{page}"
            );
        }
    }
    let (status, page) = request(
        &base,
        "POST",
        "/api/v1/query",
        "owner-key",
        None,
        Some(json!({"sql":"SELECT * FROM summary_v"})),
    )
    .await;
    assert_eq!(status, 200, "{page}");
    server.stop().await;
}

#[test]
fn remote_mount_matches_aliases_and_globs() {
    use goose_control::CatalogAccessPolicy;
    use goose_control::CatalogAccessRule;
    use goose_control::CatalogPolicyAuthorizer;
    use goose_control::TableAccess;
    use goose_control::TableAuthorizer;
    use goose_control::TableResource;
    let plane = ControlPlane::new(Default::default());
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(
        r#"[catalogs.remote]
type="directory"
uri="s3://bucket/private""#,
    )
    .unwrap();
    plane.reload_workspace(None, Some(&spec)).unwrap();
    let policy = Arc::new(CatalogAccessPolicy::deny_by_default(
        [(
            "remote".into(),
            CatalogAccessRule {
                public: false,
                allow_roles: vec!["analyst".into()],
                maintain_roles: Vec::new(),
                write_roles: Vec::new(),
            },
        )]
        .into_iter()
        .collect(),
    ));
    let auth = CatalogPolicyAuthorizer::new(plane.operator_runtime_for_test(), policy);
    let mut p = Principal::operator();
    p.scopes.remove("cluster:admin");
    for path in [
        "s3a://Bucket/private/file.parquet",
        "s3n://BUCKET/private/*.parquet",
    ] {
        let resource = TableResource {
            table_name: "",
            mount_alias: None,
            location: Some(path),
        };
        assert!(auth.authorize(&p, TableAccess::Select, &resource).is_err());
        p.roles.push("analyst".into());
        auth.authorize(&p, TableAccess::Select, &resource).unwrap();
        p.roles.clear();
    }
}

#[tokio::test]
async fn metrics_read_scope_allows_metrics_without_granting_admin_or_query_access() {
    let mut tokens = StaticTokens::default();
    tokens
        .add(
            "prom-scraper",
            Principal {
                subject: "prometheus".into(),
                tenant: "ops".into(),
                roles: Vec::new(),
                scopes: ["metrics:read".into()].into(),
                quota: Default::default(),
            },
        )
        .unwrap();
    tokens.add("admin-tok", Principal::operator()).unwrap();
    tokens
        .add(
            "reader-tok",
            Principal {
                subject: "reader".into(),
                tenant: "ops".into(),
                roles: Vec::new(),
                scopes: ["query:read".into()].into(),
                quota: Default::default(),
            },
        )
        .unwrap();

    let plane = control(Authenticator::Static(tokens));
    let server = crate::common::TestHttpServer::start(plane).await;
    let base = server.url();

    // metrics:read and cluster:admin both read /metrics; query:read is denied; unauth is 401.
    for (tok, expected) in [
        ("prom-scraper", 200),
        ("admin-tok", 200),
        ("reader-tok", 403),
        ("", 401),
    ] {
        let headers = if tok.is_empty() {
            Vec::new()
        } else {
            vec![("Authorization", format!("Bearer {tok}"))]
        };
        let hdr_refs: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let resp = http_request("GET", &format!("{base}/metrics"), None, &hdr_refs)
            .await
            .unwrap();
        assert_eq!(resp.status, expected, "token={tok}");
    }

    // metrics:read alone must NOT grant access to admin or query routes.
    for (method, path, body) in [
        ("GET", "/api/v1/cluster", None),
        (
            "POST",
            "/api/v1/query",
            Some(json!({"sql": "SELECT * FROM system.tables", "ephemeral": true})),
        ),
        ("POST", "/api/v1/jobs", Some(json!({"sql": "SELECT 1"}))),
    ] {
        let (status, _) = request(&base, method, path, "prom-scraper", None, body).await;
        assert_eq!(
            status, 403,
            "{method} {path} must reject metrics:read-only token"
        );
    }

    server.stop().await;
}

#[tokio::test]
async fn denied_default_catalog_keeps_builtin_metadata_views_and_show_open_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("wh");
    let secret_dir = dir.path().join("secret_cat");
    std::fs::create_dir_all(&wh_dir).unwrap();
    std::fs::create_dir_all(&secret_dir).unwrap();

    let mut tokens = StaticTokens::default();
    tokens
        .add(
            "tenant-key",
            Principal {
                subject: "tenant".into(),
                tenant: "acme".into(),
                roles: vec!["wh_reader".into()],
                scopes: ["query:read".into()].into(),
                quota: Default::default(),
            },
        )
        .unwrap();

    let plane = control(Authenticator::Static(tokens));
    let ws = goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
        "[defaults]\ncatalog = \"secret_cat.secret_ns\"\n\
         [catalogs.wh]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n\
         [catalogs.secret_cat]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
        goose_lakehouse::iceberg::metadata::path_to_file_uri(&wh_dir).unwrap(),
        goose_lakehouse::iceberg::metadata::path_to_file_uri(&secret_dir).unwrap(),
    ))
    .unwrap();
    plane.reload_workspace(None, Some(&ws)).unwrap();
    for sql in [
        "CREATE SCHEMA secret_cat.secret_ns",
        "CREATE TABLE secret_cat.secret_ns.secret_tbl (id BIGINT) USING parquet",
        "CREATE TABLE wh.default.public_tbl USING parquet AS SELECT 1 AS id",
    ] {
        plane.session_overlay().execute_sql(sql, None).unwrap();
    }
    let wh_rule = goose_control::CatalogAccessRule {
        allow_roles: vec!["wh_reader".into()],
        ..Default::default()
    };
    plane.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        [("wh".to_owned(), wh_rule)].into(),
    )));

    let server = crate::common::TestHttpServer::start(plane).await;
    let base = server.url();

    // Built-in metadata views and unscoped SHOW statements succeed via both /api/v1/query and
    // /api/v1/jobs without failing 403 against the denied default catalog or leaking its name.
    for sql in [
        "SELECT catalog_name FROM system.catalogs ORDER BY catalog_name",
        "SELECT table_catalog, table_name FROM information_schema.tables",
        "SELECT nspname FROM pg_catalog.pg_namespace",
        "SHOW CATALOGS",
        "SHOW SCHEMAS",
        "SHOW TABLES",
        "SHOW VIEWS",
        "SELECT current_database(), current_schema()",
    ] {
        let (q_status, q_body) = request(
            &base,
            "POST",
            "/api/v1/query",
            "tenant-key",
            None,
            Some(json!({"sql": sql, "ephemeral": true})),
        )
        .await;
        assert_eq!(q_status, 200, "/api/v1/query {sql}: {q_body}");
        assert!(
            !q_body.to_string().contains("secret_cat") && !q_body.to_string().contains("secret_ns"),
            "leaked denied default catalog in /api/v1/query {sql}: {q_body}"
        );

        let (j_status, j_body) = request(
            &base,
            "POST",
            "/api/v1/jobs",
            "tenant-key",
            None,
            Some(json!({"sql": sql, "wait_ms": 5000})),
        )
        .await;
        assert_eq!(j_status, 200, "/api/v1/jobs {sql}: {j_body}");
        assert_eq!(j_body["state"], "SUCCEEDED", "/api/v1/jobs {sql}: {j_body}");
    }

    let (_, current) = request(
        &base,
        "POST",
        "/api/v1/query",
        "tenant-key",
        None,
        Some(json!({"sql": "SELECT current_database(), current_schema()", "ephemeral": true})),
    )
    .await;
    assert_eq!(current["rows"], json!([["memory", "default"]]));

    // Explicit access to the denied catalog remains rejected with 403.
    for denied_sql in [
        "SHOW TABLES FROM secret_cat",
        "SELECT * FROM secret_cat.secret_ns.secret_tbl",
    ] {
        let (status, body) = request(
            &base,
            "POST",
            "/api/v1/query",
            "tenant-key",
            None,
            Some(json!({"sql": denied_sql, "ephemeral": true})),
        )
        .await;
        assert_eq!(status, 403, "{denied_sql}: {body}");
    }

    server.stop().await;
}
