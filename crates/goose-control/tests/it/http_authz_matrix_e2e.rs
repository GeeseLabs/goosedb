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

use std::collections::BTreeSet;
use std::sync::Arc;

use goose_control::BearerToken;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::TableAccess;
use goose_control::TableAuthorizer;
use goose_control::TableResource;
use goose_control::http_request;
use goose_control::http_server::routes_for_test;
use goose_control::jobs::Authenticator;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::auth::generate_dev_token;
use serde_json::Value;

use crate::common::TestHttpServer;

#[tokio::test]
async fn route_scope_allowlist() {
    const READ: &str = "query:read";
    const MAINTAIN: &str = "query:maintain";
    const WRITE: &str = "query:write";
    const ADMIN: &str = "cluster:admin";
    const OVERRIDE: &str = "workspace:override";
    const ORIGIN: &str = "https://console.example";
    let public: &[&str] = &["public"];
    let worker = &["worker"];
    let jobs = &[READ, MAINTAIN, WRITE, ADMIN];
    let select = r#"{"sql":"SELECT 1","wait_ms":5000}"#;
    let drop_table = r#"{"sql":"DROP TABLE IF EXISTS absent_fixture","wait_ms":5000}"#;
    let note = r#"{"content":"SELECT 1"}"#;
    for read_only in [false, true] {
        let mutation = |scope| if read_only { vec![] } else { vec![scope] };
        let write = mutation(WRITE);
        let edit = mutation(ADMIN);
        let save = mutation("notebook:write");
        let mut validate = vec![READ, OVERRIDE];
        validate.extend(mutation(MAINTAIN));
        validate.extend(&write);
        // Allowed requests have an exact handler status. Missing workers, an absent
        // workspace ETag and incomplete worker messages exercise post-auth errors.
        let cases = [
            ("GET", "/", public, 200, ""),
            ("GET", "/", jobs, 200, ""),
            ("GET", "/index.html", public, 200, ""),
            ("GET", "/favicon.ico", public, 204, ""),
            ("GET", "/healthz", public, 200, ""),
            ("GET", "/readyz", public, 200, ""),
            ("OPTIONS", "/api/v1/query", public, 204, ""),
            ("GET", "/metrics", &["metrics:read", ADMIN], 200, ""),
            ("GET", "/api/v1", jobs, 200, ""),
            ("POST", "/api/v1/query", &[READ], 200, select),
            ("POST", "/api/v1/query", &write, 200, drop_table),
            ("POST", "/api/v1/jobs", &[READ], 200, select),
            ("POST", "/api/v1/jobs", &write, 200, drop_table),
            ("GET", "/api/v1/jobs", jobs, 200, ""),
            ("GET", "/api/v1/jobs/{}", jobs, 200, ""),
            ("GET", "/api/v1/jobs/{}/profile", jobs, 200, ""),
            ("GET", "/api/v1/jobs/{}/results", jobs, 200, ""),
            ("DELETE", "/api/v1/jobs/{}", jobs, 200, ""),
            ("POST", "/api/v1/uploads?format=csv", &write, 201, "id\n1\n"),
            ("DELETE", "/api/v1/uploads/{}", &write, 204, ""),
            ("POST", "/api/v1/workspaces/validate", &validate, 200, "{}"),
            ("GET", "/api/v1/workspace", &[ADMIN], 200, ""),
            ("PUT", "/api/v1/workspace", &edit, 409, note),
            ("GET", "/api/v1/tables", &[READ], 200, ""),
            ("GET", "/api/v1/tables/{}", &[READ], 200, ""),
            ("GET", "/api/v1/local-files", &[READ], 200, ""),
            ("GET", "/api/v1/notebooks", &["notebook:read"], 200, ""),
            ("GET", "/api/v1/notebooks/", &["notebook:read"], 200, ""),
            (
                "POST",
                "/api/v1/notebooks/check-versions",
                &["notebook:read"],
                200,
                "{}",
            ),
            ("GET", "/api/v1/notebooks/{}", &["notebook:read"], 200, ""),
            ("PUT", "/api/v1/notebooks/{}", &save, 200, note),
            ("DELETE", "/api/v1/notebooks/{}", &save, 200, ""),
            ("GET", "/api/v1/cluster", &[ADMIN], 200, ""),
            ("POST", "/api/v1/cluster/reload", &[ADMIN], 409, ""),
            ("GET", "/api/v1/workers/{}", &[ADMIN], 404, ""),
            (
                "PATCH",
                "/api/v1/workers/{}",
                &[ADMIN],
                404,
                r#"{"state":"draining"}"#,
            ),
            ("GET", "/api/v1/internal/worker/channel", worker, 400, ""),
            ("GET", "/api/v1/internal/worker/bootstrap", worker, 200, ""),
            (
                "POST",
                "/api/v1/internal/worker/register",
                worker,
                400,
                "{}",
            ),
            (
                "POST",
                "/api/v1/internal/worker/heartbeat",
                worker,
                400,
                "{}",
            ),
            (
                "POST",
                "/api/v1/internal/worker/{}/drain",
                worker,
                404,
                "{}",
            ),
            (
                "POST",
                "/api/v1/internal/worker/{}/undrain",
                worker,
                404,
                "{}",
            ),
            ("GET", "/api/v1/nonexistent", &[], 404, ""),
        ];
        let covered: BTreeSet<_> = cases
            .iter()
            .filter(|(method, path, ..)| *method != "OPTIONS" && *path != "/api/v1/nonexistent")
            .map(|&(method, path, ..)| (method, path.split('?').next().unwrap()))
            .collect();
        assert_eq!(covered.len(), routes_for_test().count());
        assert_eq!(covered, routes_for_test().collect());

        // All scopes use the same subject so ownership cannot mask the scope check.
        let mut tokens = StaticTokens::default();
        let cluster = generate_dev_token().unwrap();
        // Even an accidentally duplicated worker key must never grant client access.
        tokens.add(&cluster, Principal::operator()).unwrap();
        let mut callers = vec![
            ("anonymous".to_owned(), None),
            ("worker".to_owned(), Some(cluster.clone())),
        ];
        for scope in Principal::operator()
            .scopes
            .into_iter()
            .chain([String::new()])
        {
            let mut principal = Principal::operator();
            principal.scopes.clear();
            if !scope.is_empty() {
                principal.scopes.insert(scope.clone());
            }
            let key = generate_dev_token().unwrap();
            tokens.add(&key, principal).unwrap();
            callers.push((scope, Some(key)));
        }
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("Goosefile.toml");
        std::fs::write(&workspace, "# workspace\n").unwrap();
        std::fs::write(dir.path().join("test.goose.sql"), "SELECT 1").unwrap();
        let options = JobOptions {
            read_only,
            authenticator: Some(Authenticator::Static(tokens)),
            cluster_auth: BearerToken::new(cluster).unwrap().into(),
            scratch_dir: Some(dir.path().join("scratch")),
            notebooks_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let control = ControlPlane::new(goose_control::ControlPlaneConfig {
            cors_allow_origins: vec![ORIGIN.into()],
            ..Default::default()
        })
        .with_job_store(Arc::new(MemoryJobStore::new(16)), options)
        .unwrap()
        .with_workspace_file(workspace, None);
        let server = TestHttpServer::start(control).await;
        let mut job = String::new();
        let mut upload = "missing".to_owned();
        for (method, pattern, allow, status, body) in cases {
            let id = if pattern.starts_with("/api/v1/jobs/") {
                job.as_str()
            } else if pattern.starts_with("/api/v1/uploads/") {
                &upload
            } else if pattern.starts_with("/api/v1/notebooks/") {
                "test.goose.sql"
            } else if pattern.starts_with("/api/v1/tables/") {
                "sample.tpch.region"
            } else {
                "missing"
            };
            let path = pattern.replace("{}", id);
            for (scope, key) in &callers {
                let expected = if allow == public || allow.contains(&scope.as_str()) {
                    status
                } else if key.is_none() || scope == "worker" || allow == worker {
                    401
                } else if path == "/api/v1/nonexistent" {
                    404
                } else {
                    403
                };
                let accept = if allow == public {
                    "text/html"
                } else {
                    "application/json"
                };
                let mut headers = vec![("Accept", accept)];
                if method == "OPTIONS" {
                    headers.push(("Origin", ORIGIN));
                }
                let auth;
                if let Some(key) = key {
                    auth = format!("Bearer {key}");
                    headers.push(("Authorization", &auth));
                }
                let response = http_request(
                    method,
                    &format!("{}{path}", server.url()),
                    (!body.is_empty()).then_some(body.as_bytes()),
                    &headers,
                )
                .await
                .unwrap();
                assert_eq!(
                    response.status, expected,
                    "{method} {path} {body} {scope:?} read_only={read_only}"
                );
                if expected == 404 {
                    let error: Value = serde_json::from_slice(&response.body).unwrap();
                    assert_eq!(
                        error["error"]["message"]
                            .as_str()
                            .unwrap()
                            .starts_with("Route not found"),
                        path == "/api/v1/nonexistent",
                        "{method} {path}"
                    );
                }
                if path == "/api/v1/jobs" && body == select && scope == READ {
                    job = serde_json::from_slice::<Value>(&response.body).unwrap()["job_id"]
                        .as_str()
                        .unwrap()
                        .into();
                }
                if expected == 201 {
                    upload = serde_json::from_slice::<Value>(&response.body).unwrap()["upload_id"]
                        .as_str()
                        .unwrap()
                        .into();
                }
            }
        }
        let mut files = std::fs::read_dir(dir.path().join("scratch/uploads")).unwrap();
        assert!(files.all(|entry| entry.unwrap().file_name() == ".owner.lock"));
        server.stop().await;
    }
}

#[tokio::test]
async fn metadata_permission_does_not_grant_sampling() {
    struct MetadataOnly;
    impl TableAuthorizer for MetadataOnly {
        fn authorize(
            &self,
            _: &Principal,
            access: TableAccess,
            resource: &TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            if access == TableAccess::Select && resource.mount_alias == Some("sample") {
                exn::bail!(ControlError::access_denied("Metadata only"));
            }
            Ok(())
        }
    }
    let control =
        ControlPlane::new(Default::default()).with_table_authorizer(Arc::new(MetadataOnly));
    let server = TestHttpServer::start(control).await;
    let table = format!("{}/api/v1/tables/telemetry.events", server.url());
    let description = http_request("GET", &table, None, &[]).await.unwrap();
    assert_eq!(description.status, 200);
    let metadata: Value = serde_json::from_slice(&description.body).unwrap();
    let columns = metadata["columns"].as_array().unwrap();
    assert!(columns.iter().any(|c| c["data_type"] == "VARIANT"));
    assert!(columns.iter().all(|c| c.get("observed_paths").is_none()));
    let sample = http_request("GET", &format!("{table}/sample"), None, &[])
        .await
        .unwrap();
    assert_eq!(sample.status, 404);
    let query = http_request(
        "POST",
        &format!("{}/api/v1/query", server.url()),
        Some(br#"{"sql":"SELECT * FROM sample.telemetry.events LIMIT 5"}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(query.status, 403);
    server.stop().await;
}
