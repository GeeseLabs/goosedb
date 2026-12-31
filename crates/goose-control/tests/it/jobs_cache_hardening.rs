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

use std::time::Duration;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::ResultCacheConfig;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_server::route_request_for_test;
use goose_ir::TenantTag;
use goose_lakehouse::workspace::ViewSpec;
use serde_json::json;

#[tokio::test]
async fn workspace_views_and_cached_jobs_are_tenant_scoped() {
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    for (tenant, value, hits) in [
        ("east", 1, 0),
        ("west", 1, 0),
        ("west", 2, 0),
        ("east", 1, 1),
    ] {
        let session = control
            .clone()
            .with_tenant(TenantTag::new(tenant, 1).unwrap());
        let mut request = JobRequest::sql("SELECT id FROM items");
        request.tenant = TenantTag::new("other", 1).unwrap();
        request.workspace.get_or_insert_default().views.insert(
            "items".into(),
            ViewSpec {
                sql: format!("SELECT {value} AS id"),
                description: None,
            },
        );
        let job = control.jobs.submit(session, request).unwrap();
        let done = control
            .jobs
            .wait(&job.job_id, Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(done.state, JobState::Succeeded, "{:?}", done.error);
        assert_eq!(done.tenant_id, tenant);
        assert_eq!(
            control.jobs.page(&done, 0, 1).unwrap(),
            [vec![json!(value)]]
        );
        assert_eq!(control.result_cache_stats().hits, hits);

        for (caller, status) in [(tenant, 200), ("other", 404)] {
            let request = ParsedHttpRequest {
                method: "GET".into(),
                path: format!("/api/v1/jobs/{}/results", job.job_id),
                query: Default::default(),
                headers: [
                    ("host".into(), "localhost".into()),
                    ("accept".into(), "application/json".into()),
                    ("x-goose-tenant".into(), caller.into()),
                ]
                .into(),
                body: Vec::new(),
                keep_alive: false,
                http_11: true,
            };
            let response =
                route_request_for_test(request, ([127, 0, 0, 1], 80).into(), &control).await;
            assert_eq!(response.status, status, "{:?}", response.body);
        }

        // Cross-tenant input binding over a retained job result must also be denied.
        for (caller, status) in [(tenant, 200), ("other", 403)] {
            let request = ParsedHttpRequest {
                method: "POST".into(),
                path: "/api/v1/jobs".into(),
                query: Default::default(),
                headers: [
                    ("host".into(), "localhost".into()),
                    ("content-type".into(), "application/json".into()),
                    ("x-goose-tenant".into(), caller.into()),
                ]
                .into(),
                body: serde_json::to_vec(&json!({
                    "sql": "FROM _result WHERE \"id\" = 1",
                    "inputs": { "_result": job.job_id },
                    "wait_ms": 5000,
                }))
                .unwrap(),
                keep_alive: false,
                http_11: true,
            };
            let response =
                route_request_for_test(request, ([127, 0, 0, 1], 80).into(), &control).await;
            assert_eq!(response.status, status, "{:?}", response.body);
        }
    }
}
