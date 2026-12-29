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

//! Wide-table NDJSON schema framing and content-hashed upload idempotency contracts.

use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpResponse;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use serde_json::Value;
use serde_json::json;

use crate::common::TestHttpServer;

async fn request(url: &str, body: Option<&Value>, headers: &[(&str, &str)]) -> HttpResponse {
    let method = if body.is_some() { "POST" } else { "GET" };
    let body = body.map(|v| serde_json::to_vec(v).unwrap());
    http_request(method, url, body.as_deref(), headers)
        .await
        .unwrap()
}

fn json_body(response: &HttpResponse) -> Value {
    serde_json::from_slice(&response.body).unwrap()
}

#[tokio::test]
async fn ndjson_carries_the_schema_in_a_header_or_in_its_first_line() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let wide: Vec<String> = (0..500)
        .map(|i| format!("{i} AS \"c{i}_{}\"", "w".repeat(130)))
        .collect();
    let wide = wide.join(", ");
    // 180 columns (~25 KiB schema): sits between Node/undici's 16 KiB header ceiling and 64 KiB.
    let medium: Vec<String> = (0..180)
        .map(|i| format!("{i} AS \"m{i}_{}\"", "m".repeat(100)))
        .collect();
    let medium = medium.join(", ");
    for (columns, columns_sql) in [(500, wide.as_str()), (180, medium.as_str()), (1, "0 AS c")] {
        for filter in ["true", "false"] {
            for mode in ["stream", "materialized"] {
                let mut body = json!({
                    "sql": format!("SELECT {columns_sql} FROM (SELECT 1) t WHERE {filter}"),
                });
                if mode == "stream" {
                    body["result_mode"] = json!(mode);
                } else {
                    body["wait_ms"] = json!(20_000);
                }
                let job = request(&format!("{base}/api/v1/jobs"), Some(&body), &[]).await;
                let job = json_body(&job);
                let id = job["job_id"].as_str().unwrap_or_else(|| panic!("{job}"));
                let url = format!("{base}/api/v1/jobs/{id}/results?wait_ms=20000");
                let accept = [
                    ("Accept", "application/x-ndjson"),
                    ("X-Goose-Schema-Framing", "first-line"),
                ];
                let response = request(&url, None, &accept).await;
                let case = format!("{columns} columns, {filter}, {mode}");
                assert_eq!(response.status, 200, "{case}");
                let vary = response
                    .headers
                    .get("vary")
                    .map(String::as_str)
                    .unwrap_or("");
                assert!(
                    vary.split(',')
                        .any(|t| t.trim().eq_ignore_ascii_case("x-goose-schema-framing")),
                    "{case}: expected Vary to include X-Goose-Schema-Framing, got {vary:?}"
                );
                let text = String::from_utf8(response.body).unwrap();
                let mut lines = text
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap());
                let framing = response.headers.get("x-goose-schema-framing");
                let header = response.headers.get("x-goose-schema");
                let schema = if columns == 1 {
                    assert_eq!(framing, None, "{case}");
                    serde_json::from_str(header.expect("a small schema fits the header")).unwrap()
                } else {
                    assert_eq!(framing.map(String::as_str), Some("first-line"), "{case}");
                    assert_eq!(header, None, "{case}");
                    lines.next().unwrap()["__goose_schema__"].take()
                };
                assert_eq!(schema.as_array().unwrap().len(), columns, "{case}");
                assert!(schema[0]["data_type"].is_string(), "{case}");
                assert_eq!(lines.count(), usize::from(filter == "true"), "{case}");
            }
        }
    }
    // Un-negotiated clients keep the 64 KiB header cap for medium schemas and never receive a
    // surprise schema line in the NDJSON body when a schema exceeds 64 KiB.
    for (columns_sql, expect_header) in [(wide.as_str(), false), (medium.as_str(), true)] {
        for mode in ["stream", "materialized"] {
            let mut body = json!({
                "sql": format!("SELECT {columns_sql} FROM (SELECT 1) t WHERE false"),
            });
            if mode == "stream" {
                body["result_mode"] = json!(mode);
            } else {
                body["wait_ms"] = json!(20_000);
            }
            let job = json_body(&request(&format!("{base}/api/v1/jobs"), Some(&body), &[]).await);
            let id = job["job_id"].as_str().unwrap();
            let url = format!("{base}/api/v1/jobs/{id}/results?wait_ms=20000");
            let response = request(&url, None, &[("Accept", "application/x-ndjson")]).await;
            assert_eq!(response.status, 200, "legacy {mode}");
            let vary = response
                .headers
                .get("vary")
                .map(String::as_str)
                .unwrap_or("");
            assert!(
                vary.split(',')
                    .any(|t| t.trim().eq_ignore_ascii_case("x-goose-schema-framing")),
                "legacy {mode}: expected Vary to include X-Goose-Schema-Framing, got {vary:?}"
            );
            assert_eq!(response.headers.get("x-goose-schema-framing"), None);
            assert_eq!(
                response.headers.contains_key("x-goose-schema"),
                expect_header,
                "legacy {mode} expect_header={expect_header}"
            );
            assert!(
                response.body.is_empty(),
                "legacy client got phantom rows: {}",
                String::from_utf8_lossy(&response.body)
            );
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn a_retry_with_a_new_upload_of_the_same_content_is_the_same_request() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let submit = async |format: &str, content: &[u8], key_val: &str| {
        let upload = http_request(
            "POST",
            &format!("{base}/api/v1/uploads?format={format}"),
            Some(content),
            &[],
        )
        .await
        .unwrap();
        let id = json_body(&upload)["upload_id"].as_str().unwrap().to_owned();
        let body = json!({
            "sql": "SELECT * FROM t",
            "inputs": {"t": format!("upload:{id}")},
            "wait_ms": 5000,
        });
        let key = [("Idempotency-Key", key_val)];
        let response = request(&format!("{base}/api/v1/jobs"), Some(&body), &key).await;
        (id, response.status, json_body(&response))
    };
    let (first_upload, _, first) = submit("csv", b"v\n1\n2\n", "load-1").await;
    assert_eq!(first["state"], "SUCCEEDED", "{first}");
    let (second_upload, _, second) = submit("csv", b"v\n1\n2\n", "load-1").await;
    assert_ne!(first_upload, second_upload);
    assert_eq!(first["job_id"], second["job_id"], "{second}");
    let (_, status, conflict) = submit("csv", b"v\n1\n3\n", "load-1").await;
    assert_eq!(status, 409, "{conflict}");

    // Identical bytes under a different upload format must conflict rather than replay.
    let (_, _, csv_first) = submit("csv", b"a\tb\n1\t2\n", "fmt-1").await;
    assert_eq!(csv_first["state"], "SUCCEEDED", "{csv_first}");
    let (_, fmt_status, fmt_conflict) = submit("tsv", b"a\tb\n1\t2\n", "fmt-1").await;
    assert_eq!(fmt_status, 409, "{fmt_conflict}");

    // Equivalent format aliases (`json`, `ndjson`, and `jsonl`) normalize to the same logical
    // format.
    let (_, _, ndjson_first) = submit("ndjson", b"{\"v\":1}\n", "jsonl-alias").await;
    assert_eq!(ndjson_first["state"], "SUCCEEDED", "{ndjson_first}");
    for alias in ["jsonl", "json"] {
        let (_, status, replay) = submit(alias, b"{\"v\":1}\n", "jsonl-alias").await;
        assert_eq!(status, 200, "{alias}: {replay}");
        assert_eq!(ndjson_first["job_id"], replay["job_id"], "{alias}");
    }
    server.stop().await;
}

#[tokio::test]
async fn released_upload_digest_stays_isolated_across_subjects() {
    let make_principal = |subject: &str| Principal {
        subject: subject.to_owned(),
        tenant: "tenant-a".to_owned(),
        scopes: ["query:read".to_owned(), "query:write".to_owned()]
            .into_iter()
            .collect(),
        ..Principal::operator()
    };
    let mut table = StaticTokens::default();
    table.add("tok-alice", make_principal("alice")).unwrap();
    table.add("tok-bob", make_principal("bob")).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(100)),
            JobOptions {
                authenticator: Some(Authenticator::Static(table)),
                ..Default::default()
            },
        )
        .unwrap();
    let server = TestHttpServer::start(control).await;
    let base = server.url();
    let alice = [("Authorization", "Bearer tok-alice")];

    let upload = http_request(
        "POST",
        &format!("{base}/api/v1/uploads?format=csv"),
        Some(b"v\n1\n2\n"),
        &alice,
    )
    .await
    .unwrap();
    assert_eq!(upload.status, 201);
    let id = json_body(&upload)["upload_id"].as_str().unwrap().to_owned();

    // Delete the staged upload so only the retained digest entry remains.
    let del = http_request(
        "DELETE",
        &format!("{base}/api/v1/uploads/{id}"),
        None,
        &alice,
    )
    .await
    .unwrap();
    assert_eq!(del.status, 204);

    let bob = [("Authorization", "Bearer tok-bob")];
    let bob_upload = http_request(
        "POST",
        &format!("{base}/api/v1/uploads?format=csv"),
        Some(b"v\n1\n2\n"),
        &bob,
    )
    .await
    .unwrap();
    assert_eq!(bob_upload.status, 201);
    let bob_id = json_body(&bob_upload)["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Establish Bob's own keyed job on identical content so a broken subject check would falsely
    // replay this job (200) instead of rejecting Alice's released upload ID (404).
    let bob_first = request(
        &format!("{base}/api/v1/jobs"),
        Some(&json!({
            "sql": "SELECT SUM(v) AS s FROM t",
            "inputs": {"t": format!("upload:{bob_id}")},
            "wait_ms": 5000,
        })),
        &[
            ("Authorization", "Bearer tok-bob"),
            ("Idempotency-Key", "bob-probe"),
        ],
    )
    .await;
    assert_eq!(bob_first.status, 200);
    assert_eq!(json_body(&bob_first)["state"], "SUCCEEDED");

    // Another subject cannot resolve Alice's released upload ID into an idempotency fingerprint.
    let body = json!({
        "sql": "SELECT SUM(v) AS s FROM t",
        "inputs": {"t": format!("upload:{id}")},
        "wait_ms": 5000,
    });
    let headers = [
        ("Authorization", "Bearer tok-bob"),
        ("Idempotency-Key", "bob-probe"),
    ];
    let bob_resp = request(&format!("{base}/api/v1/jobs"), Some(&body), &headers).await;
    assert_eq!(
        bob_resp.status,
        404,
        "{}",
        String::from_utf8_lossy(&bob_resp.body)
    );
    server.stop().await;
}
