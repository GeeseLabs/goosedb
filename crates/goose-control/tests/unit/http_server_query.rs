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

use std::collections::HashMap;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::http_protocol::HttpOut;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_server::query::*;
use goose_control::http_server::route_request_for_test;
use serde_json::Value;
use serde_json::json;

#[test]
fn unified_error_bounds_escaped_utf8_and_preserves_structured_suggestions() {
    let text = "錯\"\\\t".repeat(384);
    let hint = "値\"".repeat(50);
    let err = ControlError::invalid_sql(text.clone()).with_suggestions(vec![hint.clone()]);
    let response = error(&err);
    assert!(response.body.len() < 1024);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let message = body["error"]["message"].as_str().unwrap();
    assert!(!message.is_empty() && text.starts_with(message));
    assert_eq!(body["error"]["suggestions"], json!([hint]));
    assert!(body["error"]["hint"].is_string());
}

#[test]
fn compact_error_emits_conflict_reason_and_preserves_non_retryable_report() {
    let mismatch = ControlError::conflict("Idempotency key already binds a different request");
    let resp = error(&mismatch);
    assert_eq!(resp.status, 409);
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["error"]["code"], "conflict");
    assert_eq!(body["error"]["reason"], "idempotency_mismatch");

    let state = ControlError::conflict("Job inputs belong to another coordinator");
    let resp = error(&state);
    assert_eq!(resp.status, 409);
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["error"]["reason"], "state_id_mismatch");

    let cas = ControlError::cas_conflict("Coordinator lease was taken by a newer coordinator");
    let resp = error(&cas);
    assert_eq!(resp.status, 409);
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["error"]["reason"], "cas_conflict");

    let mut report = goose_ir::ErrorReport::new(
        goose_ir::ErrorCode::Transport,
        "Coordinator restarted before job completed",
    );
    report.retryable = false;
    let interrupted =
        ControlError::transport("Coordinator restarted before job completed").with_report(report);
    let resp = error(&interrupted);
    assert_eq!(resp.status, 503);
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["error"]["code"], "transport");
    assert_eq!(body["error"]["retryable"], false);
    assert_ne!(body["error"]["next_action"], "Retry after a delay.");
}

#[tokio::test]
async fn query_offset_draining_and_budget_sanitization_use_unified_error_paths() {
    let control = ControlPlane::new(Default::default());
    let local = ([127, 0, 0, 1], 8080).into();
    let make_query_req = |offset: Option<&str>| ParsedHttpRequest {
        method: "POST".into(),
        path: "/api/v1/query".into(),
        query: offset
            .map(|value| HashMap::from([("offset".into(), value.into())]))
            .unwrap_or_default(),
        headers: HashMap::from([
            ("host".into(), "127.0.0.1:8080".into()),
            ("content-type".into(), "application/json".into()),
        ]),
        body: br#"{"sql":"SELECT 1"}"#.to_vec(),
        keep_alive: false,
        http_11: true,
    };
    let resp = route_request_for_test(make_query_req(Some("not-a-number")), local, &control).await;
    assert_eq!(resp.status, 400);
    assert!(resp.body.len() < 1024);
    let payload: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(payload["error"]["code"], "invalid_request");
    assert_eq!(payload["error"]["message"], "Invalid offset");

    control.begin_drain();
    let draining = route_request_for_test(make_query_req(None), local, &control).await;
    assert_eq!(draining.status, 503);
    assert!(draining.body.len() < 1024);
    let payload: Value = serde_json::from_slice(&draining.body).unwrap();
    assert_eq!(payload["error"]["code"], "transport");
    assert_eq!(payload["error"]["message"], "Coordinator is draining");

    // Cause frames are sanitized via the same path as top-level messages: URI credentials,
    // Rust source locations, and local filesystem ENOSPC messages are all scrubbed.
    let mut report = goose_ir::ErrorReport::new(
        goose_ir::ErrorCode::Internal,
        "top-level failure at crates/goose-control/src/http_server/router.rs:42:9",
    );
    report.causes.push(goose_ir::ErrorFrame {
        code: goose_ir::ErrorCode::Transport,
        message: "GET s3://ak:supersecret@bucket/key failed at crates/goose-io/src/s3.rs:19:3"
            .into(),
        location: None,
    });
    report.causes.push(goose_ir::ErrorFrame {
        code: goose_ir::ErrorCode::Internal,
        message: "Cannot access '/var/private/spill': no space left on device".into(),
        location: None,
    });
    let err = ControlError::internal(report.message.clone()).with_report(report);
    let normal = HttpOut::error(&err);
    let body: Value = serde_json::from_slice(&normal.body).unwrap();
    let causes = body["error"]["detail"]["causes"].as_array().unwrap();
    let first_cause = causes[0]["message"].as_str().unwrap();
    assert!(!first_cause.contains("supersecret"), "{first_cause}");
    assert!(!first_cause.contains(".rs:"), "{first_cause}");
    assert_eq!(
        causes[1]["message"],
        "Server filesystem out of space (ENOSPC)"
    );

    // Oversized suggestions + long multi-byte UTF-8 message exercises the fallback binary search
    // that drops `detail` and refits `message` cleanly on UTF-8 char boundaries within 1023 bytes.
    let long = "語\"\\".repeat(200);
    let tight_err = ControlError::invalid_sql(long.clone()).with_suggestions(vec![
        "s".repeat(190),
        "t".repeat(190),
        "u".repeat(190),
        "v".repeat(190),
    ]);
    let tight = error(&tight_err);
    assert!(tight.body.len() <= 1023, "len={}", tight.body.len());
    let tight_json: Value = serde_json::from_slice(&tight.body).unwrap();
    assert!(tight_json["error"].get("detail").is_none());
    let trimmed = tight_json["error"]["message"].as_str().unwrap();
    assert!(!trimmed.is_empty() && long.starts_with(trimmed));
}
