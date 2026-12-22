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

use goose_control::ControlError;
use goose_control::http_server::query::*;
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
