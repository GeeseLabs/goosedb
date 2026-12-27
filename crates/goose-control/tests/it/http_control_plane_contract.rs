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

//! HTTP control-plane orthogonalization and v1.0 contract guardrails:
//! - strict `JobLimits` (`deny_unknown_fields`)
//! - unified `/api/v1/query` and `/api/v1/jobs` submission schema (`dry_run`, `read_only`,
//!   `inputs`, `wait_ms`)
//! - unified structured error envelope across `/query`, `/jobs`, and `JobRecord` with zero `.rs:`
//!   source leaks
//! - typed HTTP parameter objects alongside JSON scalar shorthands
//! - worker registration protocol/engine version verification (HTTP + WebSocket tunnel)
//! - `result_mode: "stream"` (with `"stream_arrow"` alias) and `Idempotency-Key` header
//!   canonicalization

use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ENGINE_VERSION;
use goose_control::WORKER_PROTOCOL_VERSION;
use goose_control::http_post_json;
use goose_control::http_protocol::HttpOut;
use goose_control::http_request;
use goose_control::worker_channel::WorkerChannelClientMsg;
use goose_control::worker_channel::WorkerChannelServerMsg;
use goose_control::worker_channel::ws::WsMessage;
use goose_control::worker_channel::ws::connect_websocket;
use goose_exec::distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_exec::distributed::transport::decode_tunnel_frame;
use goose_exec::distributed::transport::encode_tunnel_frame;
use serde_json::Value;
use serde_json::json;

use crate::common::TestHttpServer;

async fn post_json(url: &str, body: &Value, headers: &[(&str, &str)]) -> (u16, Value) {
    let bytes = serde_json::to_vec(body).unwrap();
    let mut all = vec![("Content-Type", "application/json")];
    all.extend_from_slice(headers);
    let resp = http_request("POST", url, Some(&bytes), &all).await.unwrap();
    let parsed: Value = serde_json::from_slice(&resp.body).unwrap_or_else(|e| {
        panic!(
            "non-JSON body (status {}): {e}: {:?}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        )
    });
    (resp.status, parsed)
}

#[tokio::test]
async fn job_limits_rejects_unknown_fields_on_both_endpoints() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();

    for path in ["/api/v1/jobs", "/api/v1/query"] {
        for bad_limits in [
            json!({ "timeout": 5000 }),
            json!({ "mem_limit": 1024 }),
            json!({ "timeout_ms": 5000, "extra_field": true }),
        ] {
            let (status, body) = post_json(
                &format!("{base}{path}"),
                &json!({ "sql": "SELECT 1", "limits": bad_limits }),
                &[],
            )
            .await;
            assert_eq!(status, 400, "{path} {bad_limits}: {body}");
            assert_eq!(body["error"]["code"], "invalid_request", "{body}");
            assert_eq!(body["error"]["retryable"], false);
            assert!(body["error"]["hint"].is_string());
            assert!(!body.to_string().contains(".rs:"));
        }
    }

    server.stop().await;
}

#[tokio::test]
async fn unified_submission_schema_parity_across_query_and_jobs() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();

    // 1. `/api/v1/jobs` supports `dry_run: true` without creating a job.
    let (status, preview) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT 42 AS answer", "dry_run": true }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["dry_run"], true);
    assert_eq!(preview["read_only"], true);
    assert_eq!(
        preview["schema"],
        json!([{ "name": "answer", "type": "BIGINT" }])
    );
    assert!(preview.get("job_id").is_none());

    // 2. `/api/v1/query` supports `read_only: true` (blocks writes with 403).
    let (status, ro_err) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "CREATE TABLE blocked_ro (x INT)", "read_only": true }),
        &[],
    )
    .await;
    assert_eq!(status, 403, "{ro_err}");
    assert_eq!(ro_err["error"]["code"], "access_denied");

    // 3. `/api/v1/query` supports `inputs` referencing an upstream materialized job, and enforces
    //    coordinator affinity (409) when X-Goose-Coordinator-Id mismatches.
    let (status, upstream) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT 7 AS v UNION ALL SELECT 11 AS v", "wait_ms": 5000 }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{upstream}");
    let upstream_id = upstream["job_id"].as_str().unwrap();

    let (status, wrong_coord) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "SELECT SUM(v) FROM cell_a", "inputs": { "cell_a": upstream_id } }),
        &[("X-Goose-Coordinator-Id", "other-coordinator")],
    )
    .await;
    assert_eq!(status, 409, "{wrong_coord}");
    assert_eq!(wrong_coord["error"]["reason"], "state_id_mismatch");

    let (status, joined) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "SELECT SUM(v) AS total FROM cell_a", "inputs": { "cell_a": upstream_id } }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{joined}");
    assert_eq!(joined["rows"], json!([[18]]));

    // 4. Streaming result_mode is rejected cleanly on `/api/v1/query`.
    for mode in ["stream", "stream_arrow"] {
        let (status, err) = post_json(
            &format!("{base}/api/v1/query"),
            &json!({ "sql": "SELECT 1", "result_mode": mode }),
            &[],
        )
        .await;
        assert_eq!(status, 400, "{mode}: {err}");
        assert_eq!(err["error"]["code"], "invalid_request");
    }

    server.stop().await;
}

#[tokio::test]
async fn unified_error_envelope_matches_across_query_jobs_and_job_record_without_source_paths() {
    // 1. Direct ErrorReport carrying multiple internal `.rs:<line>` locations and long cause chains
    //    must never leak source paths, must preserve user text containing `.rs:<non-digit>`, and
    //    must shed `detail.causes` before ever shrinking `message` under compact `/query` budgets.
    let mut report = goose_ir::ErrorReport::new(
        goose_ir::ErrorCode::Internal,
        "crates/a.rs:10: execution failed at crates/goose-exec/src/engine.rs:412",
    );
    for i in 0..6 {
        report.causes.push(goose_ir::ErrorFrame {
            code: goose_ir::ErrorCode::Internal,
            message: format!(
                "crates/layer_{i}.rs:1{i}: cause {i} {} at crates/goose-sql/src/binder.rs:9{i}:12",
                "x".repeat(160)
            ),
            location: Some(format!("crates/goose-sql/src/binder.rs:9{i}:12")),
        });
    }
    let err = ControlError::internal(
        "crates/a.rs:10: execution failed at crates/goose-exec/src/engine.rs:412",
    )
    .with_report(report);
    let out = HttpOut::error(&err);
    let text = String::from_utf8(out.body).unwrap();
    assert!(!text.contains(".rs:"), "source path leaked: {text}");
    let parsed: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(parsed["error"]["message"], "execution failed");
    assert!(
        parsed["error"]["detail"]["causes"][0]
            .get("location")
            .is_none()
    );

    // Compact `/api/v1/query` budget trims `detail.causes` first so `message` stays intact!
    let compact = goose_control::http_server::query::error(&err);
    assert!(
        compact.body.len() <= 1023,
        "compact error exceeded 1023B: len={}",
        compact.body.len()
    );
    let compact_text = String::from_utf8(compact.body).unwrap();
    assert!(
        !compact_text.contains(".rs:"),
        "source path leaked: {compact_text}"
    );
    let compact_json: Value = serde_json::from_str(&compact_text).unwrap();
    assert_eq!(compact_json["error"]["message"], "execution failed");
    assert_eq!(compact_json["error"]["detail"]["truncated"], true);

    // Non-line-number `.rs:` text from user input must not be falsely scrubbed.
    let user_literal_err = ControlError::invalid_sql("Invalid identifier 'foo.rs:bar'");
    let user_out = HttpOut::error(&user_literal_err);
    let user_json: Value = serde_json::from_slice(&user_out.body).unwrap();
    assert_eq!(
        user_json["error"]["message"],
        "Invalid identifier 'foo.rs:bar'"
    );

    // 2. `/api/v1/query` and `/api/v1/jobs` emit identical structured envelope fields (code,
    //    message, span, hint, suggestions, retryable) for direct 400 submission errors and binder
    //    failures (where `/jobs` records the same envelope on `JobRecord.error_envelope`).
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let (qs_status, qs_body) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "SELETC 1" }),
        &[],
    )
    .await;
    let (js_status, js_body) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELETC 1" }),
        &[],
    )
    .await;
    assert_eq!(qs_status, 400);
    assert_eq!(js_status, 400);
    for field in ["code", "message", "span", "hint", "retryable"] {
        assert_eq!(
            qs_body["error"][field], js_body["error"][field],
            "direct 400 mismatch on '{field}': query={qs_body} jobs={js_body}"
        );
    }

    let bad_sql = "SELECT latncy_ms FROM (SELECT 1 AS latency_ms) t";
    let (q_status, q_body) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": bad_sql }),
        &[],
    )
    .await;
    let (j_status, j_body) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": bad_sql, "wait_ms": 5000 }),
        &[],
    )
    .await;
    assert_eq!(q_status, 400);
    assert_eq!(j_status, 200, "{j_body}");
    assert_eq!(j_body["state"], "FAILED");
    for field in [
        "code",
        "message",
        "span",
        "hint",
        "suggestions",
        "retryable",
    ] {
        assert_eq!(
            q_body["error"][field], j_body["error_envelope"][field],
            "envelope mismatch on '{field}': query={q_body} job={j_body}"
        );
    }
    assert_eq!(q_body["error"]["code"], "invalid_sql");
    assert_eq!(q_body["error"]["span"], json!({ "start": 7, "end": 16 }));
    assert!(
        q_body["error"]["suggestions"][0]
            .as_str()
            .unwrap()
            .ends_with("latency_ms")
    );
    assert!(!q_body.to_string().contains(".rs:"));
    assert!(!j_body.to_string().contains(".rs:"));

    // 3. Failed async JobRecord carries the same unified `error_envelope` without `.rs:` paths.
    let (status, job) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT 1 / 0", "wait_ms": 5000 }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{job}");
    assert_eq!(job["state"], "FAILED");
    assert_eq!(job["error_code"], "division_by_zero");
    assert_eq!(job["error_envelope"]["code"], "division_by_zero");
    assert_eq!(job["error_envelope"]["retryable"], false);
    assert!(job["error_envelope"]["hint"].is_string());
    assert!(job["error_envelope"]["message"].is_string());
    assert!(!job.to_string().contains(".rs:"));

    server.stop().await;
}

#[tokio::test]
async fn decimal_parameters_preserve_json_digits() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let body = br#"{"sql":"SELECT $plain, $fixed, $auto, $big_int, $small_int, $sci","params":{
        "plain":12345678901234567890.1234,
        "fixed":{"type":"DECIMAL(24,4)","value":12345678901234567890.1234},
        "auto":{"type":"DECIMAL","value":-12345678901234567890.123400},
        "big_int":123456789012345678901234,
        "small_int":42,
        "sci":1.5e2
    }}"#;
    let reply = http_request(
        "POST",
        &format!("{}/api/v1/query", server.url()),
        Some(body),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    let response: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.status, 200, "{response}");
    assert_eq!(
        response["rows"][0],
        json!([
            "12345678901234567890.1234",
            "12345678901234567890.1234",
            "-12345678901234567890.123400",
            "123456789012345678901234",
            42,
            150.0
        ])
    );
    server.stop().await;
}

#[tokio::test]
async fn typed_http_parameters_matrix_valid_and_negative() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();

    // Valid matrix: scalar shorthands + all explicit typed objects + typed NULL.
    let sql = "SELECT \
        $scalar_i AS si, \
        $b AS b, \
        $i64 AS i64_v, \
        $u64 AS u64_v, \
        $d AS d_v, \
        $ts AS ts_v, \
        $tstz AS tstz_v, \
        $tstz_lower AS tstz_l, \
        $tstz_off AS tstz_o, \
        $dec AS dec_v, \
        $dec_bare AS dec_b, \
        $dbl AS dbl_v, \
        $bin AS bin_v, \
        $s AS s_v, \
        $null_d AS null_d";
    let params = json!({
        "scalar_i": 42,
        "b": { "type": "BOOLEAN", "value": true },
        "i64": { "type": "INT64", "value": "-9007199254740993" },
        "u64": { "type": "UINT64", "value": "18446744073709551615" },
        "d": { "type": "DATE", "value": "2026-02-28" },
        "ts": { "type": "TIMESTAMP", "value": "2026-02-28t12:34:56.123456" },
        "tstz": { "type": "TIMESTAMPTZ", "value": "2026-02-28T12:34:56Z" },
        "tstz_lower": { "type": "TIMESTAMPTZ", "value": "2026-02-28t12:34:56z" },
        "tstz_off": { "type": "TIMESTAMPTZ", "value": "2026-02-28T20:34:56+0800" },
        "dec": { "type": "DECIMAL(10, 2)", "value": "12345.67" },
        "dec_bare": { "type": "DECIMAL", "value": "-0.005" },
        "dbl": { "type": "DOUBLE", "value": "Infinity" },
        "bin": { "type": "BINARY", "value": "0xdeadbeef" },
        "s": { "type": "STRING", "value": "O'Reilly" },
        "null_d": { "type": "DATE", "value": null }
    });
    let (status, ok_resp) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": sql, "params": params }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{ok_resp}");
    let row = &ok_resp["rows"][0];
    assert_eq!(row[0], 42);
    assert_eq!(row[1], true);
    assert_eq!(row[2], "-9007199254740993");
    assert_eq!(row[3], "18446744073709551615");
    assert_eq!(row[4], "2026-02-28");
    assert_eq!(row[6], row[7]);
    assert_eq!(row[6], row[8]);
    assert_eq!(row[9], "12345.67");
    assert_eq!(row[10], "-0.005");
    assert_eq!(row[11], "Infinity");
    assert_eq!(row[12], "deadbeef");
    assert_eq!(row[13], "O'Reilly");
    assert!(row[14].is_null());

    // Negative matrix: every malformed typed object, unknown type, overflow, bad date/hex, or
    // injection attempt must return HTTP 400.
    let bad_cases = [
        json!({ "type": "UNKNOWN_TYPE", "value": "1" }),
        json!({ "type": "UNKNOWN_TYPE", "value": null }),
        json!({ "type": "DATE" }),
        json!({ "type": "DATE", "value": "2026-01-01", "extra": 1 }),
        json!({ "type": 123, "value": "1" }),
        json!({ "type": "DATE", "value": "2026-02-30" }),
        json!({ "type": "DATE", "value": "+026-01-01" }),
        json!({ "type": "DATE", "value": "2026-01-01'; DROP TABLE t; --" }),
        json!({ "type": "TIME", "value": "25:00:00" }),
        json!({ "type": "TIMESTAMP", "value": "not-a-timestamp" }),
        json!({ "type": "TIMESTAMP", "value": "2026-02-28T12:34:56.1234567890" }),
        json!({ "type": "TIMESTAMPTZ", "value": "2026-01-01T00:00:00" }),
        json!({ "type": "TIMESTAMPTZ", "value": "2026-02-28T12:34:56.1234567890Z" }),
        json!({ "type": "DECIMAL(5, 6)", "value": "1.2" }),
        json!({ "type": "DECIMAL(4, 2)", "value": "123.45" }),
        json!({ "type": "DECIMAL", "value": "1.2'; SELECT 1" }),
        json!({ "type": "INT8", "value": "999" }),
        json!({ "type": "UINT64", "value": "-1" }),
        json!({ "type": "DOUBLE", "value": "not_a_float" }),
        json!({ "type": "DOUBLE", "value": "1e400" }),
        json!({ "type": "FLOAT", "value": "1e50" }),
        json!({ "type": "BINARY", "value": "abc" }),
        json!({ "type": "BINARY", "value": "zz00" }),
        json!({ "type": "BOOLEAN", "value": "maybe" }),
    ];
    for bad in bad_cases {
        let (status, err) = post_json(
            &format!("{base}/api/v1/query"),
            &json!({ "sql": "SELECT $p", "params": { "p": bad } }),
            &[],
        )
        .await;
        assert_eq!(status, 400, "expected 400 for {bad}: {err}");
        assert_eq!(err["error"]["code"], "invalid_request", "{bad}: {err}");
    }

    server.stop().await;
}

#[tokio::test]
async fn worker_registration_enforces_protocol_and_engine_version_over_http_and_tunnel() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();
    let reg_url = format!("{base}/api/v1/internal/worker/register");

    // 1. Missing protocol_version or engine_version -> 400.
    for payload in [
        json!({ "worker_id": "w-missing-all", "rpc_addr": "127.0.0.1:9", "cpu_cores": 1 }),
        json!({
            "worker_id": "w-missing-proto",
            "rpc_addr": "127.0.0.1:9",
            "cpu_cores": 1,
            "engine_version": ENGINE_VERSION
        }),
        json!({
            "worker_id": "w-missing-engine",
            "rpc_addr": "127.0.0.1:9",
            "cpu_cores": 1,
            "protocol_version": WORKER_PROTOCOL_VERSION
        }),
    ] {
        let resp = http_post_json(&reg_url, &payload).await.unwrap();
        assert_eq!(
            resp.status,
            400,
            "payload={payload}: {}",
            String::from_utf8_lossy(&resp.body)
        );
    }

    // 2. Mismatched protocol_version or engine_version -> 409 Conflict with clear message.
    for (payload, expected_needle) in [
        (
            json!({
                "worker_id": "w-bad-proto",
                "rpc_addr": "127.0.0.1:9",
                "cpu_cores": 1,
                "protocol_version": WORKER_PROTOCOL_VERSION + 99,
                "engine_version": ENGINE_VERSION
            }),
            "protocol_version",
        ),
        (
            json!({
                "worker_id": "w-bad-engine",
                "rpc_addr": "127.0.0.1:9",
                "cpu_cores": 1,
                "protocol_version": WORKER_PROTOCOL_VERSION,
                "engine_version": "0.0.0-mismatch"
            }),
            "engine_version",
        ),
    ] {
        let resp = http_post_json(&reg_url, &payload).await.unwrap();
        assert_eq!(resp.status, 409, "{}", String::from_utf8_lossy(&resp.body));
        let body: Value = serde_json::from_slice(&resp.body).unwrap();
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains(expected_needle),
            "{body}"
        );
    }

    // 3. Matching versions succeed for a live worker.
    let mut worker = crate::common::start_local_worker(1);
    let ok = http_post_json(
        &reg_url,
        &json!({
            "worker_id": "w-ok",
            "rpc_addr": worker.addr(),
            "cpu_cores": 1,
            "protocol_version": WORKER_PROTOCOL_VERSION,
            "engine_version": ENGINE_VERSION
        }),
    )
    .await
    .unwrap();
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    worker.stop();

    // 4. WebSocket tunnel Hello rejects mismatched protocol_version and engine_version cleanly.
    let channel_url = format!("{base}/api/v1/internal/worker/channel");
    for (proto, engine, expected_needle) in [
        (
            Some(WORKER_PROTOCOL_VERSION + 7),
            Some(ENGINE_VERSION.to_owned()),
            "protocol_version",
        ),
        (
            Some(WORKER_PROTOCOL_VERSION),
            Some("9.9.9-bad".to_owned()),
            "engine_version",
        ),
        (None, Some(ENGINE_VERSION.to_owned()), "protocol_version"),
    ] {
        let ws = connect_websocket(&channel_url, &[], Duration::from_secs(5))
            .await
            .unwrap();
        let (mut reader, mut writer) = ws.into_split();
        let hello = serde_json::to_vec(&WorkerChannelClientMsg::Hello {
            worker_id: "tunnel-bad".into(),
            instance_id: 1,
            cpu_cores: 1,
            slot_capacity: 2,
            memory_budget_bytes: None,
            direct_tcp_addr: None,
            http_addr: None,
            protocol_version: proto,
            engine_version: engine,
            git_sha: None,
        })
        .unwrap();
        let frame = encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &hello);
        writer.write_binary(&frame).await.unwrap();
        let reply = reader.read_message(64 * 1024).await.unwrap();
        let WsMessage::Binary(raw) = reply else {
            panic!("expected binary error frame, got {reply:?}");
        };
        let (call_id, kind, payload) = decode_tunnel_frame(&raw).unwrap();
        assert_eq!(call_id, 0);
        assert_eq!(kind, TUNNEL_FRAME_CONTROL);
        let msg: WorkerChannelServerMsg = serde_json::from_slice(payload).unwrap();
        match msg {
            WorkerChannelServerMsg::Error { message } => {
                assert!(message.contains(expected_needle), "{message}");
            }
            other => panic!("expected Error frame, got {other:?}"),
        }
    }

    server.stop().await;
}

#[tokio::test]
async fn stream_result_mode_and_idempotency_key_header_canonicalization() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();

    // 1. Canonical `result_mode: "stream"` streams NDJSON via Accept negotiation.
    let (status, job) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT 10 AS x UNION ALL SELECT 20 AS x", "result_mode": "stream" }),
        &[("Idempotency-Key", "stream-key-1")],
    )
    .await;
    assert!(status == 200 || status == 202, "{job}");
    let id = job["job_id"].as_str().unwrap();

    // Replay with body alias `idempotency_key` + `"stream_arrow"` alias hits the SAME job
    // because `"stream"` and `"stream_arrow"` normalize identically.
    let (replay_status, replay_job) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({
            "sql": "SELECT 10 AS x UNION ALL SELECT 20 AS x",
            "result_mode": "stream_arrow",
            "idempotency_key": "stream-key-1"
        }),
        &[],
    )
    .await;
    assert!(replay_status == 200 || replay_status == 202, "{replay_job}");
    assert_eq!(replay_job["job_id"], id);

    // Fetch live stream negotiated as NDJSON via Accept header.
    let stream_resp = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=5000"),
        None,
        &[("Accept", "application/x-ndjson")],
    )
    .await
    .unwrap();
    assert_eq!(stream_resp.status, 200);
    let schema_header = stream_resp
        .headers
        .get("x-goose-schema")
        .expect("live NDJSON response must include X-Goose-Schema");
    let schema_json: Value =
        serde_json::from_str(schema_header).expect("valid X-Goose-Schema JSON");
    assert_eq!(schema_json[0]["name"], "x");
    assert_eq!(schema_json[0]["data_type"], "BIGINT");
    let lines: Vec<Value> = String::from_utf8(stream_resp.body)
        .unwrap()
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines, vec![json!({ "x": 10 }), json!({ "x": 20 })]);

    // Multi-statement rejection preserves exact `stream_arrow` message for legacy clients while
    // returning the canonical `stream result_mode` message for `result_mode: "stream"`.
    for (mode, expected_msg) in [
        (
            "stream",
            "stream result_mode requires a single read-only statement",
        ),
        (
            "stream_arrow",
            "stream_arrow requires a single read-only statement",
        ),
    ] {
        let (bad_s, bad_err) = post_json(
            &format!("{base}/api/v1/jobs"),
            &json!({ "sql": "SELECT 1; SELECT 2", "result_mode": mode }),
            &[],
        )
        .await;
        assert_eq!(bad_s, 400, "{mode}: {bad_err}");
        assert_eq!(bad_err["error"]["message"], expected_msg);
    }

    // 2. Idempotency-Key header + body conflict returns 400 on both `/jobs` and `/query`.
    for path in ["/api/v1/jobs", "/api/v1/query"] {
        let (status, err) = post_json(
            &format!("{base}{path}"),
            &json!({ "sql": "SELECT 1", "idempotency_key": "body-key" }),
            &[("Idempotency-Key", "header-key")],
        )
        .await;
        assert_eq!(status, 400, "{path}: {err}");
        assert_eq!(err["error"]["code"], "invalid_request");

        let (empty_status, empty_err) = post_json(
            &format!("{base}{path}"),
            &json!({ "sql": "SELECT 1" }),
            &[("Idempotency-Key", "   ")],
        )
        .await;
        assert_eq!(empty_status, 400, "{path}: {empty_err}");
    }

    // 3. `/api/v1/query` accepts both `Idempotency-Key` header and body `idempotency_key` alias.
    let (s1, r1) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "SELECT 99 AS n" }),
        &[("Idempotency-Key", "query-idem-1")],
    )
    .await;
    assert_eq!(s1, 200, "{r1}");
    let (s2, r2) = post_json(
        &format!("{base}/api/v1/query"),
        &json!({ "sql": "SELECT 99 AS n", "idempotency_key": "query-idem-1" }),
        &[],
    )
    .await;
    assert_eq!(s2, 200, "{r2}");
    assert_eq!(r1["job_id"], r2["job_id"]);

    server.stop().await;
}

#[tokio::test]
async fn worker_undrain_and_git_sha_exposure_contract() {
    let control = ControlPlane::new(Default::default());
    let server = TestHttpServer::start(control.clone()).await;
    let base = server.url();
    let reg_url = format!("{base}/api/v1/internal/worker/register");

    // 1. Register direct worker with mismatched git_sha -> allowed (200) alongside mixed-build
    //    warn.
    let mut worker_mixed = crate::common::start_local_worker(1);
    let ok_mixed = http_post_json(
        &reg_url,
        &json!({
            "worker_id": "w-mixed-sha",
            "rpc_addr": worker_mixed.addr(),
            "cpu_cores": 2,
            "protocol_version": WORKER_PROTOCOL_VERSION,
            "engine_version": ENGINE_VERSION,
            "git_sha": "deadbeef1234"
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        ok_mixed.status,
        200,
        "{}",
        String::from_utf8_lossy(&ok_mixed.body)
    );

    // 2. Register legacy worker omitting git_sha -> allowed (backward compatible).
    let mut worker_legacy = crate::common::start_local_worker(1);
    let ok_legacy = http_post_json(
        &reg_url,
        &json!({
            "worker_id": "w-legacy-no-sha",
            "rpc_addr": worker_legacy.addr(),
            "cpu_cores": 1,
            "protocol_version": WORKER_PROTOCOL_VERSION,
            "engine_version": ENGINE_VERSION
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        ok_legacy.status,
        200,
        "{}",
        String::from_utf8_lossy(&ok_legacy.body)
    );

    // 3. Register tunnel worker with mismatched git_sha -> allowed (Registered).
    let channel_url = format!("{base}/api/v1/internal/worker/channel");
    let ws = connect_websocket(&channel_url, &[], Duration::from_secs(5))
        .await
        .unwrap();
    let (mut reader, mut writer) = ws.into_split();
    let hello = serde_json::to_vec(&WorkerChannelClientMsg::Hello {
        worker_id: "w-tunnel-sha".into(),
        instance_id: 42,
        cpu_cores: 1,
        slot_capacity: 2,
        memory_budget_bytes: None,
        direct_tcp_addr: None,
        http_addr: None,
        protocol_version: Some(WORKER_PROTOCOL_VERSION),
        engine_version: Some(ENGINE_VERSION.to_owned()),
        git_sha: Some("cafebabe9999".to_owned()),
    })
    .unwrap();
    writer
        .write_binary(&encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &hello))
        .await
        .unwrap();
    let reply = reader.read_message(64 * 1024).await.unwrap();
    let WsMessage::Binary(raw) = reply else {
        panic!("expected Registered frame, got {reply:?}");
    };
    let (_, _, payload) = decode_tunnel_frame(&raw).unwrap();
    let msg: WorkerChannelServerMsg = serde_json::from_slice(payload).unwrap();
    assert!(
        matches!(msg, WorkerChannelServerMsg::Registered { .. }),
        "expected Registered, got {msg:?}"
    );

    // 4. Verify `/api/v1/cluster` exposes engine_version, git_sha, protocol_version at top-level
    //    and per worker, while `/healthz` keeps its minimal probe contract.
    let cluster_resp = http_request("GET", &format!("{base}/api/v1/cluster"), None, &[])
        .await
        .unwrap();
    assert_eq!(cluster_resp.status, 200);
    let cluster: Value = serde_json::from_slice(&cluster_resp.body).unwrap();
    assert_eq!(cluster["engine_version"], ENGINE_VERSION);
    assert_eq!(cluster["git_sha"], goose_control::GIT_SHA);
    assert_eq!(cluster["protocol_version"], WORKER_PROTOCOL_VERSION);

    let workers = cluster["workers"].as_array().unwrap();
    let w_mixed = workers
        .iter()
        .find(|w| w["worker_id"] == "w-mixed-sha")
        .unwrap();
    assert_eq!(w_mixed["engine_version"], ENGINE_VERSION);
    assert_eq!(w_mixed["git_sha"], "deadbeef1234");
    assert_eq!(w_mixed["protocol_version"], WORKER_PROTOCOL_VERSION);

    let w_legacy = workers
        .iter()
        .find(|w| w["worker_id"] == "w-legacy-no-sha")
        .unwrap();
    assert_eq!(w_legacy["engine_version"], ENGINE_VERSION);
    assert!(w_legacy.get("git_sha").is_none());
    assert_eq!(w_legacy["protocol_version"], WORKER_PROTOCOL_VERSION);

    let w_tunnel = workers
        .iter()
        .find(|w| w["worker_id"] == "w-tunnel-sha")
        .unwrap();
    assert_eq!(w_tunnel["git_sha"], "cafebabe9999");

    let health_resp = http_request("GET", &format!("{base}/healthz"), None, &[])
        .await
        .unwrap();
    assert_eq!(health_resp.status, 200);
    let health: Value = serde_json::from_slice(&health_resp.body).unwrap();
    assert_eq!(health, json!({"status": "ok", "draining": false}));

    // 5. Internal drain -> undrain -> idempotent undrain -> 404 unknown.
    let drain = http_post_json(
        &format!("{base}/api/v1/internal/worker/w-mixed-sha/drain"),
        &json!({}),
    )
    .await
    .unwrap();
    assert_eq!(drain.status, 200);
    let drain_body: Value = serde_json::from_slice(&drain.body).unwrap();
    assert_eq!(drain_body["state"], "Draining");

    let undrain = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/w-mixed-sha/undrain"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        undrain.status,
        200,
        "{}",
        String::from_utf8_lossy(&undrain.body)
    );
    let undrain_body: Value = serde_json::from_slice(&undrain.body).unwrap();
    assert_eq!(undrain_body["state"], "Healthy");

    // Idempotent repeat undrain on already-Healthy worker -> 200.
    let undrain_again = http_post_json(
        &format!("{base}/api/v1/internal/worker/w-mixed-sha/undrain"),
        &json!({}),
    )
    .await
    .unwrap();
    assert_eq!(undrain_again.status, 200);
    let undrain_again_body: Value = serde_json::from_slice(&undrain_again.body).unwrap();
    assert_eq!(undrain_again_body["state"], "Healthy");

    // Unknown worker -> 404.
    let missing = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/does-not-exist/undrain"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(missing.status, 404);

    // 6. PATCH /api/v1/workers/{id} supports both draining and healthy (and rejects invalid
    //    states).
    let patch_drain = http_request(
        "PATCH",
        &format!("{base}/api/v1/workers/w-mixed-sha"),
        Some(br#"{"state":"draining"}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(patch_drain.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&patch_drain.body).unwrap()["state"],
        "Draining"
    );

    let patch_undrain = http_request(
        "PATCH",
        &format!("{base}/api/v1/workers/w-mixed-sha"),
        Some(br#"{"state":"healthy"}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(patch_undrain.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&patch_undrain.body).unwrap()["state"],
        "Healthy"
    );

    let patch_bad = http_request(
        "PATCH",
        &format!("{base}/api/v1/workers/w-mixed-sha"),
        Some(br#"{"state":"offline"}"#),
        &[("Content-Type", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(patch_bad.status, 400);

    // 7. Disconnected/offline tunnel worker cannot be undrained -> 409 Conflict.
    drop(writer);
    drop(reader);
    let mut went_offline = false;
    for _ in 0..30 {
        let snap = control.cluster.list_workers();
        if snap.iter().any(|w| {
            w.worker_id == "w-tunnel-sha" && w.state == goose_control::WorkerLifecycleState::Offline
        }) {
            went_offline = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(went_offline, "tunnel worker should become Offline on close");
    let undrain_offline = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/w-tunnel-sha/undrain"),
        None,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        undrain_offline.status,
        409,
        "{}",
        String::from_utf8_lossy(&undrain_offline.body)
    );

    worker_mixed.stop();
    worker_legacy.stop();
    server.stop().await;
}

#[tokio::test]
async fn worker_undrain_requires_cluster_auth_when_configured() {
    let opts = goose_control::JobOptions {
        auth: Some(goose_control::BearerToken::new("client-secret-token".to_string()).unwrap()),
        cluster_auth: goose_control::ClusterTokens::from(
            goose_control::BearerToken::new("cluster-secret-token".to_string()).unwrap(),
        ),
        ..Default::default()
    };
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            std::sync::Arc::new(goose_control::MemoryJobStore::new(16)),
            opts,
        )
        .unwrap();
    let server = TestHttpServer::start(control).await;
    let base = server.url();

    let mut worker = goose_exec::distributed::WorkerNode::start_with_storage_and_token(
        "127.0.0.1:0",
        goose_exec::ExecutionConfig::default().with_num_drivers(1),
        goose_io::io_storage_provider(),
        Some(goose_exec::distributed::transport::RpcAuthToken::new(
            "cluster-secret-token",
        )),
    )
    .unwrap();
    let reg = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/register"),
        Some(
            &serde_json::to_vec(&json!({
                "worker_id": "w-auth",
                "rpc_addr": worker.addr(),
                "cpu_cores": 1,
                "protocol_version": WORKER_PROTOCOL_VERSION,
                "engine_version": ENGINE_VERSION,
                "git_sha": goose_control::GIT_SHA
            }))
            .unwrap(),
        ),
        &[
            ("Authorization", "Bearer cluster-secret-token"),
            ("Content-Type", "application/json"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(reg.status, 200);

    // Unauthenticated & client-token undrain on internal endpoint -> 401.
    for headers in [
        &[][..],
        &[("Authorization", "Bearer wrong-token")][..],
        &[("Authorization", "Bearer client-secret-token")][..],
    ] {
        let resp = http_request(
            "POST",
            &format!("{base}/api/v1/internal/worker/w-auth/undrain"),
            None,
            headers,
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 401);
    }

    // Valid cluster token succeeds on internal drain & undrain.
    let drain = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/w-auth/drain"),
        None,
        &[("Authorization", "Bearer cluster-secret-token")],
    )
    .await
    .unwrap();
    assert_eq!(drain.status, 200);

    let undrain = http_request(
        "POST",
        &format!("{base}/api/v1/internal/worker/w-auth/undrain"),
        None,
        &[("Authorization", "Bearer cluster-secret-token")],
    )
    .await
    .unwrap();
    assert_eq!(undrain.status, 200);

    worker.stop();
    server.stop().await;
}

#[tokio::test]
async fn retired_specialized_routes_return_404_while_get_results_remains_intact() {
    let server = TestHttpServer::start(ControlPlane::new(Default::default())).await;
    let base = server.url();

    // 1. Discovery manifest omits retired `/sample` and `/functions` endpoints.
    let manifest_resp = http_request("GET", &format!("{base}/api/v1"), None, &[])
        .await
        .unwrap();
    assert_eq!(manifest_resp.status, 200);
    let manifest: Value = serde_json::from_slice(&manifest_resp.body).unwrap();
    let endpoints = manifest["endpoints"].as_object().unwrap();
    assert!(endpoints.contains_key("query"));
    assert!(endpoints.contains_key("jobs"));
    assert!(endpoints.contains_key("tables"));
    assert!(endpoints.contains_key("describe"));
    assert!(!endpoints.contains_key("sample"));
    assert!(!endpoints.contains_key("functions"));

    // 2. Submit a job so we have a valid job_id for result route checks.
    let (status, job) = post_json(
        &format!("{base}/api/v1/jobs"),
        &json!({ "sql": "SELECT 1 AS id, 'ok' AS tag", "wait_ms": 5000 }),
        &[],
    )
    .await;
    assert_eq!(status, 200, "{job}");
    let job_id = job["job_id"].as_str().unwrap();

    // 3. GET /api/v1/jobs/{id}/results stays intact.
    let get_results = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/results?offset=0&limit=10"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    assert_eq!(get_results.status, 200);
    let page: Value = serde_json::from_slice(&get_results.body).unwrap();
    assert_eq!(page["rows"], json!([[1, "ok"]]));

    // 4. All 4 retired specialized routes return HTTP 404 with unified `not_found` envelope.
    for (method, path, body) in [
        (
            "GET",
            "/api/v1/tables/sample.tpch.region/sample".to_owned(),
            None,
        ),
        ("GET", "/api/v1/functions".to_owned(), None),
        (
            "POST",
            format!("/api/v1/jobs/{job_id}/results"),
            Some(b"{}".as_slice()),
        ),
        (
            "POST",
            format!("/api/v1/jobs/{job_id}/column-stats"),
            Some(b"{}".as_slice()),
        ),
    ] {
        let headers = if body.is_some() {
            &[("Content-Type", "application/json")][..]
        } else {
            &[][..]
        };
        let resp = http_request(method, &format!("{base}{path}"), body, headers)
            .await
            .unwrap();
        assert_eq!(resp.status, 404, "{method} {path}");
        let err: Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(err["error"]["code"], "not_found", "{method} {path}: {err}");
    }

    server.stop().await;
}
