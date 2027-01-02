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

//! Extreme payload and parameter-binding parity tests across HTTP `/api/v1/query`,
//! HTTP `/api/v1/jobs`, HTTP `/api/v1/uploads`, PGWire Simple & Extended
//! (`Parse`/`Describe`/`Bind` text + binary/`Execute` with `PortalSuspended`),
//! and 2-worker distributed execution.

use std::net::SocketAddr;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::StreamingSha256;
use goose_io::format::goose_db::write::write_goose_file;
use goose_io::format::parquet_writer::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json as parse_variant_json;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::Value;
use serde_json::json;

use crate::wire_clients::OID_BOOL;
use crate::wire_clients::OID_FLOAT8;
use crate::wire_clients::OID_INT8;
use crate::wire_clients::OID_JSON;
use crate::wire_clients::OID_JSONB;
use crate::wire_clients::OID_NUMERIC;
use crate::wire_clients::OID_TEXT;
use crate::wire_clients::OID_UNSPECIFIED;
use crate::wire_clients::PgParam;
use crate::wire_clients::PgWireClient;
use crate::wire_clients::http_get;
use crate::wire_clients::http_post_json;
use crate::wire_clients::http_upload_chunked;
use crate::wire_clients::parse_csv_bytes;
use crate::wire_clients::raw_http_request;

/// Exact canonical float equality (NaN == NaN, `-0.0` distinct from `+0.0` when bits checked,
/// and exact bit equality for all finite/infinite values — zero tolerance approximations).
pub fn assert_exact_f64(actual: f64, expected: f64, check_signed_zero: bool, ctx: &str) {
    if expected.is_nan() {
        assert!(actual.is_nan(), "{ctx}: expected NaN, got {actual:?}");
    } else if check_signed_zero {
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{ctx}: expected {expected:?} (bits {:#018x}), got {actual:?} (bits {:#018x})",
            expected.to_bits(),
            actual.to_bits()
        );
    } else {
        assert_eq!(
            actual, expected,
            "{ctx}: expected {expected:?}, got {actual:?}"
        );
    }
}

fn sha256_hex(data: &[u8]) -> String {
    let mut h = StreamingSha256::new();
    h.update(data);
    h.finalize_hex()
}

/// Runs a query through `POST /api/v1/jobs`, polls to completion, and returns
/// `(job_id, routing_mode, json_rows)` by paging `GET /api/v1/jobs/{id}/results`.
pub async fn run_http_job_with_id(
    http_addr: SocketAddr,
    token: Option<&str>,
    body: &Value,
    page_limit: usize,
) -> Result<(String, String, Vec<Value>), String> {
    let submit = http_post_json(
        http_addr,
        "/api/v1/jobs",
        body,
        token,
        Some("application/json"),
        &[],
    )
    .await?;
    if !matches!(submit.status, 200 | 202) {
        return Err(format!(
            "POST /api/v1/jobs failed with {}: {}",
            submit.status,
            submit.text()
        ));
    }
    let mut rec = submit.json()?;
    let job_id = rec["job_id"]
        .as_str()
        .ok_or_else(|| format!("missing job_id in {rec}"))?
        .to_owned();
    let mut polls = 0usize;
    while matches!(rec["state"].as_str(), Some("QUEUED" | "RUNNING")) {
        polls += 1;
        if polls > 120 {
            return Err(format!("job {job_id} did not finish: {rec}"));
        }
        let poll = http_get(
            http_addr,
            &format!("/api/v1/jobs/{job_id}?wait_ms=5000"),
            token,
            Some("application/json"),
        )
        .await?;
        if poll.status != 200 {
            return Err(format!(
                "GET /api/v1/jobs/{job_id} failed with {}: {}",
                poll.status,
                poll.text()
            ));
        }
        rec = poll.json()?;
    }
    if rec["state"].as_str() != Some("SUCCEEDED") {
        return Err(format!("job {job_id} failed: {rec}"));
    }
    let routing = rec["routing_mode"].as_str().unwrap_or("").to_owned();

    let mut all_rows = Vec::new();
    let mut offset = 0usize;
    loop {
        let page = http_get(
            http_addr,
            &format!("/api/v1/jobs/{job_id}/results?offset={offset}&limit={page_limit}"),
            token,
            Some("application/json"),
        )
        .await?;
        if page.status != 200 {
            return Err(format!(
                "GET results failed with {}: {}",
                page.status,
                page.text()
            ));
        }
        let doc = page.json()?;
        let rows = doc["rows"]
            .as_array()
            .ok_or_else(|| format!("missing rows array in {doc}"))?;
        let count = rows.len();
        all_rows.extend(rows.iter().cloned());
        if !doc["has_more"].as_bool().unwrap_or(false) {
            break;
        }
        assert!(count > 0, "has_more=true with empty page on {job_id}");
        offset += count;
    }
    Ok((job_id, routing, all_rows))
}

pub async fn run_http_job_json_rows(
    http_addr: SocketAddr,
    token: Option<&str>,
    body: &Value,
    page_limit: usize,
) -> Result<(String, Vec<Value>), String> {
    let (_, routing, rows) = run_http_job_with_id(http_addr, token, body, page_limit).await?;
    Ok((routing, rows))
}

/// Extreme typed parameter matrix verified end-to-end across HTTP `/api/v1/query`
/// (JSON, NDJSON, CSV, Arrow IPC), HTTP `/api/v1/jobs`, and PGWire Extended
/// (`Parse`/`Describe`/`Bind` in BOTH text and binary modes + `Execute` with `PortalSuspended`).
pub async fn verify_extreme_param_binding_matrix(
    http_addr: SocketAddr,
    pg_addr: SocketAddr,
    token: &str,
) {
    let empty_str = "";
    let inline_nul = "a\0b";
    let only_nul = "\0";
    let long_nul = "prefix_\0_middle_exceeding_sixteen_bytes_\0_tail_🦆";
    let long_utf8 = "O'Brien''s_long_string_exceeding_sixteen_bytes_with_quote_\"_and_emoji_🦆";

    let dec18_max = "999999999999.999999";
    let dec18_min = "-999999999999.999999";
    let dec38_max = "99999999999999999999999999999999999999";
    let dec38_min = "-99999999999999999999999999999999999999";
    let dec38_18 = "12345678901234567890.123456789012345678";
    let dec38_tiny = "-0.000000000000000001";

    let nested_variant = r#"{"arr":[1,null,true,{"empty":"","long":"0123456789abcdef_nested_variant_payload","neg_zero":-0.0,"quote":"a'b"}]}"#;
    let expected_variant_val: Value = serde_json::from_str(nested_variant).unwrap();

    // 1. String extremes (empty, embedded NUL inline & >16B, long UTF-8 + quotes) via HTTP /query,
    //    HTTP /jobs, and PGWire Extended (text AND binary).
    let string_cases: &[(&str, &str)] = &[
        ("empty", empty_str),
        ("only_nul", only_nul),
        ("inline_nul", inline_nul),
        ("long_nul", long_nul),
        ("long_utf8", long_utf8),
    ];

    let mut pg = PgWireClient::connect(pg_addr, "writer", token)
        .await
        .unwrap();

    for (label, s) in string_cases {
        // HTTP /api/v1/query with JSON param + explicit length check inside SQL engine
        let q_body = json!({
            "sql": "SELECT $1 AS s, OCTET_LENGTH($1) AS n",
            "params": { "1": s },
            "wait_ms": 5000
        });
        let resp = http_post_json(
            http_addr,
            "/api/v1/query",
            &q_body,
            Some(token),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            resp.status,
            200,
            "HTTP /query string case '{label}' failed: {}",
            resp.text()
        );
        let doc = resp.json().unwrap();
        let rows = doc["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "case {label}");
        assert_eq!(
            rows[0][0].as_str().unwrap(),
            *s,
            "HTTP /query string mismatch for case '{label}'"
        );
        assert_eq!(
            rows[0][1].as_i64().unwrap(),
            s.len() as i64,
            "HTTP /query octet_length mismatch for case '{label}'"
        );

        // HTTP /api/v1/jobs + paginated /results across JSON, CSV, NDJSON, and Arrow IPC
        let (job_id, _, job_rows) = run_http_job_with_id(http_addr, Some(token), &q_body, 1)
            .await
            .unwrap_or_else(|e| panic!("HTTP /jobs string case '{label}' failed: {e}"));
        assert_eq!(job_rows.len(), 1);
        assert_eq!(job_rows[0][0].as_str().unwrap(), *s, "HTTP /jobs '{label}'");
        assert_eq!(job_rows[0][1].as_i64().unwrap(), s.len() as i64);

        let csv_resp = http_get(
            http_addr,
            &format!("/api/v1/jobs/{job_id}/results?offset=0&limit=10"),
            Some(token),
            Some("text/csv"),
        )
        .await
        .unwrap();
        assert_eq!(csv_resp.status, 200, "CSV '{label}': {}", csv_resp.text());
        let csv_rows = parse_csv_bytes(&csv_resp.body)
            .unwrap_or_else(|e| panic!("CSV parse failed for '{label}': {e}"));
        assert_eq!(csv_rows.len(), 2, "CSV header + 1 row for '{label}'");
        assert_eq!(csv_rows[1][0], *s, "CSV value mismatch for '{label}'");
        assert_eq!(csv_rows[1][1], s.len().to_string());

        let ndjson_resp = http_get(
            http_addr,
            &format!("/api/v1/jobs/{job_id}/results?offset=0&limit=10"),
            Some(token),
            Some("application/x-ndjson"),
        )
        .await
        .unwrap();
        assert_eq!(
            ndjson_resp.status,
            200,
            "NDJSON '{label}': {}",
            ndjson_resp.text()
        );
        let ndjson_line = ndjson_resp.text();
        let ndjson_val: Value = serde_json::from_str(ndjson_line.trim()).unwrap();
        assert_eq!(ndjson_val["s"].as_str().unwrap(), *s, "NDJSON '{label}'");

        let arrow_resp = http_get(
            http_addr,
            &format!("/api/v1/jobs/{job_id}/results?offset=0&limit=10"),
            Some(token),
            Some("application/vnd.apache.arrow.stream"),
        )
        .await
        .unwrap();
        assert_eq!(
            arrow_resp.status,
            200,
            "Arrow IPC '{label}': {}",
            arrow_resp.text()
        );
        assert!(
            arrow_resp.body.len() >= 16 && &arrow_resp.body[..4] == b"\xff\xff\xff\xff",
            "Arrow IPC response for '{label}' must start with valid IPC continuation marker"
        );

        // PGWire Extended Query (text param + binary param)
        for (mode, param) in [
            ("text", PgParam::text(s)),
            ("binary", PgParam::Binary(s.as_bytes().to_vec())),
        ] {
            let out = pg
                .extended_query(
                    &format!("st_{label}_{mode}"),
                    &format!("pt_{label}_{mode}"),
                    "SELECT $1 AS s, OCTET_LENGTH($1) AS n",
                    &[OID_TEXT],
                    &[param],
                    1,
                )
                .await
                .unwrap()
                .unwrap_or_else(|e| {
                    panic!(
                        "PGWire extended {mode} string case '{label}' failed [{}]: {}",
                        e.sqlstate, e.message
                    )
                });
            assert_eq!(out.cols, vec!["s", "n"], "PGWire cols '{label}'/{mode}");
            assert_eq!(out.rows.len(), 1, "PGWire row count '{label}'/{mode}");
            assert_eq!(
                out.rows[0][0].as_deref(),
                Some(s.as_bytes()),
                "PGWire {mode} string bytes mismatch for '{label}'"
            );
            assert_eq!(
                out.rows[0][1].as_deref(),
                Some(s.len().to_string().as_bytes()),
                "PGWire {mode} octet_length mismatch for '{label}'"
            );
        }
    }

    // 2. Decimal64(18, 6) & Decimal128(38, 0 / 38, 18 / 38, 38) extremes via HTTP + PGWire (both
    //    text and binary PostgreSQL NUMERIC encoding).
    let decimal_cases: &[(&str, &str, &str)] = &[
        ("dec18_max", "DECIMAL(18, 6)", dec18_max),
        ("dec18_min", "DECIMAL(18, 6)", dec18_min),
        ("dec38_max", "DECIMAL(38, 0)", dec38_max),
        ("dec38_min", "DECIMAL(38, 0)", dec38_min),
        ("dec38_18", "DECIMAL(38, 18)", dec38_18),
        ("dec38_tiny", "DECIMAL(38, 18)", dec38_tiny),
    ];

    for (label, sql_ty, lit) in decimal_cases {
        let q_body = json!({
            "sql": "SELECT $1 AS d, CAST($1 AS VARCHAR) AS ds",
            "params": { "1": { "type": sql_ty, "value": lit } },
            "wait_ms": 5000
        });
        let resp = http_post_json(
            http_addr,
            "/api/v1/query",
            &q_body,
            Some(token),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            resp.status,
            200,
            "HTTP /query decimal '{label}' failed: {}",
            resp.text()
        );
        let doc = resp.json().unwrap();
        let rows = doc["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][1].as_str().unwrap(),
            *lit,
            "HTTP /query decimal '{label}' stringified mismatch"
        );

        for (mode, param) in [
            ("text", PgParam::text(lit)),
            ("binary", PgParam::bin_numeric(lit)),
        ] {
            let out = pg
                .extended_query(
                    &format!("st_{label}_{mode}"),
                    &format!("pt_{label}_{mode}"),
                    "SELECT $1 AS d, CAST($1 AS VARCHAR) AS ds",
                    &[OID_NUMERIC],
                    &[param],
                    1,
                )
                .await
                .unwrap()
                .unwrap_or_else(|e| {
                    panic!(
                        "PGWire {mode} decimal '{label}' failed [{}]: {}",
                        e.sqlstate, e.message
                    )
                });
            assert_eq!(out.rows.len(), 1);
            let got = std::str::from_utf8(out.rows[0][1].as_deref().unwrap()).unwrap();
            assert_eq!(got, *lit, "PGWire {mode} decimal '{label}' mismatch");
        }
    }

    // 3. Float64 extremes (+0.0, -0.0, NaN, Infinity, -Infinity, subnormal, MAX) via HTTP + PGWire
    let float_cases: &[(&str, &str, f64)] = &[
        ("pos_zero", "0.0", 0.0_f64),
        ("neg_zero", "-0.0", -0.0_f64),
        ("nan", "NaN", f64::NAN),
        ("pos_inf", "Infinity", f64::INFINITY),
        ("neg_inf", "-Infinity", f64::NEG_INFINITY),
        ("subnormal", "5e-324", 5e-324_f64),
        ("max_finite", "1.7976931348623157e308", f64::MAX),
    ];

    for (label, text_lit, val) in float_cases {
        let q_body = json!({
            "sql": "SELECT $1 AS f, IS_NAN($1) AS is_nan, $1 = 0.0 AS eq_zero",
            "params": { "1": { "type": "DOUBLE", "value": text_lit } },
            "wait_ms": 5000
        });
        let resp = http_post_json(
            http_addr,
            "/api/v1/query",
            &q_body,
            Some(token),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            resp.status,
            200,
            "HTTP /query float '{label}' failed: {}",
            resp.text()
        );
        let doc = resp.json().unwrap();
        let row = &doc["rows"].as_array().unwrap()[0];
        assert_eq!(row[1].as_bool().unwrap(), val.is_nan(), "ISNAN '{label}'");
        if *val == 0.0 {
            assert!(row[2].as_bool().unwrap(), "±0.0 = 0.0 '{label}'");
        }

        // PGWire Extended binary + text float8
        for (mode, param) in [
            ("text", PgParam::text(text_lit)),
            ("binary", PgParam::bin_f64(*val)),
        ] {
            let out = pg
                .extended_query(
                    &format!("st_f_{label}_{mode}"),
                    &format!("pt_f_{label}_{mode}"),
                    "SELECT $1 AS f, IS_NAN($1) AS is_nan",
                    &[OID_FLOAT8],
                    &[param],
                    1,
                )
                .await
                .unwrap()
                .unwrap_or_else(|e| {
                    panic!(
                        "PGWire {mode} float '{label}' failed [{}]: {}",
                        e.sqlstate, e.message
                    )
                });
            assert_eq!(out.rows.len(), 1);
            let got_text = std::str::from_utf8(out.rows[0][0].as_deref().unwrap()).unwrap();
            let parsed_f64: f64 = match got_text {
                "NaN" => f64::NAN,
                "Infinity" => f64::INFINITY,
                "-Infinity" => f64::NEG_INFINITY,
                other => other
                    .parse::<f64>()
                    .unwrap_or_else(|e| panic!("PGWire float parse '{other}' ({label}): {e}")),
            };
            assert_exact_f64(
                parsed_f64,
                *val,
                matches!(*label, "pos_zero" | "neg_zero"),
                &format!("PGWire {mode} float '{label}'"),
            );
            let got_nan = std::str::from_utf8(out.rows[0][1].as_deref().unwrap()).unwrap();
            assert_eq!(got_nan, if val.is_nan() { "t" } else { "f" });
        }
    }

    // 4. Nested Variant JSON + All-NULL typed parameters across HTTP + PGWire (text & binary JSONB)
    let var_body = json!({
        "sql": "SELECT $1 AS v, $2 AS n_i64, $3 AS n_dec, $4 AS n_str, $5 AS n_bool",
        "params": {
            "1": { "type": "JSON", "value": nested_variant },
            "2": { "type": "BIGINT", "value": null },
            "3": { "type": "DECIMAL(38, 6)", "value": null },
            "4": { "type": "VARCHAR", "value": null },
            "5": { "type": "BOOLEAN", "value": null }
        },
        "wait_ms": 5000
    });
    let var_resp = http_post_json(
        http_addr,
        "/api/v1/query",
        &var_body,
        Some(token),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        var_resp.status,
        200,
        "HTTP variant/nulls: {}",
        var_resp.text()
    );
    let var_doc = var_resp.json().unwrap();
    let var_row = &var_doc["rows"].as_array().unwrap()[0];
    let got_var = match &var_row[0] {
        Value::String(s) => serde_json::from_str::<Value>(s).unwrap(),
        other => other.clone(),
    };
    assert_eq!(got_var, expected_variant_val, "HTTP nested Variant parity");
    for col_idx in 1..=4 {
        assert!(var_row[col_idx].is_null(), "HTTP NULL col {col_idx}");
    }

    // PGWire text JSON + binary JSONB + typed NULLs + inferred parameter OID check
    for (mode, json_oid, json_param) in [
        ("json_text", OID_JSON, PgParam::text(nested_variant)),
        ("jsonb_bin", OID_JSONB, PgParam::bin_jsonb(nested_variant)),
    ] {
        let pg_var = pg
            .extended_query(
                &format!("st_var_nulls_{mode}"),
                &format!("pt_var_nulls_{mode}"),
                "SELECT $1 AS v, $2 AS n_i64, $3 AS n_dec, $4 AS n_str, $5 AS n_bool",
                &[json_oid, OID_INT8, OID_NUMERIC, OID_TEXT, OID_BOOL],
                &[
                    json_param,
                    PgParam::Null,
                    PgParam::Null,
                    PgParam::Null,
                    PgParam::Null,
                ],
                1,
            )
            .await
            .unwrap()
            .unwrap_or_else(|e| {
                panic!(
                    "PGWire variant/nulls {mode} failed [{}]: {}",
                    e.sqlstate, e.message
                )
            });
        assert_eq!(pg_var.param_oids.len(), 5);
        assert_eq!(pg_var.rows.len(), 1);
        let pg_var_json: Value =
            serde_json::from_slice(pg_var.rows[0][0].as_deref().unwrap()).unwrap();
        assert_eq!(pg_var_json, expected_variant_val, "PGWire {mode} parity");
        for (col_idx, cell) in pg_var.rows[0].iter().enumerate().skip(1).take(4) {
            assert!(cell.is_none(), "PGWire {mode} NULL col {col_idx}");
        }
    }

    // Also test PGWire unnamed statement + unspecified OIDs (type inference) + multi-row pagination
    let pg_inferred = pg
        .extended_query(
            "",
            "",
            "SELECT * FROM (VALUES (1, $1), (2, $2), (3, $3)) AS t(k, s) ORDER BY k",
            &[OID_UNSPECIFIED, OID_UNSPECIFIED, OID_UNSPECIFIED],
            &[
                PgParam::text(empty_str),
                PgParam::text(inline_nul),
                PgParam::text(long_utf8),
            ],
            1,
        )
        .await
        .unwrap()
        .unwrap_or_else(|e| panic!("PGWire inferred failed [{}]: {}", e.sqlstate, e.message));
    assert_eq!(pg_inferred.rows.len(), 3);
    assert!(
        pg_inferred.suspended_count >= 2,
        "expected PortalSuspended pagination across 3 rows with max_rows=1"
    );
    assert_eq!(
        pg_inferred.rows[0][1].as_deref(),
        Some(empty_str.as_bytes())
    );
    assert_eq!(
        pg_inferred.rows[1][1].as_deref(),
        Some(inline_nul.as_bytes())
    );
    assert_eq!(
        pg_inferred.rows[2][1].as_deref(),
        Some(long_utf8.as_bytes())
    );

    // Verify PGWire binary i64 + bool roundtrip
    let pg_bin = pg
        .extended_query(
            "st_bin_prim",
            "pt_bin_prim",
            "SELECT $1 AS k, $2 AS flag",
            &[OID_INT8, OID_BOOL],
            &[PgParam::bin_i64(i64::MIN), PgParam::bin_bool(true)],
            1,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pg_bin.rows[0][0].as_deref(),
        Some(i64::MIN.to_string().as_bytes())
    );
    assert_eq!(pg_bin.rows[0][1].as_deref(), Some(&b"t"[..]));
}

/// Builds a multi-batch extreme payload dataset (including an all-NULL batch, embedded NULs,
/// strings exceeding 16 bytes, `Decimal128` extremes, `±0.0`/`NaN`/`Inf`, and nested `Variant`)
/// and uploads it as Parquet (`Content-Length` + SHA-256), native `.goose` (chunked + SHA-256),
/// and JSONL, then queries every upload through `/api/v1/query`, `/api/v1/jobs`, and distributed
/// 2-worker execution.
pub async fn verify_extreme_uploads_and_distributed_parity(
    control: &ControlPlane,
    http_addr: SocketAddr,
    token: &str,
    work_dir: &std::path::Path,
) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("d", DataType::Decimal(38, 6), true),
        Field::new("f", DataType::Float64, true),
        Field::new("v", DataType::Variant, true),
    ]));

    let v0 =
        parse_variant_json(r#"{"k":1,"nested":{"long":"0123456789abcdef_variant_0"}}"#).unwrap();
    let v1 = parse_variant_json(r#"{"arr":[null,true,""],"neg":-0.0}"#).unwrap();

    // Batch 1: extreme populated rows (empty, embedded NUL, >16B, Decimal extremes, ±0.0, NaN)
    let batch_extreme = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(4),
                    ScalarValue::Int64(5),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8(String::new()),
                    ScalarValue::Utf8("a\0b".to_owned()),
                    ScalarValue::Utf8("long_string_past_sixteen_bytes_\0_end_🦆".to_owned()),
                    ScalarValue::Utf8("0123456789abcdef_plain_long_string".to_owned()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(38, 6),
                &[
                    ScalarValue::Decimal128(999_999_999_999_999_999, 38, 6),
                    ScalarValue::Decimal128(-999_999_999_999_999_999, 38, 6),
                    ScalarValue::Decimal128(0, 38, 6),
                    ScalarValue::Decimal128(1, 38, 6),
                    ScalarValue::Null(DataType::Decimal(38, 6)),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(-0.0),
                    ScalarValue::Float64(f64::NAN),
                    ScalarValue::Float64(f64::INFINITY),
                    ScalarValue::Null(DataType::Float64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(v0),
                    ScalarValue::Variant(v1),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Null(DataType::Variant),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // Batch 2: all-NULL batch across every column
    let all_null_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &vec![ScalarValue::Null(DataType::Int64); 3],
            )
            .unwrap(),
            Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Null(DataType::Utf8); 3])
                .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(38, 6),
                &vec![ScalarValue::Null(DataType::Decimal(38, 6)); 3],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &vec![ScalarValue::Null(DataType::Float64); 3],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &vec![ScalarValue::Null(DataType::Variant); 3],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let pq_path = work_dir.join("extreme_upload.parquet");
    let goose_path = work_dir.join("extreme_upload.goose");
    write_parquet_file(
        &pq_path,
        &schema,
        &[batch_extreme.clone(), all_null_batch.clone()],
        1024,
    )
    .unwrap();
    write_goose_file(
        &goose_path,
        &schema,
        &[batch_extreme.clone(), all_null_batch.clone()],
        Default::default(),
        &[],
        goose_ir::SinkWriteMode::Overwrite,
    )
    .unwrap();

    let pq_bytes = std::fs::read(&pq_path).unwrap();
    let goose_bytes = std::fs::read(&goose_path).unwrap();

    // 1. Upload Parquet via Content-Length + valid X-Content-SHA256 (and verify wrong digest = 422)
    let bad_sha = "0".repeat(64);
    let auth_header = format!("Bearer {token}");
    let bad_reply = raw_http_request(
        http_addr,
        "POST",
        "/api/v1/uploads?format=parquet",
        &[
            ("Authorization", auth_header.as_str()),
            ("X-Content-SHA256", bad_sha.as_str()),
        ],
        Some(&pq_bytes),
    )
    .await
    .unwrap();
    assert_eq!(
        bad_reply.status,
        422,
        "mismatched X-Content-SHA256 must fail with 422: {}",
        bad_reply.text()
    );

    let pq_sha = sha256_hex(&pq_bytes);
    let pq_up = raw_http_request(
        http_addr,
        "POST",
        "/api/v1/uploads?format=parquet",
        &[
            ("Authorization", auth_header.as_str()),
            ("X-Content-SHA256", pq_sha.as_str()),
        ],
        Some(&pq_bytes),
    )
    .await
    .unwrap();
    assert_eq!(pq_up.status, 201, "parquet upload failed: {}", pq_up.text());
    let pq_id = pq_up.json().unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 2. Upload native `.goose` via Transfer-Encoding: chunked + valid X-Content-SHA256
    let goose_sha = sha256_hex(&goose_bytes);
    let goose_up = http_upload_chunked(
        http_addr,
        "/api/v1/uploads?format=goose",
        &goose_bytes,
        127,
        Some(token),
        Some(&goose_sha),
    )
    .await
    .unwrap();
    assert_eq!(
        goose_up.status,
        201,
        "chunked goose upload failed: {}",
        goose_up.text()
    );
    let goose_id = goose_up.json().unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 3. Query both uploads with SQL aggregates + joins + window + params via /api/v1/query AND
    //    /api/v1/jobs (exercising distributed workers when scale_out_threshold_bytes is low).
    let agg_sql = "SELECT \
        COUNT(*) AS total_rows, \
        COUNT(id) AS non_null_ids, \
        COUNT(s) AS non_null_s, \
        SUM(CASE WHEN IS_NAN(f) THEN 1 ELSE 0 END) AS nan_cnt, \
        SUM(CASE WHEN f = 0.0 THEN 1 ELSE 0 END) AS zero_cnt, \
        SUM(CASE WHEN s = $1 THEN 1 ELSE 0 END) AS nul_match_cnt, \
        SUM(CASE WHEN d = $2 THEN 1 ELSE 0 END) AS dec_match_cnt \
        FROM raw";

    for (fmt_name, up_id) in [("parquet", &pq_id), ("goose", &goose_id)] {
        let body = json!({
            "sql": agg_sql,
            "inputs": { "raw": format!("upload:{up_id}") },
            "params": {
                "1": "a\0b",
                "2": { "type": "DECIMAL(38, 6)", "value": "999999999999.999999" }
            },
            "wait_ms": 5000
        });
        let q_resp = http_post_json(
            http_addr,
            "/api/v1/query",
            &body,
            Some(token),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            q_resp.status,
            200,
            "HTTP /query over {fmt_name} upload failed: {}",
            q_resp.text()
        );
        let q_doc = q_resp.json().unwrap();
        let q_row = &q_doc["rows"].as_array().unwrap()[0];
        assert_eq!(q_row[0].as_i64().unwrap(), 8, "{fmt_name} total_rows");
        assert_eq!(q_row[1].as_i64().unwrap(), 5, "{fmt_name} non_null_ids");
        assert_eq!(q_row[2].as_i64().unwrap(), 4, "{fmt_name} non_null_s");
        assert_eq!(q_row[3].as_i64().unwrap(), 1, "{fmt_name} nan_cnt");
        assert_eq!(q_row[4].as_i64().unwrap(), 2, "{fmt_name} zero_cnt (±0.0)");
        assert_eq!(q_row[5].as_i64().unwrap(), 1, "{fmt_name} nul_match_cnt");
        assert_eq!(q_row[6].as_i64().unwrap(), 1, "{fmt_name} dec_match_cnt");

        let (routing, job_rows) = run_http_job_json_rows(http_addr, Some(token), &body, 2)
            .await
            .unwrap_or_else(|e| panic!("HTTP /jobs over {fmt_name} upload failed: {e}"));
        assert_eq!(job_rows.len(), 1);
        assert_eq!(job_rows[0], *q_row, "{fmt_name} /jobs vs /query mismatch");
        assert!(
            !control.cluster.snapshot("coordinator").workers.is_empty() && !routing.is_empty(),
            "expected registered cluster workers during upload query ({fmt_name})"
        );
    }

    // Cross-upload JOIN (Parquet upload JOIN `.goose` upload on extreme string & id keys)
    let join_body = json!({
        "sql": "SELECT p.id, p.s, CAST(p.d AS VARCHAR) AS ds, g.v \
                FROM pq_in p JOIN g_in g ON p.id = g.id AND (p.s IS NOT DISTINCT FROM g.s) \
                ORDER BY p.id",
        "inputs": {
            "pq_in": format!("upload:{pq_id}"),
            "g_in": format!("upload:{goose_id}")
        },
        "wait_ms": 5000
    });
    let (_, join_rows) = run_http_job_json_rows(http_addr, Some(token), &join_body, 2)
        .await
        .unwrap();
    assert_eq!(join_rows.len(), 5, "cross-format upload join row count");
    assert_eq!(join_rows[0][1].as_str().unwrap(), "");
    assert_eq!(join_rows[1][1].as_str().unwrap(), "a\0b");
    assert_eq!(
        join_rows[2][1].as_str().unwrap(),
        "long_string_past_sixteen_bytes_\0_end_🦆"
    );
    assert_eq!(join_rows[0][2].as_str().unwrap(), "999999999999.999999");
    assert_eq!(join_rows[1][2].as_str().unwrap(), "-999999999999.999999");
    assert!(join_rows[4][1].is_null());

    // Also upload a JSONL payload with empty, embedded NUL (`\u0000`), long UTF-8, and NULL values.
    let jsonl_bytes = concat!(
        "{\"id\":1,\"s\":\"\"}\n",
        "{\"id\":2,\"s\":\"a\\u0000b\"}\n",
        "{\"id\":3,\"s\":\"long_string_past_sixteen_bytes_\\u0000_end_🦆\"}\n",
        "{\"id\":4,\"s\":null}\n"
    )
    .as_bytes();
    let jsonl_sha = sha256_hex(jsonl_bytes);
    let jsonl_up = http_upload_chunked(
        http_addr,
        "/api/v1/uploads?format=jsonl",
        jsonl_bytes,
        37,
        Some(token),
        Some(&jsonl_sha),
    )
    .await
    .unwrap();
    assert_eq!(
        jsonl_up.status,
        201,
        "chunked jsonl upload failed: {}",
        jsonl_up.text()
    );
    let jsonl_id = jsonl_up.json().unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let jsonl_q = http_post_json(
        http_addr,
        "/api/v1/query",
        &json!({
            "sql": "SELECT id, s FROM jl ORDER BY id",
            "inputs": { "jl": format!("upload:{jsonl_id}") },
            "wait_ms": 5000
        }),
        Some(token),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        jsonl_q.status,
        200,
        "JSONL upload query: {}",
        jsonl_q.text()
    );
    let jl_doc = jsonl_q.json().unwrap();
    let jl_rows = jl_doc["rows"].as_array().unwrap();
    assert_eq!(jl_rows.len(), 4);
    assert_eq!(jl_rows[0][1].as_str().unwrap(), "");
    assert_eq!(jl_rows[1][1].as_str().unwrap(), "a\0b");
    assert_eq!(
        jl_rows[2][1].as_str().unwrap(),
        "long_string_past_sixteen_bytes_\0_end_🦆"
    );
    assert!(jl_rows[3][1].is_null());

    // Delete all three uploads cleanly and verify 204 then 404
    for up_id in [&pq_id, &goose_id, &jsonl_id] {
        let del = raw_http_request(
            http_addr,
            "DELETE",
            &format!("/api/v1/uploads/{up_id}"),
            &[("Authorization", auth_header.as_str())],
            None,
        )
        .await
        .unwrap();
        assert_eq!(del.status, 204, "DELETE upload {up_id}: {}", del.text());
        let del2 = raw_http_request(
            http_addr,
            "DELETE",
            &format!("/api/v1/uploads/{up_id}"),
            &[("Authorization", auth_header.as_str())],
            None,
        )
        .await
        .unwrap();
        assert_eq!(del2.status, 404, "second DELETE must be 404");
    }
}
