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

use goose_control::ControlPlane;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_protocol::read_http_request;
use goose_control::http_server::discovery::*;
use goose_control::http_server::route_request_for_test as route_request;
use goose_control::jobs::Authenticator;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_vector::QueryDeadline;
use serde_json::Value;
use serde_json::json;

async fn get(control: &ControlPlane, target: &str, status: u16) -> Value {
    let mut bytes = format!(
        "GET /api/v1/{target} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture\r\n\r\n"
    )
    .into_bytes();
    let req = read_http_request(&mut tokio::io::empty(), &mut bytes, |_, _| false)
        .await
        .unwrap()
        .unwrap();
    let response = route_request(req, ([127, 0, 0, 1], 80).into(), control).await;
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.status, status, "{target} {body}");
    body
}

#[tokio::test]
async fn catalog_names_round_trip_with_variant_paths() {
    let control = ControlPlane::new(Default::default());
    let listing = get(&control, "tables", 200).await;
    let name = "sample.telemetry.events";
    assert!(
        listing["schemas"]["sample"]["telemetry"]
            .as_array()
            .unwrap()
            .contains(&json!(name))
    );
    for target in [name, "telemetry.events", "sample%2Etelemetry%2Eevents"] {
        let body = get(&control, &format!("tables/{target}"), 200).await;
        assert_eq!(body["table"]["name"], name);
        assert!(body["table"]["schema_fields"].is_array());
        assert_eq!(body["table_name"], name);
        let columns = body["columns"].as_array().unwrap();
        assert!(columns[0].get("observed_paths").is_none());
        let payload = columns.iter().find(|c| c["name"] == "payload").unwrap();
        assert_eq!(payload["data_type"], "VARIANT");
        let paths = &payload["observed_paths"];
        assert_eq!(paths["request.method"], "VARCHAR");
        assert_eq!(paths["response.status"], "BIGINT");
        assert_eq!(paths["tags"], "ARRAY<VARCHAR>");
    }
}

#[tokio::test]
async fn samples_are_bounded_and_names_are_literal() {
    let control = ControlPlane::new(Default::default());
    for (target, count) in [
        ("sample.telemetry.events/sample?limit=3", 3),
        ("telemetry.events/sample", 5),
        ("telemetry.events/sample?limit=0", 1),
        ("telemetry.events/sample?limit=999", 50),
    ] {
        let body = get(&control, &format!("tables/{target}"), 200).await;
        assert_eq!(body["table"], "sample.telemetry.events");
        assert_eq!(body["sampled_rows"], count);
        assert_eq!(body["rows"].as_array().unwrap().len(), count);
        let width = body["columns"].as_array().unwrap().len();
        assert_eq!(body["types"].as_array().unwrap().len(), width);
        assert_eq!(body["rows"][0].as_array().unwrap().len(), width);
    }
    let data = control
        .execute_sql("SELECT 42 AS id, parse_json('[]') AS empty_array", None)
        .unwrap();
    control
        .catalog
        .register_memory("odd \"name;--", data.schema, data.batches);
    let name = "tables/odd%20%22name%3B--";
    let body = get(&control, name, 200).await;
    assert!(body["columns"][1].get("observed_paths").is_none());
    let body = get(&control, &format!("{name}/sample"), 200).await;
    assert_eq!(body["rows"], json!([[42, []]]));
    for target in [
        "tables/missing",
        "tables/missing/sample",
        "tables/events%3BSELECT%201/sample",
    ] {
        assert_eq!(
            get(&control, target, 404).await["error"]["code"],
            "table_not_found"
        );
    }
}

#[tokio::test]
async fn each_variant_column_has_its_own_paths_and_sampling_is_optional() {
    let control = ControlPlane::new(Default::default());
    let data = control
        .execute_sql(
            r#"SELECT parse_json('{"x":true}') AS a, 10 AS id, parse_json('{"y":1}') AS b"#,
            None,
        )
        .unwrap();
    control
        .catalog
        .register_memory("items", data.schema, data.batches);
    let body = get(&control, "tables/items", 200).await;
    assert_eq!(body["columns"][0]["observed_paths"], json!({"x":"BOOLEAN"}));
    assert_eq!(body["columns"][2]["observed_paths"], json!({"y":"BIGINT"}));

    let response = describe_table_for_test(&control, "items", || {
        QueryDeadline::after_ms(Some(0)).enter()
    })
    .unwrap();
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(body["columns"][0]["data_type"], "VARIANT");
    assert!(body["columns"][0].get("observed_paths").is_none());
}

#[test]
fn observed_paths_are_bounded_and_unambiguous() {
    let mut paths = Paths::new();
    let data =
        goose_ir::variant::parse_json(r#"{"a.b":1,"a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}"#)
            .unwrap();
    observe(data.as_ref(), "", 0, &mut paths);
    assert!(paths.contains_key(r#"["a.b"]"#));
    assert!(paths.contains_key("a.b.c.d.e.f"));
    assert!(!paths.contains_key("a.b.c.d.e.f.g"));
    for i in 0..100 {
        let data = goose_ir::variant::parse_json(&format!(r#"{{"k{i}":1}}"#)).unwrap();
        observe(data.as_ref(), "", 0, &mut paths);
    }
    assert_eq!(paths.len(), MAX_PATHS);

    // Existing paths still refine from NULL even after MAX_PATHS is reached.
    let mut capped = Paths::new();
    let mut fields = vec![r#""x":null"#.to_owned()];
    fields.extend((1..MAX_PATHS).map(|i| format!(r#""p{i}":1"#)));
    let row1 = goose_ir::variant::parse_json(&format!("{{{}}}", fields.join(","))).unwrap();
    let row2 = goose_ir::variant::parse_json(r#"{"x":true,"extra":1}"#).unwrap();
    observe(row1.as_ref(), "", 0, &mut capped);
    observe(row2.as_ref(), "", 0, &mut capped);
    assert_eq!(capped.len(), MAX_PATHS);
    assert_eq!(capped.get("x").map(String::as_str), Some("BOOLEAN"));
    assert!(!capped.contains_key("extra"));
}

#[tokio::test]
async fn empty_table_sample_retains_columns_and_types() {
    let control = ControlPlane::new(Default::default());
    let data = control
        .execute_sql("SELECT 1 AS id, 'a' AS label WHERE 1 = 0", None)
        .unwrap();
    control
        .catalog
        .register_memory("empty_items", data.schema, data.batches);
    let body = get(&control, "tables/empty_items/sample", 200).await;
    assert_eq!(body["table"], "empty_items");
    assert_eq!(body["sampled_rows"], 0);
    assert_eq!(body["rows"], json!([]));
    assert_eq!(body["columns"], json!(["id", "label"]));
    assert_eq!(body["types"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn functions_filter_before_limiting() {
    let control = ControlPlane::new(Default::default());
    let body = get(&control, "functions?search=PeRcEnTiLe&limit=1", 200).await;
    assert_eq!(body["total"], 3);
    assert_eq!(body["offset"], 0);
    assert_eq!(body["has_more"], true);
    let results = body["functions"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["name"], "approx_percentile");
    assert_eq!(results[0]["kind"], "aggregate");
    let page2 = get(
        &control,
        "functions?search=percentile&offset=1&limit=1",
        200,
    )
    .await;
    assert_eq!(page2["total"], 3);
    assert_eq!(page2["offset"], 1);
    assert_eq!(page2["has_more"], true);
    assert_eq!(page2["functions"][0]["name"], "percentile_cont");
    assert!(
        page2["functions"][0]["signatures"][0]
            .as_str()
            .unwrap()
            .contains("WITHIN GROUP")
    );
    let page3 = get(
        &control,
        "functions?search=percentile&offset=2&limit=1",
        200,
    )
    .await;
    assert_eq!(page3["total"], 3);
    assert_eq!(page3["offset"], 2);
    assert_eq!(page3["has_more"], false);
    assert_eq!(page3["functions"][0]["name"], "percentile_disc");
    get(&control, "functions?offset=abc", 400).await;
    get(&control, "functions?limit=abc", 400).await;
    let body = get(&control, "functions?search=", 200).await;
    assert_eq!(body["functions"].as_array().unwrap().len(), 100);
    let all = get(&control, "functions?limit=999", 200).await;
    let results = all["functions"].as_array().unwrap();
    assert_eq!(all["total"], results.len());
    for (name, kind) in [
        ("ntile", "window"),
        ("nth_value", "window"),
        ("percent_rank", "window"),
        ("cume_dist", "window"),
        ("approx_percentile", "aggregate"),
        ("approx_quantile", "aggregate"),
        ("approx_quantiles", "aggregate"),
        ("json_object_agg", "aggregate"),
        ("bit_and_agg", "aggregate"),
        ("bit_or_agg", "aggregate"),
        ("bit_xor_agg", "aggregate"),
    ] {
        assert!(
            results
                .iter()
                .any(|entry| entry["name"] == name && entry["kind"] == kind),
            "missing discovered {kind} function {name}"
        );
    }
    assert!(
        results
            .iter()
            .any(|f| f["kind"] == "window" && f["name"] == "lag")
    );
    assert!(
        results
            .iter()
            .any(|f| f["kind"] == "scalar" && f["name"] == "upper")
    );
}

#[tokio::test]
async fn discovery_requires_read_scope() {
    for (scope, status) in [("query:read", 200), ("query:write", 403)] {
        let mut principal = Principal::operator();
        principal.scopes = [scope.to_owned()].into();
        let mut tokens = StaticTokens::default();
        tokens.add("fixture", principal).unwrap();
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(4)),
                JobOptions {
                    authenticator: Some(Authenticator::Static(tokens)),
                    ..Default::default()
                },
            )
            .unwrap();
        for target in [
            "tables",
            "tables/sample.tpch.region",
            "tables/sample.tpch.region/sample",
            "functions",
        ] {
            get(&control, target, status).await;
        }
    }
}
