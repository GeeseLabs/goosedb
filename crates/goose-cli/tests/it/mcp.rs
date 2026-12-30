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

use std::fs;
use std::process::Command;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::pipe;
use crate::common::start_server;

fn goose(home: &CliFixture) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(&home.0).env("HOME", &home.0);
    for var in [
        "GOOSE_WORKSPACE",
        "GOOSE_PROFILE",
        "GOOSE_DEFAULT_MAX_SCAN",
        "GOOSE_TOKEN",
        "GOOSE_TOKEN_FILE",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

fn fixture() -> CliFixture {
    let home = CliFixture::new();
    fs::create_dir(home.0.join("data")).unwrap();
    fs::write(home.0.join("labels.csv"), "id,label\n1,a\n2,b\n").unwrap();
    assert!(
        goose(&home)
            .args([
                "sql",
                "-c",
                "COPY (SELECT i AS id FROM range(500) AS r(i)) TO './data/ids.parquet'"
            ])
            .output()
            .unwrap()
            .status
            .success()
    );
    fs::write(
        home.0.join("Goosefile.toml"),
        r#"
[auth.private]
type = "bearer"
token.literal = "fixture-canary"
[catalogs.lake]
read_only = false
uri = "./data"
[tables.labels]
uri = "./labels.csv"
[views.names]
sql = "SELECT label FROM labels"
[profiles.dev.limits]
max_scan = "64MiB"
"#,
    )
    .unwrap();
    home
}

fn call(name: &str, args: Value) -> Value {
    json!({"jsonrpc":"2.0","method":"tools/call","params":{"name":name,"arguments":args}})
}

fn query(sql: &str) -> Value {
    call("query", json!({"sql":sql}))
}

fn exchange(mut cmd: Command, args: &[&str], requests: Vec<Value>) -> Vec<Value> {
    cmd.arg("mcp");
    let mut input = String::from("{\n");
    let count = requests.len();
    for (id, mut request) in requests.into_iter().enumerate() {
        request["id"] = json!(id);
        input.push_str(&format!("{request}\n"));
        if request["method"] == "initialize" {
            input.push_str("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n");
        }
    }
    let output = pipe(cmd, args, &input);
    assert!(!output.contains("fixture-canary"));
    let mut replies = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    assert_eq!(replies.next().unwrap()["error"]["code"], -32700);
    let replies: Vec<_> = replies
        .enumerate()
        .map(|(id, r)| {
            assert_eq!(r["jsonrpc"], "2.0");
            assert_eq!(r["id"], id);
            r
        })
        .collect();
    assert_eq!(replies.len(), count);
    replies
}

fn payload(reply: &Value, failed: bool) -> Value {
    let result = &reply["result"];
    assert_eq!(result["isError"], failed, "{reply}");
    let data: Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    if failed {
        assert!(data["error"]["hint"].is_string(), "{data}");
    }
    data
}

#[test]
fn discovery_and_bounded_queries() {
    let home = fixture();
    let sql = "SELECT id FROM lake.ids WHERE id < 2 ORDER BY id";
    let replies = exchange(
        goose(&home),
        &[
            "-w",
            "Goosefile.toml",
            "--profile",
            "dev",
            "--max-rows",
            "10",
            "--max-output-bytes",
            "4096",
        ],
        vec![
            json!({"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2025-03-26"}}),
            json!({"jsonrpc":"2.0","method":"tools/list"}),
            call("list_catalogs", json!({})),
            call(
                "list_tables",
                json!({"catalog":"lake","schema":"default","pattern":"id%"}),
            ),
            call("describe_table", json!({"table":"labels","sample_rows":2})),
            call("explain_query", json!({"sql":sql})),
            query(sql),
            query("SELECT id FROM lake.ids ORDER BY id"),
            call("workspace_status", json!({})),
            query("SELECT repeat('λ',1000) AS wide FROM range(500)"),
            call("list_tables", json!({"pattern":"names"})),
            call("describe_table", json!({"table":"lake.ids"})),
        ],
    );
    assert_eq!(replies[0]["result"]["serverInfo"]["name"], "goosedb");
    let instructions = replies[0]["result"]["instructions"].as_str().unwrap();
    assert!(instructions.contains("read-only"), "{instructions}");
    for expected in [
        "summarize_table",
        "sample_table",
        "SELECT ... FROM ...",
        "WITH CTEs",
        "QUALIFY",
        "ASOF JOIN",
        "AT (VERSION => ...)",
        "SUMMARIZE",
        "system.catalogs",
        "system.tables",
        "system.columns",
        "system.table_properties",
    ] {
        assert!(
            instructions.contains(expected),
            "missing `{expected}` in: {instructions}"
        );
    }
    for forbidden in [
        "FROM-first",
        "composable pipelines",
        "AGGREGATE",
        "ScopeQL",
        "scopeql",
    ] {
        assert!(
            !instructions.contains(forbidden),
            "unexpected `{forbidden}` in: {instructions}"
        );
    }

    let listed = replies[1]["result"]["tools"].as_array().unwrap();
    assert_eq!(listed.len(), 8);
    for tool in listed {
        let ann = &tool["annotations"];
        assert_eq!(ann["readOnlyHint"], true, "{tool}");
        assert_eq!(ann["destructiveHint"], false, "{tool}");
        assert_eq!(ann["idempotentHint"], true, "{tool}");
        assert_eq!(ann["openWorldHint"], false, "{tool}");
    }
    let catalogs = payload(&replies[2], false);
    assert!(
        catalogs["catalogs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "lake" && c["kind"] == "directory")
    );
    assert_eq!(payload(&replies[3], false)["rows"][0][2], "ids");
    let desc = payload(&replies[4], false);
    assert_eq!(desc["rows"], json!([[1, "a"], [2, "b"]]));
    assert!(desc["columns"][0]["nullable"].is_boolean());
    let plan = payload(&replies[5], false);
    assert_eq!(plan["truncated"], false);
    assert!(!plan["plan"].as_str().unwrap().trim().is_empty());
    let data = payload(&replies[6], false);
    assert_eq!(data["rows"], json!([[0], [1]]));
    assert_eq!(data["columns"][0]["name"], "id");
    assert_eq!(data["columns"][0]["data_type"], "BIGINT");
    assert!(data["elapsed_ms"].is_number() && data["bytes_scanned"].as_u64().unwrap() > 0);
    assert_eq!(
        payload(&replies[7], false)["rows"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    assert_eq!(payload(&replies[8], false)["read_only"], true);
    assert_eq!(payload(&replies[8], false)["profile"], "dev");
    for i in [7, 9] {
        assert_eq!(payload(&replies[i], false)["truncated"], true);
        assert!(replies[i].to_string().len() < 4096);
    }
    assert_eq!(payload(&replies[10], false)["rows"][0][3], "VIEW");
    assert_eq!(payload(&replies[11], false)["rows"], json!([]));
    for bytes in [256, 512, 1024] {
        let replies = exchange(
            goose(&home),
            &[
                "-w",
                "Goosefile.toml",
                "--max-output-bytes",
                &bytes.to_string(),
            ],
            vec![
                query("SELECT repeat('λ',1000) AS wide FROM range(500)"),
                call("workspace_status", json!({})),
            ],
        );
        for reply in replies {
            assert!(reply.to_string().len() < bytes);
        }
    }
}

#[test]
fn guards_and_recovery() {
    let home = fixture();
    let writes = vec![
        query("CREATE TABLE lake.t AS SELECT 1 AS n"),
        query("INSERT INTO lake.t VALUES (2)"),
        query("DROP TABLE lake.t PURGE"),
    ];
    let mut requests = writes.clone();
    requests.extend([
        query("SELECT 1; DROP TABLE lake.t PURGE"),
        query("SELECT FROM"),
        query("SELECT * FROM missing"),
        query("SELECT * FROM lake.ids"),
        call("explain_query", json!({"sql":"ANALYZE SELECT 1"})),
        call("describe_table", json!({"table":"labels","sample_rows":6})),
        json!({"jsonrpc":"2.0","method":"unknown"}),
        json!({"jsonrpc":"2.0","method":"ping"}),
        query("SELECT 42"),
    ]);
    let replies = exchange(
        goose(&home),
        &["--workspace", "Goosefile.toml", "--max-scan-bytes", "1"],
        requests,
    );
    for (i, reply) in replies[..8].iter().enumerate() {
        let failure = payload(reply, true);
        if i < writes.len() {
            assert!(
                failure["error"]["hint"]
                    .as_str()
                    .unwrap()
                    .contains("--allow-writes")
            );
        }
    }
    assert!(
        payload(&replies[6], true)["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("scan")
    );
    assert_eq!(replies[8]["error"]["code"], -32602);
    assert_eq!(replies[9]["error"]["code"], -32601);
    assert_eq!(replies[10]["result"], json!({}));
    assert_eq!(payload(&replies[11], false)["rows"], json!([[42]]));
    for reply in exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--allow-writes"],
        writes,
    ) {
        payload(&reply, false);
    }
}

#[test]
fn summarize_sample_annotations_and_injection_guardrails() {
    let home = fixture();
    let replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--max-rows", "50"],
        vec![
            call("summarize_table", json!({"table": "lake.ids"})),
            call(
                "summarize_table",
                json!({"table": "lake.ids", "max_scan_rows": 25}),
            ),
            call("summarize_table", json!({"table": "labels"})),
            call("sample_table", json!({"table": "lake.ids"})),
            call(
                "sample_table",
                json!({"table": "lake.ids", "rows": 7, "seed": 42}),
            ),
            call(
                "sample_table",
                json!({"table": "lake.ids", "rows": 7, "seed": 42}),
            ),
            call("sample_table", json!({"table": "labels", "rows": 10})),
            call(
                "explain_query",
                json!({"sql": "/* lead */ FROM lake.ids WHERE id < 2"}),
            ),
            call(
                "summarize_table",
                json!({"table": "lake.ids", "max_scan_rows": 0}),
            ),
            call(
                "summarize_table",
                json!({"table": "lake.ids", "max_scan_rows": 10_000_001}),
            ),
            call("sample_table", json!({"table": "lake.ids", "rows": 0})),
            call("sample_table", json!({"table": "lake.ids", "rows": 51})),
            call("sample_table", json!({"table": "lake.ids", "seed": -1})),
            call(
                "summarize_table",
                json!({"table": "lake.ids", "max_scan_rows": true}),
            ),
            call("sample_table", json!({"table": "lake.ids", "rows": "10"})),
            call("explain_query", json!({"sql": "EXPLAIN SELECT 1"})),
            call("explain_query", json!({"sql": "SHOW TABLES"})),
            call("explain_query", json!({"sql": "SELECT 1; SELECT 2"})),
        ],
    );

    let summary = payload(&replies[0], false);
    assert_eq!(summary["table"], "lake.ids");
    assert_eq!(summary["max_scan_rows"], 100_000);
    assert_eq!(summary["column_count"], 1);
    let col = &summary["columns"][0];
    assert_eq!(col["column_name"], "id");
    assert_eq!(col["column_type"], "BIGINT");
    assert_eq!(col["min"], "0");
    assert_eq!(col["max"], "499");
    assert_eq!(col["count"], 500);
    assert_eq!(col["null_percentage"], 0.0);
    for key in ["approx_unique", "avg", "std", "q25", "q50", "q75"] {
        assert!(col[key].is_number(), "missing {key}: {col}");
    }

    let bounded = payload(&replies[1], false);
    assert_eq!(bounded["max_scan_rows"], 25);
    assert_eq!(bounded["columns"][0]["count"], 25);

    let labels_summary = payload(&replies[2], false);
    assert_eq!(labels_summary["column_count"], 2);
    assert_eq!(labels_summary["columns"][0]["column_name"], "id");
    assert_eq!(labels_summary["columns"][1]["column_name"], "label");
    assert_eq!(labels_summary["columns"][1]["min"], "a");
    assert_eq!(labels_summary["columns"][1]["max"], "b");
    assert_eq!(labels_summary["columns"][1]["null_percentage"], 0.0);

    let default_sample = payload(&replies[3], false);
    assert_eq!(default_sample["rows"].as_array().unwrap().len(), 10);
    let seeded_a = payload(&replies[4], false);
    let seeded_b = payload(&replies[5], false);
    assert_eq!(seeded_a["rows"].as_array().unwrap().len(), 7);
    assert_eq!(seeded_a["rows"], seeded_b["rows"]);
    assert_eq!(
        payload(&replies[6], false)["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(
        payload(&replies[7], false)["plan"]
            .as_str()
            .unwrap()
            .contains("Physical")
    );

    for reply in &replies[8..15] {
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
    }
    for reply in &replies[15..18] {
        payload(reply, true);
    }

    // Empty table and tight output-byte truncation on summarize_table and sample_table.
    let empty_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--allow-writes"],
        vec![
            query("CREATE TEMP TABLE empty_t (a BIGINT, b VARCHAR)"),
            call("summarize_table", json!({"table": "empty_t"})),
            call("sample_table", json!({"table": "empty_t", "rows": 5})),
        ],
    );
    payload(&empty_replies[0], false);
    let empty_sum = payload(&empty_replies[1], false);
    assert_eq!(empty_sum["column_count"], 2);
    assert_eq!(empty_sum["columns"][0]["count"], 0);
    assert_eq!(empty_sum["columns"][0]["null_percentage"], Value::Null);
    assert_eq!(payload(&empty_replies[2], false)["rows"], json!([]));

    let clipped = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--max-output-bytes", "320"],
        vec![call("summarize_table", json!({"table": "labels"}))],
    );
    assert!(clipped[0].to_string().len() < 320, "{}", clipped[0]);

    // Optional null arguments sent by structured-output LLM agents are treated as omitted,
    // while null on required arguments still returns -32602, and explain_query accepts SUMMARIZE.
    let null_opt_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml"],
        vec![
            call(
                "list_tables",
                json!({"catalog": null, "schema": null, "pattern": "id%"}),
            ),
            call(
                "describe_table",
                json!({"table": "labels", "sample_rows": null}),
            ),
            call(
                "summarize_table",
                json!({"table": "labels", "max_scan_rows": null}),
            ),
            call(
                "sample_table",
                json!({"table": "labels", "rows": null, "seed": null}),
            ),
            call("explain_query", json!({"sql": "SUMMARIZE labels"})),
            call("summarize_table", json!({"table": null})),
        ],
    );
    assert_eq!(payload(&null_opt_replies[0], false)["rows"][0][2], "ids");
    assert_eq!(payload(&null_opt_replies[1], false)["rows"], json!([]));
    assert_eq!(payload(&null_opt_replies[2], false)["column_count"], 2);
    assert_eq!(
        payload(&null_opt_replies[3], false)["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(payload(&null_opt_replies[4], false)["plan"].is_string());
    assert_eq!(null_opt_replies[5]["error"]["code"], -32602);

    // Verify scan byte budget applies to summarize_table and sample_table.
    let budget_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--max-scan-bytes", "1"],
        vec![
            call("summarize_table", json!({"table": "lake.ids"})),
            call("sample_table", json!({"table": "lake.ids", "rows": 5})),
        ],
    );
    for reply in &budget_replies {
        assert!(
            payload(reply, true)["error"]["hint"]
                .as_str()
                .unwrap()
                .contains("scan"),
            "{reply}"
        );
    }

    // Verify --allow-writes flips query annotations and instructions while rejecting SQL injection
    // in summarize_table and sample_table identifiers.
    let write_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--allow-writes"],
        vec![
            json!({"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2025-03-26"}}),
            json!({"jsonrpc":"2.0","method":"tools/list"}),
            call(
                "summarize_table",
                json!({"table": "labels; DROP TABLE lake.ids"}),
            ),
            call(
                "summarize_table",
                json!({"table": "labels) LIMIT 1; DROP TABLE lake.ids --"}),
            ),
            call(
                "sample_table",
                json!({"table": "labels\" ; DROP TABLE lake.ids --"}),
            ),
            call(
                "sample_table",
                json!({"table": "'labels.csv'; DROP TABLE lake.ids"}),
            ),
            call(
                "summarize_table",
                json!({"table": "labels\n; DROP TABLE lake.ids"}),
            ),
            query("SELECT COUNT(*) FROM lake.ids"),
        ],
    );
    let rw_instructions = write_replies[0]["result"]["instructions"].as_str().unwrap();
    assert!(
        rw_instructions.contains("--allow-writes"),
        "{rw_instructions}"
    );
    for tool in write_replies[1]["result"]["tools"].as_array().unwrap() {
        let ann = &tool["annotations"];
        let is_query = tool["name"] == "query";
        assert_eq!(ann["readOnlyHint"], !is_query, "{tool}");
        assert_eq!(ann["destructiveHint"], is_query, "{tool}");
        assert_eq!(ann["idempotentHint"], !is_query, "{tool}");
        assert_eq!(ann["openWorldHint"], false, "{tool}");
    }
    for reply in &write_replies[2..7] {
        payload(reply, true);
    }
    assert_eq!(payload(&write_replies[7], false)["rows"], json!([[500]]));

    // Local filenames that exist on disk (`labels.csv`) must NEVER be scanned as fallback file
    // paths when passed to MCP table tools (`describe_table`, `summarize_table`, `sample_table`),
    // including quoted case variants and `system."labels.csv"`.
    let file_fallback_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml"],
        vec![
            call("describe_table", json!({"table": "labels.csv"})),
            call("summarize_table", json!({"table": "\"labels\".\"csv\""})),
            call(
                "sample_table",
                json!({"table": "\"Labels\".\"csv\"", "rows": 2}),
            ),
            call("describe_table", json!({"table": "system.\"labels.csv\""})),
            call(
                "describe_table",
                json!({"table": "LABELS", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "LAKE.IDS", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "INFORMATION_SCHEMA.TABLES", "sample_rows": 1}),
            ),
        ],
    );
    for reply in &file_fallback_replies[..4] {
        let err = &payload(reply, true)["error"];
        assert_eq!(err["code"], "table_not_found", "{err}");
    }
    for reply in &file_fallback_replies[4..] {
        let ok = payload(reply, false);
        assert!(ok["columns"].is_array(), "{ok}");
    }

    // Exact case match precedes lowercase folding (matching SQL binder precedence), and built-in
    // `memory` requires `memory.default.<table>` so a temp table `csv` never makes `memory.csv`
    // pass validation or fall back to a file.
    let precedence_replies = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--allow-writes"],
        vec![
            query("CREATE TEMP TABLE \"Mixed\" AS SELECT 1 AS exact_col"),
            query("CREATE TEMP TABLE mixed AS SELECT 2 AS folded_col"),
            query("CREATE TEMP TABLE csv AS SELECT 3 AS temp_csv_col"),
            call(
                "describe_table",
                json!({"table": "Mixed", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "MIXED", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "memory.csv", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "memory.default.csv", "sample_rows": 1}),
            ),
        ],
    );
    for reply in &precedence_replies[..3] {
        payload(reply, false);
    }
    assert_eq!(
        payload(&precedence_replies[3], false)["columns"][0]["name"],
        "exact_col"
    );
    assert_eq!(
        payload(&precedence_replies[4], false)["columns"][0]["name"],
        "folded_col"
    );
    assert_eq!(
        payload(&precedence_replies[5], true)["error"]["code"],
        "table_not_found"
    );
    assert_eq!(
        payload(&precedence_replies[6], false)["columns"][0]["name"],
        "temp_csv_col"
    );

    // Directory mounts resolve root tables ahead of a literal `default/` subdirectory, resolve
    // explicit inactive `default/` tables when no root file exists, and support nested directory
    // namespaces (`files.sales.eu.orders`), while persisted catalog views (`CREATE VIEW ...`)
    // resolve through `catalog_table_exists` alongside physical tables.
    let dir_root = home.0.join("lake_root_test");
    let wh_root = home.0.join("wh_view_test");
    fs::create_dir_all(dir_root.join("default")).unwrap();
    fs::create_dir_all(dir_root.join("sales/eu")).unwrap();
    fs::create_dir_all(&wh_root).unwrap();
    fs::write(dir_root.join("events.csv"), "root_col\n1\n").unwrap();
    fs::write(dir_root.join("default/events.csv"), "default_col\n2\n").unwrap();
    fs::write(
        dir_root.join("default/only_default.csv"),
        "only_default_col\n3\n",
    )
    .unwrap();
    fs::write(dir_root.join("sales/eu/orders.csv"), "order_col\n4\n").unwrap();
    let dir_ws = home.0.join("RootPrecedence.toml");
    fs::write(
        &dir_ws,
        format!(
            "[catalogs.files]\ntype = \"directory\"\nuri = {:?}\n\n[catalogs.wh]\ntype = \"iceberg\"\nuri = {:?}\nread_only = false\n",
            dir_root.to_str().unwrap(),
            wh_root.to_str().unwrap(),
        ),
    )
    .unwrap();
    let dir_replies = exchange(
        goose(&home),
        &["-w", dir_ws.to_str().unwrap(), "--allow-writes"],
        vec![
            query("CREATE SCHEMA wh.analytics"),
            query("CREATE VIEW wh.analytics.v_persisted AS SELECT 42 AS view_col"),
            call(
                "describe_table",
                json!({"table": "files.events", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "files.default.events", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "files.default.only_default", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "files.sales.eu.orders", "sample_rows": 1}),
            ),
            call(
                "describe_table",
                json!({"table": "wh.analytics.v_persisted", "sample_rows": 1}),
            ),
        ],
    );
    payload(&dir_replies[0], false);
    payload(&dir_replies[1], false);
    assert_eq!(
        payload(&dir_replies[2], false)["columns"][0]["name"],
        "root_col"
    );
    assert_eq!(
        payload(&dir_replies[3], false)["columns"][0]["name"],
        "default_col"
    );
    assert_eq!(
        payload(&dir_replies[4], false)["columns"][0]["name"],
        "only_default_col"
    );
    assert_eq!(
        payload(&dir_replies[5], false)["columns"][0]["name"],
        "order_col"
    );
    assert_eq!(
        payload(&dir_replies[6], false)["columns"][0]["name"],
        "view_col"
    );
}

#[test]
fn remote_pages_and_limits() {
    let home = fixture();
    let (_server, url) = start_server(
        goose(&home),
        &["-w", "Goosefile.toml", "--token", "fixture-canary"],
    );
    let args = [
        "--connect",
        &url,
        "--token",
        "fixture-canary",
        "--max-rows",
        "2",
    ];
    let sql = "SELECT id FROM lake.ids ORDER BY id";
    let replies = exchange(
        goose(&home),
        &args,
        vec![
            query(sql),
            query("DROP TABLE lake.ids"),
            call("workspace_status", json!({})),
            call("explain_query", json!({"sql":sql})),
            call("summarize_table", json!({"table":"lake.ids"})),
            call(
                "sample_table",
                json!({"table":"lake.ids","rows":2,"seed":7}),
            ),
        ],
    );
    let result = payload(&replies[0], false);
    assert_eq!(result["rows"], json!([[0], [1]]));
    assert_eq!(result["truncated"], true);
    payload(&replies[1], true);
    assert_eq!(payload(&replies[2], false)["source"], "remote");
    assert!(payload(&replies[3], false)["plan"].is_string());
    let remote_summary = payload(&replies[4], false);
    assert_eq!(remote_summary["columns"][0]["column_name"], "id");
    assert_eq!(remote_summary["columns"][0]["count"], 500);
    assert_eq!(
        payload(&replies[5], false)["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let mut cmd = goose(&home);
    cmd.env("GOOSE_DEFAULT_MAX_SCAN", "1B");
    fs::write(home.0.join("client.token"), "fixture-canary").unwrap();
    let args = ["--connect", &url, "--token-file", "client.token"];
    let replies = exchange(cmd, &args, vec![query(sql), query("SELECT 1")]);
    payload(&replies[0], true);
    assert_eq!(payload(&replies[1], false)["rows"], json!([[1]]));
}

#[test]
fn oversized_jsonrpc_line_returns_invalid_request_and_recovers() {
    let home = fixture();
    let mut input = String::with_capacity(4 * 1024 * 1024 + 128);
    input.push_str("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"");
    for _ in 0..(4 * 1024 * 1024 + 32) {
        input.push('a');
    }
    input.push_str("\"}\n");
    input.push_str("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n");

    let mut cmd = goose(&home);
    cmd.arg("mcp");
    let output = pipe(cmd, &["-w", "Goosefile.toml"], &input);
    let replies: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert_eq!(replies[0]["error"]["code"], -32600);
    assert_eq!(replies[1]["id"], 2);
    assert_eq!(replies[1]["result"], json!({}));
}

#[test]
fn catalog_is_default_memory_read_only_and_readonly_syntax_vs_guardrail_codes() {
    let home = fixture();
    let check_catalogs = |cats: &[Value], expected_default: &str, expected_memory_ro: bool| {
        let mut saw_default = false;
        let mut saw_memory = false;
        for cat in cats {
            let name = cat["name"].as_str().expect("catalog name string");
            let is_def = cat["is_default"]
                .as_bool()
                .unwrap_or_else(|| panic!("is_default must be bool, never null: {cat}"));
            let ro = cat["read_only"]
                .as_bool()
                .unwrap_or_else(|| panic!("read_only must be bool: {cat}"));
            assert_eq!(is_def, name == expected_default, "{cat}");
            if is_def {
                saw_default = true;
            }
            if name == "memory" {
                saw_memory = true;
                assert_eq!(ro, expected_memory_ro, "memory read_only mismatch: {cat}");
            }
        }
        assert!(
            saw_default,
            "missing default catalog {expected_default} in {cats:?}"
        );
        assert!(saw_memory, "missing memory catalog in {cats:?}");
    };

    // 1. Local workspace without `[defaults].catalog`: `memory` is default (`is_default: true`) and
    //    `read_only` reflects `--read-only` (true) vs `--allow-writes` (false). Also verify SQL
    //    syntax errors in `--read-only` mode return `sql_syntax_error` while DDL/DML writes return
    //    `access_denied` (never `invalid_request`).
    let ro_local = exchange(
        goose(&home),
        &["-w", "Goosefile.toml"],
        vec![
            call("list_catalogs", json!({})),
            call("workspace_status", json!({})),
            query("SELECT FROM"),
            query("SELEC 1"),
            query("SELECT 'unterminated"),
            call("explain_query", json!({"sql": "SELECT FROM"})),
            query("CREATE TABLE lake.blocked AS SELECT 1 AS id"),
            query("INSERT INTO lake.ids VALUES (999)"),
            query("DROP TABLE lake.ids PURGE"),
            query("CALL load_sample('tpch', sf = 0.01)"),
        ],
    );
    for idx in [0, 1] {
        let data = payload(&ro_local[idx], false);
        check_catalogs(data["catalogs"].as_array().unwrap(), "memory", true);
    }
    for idx in [2, 3, 4, 5] {
        let err = &payload(&ro_local[idx], true)["error"];
        assert_eq!(err["code"], "sql_syntax_error", "{err}");
        let hint = err["hint"].as_str().unwrap();
        assert!(hint.contains("SQL syntax"), "{err}");
        assert!(!hint.contains("command-line arguments"), "{err}");
    }
    for idx in [6, 7, 8, 9] {
        let err = &payload(&ro_local[idx], true)["error"];
        assert_eq!(err["code"], "access_denied", "{err}");
        assert!(
            err["hint"].as_str().unwrap().contains("--allow-writes"),
            "{err}"
        );
    }

    let rw_local = exchange(
        goose(&home),
        &["-w", "Goosefile.toml", "--allow-writes"],
        vec![
            call("list_catalogs", json!({})),
            call("workspace_status", json!({})),
        ],
    );
    for idx in [0, 1] {
        let data = payload(&rw_local[idx], false);
        check_catalogs(data["catalogs"].as_array().unwrap(), "memory", false);
    }

    // 2. Local AND remote `-C` workspace WITH `[defaults] catalog = "lake"`: `lake` is marked
    //    `is_default: true`, all others `false`, and remote `--read-only` MCP reflects `read_only:
    //    true` on `memory` even when the backing coordinator allows writes.
    let ws_with_default = home.0.join("DefaultLake.toml");
    fs::write(
        &ws_with_default,
        r#"
[defaults]
catalog = "lake"
[catalogs.lake]
read_only = false
uri = "./data"
"#,
    )
    .unwrap();
    let def_local = exchange(
        goose(&home),
        &["-w", ws_with_default.to_str().unwrap()],
        vec![
            call("list_catalogs", json!({})),
            call("workspace_status", json!({})),
        ],
    );
    for idx in [0, 1] {
        let data = payload(&def_local[idx], false);
        check_catalogs(data["catalogs"].as_array().unwrap(), "lake", true);
    }

    let (_srv_no_def, url_no_def) = start_server(
        goose(&home),
        &["-w", "Goosefile.toml", "--token", "fixture-canary"],
    );
    let (_srv_with_def, url_with_def) = start_server(
        goose(&home),
        &[
            "-w",
            ws_with_default.to_str().unwrap(),
            "--token",
            "fixture-canary",
        ],
    );
    for (url, expected_def) in [(&url_no_def, "memory"), (&url_with_def, "lake")] {
        let remote_ro = exchange(
            goose(&home),
            &["--connect", url, "--token", "fixture-canary"],
            vec![
                call("list_catalogs", json!({})),
                call("workspace_status", json!({})),
                query("SELECT FROM"),
                query("DROP TABLE lake.ids"),
            ],
        );
        for idx in [0, 1] {
            let data = payload(&remote_ro[idx], false);
            check_catalogs(data["catalogs"].as_array().unwrap(), expected_def, true);
        }
        assert_eq!(
            payload(&remote_ro[2], true)["error"]["code"],
            "sql_syntax_error"
        );
        assert_eq!(
            payload(&remote_ro[3], true)["error"]["code"],
            "access_denied"
        );

        let remote_rw = exchange(
            goose(&home),
            &[
                "--connect",
                url,
                "--token",
                "fixture-canary",
                "--allow-writes",
            ],
            vec![call("workspace_status", json!({}))],
        );
        check_catalogs(
            payload(&remote_rw[0], false)["catalogs"]
                .as_array()
                .unwrap(),
            expected_def,
            false,
        );
    }
}
