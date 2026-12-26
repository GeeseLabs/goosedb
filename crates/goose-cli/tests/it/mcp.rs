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
    assert_eq!(replies[1]["result"]["tools"].as_array().unwrap().len(), 6);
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
    assert!(
        plan["plan"].as_str().unwrap().contains("Physical"),
        "{plan}"
    );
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
        ],
    );
    let result = payload(&replies[0], false);
    assert_eq!(result["rows"], json!([[0], [1]]));
    assert_eq!(result["truncated"], true);
    payload(&replies[1], true);
    assert_eq!(payload(&replies[2], false)["source"], "remote");
    assert!(payload(&replies[3], false)["plan"].is_string());
    let mut cmd = goose(&home);
    cmd.env("GOOSE_DEFAULT_MAX_SCAN", "1B");
    fs::write(home.0.join("client.token"), "fixture-canary").unwrap();
    let args = ["--url", &url, "--token-file", "client.token"];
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
