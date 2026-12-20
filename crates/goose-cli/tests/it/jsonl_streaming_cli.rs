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

//! End-to-end real-binary CLI tests for `--format jsonl` (`--format ndjson` alias):
//! - Local zero-catalog SQL piped as compact JSONL with native unescaped nested `Variant` JSON.
//! - Remote coordinator query streamed as JSONL.

use std::process::Command;

use serde_json::Value;

use crate::common::CliFixture;
use crate::common::start_server;

#[test]
fn cli_pipe_closure_is_success_without_stderr_in_every_output_format() {
    use std::process::Stdio;
    for format in ["table", "json", "jsonl", "csv"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_goose"))
            .args([
                "sql",
                "--format",
                format,
                "-c",
                "SELECT REPEAT('x', 200000)",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{format}: {:?}", output.status);
        assert!(output.stderr.is_empty(), "{format}: {:?}", output.stderr);
    }
}

#[test]
fn cli_local_format_jsonl_and_ndjson_emit_unescaped_variant_json() {
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    let jsonl_input = dir.join("events.jsonl");
    std::fs::write(
        &jsonl_input,
        concat!(
            r#"{"id":1,"service":"checkout","meta":{"region":"us","latency_ms":12}}"#,
            "\n",
            r#"{"id":2,"service":"search","meta":{"region":"eu","latency_ms":45}}"#,
            "\n",
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_goose");
    let sql = format!(
        "SELECT id, service, meta FROM '{}' ORDER BY id",
        jsonl_input.display()
    );

    for fmt in ["jsonl", "ndjson"] {
        let out = Command::new(bin)
            .args([sql.as_str(), "--format", fmt])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "goose --format {fmt} failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).unwrap();
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected exactly 2 JSONL lines for --format {fmt}: {stdout}"
        );

        let r0: Value = serde_json::from_str(lines[0]).unwrap();
        let r1: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(r0["id"], 1);
        assert_eq!(r0["service"], "checkout");
        // Variant must be emitted as a native JSON object, NEVER a double-escaped JSON string!
        assert!(
            r0["meta"].is_object(),
            "expected Variant column as raw JSON object, got {:?}",
            r0["meta"]
        );
        assert_eq!(r0["meta"]["region"], "us");
        assert_eq!(r0["meta"]["latency_ms"], 12);

        assert_eq!(r1["id"], 2);
        assert_eq!(r1["service"], "search");
        assert_eq!(r1["meta"]["region"], "eu");
        assert_eq!(r1["meta"]["latency_ms"], 45);
    }
}

#[test]
fn cli_remote_format_jsonl_and_ndjson_stream_clean_objects() {
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    let jsonl_input = dir.join("items.jsonl");
    std::fs::write(
        &jsonl_input,
        concat!(
            r#"{"id":10,"payload":{"ok":true,"tags":["fast","open"]}}"#,
            "\n",
            r#"{"id":20,"payload":{"ok":false,"tags":["retry"]}}"#,
            "\n",
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_goose");
    let cfg_home = dir.join("cfg_home");
    std::fs::create_dir_all(&cfg_home).unwrap();
    let mut server = Command::new(bin);
    server
        .env("XDG_CONFIG_HOME", &cfg_home)
        .env("HOME", &cfg_home);
    let (srv, url) = start_server(server, &[dir.to_str().unwrap()]);

    let sql = format!(
        "SELECT id, payload FROM '{}' ORDER BY id",
        jsonl_input.display()
    );
    let submit = Command::new(bin)
        .env("XDG_CONFIG_HOME", &cfg_home)
        .env("HOME", &cfg_home)
        .args(["sql", "--endpoint", &url, "-c", &sql, "--format", "jsonl"])
        .output()
        .unwrap();
    drop(srv);

    assert!(
        submit.status.success(),
        "goose sql --format jsonl failed: stderr={}",
        String::from_utf8_lossy(&submit.stderr)
    );
    let stdout = String::from_utf8(submit.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 2, "expected 2 JSONL lines: {stdout}");
    let r0: Value = serde_json::from_str(lines[0]).unwrap();
    let r1: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(r0["id"], 10);
    assert!(r0["payload"].is_object());
    assert_eq!(r0["payload"]["ok"], true);
    assert_eq!(r1["id"], 20);
    assert_eq!(r1["payload"]["tags"][0], "retry");
}

#[test]
fn cli_format_jsonl_disambiguates_duplicate_columns_without_dropping_data() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    // Simple duplicate aliases and collision with an existing suffixed column name.
    let queries = [
        ("SELECT 1 AS a, 2 AS a", r#"{"a":1,"a_1":2}"#),
        (
            "SELECT 1 AS a, 2 AS a_1, 3 AS a",
            r#"{"a":1,"a_1":2,"a_2":3}"#,
        ),
        (
            "SELECT 1 AS a, 2 AS a, 3 AS a_1",
            r#"{"a":1,"a_2":2,"a_1":3}"#,
        ),
        (
            "SELECT * FROM (SELECT 10 AS id, 'left' AS tag) l JOIN (SELECT 10 AS id, 'right' AS tag) r ON l.id = r.id",
            r#"{"id":10,"tag":"left","id_1":10,"tag_1":"right"}"#,
        ),
    ];

    for (sql, expected) in queries {
        let out = Command::new(bin)
            .env("HOME", dir)
            .env("XDG_CONFIG_HOME", dir)
            .args(["sql", "--no-workspace", "--format", "jsonl", "-c", sql])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "query `{sql}` failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).unwrap();
        let line = stdout.trim();
        assert_eq!(line, expected, "unexpected JSONL for `{sql}`");
        let parsed: Value = serde_json::from_str(line).unwrap();
        assert!(parsed.is_object(), "line must parse as JSON object: {line}");
    }
}

#[test]
fn cli_drop_view_if_exists_handles_missing_workspace_and_temp_views() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    // Dropping a nonexistent view with IF EXISTS must succeed cleanly.
    let missing = Command::new(bin)
        .env("HOME", dir)
        .env("XDG_CONFIG_HOME", dir)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "DROP VIEW IF EXISTS nonexistent_v",
        ])
        .output()
        .unwrap();
    assert!(
        missing.status.success(),
        "DROP VIEW IF EXISTS failed: stderr={}",
        String::from_utf8_lossy(&missing.stderr)
    );

    // Dropping a workspace view with IF EXISTS twice is idempotent.
    let ws_view = Command::new(bin)
        .env("HOME", dir)
        .env("XDG_CONFIG_HOME", dir)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "CREATE VIEW v AS SELECT 42 AS x; DROP VIEW IF EXISTS v; DROP VIEW IF EXISTS v",
        ])
        .output()
        .unwrap();
    assert!(
        ws_view.status.success(),
        "workspace DROP VIEW IF EXISTS failed: stderr={}",
        String::from_utf8_lossy(&ws_view.stderr)
    );

    // Dropping a TEMP VIEW via DROP VIEW IF EXISTS must actually remove it.
    let temp_view = Command::new(bin)
        .env("HOME", dir)
        .env("XDG_CONFIG_HOME", dir)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "CREATE TEMP VIEW tv AS SELECT 7 AS x; DROP VIEW IF EXISTS tv; SELECT * FROM tv",
        ])
        .output()
        .unwrap();
    assert!(
        !temp_view.status.success(),
        "selecting dropped TEMP VIEW must fail"
    );
    let stderr = String::from_utf8_lossy(&temp_view.stderr);
    assert!(
        !stderr.contains("Unknown view"),
        "must not treat IF EXISTS as view name: {stderr}"
    );
}
