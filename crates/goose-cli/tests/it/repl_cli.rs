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

use std::path::Path;
use std::process::Command;

use crate::common::CliFixture;
use crate::common::pipe;
use crate::common::start_server;

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(home)
        .env("HOME", home)
        .env("COLUMNS", "120")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS");
    crate::common::clear_agent_env(&mut cmd);
    cmd
}

#[test]
fn csv_pipeline_preserves_empty_text_and_null() {
    let home = CliFixture::new();
    let csv = pipe(
        command(&home.0),
        &["--format", "csv", "SELECT '' AS e, NULL AS n"],
        "",
    );
    assert_eq!(csv, "e,n\n\"\",\n");
    let json = pipe(
        command(&home.0),
        &["--format", "jsonl", "SELECT * FROM read_csv('-')"],
        &csv,
    );
    assert_eq!(json.trim(), r#"{"e":"","n":null}"#);
}

#[test]
fn explain_and_scripts_emit_complete_json_records() {
    let home = CliFixture::new();
    let plan = pipe(
        command(&home.0),
        &["--format", "jsonl", "EXPLAIN SELECT 42"],
        "",
    );
    assert_eq!(plan.lines().count(), 1);
    let plan: serde_json::Value = serde_json::from_str(&plan).unwrap();
    assert!(!plan["explain"].as_str().unwrap().is_empty());
    let script = pipe(
        command(&home.0),
        &["--format", "json", "EXPLAIN SELECT 42; SELECT 2 AS n"],
        "",
    );
    let records: Vec<serde_json::Value> = script
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(records.len(), 2);
    assert!(records[0]["rows"][0][0].is_string());
    assert_eq!(records[1]["rows"][0][0], 2);
}

#[test]
fn explain_preserves_multiline_text_in_markdown_and_agent_modes() {
    let home = CliFixture::new();
    let exprs = (0..20)
        .map(|i| format!("{i} AS explain_col_{i:02}_padding_segment"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("EXPLAIN VERBOSE SELECT {exprs}");

    let jsonl = pipe(command(&home.0), &["--format", "jsonl", &sql], "");
    assert_eq!(jsonl.lines().count(), 1);
    let record: serde_json::Value = serde_json::from_str(&jsonl).unwrap();
    let expected_plan = record["explain"].as_str().unwrap();
    assert!(
        expected_plan.len() > 512,
        "test plan should exceed 512 chars, got {} bytes",
        expected_plan.len()
    );
    assert!(
        expected_plan.contains("explain_col_19_padding_segment"),
        "{expected_plan}"
    );

    for args in [vec!["--format", "markdown", &sql], vec!["--agent", &sql]] {
        let output = command(&home.0).args(&args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            stdout.lines().count() > 1,
            "{args:?}: expected multi-line plan, got:\n{stdout}"
        );
        assert!(
            stdout.len() > 512,
            "{args:?}: expected untruncated plan (>512 chars), got {} bytes:\n{stdout}",
            stdout.len()
        );
        assert!(
            stdout.contains("explain_col_19_padding_segment"),
            "{args:?}: missing tail of plan:\n{stdout}"
        );
        assert!(
            !stdout.contains("\\n"),
            "{args:?}: plan should not escape newlines as \\n:\n{stdout}"
        );
        assert_eq!(stdout.trim_end(), expected_plan.trim_end());
    }
}

#[test]
fn embedded_cli_keeps_workspace_temp_tables_and_typed_stdin_in_one_session() {
    let home = CliFixture::new();
    let query =
        "use sample.tpch; CREATE TEMP TABLE t AS SELECT count(*) AS n FROM nation; SELECT n FROM t";
    let output = command(&home.0)
        .args(["sql", "--no-workspace", "--format", "jsonl", "-c", query])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .any(|line| line == r#"{"n":25}"#)
    );
    let data = pipe(
        command(&home.0),
        &[
            "sql",
            "--no-workspace",
            "--format",
            "jsonl",
            "-c",
            "SELECT sum(CAST(n AS BIGINT)) AS total FROM read_csv('-')",
        ],
        "n\n20\n22\n",
    );
    assert_eq!(data.trim(), r#"{"total":42}"#);
    let array = pipe(
        command(&home.0),
        &[
            "sql",
            "--no-workspace",
            "--format",
            "jsonl",
            "-c",
            "SELECT sum(n) AS total FROM '-'",
        ],
        "[\n  {\n   \"n\": 20\n },\n {\"n\": 22}\n]\n",
    );
    assert_eq!(array.trim(), r#"{"total":42}"#);
}

#[test]
fn local_workspace_reset_restores_the_startup_mount_and_warehouse() {
    let home = CliFixture::new();
    let startup = home.0.join("startup.toml");
    std::fs::write(
        &startup,
        "[defaults]\ncatalog='fixture'\n[catalogs.fixture]\ntype='sample'\ndataset='tpch'",
    )
    .unwrap();
    let db = home.0.join("test_warehouse");
    std::fs::create_dir(&db).unwrap();
    let output = pipe(
        command(&home.0),
        &[
            db.to_str().unwrap(),
            "-w",
            startup.to_str().unwrap(),
            "--format",
            "jsonl",
        ],
        "use main;\n.workspace reset\n.workspace show\nSELECT count(*) AS n FROM nation;\n",
    );
    assert!(output.contains("[catalogs.main]"), "{output}");
    assert!(output.contains("[catalogs.fixture]"), "{output}");
    assert!(output.contains(r#"{"n":25}"#), "{output}");
}

#[test]
fn positional_sql_runs_samples_with_an_empty_workspace() {
    let home = CliFixture::new();
    for sql in [
        "CALL sample_query('tpch', 6)",
        "EXPLAIN CALL sample_query('tpch', 6)",
        "CALL sample_query('telemetry', 1)",
        "CALL sample_query('market', 1)",
    ] {
        let output = command(&home.0)
            .current_dir(&home.0)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.stdout.is_empty(), "{sql}");
    }
}

#[test]
fn repl_catalog_commands_accept_aliases_and_qualified_identifiers() {
    let home = CliFixture::new();
    let db = home.0.join("test_catalog");
    std::fs::create_dir(&db).unwrap();
    let db = db.to_str().unwrap();
    let setup = command(&home.0)
        .args([
            db,
            "-c",
            "CREATE TABLE turtles USING GOOSE AS SELECT 42 AS age; CREATE TABLE dogs USING GOOSE AS SELECT 18 AS age;",
        ])
        .output()
        .unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let list = pipe(command(&home.0), &[db], ".tables;\n\\q;\n");
    assert!(list.contains("turtles") && list.contains("dogs"), "{list}");
    let filtered = pipe(
        command(&home.0),
        &[db, "--format", "jsonl"],
        "\\dt TURT%;\nexit;\n",
    );
    assert!(
        filtered.contains("turtles") && !filtered.contains("dogs"),
        "{filtered}"
    );
    let details = pipe(
        command(&home.0),
        &[db, "--format", "jsonl"],
        ".schema main.turtles;\n\\d main.turtles;\n.describe main.turtles;\n.summarize main.turtles;\n\\l;\nquit;\n",
    );
    assert_eq!(
        details.matches("\"column_name\":\"age\"").count(),
        4,
        "{details}"
    );
    assert!(details.contains("\"catalog_name\":\"main\""), "{details}");
}

#[test]
fn local_and_remote_repls_share_settings_and_output_destinations() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("it's a file.sql"), "SELECT 22 AS from_file;").unwrap();
    std::fs::create_dir(home.0.join("warehouse")).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["-d", "warehouse"]);
    let input = concat!(
        ".mode;\n.maxrows;\n.set max_width;\n.nullvalue;\n.headers;\n.timer;\n",
        ".perf;\n.explain;\n.set echo;\n.output;\n",
        ".mode tsv;\n.maxrows 1;\n.headers off;\n.nullvalue 'empty';\n",
        "SET max_recursion_depth = 20000;\nRESET max_recursion_depth;\n",
        ".output results.tsv;\nSELECT NULL AS n, 11 AS v;\n",
        ".once 'once file.tsv';\n.set echo on;\n\\i 'it''s a file.sql';\n.set echo off;\n",
        "SELECT v FROM (VALUES (33),(44),(55)) AS t(v) ORDER BY v;\n",
        ".output stdout;\n\\timing on;\nSELECT 66 AS answer;\n\\timing off;\n",
        ".headers on;\n.mode table;\n.set max_width 25;\n.perf export 'last profile.html' --no-sql;\n",
        "SELECT sum(v) AS value FROM (VALUES (38),(39)) t(v);\n.perf off;\n.perf on;\nSELECT 88;\n\\q;\n"
    );
    for args in [&["sql"][..], &["sql", "--connect", &endpoint][..]] {
        let result = pipe(command(&home.0), args, input);
        let report = home.0.join("last profile.html");
        let html = std::fs::read_to_string(&report).unwrap();
        let (_, data) = html
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        let profile: serde_json::Value =
            serde_json::from_str(data.split_once("</script>").unwrap().0).unwrap();
        assert!(profile["sql"].is_null());
        assert!(profile["profile"].to_string().contains("Agg"));
        std::fs::remove_file(report).unwrap();
        assert!(
            result.starts_with(
                "table\n0\nmax_width = auto\nNULL\non\noff\noff\noff\necho = off\nstdout\n"
            ),
            "{result}"
        );
        assert!(result.contains("66\n"));
        assert!(!result.contains("Time: "));
        assert!(
            result.contains("+---") && result.contains("value") && result.contains("77"),
            "{result}"
        );
        assert_eq!(
            std::fs::read_to_string(home.0.join("results.tsv")).unwrap(),
            "empty\t11\n33\n44\n55\n"
        );
        assert_eq!(
            std::fs::read_to_string(home.0.join("once file.tsv")).unwrap(),
            "SELECT 22 AS from_file\n22\n"
        );
    }
}

#[test]
fn repl_help_lists_sample_discovery_and_queries() {
    let home = CliFixture::new();
    let help = pipe(command(&home.0), &["sql"], ".help\n.quit\n");
    assert!(help.contains("\nSamples\n"), "{help}");
    for example in [
        "SELECT * FROM sample_datasets()",
        "SELECT * FROM sample_queries('telemetry')",
        "CALL sample_query('tpch', 6); SELECT * FROM sample.market.trades LIMIT 5;",
        "CALL load_sample('tpch', sf = 0.01)",
    ] {
        assert!(help.contains(example), "Missing {example}:\n{help}");
    }
}

#[test]
fn workspace_scaffolding_refuses_overwrite_and_uses_the_loaded_workspace() {
    let home = CliFixture::new();
    let created = command(&home.0)
        .args(["workspace", "init"])
        .output()
        .unwrap();
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let path = home.0.join("Goosefile.toml");
    let starter = std::fs::read_to_string(&path).unwrap();
    assert!(starter.contains("[catalogs.lake]"));
    let discovered = command(&home.0)
        .args(["sql", "--format", "jsonl", "-c", "SELECT 1 AS n"])
        .output()
        .unwrap();
    assert!(discovered.status.success(), "{discovered:?}");
    assert_eq!(
        String::from_utf8_lossy(&discovered.stdout).trim(),
        r#"{"n":1}"#
    );
    assert_eq!(
        String::from_utf8_lossy(&discovered.stderr).trim(),
        "workspace: ./Goosefile.toml (lake)"
    );
    for name in ["starter.json", "starter.yaml", "starter.yml"] {
        let result = command(&home.0)
            .args(["workspace", "init", name])
            .output()
            .unwrap();
        assert!(!result.status.success(), "{name}: {result:?}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("Goosefile.toml"),
            "{name}: {result:?}"
        );
    }
    for action in ["init", "check"] {
        let result = command(&home.0)
            .args(["workspace", action, "starter.toml"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
    }
    std::fs::write(&path, "# edited\n").unwrap();
    let second = command(&home.0)
        .args(["workspace", "init"])
        .output()
        .unwrap();
    assert!(!second.status.success());
    assert_eq!(std::fs::read_to_string(path).unwrap(), "# edited\n");
    let output = pipe(
        command(&home.0),
        &["sql", "--format", "jsonl"],
        ".workspace init 'example workspace.toml'\n.workspace load 'example workspace.toml'\nuse sample.tpch; SELECT count(*) AS countries FROM nation;\n",
    );
    assert!(output.contains(r#"{"countries":25}"#), "{output}");
    assert_eq!(
        std::fs::read_to_string(home.0.join("example workspace.toml")).unwrap(),
        starter
    );
    let removed = command(&home.0)
        .args(["serve", "--state-dir", "."])
        .output()
        .unwrap();
    assert!(!removed.status.success());
    assert!(String::from_utf8_lossy(&removed.stderr).contains("--state-dir"));
}

#[test]
fn connect_switches_local_and_remote_sessions_with_fresh_workspaces() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("local dir")).unwrap();
    std::fs::write(home.0.join("test token"), "fixture-token\n").unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["--token", "fixture-token"]);
    let input = format!(
        "CREATE TEMP TABLE private_rows AS SELECT 1 AS n;\n.connect {endpoint} --token-file 'test token'\nSELECT 42 AS remote_answer;\n.connect 'local dir'\nCREATE TABLE persistent USING GOOSE AS SELECT 7 AS n;\n.connect :memory:\nSELECT 9 AS memory_answer;\n.connect 'local dir'\nSELECT n FROM persistent;\n"
    );
    let output = pipe(
        command(&home.0),
        &["sql", "--no-workspace", "--format", "jsonl"],
        &input,
    );
    for row in [
        r#"{"remote_answer":42}"#,
        r#"{"memory_answer":9}"#,
        r#"{"n":7}"#,
    ] {
        assert!(output.contains(row), "{output}");
    }
    assert!(!output.contains("fixture-token"));
}

#[test]
fn temporal_sql_preserves_types_and_resolves_zone_aliases() {
    let home = CliFixture::new();
    let sql = "SELECT median(d) AS day, strftime(median(t) AT TIME ZONE 'US/Eastern',
                      '%a %b %e %I:%M %p') AS local_time
               FROM (VALUES (DATE '2024-01-01', CAST('2024-01-01 23:00' AS TIMESTAMP)),
                            (DATE '2024-01-03', CAST('2024-01-02 01:00' AS TIMESTAMP))) v(d, t)";
    let output = pipe(command(&home.0), &["--format", "csv", sql], "");
    assert_eq!(output, "day,local_time\n2024-01-02,Mon Jan  1 07:00 PM\n");
}

#[cfg(unix)]
#[test]
fn inline_terminal_keeps_wide_table_cells_aligned() {
    let home = CliFixture::new();
    let mut py_cmd = Command::new("python3");
    crate::common::clear_agent_env(&mut py_cmd);
    let result = py_cmd
        .args([
            "-B",
            "-c",
            r#"
import fcntl, os, pty, re, struct, sys, termios
sys.path.insert(0, sys.argv[1])
from repl_terminal import decode_utf8_prefix, strip_ansi, wait_for

pid, fd = pty.fork()
if pid == 0:
    fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 32, 120, 0, 0))
    os.execv(sys.argv[2], [sys.argv[2], "sql", "--no-workspace"])
try:
    data = bytearray()
    wait_for(fd, b"F1 Help", data, 0, plain=True)
    start = len(data)
    os.write(fd, "SELECT '北京市' AS city UNION ALL SELECT 'London';\r".encode())
    wait_for(fd, b"2 rows", data, start, plain=True)
    wait_for(fd, b"^S export", data, start, plain=True)
    screen = decode_utf8_prefix(strip_ansi(bytes(data[start:])))
    city = re.search(r"│ 北京市( +)│", screen)
    assert city and f"│ London{city[1]}│" in screen, screen
finally:
    os.close(fd)
    os.waitpid(pid, 0)
"#,
        ])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it"))
        .arg(env!("CARGO_BIN_EXE_goose"))
        .current_dir(&home.0)
        .env("HOME", &home.0)
        .env("TERM", "xterm-256color")
        .env("GOOSE_HISTORY", "off")
        .env_remove("GOOSE_CONNECT")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[cfg(unix)]
#[test]
fn tui_restores_terminal_modes_and_exits_cleanly_on_sigterm() {
    let home = CliFixture::new();
    let mut py_cmd = Command::new("python3");
    crate::common::clear_agent_env(&mut py_cmd);
    let result = py_cmd
        .args([
            "-B",
            "-c",
            r#"
import errno, fcntl, os, pty, select, signal, struct, sys, termios, time
sys.path.insert(0, sys.argv[1])
from repl_terminal import wait_for, respond_terminal_queries

pid, fd = pty.fork()
if pid == 0:
    fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 32, 120, 0, 0))
    os.execv(sys.argv[2], [sys.argv[2], "sql", "--no-workspace"])
try:
    data = bytearray()
    wait_for(fd, b"F1 Help", data, 0, plain=True)
    # Confirm raw mode was entered before signaling.
    before = termios.tcgetattr(fd)
    assert (before[3] & termios.ICANON) == 0, f"expected raw mode active before SIGTERM: {before[3]:#x}"

    mark = len(data)
    os.kill(pid, signal.SIGTERM)

    deadline = time.monotonic() + 10
    status = None
    while time.monotonic() < deadline:
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                chunk = b""
            if chunk:
                respond_terminal_queries(fd, chunk)
                data.extend(chunk)
        done, st = os.waitpid(pid, os.WNOHANG)
        if done:
            status = st
            pid = None
            break
    assert status is not None, "TUI did not exit promptly after SIGTERM"
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"expected clean exit 0, got status={status}"

    after = termios.tcgetattr(fd)
    assert (after[3] & termios.ICANON) != 0, f"raw mode leaked after SIGTERM: lflag={after[3]:#x}"
    assert (after[3] & termios.ECHO) != 0, f"ECHO not restored after SIGTERM: lflag={after[3]:#x}"
    tail = bytes(data[mark:])
    assert b"\x1b[?2004l" in tail, f"missing DisableBracketedPaste after SIGTERM: {tail!r}"
    assert b"\x1b[?25h" in tail, f"missing Show cursor after SIGTERM: {tail!r}"
finally:
    os.close(fd)
    if pid is not None:
        try:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
        except ProcessLookupError:
            pass
"#,
        ])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it"))
        .arg(env!("CARGO_BIN_EXE_goose"))
        .current_dir(&home.0)
        .env("HOME", &home.0)
        .env("TERM", "xterm-256color")
        .env("GOOSE_HISTORY", "off")
        .env_remove("GOOSE_CONNECT")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[cfg(unix)]
#[test]
fn real_terminal_switches_backend_continues_blocks_and_erases_progress() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &[
            "--allow-local-paths",
            "--scale-out-threshold",
            "1B",
            "--threads",
            "2",
        ],
    );
    let _workers = ["progress-1", "progress-2"].map(|id| {
        crate::common::ServerGuard(
            command(&home.0)
                .args([
                    "worker",
                    "--join",
                    &endpoint,
                    "--id",
                    id,
                    "--allow-local-paths",
                    "--threads",
                    "2",
                    "--direct-bind",
                    "127.0.0.1:0",
                ])
                .spawn()
                .unwrap(),
        )
    });
    let mut py_cmd = Command::new("python3");
    py_cmd
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/it/repl_terminal.py"
        ))
        .args([env!("CARGO_BIN_EXE_goose"), &endpoint])
        .current_dir(&home.0)
        .env("HOME", &home.0)
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG");
    crate::common::clear_agent_env(&mut py_cmd);
    let result = py_cmd.output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn local_and_remote_sql_errors_point_to_the_submitted_source() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("warehouse")).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["-d", "warehouse"]);
    for remote in [None, Some(endpoint.as_str())] {
        for (script, expected) in [
            (
                "SELECT 1;\nSELECT 2;\nSELECT 3;\r\n\tSELECT '雪', 1 + )",
                &[
                    "bad.sql:4:18",
                    "4 |     SELECT '雪', 1 + )",
                    "|                      ^",
                ][..],
            ),
            (
                "SELECT count(*),\n  n FROM (SELECT 1 AS n) t",
                &[
                    "bad.sql:2:3",
                    "2 |   n FROM",
                    "|   ^",
                    "must appear in GROUP BY",
                ],
            ),
            (
                "SELECT col->>'key'",
                &["bad.sql:1:11", "^^^", "SELECT col->>'key'"],
            ),
            (
                "SELECT 1 +",
                &[
                    "bad.sql:1:11",
                    "1 | SELECT 1 +",
                    "|           ^ expected here",
                ],
            ),
            (
                "SELECT 1;\nSELECT '雪',\n  DATE 'bad'",
                &["T0103", "bad.sql:3:8", "3 |   DATE 'bad'", "^^^^^"],
            ),
            (
                "SELECT CASE\n WHEN TRUE THEN 1\n ELSE '错' END",
                &[
                    "T0101",
                    "bad.sql:3:7",
                    "- has type Int64",
                    "^^^^ has type Utf8",
                ],
            ),
        ] {
            std::fs::write(home.0.join("bad.sql"), script).unwrap();
            let mut cli = command(&home.0);
            cli.args(["sql", "--no-workspace", "-f", "bad.sql"]);
            if let Some(endpoint) = remote {
                cli.args(["--connect", endpoint]);
            }
            let output = cli.output().unwrap();
            assert_eq!(output.status.code(), Some(1));
            let diagnostic = String::from_utf8(output.stderr).unwrap();
            if remote.is_none() && script.contains("->>") {
                assert!(
                    diagnostic.contains("CAST(JSON_EXTRACT(col, '$.key') AS VARCHAR)"),
                    "{diagnostic}"
                );
            }
            let title = diagnostic.lines().next().unwrap();
            assert!(
                !title.contains(" at Line: ") && !title.contains(" at line "),
                "{diagnostic}"
            );
            for expected in expected {
                assert!(
                    diagnostic.contains(expected),
                    "missing {expected:?}: {diagnostic}"
                );
            }
            assert!(!diagnostic.contains('\x1b'));
        }
    }
}

#[test]
fn errors_omit_source_that_contains_credentials() {
    let home = CliFixture::new();
    let output = command(&home.0)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "SELECT 'https://example.invalid/?access_token=private-example', )",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let detail = String::from_utf8(output.stderr).unwrap();
    assert!(detail.contains("SQL:1:"), "{detail}");
    assert!(!detail.contains("private-example"));
}

fn run_piped_script(mut cli: Command, input: &[u8]) -> std::process::Output {
    use std::io::Write;
    use std::process::Stdio;
    let mut cli = cli
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    cli.stdin.take().unwrap().write_all(input).unwrap();
    cli.wait_with_output().unwrap()
}

#[test]
fn piped_sql_stops_on_first_error() {
    let home = CliFixture::new();
    for input in ["SELEC 1;\nSELECT 2;\n", "SELEC 1; SELECT 2;\n"] {
        let result = run_piped_script(command(&home.0), input.as_bytes());
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert!(!result.stderr.is_empty());
    }
}

#[test]
fn read_continues_after_statement_error() {
    let home = CliFixture::new();
    std::fs::write(
        home.0.join("mixed.sql"),
        "SELECT * FROM not_exist;\nSELECT 1 a;",
    )
    .unwrap();
    let mut cli = command(&home.0);
    cli.args(["sql", "--no-workspace", "--format", "jsonl"]);
    let result = run_piped_script(cli, b".read mixed.sql\n");
    assert_eq!(result.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&result.stderr).contains("not_exist"));
    assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), r#"{"a":1}"#);
}

#[test]
fn piped_read_reports_file_error_once_and_stops() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("broken.sql"), "SELECT 1;\n SELECT 2 + )").unwrap();
    let mut cli = command(&home.0);
    cli.args(["sql", "--no-workspace", "--format", "jsonl"]);
    let result = run_piped_script(cli, b".read broken.sql\nSELECT 42 AS answer;\n");
    assert_eq!(result.status.code(), Some(1));
    let diagnostic = String::from_utf8(result.stderr).unwrap();
    assert_eq!(
        diagnostic.matches("broken.sql:2:13").count(),
        1,
        "{diagnostic}"
    );
    let stdout = String::from_utf8(result.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1);
    assert!(!stdout.contains("answer"));
}

#[test]
fn settings_keep_credentials_with_the_named_coordinator() {
    let fixture = CliFixture::new();
    let user_dir = fixture.0.join("config/goose");
    std::fs::create_dir_all(&user_dir).unwrap();
    std::fs::write(
        user_dir.join("goose.toml"),
        "[client]\nconnect='private'\n[connection.private]\nendpoint='https://a.invalid'\ntoken_file='a.token'\n[connection.public]\nendpoint='https://b.invalid'",
    )
    .unwrap();
    let explicit = fixture.0.join("explicit.toml");
    let run = |args: &[&str]| {
        command(&fixture.0)
            .env("XDG_CONFIG_HOME", fixture.0.join("config"))
            .env_remove("GOOSE_CONNECT")
            .env_remove("GOOSE_NO_CONFIG")
            .env_remove("GOOSE_CONFIG")
            .args(args)
            .output()
            .unwrap()
    };
    // Project-local `./goose.toml` is ignored (4-layer precedence: defaults < user < --config <
    // env/CLI).
    std::fs::write(
        fixture.0.join("goose.toml"),
        "[client]\nformat='not-a-format'\n",
    )
    .unwrap();
    let local_ok = run(&["sql", "--connect", "public", "--format", "json"]);
    let _ = local_ok;
    for (invalid, reason) in [
        (
            "[connection.unknown]\nendpoint='https://b.invalid'\ntoken='forbidden-value'",
            "connection.unknown.token",
        ),
        (
            "[connection]\nprivate=['https://b.invalid','forbidden-value']",
            "connection.private: expected a named connection table",
        ),
    ] {
        std::fs::write(&explicit, invalid).unwrap();
        let report = run(&[
            "sql",
            "--config",
            explicit.to_str().unwrap(),
            "-c",
            "SELECT 1",
        ]);
        assert!(!report.status.success());
        let error = String::from_utf8(report.stderr).unwrap();
        assert!(error.contains(reason), "{error}");
        assert!(!error.contains("forbidden-value"));
    }
    let report = run(&[
        "sql",
        "--no-config",
        "--token",
        "forbidden-value",
        "SELECT 1",
    ]);
    let error = String::from_utf8(report.stderr).unwrap();
    assert!(!report.status.success());
    assert!(error.contains("Explicit credentials require"), "{error}");
    assert!(!error.contains("forbidden-value"));
}

#[test]
fn bare_command_and_timing_work_without_a_terminal() {
    let fixture = CliFixture::new();
    let bare = command(&fixture.0).output().unwrap();
    assert!(bare.status.success());
    let piped = pipe(command(&fixture.0), &[], "SELECT 42 AS n;\n");
    assert!(piped.contains("42"), "{piped}");
    let help = command(&fixture.0).arg("--help").output().unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8(help.stdout).unwrap();
    assert!(
        help_text.contains("GooseDB by GeeseLabs")
            && help_text.contains("sql")
            && help_text.contains("flock")
            && !help_text.contains("goose inspect")
    );
    std::fs::create_dir(fixture.0.join("events")).unwrap();
    let directory = command(&fixture.0).arg("./events").output().unwrap();
    assert!(!directory.status.success());
    assert!(
        String::from_utf8(directory.stderr)
            .unwrap()
            .contains("goose sql <directory>")
    );
    for fmt in ["table", "markdown", "json", "jsonl", "csv", "tsv"] {
        let output = command(&fixture.0)
            .args(["sql", "--timing", "--format", fmt, "SELECT 42 AS n"])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(!String::from_utf8(output.stdout).unwrap().contains("Time:"));
        assert!(String::from_utf8(output.stderr).unwrap().contains("Time:"));
    }
    let expanded_timing = command(&fixture.0)
        .args(["sql", "--timing", "-x", "SELECT 42 AS n"])
        .output()
        .unwrap();
    assert!(expanded_timing.status.success());
    assert!(
        !String::from_utf8(expanded_timing.stdout)
            .unwrap()
            .contains("Time:")
    );
    assert!(
        String::from_utf8(expanded_timing.stderr)
            .unwrap()
            .contains("Time:")
    );
    let off = command(&fixture.0)
        .env("GOOSE_TIMING", "1")
        .args(["sql", "--no-timing", "SELECT 1"])
        .output()
        .unwrap();
    assert!(off.status.success());
    assert!(!String::from_utf8(off.stderr).unwrap().contains("Time:"));
    let invalid = command(&fixture.0)
        .args(["sql", "nonsense"])
        .output()
        .unwrap();
    let error = String::from_utf8(invalid.stderr).unwrap();
    assert!(
        error.contains("command beginning with '.'") && error.contains("nonsense"),
        "{error}"
    );
}

#[test]
fn workspace_tools_keep_credentials_offline() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile");
    std::fs::write(
        &path,
        r#"[auth.sales]
type="s3"
secret_access_key.file="/missing-file-for-offline-test"
access_key_id.literal="literal-credential-canary"
[catalogs.files]
type="directory"
uri="s3://records/logs"
auth="sales"
"#,
    )
    .unwrap();
    let run = |args: &[&str]| {
        command(&home.0)
            .arg("workspace")
            .args(args)
            .output()
            .unwrap()
    };
    assert!(run(&["check"]).status.success());
    let plan = run(&["check", "--show", "--format", "json"]);
    assert!(plan.status.success());
    let text = String::from_utf8(plan.stdout).unwrap();
    assert!(!text.contains("literal-credential-canary"));
    assert!(text.contains("files"));
    let schema = run(&["check", "--schema"]);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&schema.stdout).unwrap()["properties"]["version"]
            ["const"],
        1
    );
}

#[test]
fn workspace_tools_check_and_report_declared_settings() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile");
    let run = |args: &[&str]| {
        command(&home.0)
            .arg("workspace")
            .args(args)
            .output()
            .unwrap()
    };
    std::fs::write(&path, "[defaults]\nstage_execution_mod = \"batch\"").unwrap();
    let check = run(&["check", "--format", "json"]);
    assert_eq!(check.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&check.stdout).unwrap();
    assert!(error["diagnostics"][0]["message"].is_string());
    std::fs::write(
        &path,
        "[defaults]\nread_only = true\n[limits]\ntimeout = \"30s\"\nmax_scan = \"100 MiB\"\n",
    )
    .unwrap();
    let plan = run(&["check", "--show", "--format", "json"]);
    let output: serde_json::Value = serde_json::from_slice(&plan.stdout).unwrap();
    assert_eq!(output["defaults"]["read_only"], true);
    assert_eq!(output["limits"]["timeout"], "30000ms");
    let text = String::from_utf8(run(&["check", "--show", "--format", "toml"]).stdout).unwrap();
    assert!(text.contains("read_only = true"));
}

#[test]
fn temporary_settings_restore_the_loaded_value() {
    let home = CliFixture::new();
    std::fs::write(
        home.0.join("Goosefile"),
        "[defaults]\ncatalog = \"first\"\n[catalogs.first]\ntype = \"sample\"\ndataset = \"tpch\"\n[catalogs.second]\ntype = \"sample\"\ndataset = \"market\"\n",
    )
    .unwrap();
    let result = pipe(
        command(&home.0),
        &["sql"],
        ".settings catalog\nuse second;\n.settings catalog\n.workspace reset\n.settings catalog\n",
    );
    assert_eq!(result.matches("catalog = \"first\"").count(), 2, "{result}");
    assert!(result.contains("catalog = \"second\""), "{result}");
}

#[test]
fn piped_workspace_declaration_and_query_share_a_line() {
    let home = CliFixture::new();
    let output = pipe(
        command(&home.0),
        &["sql", "--no-workspace", "--format", "jsonl"],
        "use sample.tpch; SELECT count(*) AS n FROM nation;\n.SETTINGS stage_execution_mode\n",
    );
    assert!(output.lines().any(|line| line == r#"{"n":25}"#), "{output}");
    assert!(
        output.contains("stage_execution_mode = auto (engine default)"),
        "{output}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn workspace_check_reports_a_full_stdout_without_panicking() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("Goosefile"), "unknown declaration\n").unwrap();
    for (format, status) in [("json", 2), ("text", 1)] {
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let output = command(&home.0)
            .args(["workspace", "check", "--format", format])
            .stdout(full)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(status), "{format}: {stderr}");
        assert!(!stderr.contains("panicked"), "{format}: {stderr}");
    }
}

#[test]
fn explain_json_prints_one_document() {
    let home = CliFixture::new();
    for (options, operator) in [("", "Explain"), ("ANALYZE VERBOSE ", "Execution Profile")] {
        let output = command(&home.0)
            .args([
                "sql",
                "--no-workspace",
                "-c",
                &format!("EXPLAIN {options}FORMAT JSON SELECT 1"),
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let json =
            goose_ir::variant::parse_json(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
        assert_eq!(
            json.as_ref().get_field("operator").unwrap().as_str(),
            Some(operator)
        );
    }
}

#[test]
fn workspace_online_reads_catalogs_and_binds_views_only_on_request() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile.toml");
    std::fs::write(&path, "[catalogs.events]\nuri='./data'\n").unwrap();
    let check = |flags: &[&str]| {
        command(&home.0)
            .args(["workspace", "check"])
            .args(flags)
            .output()
            .unwrap()
    };
    let missing_offline = check(&["--format", "json"]);
    assert!(!missing_offline.status.success());
    let missing_report: serde_json::Value =
        serde_json::from_slice(&missing_offline.stdout).unwrap();
    assert!(
        missing_report["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("events"),
        "{missing_report}"
    );
    let denied = check(&["--online", "--format", "json"]);
    assert!(!denied.status.success());
    let report: serde_json::Value = serde_json::from_slice(&denied.stdout).unwrap();
    assert!(
        report["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("events"),
        "{report}"
    );
    std::fs::create_dir(home.0.join("data")).unwrap();
    assert!(check(&[]).status.success());
    assert!(check(&["--online"]).status.success());
    std::fs::write(&path, "[views.bad]\nsql='SELECT * FROM absent_source'").unwrap();
    assert!(!check(&["--online"]).status.success());
    std::fs::write(
        &path,
        "[auth.local]\ntype='bearer'\ntoken.file='missing.txt'",
    )
    .unwrap();
    let auth = check(&[]);
    assert!(auth.status.success());
    assert!(String::from_utf8_lossy(&auth.stdout).contains("-w Goosefile.toml"));
    assert!(!check(&["--online"]).status.success());
    std::fs::write(&path, "[catalogs.events]\nuri='./data'\nread_only=false").unwrap();
    let result = check(&["--format", "json"]);
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["valid"], true);
    assert!(report["note"].as_str().unwrap().contains("read-only"));
    std::fs::write(
        &path,
        "[tables.events]\nuri='./data'\n[views.Events]\nsql='SELECT 1'",
    )
    .unwrap();
    let collision = check(&["--format", "json"]);
    assert!(!collision.status.success());
    assert!(
        String::from_utf8_lossy(&collision.stdout)
            .contains("Invalid or conflicting workspace relation")
    );
}

#[test]
fn workspace_plan_and_save_preserve_sources_and_reject_embedded_credentials() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("data")).unwrap();
    let run = |args: &[&str]| {
        command(&home.0)
            .arg("workspace")
            .args(args)
            .output()
            .unwrap()
    };
    std::fs::write(home.0.join("base.toml"), "[catalogs.raw]\nuri='./data'\n[auth.storage]\ntype='bearer'\ntoken.env='TEST_SOURCE_TOKEN'").unwrap();
    std::fs::write(
        home.0.join("Goosefile.toml"),
        "include=['base.toml']\n[profiles.qa.catalogs.raw]\ndescription='orders'",
    )
    .unwrap();
    let result = run(&["check", "--show", "--profile", "qa", "--format", "json"]);
    assert!(result.status.success(), "{result:?}");
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["catalogs"]["raw"]["description"], "orders");
    assert!(
        report["sources"]["/catalogs/raw/description"]
            .as_str()
            .unwrap()
            .contains("profile qa")
    );
    assert!(
        report["sources"]["/auth/storage/token/env"]
            .as_str()
            .unwrap()
            .ends_with("base.toml")
    );
    // Removed `workspace plan`/`save`/`schema` subcommands are rejected.
    for removed in ["plan", "save", "schema"] {
        assert!(
            !run(&[removed]).status.success(),
            "expected {removed} to fail"
        );
    }
    // Resolved TOML preview works via `workspace check --show --format toml`.
    let toml_show = run(&["check", "--show", "--profile", "qa", "--format", "toml"]);
    assert!(toml_show.status.success(), "{toml_show:?}");
    let text = String::from_utf8(toml_show.stdout).unwrap();
    assert!(
        text.contains("TEST_SOURCE_TOKEN") && text.contains("orders") && !text.contains("include")
    );
}

#[test]
fn workspace_session_save_roundtrips_active_catalogs_views_and_settings() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("my data")).unwrap();
    std::fs::write(home.0.join("my data/sales.csv"), "id\n1\n2\n").unwrap();
    let commands = "ATTACH 'my data' AS lake; USE lake; CREATE VIEW totals AS SELECT count(*) AS n FROM lake.sales;";
    let out = pipe(
        command(&home.0),
        &["sql", "--no-workspace", "--format", "jsonl"],
        &format!("{commands}\n.workspace save\n"),
    );
    assert!(out.contains("Saved"), "{out}");
    let content = std::fs::read_to_string(home.0.join("Goosefile.toml")).unwrap();
    assert!(
        content.contains("lake") && content.contains("totals"),
        "{content}"
    );
    let result = command(&home.0)
        .args([
            "sql",
            "-w",
            "Goosefile.toml",
            "--format",
            "jsonl",
            "-c",
            "SELECT * FROM totals",
        ])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), r#"{"n":2}"#);
}

#[test]
fn workspace_online_contacts_remote_catalogs_only_for_explicit_files() {
    let home = CliFixture::new();
    let server_ws = home.0.join("server.toml");
    std::fs::write(
        &server_ws,
        "[catalogs.prod]\ntype='sample'\ndataset='tpch'\n",
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &[
            "--token",
            "fixture-token",
            "-w",
            server_ws.to_str().unwrap(),
        ],
    );
    std::fs::write(
        home.0.join("Goosefile.toml"),
        format!(
            "[auth.prod_token]\ntype='bearer'\ntoken.env='GOOSE_FIXTURE_TOKEN'\n\n[catalogs.prod]\ntype='remote'\nendpoint='{endpoint}'\nauth='prod_token'\n"
        ),
    )
    .unwrap();
    let run = |args: &[&str]| {
        command(&home.0)
            .env("GOOSE_FIXTURE_TOKEN", "fixture-token")
            .env_remove("GOOSE_NO_CONFIG")
            .env_remove("GOOSE_CONFIG")
            .env_remove("GOOSE_CONNECT")
            .args(["workspace", "check", "--online"])
            .args(args)
            .output()
            .unwrap()
    };
    let implicit = run(&[]);
    assert!(!implicit.status.success());
    assert!(
        String::from_utf8_lossy(&implicit.stderr).contains("explicitly"),
        "{implicit:?}"
    );
    let explicit = run(&["Goosefile.toml"]);
    assert!(explicit.status.success(), "{explicit:?}");

    // Auto-discovered Goosefile in CWD cannot redirect SQL or read host auth without `-w`.
    let untrusted_sql = command(&home.0)
        .env("GOOSE_FIXTURE_TOKEN", "fixture-token")
        .args(["sql", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!untrusted_sql.status.success());
    assert!(
        String::from_utf8_lossy(&untrusted_sql.stderr).contains("-w"),
        "{untrusted_sql:?}"
    );
    let trusted_sql = command(&home.0)
        .env("GOOSE_FIXTURE_TOKEN", "fixture-token")
        .args([
            "sql",
            "-w",
            "Goosefile.toml",
            "-c",
            "SELECT count(*) FROM prod.region",
        ])
        .output()
        .unwrap();
    assert!(trusted_sql.status.success(), "{trusted_sql:?}");
    assert!(
        String::from_utf8_lossy(&trusted_sql.stdout).contains('5'),
        "{trusted_sql:?}"
    );
}

#[test]
fn headerless_script_generation_via_dot_header_and_no_header_flag() {
    let home = CliFixture::new();
    let sql = concat!(
        "select 'create table t32k('\n",
        "union all\n",
        "select 'c'||CAST(value AS VARCHAR)||' int,' from generate_series(1,3) t(value)\n",
        "union all\n",
        "select 'c int)'\n",
        ";\n",
    );
    let expected = "create table t32k(\nc1 int,\nc2 int,\nc3 int,\nc int)\n";
    let script = home.0.join("gen.sql");
    std::fs::write(&script, sql).unwrap();

    // Default -f --format tsv includes the header row.
    let with_header = command(&home.0)
        .args(["-f", script.to_str().unwrap(), "--format", "tsv"])
        .output()
        .unwrap();
    assert!(with_header.status.success(), "{with_header:?}");
    assert_eq!(
        String::from_utf8(with_header.stdout).unwrap(),
        format!("create table t32k(\n{expected}")
    );

    // --no-header and --no-headers suppress the header in -f script mode.
    for flag in ["--no-header", "--no-headers"] {
        let output = command(&home.0)
            .args(["-f", script.to_str().unwrap(), "--format", "tsv", flag])
            .output()
            .unwrap();
        assert!(output.status.success(), "{flag}: {output:?}");
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            expected,
            "{flag}"
        );
    }

    // Piped REPL input supports `.headers off`.
    let piped = pipe(
        command(&home.0),
        &["sql", "--format", "tsv"],
        &format!(".headers off\n{sql}"),
    );
    assert_eq!(piped, expected);
}

#[test]
fn repl_expanded_cards_backslash_g_and_render_settings_work() {
    let home = CliFixture::new();
    let input = concat!(
        "SELECT 1 AS id, PARSE_JSON('{\"k\":42}') AS payload\\G\n",
        "\\x on\n",
        "SELECT 2 AS id, CAST(3.14159 AS DOUBLE) AS pi;\n",
        "\\x off\n",
        ".set float_digits 2\n",
        ".set show_types off\n",
        ".set max_col_width 10\n",
        ".nullvalue '-'\n",
        ".nullvalue default\n",
        ".set\n",
        "SELECT CAST(3.14159 AS DOUBLE) AS pi, NULL::INT AS empty_col;\n",
        "\\q\n",
    );
    let out = pipe(command(&home.0), &["sql", "--format", "table"], input);
    assert!(out.contains("──[ Row 1 ]"), "{out}");
    assert!(out.contains("  \"k\": 42"), "{out}");
    assert!(out.contains("float_digits = 2"), "{out}");
    assert!(out.contains("show_types = off"), "{out}");
    assert!(out.contains("max_col_width = 10"), "{out}");
    assert!(out.contains("null_value = NULL"), "{out}");
    assert!(out.contains("| 3.14 |      NULL |"), "{out}");
}

#[test]
fn ux_eval_polish_drop_view_if_exists_repl_hints_and_online_check() {
    let home = CliFixture::new();

    // 1. DROP VIEW IF EXISTS removes a session view and subsequent SELECT fails.
    let drop_out = command(&home.0)
        .args([
            "sql",
            "-c",
            "CREATE VIEW v AS SELECT 1 AS x; DROP VIEW IF EXISTS v; SELECT * FROM v;",
        ])
        .output()
        .unwrap();
    assert!(
        !drop_out.status.success(),
        "SELECT after DROP VIEW IF EXISTS must fail: {}",
        String::from_utf8_lossy(&drop_out.stdout)
    );
    let drop_err = String::from_utf8_lossy(&drop_out.stderr);
    assert!(drop_err.contains("not found"), "{drop_err}");

    // 2. REPL `.q` exits cleanly and unknown `\mode` suggests `.mode`.
    let q_out = pipe(command(&home.0), &["sql"], "SELECT 7 AS n;\n.q\n");
    assert!(q_out.contains("7"), "{q_out}");

    let typo = command(&home.0)
        .args(["sql"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::Write as _;
    typo.stdin
        .as_ref()
        .unwrap()
        .write_all(b"\\mode json\n.q\n")
        .unwrap();
    let typo_out = typo.wait_with_output().unwrap();
    let typo_err = String::from_utf8_lossy(&typo_out.stderr);
    assert!(typo_err.contains("Did you mean '.format'?"), "{typo_err}");

    // 3. REPL `.set` reports expanded/ascii and omits removed pager; `goose config` is removed.
    let repl_set = pipe(command(&home.0), &["sql"], ".set\n.q\n");
    assert!(repl_set.contains("expanded ="), "{repl_set}");
    assert!(repl_set.contains("ascii ="), "{repl_set}");
    assert!(!repl_set.contains("pager"), "{repl_set}");
    let cfg_show = command(&home.0).args(["config", "show"]).output().unwrap();
    assert!(!cfg_show.status.success());

    // 4. `--profile` without Goosefile gives an actionable hint.
    let no_gf = command(&home.0)
        .args(["sql", "--profile", "prod", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!no_gf.status.success());
    let no_gf_err = String::from_utf8_lossy(&no_gf.stderr);
    assert!(
        no_gf_err.contains("A profile requires a Goosefile") && no_gf_err.contains("-w"),
        "{no_gf_err}"
    );

    // 5. `workspace check --online` skips dormant profile auth and probes remote endpoint first.
    let data = home.0.join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("orders.csv"), "id,country\n1,US\n").unwrap();
    let gf = home.0.join("Goosefile.toml");
    std::fs::write(
        &gf,
        r#"version = 1

[defaults]
catalog = "raw"

[auth.prod_token]
type = "bearer"
token.env = "GOOSE_EVAL_MISSING_PROD_TOKEN"

[catalogs.raw]
type = "directory"
uri = "./data"
read_only = true

[views.us_orders]
sql = "SELECT * FROM raw.orders WHERE country = 'US'"

[profiles.prod.catalogs.raw]
type = "remote"
endpoint = "http://127.0.0.1:1"
auth = "prod_token"
"#,
    )
    .unwrap();
    let default_check = command(&home.0)
        .args(["workspace", "check", "--online", gf.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        default_check.status.success(),
        "default profile check should skip dormant prod_token: {}",
        String::from_utf8_lossy(&default_check.stderr)
    );

    let prod_check = command(&home.0)
        .env("GOOSE_EVAL_MISSING_PROD_TOKEN", "test-tok")
        .args([
            "workspace",
            "check",
            "--online",
            "--profile",
            "prod",
            gf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!prod_check.status.success());
    let prod_err = String::from_utf8_lossy(&prod_check.stderr);
    assert!(
        prod_err.contains("http://127.0.0.1:1"),
        "expected unreachable endpoint diagnostic before view binding, got: {prod_err}"
    );
}

#[test]
fn remote_catalog_queries_and_views_work_without_workspace_override_and_surface_authz() {
    let home = CliFixture::new();
    let data = home.0.join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("orders.csv"),
        "id,country,amount\n1,US,50\n2,US,150\n3,DE,200\n",
    )
    .unwrap();

    let server_ws = home.0.join("server_goosefile.toml");
    std::fs::write(
        &server_ws,
        format!(
            "[catalogs.raw]\ntype = \"directory\"\nuri = {:?}\nread_only = true\n",
            data.to_str().unwrap()
        ),
    )
    .unwrap();
    let server_cfg = home.0.join("server.toml");
    std::fs::write(
        &server_cfg,
        r#"
[auth]
default_deny = true

[auth.catalogs.raw]
allow_roles = ["analyst"]

[[auth.tokens]]
token = "analyst-token"
subject = "alice"
tenant = "team"
roles = ["analyst"]
scopes = ["query:read"]

[[auth.tokens]]
token = "guest-token"
subject = "bob"
tenant = "team"
roles = ["guest"]
scopes = ["query:read"]
"#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &[
            "--config",
            server_cfg.to_str().unwrap(),
            "-w",
            server_ws.to_str().unwrap(),
        ],
    );

    let client_gf = home.0.join("Goosefile.toml");
    std::fs::write(
        &client_gf,
        format!(
            r#"version = 1

[defaults]
catalog = "raw"

[auth.prod_token]
type = "bearer"
token.env = "GOOSE_REMOTE_EVAL_TOKEN"

[catalogs.raw]
type = "directory"
uri = {data_uri:?}
read_only = true

[views.us_orders]
sql = "SELECT * FROM orders WHERE country = 'US'"

[views.us_high]
sql = "SELECT * FROM us_orders WHERE amount >= 100"

[profiles.prod.catalogs.raw]
type = "remote"
endpoint = {endpoint:?}
auth = "prod_token"
"#,
            data_uri = data.to_str().unwrap(),
            endpoint = endpoint,
        ),
    )
    .unwrap();

    // 1. Standard query:read token (no workspace:override) can query unqualified tables & remote
    //    views.
    for (sql, expected) in [
        ("SELECT count(*) AS n FROM orders", r#"{"n":3}"#),
        ("SELECT count(*) AS n FROM raw.orders", r#"{"n":3}"#),
        ("SELECT count(*) AS n FROM us_orders", r#"{"n":2}"#),
        ("SELECT id, amount FROM us_high", r#"{"id":2,"amount":150}"#),
    ] {
        let out = command(&home.0)
            .env("GOOSE_REMOTE_EVAL_TOKEN", "analyst-token")
            .args([
                "sql",
                "-w",
                client_gf.to_str().unwrap(),
                "--profile",
                "prod",
                "--format",
                "jsonl",
                "-c",
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "remote query '{sql}' failed without workspace:override: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), expected);
    }

    // 2. `workspace check --online --profile prod` passes for authorized analyst token.
    let ok_check = command(&home.0)
        .env("GOOSE_REMOTE_EVAL_TOKEN", "analyst-token")
        .args([
            "workspace",
            "check",
            "--online",
            "--profile",
            "prod",
            client_gf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        ok_check.status.success(),
        "authorized online check should pass: {}",
        String::from_utf8_lossy(&ok_check.stderr)
    );

    // 3. Denied role (guest) surfaces real 403/access denied — never swallowed as Table not found.
    let denied_check = command(&home.0)
        .env("GOOSE_REMOTE_EVAL_TOKEN", "guest-token")
        .args([
            "workspace",
            "check",
            "--online",
            "--profile",
            "prod",
            client_gf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!denied_check.status.success());
    let denied_err = String::from_utf8_lossy(&denied_check.stderr);
    assert!(
        !denied_err.contains("not found"),
        "403 must not be masked as Table not found: {denied_err}"
    );
    assert!(
        denied_err.contains("403")
            || denied_err.to_ascii_lowercase().contains("denied")
            || denied_err.to_ascii_lowercase().contains("forbidden"),
        "expected access denied / 403, got: {denied_err}"
    );

    // 4. Invalid token surfaces 401 — never swallowed as Table not found.
    let unauth_check = command(&home.0)
        .env("GOOSE_REMOTE_EVAL_TOKEN", "wrong-token")
        .args([
            "workspace",
            "check",
            "--online",
            "--profile",
            "prod",
            client_gf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!unauth_check.status.success());
    let unauth_err = String::from_utf8_lossy(&unauth_check.stderr);
    assert!(
        !unauth_err.contains("not found"),
        "401 must not be masked as Table not found: {unauth_err}"
    );

    // 5. Broken remote view referencing nonexistent remote table fails with views.<name>.sql
    //    context.
    let bad_gf = home.0.join("BadViewGoosefile.toml");
    std::fs::write(
        &bad_gf,
        format!(
            r#"version = 1

[auth.prod_token]
type = "bearer"
token.env = "GOOSE_REMOTE_EVAL_TOKEN"

[catalogs.raw]
type = "remote"
endpoint = {endpoint:?}
auth = "prod_token"

[views.broken]
sql = "SELECT * FROM raw.does_not_exist"
"#,
            endpoint = endpoint,
        ),
    )
    .unwrap();
    let bad_view_check = command(&home.0)
        .env("GOOSE_REMOTE_EVAL_TOKEN", "analyst-token")
        .args(["workspace", "check", "--online", bad_gf.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!bad_view_check.status.success());
    let bad_view_err = String::from_utf8_lossy(&bad_view_check.stderr);
    assert!(
        bad_view_err.contains("views.broken.sql") && bad_view_err.contains("does_not_exist"),
        "expected remote view table-not-found error, got: {bad_view_err}"
    );
}

#[test]
fn cli_ux_details_jsonl_line_readonly_create_scope_list_and_export_confirm() {
    let home = CliFixture::new();

    // 1. Reading bad.jsonl reports the actual file line number (line 3), not line 1.
    let bad_jsonl = home.0.join("bad.jsonl");
    std::fs::write(&bad_jsonl, "{\"id\": 1}\n{\"id\": 2}\n{not valid json}\n").unwrap();
    let bad_read = command(&home.0)
        .args([
            "sql",
            "-c",
            &format!("SELECT * FROM '{}'", bad_jsonl.display()),
        ])
        .output()
        .unwrap();
    assert!(!bad_read.status.success());
    let bad_err = String::from_utf8_lossy(&bad_read.stderr);
    assert!(
        bad_err.contains("line 3"),
        "expected real file line 3 in JSONL error, got: {bad_err}"
    );

    // 2. Local `read_only = true` directory CREATE TABLE prioritizes read-only catalog error.
    let data = home.0.join("ro_data");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("orders.csv"), "id\n1\n").unwrap();
    let gf = home.0.join("RoGoosefile.toml");
    std::fs::write(
        &gf,
        format!(
            "[catalogs.raw]\ntype = \"directory\"\nuri = {:?}\nread_only = true\n",
            data.to_str().unwrap()
        ),
    )
    .unwrap();
    let ro_create = command(&home.0)
        .args([
            "sql",
            "-w",
            gf.to_str().unwrap(),
            "-c",
            "CREATE TABLE raw.hack (id INT)",
        ])
        .output()
        .unwrap();
    assert!(!ro_create.status.success());
    let ro_err = String::from_utf8_lossy(&ro_create.stderr);
    assert!(
        ro_err.to_ascii_lowercase().contains("read-only") && ro_err.contains("raw"),
        "expected read-only catalog error, got: {ro_err}"
    );
    assert!(
        !ro_err.contains("needs a storage target"),
        "must not fall through to storage target error: {ro_err}"
    );

    // 3. Unknown static token scope lists valid scopes.
    let bad_srv = home.0.join("bad_scope.toml");
    std::fs::write(
        &bad_srv,
        r#"[[auth.tokens]]
token = "tok"
subject = "ops"
tenant = "team"
scopes = ["bad:scope"]
"#,
    )
    .unwrap();
    let bad_scope = command(&home.0)
        .args(["serve", "--config", bad_srv.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!bad_scope.status.success());
    let scope_err = String::from_utf8_lossy(&bad_scope.stderr);
    for expected in [
        "query:read",
        "query:write",
        "cluster:admin",
        "workspace:override",
    ] {
        assert!(scope_err.contains(expected), "{scope_err}");
    }

    // 4. `goose sql --perf` runs cleanly and `--export` is removed in favor of `goose perf`.
    let perf_ok = command(&home.0)
        .args([
            "sql",
            "--no-workspace",
            "--perf",
            "--format",
            "json",
            "-c",
            "SELECT 1 AS n",
        ])
        .output()
        .unwrap();
    assert!(perf_ok.status.success(), "{perf_ok:?}");
    let out_html = home.0.join("report.html");
    let removed_export = command(&home.0)
        .args([
            "sql",
            "--no-workspace",
            "--perf",
            "--export",
            out_html.to_str().unwrap(),
            "-c",
            "SELECT 1 AS n",
        ])
        .output()
        .unwrap();
    assert!(!removed_export.status.success());
    assert!(!out_html.exists());
}

#[test]
fn copy_files_and_stdin_to_a_remote_catalog() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let home = CliFixture::new();
    let path = home.0.join("big.parquet");
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let values: Vec<_> = (0..8192i64)
        .map(|i| ScalarValue::Int64(i.wrapping_mul(6364136223846793005)))
        .collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch = RowVector::new(schema.clone(), vec![column]).unwrap();
    let mut writer = goose_io::StreamingParquetWriter::new(&path, &schema, 8192).unwrap();
    for _ in 0..384 {
        writer.write_batch(&batch).unwrap();
    }
    writer.finish().unwrap();
    assert!(path.metadata().unwrap().len() > 20 << 20);
    std::fs::write(
        home.0.join("server.toml"),
        format!(
            "[catalogs.lake]\ntype='iceberg'\nuri={}\nread_only=false",
            serde_json::json!(home.0.join("lake"))
        ),
    )
    .unwrap();
    let (_server, url) = start_server(
        command(&home.0),
        &[
            "-w",
            "server.toml",
            "--scratch-dir",
            "scratch",
            "--max-input-rows",
            "1",
        ],
    );
    pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--input",
            "raw=./big.parquet",
            "CREATE TABLE lake.ns.big AS SELECT * FROM raw",
        ],
        "",
    );
    let count = pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--format",
            "jsonl",
            "SELECT count(*) AS n FROM lake.ns.big",
        ],
        "",
    );
    assert_eq!(count.trim(), r#"{"n":3145728}"#);
    pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--input",
            "raw=-",
            "-c",
            "CREATE TABLE lake.ns.events AS SELECT * FROM raw",
        ],
        "id\n1\n2\n",
    );
    pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--input",
            "raw=-",
            "-c",
            "INSERT INTO lake.ns.events SELECT * FROM raw",
        ],
        "id\n3\n",
    );
    let count = pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--format",
            "jsonl",
            "SELECT count(*) AS n FROM lake.ns.events",
        ],
        "",
    );
    assert_eq!(count.trim(), r#"{"n":3}"#);
    let denied = command(&home.0)
        .args([
            "--connect",
            &url,
            "SELECT * FROM read_parquet('./big.parquet')",
        ])
        .output()
        .unwrap();
    let msg = String::from_utf8_lossy(&denied.stderr);
    assert!(msg.contains("--input"), "{msg}");
    pipe(
        command(&home.0),
        &[
            "-w",
            "server.toml",
            "--input",
            "raw=-",
            "-c",
            "CREATE OR REPLACE TABLE lake.ns.events AS SELECT * FROM raw",
        ],
        "id\n4\n",
    );
    pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--input",
            "raw=-",
            "-c",
            r#"CREATE TABLE lake.ns."order" AS SELECT * FROM raw"#,
        ],
        "id\n7\n8\n",
    );
    let count = pipe(
        command(&home.0),
        &[
            "--connect",
            &url,
            "--format",
            "jsonl",
            r#"SELECT count(*) AS n FROM lake.ns."order""#,
        ],
        "",
    );
    assert_eq!(count.trim(), r#"{"n":2}"#);
}
