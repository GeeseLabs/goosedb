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

//! Consolidated end-to-end integration tests for CLI/REPL/TUI polish contracts:
//! 1. Non-empty SVG profile export (`--perf-out` local/multi-stmt/remote & `.perf export`) with
//!    strict XML escaping.
//! 2. Zero open-pipe `stdin` hang on `goose ./file.parquet` and TTY-stdout `goose ./dir`,
//!    deterministic EOF / slow-pipe handling for non-TTY or explicit `--format` `goose ./dir`, and
//!    skipping internal `_catalog` / `_gooseflow` directories in inventory scans.
//! 3. Backslash shortcuts (`\h`, `\dn`, `\dv`, `\c`), bare `.connect` / `\c` parity, and bare `?`
//!    AI usage/setup hint.
//! 4. Ad-hoc `-C http://...` URL persistence in `recent_jobs.jsonl` for `--detach --tag` (`@<tag>`
//!    & `@last`) with `-C` override support.
//! 5. `invalid_request` error code for non-SQL CLI/TOML arguments and clean `0` exit code when an
//!    interactive TUI / TTY REPL session quits via `\q` / `.exit` / `Ctrl-D` after query errors.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::clear_agent_env;
use crate::common::pipe;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(root)
        .env("HOME", root)
        .env("XDG_CACHE_HOME", root.join(".cache"))
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_FORMAT")
        .env_remove("GOOSE_TIMING")
        .env_remove("GOOSE_AI_CMD");
    clear_agent_env(&mut cmd);
    cmd
}

fn assert_valid_nonzero_svg(svg_path: &Path) -> (usize, String) {
    let svg = fs::read_to_string(svg_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", svg_path.display()));
    assert!(svg.len() > 300, "unexpectedly tiny SVG:\n{svg}");
    let (_, after_h) = svg
        .split_once(r#"height=""#)
        .unwrap_or_else(|| panic!("missing height attr:\n{svg}"));
    let (h_str, _) = after_h.split_once('"').unwrap();
    let height: usize = h_str.parse().expect("numeric SVG height");
    assert!(height > 0, "SVG height must be > 0:\n{svg}");
    assert!(
        svg.contains(&format!(r#"viewBox="0 0 1200 {height}""#)),
        "viewBox must match height={height}:\n{svg}"
    );
    assert!(svg.starts_with("<svg ") && svg.trim_end().ends_with("</svg>"));
    assert_eq!(svg.matches("</svg>").count(), 1, "{svg}");
    (height, svg)
}

#[test]
fn svg_perf_export_open_pipe_dir_file_and_internal_dir_filtering() {
    let home = CliFixture::new();
    let root = &home.0;

    // 1. Directory layout with user data files alongside top-level and nested `_catalog` and
    //    `_gooseflow` directories, plus a CAS-only directory containing zero user files.
    let lake = root.join("lake_dir");
    fs::create_dir_all(lake.join("_catalog/main")).unwrap();
    fs::create_dir_all(lake.join("_gooseflow/runs")).unwrap();
    fs::create_dir_all(lake.join("nested/_catalog/ns")).unwrap();
    fs::create_dir_all(lake.join("nested/_gooseflow/checkpoints")).unwrap();
    fs::create_dir_all(lake.join("nested/mart")).unwrap();
    fs::write(lake.join("_catalog/main/orders.json"), r#"{"ptr":1}"#).unwrap();
    fs::write(lake.join("_gooseflow/runs/state.json"), r#"{"dag":"ok"}"#).unwrap();
    fs::write(lake.join("nested/_catalog/ns/t.json"), r#"{"ptr":2}"#).unwrap();
    fs::write(
        lake.join("nested/_gooseflow/checkpoints/cp.json"),
        r#"{"cp":1}"#,
    )
    .unwrap();
    fs::write(lake.join("nested/mart/events.csv"), "id,v\n1,a\n2,b\n").unwrap();
    fs::write(lake.join("_catalog_user.csv"), "k\n9\n").unwrap();

    let parquet_path = lake.join("sales.parquet");
    let gen_pq = goose(root)
        .args([
            "-c",
            &format!(
                "COPY (SELECT i AS id, 'row_' || CAST(i AS VARCHAR) AS label FROM generate_series(1, 5) t(i)) TO '{}' WITH (FORMAT PARQUET)",
                parquet_path.display()
            ),
        ])
        .output()
        .unwrap();
    assert!(
        gen_pq.status.success(),
        "{}",
        String::from_utf8_lossy(&gen_pq.stderr)
    );

    // 2. Closed empty pipe (EOF) on non-TTY / explicit `--format` `goose ./lake_dir`, `goose sql
    //    ./lake_dir`, and internal-only CAS dir resolves cleanly, while file preview (`goose
    //    ./lake_dir/sales.parquet`) never reads or blocks on an open unclosed stdin pipe. Open-pipe
    //    stdin with TTY stdout on directory targets is covered in the PTY test below.
    for dir_args in [
        &["./lake_dir", "--format", "jsonl"][..],
        &["sql", "./lake_dir", "--format", "jsonl"][..],
    ] {
        let (stdin_read, stdin_write) = std::io::pipe().unwrap();
        drop(stdin_write);
        let out = goose(root)
            .args(dir_args)
            .stdin(Stdio::from(stdin_read))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{dir_args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let rows: Vec<Value> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let names: Vec<&str> = rows.iter().map(|r| r["name"].as_str().unwrap()).collect();
        assert_eq!(
            names,
            [
                "_catalog_user.csv",
                "nested/mart/events.csv",
                "sales.parquet"
            ],
            "internal _catalog and _gooseflow directories must be skipped: {rows:?}"
        );
    }

    let (file_stdin_read, _keep_file_write_open) = std::io::pipe().unwrap();
    let file_out = goose(root)
        .args(["./lake_dir/sales.parquet", "--format", "jsonl"])
        .stdin(Stdio::from(file_stdin_read))
        .output()
        .unwrap();
    assert!(
        file_out.status.success(),
        "{}",
        String::from_utf8_lossy(&file_out.stderr)
    );
    let file_rows: Vec<Value> = String::from_utf8(file_out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(file_rows.len(), 5);
    assert_eq!(file_rows[0], json!({"id": 1, "label": "row_1"}));

    // Directory containing ONLY `_catalog` and `_gooseflow` has 0 user files and reports the
    // missing-SQL diagnostic on empty EOF stdin.
    let cas_only = root.join("cas_only");
    fs::create_dir_all(cas_only.join("_catalog/main")).unwrap();
    fs::create_dir_all(cas_only.join("_gooseflow")).unwrap();
    fs::write(cas_only.join("_catalog/main/t.json"), "{}").unwrap();
    fs::write(cas_only.join("_gooseflow/run.json"), "{}").unwrap();
    let (cas_stdin_read, cas_stdin_write) = std::io::pipe().unwrap();
    drop(cas_stdin_write);
    let cas_out = goose(root)
        .args(["./cas_only"])
        .stdin(Stdio::from(cas_stdin_read))
        .output()
        .unwrap();
    assert!(!cas_out.status.success());
    let cas_err = String::from_utf8(cas_out.stderr).unwrap();
    assert!(
        cas_err.starts_with("error [invalid_request]: A catalog directory needs SQL input."),
        "{cas_err}"
    );

    // TUI startup `ExploreDir` also skips `_catalog` and `_gooseflow`.
    {
        use goose_cli::test_utils::cli::OutputFormat;
        use goose_cli::test_utils::repl::ReplSettings;
        use goose_cli::test_utils::tui::FocusPane;
        use goose_cli::test_utils::tui::WorkbenchApp;

        let ctx = goose_ir::GlobalContext::builder_from_host().build();
        let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
        settings.editor.history_file = None;
        let mut cas_app = WorkbenchApp::new(
            "local:memory/default".into(),
            "local".into(),
            Vec::new(),
            Default::default(),
            settings.clone(),
            Some(&cas_only),
        );
        cas_app.apply_startup_explore_dir(0);
        assert_eq!(
            cas_app.focus,
            FocusPane::Prompt,
            "CAS-only directory with _catalog/_gooseflow must not open LOCAL FILES"
        );
    }

    // 3. Multi-statement local `--perf-out`, trivial `SELECT 1` `--perf-out`, and REPL `.perf
    //    export` (both normal and `--no-sql`) produce valid `height > 0` SVGs.
    let multi_svg_path = root.join("multi.svg");
    let multi_out = goose(root)
        .args([
            "--perf-out",
            multi_svg_path.to_str().unwrap(),
            "CREATE TEMP TABLE svg_t AS SELECT 1 AS id, '<a&b>' AS tag; SELECT id, tag FROM svg_t WHERE tag <> '\"q\"'",
        ])
        .output()
        .unwrap();
    assert!(
        multi_out.status.success(),
        "{}",
        String::from_utf8_lossy(&multi_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&multi_out.stderr).contains("Exported profile report:"),
        "{}",
        String::from_utf8_lossy(&multi_out.stderr)
    );
    let (_, multi_svg) = assert_valid_nonzero_svg(&multi_svg_path);
    assert!(multi_svg.contains("Operator wall time"), "{multi_svg}");
    assert!(
        multi_svg.contains("&lt;&gt;") && multi_svg.contains("&quot;q&quot;"),
        "{multi_svg}"
    );

    let trivial_svg_path = root.join("trivial.svg");
    let trivial_out = goose(root)
        .args(["--perf-out", trivial_svg_path.to_str().unwrap(), "SELECT 1"])
        .output()
        .unwrap();
    assert!(trivial_out.status.success());
    let (trivial_h, _) = assert_valid_nonzero_svg(&trivial_svg_path);
    assert!(trivial_h >= 70);

    let repl_svg_path = root.join("repl.svg");
    let repl_nosql_path = root.join("repl_nosql.svg");
    let repl_input = format!(
        ".perf export '{}'\nSELECT i FROM generate_series(1, 10) t(i) WHERE i < 5;\n.perf export --no-sql '{}'\nSELECT 'secret_svg_literal' AS s;\n\\q\n",
        repl_svg_path.display(),
        repl_nosql_path.display()
    );
    let _ = pipe(goose(root), &["sql"], &repl_input);
    let (_, repl_svg) = assert_valid_nonzero_svg(&repl_svg_path);
    assert!(repl_svg.contains("Operator wall time"), "{repl_svg}");
    assert!(repl_svg.contains("i &lt; 5"), "{repl_svg}");
    let (_, nosql_svg) = assert_valid_nonzero_svg(&repl_nosql_path);
    assert!(!nosql_svg.contains("secret_svg_literal"), "{nosql_svg}");
}

#[test]
fn remote_svg_adhoc_detach_tags_repl_aliases_and_error_codes() {
    let home = CliFixture::new();
    let root = &home.0;
    let (_server1, endpoint1) = start_server(goose(root), &[]);
    let (_server2, endpoint2) = start_server(goose(root), &[]);

    // 1. Remote `-C <url> --perf-out remote.svg` produces a rich non-zero-height SVG with XML
    //    escaping across `<>&"'`.
    let remote_svg_path = root.join("remote.svg");
    let remote_out = goose(root)
        .args([
            "-C",
            &endpoint1,
            "--perf-out",
            remote_svg_path.to_str().unwrap(),
            "SELECT COUNT(*) AS n FROM generate_series(1, 20) t(i) WHERE 'a&b<c>\"d''' <> ''",
        ])
        .output()
        .unwrap();
    assert!(
        remote_out.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_out.stderr)
    );
    let (_, remote_svg) = assert_valid_nonzero_svg(&remote_svg_path);
    assert!(remote_svg.contains("Operator wall time"), "{remote_svg}");
    assert!(
        remote_svg.contains("a&amp;b&lt;c&gt;&quot;d"),
        "{remote_svg}"
    );

    // 2. Ad-hoc `-C http://127.0.0.1:PORT --detach --tag my_etl` persists `endpoint` in
    //    `recent_jobs.jsonl` and resolves `job wait|show|result|cancel @<tag>` & `@last` without
    //    `-C`, while honoring an explicit `-C` override on `goose job`.
    let detach_out = goose(root)
        .args([
            "-C",
            &endpoint1,
            "--detach",
            "--tag",
            "my_etl",
            "SELECT 314 AS val",
        ])
        .output()
        .unwrap();
    assert!(
        detach_out.status.success(),
        "{}",
        String::from_utf8_lossy(&detach_out.stderr)
    );
    let job_id = String::from_utf8(detach_out.stdout)
        .unwrap()
        .trim()
        .to_owned();
    assert!(job_id.starts_with("job_"), "{job_id}");

    let history_path = root.join(".cache/goose/recent_jobs.jsonl");
    let history_raw = fs::read_to_string(&history_path).unwrap();
    let entry: Value = serde_json::from_str(history_raw.lines().last().unwrap()).unwrap();
    assert_eq!(entry["job_id"], job_id);
    assert_eq!(entry["tag"], "my_etl");
    assert_eq!(entry["endpoint"], endpoint1);
    assert!(entry.get("compute").is_none(), "{entry}");

    // Follow-up `wait`, `show`, and `result` on `@my_etl` and `@last` WITHOUT `-C`!
    let wait_out = goose(root)
        .args(["job", "wait", "@my_etl"])
        .output()
        .unwrap();
    assert!(
        wait_out.status.success(),
        "{}",
        String::from_utf8_lossy(&wait_out.stderr)
    );
    let wait_json: Value = serde_json::from_slice(&wait_out.stdout).unwrap();
    assert_eq!(wait_json["job_id"], job_id);
    assert_eq!(wait_json["state"], "SUCCEEDED");

    let show_out = goose(root)
        .args(["job", "show", "@my_etl", "--format", "json"])
        .output()
        .unwrap();
    assert!(show_out.status.success());
    let show_json: Value = serde_json::from_slice(&show_out.stdout).unwrap();
    assert_eq!(show_json["job_id"], job_id);

    for tag_ref in ["@my_etl", "@last"] {
        let res_out = goose(root)
            .args(["job", "result", tag_ref, "--format", "jsonl"])
            .output()
            .unwrap();
        assert!(
            res_out.status.success(),
            "{tag_ref}: {}",
            String::from_utf8_lossy(&res_out.stderr)
        );
        assert_eq!(
            String::from_utf8(res_out.stdout).unwrap().trim(),
            r#"{"val":314}"#
        );
    }

    // Local SQL `job('@my_etl')` also resolves and caches from the recorded ad-hoc endpoint!
    let local_job_fn = goose(root)
        .args([
            "--no-workspace",
            "--format",
            "jsonl",
            "SELECT val + 1 AS next_val FROM job('@my_etl')",
        ])
        .output()
        .unwrap();
    assert!(
        local_job_fn.status.success(),
        "{}",
        String::from_utf8_lossy(&local_job_fn.stderr)
    );
    assert_eq!(
        String::from_utf8(local_job_fn.stdout).unwrap().trim(),
        r#"{"next_val":315}"#
    );

    // Explicit `-C <endpoint2>` override on `goose job show @my_etl` targets `endpoint2` (where
    // `job_id` does not exist -> 404), proving `-C` overrides the recorded ad-hoc endpoint.
    let override_out = goose(root)
        .args(["-C", &endpoint2, "job", "show", "@my_etl"])
        .output()
        .unwrap();
    assert!(
        !override_out.status.success(),
        "explicit -C override to server2 must query server2 rather than server1"
    );

    // Detached job cancellation via `@to_cancel` without `-C`.
    let slow_detach = goose(root)
        .args([
            "-C",
            &endpoint1,
            "--detach",
            "--tag",
            "to_cancel",
            "SELECT SUM(a.i * b.i) FROM range(100000) a(i) CROSS JOIN range(100000) b(i)",
        ])
        .output()
        .unwrap();
    assert!(slow_detach.status.success());
    let cancel_out = goose(root)
        .args(["job", "cancel", "@to_cancel"])
        .output()
        .unwrap();
    assert!(
        cancel_out.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel_out.stderr)
    );

    // 3. Line-REPL `\h`, `\dn` (+ pattern), `\dv` (+ pattern), `\c` / bare `.connect`, `.exit`, and
    //    bare `?` AI usage/setup hint.
    let repl_script = format!(
        concat!(
            ".connect\n",
            "\\c\n",
            "\\dn\n",
            "\\dn sample.*\n",
            "CREATE TEMP VIEW v_orders AS SELECT 10 AS id;\n",
            "CREATE TEMP VIEW v_users AS SELECT 20 AS id;\n",
            "\\dv\n",
            "\\dv *orders*\n",
            "\\h \\dn\n",
            "?\n",
            "\\c {ep}\n",
            "\\c\n",
            "\\c local\n",
            ".connect\n",
            ".exit\n",
        ),
        ep = endpoint1
    );
    let repl_out = pipe(goose(root), &["sql", "--format", "jsonl"], &repl_script);
    assert!(
        repl_out.contains("local:memory/default"),
        "bare .connect / \\c must print active local target:\n{repl_out}"
    );
    let expected_remote = format!("remote:{}/default", endpoint1.trim_start_matches("http://"));
    assert!(
        repl_out.contains(&expected_remote),
        "bare \\c after connecting must print remote target {expected_remote}:\n{repl_out}"
    );
    assert!(
        repl_out.contains(r#""schema_name":"tpch""#),
        "\\dn sample.* must list sample schemas:\n{repl_out}"
    );
    assert_eq!(
        repl_out.matches(r#""view_name":"v_orders""#).count(),
        2,
        "\\dv and \\dv *orders* should both include v_orders:\n{repl_out}"
    );
    assert_eq!(
        repl_out.matches(r#""view_name":"v_users""#).count(),
        1,
        "\\dv *orders* must filter out v_users:\n{repl_out}"
    );
    assert!(
        repl_out.contains(".schemas [pattern]"),
        "\\h \\dn must print .schemas usage:\n{repl_out}"
    );
    assert!(
        repl_out.contains("? <question>") && repl_out.contains("GOOSE_AI_CMD"),
        "bare ? must print AI usage/setup hint:\n{repl_out}"
    );

    // Configured `GOOSE_AI_CMD` with bare `?` prints usage hint without spawning the command.
    let marker = root.join("ai_must_not_run");
    let mut ai_cmd = goose(root);
    ai_cmd.env(
        "GOOSE_AI_CMD",
        format!("touch '{}' && echo 'SELECT 1'", marker.display()),
    );
    let ai_bare_q = pipe(ai_cmd, &["sql"], "?\n\\q\n");
    assert!(
        ai_bare_q.contains("Usage: ? <question>") && ai_bare_q.contains("GOOSE_AI_CMD"),
        "{ai_bare_q}"
    );
    assert!(
        !marker.exists(),
        "bare `?` must never invoke GOOSE_AI_CMD subprocess"
    );

    // 4. Non-SQL CLI flag, `--config` TOML, and `-w` Goosefile errors emit `invalid_request` (while
    //    real SQL syntax errors continue to emit `sql_syntax_error`).
    let bad_cfg = root.join("bad_config.toml");
    fs::write(&bad_cfg, "[client]\nunknown_key = 123\n").unwrap();
    let bad_ws = root.join("bad_goosefile.toml");
    fs::write(&bad_ws, "[catalogs.bad]\ntype = 'not_a_catalog_type'\n").unwrap();

    for non_sql_args in [
        vec!["--idempotency-key", "", "SELECT 1"],
        vec!["--perf-out", "bad.txt", "SELECT 1"],
        vec!["-C", "no_such_named_conn", "SELECT 1"],
        vec!["--threads", "2", "-C", &endpoint1, "SELECT 1"],
        vec!["--config", bad_cfg.to_str().unwrap(), "SELECT 1"],
        vec!["-w", bad_ws.to_str().unwrap(), "SELECT 1"],
    ] {
        let human = goose(root).args(&non_sql_args).output().unwrap();
        assert!(!human.status.success(), "{non_sql_args:?}");
        let stderr = String::from_utf8(human.stderr).unwrap();
        assert!(
            stderr.starts_with("error [invalid_request]:"),
            "{non_sql_args:?} expected invalid_request, got:\n{stderr}"
        );

        let agent = goose(root)
            .arg("--agent")
            .args(&non_sql_args)
            .output()
            .unwrap();
        assert!(!agent.status.success(), "{non_sql_args:?}");
        let env_json: Value = serde_json::from_slice(&agent.stderr).unwrap_or_else(|e| {
            panic!(
                "{non_sql_args:?}: {e}\n{}",
                String::from_utf8_lossy(&agent.stderr)
            )
        });
        assert_eq!(
            env_json["error"]["code"], "invalid_request",
            "{non_sql_args:?}: {env_json}"
        );
    }

    let sql_err = goose(root).args(["-c", "SELECT FROM"]).output().unwrap();
    assert!(!sql_err.status.success());
    assert!(
        String::from_utf8_lossy(&sql_err.stderr).starts_with("error [sql_syntax_error]:"),
        "{}",
        String::from_utf8_lossy(&sql_err.stderr)
    );
}

#[cfg(unix)]
#[test]
fn pty_interactive_tui_and_dumb_repl_exit_zero_after_recovered_sql_errors_and_open_pipe_tty_stdout()
{
    let home = CliFixture::new();
    let root = &home.0;
    let csv = root.join("tiny.csv");
    fs::write(&csv, "id,name\n1,goose\n").unwrap();
    let cas_only = root.join("cas_only");
    fs::create_dir_all(cas_only.join("_catalog/main")).unwrap();
    fs::write(cas_only.join("_catalog/main/t.json"), "{}").unwrap();

    let driver = root.join("pty_exit_and_pipe_check.py");
    fs::write(
        &driver,
        r#"
import errno, fcntl, os, pty, re, select, signal, subprocess, struct, sys, termios, time

signal.signal(signal.SIGHUP, signal.SIG_DFL)
for k in ["ANTIGRAVITY_AGENT", "AI_AGENT", "CLAUDECODE", "CODEX_CI", "CURSOR_AGENT", "GOOSE_AGENT_MODE", "NO_COLOR"]:
    os.environ.pop(k, None)
os.environ["GOOSE_HISTORY"] = "off"
os.environ["GOOSE_NO_CONFIG"] = "true"

ANSI_CSI_RE = re.compile(rb"\x1b\[[0-9;?]*[ -/]*[@-~]")
ANSI_OSC_RE = re.compile(rb"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")

def strip_ansi(raw):
    return ANSI_OSC_RE.sub(b"", ANSI_CSI_RE.sub(b"", raw))

def reply_queries(fd, chunk):
    for _ in range(chunk.count(b"\x1b]11;?")):
        os.write(fd, b"\x1b]11;rgb:0e0e/0f0f/1212\x07")
    for _ in range(chunk.count(b"\x1b[6n")):
        os.write(fd, b"\x1b[1;1R")

def wait_for(fd, marker, buf, start, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if marker in strip_ansi(bytes(buf[start:])):
            return
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno == errno.EIO:
                    break
                raise
            if not chunk:
                break
            reply_queries(fd, chunk)
            buf.extend(chunk)
    tail = strip_ansi(bytes(buf[start:]))[-1000:]
    raise AssertionError(f"Missing {marker!r} in {tail!r}")

def wait_exit(child, fd, buf, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if select.select([fd], [], [], 0.03)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                chunk = b""
            if chunk:
                reply_queries(fd, chunk)
                buf.extend(chunk)
        done, status = os.waitpid(child, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
    raise AssertionError("child process did not exit within timeout")

binary, csv_path, dir_path, cas_dir_path = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]

# 1. Subprocess with open stdin=PIPE and TTY stdout (`goose ./tiny.csv`, `goose ./dir`, and
#    `goose ./cas_only`) must never block waiting for stdin bytes/EOF.
for target, expect_ok, marker in [
    (csv_path, True, b"goose"),
    (dir_path, True, b"tiny.csv"),
    (cas_dir_path, False, b"A catalog directory needs SQL input."),
]:
    master_fd, slave_fd = pty.openpty()
    proc = subprocess.Popen(
        [binary, target],
        stdin=subprocess.PIPE,
        stdout=slave_fd,
        stderr=slave_fd,
        close_fds=True,
    )
    os.close(slave_fd)
    out = bytearray()
    try:
        deadline = time.monotonic() + 10
        rc = None
        while time.monotonic() < deadline:
            if select.select([master_fd], [], [], 0.03)[0]:
                try:
                    chunk = os.read(master_fd, 65536)
                except OSError:
                    chunk = b""
                if chunk:
                    out.extend(chunk)
            rc = proc.poll()
            if rc is not None:
                while select.select([master_fd], [], [], 0.02)[0]:
                    try:
                        chunk = os.read(master_fd, 65536)
                    except OSError:
                        break
                    if not chunk:
                        break
                    out.extend(chunk)
                break
        if expect_ok:
            assert rc == 0, f"{target} exited {rc}: {out!r}"
        else:
            assert rc is not None and rc != 0, f"{target} unexpectedly exited {rc}: {out!r}"
        assert marker in out, f"missing {marker!r} for {target}: {out!r}"
    finally:
        proc.stdin.close()
        os.close(master_fd)

# 1b. Slow upstream pipe writers (> 50 ms probe budget) deterministically block for SQL when
#     stdout is non-TTY OR when `--format` is explicitly set (even on a TTY stdout), while a
#     closed empty pipe still renders the directory inventory cleanly.
delayed_proc = subprocess.Popen(
    [binary, dir_path, "--format", "jsonl"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    close_fds=True,
)
time.sleep(0.12)
delayed_out, delayed_err = delayed_proc.communicate(b"SELECT COUNT(*) AS n FROM tiny;\n", timeout=10)
assert delayed_proc.returncode == 0, f"delayed writer failed ({delayed_proc.returncode}): {delayed_err!r}"
assert delayed_out.strip() == b'{"n":1}', f"expected piped SQL output, got: {delayed_out!r}"

# Non-TTY stdout without explicit `--format` also blocks past 50 ms for slow upstream SQL.
delayed_pipe = subprocess.Popen(
    [binary, dir_path],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    close_fds=True,
)
time.sleep(0.12)
pipe_out, pipe_err = delayed_pipe.communicate(b"SELECT 919 AS slow_pipe_val;\n", timeout=10)
assert delayed_pipe.returncode == 0, f"delayed non-TTY pipe failed ({delayed_pipe.returncode}): {pipe_err!r}"
assert b"919" in pipe_out, f"expected piped SQL result, got: {pipe_out!r}"

# TTY stdout with explicit `--format jsonl` also blocks past 50 ms for slow upstream SQL.
master_fd, slave_fd = pty.openpty()
delayed_tty = subprocess.Popen(
    [binary, dir_path, "--format", "jsonl"],
    stdin=subprocess.PIPE,
    stdout=slave_fd,
    stderr=slave_fd,
    close_fds=True,
)
os.close(slave_fd)
tty_out = bytearray()
try:
    time.sleep(0.12)
    delayed_tty.stdin.write(b"SELECT COUNT(*) AS n FROM tiny;\n")
    delayed_tty.stdin.close()
    deadline = time.monotonic() + 10
    rc = None
    while time.monotonic() < deadline:
        if select.select([master_fd], [], [], 0.03)[0]:
            try:
                chunk = os.read(master_fd, 65536)
            except OSError:
                chunk = b""
            if chunk:
                tty_out.extend(chunk)
        rc = delayed_tty.poll()
        if rc is not None:
            while select.select([master_fd], [], [], 0.02)[0]:
                try:
                    chunk = os.read(master_fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                tty_out.extend(chunk)
            break
    assert rc == 0, f"delayed TTY+--format failed ({rc}): {tty_out!r}"
    assert b'{"n":1}' in tty_out, f"expected piped JSONL on TTY stdout, got: {tty_out!r}"
finally:
    os.close(master_fd)

# Closed empty pipe with explicit `--format jsonl` reaches EOF (0 bytes) and prints directory
# inventory rather than erroring or hanging.
empty_pipe = subprocess.Popen(
    [binary, dir_path, "--format", "jsonl"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    close_fds=True,
)
empty_out, empty_err = empty_pipe.communicate(b"", timeout=10)
assert empty_pipe.returncode == 0, f"empty pipe failed ({empty_pipe.returncode}): {empty_err!r}"
assert b'"name":"tiny.csv"' in empty_out, f"expected directory inventory on empty EOF pipe, got: {empty_out!r}"

# 2. Interactive TUI (`\q`, `.exit`, and `Ctrl-D`) exits 0 even after interactive SQL errors.
for quit_bytes in [b"\\q\r", b".exit\r", b"\x04"]:
    child, fd = pty.fork()
    if child == 0:
        try:
            os.environ["TERM"] = "xterm-256color"
            fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 32, 120, 0, 0))
            os.execv(binary, [binary, "sql", "--no-workspace"])
        finally:
            os._exit(127)
    data = bytearray()
    try:
        wait_for(fd, b"F1 Help", data, 0)
        s = len(data)
        os.write(fd, b"SELEC 1;\r")
        wait_for(fd, b"SQL parse error", data, s)
        s = len(data)
        os.write(fd, b"SELECT 77 AS recovered;\r")
        wait_for(fd, b"1 row", data, s)
        os.write(fd, quit_bytes)
        code = wait_exit(child, fd, data)
        child = None
        assert code == 0, f"expected TUI exit code 0 after {quit_bytes!r}, got {code}"
    finally:
        os.close(fd)
        if child is not None:
            try:
                os.kill(child, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(child, 0)

# 3. Interactive TERM=dumb PTY line-REPL also exits 0 on `\q` after displaying a SQL error.
child, fd = pty.fork()
if child == 0:
    try:
        os.environ["TERM"] = "dumb"
        os.execv(binary, [binary, "sql", "--no-workspace"])
    finally:
        os._exit(127)
data = bytearray()
try:
    os.write(fd, b"SELEC 1;\nSELECT 88 AS ok;\n\\q\n")
    wait_for(fd, b"88", data, 0)
    code = wait_exit(child, fd, data)
    child = None
    assert code == 0, f"expected TERM=dumb interactive REPL exit code 0, got {code}"
finally:
    os.close(fd)
    if child is not None:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass
        os.waitpid(child, 0)
"#,
    )
    .unwrap();

    let mut py_cmd = Command::new("python3");
    clear_agent_env(&mut py_cmd);
    let py_out = py_cmd
        .current_dir(root)
        .arg(&driver)
        .arg(env!("CARGO_BIN_EXE_goose"))
        .arg(&csv)
        .arg(root)
        .arg(&cas_only)
        .output()
        .unwrap();
    assert!(
        py_out.status.success(),
        "PTY check failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&py_out.stdout),
        String::from_utf8_lossy(&py_out.stderr)
    );
}

#[test]
fn pass7_copy_no_workspace_write_origin_inspect_filtering_log_purity_and_diagnostics() {
    let home = CliFixture::new();
    let root = &home.0;
    let outside = CliFixture::new();

    // --- A. Pure local file/stdin/stdout `goose copy` + `--no-workspace` across
    // `copy`/`inspect`/`diff` ---
    fs::create_dir_all(root.join("data")).unwrap();
    fs::write(root.join("raw_a.csv"), "id,val\n1,10\n2,20\n").unwrap();
    fs::write(root.join("raw_b.csv"), "id,val\n1,10\n2,99\n").unwrap();
    // Auto-discovered `./Goosefile.toml` with untrusted `[auth.s3]` (`aws_chain`) AND writable
    // catalog (which fails if loaded under auto-discovery unless ignored or bypassed).
    fs::write(
        root.join("Goosefile.toml"),
        r#"
[defaults]
read_only = true

[auth.cloud]
type = "aws_chain"

[catalogs.lake]
type = "directory"
uri = "./data"
read_only = false
"#,
    )
    .unwrap();

    // 1. Pure file->file (inside and outside CWD), stdin->file, and stdin->stdout succeed WITHOUT
    //    `-w` or `--no-workspace` despite the untrusted `./Goosefile.toml` in CWD!
    let out_inside = root.join("pure_inside.parquet");
    let out_outside = outside.0.join("pure_outside.parquet");
    for dst in [&out_inside, &out_outside] {
        let cp = goose(root)
            .args(["copy", "raw_a.csv", dst.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            cp.status.success(),
            "pure file copy to {} failed:\n{}",
            dst.display(),
            String::from_utf8_lossy(&cp.stderr)
        );
        assert!(dst.is_file());
    }
    let _ = pipe(
        goose(root),
        &["copy", "-", "from_stdin.parquet"],
        "id,val\n7,70\n",
    );
    assert!(root.join("from_stdin.parquet").is_file());

    let stdin_to_stdout = pipe(
        goose(root),
        &["copy", "-", "-", "--to-format", "jsonl"],
        "id,val\n9,90\n",
    );
    assert_eq!(stdin_to_stdout.trim(), r#"{"id":9,"val":90}"#);

    // Copying into a workspace catalog table WITHOUT `-w` still enforces untrusted Goosefile fence.
    let untrusted_tbl = goose(root)
        .args(["copy", "raw_a.csv", "lake.blocked_tbl"])
        .output()
        .unwrap();
    assert!(!untrusted_tbl.status.success());

    // 2. `--no-workspace` is accepted and disables `./Goosefile.toml` discovery on `copy`,
    //    `inspect`, and `diff` (including `--show-sql`).
    let cp_nw = goose(root)
        .args(["copy", "--no-workspace", "raw_a.csv", "nw_out.jsonl"])
        .output()
        .unwrap();
    assert!(
        cp_nw.status.success(),
        "{}",
        String::from_utf8_lossy(&cp_nw.stderr)
    );
    let insp_nw = goose(root)
        .args(["inspect", "--no-workspace", "--format", "json", "raw_a.csv"])
        .output()
        .unwrap();
    assert!(
        insp_nw.status.success(),
        "{}",
        String::from_utf8_lossy(&insp_nw.stderr)
    );
    let diff_nw = goose(root)
        .args([
            "diff",
            "--no-workspace",
            "--key",
            "id",
            "--format",
            "json",
            "raw_a.csv",
            "raw_b.csv",
        ])
        .output()
        .unwrap();
    assert_eq!(
        diff_nw.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&diff_nw.stderr)
    );
    let diff_sql_nw = goose(root)
        .args([
            "diff",
            "--no-workspace",
            "--show-sql",
            "raw_a.csv",
            "raw_b.csv",
        ])
        .output()
        .unwrap();
    assert!(diff_sql_nw.status.success());

    // --- B. Local & remote `--write-origin`, `--idempotency-key`, `goose.managed_by`, & inspect
    // dir SSOT ---
    let cas_root = root.join("cas_wh");
    fs::create_dir_all(&cas_root).unwrap();
    let cas_ws = root.join("CasGoosefile.toml");
    fs::write(
        &cas_ws,
        format!(
            "[defaults]\ncatalog = \"cas_lake\"\n\n[catalogs.cas_lake]\ntype = \"cas\"\nuri = {:?}\nread_only = false\n",
            cas_root.to_str().unwrap()
        ),
    )
    .unwrap();

    // 1. Local `goose sql --write-origin managed:gooseflow` stamps `goose.managed_by`.
    let create_managed = goose(root)
        .args([
            "-w",
            cas_ws.to_str().unwrap(),
            "--write-origin",
            "managed:gooseflow",
            "-c",
            "CREATE TABLE cas_lake.core.kpi AS SELECT 1 AS id, 10 AS val",
        ])
        .output()
        .unwrap();
    assert!(
        create_managed.status.success(),
        "{}",
        String::from_utf8_lossy(&create_managed.stderr)
    );

    // Ad-hoc local `goose sql` AND ad-hoc/mismatched `goose copy` fail with `access_denied` and
    // `--write-origin managed:<owner>` / `--write-origin override` hint (NEVER `--token`!).
    for bad_args in [
        vec![
            "-w",
            cas_ws.to_str().unwrap(),
            "-c",
            "INSERT INTO cas_lake.core.kpi VALUES (2, 20)",
        ],
        vec![
            "copy",
            "raw_a.csv",
            "cas_lake.core.kpi",
            "-w",
            cas_ws.to_str().unwrap(),
            "--append",
        ],
        vec![
            "copy",
            "raw_a.csv",
            "cas_lake.core.kpi",
            "-w",
            cas_ws.to_str().unwrap(),
            "--append",
            "--write-origin",
            "managed:other_owner",
        ],
    ] {
        let denied = goose(root).args(&bad_args).output().unwrap();
        assert!(
            !denied.status.success(),
            "expected failure for {bad_args:?}"
        );
        let stderr = String::from_utf8(denied.stderr).unwrap();
        assert!(
            stderr.contains("error [access_denied]:")
                && stderr.contains("--write-origin managed:<owner>")
                && stderr.contains("--write-origin override")
                && !stderr.contains("--token"),
            "args={bad_args:?} stderr:\n{stderr}"
        );
    }
    let denied_agent = goose(root)
        .args([
            "--agent",
            "-w",
            cas_ws.to_str().unwrap(),
            "-c",
            "INSERT INTO cas_lake.core.kpi VALUES (2, 20)",
        ])
        .output()
        .unwrap();
    assert!(!denied_agent.status.success());
    let denied_json: Value = serde_json::from_slice(&denied_agent.stderr).unwrap();
    assert_eq!(denied_json["error"]["code"], "access_denied");
    assert!(
        denied_json["error"]["hint"]
            .as_str()
            .unwrap()
            .contains("--write-origin managed:<owner>"),
        "{denied_json}"
    );

    // Matching `--write-origin managed:gooseflow` and `--write-origin override` on local `goose
    // copy` succeed!
    let copy_managed = goose(root)
        .args([
            "copy",
            "raw_a.csv",
            "cas_lake.core.kpi",
            "-w",
            cas_ws.to_str().unwrap(),
            "--append",
            "--write-origin",
            "managed:gooseflow",
        ])
        .output()
        .unwrap();
    assert!(
        copy_managed.status.success(),
        "{}",
        String::from_utf8_lossy(&copy_managed.stderr)
    );
    let copy_override = goose(root)
        .args([
            "copy",
            "raw_b.csv",
            "cas_lake.core.kpi",
            "-w",
            cas_ws.to_str().unwrap(),
            "--overwrite",
            "--write-origin",
            "override",
        ])
        .output()
        .unwrap();
    assert!(
        copy_override.status.success(),
        "{}",
        String::from_utf8_lossy(&copy_override.stderr)
    );

    // Local `--idempotency-key` without `-C` and empty `--idempotency-key` fail cleanly on both
    // `sql` and `copy`.
    for idem_args in [
        &[
            "-w",
            cas_ws.to_str().unwrap(),
            "--idempotency-key",
            "k1",
            "-c",
            "SELECT 1",
        ][..],
        &[
            "copy",
            "raw_a.csv",
            "out_idem.parquet",
            "--idempotency-key",
            "k1",
        ][..],
        &[
            "copy",
            "raw_a.csv",
            "cas_lake.core.kpi",
            "-w",
            cas_ws.to_str().unwrap(),
            "--append",
            "--idempotency-key",
            "k1",
        ][..],
        &[
            "copy",
            "raw_a.csv",
            "out_idem.parquet",
            "--idempotency-key",
            "   ",
        ][..],
    ] {
        let idem_err = goose(root).args(idem_args).output().unwrap();
        assert!(!idem_err.status.success(), "{idem_args:?}");
        assert!(
            String::from_utf8_lossy(&idem_err.stderr).contains("error [invalid_request]:"),
            "{}",
            String::from_utf8_lossy(&idem_err.stderr)
        );
    }

    // 2. `goose inspect <cas_wh>`: skips `_catalog/`, `_gooseflow/`, `.hidden/`, `target/`,
    //    `node_modules/`!
    fs::create_dir_all(cas_root.join("_gooseflow/runs")).unwrap();
    fs::write(
        cas_root.join("_gooseflow/runs/state.json"),
        r#"{"internal":true}"#,
    )
    .unwrap();
    fs::create_dir_all(cas_root.join(".hidden")).unwrap();
    fs::write(cas_root.join(".hidden/secret.csv"), "a\n1\n").unwrap();
    fs::create_dir_all(cas_root.join("target")).unwrap();
    fs::write(cas_root.join("target/build.json"), r#"{"artifact":1}"#).unwrap();
    fs::create_dir_all(cas_root.join("node_modules/pkg")).unwrap();
    fs::write(
        cas_root.join("node_modules/pkg/package.json"),
        r#"{"name":"x"}"#,
    )
    .unwrap();
    fs::write(cas_root.join("user_export.csv"), "k,v\nx,1\n").unwrap();
    assert!(
        cas_root.join("_catalog").is_dir(),
        "CAS catalog must have created _catalog/ with JSON pointer files"
    );

    let inspect_cas_dir = goose(root)
        .args([
            "inspect",
            "--no-workspace",
            "--format",
            "json",
            cas_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        inspect_cas_dir.status.success(),
        "{}",
        String::from_utf8_lossy(&inspect_cas_dir.stderr)
    );
    let inspect_doc: Value = serde_json::from_slice(&inspect_cas_dir.stdout).unwrap();
    let rel_names: Vec<&str> = inspect_doc["relations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect();
    assert!(
        rel_names.iter().any(|n| n.ends_with("user_export.csv")),
        "{rel_names:?}"
    );
    for forbidden in [
        "_catalog",
        "_gooseflow",
        ".hidden",
        "target",
        "node_modules",
    ] {
        assert!(
            !rel_names.iter().any(|n| n.contains(forbidden)),
            "inspect leaked skipped directory `{forbidden}` in {rel_names:?}"
        );
    }

    // 3. Remote `-C` `goose copy` with `--write-origin` and `--idempotency-key` + control-plane 404
    //    hints!
    let (_cas_srv, cas_url) = start_server(
        goose(root),
        &["-w", cas_ws.to_str().unwrap(), "--allow-local-paths"],
    );
    let remote_create = goose(root)
        .args([
            "-C",
            &cas_url,
            "--write-origin",
            "managed:pipeline_x",
            "-c",
            "CREATE TABLE cas_lake.core.remote_fenced AS SELECT 100 AS id, 1000 AS val",
        ])
        .output()
        .unwrap();
    assert!(
        remote_create.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_create.stderr)
    );
    let remote_denied = goose(root)
        .args([
            "copy",
            "raw_a.csv",
            "cas_lake.core.remote_fenced",
            "-C",
            &cas_url,
            "--append",
        ])
        .output()
        .unwrap();
    assert!(!remote_denied.status.success());
    assert!(
        String::from_utf8_lossy(&remote_denied.stderr).contains("--write-origin managed:<owner>"),
        "{}",
        String::from_utf8_lossy(&remote_denied.stderr)
    );

    // Remote upload `goose copy` with `--write-origin` succeeds, and repeating a remote table
    // `goose copy` twice with the same `--idempotency-key` deduplicates onto the original job!
    let remote_upload_ok = goose(root)
        .args([
            "copy",
            "raw_a.csv",
            "cas_lake.core.remote_fenced",
            "-C",
            &cas_url,
            "--append",
            "--write-origin",
            "managed:pipeline_x",
        ])
        .output()
        .unwrap();
    assert!(
        remote_upload_ok.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_upload_ok.stderr)
    );
    let seed_remote_src = goose(root)
        .args([
            "-C",
            &cas_url,
            "-c",
            "CREATE TABLE cas_lake.core.remote_batch AS SELECT 300 AS id, 3000 AS val",
        ])
        .output()
        .unwrap();
    assert!(
        seed_remote_src.status.success(),
        "{}",
        String::from_utf8_lossy(&seed_remote_src.stderr)
    );
    for _ in 0..2 {
        let remote_idem = goose(root)
            .args([
                "copy",
                "cas_lake.core.remote_batch",
                "cas_lake.core.remote_fenced",
                "-C",
                &cas_url,
                "--append",
                "--write-origin",
                "managed:pipeline_x",
                "--idempotency-key",
                "copy-remote-idem-key-1",
            ])
            .output()
            .unwrap();
        assert!(
            remote_idem.status.success(),
            "{}",
            String::from_utf8_lossy(&remote_idem.stderr)
        );
    }
    let count_out = goose(root)
        .args([
            "-C",
            &cas_url,
            "--format",
            "jsonl",
            "-c",
            "SELECT COUNT(*) AS n FROM cas_lake.core.remote_fenced",
        ])
        .output()
        .unwrap();
    assert!(count_out.status.success());
    assert_eq!(
        String::from_utf8(count_out.stdout).unwrap().trim(),
        r#"{"n":4}"#,
        "1 initial + 2 uploaded + 1 idempotent remote batch (not 2!) = 4 rows"
    );

    // Control-plane worker & job 404 errors must guide to `goose worker list` / `goose job list`,
    // NEVER `SHOW TABLES`.
    let worker_404 = goose(root)
        .args(["worker", "drain", "ghost-worker", "-C", &cas_url])
        .output()
        .unwrap();
    assert!(!worker_404.status.success());
    let w404_err = String::from_utf8(worker_404.stderr).unwrap();
    assert!(
        w404_err.contains("worker") && !w404_err.contains("SHOW TABLES"),
        "{w404_err}"
    );
    let job_404 = goose(root)
        .args(["job", "show", "job_does_not_exist_999", "-C", &cas_url])
        .output()
        .unwrap();
    assert!(!job_404.status.success());
    let j404_err = String::from_utf8(job_404.stderr).unwrap();
    assert!(
        j404_err.contains("job") && !j404_err.contains("SHOW TABLES"),
        "{j404_err}"
    );
    let job_404_agent = goose(root)
        .args([
            "job",
            "--agent",
            "show",
            "job_does_not_exist_999",
            "-C",
            &cas_url,
        ])
        .output()
        .unwrap();
    assert!(!job_404_agent.status.success());
    let j404_json: Value = serde_json::from_slice(&job_404_agent.stderr).unwrap();
    assert!(
        !j404_json["error"]["hint"]
            .as_str()
            .unwrap_or_default()
            .contains("SHOW TABLES"),
        "{j404_json}"
    );

    // --- C. Structured JSON log purity (`raise_file_limit` & `-w ./Goosefile.toml`),
    // `GOOSE_LOG_LEVEL` `CliError`, `workspace check`, & `--threads 0` ---
    // 1. `goose serve -w ./Goosefile.toml --log-format json --log-level error` never leaks raw
    //    `File descriptor limit:` or `workspace:` lines.
    fs::create_dir_all(root.join("data")).unwrap();
    let check_ws = root.join("Goosefile.toml");
    fs::write(
        &check_ws,
        "[catalogs.lake]\ntype = \"directory\"\nuri = \"./data\"\nread_only = false\n",
    )
    .unwrap();
    let quiet = goose(root)
        .args([
            "serve",
            "-w",
            "./Goosefile.toml",
            "--http",
            "127.0.0.1:0",
            "--token",
            "tok-json-purity",
        ])
        .args(["--log-format", "json", "--log-level", "error"])
        .args(["--drain-timeout-secs", "2", "--idle-exit", "1"])
        .output()
        .unwrap();
    assert!(
        quiet.status.success(),
        "{}",
        String::from_utf8_lossy(&quiet.stderr)
    );
    assert!(
        quiet.stdout.is_empty(),
        "serve leaked stdout under --log-format json --log-level error: {}",
        String::from_utf8_lossy(&quiet.stdout)
    );
    let lines = String::from_utf8_lossy(&quiet.stderr);
    assert!(
        !lines.contains("File descriptor limit:") && !lines.contains("workspace:"),
        "plain text leaked under --log-format json --log-level error: {lines}"
    );
    for line in lines.lines().filter(|l| !l.trim().is_empty()) {
        let _: Value = serde_json::from_str(line).unwrap_or_else(|e| {
            panic!("non-JSON line under --log-format json --log-level error: {line:?} ({e})")
        });
    }

    // `goose ui --no-open --log-format json` emits pure JSON readiness & shutdown records.
    #[cfg(unix)]
    {
        use std::io::BufRead;
        use std::io::BufReader;
        use std::sync::mpsc;

        let mut ui_guard = crate::common::ServerGuard(
            goose(root)
                .env_remove("RUST_LOG")
                .env_remove("GOOSE_LOG_LEVEL")
                .env_remove("GOOSE_LOG_FORMAT")
                .args([
                    "--log-format",
                    "json",
                    "ui",
                    "--no-open",
                    "--port",
                    "0",
                    "data",
                ])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn goose ui"),
        );
        let ui_stderr = ui_guard.0.stderr.take().expect("ui stderr");
        let (tx, rx) = mpsc::channel();
        let reader_handle = std::thread::spawn(move || {
            let mut reader = BufReader::new(ui_stderr);
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line) {
                if n == 0 {
                    break;
                }
                if tx.send(std::mem::take(&mut line)).is_err() {
                    break;
                }
            }
        });
        let ready_line = rx
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("timed out waiting for goose ui JSON readiness line");
        let ready_json: Value = serde_json::from_str(ready_line.trim())
            .unwrap_or_else(|e| panic!("non-JSON ui readiness line {ready_line:?}: {e}"));
        assert!(
            ready_json["message"]
                .as_str()
                .is_some_and(|m| m.contains("http://127.0.0.1:")),
            "unexpected ui readiness payload: {ready_json}"
        );
        // SAFETY: sending SIGTERM to our own child process PID.
        unsafe {
            libc::kill(ui_guard.0.id() as libc::pid_t, libc::SIGTERM);
        }
        let status = ui_guard.0.wait().expect("wait goose ui");
        assert!(
            status.success(),
            "goose ui failed graceful exit: {status:?}"
        );
        let _ = reader_handle.join();
        while let Ok(line) = rx.try_recv() {
            if !line.trim().is_empty() {
                let _: Value = serde_json::from_str(&line)
                    .unwrap_or_else(|e| panic!("non-JSON ui shutdown line {line:?}: {e}"));
            }
        }
    }

    // 2. Invalid `GOOSE_LOG_LEVEL` formats through `CliError` in both human and JSON modes.
    let bad_log_human = goose(root)
        .env("GOOSE_LOG_LEVEL", "verbose")
        .args(["--no-workspace", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!bad_log_human.status.success());
    assert!(
        String::from_utf8_lossy(&bad_log_human.stderr)
            .starts_with("error [invalid_request]: Invalid GOOSE_LOG_LEVEL="),
        "{}",
        String::from_utf8_lossy(&bad_log_human.stderr)
    );
    let bad_log_agent = goose(root)
        .env("GOOSE_LOG_LEVEL", "verbose")
        .args(["--agent", "--no-workspace", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!bad_log_agent.status.success());
    let bad_log_json: Value = serde_json::from_slice(&bad_log_agent.stderr).unwrap();
    assert_eq!(bad_log_json["error"]["code"], "invalid_request");

    // 3. `goose workspace check`: auto-discovery prints `-w` trust note, explicit `-w` or `FILE`
    //    suppresses it, errors use `error [invalid_request]: ...`, and `.goose` catalog hints are
    //    gone.
    let auto_chk = goose(root).args(["workspace", "check"]).output().unwrap();
    assert!(auto_chk.status.success());
    assert!(
        String::from_utf8_lossy(&auto_chk.stdout)
            .contains("Auto-discovery treats projects as untrusted"),
        "{}",
        String::from_utf8_lossy(&auto_chk.stdout)
    );
    for explicit_args in [
        &["workspace", "check", "-w", "Goosefile.toml"][..],
        &["workspace", "check", "Goosefile.toml"][..],
    ] {
        let exp_chk = goose(root).args(explicit_args).output().unwrap();
        assert!(exp_chk.status.success());
        assert!(
            !String::from_utf8_lossy(&exp_chk.stdout).contains("Auto-discovery"),
            "explicit {explicit_args:?} must not print auto-discovery note:\n{}",
            String::from_utf8_lossy(&exp_chk.stdout)
        );
    }
    let exp_json_chk = goose(root)
        .args([
            "workspace",
            "check",
            "--format",
            "json",
            "-w",
            "Goosefile.toml",
        ])
        .output()
        .unwrap();
    assert!(exp_json_chk.status.success());
    let exp_json_doc: Value = serde_json::from_slice(&exp_json_chk.stdout).unwrap();
    assert!(exp_json_doc["note"].is_null(), "{exp_json_doc}");

    // `workspace check` honors `GOOSE_PROFILE` and `GOOSE_WORKSPACE` when CLI flags are omitted,
    // while explicit CLI flags retain precedence.
    let bad_env_profile = goose(root)
        .env("GOOSE_PROFILE", "missing_profile")
        .args(["workspace", "check", "-w", "Goosefile.toml"])
        .output()
        .unwrap();
    assert!(
        !bad_env_profile.status.success(),
        "GOOSE_PROFILE=missing_profile must fail workspace check"
    );
    let alt_ws = root.join("alt_env.toml");
    fs::write(
        &alt_ws,
        "[defaults]\ncatalog = \"lake\"\n[catalogs.lake]\ntype = \"directory\"\nuri = \"./data\"\nread_only = false\n[profiles.ro]\ndefaults = { read_only = true }\n",
    )
    .unwrap();
    let env_ws_chk = goose(root)
        .env("GOOSE_WORKSPACE", &alt_ws)
        .env("GOOSE_PROFILE", "ro")
        .args(["workspace", "check", "--format", "json"])
        .output()
        .unwrap();
    assert!(
        env_ws_chk.status.success(),
        "{}",
        String::from_utf8_lossy(&env_ws_chk.stderr)
    );
    let env_ws_doc: Value = serde_json::from_slice(&env_ws_chk.stdout).unwrap();
    assert!(env_ws_doc["note"].is_null(), "{env_ws_doc}");
    assert!(
        env_ws_doc["file"]
            .as_str()
            .is_some_and(|p| p.ends_with("alt_env.toml")),
        "{env_ws_doc}"
    );

    let bad_type_ws = root.join("bad_type.toml");
    fs::write(
        &bad_type_ws,
        "[catalogs.lake]\ntype = \"bogus\"\nuri = \"./data\"\n",
    )
    .unwrap();
    let bad_ws_out = goose(root)
        .args(["workspace", "check", bad_type_ws.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!bad_ws_out.status.success());
    let bad_ws_err = String::from_utf8(bad_ws_out.stderr).unwrap();
    assert!(
        bad_ws_err.starts_with("error [invalid_request]:") && !bad_ws_err.contains(".goose"),
        "{bad_ws_err}"
    );

    let sql_help = goose(root).args(["sql", "--help"]).output().unwrap();
    let sql_help_txt = String::from_utf8(sql_help.stdout).unwrap();
    let catalog_help_line = sql_help_txt
        .lines()
        .find(|l| l.contains("--catalog"))
        .unwrap_or_default();
    assert!(
        !sql_help_txt.contains("Use a local .goose file"),
        "{catalog_help_line}\n{sql_help_txt}"
    );

    // 4. `--threads 0` and `GOOSE_THREADS=0` fail with `[invalid_request]: thread count must be at
    //    least 1`.
    let zero_flag = goose(root)
        .args(["--no-workspace", "--threads", "0", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!zero_flag.status.success());
    assert!(
        String::from_utf8_lossy(&zero_flag.stderr)
            .contains("error [invalid_request]: thread count must be at least 1"),
        "{}",
        String::from_utf8_lossy(&zero_flag.stderr)
    );
    let zero_env_agent = goose(root)
        .env("GOOSE_THREADS", "0")
        .args(["--agent", "--no-workspace", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!zero_env_agent.status.success());
    let zero_env_json: Value = serde_json::from_slice(&zero_env_agent.stderr).unwrap();
    assert_eq!(zero_env_json["error"]["code"], "invalid_request");
    assert_eq!(
        zero_env_json["error"]["message"],
        "thread count must be at least 1"
    );
}

#[test]
fn workspace_selection_unifies_no_workspace_and_pure_local_diff() {
    let home = CliFixture::new();
    let root = &home.0;
    let outside = CliFixture::new();

    fs::create_dir_all(root.join("data")).unwrap();
    fs::write(root.join("a.csv"), "id,val\n1,10\n2,20\n").unwrap();
    let outside_csv = outside.0.join("b.csv");
    fs::write(&outside_csv, "id,val\n1,10\n2,99\n").unwrap();

    // Local directory Goosefile that confines paths when auto-discovered and is rejected as a
    // remote workspace (`Remote workspaces cannot use local files`).
    let local_ws = root.join("Goosefile.toml");
    fs::write(
        &local_ws,
        "[defaults]\ncatalog = \"lake\"\n[catalogs.lake]\ntype = \"directory\"\nuri = \"./data\"\nread_only = true\n",
    )
    .unwrap();

    // 1. Pure local file-to-file `goose diff` (normal and `--show-sql`) outside CWD succeeds
    //    without `-w` or `--no-workspace` despite `./Goosefile.toml` in CWD.
    let diff_local = goose(root)
        .args([
            "diff",
            "--key",
            "id",
            "--format",
            "json",
            outside_csv.to_str().unwrap(),
            "a.csv",
        ])
        .output()
        .unwrap();
    assert_eq!(
        diff_local.status.code(),
        Some(1),
        "pure local diff failed:\n{}",
        String::from_utf8_lossy(&diff_local.stderr)
    );
    let diff_local_sql = goose(root)
        .args(["diff", "--show-sql", outside_csv.to_str().unwrap(), "a.csv"])
        .output()
        .unwrap();
    assert!(
        diff_local_sql.status.success(),
        "pure local diff --show-sql failed:\n{}",
        String::from_utf8_lossy(&diff_local_sql.stderr)
    );

    // 2. Remote `diff`, `diff --show-sql`, and `inspect` honor `--no-workspace` by suppressing both
    //    `./Goosefile.toml` auto-discovery and `GOOSE_WORKSPACE`.
    let srv_wh = root.join("srv_wh");
    fs::create_dir_all(&srv_wh).unwrap();
    let (_srv, url) = start_server(goose(root), &["--catalog", srv_wh.to_str().unwrap()]);
    let seed = goose(root)
        .args([
            "-C",
            &url,
            "--no-workspace",
            "-c",
            "CREATE TABLE t1 AS SELECT 1 AS id, 10 AS val",
        ])
        .output()
        .unwrap();
    assert!(
        seed.status.success(),
        "{}",
        String::from_utf8_lossy(&seed.stderr)
    );

    for args in [
        vec![
            "diff",
            "-C",
            &url,
            "--no-workspace",
            "--show-sql",
            "t1",
            "t1",
        ],
        vec![
            "diff",
            "-C",
            &url,
            "--no-workspace",
            "--format",
            "json",
            "t1",
            "t1",
        ],
        vec![
            "inspect",
            "-C",
            &url,
            "--no-workspace",
            "--format",
            "json",
            "t1",
        ],
    ] {
        let out = goose(root)
            .env("GOOSE_WORKSPACE", &local_ws)
            .args(&args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "remote {args:?} with GOOSE_WORKSPACE + --no-workspace failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
