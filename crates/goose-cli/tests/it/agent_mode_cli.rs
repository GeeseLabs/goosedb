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
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;

use serde_json::Value;

use crate::common::CliFixture;
use crate::common::clear_agent_env;

fn goose(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_FORMAT")
        .env_remove("GOOSE_TIMING");
    clear_agent_env(&mut cmd);
    cmd
}

#[test]
fn agent_mode_auto_detects_coding_agent_env_vars_and_respects_overrides() {
    let home = CliFixture::new();
    let sql = "SELECT 'east' AS region, CAST(12.50 AS DECIMAL(10, 2)) AS revenue";

    // Auto-detection across common coding-agent environment variables.
    for var in [
        "AI_AGENT",
        "CLAUDECODE",
        "CODEX_CI",
        "CURSOR_AGENT",
        "ANTIGRAVITY_AGENT",
    ] {
        let out = goose(&home.0)
            .env(var, "1")
            .args(["-c", sql])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{var}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stdout.starts_with(
                "| region:VARCHAR | revenue:DECIMAL(10,2) |\n| --- | --- |\n| east | 12.50 |\n"
            ),
            "{var} stdout:\n{stdout}"
        );
        assert!(
            stderr.contains("[goose] elapsed="),
            "{var} stderr:\n{stderr}"
        );
    }

    // Falsy env values do not activate agent mode.
    for val in ["0", "false", "OFF"] {
        let out = goose(&home.0)
            .env("AI_AGENT", val)
            .args(["-c", sql])
            .output()
            .unwrap();
        assert!(out.status.success());
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(stdout.starts_with("+---"), "val={val} stdout:\n{stdout}");
        assert!(!stderr.contains("[goose]"), "val={val} stderr:\n{stderr}");
    }

    // --no-agent disables agent mode even when AI_AGENT=1 and GOOSE_AGENT_MODE=1.
    let disabled = goose(&home.0)
        .env("AI_AGENT", "1")
        .env("GOOSE_AGENT_MODE", "1")
        .args(["--no-agent", "-c", sql])
        .output()
        .unwrap();
    assert!(disabled.status.success());
    let disabled_out = String::from_utf8(disabled.stdout).unwrap();
    let disabled_err = String::from_utf8(disabled.stderr).unwrap();
    assert!(disabled_out.starts_with("+---"), "{disabled_out}");
    assert!(!disabled_err.contains("[goose]"), "{disabled_err}");

    // GOOSE_AGENT_MODE=0 overrides coding-agent auto-detection.
    let env_off = goose(&home.0)
        .env("CLAUDECODE", "1")
        .env("GOOSE_AGENT_MODE", "0")
        .args(["-c", sql])
        .output()
        .unwrap();
    assert!(env_off.status.success());
    assert!(
        String::from_utf8(env_off.stdout)
            .unwrap()
            .starts_with("+---")
    );

    // Explicit --agent enables agent mode with no env vars.
    let explicit = goose(&home.0)
        .args(["--agent", "-c", sql])
        .output()
        .unwrap();
    assert!(explicit.status.success());
    let explicit_out = String::from_utf8(explicit.stdout).unwrap();
    assert!(
        explicit_out.contains("| region:VARCHAR | revenue:DECIMAL(10,2) |"),
        "{explicit_out}"
    );

    // Explicit --format takes precedence over auto agent mode's compact Markdown table.
    let json_out = goose(&home.0)
        .env("AI_AGENT", "1")
        .args(["--format", "json", "-c", sql])
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let parsed: Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(parsed["total_rows"], 1);
    assert_eq!(parsed["rows"][0][0], "east");
    let json_err = String::from_utf8(json_out.stderr).unwrap();
    assert!(json_err.contains("[goose] elapsed="), "{json_err}");

    let csv_out = goose(&home.0)
        .env("AI_AGENT", "1")
        .args(["--format", "csv", "-c", sql])
        .output()
        .unwrap();
    assert!(csv_out.status.success());
    assert_eq!(
        String::from_utf8(csv_out.stdout).unwrap(),
        "region,revenue\neast,12.50\n"
    );

    // config show reports agent_mode and its source.
    let cfg = goose(&home.0)
        .env("AI_AGENT", "1")
        .args(["config", "show"])
        .output()
        .unwrap();
    assert!(cfg.status.success());
    let cfg_text = String::from_utf8(cfg.stdout).unwrap();
    assert!(
        cfg_text.contains("agent_mode = \"true\"  (environment (AI_AGENT))"),
        "{cfg_text}"
    );
    assert!(
        cfg_text.contains("format = \"agent-markdown\"  (agent mode)"),
        "{cfg_text}"
    );
}

#[test]
fn agent_mode_renders_compact_markdown_and_escapes_special_and_long_cells() {
    let home = CliFixture::new();
    let long_value = "a".repeat(600);
    let sql = format!(
        "SELECT 'a|b\\c' AS tag, NULL AS empty_col, '{long_value}' AS payload UNION ALL SELECT 'x', 7, 'short'"
    );
    let out = goose(&home.0)
        .args(["--agent", "-c", &sql])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        !stdout.contains('┌'),
        "unexpected unicode border:\n{stdout}"
    );
    assert!(
        !stdout.contains('│'),
        "unexpected unicode border:\n{stdout}"
    );
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines[0],
        "| tag:VARCHAR | empty_col:BIGINT | payload:VARCHAR |"
    );
    assert_eq!(lines[1], "| --- | --- | --- |");
    assert!(
        lines[2].starts_with(r"| a\|b\\c | NULL | "),
        "escaped row:\n{}",
        lines[2]
    );
    assert!(
        lines[2].contains("...[truncated, 600 chars] |"),
        "long cell not truncated:\n{}",
        lines[2]
    );
    assert_eq!(lines[3], "| x | 7 | short |");
    assert!(
        lines[4].starts_with("[truncated: cell values clipped at 512 chars"),
        "missing cell truncation footer:\n{stdout}"
    );
}

#[test]
fn agent_mode_truncates_rows_with_explicit_footer_and_honors_max_rows() {
    let home = CliFixture::new();
    let sql = "SELECT i AS n FROM generate_series(1, 120) t(i) ORDER BY i";

    // Default 50-row limit with explicit machine-readable truncation footer.
    let out = goose(&home.0)
        .args(["--agent", "-c", sql])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines[0], "| n:BIGINT |");
    assert_eq!(lines[1], "| --- |");
    assert_eq!(lines[2], "| 1 |");
    assert_eq!(lines[51], "| 50 |");
    assert_eq!(lines.len(), 53, "expected header + sep + 50 rows + footer");
    assert!(
        lines[52].starts_with("[truncated: shown=50 total=120 more_rows=70;"),
        "footer:\n{}",
        lines[52]
    );
    assert!(
        stderr.contains("rows=50/120"),
        "stderr should report shown/total:\n{stderr}"
    );

    // Custom --max-rows 5.
    let small = goose(&home.0)
        .args(["--agent", "--max-rows", "5", "-c", sql])
        .output()
        .unwrap();
    assert!(small.status.success());
    let small_out = String::from_utf8(small.stdout).unwrap();
    let small_lines: Vec<&str> = small_out.lines().collect();
    assert_eq!(small_lines.len(), 8);
    assert_eq!(small_lines[6], "| 5 |");
    assert!(
        small_lines[7].starts_with("[truncated: shown=5 total=120 more_rows=115;"),
        "{small_out}"
    );

    // --max-rows 0 disables truncation completely.
    let unlimited = goose(&home.0)
        .args(["--agent", "--max-rows", "0", "-c", sql])
        .output()
        .unwrap();
    assert!(unlimited.status.success());
    let unlimited_out = String::from_utf8(unlimited.stdout).unwrap();
    let unlimited_lines: Vec<&str> = unlimited_out.lines().collect();
    assert_eq!(unlimited_lines.len(), 122);
    assert_eq!(unlimited_lines[121], "| 120 |");
    assert!(!unlimited_out.contains("[truncated:"));
}

#[test]
fn agent_mode_emits_structured_json_errors_with_location_and_hint() {
    let home = CliFixture::new();
    fs::write(
        home.0.join("sales.csv"),
        "region,amount\nus-east,12.5\neu-west,25.0\n",
    )
    .unwrap();

    let run_err = |extra_args: &[&str], sql: &str| -> Value {
        let out = goose(&home.0)
            .env("AI_AGENT", "1")
            .args(extra_args)
            .args(["-c", sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for {sql}");
        assert!(
            out.stdout.is_empty(),
            "stdout must stay empty on error, got: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8(out.stderr).unwrap();
        serde_json::from_str(stderr.trim())
            .unwrap_or_else(|e| panic!("stderr is not valid JSON for {sql}: {e}\nstderr={stderr}"))
    };

    // 1. SQL syntax error with line and column.
    let syntax = run_err(&[], "SELECT FROM 'sales.csv'");
    assert_eq!(syntax["error"]["code"], "sql_syntax_error");
    assert_eq!(syntax["error"]["line"], 1);
    assert_eq!(syntax["error"]["column"], 13);
    assert!(
        syntax["error"]["message"]
            .as_str()
            .unwrap()
            .contains("SQL parse error")
    );
    assert!(
        syntax["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );

    // 2. Missing file.
    let missing_file = run_err(&[], "SELECT * FROM 'does_not_exist.parquet'");
    assert_eq!(missing_file["error"]["code"], "file_not_found");
    assert!(missing_file["error"]["line"].is_null());
    assert!(missing_file["error"]["column"].is_null());
    assert!(
        missing_file["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );

    // 3. Missing column with exact line and column.
    let missing_col = run_err(&[], "SELECT missing_col FROM 'sales.csv'");
    assert_eq!(missing_col["error"]["code"], "column_not_found");
    assert_eq!(missing_col["error"]["line"], 1);
    assert_eq!(missing_col["error"]["column"], 8);
    assert!(
        missing_col["error"]["message"]
            .as_str()
            .unwrap()
            .contains("missing_col")
    );
    assert!(
        missing_col["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );

    // 4. Missing table.
    let missing_table = run_err(&[], "SELECT * FROM nonexistent_table");
    assert_eq!(missing_table["error"]["code"], "table_not_found");
    assert!(
        missing_table["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );

    // 5. Type mismatch with line and column.
    let type_err = run_err(&[], "SELECT region + 1 FROM 'sales.csv'");
    assert_eq!(type_err["error"]["code"], "type_mismatch");
    assert_eq!(type_err["error"]["line"], 1);
    assert_eq!(type_err["error"]["column"], 8);
    assert!(
        type_err["error"]["hint"]
            .as_str()
            .is_some_and(|h| !h.is_empty())
    );

    // 6. Memory limit exceeded.
    let mem_err = run_err(
        &["--memory-limit", "1KiB"],
        "SELECT i, repeat('x', 1000) FROM generate_series(1, 50000) t(i) ORDER BY i DESC",
    );
    assert_eq!(mem_err["error"]["code"], "memory_limit_exceeded");
    assert!(
        mem_err["error"]["hint"]
            .as_str()
            .is_some_and(|h| h.contains("--scratch-dir"))
    );

    // 7. Piped stdin SQL error also emits structured JSON in agent mode.
    let mut child = goose(&home.0)
        .env("AI_AGENT", "1")
        .args(["sql"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"SELECT missing_col FROM 'sales.csv';\n")
        .unwrap();
    let piped = child.wait_with_output().unwrap();
    assert!(!piped.status.success());
    assert!(piped.stdout.is_empty());
    let piped_json: Value = serde_json::from_slice(&piped.stderr).unwrap();
    assert_eq!(piped_json["error"]["code"], "column_not_found");
    assert_eq!(piped_json["error"]["line"], 1);
    assert_eq!(piped_json["error"]["column"], 8);
}

#[test]
fn agent_mode_separates_stderr_cost_summary_and_reports_scanned_and_spilled_bytes() {
    let home = CliFixture::new();
    let parquet = home.0.join("orders.parquet");
    let setup = goose(&home.0)
        .args([
            "-c",
            &format!(
                "COPY (SELECT i AS id, repeat('v', 64) AS payload FROM generate_series(1, 500) t(i)) TO '{}' (FORMAT PARQUET)",
                parquet.display()
            ),
        ])
        .output()
        .unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );

    let out = goose(&home.0)
        .args([
            "--agent",
            "-c",
            &format!(
                "SELECT id, payload FROM '{}' WHERE id <= 10 ORDER BY id",
                parquet.display()
            ),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        !stdout.contains("[goose]"),
        "stdout leaked summary:\n{stdout}"
    );
    assert!(stdout.contains("| id:BIGINT | payload:VARCHAR |"));
    assert!(stderr.contains("[goose] elapsed="), "stderr:\n{stderr}");
    assert!(stderr.contains("rows=10 "), "stderr:\n{stderr}");
    assert!(stderr.contains("scanned_rows="), "stderr:\n{stderr}");
    assert!(stderr.contains("scanned_bytes="), "stderr:\n{stderr}");
    assert!(
        !stderr.contains("scanned_bytes=0 B"),
        "expected nonzero scanned_bytes for parquet:\n{stderr}"
    );

    // Spill-enabled bounded sort reports spilled_bytes on stderr while keeping stdout clean.
    let scratch = home.0.join("scratch");
    let spill = goose(&home.0)
        .args([
            "--agent",
            "--threads",
            "1",
            "--memory-limit",
            "4MiB",
            "--scratch-dir",
            scratch.to_str().unwrap(),
            "--max-rows",
            "5",
            "-c",
            "SELECT i, repeat('z', 256) AS pad FROM generate_series(1, 30000) t(i) ORDER BY i DESC",
        ])
        .output()
        .unwrap();
    assert!(
        spill.status.success(),
        "{}",
        String::from_utf8_lossy(&spill.stderr)
    );
    let spill_stdout = String::from_utf8(spill.stdout).unwrap();
    let spill_stderr = String::from_utf8(spill.stderr).unwrap();
    assert!(!spill_stdout.contains("[goose]"));
    assert!(spill_stdout.contains("[truncated: shown=5 total=30000 more_rows=29995;"));
    assert!(
        spill_stderr.contains("spilled_bytes="),
        "expected spilled_bytes in stderr:\n{spill_stderr}"
    );
}

#[test]
fn repl_schema_describe_and_summarize_accept_local_file_paths() {
    let home = CliFixture::new();
    let csv = home.0.join("sales.csv");
    fs::write(&csv, "region,amount\nus-east,12.5\neu-west,25.0\n").unwrap();

    let mut child = goose(&home.0)
        .args(["sql"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b".schema 'sales.csv'\n.describe sales.csv\n.summarize 'sales.csv'\n.quit\n")
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("region"), "{stdout}");
    assert!(stdout.contains("amount"), "{stdout}");
    assert!(stdout.contains("null_percentage"), "{stdout}");
}

#[test]
fn auto_discovered_writable_goosefile_downgrades_and_trust_hint_suggests_w() {
    let home = CliFixture::new();
    fs::create_dir(home.0.join("data")).unwrap();
    fs::write(
        home.0.join("Goosefile.toml"),
        r#"
[defaults]
catalog = "lake"

[catalogs.lake]
type = "directory"
uri = "./data"
read_only = false
"#,
    )
    .unwrap();

    // Auto-discovered Goosefile with read_only = false must succeed with a downgrade warning.
    let auto_read = goose(&home.0).args(["SELECT 1 AS ok"]).output().unwrap();
    assert!(
        auto_read.status.success(),
        "auto-discovered writable Goosefile should downgrade instead of exiting 1:\n{}",
        String::from_utf8_lossy(&auto_read.stderr)
    );
    let stderr = String::from_utf8(auto_read.stderr).unwrap();
    assert!(
        stderr.contains("warning:") && stderr.contains("read-only") && stderr.contains("-w"),
        "expected downgrade warning in stderr:\n{stderr}"
    );

    // Writes remain blocked under auto-discovery.
    let auto_write = goose(&home.0)
        .args(["-c", "CREATE TABLE lake.t(id BIGINT)"])
        .output()
        .unwrap();
    assert!(!auto_write.status.success());

    // Explicit -w trusts the Goosefile and allows writes without downgrade warnings.
    let explicit_write = goose(&home.0)
        .args([
            "-w",
            "Goosefile.toml",
            "-c",
            "CREATE TABLE lake.t(id BIGINT)",
        ])
        .output()
        .unwrap();
    assert!(
        explicit_write.status.success(),
        "explicit -w should allow writes:\n{}",
        String::from_utf8_lossy(&explicit_write.stderr)
    );
    let explicit_stderr = String::from_utf8(explicit_write.stderr).unwrap();
    assert!(!explicit_stderr.contains("downgraded"), "{explicit_stderr}");

    // Untrusted auth/remote catalog error in --agent mode must suggest `-w <path>`, not `--token`.
    fs::write(
        home.0.join("Goosefile.toml"),
        r#"
[auth.s3]
type = "aws_chain"
"#,
    )
    .unwrap();
    let trust_err = goose(&home.0)
        .args(["--agent", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(!trust_err.status.success());
    let json: Value = serde_json::from_str(String::from_utf8(trust_err.stderr).unwrap().trim())
        .expect("valid JSON agent error");
    let hint = json["error"]["hint"].as_str().unwrap_or_default();
    assert!(
        hint.contains("-w <path>") && !hint.contains("--token"),
        "expected workspace trust hint suggesting -w, got: {json}"
    );
}

#[test]
fn perf_falls_back_to_operator_only_profile_when_sampler_missing() {
    let home = CliFixture::new();
    let out_dir = home.0.join("capture");
    let empty_path = home.0.join("empty_bin");
    fs::create_dir(&empty_path).unwrap();

    let out = goose(&home.0)
        .env("PATH", &empty_path)
        .args([
            "perf",
            "--out",
            out_dir.to_str().unwrap(),
            "SELECT sum(i) FROM generate_series(1, 100) t(i)",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "goose perf should gracefully fall back when perf/samply is absent:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("warning:") && stderr.contains("operator-only profile"),
        "expected graceful fallback warning:\n{stderr}"
    );
    assert!(out_dir.join("trace.json").is_file());
    assert!(out_dir.join("profile.json").is_file());
    assert!(out_dir.join("profile.html").is_file());
    assert!(!stderr.contains("samply load"), "{stderr}");

    // When `perf` exists in PATH but fails (e.g. restricted container perf_event_paranoid),
    // `goose perf` must also fall back cleanly to an operator-only profile.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;

        let denied_dir = home.0.join("denied_capture");
        let fake_bin = home.0.join("fake_perf_bin");
        fs::create_dir(&fake_bin).unwrap();
        let fake_perf = fake_bin.join("perf");
        fs::write(&fake_perf, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&fake_perf, fs::Permissions::from_mode(0o755)).unwrap();

        let fallback = goose(&home.0)
            .env("PATH", &fake_bin)
            .args([
                "perf",
                "--out",
                denied_dir.to_str().unwrap(),
                "SELECT sum(i) FROM generate_series(1, 100) t(i)",
            ])
            .output()
            .unwrap();
        assert!(
            fallback.status.success(),
            "goose perf should fall back when perf exits non-zero:\n{}",
            String::from_utf8_lossy(&fallback.stderr)
        );
        let fb_stderr = String::from_utf8(fallback.stderr).unwrap();
        assert!(
            fb_stderr.contains("warning:") && fb_stderr.contains("operator-only profile"),
            "{fb_stderr}"
        );
        assert!(denied_dir.join("trace.json").is_file());
        assert!(denied_dir.join("profile.html").is_file());
        assert!(!denied_dir.join("cpu.data").is_file());
    }
}
