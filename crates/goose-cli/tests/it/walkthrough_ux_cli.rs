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
use std::path::Path;
use std::process::Command;

use serde_json::Value;

use crate::common::CliFixture;
use crate::common::clear_agent_env;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_FORMAT")
        .env_remove("GOOSE_LOG_FORMAT")
        .env_remove("GOOSE_TIMING");
    clear_agent_env(&mut cmd);
    cmd
}

fn parse_byte_metric(text: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    let rest = text.split_once(&prefix)?.1;
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    if tokens.len() >= 2 && matches!(tokens[1], "B" | "KiB" | "MiB" | "GiB" | "TiB") {
        Some(format!("{} {}", tokens[0], tokens[1]))
    } else {
        tokens
            .first()
            .map(|t| t.trim_end_matches([',', ']']).to_owned())
    }
}

#[test]
fn help_copy_is_sql_first_and_reflects_console_and_maintain_grants() {
    let home = CliFixture::new();

    let top = goose(&home.0).arg("--help").output().unwrap();
    assert!(top.status.success());
    let top_help = String::from_utf8(top.stdout).unwrap();
    assert!(
        top_help.contains("run `goose sql` directly")
            && top_help
                .contains("SELECT o_orderstatus, COUNT(*) AS n FROM sample.tpch.orders GROUP BY 1")
            && top_help.contains("SELECT * FROM _ WHERE latency_ms > 20")
            && top_help.contains(
                "Operate a remote distributed Flock (status, workers, drain, undrain, reload)"
            )
            && !top_help.contains("(start, inspect, stop)")
            && top_help.contains("Web Console")
            && !top_help.contains("Web workbench")
            && !top_help.contains("AGGREGATE "),
        "top-level --help:\n{top_help}"
    );

    let flock = goose(&home.0).args(["flock", "--help"]).output().unwrap();
    assert!(flock.status.success());
    let flock_help = String::from_utf8(flock.stdout).unwrap();
    assert!(
        flock_help.contains(
            "Operate a remote distributed Flock (status, workers, drain, undrain, reload)"
        ) && !flock_help.contains("(start, inspect, stop)"),
        "flock --help:\n{flock_help}"
    );

    let sql = goose(&home.0).args(["sql", "--help"]).output().unwrap();
    assert!(sql.status.success());
    let sql_help = String::from_utf8(sql.stdout).unwrap();
    assert!(
        sql_help.contains("SELECT r_name FROM sample.tpch.region ORDER BY r_name")
            && sql_help.contains("--write-origin")
            && sql_help.contains("Writer identity for table mutations and maintenance")
            && !sql_help.contains("remote Iceberg mutations")
            && sql_help.contains("--idempotency-key")
            && !sql_help.contains("AGGREGATE "),
        "sql --help:\n{sql_help}"
    );

    for subcmd in ["serve", "worker"] {
        let out = goose(&home.0).args([subcmd, "--help"]).output().unwrap();
        assert!(out.status.success());
        let help = String::from_utf8(out.stdout).unwrap();
        assert!(
            help.contains("Maintain (`m:`) grants allow reads plus physical maintenance")
                && !help.contains("remain write-denied until MAINTAIN privilege wiring"),
            "{subcmd} --help:\n{help}"
        );
    }
}

#[test]
fn physical_io_bytes_distinguished_from_decoded_bytes_without_breaking_json() {
    let home = CliFixture::new();
    let parquet = home.0.join("compressed.parquet");
    let create = goose(&home.0)
        .args([
            "-c",
            &format!(
                "COPY (SELECT i AS id, 'row-' || CAST(i AS VARCHAR) || repeat('-compressible-payload', 12) AS body FROM generate_series(1, 1500) t(i)) TO '{}' WITH (FORMAT PARQUET, COMPRESSION 'zstd')",
                parquet.display()
            ),
        ])
        .output()
        .unwrap();
    assert!(
        create.status.success(),
        "{}",
        String::from_utf8_lossy(&create.stderr)
    );
    let file_bytes = fs::metadata(&parquet).unwrap().len();

    let query = format!("SELECT COUNT(*), MAX(body) FROM '{}'", parquet.display());

    // 1. Human `--perf` profile header distinguishes `decoded_bytes` vs physical `io_bytes`.
    let perf = goose(&home.0)
        .args(["--perf", "-c", &query])
        .output()
        .unwrap();
    assert!(perf.status.success());
    let perf_err = String::from_utf8(perf.stderr).unwrap();
    let decoded: u64 = parse_byte_metric(&perf_err, "decoded_bytes")
        .expect("decoded_bytes in White-Box Profile")
        .parse()
        .unwrap();
    let io_raw: u64 = parse_byte_metric(&perf_err, "io_bytes")
        .expect("io_bytes in White-Box Profile")
        .parse()
        .unwrap();
    assert!(
        io_raw > 0 && io_raw <= file_bytes && decoded > io_raw * 2,
        "expected physical io_bytes ({io_raw}) <= file_bytes ({file_bytes}) << decoded_bytes ({decoded}):\n{perf_err}"
    );

    // 2. Agent stderr cost footer keeps `scanned_bytes` and adds `io_bytes` when storage is read.
    let agent = goose(&home.0)
        .args(["--agent", "-c", &query])
        .output()
        .unwrap();
    assert!(agent.status.success());
    let agent_err = String::from_utf8(agent.stderr).unwrap();
    assert!(
        parse_byte_metric(&agent_err, "scanned_bytes").is_some()
            && parse_byte_metric(&agent_err, "io_bytes").is_some()
            && parse_byte_metric(&agent_err, "scanned_bytes")
                != parse_byte_metric(&agent_err, "io_bytes"),
        "expected distinct scanned_bytes and io_bytes in agent footer:\n{agent_err}"
    );

    // Remote `-C` execution also surfaces distinct `decoded_bytes` and physical `io_bytes`.
    let (_srv, remote_url) = start_server(
        goose(&home.0),
        &["--insecure-no-auth", "--allow-local-paths"],
    );
    let remote_perf = goose(&home.0)
        .args(["-C", &remote_url, "--agent", "--perf", "-c", &query])
        .output()
        .unwrap();
    assert!(
        remote_perf.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_perf.stderr)
    );
    let remote_err = String::from_utf8(remote_perf.stderr).unwrap();
    let remote_footer = remote_err
        .lines()
        .find(|line| line.starts_with("[goose]"))
        .expect("remote agent footer");
    assert!(
        parse_byte_metric(remote_footer, "scanned_bytes").is_some()
            && parse_byte_metric(remote_footer, "io_bytes").is_some(),
        "remote agent footer:\n{remote_footer}"
    );
    let remote_profile = remote_err
        .lines()
        .find(|line| line.starts_with("White-Box Profile"))
        .expect("remote White-Box Profile header");
    let r_decoded: u64 = parse_byte_metric(remote_profile, "decoded_bytes")
        .expect("remote decoded_bytes")
        .parse()
        .unwrap();
    let r_io: u64 = parse_byte_metric(remote_profile, "io_bytes")
        .expect("remote io_bytes")
        .parse()
        .unwrap();
    assert!(
        r_io == io_raw && r_decoded == decoded,
        "remote ({r_io}, {r_decoded}) must match local ({io_raw}, {decoded}):\n{remote_err}"
    );

    // 3. In-memory queries omit `io_bytes` noise, and `--format json` stdout schema stays clean.
    let mem = goose(&home.0)
        .args(["--agent", "--format", "json", "-c", "SELECT 1 AS n"])
        .output()
        .unwrap();
    assert!(mem.status.success());
    let mem_json: Value = serde_json::from_slice(&mem.stdout).unwrap();
    assert_eq!(mem_json["total_rows"], 1);
    assert_eq!(mem_json["rows"][0][0], 1);
    let mem_err = String::from_utf8(mem.stderr).unwrap();
    assert!(
        mem_err.contains("scanned_bytes=0 B") && !mem_err.contains("io_bytes="),
        "unexpected io_bytes on pure in-memory query:\n{mem_err}"
    );
}

#[test]
fn workspace_init_check_validates_mounts_and_read_only_hint() {
    let home = CliFixture::new();

    // 1. `goose workspace init` mounts `.` directly and passes `workspace check` immediately
    //    without requiring a pre-existing `./data` directory.
    let init = goose(&home.0).args(["workspace", "init"]).output().unwrap();
    assert!(init.status.success());
    let goosefile = fs::read_to_string(home.0.join("Goosefile.toml")).unwrap();
    for snippet in [
        "uri = \".\"",
        "\"cas\"",
        "\"directory\"",
        "type = \"iceberg\"",
        "[tables.events]",
        "[limits]",
        "timeout = \"30s\"",
        "max_scan = \"2GiB\"",
        "[profiles.prod",
    ] {
        assert!(
            goosefile.contains(snippet),
            "missing {snippet} in starter:\n{goosefile}"
        );
    }

    let check = goose(&home.0)
        .args(["workspace", "check"])
        .output()
        .unwrap();
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );

    // 1b. `goose workspace check` fails closed when a declared local mount path does not exist.
    let missing_mount_ws = home.0.join("missing_mount.toml");
    fs::write(
        &missing_mount_ws,
        "version = 1\n[catalogs.missing]\ntype = \"directory\"\nuri = \"./does_not_exist\"\n",
    )
    .unwrap();
    let missing_chk = goose(&home.0)
        .args(["workspace", "check", missing_mount_ws.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!missing_chk.status.success());
    let missing_err = String::from_utf8_lossy(&missing_chk.stderr);
    assert!(
        missing_err.contains("does not exist") && missing_err.contains("catalogs.missing.uri"),
        "expected missing mount path diagnostic, got:\n{missing_err}"
    );
    let missing_tbl_ws = home.0.join("missing_table.toml");
    fs::write(
        &missing_tbl_ws,
        "version = 1\n[tables.ghost]\nuri = \"./no_such_dir/*.parquet\"\n",
    )
    .unwrap();
    let missing_tbl_chk = goose(&home.0)
        .args(["workspace", "check", missing_tbl_ws.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!missing_tbl_chk.status.success());
    assert!(
        String::from_utf8_lossy(&missing_tbl_chk.stderr).contains("tables.ghost.uri"),
        "{}",
        String::from_utf8_lossy(&missing_tbl_chk.stderr)
    );

    // `sample://` table URIs and existing `file://` glob URIs pass `workspace check`, while
    // nonexistent `file://` glob roots fail cleanly.
    let existing_glob_dir = home.0.join("glob_ok");
    fs::create_dir_all(&existing_glob_dir).unwrap();
    let existing_file_uri = format!(
        "file://{}{}",
        if existing_glob_dir.to_string_lossy().starts_with('/') {
            ""
        } else {
            "/"
        },
        existing_glob_dir.to_string_lossy().replace('\\', "/")
    );
    let sample_and_file_glob_ws = home.0.join("sample_and_file_glob.toml");
    fs::write(
        &sample_and_file_glob_ws,
        format!(
            "version = 1\n\
             [tables.tpch_nation]\nuri = \"sample://tpch/nation\"\n\
             [tables.local_star]\nuri = \"{existing_file_uri}/*.parquet\"\n\
             [tables.local_qmark]\nuri = \"{existing_file_uri}/part_?.parquet\"\n"
        ),
    )
    .unwrap();
    let valid_uri_chk = goose(&home.0)
        .args([
            "workspace",
            "check",
            sample_and_file_glob_ws.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        valid_uri_chk.status.success(),
        "expected sample:// and existing file:// glob URIs to pass:\n{}",
        String::from_utf8_lossy(&valid_uri_chk.stderr)
    );
    let missing_file_glob_ws = home.0.join("missing_file_glob.toml");
    fs::write(
        &missing_file_glob_ws,
        format!(
            "version = 1\n[tables.bad_file_glob]\nuri = \"{existing_file_uri}/nope/*.parquet\"\n"
        ),
    )
    .unwrap();
    let missing_file_glob_chk = goose(&home.0)
        .args(["workspace", "check", missing_file_glob_ws.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!missing_file_glob_chk.status.success());
    assert!(
        String::from_utf8_lossy(&missing_file_glob_chk.stderr).contains("tables.bad_file_glob.uri"),
        "{}",
        String::from_utf8_lossy(&missing_file_glob_chk.stderr)
    );

    // 2. `goose workspace check --show -w ./Goosefile.toml` normalizes away `/./` segments.
    let show = goose(&home.0)
        .args(["workspace", "check", "--show", "-w", "./Goosefile.toml"])
        .output()
        .unwrap();
    assert!(show.status.success());
    let shown = String::from_utf8(show.stdout).unwrap();
    assert!(!shown.contains("/./"), "expected normalized URIs:\n{shown}");

    // 3. Invalid `catalogs.<name>.type` lists valid catalog `type` values in text and JSON modes.
    let bad_ws = home.0.join("bad.toml");
    fs::write(
        &bad_ws,
        "version = 1\n[catalogs.lake]\ntype = \"icebrg\"\nuri = \".\"\n",
    )
    .unwrap();
    let bad_txt = goose(&home.0)
        .args(["workspace", "check", bad_ws.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!bad_txt.status.success());
    let bad_stderr = String::from_utf8(bad_txt.stderr).unwrap();
    assert!(
        bad_stderr.contains("\"cas\"")
            && bad_stderr.contains("\"iceberg\"")
            && bad_stderr.contains("\"iceberg_rest\"")
            && bad_stderr.contains("\"remote\"")
            && bad_stderr.contains("omit `type`"),
        "bad catalog type stderr:\n{bad_stderr}"
    );
    let bad_json_out = goose(&home.0)
        .args([
            "workspace",
            "check",
            "--format",
            "json",
            bad_ws.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad_json_out.status.success());
    let bad_json: Value = serde_json::from_slice(&bad_json_out.stdout).unwrap();
    assert!(
        bad_json["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("\"iceberg_rest\""),
        "{bad_json}"
    );

    // 4. Local read-only errors point to Goosefile `read_only = true` / `-w`, never `--token`.
    for args in [
        &["-w", "Goosefile.toml", "-c", "CREATE TABLE lake.t(x INT)"][..],
        &["-c", "CREATE TABLE lake.t(x INT)"][..],
    ] {
        let ro = goose(&home.0).args(args).output().unwrap();
        assert!(!ro.status.success());
        let err = String::from_utf8(ro.stderr).unwrap();
        assert!(
            err.contains("error [")
                && err.contains("\n  hint: ")
                && (err.contains("read_only = false") || err.contains("-w <Goosefile>"))
                && !err.contains("--token"),
            "args={args:?} stderr:\n{err}"
        );
    }
}

#[test]
fn auth_default_tenant_write_origin_idempotency_job_list_and_error_format_precedence() {
    let home = CliFixture::new();

    // W-8: Server starts cleanly when `[[auth.tokens]]` omits `tenant` (defaults to "default").
    let server_cfg = home.0.join("server.toml");
    fs::write(
        &server_cfg,
        r#"
[[auth.tokens]]
subject = "maint-bot"
token = "maint-secret"
"#,
    )
    .unwrap();
    let (_server, endpoint) =
        start_server(goose(&home.0), &["--config", server_cfg.to_str().unwrap()]);

    // W-5 negative boundaries: local --idempotency-key without -C, empty key, and multi-statement
    // key. (`--write-origin` is supported locally as well as remotely.)
    let local_origin_ok = goose(&home.0)
        .args(["--write-origin", "managed:gooseflow", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(
        local_origin_ok.status.success(),
        "{}",
        String::from_utf8_lossy(&local_origin_ok.stderr)
    );
    for (args, expected) in [
        (
            &["--idempotency-key", "k1", "-c", "SELECT 1"][..],
            "applies to remote jobs",
        ),
        (
            &[
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "--idempotency-key",
                "   ",
                "-c",
                "SELECT 1",
            ][..],
            "cannot be empty",
        ),
        (
            &[
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "--idempotency-key",
                "k1",
                "-c",
                "SELECT 1; SELECT 2",
            ][..],
            "requires exactly one SQL statement",
        ),
    ] {
        let bad = goose(&home.0).args(args).output().unwrap();
        assert!(!bad.status.success(), "expected failure for {args:?}");
        let stderr = String::from_utf8(bad.stderr).unwrap();
        assert!(stderr.contains(expected), "args={args:?} stderr:\n{stderr}");
    }

    // W-5 positive: `--write-origin managed:gooseflow` and `--idempotency-key` reach the
    // coordinator and deduplicate retries onto the same job_id under default tenant "default".
    let run1 = goose(&home.0)
        .args([
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "--write-origin",
            "managed:gooseflow",
            "--idempotency-key",
            "daily-kpi-2026-12-27",
            "--detach",
            "--format",
            "json",
            "SELECT 42 AS kpi",
        ])
        .output()
        .unwrap();
    assert!(
        run1.status.success(),
        "{}",
        String::from_utf8_lossy(&run1.stderr)
    );
    let sub1: Value = serde_json::from_slice(&run1.stdout).unwrap();
    let job_id = sub1["job_id"].as_str().unwrap();

    let run2 = goose(&home.0)
        .args([
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "--write-origin",
            "managed:gooseflow",
            "--idempotency-key",
            "daily-kpi-2026-12-27",
            "--detach",
            "--format",
            "json",
            "SELECT 42 AS kpi",
        ])
        .output()
        .unwrap();
    assert!(run2.status.success());
    let sub2: Value = serde_json::from_slice(&run2.stdout).unwrap();
    assert_eq!(sub2["job_id"].as_str(), Some(job_id));

    let show = goose(&home.0)
        .args([
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "job",
            "show",
            job_id,
        ])
        .output()
        .unwrap();
    assert!(show.status.success());
    let record: Value = serde_json::from_slice(&show.stdout).unwrap();
    assert_eq!(record["tenant_id"], "default");
    assert_eq!(record["write_origin"]["managed"], "gooseflow");
    assert_eq!(record["idempotency_key"], "daily-kpi-2026-12-27");

    // W-4: `goose job list` honors `--format table` and `goose.toml` `[client].format = "table"`
    // when piped, while keeping piped unconfigured fallback and `--format json` as JSON.
    let client_cfg = home.0.join("client.toml");
    fs::write(&client_cfg, "[client]\nformat = \"table\"\n").unwrap();

    let piped_default = goose(&home.0)
        .args(["-C", &endpoint, "--token", "maint-secret", "job", "list"])
        .output()
        .unwrap();
    assert!(piped_default.status.success());
    let default_json: Value = serde_json::from_slice(&piped_default.stdout).unwrap();
    assert!(default_json["jobs"].is_array());

    for table_out in [
        goose(&home.0)
            .args([
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "list",
                "--format",
                "table",
            ])
            .output()
            .unwrap(),
        goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .env("AI_AGENT", "1")
            .args([
                "--config",
                client_cfg.to_str().unwrap(),
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "list",
            ])
            .output()
            .unwrap(),
    ] {
        assert!(table_out.status.success());
        let text = String::from_utf8(table_out.stdout).unwrap();
        assert!(
            text.starts_with("JOB_ID")
                && text.contains(job_id)
                && text.contains("SELECT 42 AS kpi"),
            "expected human job table:\n{text}"
        );
    }

    let override_json = goose(&home.0)
        .env_remove("GOOSE_NO_CONFIG")
        .args([
            "--config",
            client_cfg.to_str().unwrap(),
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "job",
            "list",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(override_json.status.success());
    assert!(serde_json::from_slice::<Value>(&override_json.stdout).is_ok());

    // `goose job show` shares the exact same format precedence (`--format > GOOSE_FORMAT >
    // --agent > [client].format > TTY / piped default`) and supports `-v` explain output.
    for show_table in [
        goose(&home.0)
            .args([
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "show",
                job_id,
                "--format",
                "table",
            ])
            .output()
            .unwrap(),
        goose(&home.0)
            .env("GOOSE_FORMAT", "table")
            .args([
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "show",
                job_id,
            ])
            .output()
            .unwrap(),
        goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .env("AI_AGENT", "1")
            .args([
                "--config",
                client_cfg.to_str().unwrap(),
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "show",
                job_id,
            ])
            .output()
            .unwrap(),
    ] {
        assert!(show_table.status.success());
        let text = String::from_utf8(show_table.stdout).unwrap();
        for expected in [
            "job_id",
            job_id,
            "state",
            "owner",
            "tenant",
            "write_origin",
            "managed:gooseflow",
            "routing",
            "wall",
            "rows",
            "scanned",
            "io_bytes",
            "sql",
            "SELECT 42 AS kpi",
        ] {
            assert!(
                text.contains(expected),
                "missing {expected:?} in human job show table:\n{text}"
            );
        }
    }

    for show_json in [
        goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .args([
                "--config",
                client_cfg.to_str().unwrap(),
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "job",
                "show",
                job_id,
                "--format",
                "json",
            ])
            .output()
            .unwrap(),
        goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .args([
                "--config",
                client_cfg.to_str().unwrap(),
                "-C",
                &endpoint,
                "--token",
                "maint-secret",
                "--agent",
                "job",
                "show",
                job_id,
            ])
            .output()
            .unwrap(),
    ] {
        assert!(show_json.status.success());
        let parsed: Value = serde_json::from_slice(&show_json.stdout).unwrap();
        assert_eq!(parsed["job_id"], job_id);
        assert_eq!(parsed["write_origin"]["managed"], "gooseflow");
    }

    let _ = goose(&home.0)
        .args([
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "job",
            "wait",
            job_id,
        ])
        .output()
        .unwrap();
    let show_verbose = goose(&home.0)
        .args([
            "-C",
            &endpoint,
            "--token",
            "maint-secret",
            "-v",
            "job",
            "show",
            job_id,
            "--format",
            "table",
        ])
        .output()
        .unwrap();
    assert!(show_verbose.status.success());
    let verbose_text = String::from_utf8(show_verbose.stdout).unwrap();
    assert!(verbose_text.contains("explain"), "{verbose_text}");

    // W-4 error rendering matrix: human `error [<code>]: ... \n  hint: ...` by default even on
    // non-TTY pipes/scripts and under ambient coding-agent env vars without a `goose.toml`,
    // emitting JSON ONLY when `--agent` (`GOOSE_AGENT_MODE`), `--format json`, or
    // `--log-format json` is active.
    for human_err in [
        goose(&home.0)
            .args(["-c", "SELECT * FROM missing_tbl"])
            .output()
            .unwrap(),
        goose(&home.0)
            .env("AI_AGENT", "1")
            .env("CLAUDECODE", "1")
            .args(["-c", "SELECT * FROM missing_tbl"])
            .output()
            .unwrap(),
        goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .env("AI_AGENT", "1")
            .args([
                "--config",
                client_cfg.to_str().unwrap(),
                "-c",
                "SELECT * FROM missing_tbl",
            ])
            .output()
            .unwrap(),
    ] {
        assert!(!human_err.status.success());
        let stderr = String::from_utf8(human_err.stderr).unwrap();
        assert!(
            stderr.starts_with("error [table_not_found]:") && stderr.contains("\n  hint: "),
            "expected human error:\n{stderr}"
        );
    }

    for json_flag in [
        &["--agent"][..],
        &["--format", "json"][..],
        &["--log-format", "json"][..],
    ] {
        let json_err = goose(&home.0)
            .env_remove("GOOSE_NO_CONFIG")
            .args(["--config", client_cfg.to_str().unwrap()])
            .args(json_flag)
            .args(["-c", "SELECT * FROM missing_tbl"])
            .output()
            .unwrap();
        assert!(!json_err.status.success());
        let stderr = String::from_utf8(json_err.stderr).unwrap();
        let envelope: Value = serde_json::from_str(
            stderr
                .lines()
                .last()
                .expect("JSON error envelope line on stderr"),
        )
        .unwrap_or_else(|e| panic!("flags={json_flag:?}: {e}\nstderr={stderr}"));
        assert_eq!(envelope["error"]["code"], "table_not_found");
    }
    let env_agent_err = goose(&home.0)
        .env("GOOSE_AGENT_MODE", "1")
        .args(["-c", "SELECT * FROM missing_tbl"])
        .output()
        .unwrap();
    assert!(!env_agent_err.status.success());
    let env_envelope: Value =
        serde_json::from_slice(&env_agent_err.stderr).expect("GOOSE_AGENT_MODE=1 JSON envelope");
    assert_eq!(env_envelope["error"]["code"], "table_not_found");

    // Deduplicated `max_scan_bytes` hint + `type = "cas"` catalog_type preservation in CLI.
    let cas_dir = home.0.join("cas_wh");
    let ice_dir = home.0.join("ice_wh");
    fs::create_dir_all(&cas_dir).unwrap();
    fs::create_dir_all(&ice_dir).unwrap();
    let big_csv = home.0.join("big.csv");
    fs::write(&big_csv, format!("v\n{}", "12345678\n".repeat(600))).unwrap();
    let cas_ws = home.0.join("cas_ws.toml");
    fs::write(
        &cas_ws,
        format!(
            "version = 1\n[limits]\nmax_scan = 4096\n[catalogs.cas_lake]\ntype = \"cas\"\nuri = \"{}\"\n[catalogs.ice_lake]\ntype = \"iceberg\"\nuri = \"{}\"\n",
            cas_dir.to_string_lossy().replace('\\', "/"),
            ice_dir.to_string_lossy().replace('\\', "/"),
        ),
    )
    .unwrap();
    let show_cats = goose(&home.0)
        .args([
            "-w",
            cas_ws.to_str().unwrap(),
            "--format",
            "json",
            "SHOW CATALOGS",
        ])
        .output()
        .unwrap();
    assert!(
        show_cats.status.success(),
        "{}",
        String::from_utf8_lossy(&show_cats.stderr)
    );
    let cats_json: Value = serde_json::from_slice(&show_cats.stdout).unwrap();
    let cat_rows = cats_json["rows"].as_array().unwrap();
    assert!(
        cat_rows.iter().any(|r| r[0] == "cas_lake" && r[1] == "cas"),
        "{cats_json}"
    );
    assert!(
        cat_rows
            .iter()
            .any(|r| r[0] == "ice_lake" && r[1] == "iceberg"),
        "{cats_json}"
    );

    let scan_sql = format!("SELECT SUM(v) FROM read_csv('{}')", big_csv.display());
    let scan_human = goose(&home.0)
        .args(["-w", cas_ws.to_str().unwrap(), &scan_sql])
        .output()
        .unwrap();
    assert!(!scan_human.status.success());
    let scan_human_err = String::from_utf8(scan_human.stderr).unwrap();
    assert_eq!(
        scan_human_err.trim(),
        "error [quota_exceeded]: Decompressed scan exceeds max_scan_bytes 4096\n  hint: Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml, adjust SET sandbox_max_scan_bytes, or select a larger --profile."
    );

    let scan_json_out = goose(&home.0)
        .args([
            "-w",
            cas_ws.to_str().unwrap(),
            "--format",
            "json",
            &scan_sql,
        ])
        .output()
        .unwrap();
    assert!(!scan_json_out.status.success());
    let scan_env: Value = serde_json::from_slice(&scan_json_out.stderr).unwrap();
    assert_eq!(scan_env["error"]["code"], "quota_exceeded");
    assert_eq!(
        scan_env["error"]["message"],
        "Decompressed scan exceeds max_scan_bytes 4096"
    );
    assert_eq!(
        scan_env["error"]["hint"],
        "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml, adjust SET sandbox_max_scan_bytes, or select a larger --profile."
    );
}
