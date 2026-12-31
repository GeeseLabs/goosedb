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

use std::str::FromStr;

use api::cli::Cli;
use api::cli::Command;
use api::cli::OutputFormat;
use api::config::ByteSize;
use api::config::ServerConfigFile;
use clap::CommandFactory;
use clap::Parser;
use goose_cli::test_utils as api;

#[test]
fn container_memory_envelope_reserves_process_headroom() {
    use api::platform::derive_memory_envelope;
    let limit = 4_294_967_296usize;
    let (query, inbox) = derive_memory_envelope(limit);
    assert_eq!(query, limit / 100 * 80 + limit % 100 * 80 / 100);
    assert_eq!(inbox, 644_245_094);
    assert!(query + inbox < limit);
}
#[test]
fn automatic_query_limits_share_memory_across_server_slots() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(512 << 20))
        .build();
    let resolve = api::platform::resolve_memory_limit_bytes;
    let expected_80 = (512usize << 20) / 100 * 80 + (512usize << 20) % 100 * 80 / 100;
    assert_eq!(resolve(&host, None, None, 1).unwrap(), Some(expected_80));
    assert_eq!(
        resolve(&host, None, None, 4).unwrap(),
        Some(expected_80 / 4)
    );
    assert_eq!(
        resolve(&host, Some("96MiB".parse().unwrap()), None, 4).unwrap(),
        Some(96 << 20)
    );
}

#[cfg(target_os = "linux")]
#[test]
fn bare_metal_meminfo_fallback_resolves_80pct_and_clamps_with_cgroup() {
    let resolve = api::platform::resolve_memory_limit_bytes;
    // Bare-metal host with no cgroup limit falls back to /proc/meminfo MemTotal * 80%.
    let bare_host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .host_file("/proc/meminfo", b"MemTotal:       134217728 kB\n".to_vec())
        .build();
    let ram_128g = 128usize << 30;
    let expected_bare = ram_128g / 100 * 80 + ram_128g % 100 * 80 / 100;
    assert_eq!(
        resolve(&bare_host, None, None, 1).unwrap(),
        Some(expected_bare)
    );
    assert_eq!(
        resolve(&bare_host, None, None, 4).unwrap(),
        Some(expected_bare / 4)
    );

    // When both cgroup limit and host MemTotal exist, take min(cgroup, MemTotal) * 80%.
    let oversubscribed_cg = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(256usize << 30))
        .host_file("/proc/meminfo", b"MemTotal:       134217728 kB\n".to_vec())
        .build();
    assert_eq!(
        resolve(&oversubscribed_cg, None, None, 1).unwrap(),
        Some(expected_bare)
    );

    let tighter_cg = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(16usize << 30))
        .host_file("/proc/meminfo", b"MemTotal:       134217728 kB\n".to_vec())
        .build();
    let ram_16g = 16usize << 30;
    let expected_16g = ram_16g / 100 * 80 + ram_16g % 100 * 80 / 100;
    assert_eq!(
        resolve(&tighter_cg, None, None, 1).unwrap(),
        Some(expected_16g)
    );

    // Worker keeps per-stage memory_limit_bytes explicit-only (None) so slot_capacity
    // stays at full concurrency while WorkerNode's shared root pool enforces 80% capacity
    // and shuffle inbox defaults to 15%; UI defaults to 80% capacity.
    let empty_file = ServerConfigFile::default();
    let worker_cli =
        Cli::try_parse_from(["goose", "worker", "--join", "http://127.0.0.1:8080"]).unwrap();
    let Some(Command::Worker(worker_args)) = worker_cli.command else {
        panic!("expected worker");
    };
    let ui_cli = api::cli::parse_cli_from(["goose", "ui", "--no-config"]).unwrap();
    let Some(Command::Ui(ui_args)) = ui_cli.command else {
        panic!("expected ui");
    };
    let bare_worker_host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .host_file("/proc/meminfo", b"MemTotal:       67108864 kB\n".to_vec())
        .build();
    let ram_64g = 64usize << 30;
    let (expected_64g_query, expected_64g_inbox) = api::platform::derive_memory_envelope(ram_64g);
    let resolved_worker =
        api::worker::resolve_worker_config(&bare_worker_host, &worker_args, &empty_file).unwrap();
    assert_eq!(resolved_worker.memory_limit_bytes, None);
    assert_eq!(
        resolved_worker.shuffle_inbox_limit_bytes,
        Some(expected_64g_inbox)
    );
    let resolved_ui = api::ui::resolve_ui_config(&bare_worker_host, &ui_args, &empty_file).unwrap();
    assert_eq!(resolved_ui.memory_limit_bytes, Some(expected_64g_query));
}

#[test]
fn job_commands_require_url_safe_ids() {
    for op in ["show", "wait", "cancel", "result"] {
        assert!(Cli::try_parse_from(["goose", "job", op, "job_01-A"]).is_ok());
        assert!(Cli::try_parse_from(["goose", "job", op, "../x"]).is_err());
    }
}

#[test]
fn clap_command_tree_exposes_the_supported_subcommands() {
    assert!(api::cli::parse_cli_from(["goose", "mcp"]).is_ok());
    for args in [
        &["goose", "mcp", "--read-only", "--allow-writes"][..],
        &["goose", "mcp", "--max-rows", "1001"],
        &["goose", "serve", "--provisioner", "manual"],
        &[
            "goose",
            "serve",
            "--provisioner-webhook",
            "http://127.0.0.1:9/h",
        ],
        &["goose", "serve", "--min-workers", "1"],
        &["goose", "serve", "--max-workers", "4"],
        &["goose", "serve", "--idle-ttl-secs", "60"],
        &["goose", "serve", "--no-prewarm"],
        &["goose", "flock", "up", "demo"],
        &["goose", "flock", "down", "demo"],
        &["goose", "inspect", "a.csv"],
        &["goose", "diff", "a.csv", "b.csv"],
        &["goose", "copy", "a.csv", "b.parquet"],
    ] {
        assert!(
            api::cli::parse_cli_from(args.iter().copied()).is_err(),
            "{args:?}"
        );
    }
    let cmd = Cli::command();
    cmd.clone().debug_assert();
    let names: Vec<&str> = cmd.get_subcommands().map(|s| s.get_name()).collect();
    assert_eq!(
        names,
        vec![
            "mcp",
            "completions",
            "ui",
            "serve",
            "worker",
            "job",
            "flock",
            "workspace"
        ]
    );
}

#[test]
fn help_groups_visible_options_and_keeps_advanced_options_parseable() {
    for (subcommand, short_hidden, advanced) in [
        (
            None,
            vec!["--cache-dir", "--cache-disk", "--cache-memory"],
            vec![
                "--cache-dir",
                "scratch",
                "--cache-disk",
                "1GiB",
                "--cache-memory",
                "1MiB",
            ],
        ),
        (
            Some("serve"),
            vec![
                "--scale-out-threshold",
                "--shuffle-mode",
                "--shuffle-uri",
                "--default-timeout",
                "--drain-timeout",
                "--idle-exit",
            ],
            vec![
                "--auto-compact",
                "--scale-out-threshold",
                "1MiB",
                "--shuffle-mode",
                "auto",
                "--shuffle-uri",
                "s3://example/tmp",
                "--default-timeout",
                "10s",
                "--drain-timeout",
                "3",
                "--idle-exit",
                "5",
            ],
        ),
        (
            Some("worker"),
            vec!["--transport", "--drain-timeout", "--idle-exit"],
            vec![
                "--transport",
                "tunnel",
                "--drain-timeout",
                "2",
                "--idle-exit",
                "3",
            ],
        ),
    ] {
        let mut short_argv = vec!["goose"];
        if let Some(sub) = subcommand {
            short_argv.push(sub);
        }
        short_argv.push("-h");
        let short_help = api::cli::parse_cli_from(short_argv)
            .unwrap_err()
            .to_string();
        for flag in &short_hidden {
            assert!(
                !short_help.contains(flag),
                "{subcommand:?} -h should hide {flag}:\n{short_help}"
            );
        }
        let mut long_argv = vec!["goose"];
        if let Some(sub) = subcommand {
            long_argv.push(sub);
        }
        long_argv.push("--help");
        let help = api::cli::parse_cli_from(long_argv).unwrap_err().to_string();
        assert!(help.contains("Network & Auth") && help.contains("Execution & Output"));
        for flag in advanced.iter().filter(|s| s.starts_with("--")) {
            assert_eq!(
                help.contains(flag),
                *flag != "--auto-compact",
                "{subcommand:?} {flag}"
            );
        }
        let mut parse_argv = vec!["goose"];
        if let Some(sub) = subcommand {
            parse_argv.push(sub);
        }
        parse_argv.extend(advanced);
        api::cli::parse_cli_from(parse_argv).unwrap();
    }
    // `goose ui -h` stays lean while still accepting hidden tuning flags in `--help`.
    let ui_short = api::cli::parse_cli_from(["goose", "ui", "-h"])
        .unwrap_err()
        .to_string();
    for flag in [
        "--threads",
        "--memory-limit",
        "--scratch-dir",
        "--cache-dir",
    ] {
        assert!(
            !ui_short.contains(flag),
            "ui -h should hide {flag}:\n{ui_short}"
        );
    }
    assert!(api::cli::parse_cli_from(["goose", "serve", "--open"]).is_ok());
}

#[test]
fn all_subcommands_accept_both_version_flags() {
    assert_eq!(
        api::cli::parse_cli_from(["goose", "help"])
            .unwrap_err()
            .exit_code(),
        0
    );
    for command in Cli::command().get_subcommands() {
        for flag in ["-V", "--version"] {
            let error = match api::cli::parse_cli_from(["goose", command.get_name(), flag]) {
                Err(error) => error,
                Ok(_) => panic!("{flag} should display the version and exit"),
            };
            assert_eq!(error.kind(), clap::error::ErrorKind::DisplayVersion);
            assert_eq!(error.exit_code(), 0);
            assert!(error.to_string().contains(env!("CARGO_PKG_VERSION")));
        }
    }
}

#[test]
fn empty_tables_hint_is_interactive_and_scoped_to_the_default_session() {
    let ctx = goose_ir::GlobalContext::isolated().build();
    let control = goose_control::ControlPlane::new(Default::default());
    let mut result =
        api::output::QueryOutput::from(control.execute_sql("SHOW TABLES", None).unwrap());
    assert_eq!(result.total_rows, 0);
    for (terminal, pattern, expected) in [
        (true, Some(""), true),
        (false, Some(""), false),
        (true, Some("missing"), false),
        (true, None, false),
    ] {
        let mut mode = api::output::RenderOptions::new(&ctx, OutputFormat::Table);
        mode.terminal = terminal;
        mode.table_pattern = pattern.map(str::to_owned);
        let mut err = Vec::new();
        api::output::render_sql_output(&result, &mode, false, false, &mut Vec::new(), &mut err)
            .unwrap();
        assert_eq!(
            String::from_utf8(err).unwrap().contains("Hint: no tables"),
            expected
        );
    }
    result = api::output::QueryOutput::from(
        control
            .execute_sql("SHOW TABLES FROM sample.tpch", None)
            .unwrap(),
    );
    let mut mode = api::output::RenderOptions::new(&ctx, OutputFormat::Table);
    mode.terminal = true;
    mode.table_pattern = Some(String::new());
    let mut err = Vec::new();
    api::output::render_sql_output(&result, &mode, false, false, &mut Vec::new(), &mut err)
        .unwrap();
    assert!(err.is_empty());
}

#[test]
fn sql_output_keeps_csv_data_separate_from_diagnostics() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let control = goose_control::ControlPlane::new(goose_control::ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    let path = dir.join("rows.csv");
    let copy = control
        .execute_sql(
            &format!(
                "COPY (SELECT 1 AS n) TO '{}' WITH (FORMAT CSV)",
                path.display()
            ),
            None,
        )
        .unwrap();
    let ctx = goose_ir::GlobalContext::isolated().build();
    let copy = api::output::QueryOutput::from(copy);
    let mut out = Vec::new();
    let mut err = Vec::new();
    for (format, expanded, diagnostic) in [
        (OutputFormat::Table, false, false),
        (OutputFormat::Markdown, false, false),
        (OutputFormat::Jsonl, false, false),
        (OutputFormat::Csv, false, true),
        (OutputFormat::Tsv, false, true),
        (OutputFormat::Json, false, true),
        (OutputFormat::Table, true, true),
    ] {
        for profile in [false, true] {
            out.clear();
            err.clear();
            let mut opts = api::output::RenderOptions::new(&ctx, format);
            if expanded {
                opts.expanded = api::config::ExpandedMode::On;
            }
            api::output::render_sql_output(&copy, &opts, false, profile, &mut out, &mut err)
                .unwrap();
            assert!(!out.is_empty() && !String::from_utf8_lossy(&out).contains("ETL Sink Commit"));
            assert_eq!(
                String::from_utf8_lossy(&err)
                    .matches("ETL Sink Commit")
                    .count(),
                usize::from(diagnostic || profile),
                "{format:?} expanded={expanded} profile={profile}"
            );
            if format == OutputFormat::Json {
                assert!(
                    serde_json::from_slice::<serde_json::Value>(&out).unwrap()["sink_summary"]
                        .is_object()
                );
            }
        }
    }
    assert!(path.is_file());

    let query = control.execute_sql("SELECT 1 AS n", None).unwrap();
    let query = api::output::QueryOutput::from(query);
    out.clear();
    err.clear();
    api::output::render_sql_output(
        &query,
        &api::output::RenderOptions::new(&ctx, OutputFormat::Csv),
        true,
        true,
        &mut out,
        &mut err,
    )
    .unwrap();
    assert_eq!(out, b"n\n1\n");
    let diagnostics = String::from_utf8(err).unwrap();
    assert!(diagnostics.contains("Logical Plan"));
    assert!(diagnostics.contains("White-Box Profile"));

    let explain = control.execute_sql("EXPLAIN SELECT 1 AS n", None).unwrap();
    let explain = api::output::QueryOutput::from(explain);
    out.clear();
    err = Vec::new();
    api::output::render_sql_output(
        &explain,
        &api::output::RenderOptions::new(&ctx, OutputFormat::Csv),
        false,
        false,
        &mut out,
        &mut err,
    )
    .unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        format!(
            "explain\n\"{}\"\n",
            explain.explain_text.unwrap().replace('"', "\"\"")
        )
    );
    assert!(err.is_empty());

    use std::io::Write as _;
    let log = std::sync::Arc::new(parking_lot::Mutex::new(Vec::<u8>::new()));
    struct SharedOut(std::sync::Arc<parking_lot::Mutex<Vec<u8>>>);
    impl std::io::Write for SharedOut {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut buffered_out = std::io::BufWriter::with_capacity(64 * 1024, SharedOut(log.clone()));
    let mut shared_err = SharedOut(log.clone());
    api::output::render_sql_output(
        &query,
        &api::output::RenderOptions::new(&ctx, OutputFormat::Csv),
        false,
        true,
        &mut buffered_out,
        &mut shared_err,
    )
    .unwrap();
    buffered_out.flush().unwrap();
    let combined = String::from_utf8(log.lock().clone()).unwrap();
    let data_pos = combined.find("n\n1\n").unwrap();
    let profile_pos = combined.find("White-Box Profile").unwrap();
    assert!(data_pos < profile_pos, "{combined}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_removed_subcommands_and_legacy_flags() {
    let invalid_invocations: &[&[&str]] = &[
        // Removed top-level subcommands
        &["goose", "up"],
        &["goose", "login", "http://127.0.0.1:8080"],
        &["goose", "catalog", "ls"],
        &["goose", "submit", "-c", "SELECT 1"],
        &["goose", "convert", "a.csv", "b.parquet"],
        &["goose", "perf", "--out", "./cap", "SELECT 1"],
        &["goose", "config", "show"],
        &["goose", "job", "preview", "@last"],
        &["goose", "job", "fetch", "@last"],
        &["goose", "job", "sql", "@last", "SELECT 1"],
        &["goose", "workspace", "plan"],
        &["goose", "workspace", "save"],
        &["goose", "workspace", "schema"],
        &["goose", "workspace", "diff", "a.toml", "b.toml"],
        &["goose", "workspace", "reload"],
        &["goose", "mcp", "--url", "http://127.0.0.1:8080"],
        &["goose", "flock", "reload", "--url", "http://127.0.0.1:8080"],
        &["goose", "sql", "--format", "box", "SELECT 1"],
        &["goose", "sql", "--format", "expanded", "SELECT 1"],
        &["goose", "sql", "--format", "line", "SELECT 1"],
        &["goose", "sql", "--format", "agent", "SELECT 1"],
        // Removed legacy flags
        &["goose", "serve", "--scale-out-mb", "64"],
        &["goose", "serve", "--scale-out-threshold-bytes", "65536"],
        &["goose", "serve", "--cold-scale-out-threshold-mb", "1024"],
        &["goose", "serve", "--auth-token", "secret"],
        &["goose", "serve", "--auth-token-env", "TOK"],
        &["goose", "serve", "--server-config", "srv.toml"],
        &["goose", "serve", "--memory-limit-mb", "256"],
        &["goose", "serve", "--cache-disk-bytes", "1024"],
        &["goose", "serve", "--max-inline-result-bytes", "8192"],
        &["goose", "serve", "--default-max-scan-bytes", "8192"],
        &[
            "goose",
            "worker",
            "--reverse",
            "--join",
            "http://127.0.0.1:8080",
        ],
        &["goose", "worker", "--bind", "127.0.0.1:0"],
        &["goose", "worker", "--token-env", "TOK"],
        &["goose", "worker", "--worker-memory-limit-mb", "512"],
        &["goose", "worker", "--memory-limit-mb", "512"],
        &["goose", "worker", "--server-config", "w.toml"],
        &["goose", "worker", "--result-cache", "1MiB"],
        &["goose", "compact", "--coordinator", "http://127.0.0.1:8080"],
        &["goose", "compact", "--token-env", "TOK"],
        &["goose", "compact", "--format", "csv", "/tmp/tbl"],
        &["goose", "context", "remove", "work"],
        &[
            "goose",
            "jobs",
            "submit",
            "-c",
            "SELECT 1",
            "--max-scan-bytes",
            "1024",
        ],
        &["goose", "jobs", "inspect", "1", "--format", "json"],
        &["goose", "jobs", "ls", "--cursor", "0"],
        &["goose", "sql", "--memory-limit-mb", "256", "-c", "SELECT 1"],
        &["goose", "sql", "--bogus-flag"],
    ];
    for argv in invalid_invocations {
        assert!(
            Cli::try_parse_from(*argv).is_err(),
            "expected clap to reject {argv:?}"
        );
    }
}

#[test]
fn rejects_conflicting_flags() {
    assert!(Cli::try_parse_from(["goose", "sql", "--detach", "--perf", "SELECT 1"]).is_err());
    assert!(
        Cli::try_parse_from(["goose", "serve", "--token", "a", "--token-file", "/tmp/tok",])
            .is_err()
    );
    assert!(
        Cli::try_parse_from([
            "goose",
            "worker",
            "--connect",
            "127.0.0.1:9001",
            "--direct-bind",
            "127.0.0.1:0",
        ])
        .is_err()
    );
    assert!(Cli::try_parse_from(["goose", "jobs", "submit", "q.sql", "-c", "SELECT 1",]).is_err());
    assert!(
        Cli::try_parse_from([
            "goose",
            "context",
            "login",
            "http://127.0.0.1:8080",
            "--token",
            "a",
            "--token-file",
            "/tmp/tok",
        ])
        .is_err()
    );
}

#[test]
fn byte_size_parses_si_iec_raw_and_rejects_invalid() {
    assert_eq!(ByteSize::from_str("0").unwrap(), ByteSize(0));
    assert_eq!(ByteSize::from_str("1024").unwrap(), ByteSize(1024));
    assert_eq!(ByteSize::from_str("1024B").unwrap(), ByteSize(1024));
    assert_eq!(ByteSize::from_str("512K").unwrap(), ByteSize(512_000));
    assert_eq!(ByteSize::from_str("512KB").unwrap(), ByteSize(512_000));
    assert_eq!(ByteSize::from_str("512KiB").unwrap(), ByteSize(512 << 10));
    assert_eq!(ByteSize::from_str("64MB").unwrap(), ByteSize(64_000_000));
    assert_eq!(ByteSize::from_str("64MiB").unwrap(), ByteSize(64 << 20));
    assert_eq!(ByteSize::from_str("2gib").unwrap(), ByteSize(2 << 30));
    assert_eq!(ByteSize::from_str("1GB").unwrap(), ByteSize(1_000_000_000));
    assert_eq!(ByteSize::from_str("1TiB").unwrap(), ByteSize(1 << 40));
    assert_eq!(
        ByteSize::from_str(" 256 MiB ").unwrap(),
        ByteSize(256 << 20)
    );
    assert_eq!(ByteSize::from_str("1.5GiB").unwrap(), ByteSize(1536 << 20));
    assert_eq!(ByteSize(256 << 20).to_string(), "256MiB");
    assert_eq!(ByteSize(0).to_string(), "0B");

    for bad in [
        "",
        "-1",
        "-64MiB",
        "MiB",
        ".5MiB",
        "12XB",
        "18446744073709551615.5",
        "99999999999999TiB",
    ] {
        assert!(
            ByteSize::from_str(bad).is_err(),
            "expected ByteSize to reject '{bad}'"
        );
    }

    // Serde parity: integers, SI/IEC strings, u64::MAX, and error rejection across JSON & TOML.
    assert_eq!(
        serde_json::from_str::<ByteSize>("1048576").unwrap(),
        ByteSize(1 << 20)
    );
    assert_eq!(
        serde_json::from_str::<ByteSize>("\"2.5 MiB\"").unwrap(),
        ByteSize(2_621_440)
    );
    assert_eq!(
        serde_json::from_str::<ByteSize>("\"18.446_744_073_709_551_615 EB\"").unwrap(),
        ByteSize(u64::MAX)
    );
    assert_eq!(
        serde_json::to_string(&ByteSize(1 << 20)).unwrap(),
        "1048576"
    );
    assert!(serde_json::from_str::<ByteSize>("-1").is_err());
    assert!(serde_json::from_str::<ByteSize>("\"16EiB\"").is_err());
    #[derive(serde::Deserialize)]
    struct TomlWrap {
        size: ByteSize,
    }
    assert_eq!(
        toml::from_str::<TomlWrap>("size = 4096").unwrap().size,
        ByteSize(4096)
    );
    assert_eq!(
        toml::from_str::<TomlWrap>("size = \"1.5 GiB\"")
            .unwrap()
            .size,
        ByteSize(1536 << 20)
    );
    assert!(toml::from_str::<TomlWrap>("size = -5").is_err());
}

#[test]
fn allows_sql_comments_starting_with_double_hyphen_in_command_flag() {
    let sql_cli = Cli::try_parse_from(["goose", "-c", "-- hi\nSELECT 1"]).unwrap();
    assert!(sql_cli.command.is_none());
    assert_eq!(sql_cli.sql.command.as_deref(), Some("-- hi\nSELECT 1"));
}

#[test]
fn server_toml_denies_unknown_fields_and_respects_cli_env_toml_precedence() {
    let dir = std::env::temp_dir().join(format!(
        "goose_cli_strict_toml_test_{}",
        goose_io::new_run_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let fs_host = goose_ir::GlobalContext::builder_from_host().build();

    // Unknown key must fail startup immediately.
    let bad_toml = dir.join("bad.toml");
    std::fs::write(&bad_toml, "[server]\nunknown_key = 123\n").unwrap();
    let err = ServerConfigFile::load_from_path(&fs_host, &bad_toml).unwrap_err();
    assert!(
        err.message.contains("unknown field"),
        "expected deny_unknown_fields error, got: {}",
        err.message
    );

    // Valid strict server TOML with human-readable ByteSize strings & raw integers.
    let good_toml = dir.join("server.toml");
    std::fs::write(
        &good_toml,
        r#"
[server]
http = "0.0.0.0:9080"
idle_exit = 90
scale_out_threshold = "32MiB"
max_local_scan = "48MiB"

[auth]
token = "toml-secret"

[execution]
threads = 4
memory_limit = "384MiB"
max_scan = "2GiB"
cache_disk = "4GiB"
cache_memory = 134217728
"#,
    )
    .unwrap();

    let file = ServerConfigFile::load_from_path(&fs_host, &good_toml).unwrap();
    assert_eq!(file.execution.memory_limit, Some(ByteSize(384 << 20)));
    assert_eq!(file.execution.cache_memory, Some(ByteSize(128 << 20)));
    assert_eq!(file.server.scale_out_threshold, Some(ByteSize(32 << 20)));
    assert_eq!(file.server.max_local_scan, Some(ByteSize(48 << 20)));

    // Verify strict precedence: CLI > Env > TOML > Default.
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(1_000_000_000))
        .env("GOOSE_SHUFFLE_INBOX_LIMIT", "1GiB")
        .env("GOOSE_HTTP_ADDR", "127.0.0.1:9090")
        .env("GOOSE_MEMORY_LIMIT", "512MiB")
        .env("GOOSE_IDLE_EXIT_SECS", "45")
        .env("GOOSE_MAX_LOCAL_SCAN", "64MiB")
        .build();
    let serve_cli = Cli::try_parse_from([
        "goose",
        "serve",
        "--http",
        "127.0.0.1:9999",
        "--scale-out-threshold",
        "128MiB",
    ])
    .unwrap();
    let Some(Command::Serve(serve_args)) = serve_cli.command else {
        panic!("expected serve");
    };
    let resolved_serve = api::serve::resolve_serve_config(&host, &serve_args, &file).unwrap();
    // CLI beats Env & TOML
    assert_eq!(resolved_serve.http_addr, "127.0.0.1:9999");
    assert_eq!(resolved_serve.pool.scale_out_threshold_bytes, 128 << 20);
    assert_eq!(resolved_serve.pool.max_local_scan_bytes, Some(64 << 20));
    // Env beats TOML
    assert_eq!(resolved_serve.memory_limit_bytes, Some(512 << 20));
    assert_eq!(
        resolved_serve.idle_exit,
        Some(std::time::Duration::from_secs(45))
    );
    // TOML beats Default
    assert_eq!(resolved_serve.bearer.as_deref(), Some("toml-secret"));
    assert_eq!(resolved_serve.common_threads, Some(4));
    let cache =
        api::platform::resolve_cache_settings(&host, &serve_args.cache, &file.execution, None)
            .unwrap();
    assert_eq!(cache.cache_memory_bytes, 128 << 20);
    assert_eq!(cache.cache_l1_bytes, 16 << 20);

    let worker_cli =
        Cli::try_parse_from(["goose", "worker", "--join", "http://127.0.0.1:8080"]).unwrap();
    let Some(Command::Worker(worker_args)) = worker_cli.command else {
        panic!("expected worker");
    };
    let resolved_worker = api::worker::resolve_worker_config(&host, &worker_args, &file).unwrap();
    assert_eq!(
        resolved_worker.idle_exit,
        Some(std::time::Duration::from_secs(45))
    );
    assert_eq!(resolved_worker.memory_limit_bytes, Some(512 << 20));
    assert_eq!(resolved_worker.shuffle_inbox_limit_bytes, Some(150_000_000));
    assert_eq!(resolved_worker.threads, 4);

    // Multiple workers sharing a large cgroup cap shuffle retention at per-worker memory_limit.
    let host_large_cgroup = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(96usize << 30))
        .env("GOOSE_MEMORY_LIMIT", "12GiB")
        .build();
    let resolved_shared_worker =
        api::worker::resolve_worker_config(&host_large_cgroup, &worker_args, &file).unwrap();
    assert_eq!(
        resolved_shared_worker.memory_limit_bytes,
        Some(12usize << 30)
    );
    assert_eq!(
        resolved_shared_worker.shuffle_inbox_limit_bytes,
        Some(12usize << 30)
    );

    // Outside a cgroup, worker shuffle retention scales with the configured stage memory limit.
    let host_no_cgroup = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .env("GOOSE_MEMORY_LIMIT", "512MiB")
        .build();
    let resolved_bare_worker =
        api::worker::resolve_worker_config(&host_no_cgroup, &worker_args, &file).unwrap();
    assert_eq!(resolved_bare_worker.memory_limit_bytes, Some(512 << 20));
    assert_eq!(
        resolved_bare_worker.shuffle_inbox_limit_bytes,
        Some(512 << 20)
    );

    // `goose ui` aligns with Settings::load + GOOSE_* env precedence and `goose worker` accepts
    // --no-config.
    let ui_cli = api::cli::parse_cli_from(["goose", "ui", "--no-config"]).unwrap();
    let Some(Command::Ui(ui_args)) = ui_cli.command else {
        panic!("expected ui");
    };
    let host_ui = goose_ir::GlobalContext::isolated()
        .env("GOOSE_THREADS", "3")
        .env("GOOSE_MEMORY_LIMIT", "256MiB")
        .env("GOOSE_READ_ONLY", "true")
        .env("GOOSE_SCRATCH_DIR", "/tmp/ui-scratch")
        .build();
    let resolved_ui = api::ui::resolve_ui_config(&host_ui, &ui_args, &file).unwrap();
    assert_eq!(resolved_ui.threads, 3);
    assert_eq!(resolved_ui.memory_limit_bytes, Some(256 << 20));
    assert_eq!(
        resolved_ui.scratch_dir.as_deref(),
        Some(std::path::Path::new("/tmp/ui-scratch"))
    );
    assert!(resolved_ui.read_only);

    let worker_no_cfg =
        api::cli::parse_cli_from(["goose", "worker", "--no-config", "--idle-exit", "5m"]).unwrap();
    assert!(worker_no_cfg.files.no_config);
    let Some(Command::Worker(worker_no_cfg_args)) = worker_no_cfg.command else {
        panic!("expected worker");
    };
    assert_eq!(worker_no_cfg_args.idle_exit.map(|d| d.as_secs()), Some(300));

    // Human-readable durations in TOML and GOOSE_* env vars resolve via DurationSpec.
    let dur_toml = dir.join("dur.toml");
    std::fs::write(
        &dur_toml,
        r#"
[execution]
timeout = "5m"

[server]
drain_timeout = "1000ms"
idle_exit = "24h"
max_input = "64MiB"
max_input_rows = 250000
[[auth.tokens]]
subject = "alice"
tenant = "default"
token = "tok"
quota = { max_memory = "512MiB", max_timeout = "30s", max_scan = "2GiB", max_concurrency = 4 }
"#,
    )
    .unwrap();
    let dur_file = ServerConfigFile::load_from_path(&fs_host, &dur_toml).unwrap();
    assert_eq!(
        dur_file.execution.timeout.and_then(|d| d.checked_millis()),
        Some(300_000)
    );
    assert_eq!(
        dur_file
            .server
            .drain_timeout
            .and_then(|d| d.checked_millis()),
        Some(1_000)
    );
    assert_eq!(dur_file.server.idle_exit.map(|d| d.as_secs()), Some(86_400));
    assert_eq!(
        dur_file.server.max_input.map(|s| s.as_u64()),
        Some(64 << 20)
    );
    assert_eq!(dur_file.server.max_input_rows, Some(250_000));

    // Hidden compatibility alias `--idle-exit-secs` works on both `serve` and `worker`,
    // and `--max-input-rows` / `--max-input-bytes` parse cleanly.
    let serve_alias = api::cli::parse_cli_from([
        "goose",
        "serve",
        "--idle-exit-secs",
        "120",
        "--max-input-rows",
        "5000",
        "--max-input-bytes",
        "1048576",
    ])
    .unwrap();
    let Some(Command::Serve(serve_alias_args)) = serve_alias.command else {
        panic!("expected serve");
    };
    assert_eq!(serve_alias_args.idle_exit.map(|d| d.as_secs()), Some(120));
    assert_eq!(serve_alias_args.max_input_rows, Some(5000));
    assert_eq!(
        serve_alias_args.max_input_bytes.map(|b| b.as_u64()),
        Some(1_048_576)
    );

    let worker_alias =
        api::cli::parse_cli_from(["goose", "worker", "--idle-exit-secs", "45"]).unwrap();
    let Some(Command::Worker(worker_alias_args)) = worker_alias.command else {
        panic!("expected worker");
    };
    assert_eq!(worker_alias_args.idle_exit.map(|d| d.as_secs()), Some(45));
    assert_eq!(
        dur_file.auth.tokens[0].quota.max_memory_bytes,
        Some(512 << 20)
    );
    assert_eq!(dur_file.auth.tokens[0].quota.max_timeout_ms, Some(30_000));
    assert_eq!(dur_file.auth.tokens[0].quota.max_scan_bytes, Some(2 << 30));

    // Sub-second values must be rejected in TOML and env vars rather than truncating to 0s.
    let subsec_toml = dir.join("subsec.toml");
    std::fs::write(&subsec_toml, "[server]\nidle_exit = \"500ms\"\n").unwrap();
    assert!(ServerConfigFile::load_from_path(&fs_host, &subsec_toml).is_err());

    let host_subsec = goose_ir::GlobalContext::isolated()
        .env("GOOSE_IDLE_EXIT_SECS", "500ms")
        .build();
    assert!(api::serve::resolve_serve_config(&host_subsec, &serve_args, &file).is_err());

    // Removed legacy sections (`[repl]`, `[output]`, `[cache]`, `[pool]`, `[access]`) and
    // removed autoscaler keys are rejected.
    for snippet in [
        "[repl]\nhistory_size = 100\n",
        "[output]\ntiming = true\n",
        "[cache]\ncache_disk = \"1GiB\"\n",
        "[pool]\nscale_out_threshold = \"32MiB\"\n",
        "[access]\ndefault_deny = true\n",
        "[server]\nworkers = 4\n",
        "[server]\nprovisioner = \"manual\"\n",
        "[server]\nmin_workers = 1\n",
        "[server]\nmax_workers = 4\n",
        "[server]\nidle_ttl = \"60s\"\n",
    ] {
        let bad_cfg = dir.join("bad_cfg.toml");
        std::fs::write(&bad_cfg, snippet).unwrap();
        assert!(
            ServerConfigFile::load_from_path(&fs_host, &bad_cfg).is_err(),
            "removed section/key should fail: {snippet}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn result_cache_budget_follows_flag_environment_file_and_memory_limit() {
    let resolve = |flag: &[&str], env: Option<&str>, toml: &str, memory: &str| {
        let mut host = goose_ir::GlobalContext::isolated().env("GOOSE_MEMORY_LIMIT", memory);
        if let Some(value) = env {
            host = host.env("GOOSE_RESULT_CACHE_BYTES", value);
        }
        let host = host.build();
        let argv = [&["goose", "serve", "--no-config"], flag].concat();
        let Some(Command::Serve(args)) = Cli::try_parse_from(argv).unwrap().command else {
            panic!("expected serve");
        };
        let file = toml::from_str::<ServerConfigFile>(toml).unwrap();
        let cache = api::serve::resolve_serve_config(&host, &args, &file)
            .unwrap()
            .result_cache;
        (cache.is_active(), cache.max_bytes, cache.max_entry_bytes)
    };
    let file = "[server]\nresult_cache_bytes = \"32MiB\"";
    let flag = ["--result-cache-bytes", "1MiB"];
    let (kib, mib) = (1 << 10, 1 << 20);
    for (actual, expected) in [
        (resolve(&[], None, "", "8GiB"), (true, 64 * mib, 4 * mib)),
        (resolve(&[], None, "", "512MiB"), (true, 32 * mib, 4 * mib)),
        (resolve(&[], None, "", "1MiB"), (true, 64 * kib, 64 * kib)),
        (resolve(&[], None, file, "8GiB"), (true, 32 * mib, 4 * mib)),
        (resolve(&[], Some("0"), file, "8GiB"), (false, 0, 0)),
        (resolve(&flag, Some("0"), file, "8GiB"), (true, mib, mib)),
    ] {
        assert_eq!(actual, expected);
    }
}

#[test]
fn split_sql_statements_respects_quotes_and_comments() {
    let script = r#"
        -- comment with ; semicolon
        SELECT 'a;b''c;d' AS s;
        /* block ; /* nested ; */ comment */
        SELECT "col;name" FROM t;
        SELECT 1
    "#;
    let parts = goose_control::split_sql_statements(script);
    assert_eq!(parts.len(), 3);
    assert!(parts[0].contains("SELECT 'a;b''c;d' AS s"));
    assert!(parts[1].contains(r#"SELECT "col;name" FROM t"#));
    assert_eq!(parts[2], "SELECT 1");
}

#[test]
fn stale_config_token_file_does_not_override_explicit_or_env_bearer() {
    let mut file = ServerConfigFile::default();
    file.auth.token_file = Some(std::path::PathBuf::from("/nonexistent/stale/goose-token"));

    // Baseline without higher-priority credentials still fails cleanly on the missing token file.
    let host_empty = goose_ir::GlobalContext::isolated().build();
    let Some(Command::Serve(serve_bare)) = Cli::try_parse_from(["goose", "serve"]).unwrap().command
    else {
        panic!("expected serve");
    };
    assert!(api::serve::resolve_serve_config(&host_empty, &serve_bare, &file).is_err());

    // Explicit --token beats stale config token_file for the server.
    let Some(Command::Serve(serve_cli)) =
        Cli::try_parse_from(["goose", "serve", "--token", "cli-secret"])
            .unwrap()
            .command
    else {
        panic!("expected serve");
    };
    let resolved = api::serve::resolve_serve_config(&host_empty, &serve_cli, &file).unwrap();
    assert_eq!(resolved.bearer.as_deref(), Some("cli-secret"));

    assert!(Cli::try_parse_from(["goose", "worker", "--token", "cli-secret"]).is_err());

    // GOOSE_TOKEN env beats stale config token_file for the server.
    let host_env = goose_ir::GlobalContext::isolated()
        .env("GOOSE_TOKEN", "env-secret")
        .build();
    let resolved_env = api::serve::resolve_serve_config(&host_env, &serve_bare, &file).unwrap();
    assert_eq!(resolved_env.bearer.as_deref(), Some("env-secret"));
    assert!(
        api::config::cluster_credentials(&host_env, None, &file.auth)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn retired_server_worker_and_cache_options_are_rejected() {
    assert!(api::cli::parse_cli_from(["goose", "--cache-l1", "1", "-c", "SELECT 1"]).is_err());
    for (scope, section, key) in [
        ("serve", "server", "pg"),
        ("serve", "server", "reverse_worker_bind"),
        ("serve", "execution", "result_cache"),
        ("serve", "server", "auto_compact_interval_secs"),
        ("serve", "execution", "cache_l1"),
        ("serve", "execution", "cache_block"),
        ("serve", "server", "max_inline_result"),
        ("serve", "server", "cold_scale_out_threshold"),
        ("serve", "server", "target_bytes_per_worker"),
        ("serve", "server", "slots_per_worker"),
        ("serve", "server", "provision_timeout_secs"),
        ("serve", "server", "provision_grace_secs"),
        ("serve", "server", "local_fallback_on_timeout"),
        ("serve", "server", "oom_retry_enabled"),
        ("worker", "execution", "shuffle_inbox_limit"),
    ] {
        let flag = format!("--{}", key.replace('_', "-"));
        let commands: &[&[&str]] = if key.starts_with("cache_") || key == "result_cache" {
            &[&["serve"], &["worker"], &[]]
        } else if scope == "serve" {
            &[&["serve"]]
        } else {
            &[&["worker"]]
        };
        for cmd in commands {
            let mut argv = vec!["goose"];
            argv.extend_from_slice(cmd);
            argv.push(&flag);
            argv.push("1");
            let error = Cli::try_parse_from(argv).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{cmd:?} {flag}"
            );
        }
        let config = format!("[{section}]\n{key} = 1");
        let error = toml::from_str::<ServerConfigFile>(&config).unwrap_err();
        assert!(
            error.to_string().contains("unknown field"),
            "{section}.{key}: {error}"
        );
    }
}

#[test]
fn token_flags_accept_leading_hyphen_values() {
    let sql_bare = api::cli::parse_cli_from([
        "goose",
        "--connect",
        "http://127.0.0.1:8080",
        "--token",
        "-I_secret",
        "-c",
        "SELECT 1",
    ])
    .unwrap();
    assert!(sql_bare.command.is_none());
    assert_eq!(
        sql_bare.sql.options.remote.token.as_deref(),
        Some("-I_secret")
    );
    assert_eq!(sql_bare.sql.command.as_deref(), Some("SELECT 1"));

    let Some(Command::Serve(serve_cmd)) =
        api::cli::parse_cli_from(["goose", "serve", "--token", "-I_secret"])
            .unwrap()
            .command
    else {
        panic!("expected serve");
    };
    assert_eq!(serve_cmd.token.as_deref(), Some("-I_secret"));
}

#[test]
fn file_limit_target_respects_the_hard_limit_and_kernel_ceiling() {
    use api::entry::clamp_nofile_target as clamp;
    const INFINITY: u64 = u64::MAX;
    // An unlimited hard limit is lowered to the kernel ceiling.
    assert_eq!(
        clamp(1024, INFINITY, INFINITY, Some(1 << 20)),
        Some((1 << 20, 1 << 20))
    );
    assert_eq!(
        clamp(1024, INFINITY, INFINITY, None),
        Some((INFINITY, INFINITY))
    );
    // A ceiling below the hard limit bounds both limits.
    assert_eq!(
        clamp(1024, 524_288, 524_288, Some(65_536)),
        Some((65_536, 65_536))
    );
    // A ceiling above the hard limit leaves the hard limit in place.
    assert_eq!(clamp(1024, 4096, 4096, Some(1 << 20)), Some((4096, 4096)));
    // The desired soft limit can be lower than the hard limit.
    assert_eq!(clamp(256, 4096, 2048, Some(1 << 20)), Some((2048, 4096)));
    // An inherited soft limit already at or above the target is kept.
    assert_eq!(clamp(4096, 4096, 4096, None), None);
    assert_eq!(clamp(8192, INFINITY, INFINITY, Some(4096)), None);
    assert_eq!(clamp(1024, 4096, 4096, Some(0)), None);
}

#[test]
fn malformed_nr_open_text_is_ignored() {
    use api::entry::parse_nr_open;
    assert_eq!(parse_nr_open::<u64>("1048576\n"), Some(1_048_576));
    assert_eq!(parse_nr_open::<u64>(" 4096 "), Some(4096));
    for text in [
        "",
        "\n",
        "unlimited",
        "-1",
        "12 34",
        "0x100000",
        "99999999999999999999",
    ] {
        assert_eq!(parse_nr_open::<u64>(text), None, "{text:?}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn nr_open_ceiling_reads_through_the_host_boundary() {
    for (text, expected) in [("65536\n", Some(65_536)), ("garbage", None)] {
        let host = goose_ir::GlobalContext::isolated()
            .host_file(api::entry::NR_OPEN_PATH, text)
            .build();
        assert_eq!(api::entry::nr_open_ceiling(&host), expected, "{text:?}");
    }
    let missing = goose_ir::GlobalContext::isolated().build();
    assert_eq!(api::entry::nr_open_ceiling(&missing), None);
}

#[test]
fn serve_read_only_resolves_from_flag_env_and_server_config() {
    let Some(Command::Serve(args_flag)) =
        api::cli::parse_cli_from(["goose", "serve", "--read-only"])
            .unwrap()
            .command
    else {
        panic!("expected serve");
    };
    assert!(args_flag.read_only);

    let cfg: ServerConfigFile = toml::from_str("[server]\nread_only = true\n").unwrap();
    assert_eq!(cfg.server.read_only, Some(true));

    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_READ_ONLY", "true")
        .build();
    assert!(api::config::resolve_bool_env(&host, false, "GOOSE_READ_ONLY", false).unwrap());
}

#[test]
fn serve_job_storage_resolves_cli_env_and_toml() {
    use goose_control::JobStoreTier::Memory;
    use goose_control::JobStoreTier::ObjectStore;
    use goose_control::JobStoreTier::Scratch;
    let resolve = |ctx: &goose_ir::GlobalContext, flags: &[&str], config: &str| {
        let Some(Command::Serve(args)) =
            Cli::try_parse_from(["goose", "serve"].into_iter().chain(flags.iter().copied()))
                .unwrap()
                .command
        else {
            unreachable!()
        };
        api::serve::resolve_serve_config(ctx, &args, &toml::from_str(config).unwrap())
    };
    let host = goose_ir::GlobalContext::isolated().build();
    for flags in [
        ["--state-uri", "/tmp/state"],
        ["--job-store-tier", "scratch"],
        ["--job-store-tier", "object-store"],
    ] {
        assert!(resolve(&host, &flags, "").is_err());
    }
    assert!(Cli::try_parse_from(["goose", "serve", "--job-store-tier", "disk"]).is_err());
    assert_eq!(resolve(&host, &[], "").unwrap().job_store_tier, Memory);
    assert_eq!(
        resolve(&host, &["--scratch-dir", "tmp"], "")
            .unwrap()
            .job_store_tier,
        Scratch
    );
    let file = "[server]\nstate_uri='s3://bucket/file'\njob_store_tier='auto'\n[execution]\nscratch_dir='tmp'";
    assert_eq!(
        resolve(&host, &[], file).unwrap().job_store_tier,
        ObjectStore
    );
    let env = goose_ir::GlobalContext::isolated()
        .env("GOOSE_STATE_URI", "s3://bucket/env")
        .env("GOOSE_JOB_STORE_TIER", "scratch")
        .build();
    let resolved = resolve(&env, &[], file).unwrap();
    assert_eq!(resolved.job_store_tier, Scratch);
    assert_eq!(resolved.state_uri.as_deref(), Some("s3://bucket/env"));
    let cli = resolve(
        &env,
        &[
            "--job-store-tier",
            "memory",
            "--state-uri",
            "s3://bucket/cli",
        ],
        file,
    )
    .unwrap();
    assert_eq!(cli.job_store_tier, Memory);
    assert_eq!(cli.state_uri.as_deref(), Some("s3://bucket/cli"));
}

#[test]
fn resolve_worker_id_uses_os_hostname_when_env_missing_and_avoids_collisions() {
    let pid = std::process::id();

    let host = goose_ir::GlobalContext::isolated().build();

    // Explicit --id is returned verbatim.
    assert_eq!(
        api::worker::resolve_worker_id(&host, Some("custom-worker-1")),
        "custom-worker-1"
    );

    // When HOSTNAME env is absent (e.g. under systemd), fall back to the OS hostname plus
    // pid and random hex suffix so homogeneous nodes with matching PIDs cannot collide.
    let from_os = api::worker::resolve_worker_id_with(&host, None, Some("ip-10-0-1-42\n"));
    let prefix = format!("ip-10-0-1-42-{pid}-");
    assert!(
        from_os.starts_with(&prefix),
        "unexpected worker id: {from_os}"
    );
    assert_eq!(from_os.len(), prefix.len() + 8);

    // Real OS hostname resolution (without HOSTNAME env) never falls back to bare `worker-<pid>`.
    let live_os = api::worker::resolve_worker_id(&host, None);
    assert_ne!(live_os, format!("worker-{pid}"));
    #[cfg(unix)]
    assert!(
        !live_os.starts_with(&format!("worker-{pid}-")),
        "expected OS hostname prefix on Unix, got: {live_os}"
    );

    // Even if both HOSTNAME and OS hostname are unavailable, include a random suffix and
    // produce distinct IDs across calls.
    let fallback_a = api::worker::resolve_worker_id_with(&host, None, Some("   "));
    let fallback_b = api::worker::resolve_worker_id_with(&host, None, None);
    let fallback_prefix = format!("worker-{pid}-");
    assert!(fallback_a.starts_with(&fallback_prefix), "{fallback_a}");
    assert!(fallback_b.starts_with(&fallback_prefix), "{fallback_b}");
    assert_ne!(fallback_a, fallback_b);

    // Explicit HOSTNAME env takes precedence over OS hostname while keeping the unique suffix.
    let with_env = goose_ir::GlobalContext::isolated()
        .env("HOSTNAME", "ec2-node-7")
        .build();
    let from_env = api::worker::resolve_worker_id_with(&with_env, None, Some("ignored-os-host"));
    assert!(
        from_env.starts_with(&format!("ec2-node-7-{pid}-")),
        "unexpected env worker id: {from_env}"
    );

    // Hostnames with spaces, apostrophes, slashes, or Unicode are sanitized to the coordinator's
    // [A-Za-z0-9._-] character set, falling back to os_host then "worker" when empty.
    let is_valid_worker_id = |id: &str| {
        !id.is_empty()
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    let isolated = goose_ir::GlobalContext::isolated().build();
    let mac =
        api::worker::resolve_worker_id_with(&isolated, None, Some("Alice's MacBook Pro.local"));
    assert!(is_valid_worker_id(&mac), "invalid worker id: {mac}");
    assert!(
        mac.starts_with(&format!("Alice-s-MacBook-Pro.local-{pid}-")),
        "{mac}"
    );

    let slashed = api::worker::resolve_worker_id_with(&isolated, None, Some("..prod/node 01--"));
    assert!(is_valid_worker_id(&slashed), "invalid worker id: {slashed}");
    assert!(
        slashed.starts_with(&format!("prod-node-01-{pid}-")),
        "{slashed}"
    );

    let unicode_only = api::worker::resolve_worker_id_with(&isolated, None, Some("主机名/!!!"));
    assert!(
        is_valid_worker_id(&unicode_only),
        "invalid worker id: {unicode_only}"
    );
    assert!(
        unicode_only.starts_with(&format!("worker-{pid}-")),
        "{unicode_only}"
    );

    // Invalid-only HOSTNAME env falls back to sanitized os_host instead of failing registration.
    let bad_env = goose_ir::GlobalContext::isolated()
        .env("HOSTNAME", "主机名///")
        .build();
    let recovered =
        api::worker::resolve_worker_id_with(&bad_env, None, Some("ec2-fallback.internal"));
    assert!(
        is_valid_worker_id(&recovered),
        "invalid worker id: {recovered}"
    );
    assert!(
        recovered.starts_with(&format!("ec2-fallback.internal-{pid}-")),
        "{recovered}"
    );
}

#[test]
fn resolve_threads_rejects_zero_across_cli_env_and_toml() {
    let clean = goose_ir::GlobalContext::isolated().build();
    for (cli, toml) in [(Some(0), None), (Some(0), Some(4)), (None, Some(0))] {
        let err = api::platform::resolve_optional_threads(&clean, cli, toml).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidRequest);
        assert_eq!(err.message, "thread count must be at least 1");
        let err2 = api::platform::resolve_threads(&clean, cli, toml).unwrap_err();
        assert_eq!(err2.code, goose_ir::ErrorCode::InvalidRequest);
        assert_eq!(err2.message, "thread count must be at least 1");
    }
    assert_eq!(
        api::platform::resolve_optional_threads(&clean, Some(1), None).unwrap(),
        Some(1)
    );

    let zero_env = goose_ir::GlobalContext::isolated()
        .env("GOOSE_THREADS", "0")
        .build();
    let err = api::platform::resolve_threads(&zero_env, None, Some(4)).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::InvalidRequest);
    assert_eq!(err.message, "thread count must be at least 1");
    // Explicit valid `--threads 2` on the command line overrides `GOOSE_THREADS=0`.
    assert_eq!(
        api::platform::resolve_threads(&zero_env, Some(2), None).unwrap(),
        2
    );
}
