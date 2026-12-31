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

use api::cli::*;
use api::config::ByteSize;
use clap::CommandFactory as _;
use goose_cli::test_utils as api;

#[test]
fn cli_command_tree_passes_clap_debug_assert() {
    Cli::command().debug_assert();
}

#[test]
fn root_command_is_sql_entry_and_bare_positionals_emit_dash_c_hint() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let dir_name = dir.to_str().unwrap();
    let existing = dir.join("already.parquet");
    std::fs::write(&existing, []).unwrap();
    let existing = existing.to_str().unwrap();

    // Explicit `-d`/`--catalog` + `-c` / `-f` parse directly on the root command.
    let with_cat = parse_cli_from(["goose", "-d", dir_name, "-c", "SELECT 1"]).unwrap();
    assert!(with_cat.command.is_none());
    assert_eq!(
        with_cat.sql.options.context.catalog.as_deref(),
        Some(dir_name)
    );
    assert_eq!(with_cat.sql.command.as_deref(), Some("SELECT 1"));

    let with_file = parse_cli_from(["goose", "--catalog", dir_name, "-f", "setup.sql"]).unwrap();
    assert!(with_file.command.is_none());
    assert_eq!(
        with_file.sql.options.context.catalog.as_deref(),
        Some(dir_name)
    );
    assert_eq!(
        with_file.sql.file.as_deref(),
        Some(std::path::Path::new("setup.sql"))
    );

    // Removed catalog flag aliases remain rejected.
    assert!(parse_cli_from(["goose", "--warehouse", dir_name, "-c", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "--database", dir_name, "-c", "SELECT 1"]).is_err());

    // Bare positional SQL, file, directory, and `goose sql` fail deterministically with `-c` hints.
    let sql_pos = parse_cli_from(["goose", "SELECT 1"])
        .unwrap_err()
        .to_string();
    assert!(sql_pos.contains("goose -c \"SELECT 1\""), "{sql_pos}");

    let file_pos = parse_cli_from(["goose", existing]).unwrap_err().to_string();
    assert!(
        file_pos.contains(&format!("goose -c \"SELECT * FROM '{existing}'\"")),
        "{file_pos}"
    );

    let dir_pos = parse_cli_from(["goose", dir_name]).unwrap_err().to_string();
    assert!(
        dir_pos.contains(&format!("goose -d \"{dir_name}\" -c \"SHOW TABLES\"")),
        "{dir_pos}"
    );

    let removed_sql = parse_cli_from(["goose", "sql", "-c", "SELECT 1"])
        .unwrap_err()
        .to_string();
    assert!(
        removed_sql.contains("'goose sql' was removed") && removed_sql.contains("goose -c"),
        "{removed_sql}"
    );

    // Bare positional after flags also emits the `-c` hint.
    let after_flag = parse_cli_from(["goose", "--format", "json", "SELECT 1"])
        .unwrap_err()
        .to_string();
    assert!(after_flag.contains("goose -c \"SELECT 1\""), "{after_flag}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn serve_listen_aliases() {
    for flag in ["--http", "--listen", "--bind"] {
        let Some(Command::Serve(args)) = parse_cli_from(["goose", "serve", flag, "localhost:0"])
            .unwrap()
            .command
        else {
            panic!("Expected serve command");
        };
        assert_eq!(args.http.as_deref(), Some("localhost:0"));
    }
}

#[test]
fn root_sql_options_and_output_path_parse() {
    let cli = parse_cli_from([
        "goose",
        "-d",
        "sample://tpch?sf=0.01",
        "-c",
        "CALL sample_query('tpch', 6)",
        "--format",
        "json",
    ])
    .unwrap();
    assert!(cli.command.is_none());
    assert_eq!(
        cli.sql.options.context.catalog.as_deref(),
        Some("sample://tpch?sf=0.01")
    );
    assert_eq!(
        cli.sql.command.as_deref(),
        Some("CALL sample_query('tpch', 6)")
    );
    assert_eq!(cli.sql.options.format, Some(OutputFormat::Json));

    let with_out = parse_cli_from(["goose", "-c", "SELECT 1", "-o", "out.parquet"]).unwrap();
    assert!(with_out.command.is_none());
    assert_eq!(
        with_out.sql.output.as_deref(),
        Some(std::path::Path::new("out.parquet"))
    );
    assert!(parse_cli_from(["goose", "--detach", "-o", "out.parquet", "-c", "SELECT 1"]).is_err());

    for fmt_flag in ["jsonl", "ndjson"] {
        let cli_jl =
            parse_cli_from(["goose", "-c", "SELECT 1 AS a", "--format", fmt_flag]).unwrap();
        assert!(cli_jl.command.is_none());
        assert_eq!(cli_jl.sql.options.format, Some(OutputFormat::Jsonl));
        assert_eq!(OutputFormat::parse(fmt_flag).unwrap(), OutputFormat::Jsonl);
    }

    let serve = parse_cli_from([
        "goose",
        "serve",
        "-d",
        "s3://my-bucket/lake",
        "--auto-compact",
        "--scale-out-threshold",
        "64MiB",
    ])
    .unwrap();
    match serve.command {
        Some(Command::Serve(args)) => {
            assert_eq!(args.catalog.as_deref(), Some("s3://my-bucket/lake"));
            assert!(args.auto_compact);
            assert_eq!(args.scale_out_threshold, Some(ByteSize(64 << 20)));
        }
        other => panic!("expected Serve command, got {other:?}"),
    }
    assert!(
        parse_cli_from(["goose", "serve", "sample://tpch?sf=0.01"]).is_err(),
        "positional catalog on `goose serve` should be rejected"
    );
}

#[test]
fn header_and_no_header_flags_parse_and_conflict() {
    for args in [
        &[
            "goose",
            "-f",
            "script.sql",
            "--format",
            "tsv",
            "--no-header",
        ][..],
        &[
            "goose",
            "-f",
            "script.sql",
            "--format",
            "tsv",
            "--no-headers",
        ][..],
        &["goose", "--no-headers", "-c", "SELECT 1"][..],
    ] {
        let cli = parse_cli_from(args.iter().copied()).unwrap();
        assert!(cli.command.is_none());
        assert!(cli.sql.options.no_header, "{args:?}");
        assert!(!cli.sql.options.header, "{args:?}");
    }
    for args in [
        &["goose", "--header", "-c", "SELECT 1"][..],
        &["goose", "--headers", "-c", "SELECT 1"][..],
    ] {
        let cli = parse_cli_from(args.iter().copied()).unwrap();
        assert!(cli.command.is_none());
        assert!(cli.sql.options.header, "{args:?}");
        assert!(!cli.sql.options.no_header, "{args:?}");
    }
    assert!(parse_cli_from(["goose", "--header", "--no-header", "-c", "SELECT 1"]).is_err());
}

#[test]
fn serve_parses_workspace_profile_flag() {
    let parsed = parse_cli_from([
        "goose",
        "serve",
        "--dev-token",
        "-w",
        "Goosefile.toml",
        "--profile",
        "prod",
        "--http",
        "127.0.0.1:0",
        "--idle-exit",
        "300",
    ])
    .unwrap();
    let Some(Command::Serve(args)) = parsed.command else {
        panic!("expected Serve command");
    };
    assert_eq!(args.workspace.as_deref(), Some("Goosefile.toml"));
    assert_eq!(args.profile.as_deref(), Some("prod"));
    assert_eq!(args.idle_exit.map(|d| d.as_secs()), Some(300));

    let dur = parse_cli_from([
        "goose",
        "serve",
        "--dev-token",
        "--default-timeout",
        "5m",
        "--drain-timeout",
        "30s",
        "--idle-exit",
        "2m",
    ])
    .unwrap();
    let Some(Command::Serve(dur_args)) = dur.command else {
        panic!("expected Serve command");
    };
    assert_eq!(
        dur_args.default_timeout.and_then(|d| d.checked_millis()),
        Some(300_000)
    );
    assert_eq!(
        dur_args.drain_timeout.and_then(|d| d.checked_millis()),
        Some(30_000)
    );
    assert_eq!(dur_args.idle_exit.map(|d| d.as_secs()), Some(120));

    // Legacy `-secs` names remain accepted as hidden aliases.
    let legacy = parse_cli_from([
        "goose",
        "serve",
        "--dev-token",
        "--default-timeout-secs",
        "5m",
        "--drain-timeout-secs",
        "1000ms",
        "--idle-exit",
        "30s",
    ])
    .unwrap();
    let Some(Command::Serve(legacy_args)) = legacy.command else {
        panic!("expected Serve command");
    };
    assert_eq!(
        legacy_args.default_timeout.and_then(|d| d.checked_millis()),
        Some(300_000)
    );
    assert_eq!(
        legacy_args.drain_timeout.and_then(|d| d.checked_millis()),
        Some(1_000)
    );
    assert_eq!(legacy_args.idle_exit.map(|d| d.as_secs()), Some(30));

    let serve_help = parse_cli_from(["goose", "serve", "--help"])
        .unwrap_err()
        .to_string();
    assert!(serve_help.contains("--default-timeout"));
    assert!(serve_help.contains("--drain-timeout"));
    assert!(!serve_help.contains("--default-timeout-secs"));
    assert!(!serve_help.contains("--drain-timeout-secs"));

    // Worker accepts canonical --drain-timeout and hidden alias --drain-timeout-secs.
    for flag in ["--drain-timeout", "--drain-timeout-secs"] {
        let parsed = parse_cli_from(["goose", "worker", flag, "45s"]).unwrap();
        let Some(Command::Worker(w_args)) = parsed.command else {
            panic!("expected Worker command");
        };
        assert_eq!(w_args.drain_timeout.map(|d| d.as_secs()), Some(45));
    }

    // Sub-second values must be rejected rather than silently truncated to 0 seconds.
    for flag in [
        "--default-timeout",
        "--default-timeout-secs",
        "--drain-timeout",
        "--drain-timeout-secs",
        "--idle-exit",
    ] {
        for bad in ["500ms", "1500ms"] {
            assert!(
                parse_cli_from(["goose", "serve", "--dev-token", flag, bad]).is_err(),
                "expected {flag} {bad} to fail"
            );
        }
    }
}

#[test]
fn bare_goose_enters_sql_repl_and_removed_flags_and_subcommands_fail() {
    let bare = parse_cli_from(["goose"]).unwrap();
    assert!(bare.command.is_none());
    assert!(bare.sql.command.is_none() && bare.sql.file.is_none());

    let profiled = parse_cli_from([
        "goose",
        "-w",
        "Goosefile.toml",
        "--profile",
        "prod",
        "-c",
        "SHOW CATALOGS",
    ])
    .unwrap();
    assert!(profiled.command.is_none());
    assert_eq!(
        profiled.sql.options.context.profile.as_deref(),
        Some("prod")
    );
    assert!(!profiled.sql.perf);

    let perf_sql = parse_cli_from([
        "goose",
        "--perf",
        "--perf-out",
        "./trace.json",
        "-c",
        "SELECT 1",
    ])
    .unwrap();
    assert!(perf_sql.command.is_none());
    assert!(perf_sql.sql.perf);
    assert_eq!(
        perf_sql.sql.perf_out.as_deref(),
        Some(std::path::Path::new("./trace.json"))
    );
    assert!(parse_cli_from(["goose", "--perf", "--export", "out.html", "-c", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "--evidence-out", "dir", "-c", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "--agent", "-c", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "--no-agent", "-c", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "flock", "workers", "--json"]).is_err());
    assert!(parse_cli_from(["goose", "flock", "workers", "--format", "json"]).is_ok());

    // Removed top-level subcommands fail deterministically.
    for removed in [
        "sql", "perf", "config", "convert", "inspect", "diff", "copy",
    ] {
        assert!(
            parse_cli_from(["goose", removed]).is_err(),
            "removed subcommand `{removed}` should be rejected"
        );
    }

    // `goose job result` absorbs preview (`--limit`/`--offset`) and fetch (`-o <path>`).
    let Some(Command::Job(job_res)) = parse_cli_from([
        "goose",
        "job",
        "result",
        "@daily_orders",
        "--limit",
        "25",
        "--offset",
        "5",
        "-o",
        "out.csv",
        "-x",
        "--ascii",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Job command");
    };
    let api::cli::JobCommand::Result {
        reference,
        limit,
        offset,
        output,
        expanded,
        ascii,
        ..
    } = job_res.operation
    else {
        panic!("expected JobCommand::Result");
    };
    assert_eq!(reference, "@daily_orders");
    assert_eq!(limit, Some(25));
    assert_eq!(offset, Some(5));
    assert_eq!(output.as_deref(), Some(std::path::Path::new("out.csv")));
    assert!(expanded);
    assert!(ascii);
    for removed in ["preview", "fetch", "sql"] {
        assert!(
            parse_cli_from(["goose", "job", removed, "@daily_orders"]).is_err(),
            "removed job subcommand `{removed}` should be rejected"
        );
    }

    // `-C`/`--connect` works uniformly while `--url` is rejected everywhere.
    for argv in [
        &["goose", "mcp", "-C", "http://127.0.0.1:8080"][..],
        &["goose", "flock", "status", "-C", "http://127.0.0.1:8080"][..],
        &["goose", "flock", "workers", "-C", "http://127.0.0.1:8080"][..],
        &["goose", "flock", "reload", "-C", "http://127.0.0.1:8080"][..],
        &["goose", "job", "ls", "-C", "http://127.0.0.1:8080"][..],
        &["goose", "-C", "http://127.0.0.1:8080", "-c", "SELECT 1"][..],
    ] {
        assert!(parse_cli_from(argv.iter().copied()).is_ok(), "{argv:?}");
    }
    for argv in [
        &["goose", "mcp", "--url", "http://127.0.0.1:8080"][..],
        &["goose", "flock", "status", "--url", "http://127.0.0.1:8080"][..],
        &["goose", "flock", "reload", "--url", "http://127.0.0.1:8080"][..],
        &["goose", "job", "ls", "--url", "http://127.0.0.1:8080"][..],
    ] {
        assert!(parse_cli_from(argv.iter().copied()).is_err(), "{argv:?}");
    }

    // Orthogonal 6-format model + `-x`/`--expanded` + `--ascii`.
    for ok_fmt in [
        "table", "markdown", "md", "csv", "tsv", "json", "jsonl", "ndjson",
    ] {
        assert!(
            parse_cli_from(["goose", "--format", ok_fmt, "-c", "SELECT 1"]).is_ok(),
            "format `{ok_fmt}` should parse"
        );
    }
    for removed_fmt in ["box", "line", "expanded", "vertical", "agent"] {
        assert!(
            parse_cli_from(["goose", "--format", removed_fmt, "-c", "SELECT 1"]).is_err(),
            "removed format `{removed_fmt}` should be rejected"
        );
    }
    let expanded_sql = parse_cli_from([
        "goose", "-x", "--ascii", "--format", "jsonl", "-c", "SELECT 1",
    ])
    .unwrap();
    assert!(expanded_sql.command.is_none());
    assert!(expanded_sql.sql.options.expanded);
    assert!(expanded_sql.sql.options.ascii);
    assert_eq!(expanded_sql.sql.options.format, Some(OutputFormat::Jsonl));
}

#[test]
fn cli_unifies_catalog_workspace_shuffle_aliases_flock_ops_and_global_config() {
    // 1. `goose serve --catalog` / `-d` works; positional catalog is rejected.
    let Some(Command::Serve(serve_cat)) =
        parse_cli_from(["goose", "serve", "--catalog", "s3://bucket/wh"])
            .unwrap()
            .command
    else {
        panic!("expected Serve");
    };
    assert_eq!(serve_cat.effective_catalog(), Some("s3://bucket/wh"));
    assert!(
        parse_cli_from(["goose", "serve", "./b"]).is_err(),
        "positional catalog on `goose serve` must be rejected"
    );

    // 2. `--shuffle-mode` accepts both snake_case and kebab-case values.
    for (raw, expected) in [
        ("direct-tcp", api::cli::ShuffleModeArg::DirectTcp),
        ("direct_tcp", api::cli::ShuffleModeArg::DirectTcp),
        ("object-store", api::cli::ShuffleModeArg::ObjectStore),
        ("object_store", api::cli::ShuffleModeArg::ObjectStore),
        ("auto", api::cli::ShuffleModeArg::Auto),
    ] {
        let Some(Command::Serve(args)) = parse_cli_from(["goose", "serve", "--shuffle-mode", raw])
            .unwrap()
            .command
        else {
            panic!("expected Serve");
        };
        assert_eq!(args.shuffle_mode, Some(expected), "{raw}");
    }

    // 3. `goose ui` accepts `--catalog` and `-w`/`--workspace`.
    let Some(Command::Ui(ui_args)) = parse_cli_from([
        "goose",
        "ui",
        "--catalog",
        "sample://tpch",
        "-w",
        "Goosefile.toml",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Ui");
    };
    assert_eq!(ui_args.catalog.as_deref(), Some("sample://tpch"));
    assert_eq!(ui_args.workspace.as_deref(), Some("Goosefile.toml"));
    assert!(parse_cli_from(["goose", "ui", "--catalog", "./a", "./b"]).is_err());

    // 4. `goose workspace check` absorbs `--show`, `--format`, and `--schema`; removed subcommands
    //    fail.
    assert!(matches!(
        parse_cli_from([
            "goose",
            "workspace",
            "check",
            "-w",
            "Goosefile.toml",
            "--show",
            "--format",
            "json",
        ])
        .unwrap()
        .command,
        Some(Command::Workspace(_))
    ));
    assert!(matches!(
        parse_cli_from(["goose", "workspace", "check", "--schema"])
            .unwrap()
            .command,
        Some(Command::Workspace(_))
    ));
    for removed_ws in ["plan", "save", "schema", "diff", "reload"] {
        assert!(
            parse_cli_from(["goose", "workspace", removed_ws]).is_err(),
            "removed workspace subcommand `{removed_ws}` should be rejected"
        );
    }

    // 5. Top-level `--perf-out` parses `-w <URI>` and `--memory-limit <ByteSize>`.
    let perf_out_sql = parse_cli_from([
        "goose",
        "-w",
        "s3://bucket/Goosefile.toml",
        "--memory-limit",
        "512MiB",
        "--perf-out",
        "./trace.json",
        "-c",
        "SELECT 1",
    ])
    .unwrap();
    assert!(perf_out_sql.command.is_none());
    assert_eq!(
        perf_out_sql.sql.perf_out.as_deref(),
        Some(std::path::Path::new("./trace.json"))
    );
    assert!(
        parse_cli_from([
            "goose",
            "--memory-limit",
            "not-a-size",
            "--perf-out",
            "./trace.json",
            "-c",
            "SELECT 1",
        ])
        .is_err()
    );

    // 6. `goose flock` is the remote cluster ops client; removed local daemon subcommands fail.
    for removed_flock in [
        &["goose", "flock", "up", "dev"][..],
        &["goose", "flock", "down", "dev"][..],
        &["goose", "flock", "ps", "dev"][..],
        &["goose", "flock", "logs", "dev"][..],
        &["goose", "flock", "profiles"][..],
    ] {
        assert!(
            parse_cli_from(removed_flock.iter().copied()).is_err(),
            "removed local flock subcommand should fail: {removed_flock:?}"
        );
    }
    let Some(Command::Flock(flock_status)) = parse_cli_from([
        "goose",
        "flock",
        "status",
        "-C",
        "http://127.0.0.1:8080",
        "--format",
        "json",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Flock Status");
    };
    assert!(matches!(
        flock_status.command,
        FlockCommand::Status {
            format: TableJsonFormat::Json
        }
    ));

    // 7. Global `--config` / `--no-config` work on root and every subcommand.
    let cfg_serve = parse_cli_from(["goose", "--config", "custom.toml", "serve"]).unwrap();
    assert_eq!(
        cfg_serve.files.config.as_deref(),
        Some(std::path::Path::new("custom.toml"))
    );
    assert!(matches!(cfg_serve.command, Some(Command::Serve(_))));

    let cfg_job = parse_cli_from([
        "goose",
        "--no-config",
        "job",
        "result",
        "@last",
        "-C",
        "http://127.0.0.1:8080",
        "-o",
        "/tmp/out.goose",
    ])
    .unwrap();
    assert!(cfg_job.files.no_config);
    let Some(Command::Job(job_out)) = cfg_job.command else {
        panic!("expected Job");
    };
    assert_eq!(
        job_out.remote.connect.as_deref(),
        Some("http://127.0.0.1:8080")
    );
    let api::cli::JobCommand::Result {
        reference, output, ..
    } = job_out.operation
    else {
        panic!("expected JobCommand::Result");
    };
    assert_eq!(reference, "@last");
    assert_eq!(
        output.as_deref(),
        Some(std::path::Path::new("/tmp/out.goose"))
    );
}

#[test]
fn typo_suggestions_and_flock_drain_parse() {
    // 1. Mistyped subcommands surface clap's spelling suggestion.
    for (argv, expected) in [
        (&["goose", "serv"][..], "'serve'"),
        (&["goose", "flok", "status"][..], "'flock'"),
        (&["goose", "--log-level", "debug", "serv"][..], "'serve'"),
    ] {
        let err = parse_cli_from(argv.iter().copied())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(expected),
            "expected suggestion {expected} for {argv:?}, got:\n{err}"
        );
    }

    // 2. `goose flock drain` parses `--wait` and `--timeout`.
    let Some(Command::Flock(flock_drain)) = parse_cli_from([
        "goose",
        "flock",
        "drain",
        "worker-1",
        "-C",
        "http://127.0.0.1:8080",
        "--wait",
        "--timeout",
        "30s",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Flock Drain");
    };
    assert_eq!(
        flock_drain.remote.connect.as_deref(),
        Some("http://127.0.0.1:8080")
    );
    match flock_drain.command {
        FlockCommand::Drain {
            id,
            wait,
            timeout,
            format,
        } => {
            assert_eq!(id, "worker-1");
            assert!(wait);
            assert_eq!(timeout.map(|d| d.as_secs()), Some(30));
            assert_eq!(format, TableJsonFormat::Table);
        }
        other => panic!("expected FlockCommand::Drain, got {other:?}"),
    }

    // 3. `--tag foo.goose` with `--detach` keeps catalog unset.
    let tagged =
        parse_cli_from(["goose", "--detach", "--tag", "foo.goose", "-c", "SELECT 1"]).unwrap();
    assert!(tagged.command.is_none());
    assert!(tagged.sql.detach);
    assert_eq!(tagged.sql.tag.as_deref(), Some("foo.goose"));
    assert!(tagged.sql.options.context.catalog.is_none());
    assert_eq!(tagged.sql.command.as_deref(), Some("SELECT 1"));
}
