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
use goose_cli::test_utils as api;

#[test]
fn positional_goose_and_local_directory_open_a_warehouse() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let dir_name = dir.to_str().unwrap();
    let missing = dir.join("new database.goose");
    let missing = missing.to_str().unwrap();
    let existing = dir.join("already.goose");
    std::fs::write(&existing, []).unwrap();
    let existing = existing.to_str().unwrap();
    let parse_sql = |args: &[&str]| {
        let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
            panic!("Expected SQL command");
        };
        sql
    };
    let bare_existing = parse_sql(&["goose", existing]);
    assert!(bare_existing.options.catalog.is_none());
    assert_eq!(
        bare_existing.explore_target,
        Some(ExploreTarget::File(std::path::PathBuf::from(existing)))
    );
    let bare_dir = parse_sql(&["goose", dir_name]);
    assert_eq!(bare_dir.options.catalog.as_deref(), Some(dir_name));
    assert_eq!(
        bare_dir.explore_target,
        Some(ExploreTarget::Dir(std::path::PathBuf::from(dir_name)))
    );
    assert_eq!(
        parse_sql(&["goose", missing]).options.catalog.as_deref(),
        Some(missing)
    );
    for location in [missing, existing, dir_name] {
        let flag = parse_sql(&["goose", location, "-c", "SELECT 1"]);
        assert_eq!(flag.options.catalog.as_deref(), Some(location));
        assert_eq!(flag.command.as_deref(), Some("SELECT 1"));
        let file = parse_sql(&["goose", location, "-f", "setup.sql"]);
        assert_eq!(file.file.unwrap(), std::path::Path::new("setup.sql"));
        let positional = parse_sql(&["goose", location, "SELECT 2"]);
        assert_eq!(positional.sql.as_deref(), Some("SELECT 2"));
    }
    let from_first = parse_sql(&["goose", "FROM data.goose"]);
    assert_eq!(from_first.sql.as_deref(), Some("FROM data.goose"));
    assert!(from_first.options.catalog.is_none());
    assert!(from_first.explore_target.is_none());
    let explicit = parse_sql(&["goose", "sql", "--catalog", missing, "SELECT 3"]);
    assert_eq!(explicit.options.catalog.as_deref(), Some(missing));
    assert!(parse_cli_from(["goose", "sql", "--warehouse", missing, "SELECT 3"]).is_err());
    assert!(parse_cli_from(["goose", "sql", "--database", missing, "SELECT 3"]).is_err());
    let select = parse_sql(&["goose", "SELECT * FROM app.goose"]);
    assert_eq!(select.sql.as_deref(), Some("SELECT * FROM app.goose"));
    assert!(select.options.catalog.is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn serve_listen_aliases() {
    for flag in ["--http", "--listen", "--bind"] {
        let Command::Serve(args) = parse_cli_from(["goose", "serve", flag, "localhost:0"])
            .unwrap()
            .command
        else {
            panic!("Expected serve command");
        };
        assert_eq!(args.http.as_deref(), Some("localhost:0"));
    }
}

#[test]
fn positional_sample_warehouses_and_calls_parse() {
    let warehouse = "sample://tpch?sf=0.01";
    let call = "CALL sample_query('tpch', 6)";
    let cli = parse_cli_from(["goose", warehouse, call]).unwrap();
    let Command::Sql(args) = cli.command else {
        panic!("Expected SQL command");
    };
    assert_eq!(args.options.catalog.as_deref(), Some(warehouse));
    assert_eq!(args.sql.as_deref(), Some(call));

    for sql in [
        call,
        "sample://tpch?sf= 0.01",
        " sample://tpch",
        "sample://tpch\t",
    ] {
        let cli = parse_cli_from(["goose", sql]).unwrap();
        let Command::Sql(args) = cli.command else {
            panic!("Expected SQL command");
        };
        assert!(args.options.catalog.is_none(), "{sql:?}");
        assert_eq!(args.sql.as_deref(), Some(sql));
    }

    let cli = parse_cli_from(["goose", "serve", "--catalog", warehouse]).unwrap();
    let Command::Serve(args) = cli.command else {
        panic!("Expected serve command");
    };
    assert_eq!(args.catalog.as_deref(), Some(warehouse));
    assert!(
        parse_cli_from(["goose", "serve", warehouse]).is_err(),
        "positional catalog on `goose serve` should be rejected"
    );
}

#[test]
fn positional_sql_and_warehouse_flags_parse() {
    let cli = parse_cli_from(["goose", "SELECT 1 AS a", "--format", "json"]).unwrap();
    match cli.command {
        Command::Sql(args) => {
            assert_eq!(args.sql.as_deref(), Some("SELECT 1 AS a"));
            assert!(args.command.is_none());
            assert_eq!(args.options.format, Some(OutputFormat::Json));
        }
        other => panic!("expected Sql command, got {other:?}"),
    }

    let cli2 = parse_cli_from(["goose", "sql", "SELECT 2"]).unwrap();
    match cli2.command {
        Command::Sql(args) => {
            assert_eq!(args.sql.as_deref(), Some("SELECT 2"));
        }
        other => panic!("expected Sql command, got {other:?}"),
    }

    for fmt_flag in ["jsonl", "ndjson"] {
        let cli_jl = parse_cli_from(["goose", "SELECT 1 AS a", "--format", fmt_flag]).unwrap();
        match cli_jl.command {
            Command::Sql(args) => {
                assert_eq!(args.options.format, Some(OutputFormat::Jsonl));
            }
            other => panic!("expected Sql command for --format {fmt_flag}, got {other:?}"),
        }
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
        Command::Serve(args) => {
            assert_eq!(args.catalog.as_deref(), Some("s3://my-bucket/lake"));
            assert!(args.auto_compact);
            assert_eq!(args.scale_out_threshold, Some(ByteSize(64 << 20)));
        }
        other => panic!("expected Serve command, got {other:?}"),
    }
}

#[test]
fn no_header_flag_and_alias_parse_across_sql_forms() {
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
        &[
            "goose",
            "--no-header",
            "sql",
            "-f",
            "script.sql",
            "--format",
            "tsv",
        ][..],
        &["goose", "--no-headers", "sql", "-c", "SELECT 1"][..],
    ] {
        let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
            panic!("expected Sql command for {args:?}");
        };
        assert!(sql.options.no_header, "{args:?}");
    }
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
    let Command::Serve(args) = parsed.command else {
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
    let Command::Serve(dur_args) = dur.command else {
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
    let Command::Serve(legacy_args) = legacy.command else {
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
        let Command::Worker(w_args) = parsed.command else {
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
fn bare_goose_enters_sql_repl_and_perf_is_decoupled_from_profile() {
    let bare = parse_cli_from(["goose"]).unwrap();
    let Command::Sql(sql) = bare.command else {
        panic!("expected bare `goose` to enter Sql REPL");
    };
    assert!(sql.sql.is_none() && sql.command.is_none() && sql.file.is_none());

    for args in [
        &["goose", "--profile", "prod", "-c", "SHOW CATALOGS"][..],
        &["goose", "sql", "--profile", "prod", "-c", "SHOW CATALOGS"][..],
        &[
            "goose",
            "-w",
            "Goosefile.toml",
            "--profile",
            "prod",
            "SHOW CATALOGS",
        ][..],
    ] {
        let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
            panic!("expected Sql command for {args:?}");
        };
        assert_eq!(sql.options.profile.as_deref(), Some("prod"), "{args:?}");
        assert!(!sql.perf, "{args:?}");
    }

    let Command::Sql(perf_sql) = parse_cli_from([
        "goose",
        "sql",
        "--perf",
        "--perf-out",
        "./trace.json",
        "SELECT 1",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Sql command for --perf / --perf-out");
    };
    assert!(perf_sql.perf);
    assert_eq!(
        perf_sql.perf_out.as_deref(),
        Some(std::path::Path::new("./trace.json"))
    );
    assert!(
        parse_cli_from(["goose", "sql", "--perf", "--export", "out.html", "SELECT 1"]).is_err()
    );
    assert!(parse_cli_from(["goose", "sql", "--evidence-out", "dir", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "flock", "workers", "--json"]).is_err());
    assert!(parse_cli_from(["goose", "flock", "workers", "--format", "json"]).is_ok());

    // Removed top-level subcommands `perf`, `config`, `convert`, `inspect`, `diff`, `copy` are
    // rejected.
    assert!(parse_cli_from(["goose", "perf", "--out", "./capture", "SELECT 1"]).is_err());
    assert!(parse_cli_from(["goose", "config", "show"]).is_err());
    assert!(parse_cli_from(["goose", "convert", "a.csv", "b.parquet"]).is_err());
    assert!(parse_cli_from(["goose", "inspect", "a.csv"]).is_err());
    assert!(parse_cli_from(["goose", "diff", "a.csv", "b.csv"]).is_err());
    assert!(parse_cli_from(["goose", "copy", "a.csv", "b.parquet"]).is_err());

    // `goose job result` absorbs preview (`--limit`/`--offset`) and fetch (`-o <path>`).
    let Command::Job(job_res) = parse_cli_from([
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
        &["goose", "-C", "http://127.0.0.1:8080", "SELECT 1"][..],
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

    // Orthogonal 6-format model + `-x`/`--expanded` + `--ascii` + `--agent`.
    for ok_fmt in [
        "table", "markdown", "md", "csv", "tsv", "json", "jsonl", "ndjson",
    ] {
        assert!(
            parse_cli_from(["goose", "sql", "--format", ok_fmt, "SELECT 1"]).is_ok(),
            "format `{ok_fmt}` should parse"
        );
    }
    for removed_fmt in ["box", "line", "expanded", "vertical", "agent"] {
        assert!(
            parse_cli_from(["goose", "sql", "--format", removed_fmt, "SELECT 1"]).is_err(),
            "removed format `{removed_fmt}` should be rejected"
        );
    }
    let Command::Sql(expanded_sql) = parse_cli_from([
        "goose", "-x", "--ascii", "--agent", "--format", "jsonl", "SELECT 1",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Sql");
    };
    assert!(expanded_sql.options.expanded);
    assert!(expanded_sql.options.ascii);
    assert!(expanded_sql.options.agent);
    assert_eq!(expanded_sql.options.format, Some(OutputFormat::Jsonl));
}

#[test]
fn cli_unifies_catalog_workspace_shuffle_aliases_flock_idle_and_global_flag_rotation() {
    // 1. `goose serve --catalog` / `-d` works; positional catalog is rejected.
    let Command::Serve(serve_cat) =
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
        let Command::Serve(args) = parse_cli_from(["goose", "serve", "--shuffle-mode", raw])
            .unwrap()
            .command
        else {
            panic!("expected Serve");
        };
        assert_eq!(args.shuffle_mode, Some(expected), "{raw}");
    }

    // 3. `goose ui` accepts `--catalog` and `-w`/`--workspace`.
    let Command::Ui(ui_args) = parse_cli_from([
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
        Command::Workspace(_)
    ));
    assert!(matches!(
        parse_cli_from(["goose", "workspace", "check", "--schema"])
            .unwrap()
            .command,
        Command::Workspace(_)
    ));
    for removed_ws in ["plan", "save", "schema", "diff", "reload"] {
        assert!(
            parse_cli_from(["goose", "workspace", removed_ws]).is_err(),
            "removed workspace subcommand `{removed_ws}` should be rejected"
        );
    }

    // 5. Top-level `--perf-out` parses `-w <URI>` and `--memory-limit <ByteSize>`.
    let Command::Sql(perf_out_sql) = parse_cli_from([
        "goose",
        "-w",
        "s3://bucket/Goosefile.toml",
        "--memory-limit",
        "512MiB",
        "--perf-out",
        "./trace.json",
        "SELECT 1",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Sql");
    };
    assert_eq!(
        perf_out_sql.perf_out.as_deref(),
        Some(std::path::Path::new("./trace.json"))
    );
    assert!(
        parse_cli_from([
            "goose",
            "--memory-limit",
            "not-a-size",
            "--perf-out",
            "./trace.json",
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
    let Command::Flock(flock_status) = parse_cli_from([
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

    // 7. Pre-subcommand global flag rotation preserves `-w`, `--format`, `--timing`, and two-token
    //    `job <subcommand>` invocations.
    let Command::Sql(rot_sql) = parse_cli_from([
        "goose",
        "-w",
        "Goosefile.toml",
        "--format",
        "json",
        "--timing",
        "sql",
        "SELECT 1",
    ])
    .unwrap()
    .command
    else {
        panic!("expected rotated Sql");
    };
    assert_eq!(rot_sql.options.workspace.as_deref(), Some("Goosefile.toml"));
    assert_eq!(rot_sql.options.format, Some(api::cli::OutputFormat::Json));
    assert!(rot_sql.options.timing);
    assert_eq!(rot_sql.sql.as_deref(), Some("SELECT 1"));

    let Command::Serve(rot_serve) = parse_cli_from(["goose", "-w", "Goosefile.toml", "serve"])
        .unwrap()
        .command
    else {
        panic!("expected rotated Serve");
    };
    assert_eq!(rot_serve.workspace.as_deref(), Some("Goosefile.toml"));

    let Command::Ui(rot_ui) = parse_cli_from(["goose", "-w", "Goosefile.toml", "ui"])
        .unwrap()
        .command
    else {
        panic!("expected rotated Ui");
    };
    assert_eq!(rot_ui.workspace.as_deref(), Some("Goosefile.toml"));

    let Command::Job(rot_job_res) = parse_cli_from([
        "goose", "--format", "json", "job", "result", "@last", "--limit", "10", "--offset", "2",
    ])
    .unwrap()
    .command
    else {
        panic!("expected rotated Job Result");
    };
    let api::cli::JobCommand::Result {
        reference,
        format,
        limit,
        offset,
        ..
    } = rot_job_res.operation
    else {
        panic!("expected JobCommand::Result");
    };
    assert_eq!(reference, "@last");
    assert_eq!(format, Some(api::cli::OutputFormat::Json));
    assert_eq!(limit, Some(10));
    assert_eq!(offset, Some(2));

    let Command::Job(rot_job_out) = parse_cli_from([
        "goose",
        "-C",
        "http://127.0.0.1:8080",
        "job",
        "result",
        "@last",
        "-o",
        "/tmp/out.goose",
    ])
    .unwrap()
    .command
    else {
        panic!("expected rotated Job Result with -o");
    };
    assert_eq!(
        rot_job_out.remote.connect.as_deref(),
        Some("http://127.0.0.1:8080")
    );
    let api::cli::JobCommand::Result {
        reference, output, ..
    } = rot_job_out.operation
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
fn tag_option_value_with_goose_suffix_is_not_promoted_to_catalog() {
    for args in [
        &["goose", "sql", "--detach", "--tag", "foo.goose", "SELECT 1"][..],
        &["goose", "--detach", "--tag", "foo.goose", "SELECT 1"][..],
        &["goose", "--detach", "--tag=foo.goose", "SELECT 1"][..],
        &["goose", "--tag", "foo.goose", "sql", "--detach", "SELECT 1"][..],
    ] {
        let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
            panic!("expected Sql command for {args:?}");
        };
        assert!(sql.detach, "{args:?}");
        assert_eq!(sql.tag.as_deref(), Some("foo.goose"), "{args:?}");
        assert!(sql.options.catalog.is_none(), "{args:?}");
        assert_eq!(sql.sql.as_deref(), Some("SELECT 1"), "{args:?}");
    }
}

#[test]
fn first_run_shorthand_handles_typos_new_warehouses_and_flock_thresholds() {
    // 1. Mistyped subcommands surface clap's spelling suggestion rather than running as SQL.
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

    // 2. New (not-yet-existing) warehouse directory shorthands promote to `--catalog` when SQL is
    //    provided via a second positional, `-c`, or `-f`.
    for (argv, expected_sql, expected_cmd, expected_file) in [
        (
            &["goose", "./brand_new_warehouse", "SELECT 1"][..],
            Some("SELECT 1"),
            None,
            None,
        ),
        (
            &["goose", "sql", "./brand_new_warehouse", "-c", "SELECT 1"][..],
            None,
            Some("SELECT 1"),
            None,
        ),
        (
            &["goose", "sql", "./brand_new_warehouse", "-f", "init.sql"][..],
            None,
            None,
            Some("init.sql"),
        ),
    ] {
        let Command::Sql(sql) = parse_cli_from(argv.iter().copied()).unwrap().command else {
            panic!("expected Sql for {argv:?}");
        };
        assert_eq!(
            sql.options.catalog.as_deref(),
            Some("./brand_new_warehouse"),
            "{argv:?}"
        );
        assert_eq!(sql.sql.as_deref(), expected_sql, "{argv:?}");
        assert_eq!(sql.command.as_deref(), expected_cmd, "{argv:?}");
        assert_eq!(
            sql.file.as_deref(),
            expected_file.map(std::path::Path::new),
            "{argv:?}"
        );
    }

    // Two SQL statements in a row must NOT treat the first as a warehouse directory.
    assert!(parse_cli_from(["goose", "SELECT 1", "SELECT 2"]).is_err());

    // 3. `goose flock drain` parses `--wait` and `--timeout`.
    let Command::Flock(flock_drain) = parse_cli_from([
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

    // 4. Every value-taking flag on `goose sql` must be recognized by shorthand rewriting so its
    //    argument value (even if named like `x.goose`) is never promoted to `--catalog`.
    use clap::CommandFactory as _;
    let cmd = Cli::command();
    let sql_cmd = cmd.find_subcommand("sql").expect("sql subcommand");
    for arg in sql_cmd.get_arguments() {
        if arg.is_positional() || !arg.get_action().takes_values() {
            continue;
        }
        let Some(long) = arg.get_long() else {
            continue;
        };
        if long == "catalog" {
            continue;
        }
        let flag = format!("--{long}");
        let sample = match long {
            "format" => "json",
            "input-format" => "csv",
            "log-level" => "info",
            "log-format" => "text",
            "max-rows" | "threads" => "4",
            "memory-limit" | "cache-disk" | "cache-memory" => "64MiB",
            "write-origin" => "adhoc",
            "input" => "a=foo.goose",
            "param" => "p=foo.goose",
            _ => "foo.goose",
        };
        let mut argv = vec!["goose", "sql", &flag, sample];
        if long == "tag" {
            argv.push("--detach");
        }
        if !matches!(long, "command" | "file") {
            argv.push("SELECT 1");
        }
        let parsed = parse_cli_from(argv.iter().copied())
            .unwrap_or_else(|e| panic!("failed to parse {argv:?}: {e}"));
        let Command::Sql(sql) = parsed.command else {
            panic!("expected Sql for {argv:?}");
        };
        assert!(
            sql.options.catalog.is_none(),
            "value of {flag} was mistakenly promoted to --catalog"
        );
    }
}
