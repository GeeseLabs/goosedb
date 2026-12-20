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
    for location in [missing, existing, dir_name] {
        assert_eq!(
            parse_sql(&["goose", location]).options.warehouse.as_deref(),
            Some(location)
        );
        let flag = parse_sql(&["goose", location, "-c", "SELECT 1"]);
        assert_eq!(flag.options.warehouse.as_deref(), Some(location));
        assert_eq!(flag.command.as_deref(), Some("SELECT 1"));
        let file = parse_sql(&["goose", location, "-f", "setup.sql"]);
        assert_eq!(file.file.unwrap(), std::path::Path::new("setup.sql"));
        let positional = parse_sql(&["goose", location, "SELECT 2"]);
        assert_eq!(positional.sql.as_deref(), Some("SELECT 2"));
    }
    let explicit = parse_sql(&["goose", "sql", "--database", missing, "SELECT 3"]);
    assert_eq!(explicit.options.warehouse.as_deref(), Some(missing));
    let select = parse_sql(&["goose", "SELECT * FROM app.goose"]);
    assert_eq!(select.sql.as_deref(), Some("SELECT * FROM app.goose"));
    assert!(select.options.warehouse.is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn new_warehouse_directories_typos_and_value_options_parse() {
    let parse_sql = |args: &[&str]| {
        let Command::Sql(sql) = parse_cli_from(args.iter().copied()).unwrap().command else {
            panic!("Expected SQL command");
        };
        sql
    };
    let missing = std::env::temp_dir().join(goose_io::new_run_id());
    let missing = missing.to_str().unwrap();
    // SQL supplied by a second positional or -c leaves the first positional as the warehouse.
    for args in [
        vec!["goose", missing, "SELECT 1"],
        vec!["goose", "sql", missing, "-c", "SELECT 1"],
        vec!["goose", "sql", "-c", "SELECT 1", missing],
    ] {
        assert_eq!(
            parse_sql(&args).options.warehouse.as_deref(),
            Some(missing),
            "{args:?}"
        );
    }
    // A lone missing path stays SQL, and an option value is never a warehouse.
    assert!(parse_sql(&["goose", missing]).options.warehouse.is_none());
    let export = parse_sql(&[
        "goose",
        "sql",
        "--profile",
        "--export",
        "report.html",
        "SELECT 1",
    ]);
    assert!(export.options.warehouse.is_none());
    assert_eq!(export.sql.as_deref(), Some("SELECT 1"));

    let typo = parse_cli_from(["goose", "serv"]).unwrap_err().to_string();
    assert!(typo.contains("'serve'"), "{typo}");
    for keyword in ["select", "show"] {
        assert!(matches!(
            parse_cli_from(["goose", keyword]).unwrap().command,
            Command::Sql(_)
        ));
    }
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
    let call = "CALL tpch(6)";
    let cli = parse_cli_from(["goose", warehouse, call]).unwrap();
    let Command::Sql(args) = cli.command else {
        panic!("Expected SQL command");
    };
    assert_eq!(args.options.warehouse.as_deref(), Some(warehouse));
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
        assert!(args.options.warehouse.is_none(), "{sql:?}");
        assert_eq!(args.sql.as_deref(), Some(sql));
    }

    let cli = parse_cli_from(["goose", "serve", warehouse]).unwrap();
    let Command::Serve(args) = cli.command else {
        panic!("Expected serve command");
    };
    assert_eq!(args.warehouse.as_deref(), Some(warehouse));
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
        "s3://my-bucket/lake",
        "--auto-compact",
        "--provisioner",
        "manual",
        "--scale-out-threshold",
        "64MiB",
    ])
    .unwrap();
    match serve.command {
        Command::Serve(args) => {
            assert_eq!(args.warehouse.as_deref(), Some("s3://my-bucket/lake"));
            assert!(args.auto_compact);
            assert_eq!(args.provisioner, Some(ProvisionerKind::Manual));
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
        "--idle-exit-secs",
        "300",
    ])
    .unwrap();
    let Command::Serve(args) = parsed.command else {
        panic!("expected Serve command");
    };
    assert_eq!(args.workspace.as_deref(), Some("Goosefile.toml"));
    assert_eq!(args.profile.as_deref(), Some("prod"));
    assert_eq!(args.idle_exit_secs, Some(300));
}
