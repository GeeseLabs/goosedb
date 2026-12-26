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

use api::cli::Cli;
use api::cli::Command;
use api::cli::InputFormatArg;
use api::cli::parse_cli_from;
use api::completions::ShellArg;
use api::completions::generate;
use api::convert::ConvertFormat;
use api::convert::compile_convert_sql;
use api::diff::ColumnDef;
use api::diff::SharedColumn;
use api::diff::build_keyed_diff_sql;
use api::diff::build_multiset_diff_sql;
use api::diff::compute_schema_diff;
use api::stdin_sniff::STDIN_MAX_BYTES;
use api::stdin_sniff::StdinDataFormat;
use api::stdin_sniff::StdinKind;
use api::stdin_sniff::classify_data_bytes;
use api::stdin_sniff::classify_prefix;
use api::stdin_sniff::effective_stdin_limit;
use api::stdin_sniff::sql_references_stdin_alias;
use clap::CommandFactory;
use goose_cli::test_utils as api;

#[test]
fn stdin_sniff_classifies_binary_text_sql_and_typos() {
    // Magic bytes: Parquet and Goose native files.
    assert_eq!(
        classify_prefix(b"PAR1\x00\x01\x02\x03", false, None).unwrap(),
        StdinKind::Data(StdinDataFormat::Parquet)
    );
    assert_eq!(
        classify_prefix(b"GOOSEDB1\x01\x00\x00\x00", false, None).unwrap(),
        StdinKind::Data(StdinDataFormat::Goose)
    );

    // Unrecognized binary / NUL bytes fail closed.
    assert!(classify_prefix(b"\x89PNG\r\n\x1a\n\x00\x00", false, None).is_err());
    assert!(classify_prefix(b"\xff\xfe\xfd\xfc", false, None).is_err());
    assert!(classify_prefix(b"hello\x00world", false, None).is_err());

    // Valid multi-byte UTF-8 character cut at the 64 KiB boundary stays valid text.
    let mut cut_jsonl = b"{\"k\":\"\xe4\xb8".to_vec();
    assert!(classify_prefix(&cut_jsonl, false, None).is_err());
    cut_jsonl = b"{\"k\":\"ok\"}\n{\"k\":\"\xe4\xb8".to_vec();
    assert_eq!(
        classify_prefix(&cut_jsonl, true, None).unwrap(),
        StdinKind::Data(StdinDataFormat::Jsonl)
    );

    // JSON / JSONL (including UTF-8 BOM and truncated array).
    for sample in [
        "\u{feff}{\"id\":1}\n{\"id\":2}\n",
        "  [{\"id\":1}, {\"id\":2}]",
        "{\n  \"a\": 1\n}\n",
    ] {
        assert_eq!(
            classify_prefix(sample.as_bytes(), false, None).unwrap(),
            StdinKind::Data(StdinDataFormat::Jsonl),
            "{sample:?}"
        );
    }
    assert_eq!(
        classify_prefix(b"[{\"id\":1}, {\"id\":2", true, None).unwrap(),
        StdinKind::Data(StdinDataFormat::Jsonl)
    );
    assert_eq!(
        classify_prefix(b"{ not valid json", false, None).unwrap(),
        StdinKind::Sql
    );

    // SQL statements, comments, dot-commands, workspace declarations, and typos stay SQL.
    for sql in [
        "",
        "   \n\t",
        "-- leading comment\nSELECT 1",
        "/* block */ SELECT 1",
        ".tables\n",
        "\\dt\n",
        "(SELECT 1)",
        "SELECT 1, 2",
        "FROM 'data.parquet' LIMIT 5",
        "WITH cte AS (SELECT 1) SELECT * FROM cte",
        "VALUES (1, 'a')",
        "CREATE TABLE t (id INT)",
        "DESCRIBE 'a.csv'",
        "SUMMARIZE 'a.csv'",
        "SHOW TABLES",
        "EXPLAIN SELECT 1",
        "USE sample.tpch",
        "SET stage_execution_mode = 'batch'",
        "ATTACH 'sample://tpch' AS s",
        "SELEC 1",
        "SELEC 1, 2",
        "a,b\n1,2,3\n",
    ] {
        assert_eq!(
            classify_prefix(sql.as_bytes(), false, None).unwrap(),
            StdinKind::Sql,
            "expected SQL for {sql:?}"
        );
    }

    // Delimited CSV & TSV (including SQL-keyword column header followed by comma).
    for csv in [
        "id,name\n1,alice\n2,bob\n",
        "id,note\n1,\"a,b\"\n2,\"c,d\"\n",
        "from,to,amount\nNYC,SFO,100\n",
        "id,name\n",
    ] {
        assert_eq!(
            classify_prefix(csv.as_bytes(), false, None).unwrap(),
            StdinKind::Data(StdinDataFormat::Csv),
            "expected CSV for {csv:?}"
        );
    }
    assert_eq!(
        classify_prefix(b"id\tname\n1\talice\n2\tbob\n", false, None).unwrap(),
        StdinKind::Data(StdinDataFormat::Tsv)
    );

    // Explicit --input-format overrides auto-detection.
    assert_eq!(
        classify_prefix(b"{\"id\":1}\n", false, Some(InputFormatArg::Sql)).unwrap(),
        StdinKind::Sql
    );
    assert_eq!(
        classify_prefix(b"SELECT 1\n", false, Some(InputFormatArg::Csv)).unwrap(),
        StdinKind::Data(StdinDataFormat::Csv)
    );
    assert_eq!(
        classify_prefix(b"anything", false, Some(InputFormatArg::Parquet)).unwrap(),
        StdinKind::Data(StdinDataFormat::Parquet)
    );

    // Case A classifies single-column CSV as Csv rather than Sql.
    assert_eq!(
        classify_data_bytes(b"id\n1\n2\n", false, None).unwrap(),
        StdinDataFormat::Csv
    );
    assert_eq!(effective_stdin_limit(None), STDIN_MAX_BYTES);
    assert_eq!(effective_stdin_limit(Some(0)), 1);
    assert_eq!(effective_stdin_limit(Some(1024)), 1024);
    assert_eq!(
        effective_stdin_limit(Some(STDIN_MAX_BYTES * 4)),
        STDIN_MAX_BYTES
    );
}

#[test]
fn sql_alias_detector_only_triggers_on_standalone_stdin_or_underscore() {
    for yes in [
        "SELECT * FROM _",
        "FROM _ WHERE x > 1 LIMIT 5",
        "SELECT COUNT(*) FROM stdin",
        "SELECT * FROM STDIN",
        "SELECT * FROM \"_\"",
        "SELECT * FROM \"stdin\"",
        "SELECT * FROM t JOIN _ ON t.id = _.id",
        "SUMMARIZE _",
    ] {
        assert!(sql_references_stdin_alias(yes), "expected true for {yes:?}");
    }
    for no in [
        "SELECT 1",
        "SELECT * FROM '-'",
        "SELECT '_' AS a, 'stdin' AS b",
        "-- FROM _\nSELECT 1",
        "/* FROM stdin */ SELECT 1",
        "SELECT $$FROM _$$",
        "SELECT a_b FROM my_stdin_table",
        "SELECT * FROM t AS _",
        "SELECT * FROM t AS stdin",
        "SELECT t._, t.stdin FROM t",
    ] {
        assert!(!sql_references_stdin_alias(no), "expected false for {no:?}");
    }
}

#[test]
fn completions_generate_all_shells_with_subcommands_enums_and_data_files() {
    let cmd = Cli::command();
    for shell in [
        ShellArg::Bash,
        ShellArg::Zsh,
        ShellArg::Fish,
        ShellArg::Powershell,
    ] {
        let script = generate(shell, &cmd);
        assert!(!script.is_empty(), "{shell:?}");
        for expected in [
            "inspect",
            "convert",
            "diff",
            "completions",
            "sql",
            "workspace",
            "parquet",
            "jsonl",
            "powershell",
        ] {
            assert!(script.contains(expected), "{shell:?} missing {expected:?}");
        }
        let flag_prefix = if shell == ShellArg::Fish { "-l " } else { "--" };
        for flag in ["format", "show-sql", "input-format"] {
            let needle = format!("{flag_prefix}{flag}");
            assert!(script.contains(&needle), "{shell:?} missing {needle:?}");
        }
    }

    #[cfg(unix)]
    {
        let dir = tempfile::tempdir().unwrap();
        let bash_file = dir.path().join("goose.bash");
        std::fs::write(&bash_file, generate(ShellArg::Bash, &cmd)).unwrap();
        let status = std::process::Command::new("bash")
            .args(["-n", bash_file.to_str().unwrap()])
            .status()
            .unwrap();
        assert!(status.success(), "bash -n failed on generated completion");

        if std::process::Command::new("zsh")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            let zsh_file = dir.path().join("_goose");
            std::fs::write(&zsh_file, generate(ShellArg::Zsh, &cmd)).unwrap();
            let status = std::process::Command::new("zsh")
                .args(["-n", zsh_file.to_str().unwrap()])
                .status()
                .unwrap();
            assert!(status.success(), "zsh -n failed on generated completion");
        }
    }
}

#[test]
fn convert_sql_compilation_and_pre_subcommand_rotation() {
    let Command::Convert(args) = parse_cli_from([
        "goose",
        "--profile",
        "prod",
        "convert",
        "in.csv",
        "out.tsv",
        "--where",
        "amount > 0",
        "--limit",
        "10",
        "--no-header",
        "--overwrite",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Convert");
    };
    assert_eq!(args.profile.as_deref(), Some("prod"));
    let plan = compile_convert_sql(
        &args,
        "read_csv('in.csv', header = false)",
        Some("out.tsv"),
        ConvertFormat::Tsv,
    )
    .unwrap();
    assert_eq!(
        plan.select_sql,
        "FROM read_csv('in.csv', header = false) WHERE amount > 0 LIMIT 10"
    );
    assert_eq!(
        plan.copy_sql.as_deref(),
        Some(
            "COPY (FROM read_csv('in.csv', header = false) WHERE amount > 0 LIMIT 10) TO 'out.tsv' (FORMAT CSV, DELIMITER '\\t', HEADER false, OVERWRITE true)"
        )
    );

    // Compression is rejected on text output formats.
    let Command::Convert(bad_comp) = parse_cli_from([
        "goose",
        "convert",
        "in.csv",
        "out.csv",
        "--compression",
        "zstd",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Convert");
    };
    assert!(
        compile_convert_sql(
            &bad_comp,
            "read_csv('in.csv')",
            Some("out.csv"),
            ConvertFormat::Csv
        )
        .is_err()
    );

    // Invalid delimiters are rejected cleanly.
    for delim in ["", ";;", "\n", "\""] {
        let Command::Convert(bad_delim) = parse_cli_from([
            "goose",
            "convert",
            "in.csv",
            "out.csv",
            "--delimiter",
            delim,
        ])
        .unwrap()
        .command
        else {
            panic!("expected Convert");
        };
        assert!(
            compile_convert_sql(
                &bad_delim,
                "read_csv('in.csv')",
                Some("out.csv"),
                ConvertFormat::Csv
            )
            .is_err(),
            "delimiter {delim:?} should be rejected"
        );
    }

    // Pre-subcommand flag rotation works for diff and completions too.
    assert!(matches!(
        parse_cli_from(["goose", "-w", "Goosefile.toml", "diff", "a.csv", "b.csv"])
            .unwrap()
            .command,
        Command::Diff(_)
    ));
    assert!(matches!(
        parse_cli_from(["goose", "--log-level", "warn", "completions", "zsh"])
            .unwrap()
            .command,
        Command::Completions(_)
    ));
    assert!(matches!(
        parse_cli_from(["goose", "--input-format", "jsonl", "inspect", "-"])
            .unwrap()
            .command,
        Command::Inspect(_)
    ));
}

#[test]
fn diff_schema_and_sql_generation() {
    let left = vec![
        ColumnDef {
            name: "id".into(),
            data_type: "BIGINT".into(),
            nullable: false,
        },
        ColumnDef {
            name: "price".into(),
            data_type: "INTEGER".into(),
            nullable: true,
        },
        ColumnDef {
            name: "legacy".into(),
            data_type: "VARCHAR".into(),
            nullable: true,
        },
        ColumnDef {
            name: "tag".into(),
            data_type: "VARCHAR".into(),
            nullable: true,
        },
    ];
    let right = vec![
        ColumnDef {
            name: "id".into(),
            data_type: "BIGINT".into(),
            nullable: false,
        },
        ColumnDef {
            name: "tag".into(),
            data_type: "VARCHAR".into(),
            nullable: true,
        },
        ColumnDef {
            name: "price".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
        ColumnDef {
            name: "extra".into(),
            data_type: "BOOLEAN".into(),
            nullable: true,
        },
    ];
    let schema = compute_schema_diff(&left, &right);
    assert!(!schema.identical);
    assert_eq!(schema.added.len(), 1);
    assert_eq!(schema.added[0].name, "extra");
    assert_eq!(schema.removed.len(), 1);
    assert_eq!(schema.removed[0].name, "legacy");
    assert_eq!(schema.type_changed.len(), 1);
    assert_eq!(schema.type_changed[0].name, "price");
    assert_eq!(schema.reordered.len(), 1);
    assert_eq!(schema.reordered[0].name, "tag");

    let keyed = build_keyed_diff_sql(
        "read_csv('a.csv')",
        "read_csv('b.csv')",
        &["id".to_owned()],
        &schema.shared,
        20,
    );
    assert!(keyed.contains("FULL OUTER JOIN"));
    assert!(keyed.contains("IS NOT DISTINCT FROM"));
    assert!(keyed.contains("IS DISTINCT FROM"));
    assert!(keyed.contains("CAST(__left.\"price\" AS VARCHAR)"));

    let all_key_shared = vec![SharedColumn {
        name: "id".into(),
        left_type: "BIGINT".into(),
        right_type: "BIGINT".into(),
    }];
    let key_only = build_keyed_diff_sql(
        "read_csv('a.csv')",
        "read_csv('b.csv')",
        &["id".to_owned()],
        &all_key_shared,
        10,
    );
    assert!(!key_only.contains("IS DISTINCT FROM"));

    let (rem, add) =
        build_multiset_diff_sql("read_csv('a.csv')", "read_csv('b.csv')", &schema.shared, 15);
    assert!(rem.contains("EXCEPT ALL") && rem.contains("LIMIT 15"));
    assert!(add.contains("EXCEPT ALL") && add.contains("LIMIT 15"));
}
