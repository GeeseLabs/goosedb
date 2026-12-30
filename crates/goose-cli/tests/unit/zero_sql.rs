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

use api::RelationSource;
use api::cli::Cli;
use api::cli::Command;
use api::cli::CopyFormat;
use api::cli::InputFormatArg;
use api::cli::parse_cli_from;
use api::completions::ShellArg;
use api::completions::generate;
use api::copy::compile_copy_sql;
use api::diff::ColumnDef;
use api::diff::OrderChange;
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
            "copy",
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
fn internal_select_preserves_identifier_boundaries_and_clause_order() {
    let table = RelationSource::table(r#"sales."a.b"."x""y""#).unwrap();
    let query = table
        .all()
        .limit(0)
        .order_by("1")
        .having("COUNT(*) > 1")
        .group_by(&["a.b".into(), "x\"y".into()])
        .filter("TRUE");
    assert_eq!(
        query.to_sql(),
        r#"SELECT * FROM "sales"."a.b"."x""y" WHERE TRUE GROUP BY "a.b", "x""y" HAVING COUNT(*) > 1 ORDER BY 1 LIMIT 0"#
    );
    for invalid in ["", "a..b", "a.\"b", "a.\"\""] {
        assert!(RelationSource::table(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn internal_view_quotes_paths_and_aliases_once() {
    let file = RelationSource::reader("a'b.csv", "read_csv", Some(b'\''), true);
    let nested = file.all().subquery("a.b");
    assert_eq!(
        nested.all().temp_view("a\"b").to_string(),
        r#"CREATE TEMP VIEW "a""b" AS SELECT * FROM (SELECT * FROM read_csv('a''b.csv', delimiter = '''', header = false)) AS "a.b""#
    );
    assert_eq!(
        RelationSource::file("o'hare", None).all().to_sql(),
        "SELECT * FROM 'o''hare'"
    );
}

#[test]
fn copy_sql_compilation_and_pre_subcommand_rotation() {
    let Command::Copy(args) = parse_cli_from([
        "goose",
        "--profile",
        "prod",
        "copy",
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
        panic!("expected Copy");
    };
    assert_eq!(args.profile.as_deref(), Some("prod"));
    let plan = compile_copy_sql(
        &args,
        &RelationSource::reader("in.csv", "read_csv", None, true),
        Some("out.tsv"),
        CopyFormat::Tsv,
    )
    .unwrap();
    assert_eq!(
        plan.select_sql,
        "SELECT * FROM read_csv('in.csv', header = false) WHERE (\namount > 0\n) LIMIT 10"
    );
    assert_eq!(
        plan.copy_sql.as_deref(),
        Some(
            "COPY (SELECT * FROM read_csv('in.csv', header = false) WHERE (\namount > 0\n) LIMIT 10) TO 'out.tsv' WITH (FORMAT CSV, DELIMITER '\\t', HEADER false, OVERWRITE true)"
        )
    );

    // Compression is rejected on text output formats without .gz/.zst extension.
    let Command::Copy(bad_comp) = parse_cli_from([
        "goose",
        "copy",
        "in.csv",
        "out.csv",
        "--compression",
        "zstd",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Copy");
    };
    assert!(
        compile_copy_sql(
            &bad_comp,
            &RelationSource::file("in.csv", Some("read_csv")),
            Some("out.csv"),
            CopyFormat::Csv
        )
        .is_err()
    );

    // Invalid delimiters are rejected cleanly.
    for delim in ["", ";;", "\n", "\""] {
        let Command::Copy(bad_delim) =
            parse_cli_from(["goose", "copy", "in.csv", "out.csv", "--delimiter", delim])
                .unwrap()
                .command
        else {
            panic!("expected Copy");
        };
        assert!(
            compile_copy_sql(
                &bad_delim,
                &RelationSource::file("in.csv", Some("read_csv")),
                Some("out.csv"),
                CopyFormat::Csv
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
    let Command::Inspect(remote_inspect) = parse_cli_from([
        "goose",
        "-C",
        "prod",
        "--token",
        "tok",
        "inspect",
        "lake.core.sales",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Inspect");
    };
    assert_eq!(remote_inspect.remote.connect.as_deref(), Some("prod"));
    let Command::Diff(remote_diff) =
        parse_cli_from(["goose", "-C", "prod", "diff", "tbl_a", "tbl_b"])
            .unwrap()
            .command
    else {
        panic!("expected Diff");
    };
    assert_eq!(remote_diff.remote.connect.as_deref(), Some("prod"));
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
    assert_eq!(
        schema.reordered,
        vec![
            OrderChange {
                name: "price".into(),
                left_index: 1,
                right_index: 2,
            },
            OrderChange {
                name: "tag".into(),
                left_index: 3,
                right_index: 1,
            },
        ]
    );

    let a = RelationSource::file("a.csv", Some("read_csv"));
    let b = RelationSource::file("b.csv", Some("read_csv"));
    let keyed = build_keyed_diff_sql(&a, &b, &["id".to_owned()], &schema.shared, 20);
    assert!(keyed.contains("FULL OUTER JOIN"));
    assert!(keyed.contains("IS NOT DISTINCT FROM"));
    assert!(keyed.contains("IS DISTINCT FROM"));
    assert!(keyed.contains("CAST(__left.\"price\" AS VARCHAR)"));

    let all_key_shared = vec![SharedColumn {
        name: "id".into(),
        left_type: "BIGINT".into(),
        right_type: "BIGINT".into(),
    }];
    let key_only = build_keyed_diff_sql(&a, &b, &["id".to_owned()], &all_key_shared, 10);
    assert!(!key_only.contains("IS DISTINCT FROM"));

    let (rem, add) = build_multiset_diff_sql(&a, &b, &schema.shared, 15);
    assert!(rem.contains("EXCEPT ALL") && rem.contains("LIMIT 15"));
    assert!(add.contains("EXCEPT ALL") && add.contains("LIMIT 15"));
}

#[test]
fn diff_schema_reordering_regression_and_permutation_invariants() {
    let cols = |names: &[&str]| -> Vec<ColumnDef> {
        names
            .iter()
            .map(|&name| ColumnDef {
                name: name.to_owned(),
                data_type: "VARCHAR".into(),
                nullable: true,
            })
            .collect()
    };

    // Exact #1b regression: stationary `c_name` at index 1 -> 1 must NEVER be reported, while all
    // moved columns (`cust_id` 0 -> 2, `segment` 2 -> 3, `balance` 3 -> 0) are reported.
    let reg = compute_schema_diff(
        &cols(&["cust_id", "c_name", "segment", "balance"]),
        &cols(&["balance", "c_name", "cust_id", "segment"]),
    );
    assert!(!reg.identical);
    assert_eq!(
        reg.reordered,
        vec![
            OrderChange {
                name: "cust_id".into(),
                left_index: 0,
                right_index: 2,
            },
            OrderChange {
                name: "segment".into(),
                left_index: 2,
                right_index: 3,
            },
            OrderChange {
                name: "balance".into(),
                left_index: 3,
                right_index: 0,
            },
        ]
    );

    // Pure shifts from added or removed columns preserve shared relative order -> zero reordered.
    assert!(
        compute_schema_diff(&cols(&["a", "b", "c"]), &cols(&["x", "a", "y", "b", "c"]))
            .reordered
            .is_empty()
    );
    assert!(
        compute_schema_diff(&cols(&["x", "a", "y", "b", "c"]), &cols(&["a", "b", "c"]))
            .reordered
            .is_empty()
    );

    // Mixed remove/add + permutation where `a` stays at physical index 1 -> 1: `a` is omitted from
    // `reordered` while `b` (2 -> 0) is reported.
    let mixed = compute_schema_diff(&cols(&["dropped", "a", "b"]), &cols(&["b", "a", "added"]));
    assert_eq!(
        mixed.reordered,
        vec![OrderChange {
            name: "b".into(),
            left_index: 2,
            right_index: 0,
        }]
    );

    // Deterministic property check across permutations and random extra/removed columns.
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let pool = ["c0", "c1", "c2", "c3", "c4", "c5"];
    for _ in 0..300 {
        let shared_len = (next_u64() as usize % pool.len()) + 1;
        let shared_names: Vec<&str> = pool[..shared_len].to_vec();
        let mut right_shared = shared_names.clone();
        let permute = (next_u64() & 1) == 1;
        if permute {
            for i in (1..right_shared.len()).rev() {
                let j = next_u64() as usize % (i + 1);
                right_shared.swap(i, j);
            }
        }
        let mut left_list = Vec::new();
        for (i, &name) in shared_names.iter().enumerate() {
            if (next_u64() % 3) == 0 {
                left_list.push(format!("rem_{i}"));
            }
            left_list.push(name.to_owned());
        }
        let no_extras = left_list.len() == shared_len && (next_u64() & 1) == 0;
        let mut right_list = Vec::new();
        for (i, &name) in right_shared.iter().enumerate() {
            if !no_extras && (next_u64() % 3) == 0 {
                right_list.push(format!("add_{i}"));
            }
            right_list.push(name.to_owned());
        }
        let left_defs: Vec<ColumnDef> = left_list
            .iter()
            .map(|n| ColumnDef {
                name: n.clone(),
                data_type: "BIGINT".into(),
                nullable: true,
            })
            .collect();
        let right_defs: Vec<ColumnDef> = right_list
            .iter()
            .map(|n| ColumnDef {
                name: n.clone(),
                data_type: "BIGINT".into(),
                nullable: true,
            })
            .collect();
        let diff = compute_schema_diff(&left_defs, &right_defs);

        // Invariant 1: Never report `position k -> k`.
        assert!(
            diff.reordered.iter().all(|o| o.left_index != o.right_index),
            "emitted stationary index in {:?}",
            diff.reordered
        );
        // Invariant 2: Relative order unchanged <=> reordered is empty.
        let same_relative_order = shared_names == right_shared;
        assert_eq!(
            diff.reordered.is_empty(),
            same_relative_order,
            "left={left_list:?} right={right_list:?} reordered={:?}",
            diff.reordered
        );
        // Invariant 3: Pure permutation reports every column with l_idx != r_idx.
        if left_list.len() == shared_len && right_list.len() == shared_len {
            let expected: Vec<String> = shared_names
                .iter()
                .enumerate()
                .filter(|(l_idx, name)| right_shared[*l_idx] != **name)
                .map(|(_, name)| (*name).to_owned())
                .collect();
            let actual: Vec<String> = diff.reordered.iter().map(|o| o.name.clone()).collect();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn format_name_and_destination_format_inference_distinguish_metadata_json() {
    assert_eq!(api::dataset::format_name("lake.metadata.json"), None);
    assert_eq!(
        api::dataset::output_format_name("lake.metadata.json"),
        Some("json")
    );
    assert_eq!(
        CopyFormat::from_destination("lake.metadata.json"),
        Some(CopyFormat::Json)
    );
    assert_eq!(CopyFormat::from_location("lake.metadata.json"), None);

    // Extensions on parent directories or hidden dotfiles without stems do not match.
    assert_eq!(api::dataset::format_name("dir.csv/file"), None);
    assert_eq!(api::dataset::output_format_name("dir.csv/file"), None);
    assert_eq!(api::dataset::format_name(".json"), None);
    assert_eq!(api::dataset::output_format_name(".json"), None);

    // Normalized aliases and compressed text suffixes.
    assert_eq!(api::dataset::format_name("x.parq"), Some("parquet"));
    assert_eq!(api::dataset::format_name("x.pq"), Some("parquet"));
    assert_eq!(api::dataset::format_name("x.ndjson.gz"), Some("jsonl"));
    assert_eq!(
        api::dataset::output_format_name("s3://bucket/a.pq?version=1"),
        Some("parquet")
    );
}

#[test]
fn local_scan_bounds_metadata_directory_and_ignores_symlinked_metadata() {
    let dir = tempfile::tempdir().unwrap();

    // A large non-Iceberg `metadata/` directory must hit the entry cap and return truncated
    // instead of performing an unbounded directory scan.
    let huge_meta = dir.path().join("huge/metadata");
    std::fs::create_dir_all(&huge_meta).unwrap();
    for idx in 0..4_200 {
        std::fs::write(huge_meta.join(format!("entry_{idx:05}.txt")), b"").unwrap();
    }
    let (files, truncated) = api::tui::WorkbenchApp::scan_local_data_files_for_test(dir.path());
    assert!(truncated, "scan should cap large metadata/ directory");
    assert!(
        files.iter().all(|(_, kind)| kind != "iceberg"),
        "dummy metadata/ files must not produce an iceberg entry: {files:?}"
    );

    #[cfg(unix)]
    {
        let sym_root = tempfile::tempdir().unwrap();
        let real_meta = sym_root.path().join("outside/metadata");
        std::fs::create_dir_all(&real_meta).unwrap();
        std::fs::write(real_meta.join("version-hint.text"), b"1\n").unwrap();
        let decoy = sym_root.path().join("decoy");
        std::fs::create_dir_all(&decoy).unwrap();
        std::os::unix::fs::symlink(&real_meta, decoy.join("metadata")).unwrap();
        let (sym_files, _) = api::tui::WorkbenchApp::scan_local_data_files_for_test(&decoy);
        assert!(
            sym_files.iter().all(|(_, kind)| kind != "iceberg"),
            "symlinked metadata/ must not classify as local Iceberg dir: {sym_files:?}"
        );
    }
}
