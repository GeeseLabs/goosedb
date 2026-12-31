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

use std::process::Command;
use std::process::Output;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;

fn goose() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS");
    crate::common::clear_agent_env(&mut cmd);
    cmd
}

fn stdout(out: Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn run(args: &[&str]) -> String {
    stdout(goose().args(args).output().unwrap())
}

fn pipe(args: &[&str], input: &str) -> String {
    crate::common::pipe(goose(), args, input)
}

#[test]
fn directory_warehouse_goose_tables_repl_commands_and_scripts_share_storage() {
    let fixture = CliFixture::new();
    let warehouse = fixture.0.join("warehouse");
    std::fs::create_dir(&warehouse).unwrap();
    let path = warehouse.to_str().unwrap();
    let transcript = pipe(
        &["-d", path, "--format", "jsonl"],
        "CREATE TABLE t(id BIGINT ENCODING 'for') USING GOOSE WITH (compression = 'lz4', row_group_rows = 2);\nINSERT INTO t VALUES (7);\n.quit\n",
    );
    assert!(transcript.contains("Created table"));
    let script = fixture.0.join("append.sql");
    std::fs::write(&script, "INSERT INTO t VALUES (40 + 2);").unwrap();
    run(&["-d", path, "-f", script.to_str().unwrap()]);
    let result = run(&[
        "-d",
        path,
        "-c",
        "SELECT SUM(id) AS total FROM t",
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"total":49})
    );
    run(&[
        "-d",
        path,
        "-c",
        "CREATE TABLE discarded USING GOOSE AS SELECT id FROM t; DROP TABLE discarded PURGE",
    ]);
    let parts: Vec<String> = std::fs::read_dir(warehouse.join("t"))
        .unwrap()
        .map(|e| e.unwrap().path().to_string_lossy().into_owned())
        .filter(|p| p.ends_with(".goose"))
        .collect();
    assert!(!parts.is_empty());
    let file = goose_lakehouse::GooseFile::open_location(&parts[0], Default::default()).unwrap();
    assert_eq!(file.write_options().stripe_rows, Some(2));
    assert_eq!(
        file.write_options().column_options["id"]
            .encoding
            .as_deref(),
        Some("for")
    );
    assert_eq!(file.write_options().compression.as_deref(), Some("lz4"));
    let result = stdout(
        goose()
            .env("GOOSE_CATALOG", path)
            .args(["-c", "SELECT COUNT(*) AS n FROM t", "--format", "jsonl"])
            .output()
            .unwrap(),
    );
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"n":2})
    );
}

#[test]
fn directory_warehouse_and_startup_sql_are_available_to_local_queries() {
    let fixture = CliFixture::new();
    let warehouse = fixture.0.join("directory");
    std::fs::create_dir(&warehouse).unwrap();
    std::fs::write(warehouse.join("events.csv"), "id\n42\n").unwrap();
    let out = run(&[
        "-d",
        warehouse.to_str().unwrap(),
        "-c",
        "SELECT id FROM events",
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({"id":42})
    );

    let setup = fixture.0.join("Goosefile");
    std::fs::write(
        &setup,
        format!(
            "[defaults]\ncatalog='data'\n[catalogs.data]\ntype='directory'\nuri={}\nread_only=false",
            serde_json::to_string(&warehouse).unwrap()
        ),
    )
    .unwrap();
    let out = run(&[
        "--workspace",
        setup.to_str().unwrap(),
        "-c",
        "SELECT id FROM events",
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({"id":42})
    );
}

#[test]
fn named_iceberg_writes_survive_independent_cli_processes() {
    let fixture = CliFixture::new();
    let workspace = fixture.0.join("Goosefile");
    let root = fixture.0.join("lake");
    std::fs::write(
        &workspace,
        format!(
            "[defaults]\ncatalog='lake.sales'\n[catalogs.lake]\ntype='iceberg'\nuri={}\nread_only=false",
            serde_json::to_string(&root).unwrap()
        ),
    )
    .unwrap();
    let query = |sql: &str| {
        goose()
            .args([
                "--workspace",
                workspace.to_str().unwrap(),
                "-c",
                sql,
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap()
    };
    stdout(query("CREATE TABLE events (id BIGINT)"));
    stdout(query("INSERT INTO events VALUES (41)"));
    stdout(query("INSERT INTO lake.sales.events VALUES (1)"));
    let events_dir = std::fs::read_dir(root.join("sales"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "events" || n.starts_with("events-"))
        })
        .unwrap();
    let scan = query(&format!(
        "SELECT * FROM read_iceberg('{}')",
        events_dir.display()
    ));
    assert!(!scan.status.success());
    let error = String::from_utf8_lossy(&scan.stderr);
    assert!(error.contains("catalog-managed"), "{error}");
    assert!(error.contains("<catalog>.<namespace>.<table>"), "{error}");
    let copy = root.join("imports/archive");
    stdout(query(&format!(
        "CREATE TABLE archive LOCATION '{}' AS SELECT SUM(id) AS total FROM events",
        copy.display()
    )));
    assert_eq!(
        serde_json::from_str::<Value>(&stdout(query("SELECT total FROM archive"))).unwrap(),
        json!({"total":42})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&stdout(query("SELECT COUNT(*) AS n FROM events"))).unwrap(),
        json!({"n":2})
    );
    let outside = fixture.0.join("outside");
    assert!(
        !query(&format!(
            "CREATE TABLE invalid(id BIGINT) LOCATION '{}'",
            outside.display()
        ))
        .status
        .success()
    );
    assert!(!outside.exists());
    assert!(
        !query(&format!(
            "CREATE TABLE overlap(id BIGINT) LOCATION '{}/child'",
            copy.display()
        ))
        .status
        .success()
    );
    assert!(!copy.join("child").exists());
}

#[test]
fn wildcard_with_filename_matches_cli_output_across_sources() {
    let fixture = CliFixture::new();
    let csv = fixture.0.join("events.csv");
    let parquet = fixture.0.join("events.parquet");
    let hive = fixture.0.join("hive").join("region=west");
    std::fs::create_dir_all(&hive).unwrap();
    let hive_file = hive.join("events.parquet");
    std::fs::write(&csv, "id\n2\n1\n").unwrap();
    run(&[
        "-c",
        &format!(
            "COPY (SELECT 2 AS id UNION ALL SELECT 1) TO '{}'",
            parquet.display()
        ),
    ]);
    std::fs::copy(&parquet, &hive_file).unwrap();
    let hive_uri = format!("{}/region=*/*.parquet", fixture.0.join("hive").display());
    for (source, uri, expected_file) in [
        ("read_parquet", parquet.to_str().unwrap(), &parquet),
        ("read_parquet", hive_uri.as_str(), &hive_file),
        ("read_csv", csv.to_str().unwrap(), &csv),
    ] {
        for option in ["", ", filename=false", ", filename=true"] {
            let table = format!("{source}('{uri}'{option})");
            let sql = format!("SELECT *, filename FROM {table} ORDER BY id");
            let output = run(&["-c", &sql, "--format", "jsonl"]);
            let rows: Vec<Value> = output
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0]["id"], 1);
            assert_eq!(rows[1]["id"], 2);
            assert!(
                rows.iter()
                    .all(|row| row["filename"].as_str() == expected_file.to_str()),
                "{rows:?}"
            );
            let table = run(&["--format", "table", "-c", &sql]);
            assert!(
                table.contains("filename") && table.contains(expected_file.to_str().unwrap()),
                "{table}"
            );
        }
    }
}

#[test]
fn root_sql_uses_explicit_catalog_and_rejects_removed_sql_subcommand() {
    let fixture = CliFixture::new();
    let warehouse = fixture.0.join("warehouse");
    std::fs::create_dir(&warehouse).unwrap();
    std::fs::write(warehouse.join("items.csv"), "id\n42\n").unwrap();
    let path = warehouse.to_str().unwrap();
    let statement = "SELECT id FROM items";
    let expected = run(&["-d", path, "-c", statement, "--format", "jsonl"]);
    assert_eq!(
        expected,
        run(&["--format", "jsonl", "--catalog", path, "-c", statement])
    );
    let removed = goose()
        .args(["sql", "--format", "jsonl", "-d", path, "-c", statement])
        .output()
        .unwrap();
    assert!(!removed.status.success());
    assert!(
        String::from_utf8_lossy(&removed.stderr).contains("'goose sql' was removed"),
        "{}",
        String::from_utf8_lossy(&removed.stderr)
    );
}

#[test]
fn sample_warehouse_and_dbgen_support_catalog_query_calls() {
    let sample_uri = "sample://tpch?sf=0.01";
    let mounted = run(&[
        "-d",
        sample_uri,
        "-c",
        "CALL sample_query('tpch', 6)",
        "--format",
        "jsonl",
    ]);
    let mounted: Value = serde_json::from_str(&mounted).unwrap();
    assert!(mounted["revenue"].is_number() || mounted["revenue"].is_string());

    let fixture = CliFixture::new();
    let dir = fixture.0.join("demo_warehouse");
    std::fs::create_dir(&dir).unwrap();
    let database = dir.to_str().unwrap();
    let loaded = run(&[
        "-d",
        database,
        "-c",
        "CALL load_sample('tpch', sf = 0.01, format = 'goose')",
        "--format",
        "jsonl",
    ]);
    assert_eq!(loaded.lines().count(), 8, "{loaded}");
    let reopened = run(&[
        "-d",
        database,
        "-c",
        "CALL sample_query('tpch', 6)",
        "--format",
        "jsonl",
    ]);
    assert_eq!(serde_json::from_str::<Value>(&reopened).unwrap(), mounted);

    let builtin = run(&["-c", "CALL sample_query('tpch', 6)", "--format", "jsonl"]);
    assert_eq!(serde_json::from_str::<Value>(&builtin).unwrap(), mounted);
}

#[test]
fn modern_sample_metadata_lists_four_executable_queries_per_dataset() {
    use std::fmt::Write as _;

    for dataset in ["telemetry", "market"] {
        let warehouse = format!("sample://{dataset}?sf=0.01");
        let mut sql =
            format!("SELECT query_nr FROM sample_queries('{dataset}') ORDER BY query_nr;");
        for query_nr in 1..=4 {
            write!(sql, "CALL sample_query('{dataset}', {query_nr});").unwrap();
        }
        let output = run(&["-d", &warehouse, "-c", &sql, "--format", "json"]);
        let reports = serde_json::Deserializer::from_str(&output)
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(reports.len(), 5, "{dataset}");
        assert_eq!(reports[0]["rows"], json!([[1], [2], [3], [4]]), "{dataset}");
        for (index, report) in reports[1..].iter().enumerate() {
            assert!(
                report["total_rows"].as_u64().unwrap() > 0,
                "{dataset} query {} returned no rows",
                index + 1
            );
        }
    }
}

#[test]
fn copy_goose_requires_explicit_replacement_and_rejects_table() {
    let fixture = CliFixture::new();
    let file = fixture.0.join("bundle.goose");
    let copy = |value, options: &str| {
        let sql = format!(
            "COPY (SELECT {value} AS id) TO '{}' {options}",
            file.display()
        );
        goose().args(["-c", &sql]).output().unwrap()
    };
    stdout(copy(1, "WITH (FORMAT GOOSE)"));
    let original = std::fs::read(&file).unwrap();
    for options in [
        "WITH (FORMAT GOOSE, TABLE 'b')",
        "WITH (TABLE 'b', FORMAT GOOSE, OVERWRITE true)",
        "WITH (FORMAT GOOSE)",
        "",
    ] {
        let out = copy(2, options);
        assert!(!out.status.success(), "{options}");
        if options.contains("TABLE") {
            let message = String::from_utf8_lossy(&out.stderr);
            assert!(message.contains("TABLE option is unsupported"), "{message}");
        }
        assert_eq!(std::fs::read(&file).unwrap(), original);
    }
    stdout(copy(2, "WITH (FORMAT GOOSE, OVERWRITE true)"));
    let sql = format!("SELECT id FROM read_goose('{}')", file.display());
    let rows = run(&["-c", &sql, "--format", "jsonl"]);
    assert_eq!(
        serde_json::from_str::<Value>(&rows).unwrap(),
        json!({"id":2})
    );
}

#[test]
fn regular_file_shorthand_explains_how_to_query_it() {
    let fixture = CliFixture::new();
    let file = fixture.0.join("regular.csv");
    std::fs::write(&file, "id\n1\n").unwrap();
    let goose_file = fixture.0.join("single.goose");
    run(&[
        "-c",
        &format!(
            "COPY (SELECT 99 AS id) TO '{}' WITH (FORMAT GOOSE)",
            goose_file.display()
        ),
    ]);
    // Direct single-file `.goose` query works identically to Parquet.
    let direct = run(&[
        "-c",
        &format!("SELECT id FROM '{}'", goose_file.display()),
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&direct).unwrap(),
        json!({"id": 99})
    );
    // Bare positional regular `.csv` or `.goose` file fails deterministically with a `-c` hint.
    for target in [&file, &goose_file] {
        let output = goose().arg(target).output().unwrap();
        assert!(!output.status.success(), "{}", target.display());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            error.contains("goose -c \"SELECT * FROM"),
            "{}: {error}",
            target.display()
        );
    }
    // Explicit `--catalog` pointing at a regular `.csv` or `.goose` file keeps its exact error.
    for target in [&file, &goose_file] {
        let output = goose()
            .args(["--catalog"])
            .arg(target)
            .args(["-c", "SELECT 1"])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{}", target.display());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("is a data file, not a directory"), "{error}");
        assert!(error.contains("SELECT * FROM"), "{error}");
    }
}

#[test]
fn project_files_catalog_and_workspace_resolve_independently() {
    let project = CliFixture::new();
    for dir in [
        "events",
        "logs",
        "config",
        "parquet",
        "stdin",
        "events[1]",
        "store",
        "config/store",
        "new_warehouse",
    ] {
        std::fs::create_dir(project.0.join(dir)).unwrap();
    }
    std::fs::write(project.0.join("logs/app.jsonl"), "{\"id\":7}\n").unwrap();
    std::fs::write(project.0.join("config/secret.txt"), "fixture-token").unwrap();
    std::fs::write(
        project.0.join("config/Goosefile"),
        r#"[auth.api]
type="bearer"
token.file="./secret.txt"
[catalogs.db]
type="directory"
uri="./store"
read_only=false
[defaults]
catalog="db""#,
    )
    .unwrap();

    let execute = |args: &[&str]| {
        goose()
            .env_remove("GOOSE_WORKSPACE")
            .env("HOME", &project.0)
            .current_dir(&project.0)
            .args(["--format", "jsonl"])
            .args(args)
            .output()
            .unwrap()
    };
    let rows = |args: &[&str]| {
        stdout(execute(args))
            .lines()
            .map(|row| serde_json::from_str::<Value>(row).unwrap())
            .collect::<Vec<_>>()
    };
    let error = |args: &[&str]| {
        let output = execute(args);
        assert!(!output.status.success(), "{args:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    for (database, count) in ["store", "config/store"].into_iter().zip([1, 1000]) {
        rows(&[
            "-d",
            database,
            "-c",
            &format!(
                "CREATE TABLE sequence_ids USING GOOSE AS SELECT i FROM range({count}) AS r(i)"
            ),
        ]);
    }
    rows(&[
        "-c",
        "COPY (SELECT * FROM sample.telemetry.events WHERE event_id < 0) TO './events/part.parquet'",
    ]);
    let sample = "CALL sample_query('telemetry', 1)";
    assert_eq!(rows(&["-c", sample]).len(), 24);
    assert!(error(&["-c", "SELECT * FROM events"]).contains("Table 'events' not found"));

    rows(&[
        "-c",
        "COPY (SELECT i AS local_id FROM range(4) AS r(i)) TO './events/part.parquet'",
    ]);
    assert_eq!(rows(&["-c", sample]).len(), 24);
    rows(&[
        "-d",
        "new_warehouse",
        "-c",
        "CREATE TABLE events USING GOOSE AS SELECT 88 AS id",
    ]);
    assert!(
        rows(&["-d", "new_warehouse", "-c", "SHOW TABLES"])
            .iter()
            .any(|row| row["table_name"] == "events")
    );
    assert_eq!(
        rows(&["-d", "new_warehouse", "-c", "SELECT id FROM events"]),
        [json!({"id":88})]
    );
    for path in ["events", "./events/*.parquet"] {
        assert_eq!(
            rows(&[
                "-d",
                "new_warehouse",
                "-c",
                &format!("SELECT COUNT(*) AS n FROM '{path}'")
            ]),
            [json!({"n":4})]
        );
    }
    assert_eq!(
        rows(&["-d", "new_warehouse", "-c", "DESCRIBE 'events'"])[0]["column_name"],
        "local_id"
    );
    assert_eq!(
        rows(&["-c", "SELECT id FROM './logs/app.jsonl'"]),
        [json!({"id":7})]
    );
    assert_eq!(
        rows(&[
            "-w",
            "config/Goosefile",
            "-c",
            "SELECT COUNT(*) AS n FROM sequence_ids"
        ]),
        [json!({"n":1000})]
    );
    for name in ["parquet", "stdin", "events[1]"] {
        std::fs::copy(
            project.0.join("events/part.parquet"),
            project.0.join(name).join("part.parquet"),
        )
        .unwrap();
        if name == "parquet" {
            assert!(error(&["-c", "SELECT * FROM parquet"]).contains("Table 'parquet' not found"));
        }
        rows(&[
            "-d",
            "new_warehouse",
            "-c",
            &format!(r#"CREATE TABLE "{name}" USING GOOSE AS SELECT 88 AS id"#),
        ]);
        assert_eq!(
            rows(&[
                "-d",
                "new_warehouse",
                "-c",
                &format!(r#"SELECT id FROM "{name}""#)
            ]),
            [json!({"id":88})]
        );
        assert_eq!(
            rows(&[
                "-d",
                "new_warehouse",
                "-c",
                &format!("SELECT COUNT(*) AS n FROM '{name}'")
            ]),
            [json!({"n":4})]
        );
        assert_eq!(
            rows(&["-d", "new_warehouse", "-c", &format!("DESCRIBE '{name}'")])[0]["column_name"],
            "local_id"
        );
    }
    for sql in ["SELECT * FROM '   '", "DESCRIBE '   '"] {
        let message = error(&["-c", sql]);
        assert!(
            message.contains("empty") || message.contains("blank"),
            "{sql}: {message}"
        );
    }
    let message = error(&["-c", "SELECT * FROM read_parqet('./events/*.parquet')"]);
    assert!(
        message.contains("Did you mean 'read_parquet'?"),
        "{message}"
    );
    std::fs::write(
        project.0.join("config/invalid.toml"),
        "[catalogs.db]\ntype='invalid'\nuri='store'",
    )
    .unwrap();
    let message = error(&["-w", "config/invalid.toml", "-c", "SHOW TABLES"]);
    assert!(message.contains("Goosefile"), "{message}");
}
