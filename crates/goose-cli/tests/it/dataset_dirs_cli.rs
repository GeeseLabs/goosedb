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

//! Dataset directories in `inspect`, `copy`, and `diff`, plus `--where` comment isolation.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Output;

use serde_json::Value;

use crate::common::CliFixture;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_goose"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true");
    for name in ["WORKSPACE", "CATALOG", "CONNECT", "TOKEN", "PROFILE"] {
        command.env_remove(format!("GOOSE_{name}"));
    }
    crate::common::clear_agent_env(&mut command);
    command
}

fn output(root: &Path, args: &[&str]) -> Output {
    goose(root).args(args).output().unwrap()
}

fn run(root: &Path, args: &[&str]) -> String {
    let out = output(root, args);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{args:?}: {stderr}");
    String::from_utf8(out.stdout).unwrap()
}

/// `(name, row count, column names)` of each relation that `inspect` reports.
fn inspect(root: &Path, target: &str) -> Vec<(String, u64, Vec<String>)> {
    let text = run(root, &["inspect", target, "--format", "json"]);
    let report: Value = serde_json::from_str(&text).unwrap();
    let relations = report["relations"].as_array().unwrap();
    relations
        .iter()
        .map(|relation| {
            let columns = relation["schema"].as_array().unwrap();
            (
                relation["name"].as_str().unwrap().replace('\\', "/"),
                relation["row_count"].as_u64().unwrap(),
                columns
                    .iter()
                    .map(|column| column["name"].as_str().unwrap().to_owned())
                    .collect(),
            )
        })
        .collect()
}

fn found(name: &str, rows: u64, columns: &[&str]) -> (String, u64, Vec<String>) {
    let columns = columns.iter().map(|name| (*name).to_owned()).collect();
    (name.to_owned(), rows, columns)
}

/// Writes `data/`: a partitioned Parquet dataset, CSV parts, an Iceberg table with an older
/// version, and two unrelated files. Each directory also holds metadata/temp artifacts.
fn datasets(root: &Path) {
    for dir in [
        "hive/region=eu",
        "hive/region=us",
        "hive/_temporary",
        "parts",
    ] {
        fs::create_dir_all(root.join("data").join(dir)).unwrap();
    }
    for (dir, id, ext) in [("eu", 1, "parq"), ("us", 2, "pq")] {
        let made = root.join("made.parquet");
        let copy = format!("COPY (SELECT {id} AS id) TO 'made.parquet' WITH (FORMAT PARQUET)");
        run(root, &["sql", "-c", &copy]);
        fs::rename(made, root.join(format!("data/hive/region={dir}/x.{ext}"))).unwrap();
    }
    for junk in ["_SUCCESS", "_temporary/x.parquet", ".x.parquet.crc"] {
        fs::write(root.join("data/hive").join(junk), "junk").unwrap();
    }
    for part in 0..3 {
        let path = root.join(format!("data/parts/part-{part}.csv"));
        fs::write(path, format!("id\n{part}\n")).unwrap();
    }
    fs::write(root.join("data/a.ndjson"), "{\"id\":1}\n").unwrap();
    fs::write(root.join("data/b.csv"), "id\n1\n2\n").unwrap();
    for sql in [
        "COPY (SELECT i AS id FROM range(9) t(i)) TO 'data/ice' WITH (FORMAT ICEBERG)",
        "COPY (SELECT 1 AS id UNION ALL SELECT 3) TO 'data/ice' WITH (FORMAT ICEBERG, OVERWRITE true)",
    ] {
        run(root, &["sql", "--no-workspace", "-c", sql]);
    }
}

#[test]
fn inspect_copy_and_diff_take_a_dataset_directory_as_one_relation() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    datasets(root);

    assert_eq!(
        inspect(root, "data"),
        [
            found("data/a.ndjson", 1, &["id"]),
            found("data/b.csv", 2, &["id"]),
            found("data/hive", 2, &["id", "region"]),
            found("data/ice", 2, &["id"]),
            found("data/parts", 3, &["id"]),
        ]
    );
    assert_eq!(
        inspect(root, "data/hive"),
        [found("data/hive", 2, &["id", "region"])]
    );
    assert_eq!(inspect(root, "data/ice"), [found("data/ice", 2, &["id"])]);

    for (source, reader, expected) in [
        ("data/hive", "read_parquet", "id,region\n1,eu\n2,us\n"),
        ("data/ice", "read_iceberg", "id\n1\n3\n"),
        ("data/parts", "read_csv", "id\n0\n1\n2\n"),
    ] {
        let sql = run(
            root,
            &["copy", source, "-", "--to-format", "csv", "--show-sql"],
        );
        assert!(sql.contains(&format!("{reader}('{source}')")), "{sql}");
        let copied = run(root, &["copy", source, "-", "--to-format", "csv"]);
        let mut lines: Vec<_> = copied.lines().collect();
        lines[1..].sort_unstable();
        assert_eq!(lines.join("\n") + "\n", expected, "{source}");

        run(root, &["copy", source, "copied.parquet", "--overwrite"]);
        run(root, &["diff", source, "copied.parquet", "--key", "id"]);
        run(root, &["diff", "copied.parquet", source]);
        run(
            root,
            &["copy", source, "t", "--catalog", "wh", "--overwrite"],
        );
        let count = "SELECT COUNT(*) AS n FROM t";
        let count = run(
            root,
            &["sql", "--catalog", "wh", "--format", "csv", "-c", count],
        );
        assert_eq!(count, format!("n\n{}\n", expected.lines().count() - 1));
    }

    run(root, &["copy", "data/hive/region=eu/x.parq", "one.pq"]);
    run(root, &["diff", "data/hive/region=eu/x.parq", "one.pq"]);

    // Two datasets cannot stand for one relation, and neither can a directory without data.
    fs::create_dir(root.join("empty")).unwrap();
    for (source, expected) in [("data", "several datasets"), ("empty", "no data files")] {
        for args in [
            ["copy", source, "x.csv"],
            ["diff", source, "copied.parquet"],
        ] {
            let out = output(root, &args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && stderr.contains(expected),
                "{args:?}: {stderr}"
            );
        }
    }
}

#[test]
fn a_coordinator_receives_dataset_directories() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    datasets(root);
    let (_server, url) = start_server(goose(root), &["--catalog", "wh"]);
    let count = |table: &str| {
        let sql = format!("SELECT COUNT(*) AS n FROM {table}");
        run(root, &["sql", "-C", &url, "--format", "csv", "-c", &sql])
    };
    run(root, &["copy", "./data/hive", "hive", "-C", &url]);
    assert_eq!(count("hive"), "n\n2\n");
    run(
        root,
        &["diff", "./data/hive", "hive", "--key", "id", "-C", &url],
    );
}

#[test]
fn a_trailing_comment_in_where_cannot_reach_the_rest_of_the_statement() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    fs::write(root.join("n.csv"), "id\n1\n2\n3\n4\n").unwrap();
    let filter = "id = 1 OR id > 2 -- keep";
    let args = [
        "copy", "n.csv", "out.csv", "--where", filter, "--limit", "2",
    ];
    run(root, &args);
    let copied = fs::read_to_string(root.join("out.csv")).unwrap();
    assert_eq!(copied.lines().count(), 3, "{copied}");
    assert!(!copied.contains("\n2\n"), "{copied}");
}

#[test]
fn copy_to_metadata_json_destination_writes_json_file_not_table() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    fs::write(root.join("input.csv"), "id\n1\n2\n").unwrap();

    run(
        root,
        &[
            "copy",
            "input.csv",
            "lake.metadata.json",
            "--catalog",
            "wh",
            "--overwrite",
        ],
    );
    let body = fs::read_to_string(root.join("lake.metadata.json")).unwrap();
    let parsed: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed.as_array().unwrap().len(), 2, "{body}");
}

#[test]
fn remote_csv_directory_append_preserves_varchar_and_decimal_precision() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    let csv_dir = root.join("csv_parts");
    fs::create_dir_all(&csv_dir).unwrap();
    fs::write(
        csv_dir.join("part-0.csv"),
        "amount,rate,zip\n99999999999999.99,1.10,02139\n",
    )
    .unwrap();
    fs::write(
        csv_dir.join("part-1.csv"),
        "amount,rate,zip\n12345678901234.50,0.05,00100\n",
    )
    .unwrap();

    let (_server, url) = start_server(goose(root), &["--catalog", "wh"]);
    run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "-c",
            "CREATE TABLE remote_metrics (zip VARCHAR, rate VARCHAR, amount DECIMAL(18, 2))",
        ],
    );
    // Submitting with `--idempotency-key` succeeds because the pre-flight DESCRIBE does not
    // consume the caller's mutation idempotency key.
    run(
        root,
        &[
            "copy",
            "./csv_parts",
            "remote_metrics",
            "-C",
            &url,
            "--append",
            "--idempotency-key",
            "dir-append-batch-1",
        ],
    );
    // Appending to a nonexistent remote table surfaces the DESCRIBE failure cleanly.
    let missing_append = output(
        root,
        &[
            "copy",
            "./csv_parts",
            "no_such_table",
            "-C",
            &url,
            "--append",
        ],
    );
    assert!(
        !missing_append.status.success(),
        "missing remote table must fail DESCRIBE before staging"
    );
    let rows = run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "--format",
            "jsonl",
            "-c",
            "SELECT zip, rate, CAST(amount AS VARCHAR) AS amount FROM remote_metrics ORDER BY zip",
        ],
    );
    let lines: Vec<&str> = rows.lines().collect();
    assert_eq!(
        lines,
        [
            r#"{"zip":"00100","rate":"0.05","amount":"12345678901234.50"}"#,
            r#"{"zip":"02139","rate":"1.10","amount":"99999999999999.99"}"#,
        ]
    );
}

#[test]
fn copy_preview_execution_precedence_errors_and_iceberg_guard() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    datasets(root);
    fs::create_dir_all(root.join("empty")).unwrap();
    fs::create_dir_all(root.join("orders")).unwrap();
    fs::write(root.join("orders/part-0.csv"), "id\n10\n").unwrap();

    // Local table target propagates empty/mixed directory errors in both --show-sql and execution.
    for (dir, expected) in [("empty", "no data files"), ("data", "several datasets")] {
        for extra in [&["--show-sql"][..], &[][..]] {
            let mut args = vec!["copy", dir, "t", "--catalog", "wh"];
            args.extend_from_slice(extra);
            let out = output(root, &args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && stderr.contains(expected),
                "{args:?}: {stderr}"
            );
        }
    }

    // Iceberg directory (root or nested) refuses --from-format so retired raw files are never read.
    for ice_src in ["data/ice", "data"] {
        let ice_override = output(
            root,
            &["copy", ice_src, "ice.csv", "--from-format", "parquet"],
        );
        let stderr = String::from_utf8_lossy(&ice_override.stderr);
        assert!(
            !ice_override.status.success() && stderr.contains("Iceberg"),
            "{ice_src}: {stderr}"
        );
    }

    // Against a remote coordinator, a bare directory name resolves as a remote table in both
    // --show-sql and execution, while `./orders` disambiguates to the local directory.
    let (_server, url) = start_server(goose(root), &["--catalog", "wh"]);
    run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "-c",
            "CREATE TABLE orders AS SELECT 99 AS id",
        ],
    );
    // `--catalog` wins over inherited `GOOSE_CONNECT` for local directory copy.
    let mut inherited_cat = goose(root);
    inherited_cat.env("GOOSE_CONNECT", &url).args([
        "copy",
        "orders",
        "local_cat_orders",
        "--catalog",
        "local_wh",
    ]);
    let out = inherited_cat.output().unwrap();
    assert!(
        out.status.success(),
        "catalog override with inherited GOOSE_CONNECT failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let local_cat_val = run(
        root,
        &[
            "sql",
            "--catalog",
            "local_wh",
            "--format",
            "csv",
            "-c",
            "SELECT id FROM local_cat_orders",
        ],
    );
    assert_eq!(local_cat_val, "id\n10\n");

    // Passing `--from-format` with `--connect` to a file destination consistently rejects local
    // directory input in both --show-sql and execution instead of querying remote table `orders`.
    for extra in [&["--show-sql"][..], &[][..]] {
        let mut args = vec![
            "copy",
            "orders",
            "from_fmt.parquet",
            "-C",
            &url,
            "--from-format",
            "csv",
        ];
        args.extend_from_slice(extra);
        let out = output(root, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("Remote --connect copy to a file requires"),
            "{args:?}: {stderr}"
        );
    }

    // A local directory named `sales.parq` still yields to the remote relation when bare.
    fs::create_dir_all(root.join("sales.parq")).unwrap();
    fs::write(root.join("sales.parq/part-0.csv"), "id\n1\n").unwrap();
    let sales_preview = run(
        root,
        &["copy", "sales.parq", "dst_sales", "-C", &url, "--show-sql"],
    );
    assert!(
        sales_preview.contains(r#"FROM "sales"."parq""#),
        "bare directory named sales.parq should still resolve as remote table: {sales_preview}"
    );
    let preview_tbl = run(
        root,
        &["copy", "orders", "orders_copy", "-C", &url, "--show-sql"],
    );
    assert!(
        preview_tbl.contains(r#"FROM "orders""#),
        "remote bare dir preview should target remote table: {preview_tbl}"
    );
    run(root, &["copy", "orders", "orders_copy", "-C", &url]);
    let copied_val = run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "--format",
            "csv",
            "-c",
            "SELECT id FROM orders_copy",
        ],
    );
    assert_eq!(copied_val, "id\n99\n");

    let preview_file = run(
        root,
        &["copy", "orders", "exported.csv", "-C", &url, "--show-sql"],
    );
    assert!(
        preview_file.contains(r#"FROM "orders""#),
        "remote bare dir -> file preview should target remote table: {preview_file}"
    );
    run(root, &["copy", "./orders", "local_orders", "-C", &url]);
    let local_val = run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "--format",
            "csv",
            "-c",
            "SELECT id FROM local_orders",
        ],
    );
    assert_eq!(local_val, "id\n10\n");
}

#[test]
fn inspect_skips_tool_dir_conflict_and_handles_goose_dir_and_hive_goose() {
    let home = CliFixture::new();
    let root = home.0.as_path();

    // Part directory with a `target/` tool subdir holding a matching CSV must NOT collapse
    // into a whole-dir `read_csv('proj')` (which would ingest `proj/target/cache.csv`).
    fs::create_dir_all(root.join("proj/target")).unwrap();
    fs::write(root.join("proj/part-0.csv"), "id\n1\n").unwrap();
    fs::write(root.join("proj/part-1.csv"), "id\n2\n").unwrap();
    fs::write(root.join("proj/target/cache.csv"), "id\n999\n").unwrap();
    assert_eq!(
        inspect(root, "proj"),
        [
            found("proj/part-0.csv", 1, &["id"]),
            found("proj/part-1.csv", 1, &["id"]),
        ]
    );

    // Directory ending in `.goose` appends a trailing `/` so `read_goose` expands the directory.
    fs::create_dir_all(root.join("d.goose")).unwrap();
    for part in 0..2 {
        let sql = format!(
            "COPY (SELECT {part} AS id) TO 'd.goose/part-{part}.goose' WITH (FORMAT GOOSE, OVERWRITE true)"
        );
        run(root, &["sql", "-c", &sql]);
    }
    assert_eq!(inspect(root, "d.goose"), [found("d.goose", 2, &["id"])]);
    let diff_sql = run(root, &["diff", "d.goose", "d.goose", "--show-sql"]);
    assert!(
        diff_sql.contains("DESCRIBE 'd.goose/';"),
        "diff --show-sql must preserve trailing slash on .goose dir: {diff_sql}"
    );
    let copied = run(root, &["copy", "d.goose", "-", "--to-format", "csv"]);

    // An empty `region=eu/` partition directory next to unrelated CSV files must NOT merge them.
    fs::create_dir_all(root.join("mixed_empty_hive/region=eu")).unwrap();
    fs::write(root.join("mixed_empty_hive/clients.csv"), "id\n1\n").unwrap();
    fs::write(root.join("mixed_empty_hive/orders.csv"), "id\n2\n").unwrap();
    assert_eq!(
        inspect(root, "mixed_empty_hive"),
        [
            found("mixed_empty_hive/clients.csv", 1, &["id"]),
            found("mixed_empty_hive/orders.csv", 1, &["id"]),
        ]
    );
    let mut lines: Vec<_> = copied.lines().collect();
    lines[1..].sort_unstable();
    assert_eq!(lines.join("\n") + "\n", "id\n0\n1\n");

    // Hive-partitioned `.goose` directory does not silently drop partition columns.
    for (region, id) in [("eu", 1), ("us", 2)] {
        let part_dir = root.join(format!("hive_goose/region={region}"));
        fs::create_dir_all(&part_dir).unwrap();
        let sql =
            format!("COPY (SELECT {id} AS id) TO 'made.goose' WITH (FORMAT GOOSE, OVERWRITE true)");
        run(root, &["sql", "-c", &sql]);
        fs::rename(root.join("made.goose"), part_dir.join("part-0.goose")).unwrap();
    }
    assert_eq!(
        inspect(root, "hive_goose"),
        [
            found("hive_goose/region=eu", 1, &["id"]),
            found("hive_goose/region=us", 1, &["id"]),
        ]
    );
    let hive_copy = output(root, &["copy", "hive_goose", "out.csv"]);
    let stderr = String::from_utf8_lossy(&hive_copy.stderr);
    assert!(
        !hive_copy.status.success() && stderr.contains("Hive-partitioned"),
        "{stderr}"
    );
}

#[test]
fn copy_rejects_overlapping_source_dir_and_glob_and_non_regular_files() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    fs::create_dir_all(root.join("parts")).unwrap();
    fs::write(root.join("parts/part-0.csv"), "id\n1\n").unwrap();

    // Destination overlapping source directory (either direction, including file:// URIs) is rejected.
    fs::create_dir_all(root.join("lake/region=eu")).unwrap();
    fs::write(root.join("lake/region=eu/part-0.csv"), "id\n1\n").unwrap();
    let file_uri_child =
        goose_io::iceberg::metadata::path_to_file_uri(&root.join("parts/all.parquet")).unwrap();
    for (src, dst, extra) in [
        ("parts", "parts/all.tsv", &[][..]),
        ("parts", "parts/nested/all.parquet", &[][..]),
        ("parts", file_uri_child.as_str(), &[][..]),
        ("lake/region=eu", "lake", &["--to-format", "parquet"][..]),
    ] {
        let mut args = vec!["copy", src, dst, "--overwrite"];
        args.extend_from_slice(extra);
        let out = output(root, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("overlaps source directory"),
            "{args:?}: {stderr}"
        );
    }

    // Symlinked `metadata/` is rejected rather than silently scanning raw data files.
    #[cfg(unix)]
    {
        fs::create_dir_all(root.join("real_meta")).unwrap();
        fs::create_dir_all(root.join("sym_ice/data")).unwrap();
        fs::write(root.join("sym_ice/data/part-0.csv"), "id\n1\n").unwrap();
        std::os::unix::fs::symlink(root.join("real_meta"), root.join("sym_ice/metadata")).unwrap();
        let sym_out = output(root, &["inspect", "sym_ice"]);
        let stderr = String::from_utf8_lossy(&sym_out.stderr);
        assert!(
            !sym_out.status.success() && stderr.contains("symlinked 'metadata'"),
            "{stderr}"
        );
    }

    // Literal paths containing glob metacharacters are rejected on copy paths.
    #[cfg(unix)]
    {
        fs::create_dir_all(root.join("batch*")).unwrap();
        fs::write(root.join("batch*/part-0.csv"), "id\n1\n").unwrap();
        fs::write(root.join("a[1].csv"), "id\n1\n").unwrap();
        for args in [
            &["copy", "batch*", "out.csv"][..],
            &["copy", "batch*", "out.csv", "--show-sql"][..],
            &["copy", "a[1].csv", "out.csv"][..],
            &["copy", "a[1].csv", "t", "--catalog", "wh"][..],
        ] {
            let out = output(root, args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && stderr.contains("without glob characters"),
                "{args:?}: {stderr}"
            );
        }

        // FIFOs are rejected immediately without blocking on open.
        let fifo = root.join("waiting.csv");
        let status = Command::new("mkfifo").arg(&fifo).status().unwrap();
        assert!(status.success(), "mkfifo failed");
        for args in [
            &["inspect", "waiting.csv"][..],
            &["copy", "waiting.csv", "out.csv"][..],
        ] {
            let out = output(root, args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && stderr.contains("not a regular file"),
                "{args:?}: {stderr}"
            );
        }
    }
}

fn minimal_avro_single_row(id: i64) -> Vec<u8> {
    fn write_zigzag(out: &mut Vec<u8>, v: i64) {
        let mut n = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let mut b = (n & 0x7f) as u8;
            n >>= 7;
            if n != 0 {
                b |= 0x80;
            }
            out.push(b);
            if n == 0 {
                break;
            }
        }
    }
    fn write_str(out: &mut Vec<u8>, s: &str) {
        write_zigzag(out, s.len() as i64);
        out.extend_from_slice(s.as_bytes());
    }
    let schema = r#"{"type":"record","name":"Row","fields":[{"name":"id","type":"long"}]}"#;
    let sync = *b"0123456789abcdef";
    let mut out = b"Obj\x01".to_vec();
    write_zigzag(&mut out, 2);
    write_str(&mut out, "avro.schema");
    write_str(&mut out, schema);
    write_str(&mut out, "avro.codec");
    write_str(&mut out, "null");
    write_zigzag(&mut out, 0);
    out.extend_from_slice(&sync);
    let mut row = Vec::new();
    write_zigzag(&mut row, id);
    write_zigzag(&mut out, 1);
    write_zigzag(&mut out, row.len() as i64);
    out.extend_from_slice(&row);
    out.extend_from_slice(&sync);
    out
}

#[test]
fn single_avro_file_copies_to_local_and_remote_tables() {
    let home = CliFixture::new();
    let root = home.0.as_path();
    fs::write(root.join("events.avro"), minimal_avro_single_row(42)).unwrap();

    run(
        root,
        &["copy", "events.avro", "avro_local", "--catalog", "wh"],
    );
    let local = run(
        root,
        &[
            "sql",
            "--catalog",
            "wh",
            "--format",
            "csv",
            "-c",
            "SELECT id FROM avro_local",
        ],
    );
    assert_eq!(local, "id\n42\n");

    let (_server, url) = start_server(goose(root), &["--catalog", "remote_wh"]);
    run(root, &["copy", "events.avro", "avro_remote", "-C", &url]);
    let remote = run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "--format",
            "csv",
            "-c",
            "SELECT id FROM avro_remote",
        ],
    );
    assert_eq!(remote, "id\n42\n");
}

#[test]
fn copy_diff_and_inspect_harden_file_uri_missing_explicit_file_and_tool_dir_conflicts() {
    let home = CliFixture::new();
    let root = home.0.as_path();

    // 1. `file://` source URIs normalize to local paths for overlap and Iceberg checks.
    fs::create_dir_all(root.join("parts")).unwrap();
    fs::write(root.join("parts/part-0.csv"), "id\n1\n").unwrap();
    let file_uri_src = goose_io::iceberg::metadata::path_to_file_uri(&root.join("parts")).unwrap();
    let overlap_dst = root.join("parts/out.csv");
    let overlap = output(
        root,
        &["copy", &file_uri_src, overlap_dst.to_str().unwrap()],
    );
    let overlap_err = String::from_utf8_lossy(&overlap.stderr);
    assert!(
        !overlap.status.success() && overlap_err.contains("overlaps source directory"),
        "{overlap_err}"
    );

    // Destination symlink sitting inside `parts/` pointing outside cannot bypass overlap detection.
    #[cfg(unix)]
    {
        let external = root.join("external.tsv");
        fs::write(&external, "id\n0\n").unwrap();
        let link_dst = root.join("parts/all.tsv");
        std::os::unix::fs::symlink(&external, &link_dst).unwrap();
        let sym_overlap = output(root, &["copy", "parts", "parts/all.tsv", "--overwrite"]);
        let sym_err = String::from_utf8_lossy(&sym_overlap.stderr);
        assert!(
            !sym_overlap.status.success() && sym_err.contains("overlaps source directory"),
            "{sym_err}"
        );
        fs::remove_file(&link_dst).unwrap();
    }

    fs::create_dir_all(root.join("ice_src/metadata")).unwrap();
    fs::write(root.join("ice_src/metadata/v1.metadata.json"), "{}").unwrap();
    let ice_uri = goose_io::iceberg::metadata::path_to_file_uri(&root.join("ice_src")).unwrap();
    let ice_out = output(
        root,
        &["copy", &ice_uri, "out.csv", "--from-format", "parquet"],
    );
    let ice_err = String::from_utf8_lossy(&ice_out.stderr);
    assert!(
        !ice_out.status.success() && ice_err.contains("Iceberg table"),
        "{ice_err}"
    );

    // 2. Explicit `--from-format` on a missing local file never silently reads a catalog table.
    run(
        root,
        &[
            "sql",
            "--catalog",
            "wh",
            "-c",
            "CREATE TABLE orders AS SELECT 7 AS id",
        ],
    );
    let missing_explicit = output(
        root,
        &[
            "copy",
            "orders",
            "orders_out.csv",
            "--from-format",
            "csv",
            "--catalog",
            "wh",
        ],
    );
    let missing_err = String::from_utf8_lossy(&missing_explicit.stderr);
    assert!(
        !missing_explicit.status.success() && missing_err.contains("does not exist"),
        "{missing_err}"
    );

    // 3. Directories containing matching data files under excluded tool dirs (including literal `#`
    // in filenames) are rejected by copy and diff, while unrelated tool-dir files
    // (`node_modules/package.json`) do not cause false mixed-dataset errors.
    fs::create_dir_all(root.join("proj/target")).unwrap();
    fs::write(root.join("proj/part-0.csv"), "id\n1\n").unwrap();
    fs::write(root.join("proj/target/cache.csv"), "id\n999\n").unwrap();
    fs::write(root.join("other.csv"), "id\n1\n").unwrap();
    for args in [
        &["copy", "proj", "proj_out.csv"][..],
        &["copy", "proj", "proj_out.csv", "--from-format", "csv"][..],
        &["diff", "proj", "other.csv"][..],
    ] {
        let out = output(root, args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("excluded tool directory"),
            "{args:?}: {stderr}"
        );
    }

    fs::create_dir_all(root.join("hash_proj/target")).unwrap();
    fs::write(root.join("hash_proj/part-0.csv"), "id\n1\n").unwrap();
    fs::write(root.join("hash_proj/target/cache.goose#1.csv"), "id\n999\n").unwrap();
    let hash_conflict = output(
        root,
        &["copy", "hash_proj", "hash_out.csv", "--from-format", "csv"],
    );
    let hash_err = String::from_utf8_lossy(&hash_conflict.stderr);
    assert!(
        !hash_conflict.status.success() && hash_err.contains("excluded tool directory"),
        "{hash_err}"
    );

    fs::create_dir_all(root.join("clean_proj/node_modules")).unwrap();
    fs::write(root.join("clean_proj/part-0.csv"), "id\n1\n").unwrap();
    fs::write(
        root.join("clean_proj/node_modules/package.json"),
        r#"{"name":"app"}"#,
    )
    .unwrap();
    run(root, &["copy", "clean_proj", "clean_out.csv"]);
    assert_eq!(
        fs::read_to_string(root.join("clean_out.csv")).unwrap(),
        "id\n1\n"
    );

    // 4. Remote `--connect` copy (both file and table destinations) and `diff --show-sql` treat
    // bare `sales.parq` consistently as a remote relation whether or not local dir `sales.parq/`
    // exists.
    let without_dir_file = run(
        root,
        &[
            "copy",
            "-C",
            "http://127.0.0.1:9",
            "sales.parq",
            "remote_out.csv",
            "--show-sql",
        ],
    );
    assert!(
        without_dir_file.contains(r#"FROM "sales"."parq""#),
        "{without_dir_file}"
    );
    let without_dir_table = run(
        root,
        &[
            "copy",
            "-C",
            "http://127.0.0.1:9",
            "sales.parq",
            "dst_sales",
            "--show-sql",
        ],
    );
    assert!(
        without_dir_table.contains(r#"FROM "sales"."parq""#),
        "{without_dir_table}"
    );

    // 5. Extension-named directory (`sales.parq/` containing CSV) keeps trailing `/` in diff SQL,
    // and `--connect` still resolves bare `sales.parq` to `"sales"."parq"` for both file and table.
    fs::create_dir_all(root.join("sales.parq")).unwrap();
    fs::write(root.join("sales.parq/part-0.csv"), "id\n1\n").unwrap();
    let with_dir_file = run(
        root,
        &[
            "copy",
            "-C",
            "http://127.0.0.1:9",
            "sales.parq",
            "remote_out.csv",
            "--show-sql",
        ],
    );
    assert_eq!(with_dir_file, without_dir_file);
    let with_dir_table = run(
        root,
        &[
            "copy",
            "-C",
            "http://127.0.0.1:9",
            "sales.parq",
            "dst_sales",
            "--show-sql",
        ],
    );
    assert_eq!(with_dir_table, without_dir_table);
    let ambient_out = goose(root)
        .env("GOOSE_CONNECT", "http://127.0.0.1:9")
        .args(["copy", "sales.parq", "ambient_out.csv", "--show-sql"])
        .output()
        .unwrap();
    assert!(ambient_out.status.success());
    let ambient_sql = String::from_utf8_lossy(&ambient_out.stdout);
    assert!(
        ambient_sql.contains("read_csv('sales.parq/')"),
        "{ambient_sql}"
    );
    let diff_sql = run(root, &["diff", "sales.parq", "other.csv", "--show-sql"]);
    assert!(
        diff_sql.contains("DESCRIBE 'sales.parq/';")
            && diff_sql.contains("read_csv('sales.parq/')"),
        "{diff_sql}"
    );

    // Remote `diff --show-sql` treats missing bare `default.parq` as remote relation matching
    // execution.
    let (_srv, url) = start_server(goose(root), &["--catalog", "diff_remote_wh"]);
    run(
        root,
        &[
            "sql",
            "-C",
            &url,
            "-c",
            "CREATE TABLE parq AS SELECT 1 AS id; CREATE TABLE other_tbl AS SELECT 1 AS id;",
        ],
    );
    let remote_diff_sql = run(
        root,
        &[
            "diff",
            "-C",
            &url,
            "default.parq",
            "other_tbl",
            "--show-sql",
        ],
    );
    assert!(
        remote_diff_sql.contains(r#"DESCRIBE "default"."parq";"#)
            && remote_diff_sql.contains(r#"FROM "default"."parq""#),
        "{remote_diff_sql}"
    );

    // 6. `--catalog` + `--token` without `--connect` is rejected.
    let token_conflict = output(
        root,
        &[
            "copy",
            "other.csv",
            "t_out",
            "--catalog",
            "wh",
            "--token",
            "secret",
        ],
    );
    let token_err = String::from_utf8_lossy(&token_conflict.stderr);
    assert!(
        !token_conflict.status.success() && token_err.contains("require --connect"),
        "{token_err}"
    );

    // 7. Mixed CSV/TSV Hive partitions do not emit duplicate root relation entries.
    fs::create_dir_all(root.join("mixed_hive/k=1")).unwrap();
    fs::create_dir_all(root.join("mixed_hive/k=2")).unwrap();
    fs::write(root.join("mixed_hive/k=1/a.csv"), "id\n1\n").unwrap();
    fs::write(root.join("mixed_hive/k=2/b.tsv"), "id\n2\n").unwrap();
    let mixed_json = run(root, &["inspect", "mixed_hive", "--format", "json"]);
    let mixed: Value = serde_json::from_str(&mixed_json).unwrap();
    let names: Vec<&str> = mixed["relations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert_eq!(names.len(), 2, "{mixed_json}");
    assert!(names.iter().any(|n| n.ends_with("a.csv")), "{names:?}");
    assert!(names.iter().any(|n| n.ends_with("b.tsv")), "{names:?}");

    // 8. Non-regular `metadata/version-hint.text` (FIFO) is rejected immediately without blocking.
    #[cfg(unix)]
    {
        fs::create_dir_all(root.join("fifo_ice/metadata")).unwrap();
        let hint_fifo = root.join("fifo_ice/metadata/version-hint.text");
        let status = Command::new("mkfifo").arg(&hint_fifo).status().unwrap();
        assert!(status.success(), "mkfifo failed");
        for args in [
            &["inspect", "fifo_ice", "--show-sql"][..],
            &["copy", "fifo_ice", "fifo_out.csv", "--show-sql"][..],
        ] {
            let out = output(root, args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && stderr.contains("not a regular file"),
                "{args:?}: {stderr}"
            );
        }
    }
}

#[test]
fn issue_1226_cas_hive_text_purge_partition_encapsulation_and_directory_parq_tables() {
    let home = CliFixture::new();
    let root = home.0.as_path();

    // 1. External PathOnlyHive CSV & JSONL registered in CAS catalog preserve existing Hive
    // partition values on INSERT INTO (zero NULL corruption).
    fs::create_dir_all(root.join("wh/ext_csv/dt=2026-01-01")).unwrap();
    fs::write(
        root.join("wh/ext_csv/dt=2026-01-01/part-00000.csv"),
        "id,name\n1,alice\n",
    )
    .unwrap();
    fs::create_dir_all(root.join("wh/ext_jsonl/dt=2026-01-01")).unwrap();
    fs::write(
        root.join("wh/ext_jsonl/dt=2026-01-01/part-00000.jsonl"),
        "{\"id\":1,\"name\":\"alice\"}\n",
    )
    .unwrap();
    let wh_uri = root.join("wh").to_string_lossy().replace('\\', "/");
    fs::write(
        root.join("cas.toml"),
        format!(
            "version = 1\n[catalogs.lake]\ntype = \"cas\"\nuri = \"{wh_uri}\"\nread_only = false\n"
        ),
    )
    .unwrap();

    let csv_loc = root.join("wh/ext_csv").to_string_lossy().replace('\\', "/");
    let jsonl_loc = root
        .join("wh/ext_jsonl")
        .to_string_lossy()
        .replace('\\', "/");
    run(
        root,
        &[
            "-w",
            "cas.toml",
            &format!(
                "CREATE SCHEMA lake.s; \
                 REGISTER TABLE lake.s.t_csv USING csv LOCATION '{csv_loc}'; \
                 INSERT INTO lake.s.t_csv VALUES (2, 'bob', DATE '2026-01-02');"
            ),
        ],
    );
    let rows_csv = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "SELECT id, name, CAST(dt AS VARCHAR) AS dt FROM lake.s.t_csv ORDER BY id;",
        ],
    );
    assert_eq!(
        rows_csv.replace("\r\n", "\n"),
        "id,name,dt\n1,alice,2026-01-01\n2,bob,2026-01-02\n"
    );

    run(
        root,
        &[
            "-w",
            "cas.toml",
            &format!(
                "REGISTER TABLE lake.s.t_jsonl USING jsonl LOCATION '{jsonl_loc}'; \
                 INSERT INTO lake.s.t_jsonl VALUES (2, 'bob', DATE '2026-01-02');"
            ),
        ],
    );
    let rows_jsonl = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "SELECT id, name, CAST(dt AS VARCHAR) AS dt FROM lake.s.t_jsonl ORDER BY id;",
        ],
    );
    assert_eq!(
        rows_jsonl.replace("\r\n", "\n"),
        "id,name,dt\n1,alice,2026-01-01\n2,bob,2026-01-02\n"
    );

    // 2. CAS generic `goose.partition_columns` is hidden from `system.table_properties`, protected
    // from `ALTER TABLE ... SET/UNSET PROPERTIES`, and `DROP TABLE ... PURGE` fails closed when a
    // foreign `_delta_log/` control directory is present.
    run(
        root,
        &[
            "-w",
            "cas.toml",
            "CREATE TABLE lake.s.p (id INT, region VARCHAR) USING parquet PARTITION BY (region) WITH ('team' = 'storage'); \
             INSERT INTO lake.s.p VALUES (1, 'us');",
        ],
    );
    let props_out = run(
        root,
        &[
            "-w",
            "cas.toml",
            "--format",
            "csv",
            "SELECT key, value FROM system.table_properties \
             WHERE catalog_name = 'lake' AND schema_name = 's' AND table_name = 'p' \
             ORDER BY key;",
        ],
    );
    assert_eq!(props_out.replace("\r\n", "\n"), "key,value\nteam,storage\n");

    for bad_sql in [
        "ALTER TABLE lake.s.p SET PROPERTIES ('goose.partition_columns' = '[\"id\"]');",
        "ALTER TABLE lake.s.p SET PROPERTIES ('goose.partition_columns' = '[\"region\"]');",
        "ALTER TABLE lake.s.p UNSET PROPERTIES IF EXISTS ('goose.partition_columns');",
    ] {
        let out = output(root, &["-w", "cas.toml", bad_sql]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("reserved catalog property"),
            "{bad_sql}: {stderr}"
        );
    }

    let p_dir = fs::read_dir(root.join("wh/s"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("p-"))
        })
        .unwrap();
    let foreign_delta = p_dir.join("_delta_log/00000.json");
    fs::create_dir_all(foreign_delta.parent().unwrap()).unwrap();
    fs::write(&foreign_delta, "{}").unwrap();

    let refused = output(root, &["-w", "cas.toml", "DROP TABLE lake.s.p PURGE;"]);
    assert!(
        !refused.status.success() && foreign_delta.exists(),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    fs::remove_dir_all(p_dir.join("_delta_log")).unwrap();
    run(root, &["-w", "cas.toml", "DROP TABLE lake.s.p PURGE;"]);
    assert!(!p_dir.exists());

    // 3. Standalone partitioned CSV/JSONL `CREATE TABLE ... LOCATION '<dir>' AS ...; DROP TABLE ...
    //    PURGE;`
    // removes the dataset directory cleanly, and schema-only partitioned Parquet under `--catalog
    // <dir>` preserves `PARTITION BY` across separate CLI invocations.
    for fmt in ["csv", "jsonl"] {
        let dir_path = root.join(format!("standalone_{fmt}"));
        let dir_str = dir_path.to_string_lossy().replace('\\', "/");
        run(
            root,
            &[
                "--no-workspace",
                &format!(
                    "CREATE TABLE t_{fmt} USING {fmt} PARTITION BY (v) LOCATION '{dir_str}' \
                     AS SELECT 1 AS id, 'a' AS v; \
                     DROP TABLE t_{fmt} PURGE;"
                ),
            ],
        );
        assert!(!dir_path.exists(), "{fmt} directory still exists");
    }

    let dir_cat = root.join("dir_cat");
    fs::create_dir_all(&dir_cat).unwrap();
    let dir_cat_str = dir_cat.to_string_lossy().replace('\\', "/");
    run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "CREATE TABLE empty_part (id INT, region VARCHAR) USING parquet PARTITION BY (region);",
        ],
    );
    run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "INSERT INTO empty_part VALUES (10, 'apac');",
        ],
    );
    let part_after = run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "--format",
            "csv",
            "SELECT id, region FROM empty_part;",
        ],
    );
    assert_eq!(part_after.replace("\r\n", "\n"), "id,region\n10,apac\n");
    assert!(dir_cat.join("empty_part/region=apac").is_dir());

    // 4. `.parq` and `.pq` single-file COPY inference and `SHOW TABLES` + `SELECT` on directory
    //    catalogs.
    let a_parq = dir_cat
        .join("alpha.parq")
        .to_string_lossy()
        .replace('\\', "/");
    let b_pq = dir_cat.join("beta.pq").to_string_lossy().replace('\\', "/");
    fs::write(dir_cat.join("config.json"), "{\"ignore\":true}").unwrap();
    run(
        root,
        &[
            "--no-workspace",
            &format!(
                "COPY (SELECT 11 AS id) TO '{a_parq}'; \
                 COPY (SELECT 22 AS id) TO '{b_pq}';"
            ),
        ],
    );
    assert!(dir_cat.join("alpha.parq").is_file());
    assert!(dir_cat.join("beta.pq").is_file());

    let shown = run(
        root,
        &["--catalog", &dir_cat_str, "--format", "csv", "SHOW TABLES;"],
    );
    assert!(shown.contains("alpha,"), "{shown}");
    assert!(shown.contains("beta,"), "{shown}");
    assert!(!shown.contains("config,"), "{shown}");

    let queried = run(
        root,
        &[
            "--catalog",
            &dir_cat_str,
            "--format",
            "csv",
            "SELECT id FROM alpha UNION ALL SELECT id FROM beta ORDER BY id;",
        ],
    );
    assert_eq!(queried.replace("\r\n", "\n"), "id\n11\n22\n");
}
