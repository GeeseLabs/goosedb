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

//! End-to-end CLI tests for UX-2: zero-SQL verbs (`inspect`+, `convert`, `diff`, `completions`),
//! piped stdin auto-sniffing (`cmd | goose`, `_`/`stdin` views), `FROM` shorthand, and bare-file /
//! bare-directory non-TTY previews.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;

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
    crate::common::clear_agent_env(&mut cmd);
    cmd
}

fn run_ok(root: &Path, args: &[&str]) -> Output {
    let out = goose(root).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?} failed ({:?}):\nstdout: {}\nstderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    out
}

fn pipe_bytes(root: &Path, args: &[&str], input: &[u8]) -> Output {
    let mut child = goose(root)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(input);
    }
    child.wait_with_output().unwrap()
}

fn parse_jsonl(bytes: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(bytes)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .collect()
}

#[test]
fn shorthand_from_bare_file_preview_and_bare_dir_inventory() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    let data = root.join("data");
    fs::create_dir(&data).unwrap();
    fs::write(data.join("items.csv"), "id,name\n1,a\n2,b\n3,c\n").unwrap();
    fs::write(data.join("tabs.tsv"), "id\tlabel\n10\talpha\n20\tbeta\n").unwrap();
    run_ok(
        root,
        &[
            "sql",
            "-c",
            "COPY (SELECT i AS id FROM generate_series(1, 55) s(i)) TO './data/many.parquet' WITH (FORMAT PARQUET)",
        ],
    );
    run_ok(
        root,
        &[
            "sql",
            "-c",
            "COPY (SELECT 77 AS id) TO './data/one.goose' WITH (FORMAT GOOSE)",
        ],
    );

    // 1. `goose "FROM data.goose"` is recognized as SQL, NOT promoted to `--catalog`.
    let from_out = run_ok(root, &["FROM './data/one.goose'", "--format", "jsonl"]);
    assert_eq!(parse_jsonl(&from_out.stdout), vec![json!({"id": 77})]);

    // 2. Bare file non-TTY previews across formats + default 40-row bound + --max-rows override.
    let default_many = run_ok(root, &["data/many.parquet", "--format", "jsonl"]);
    assert_eq!(parse_jsonl(&default_many.stdout).len(), 40);

    let limited = run_ok(
        root,
        &["data/many.parquet", "--max-rows", "5", "--format", "jsonl"],
    );
    assert_eq!(parse_jsonl(&limited.stdout).len(), 5);

    let unlimited = run_ok(
        root,
        &["data/many.parquet", "--max-rows", "0", "--format", "jsonl"],
    );
    assert_eq!(parse_jsonl(&unlimited.stdout).len(), 55);

    let tsv_preview = run_ok(root, &["data/tabs.tsv", "--format", "jsonl"]);
    assert_eq!(
        parse_jsonl(&tsv_preview.stdout),
        vec![
            json!({"id": 10, "label": "alpha"}),
            json!({"id": 20, "label": "beta"}),
        ]
    );

    // Closed stdout pipe (EPIPE) exits 0 cleanly.
    #[cfg(unix)]
    {
        let mut child = goose(root)
            .args(["data/many.parquet"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{:?}", out.status);
    }

    // Explicit `--catalog <file>` keeps its exact existing error message.
    let explicit_err = goose(root)
        .args(["--catalog", "data/one.goose"])
        .output()
        .unwrap();
    assert!(!explicit_err.status.success());
    let stderr = String::from_utf8_lossy(&explicit_err.stderr);
    assert!(
        stderr.contains("is a data file, not a directory"),
        "{stderr}"
    );

    // Bare non-existent data file reports File not found instead of a SQL syntax error.
    let missing_err = goose(root).args(["data/missing.parquet"]).output().unwrap();
    assert!(!missing_err.status.success());
    let missing_stderr = String::from_utf8_lossy(&missing_err.stderr);
    assert!(
        missing_stderr.contains("File not found") && missing_stderr.contains("missing.parquet"),
        "{missing_stderr}"
    );

    // Positional `<data_file> "<SQL>"` binds `_` and the sanitized file stem for one-liner queries.
    for query in [
        "FROM _ WHERE id <= 3 ORDER BY id",
        "FROM many WHERE id <= 3 ORDER BY id",
    ] {
        let file_sql = run_ok(root, &["data/many.parquet", query, "--format", "jsonl"]);
        assert_eq!(
            parse_jsonl(&file_sql.stdout),
            vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})],
            "{query}"
        );
    }

    // Subcommand `--help` screens include runnable Examples sections.
    for sub in ["sql", "inspect", "copy", "diff", "completions", "mcp"] {
        let help_out = run_ok(root, &[sub, "--help"]);
        let help_txt = String::from_utf8_lossy(&help_out.stdout);
        assert!(
            help_txt.contains("Examples:"),
            "missing Examples in `goose {sub} --help`: {help_txt}"
        );
    }

    // 3. Bare directory in non-TTY stdout with empty stdin prints inventory instead of hanging.
    let dir_inv = pipe_bytes(root, &["data", "--format", "jsonl"], b"");
    assert!(
        dir_inv.status.success(),
        "{}",
        String::from_utf8_lossy(&dir_inv.stderr)
    );
    let rows = parse_jsonl(&dir_inv.stdout);
    let names: Vec<&str> = rows.iter().filter_map(|r| r["name"].as_str()).collect();
    assert!(names.contains(&"items.csv"), "{rows:?}");
    assert!(names.contains(&"many.parquet"), "{rows:?}");
    assert!(names.contains(&"one.goose"), "{rows:?}");
    assert!(names.contains(&"tabs.tsv"), "{rows:?}");

    // Empty directory with empty non-TTY stdin reports the catalog SQL hint instead of hanging.
    let empty = root.join("empty_dir");
    fs::create_dir(&empty).unwrap();
    let empty_inv = pipe_bytes(root, &["empty_dir"], b"");
    assert!(!empty_inv.status.success());
    assert!(
        String::from_utf8_lossy(&empty_inv.stderr).contains("goose sql <directory>"),
        "{}",
        String::from_utf8_lossy(&empty_inv.stderr)
    );

    // Piped SQL into a directory warehouse stays unchanged.
    let piped_sql = pipe_bytes(
        root,
        &["data", "--format", "jsonl"],
        b"SELECT COUNT(*) AS n FROM items;\n",
    );
    assert!(
        piped_sql.status.success(),
        "{}",
        String::from_utf8_lossy(&piped_sql.stderr)
    );
    assert_eq!(parse_jsonl(&piped_sql.stdout), vec![json!({"n": 3})]);
}

#[test]
fn stdin_auto_sniffing_case_a_and_case_b_across_formats() {
    let fixture = CliFixture::new();
    let root = &fixture.0;

    // Generate binary Parquet, binary .goose, and compressed text fixtures.
    run_ok(
        root,
        &[
            "sql",
            "-c",
            "COPY (SELECT 1 AS id, 'p1' AS tag UNION ALL SELECT 2, 'p2') TO './sample.parquet' WITH (FORMAT PARQUET)",
        ],
    );
    run_ok(
        root,
        &[
            "sql",
            "-c",
            "COPY (SELECT 10 AS id UNION ALL SELECT 20 AS id) TO './sample.goose' WITH (FORMAT GOOSE)",
        ],
    );
    run_ok(
        root,
        &[
            "sql",
            "--threads",
            "1",
            "-c",
            "COPY (SELECT id, kind FROM (VALUES (1, 'gz'), (2, 'gz')) t(id, kind)) TO './sample.jsonl.gz' WITH (FORMAT JSONL)",
        ],
    );
    run_ok(
        root,
        &[
            "sql",
            "--threads",
            "1",
            "-c",
            "COPY (SELECT id, kind FROM (VALUES (1, 'zst'), (2, 'zst')) t(id, kind)) TO './sample.csv.zst' WITH (FORMAT CSV)",
        ],
    );
    let parquet_bytes = fs::read(root.join("sample.parquet")).unwrap();
    let goose_bytes = fs::read(root.join("sample.goose")).unwrap();
    let gz_jsonl_bytes = fs::read(root.join("sample.jsonl.gz")).unwrap();
    let zst_csv_bytes = fs::read(root.join("sample.csv.zst")).unwrap();

    // Case A: query supplied referencing `_` or `stdin` across all formats.
    let jsonl_q = pipe_bytes(
        root,
        &[
            "SELECT id FROM _ WHERE id > 1 ORDER BY id",
            "--format",
            "jsonl",
        ],
        b"{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n",
    );
    assert!(
        jsonl_q.status.success(),
        "{}",
        String::from_utf8_lossy(&jsonl_q.stderr)
    );
    assert_eq!(
        parse_jsonl(&jsonl_q.stdout),
        vec![json!({"id": 2}), json!({"id": 3})]
    );

    let csv_q = pipe_bytes(
        root,
        &["FROM stdin WHERE v >= 20 ORDER BY v", "--format", "jsonl"],
        b"k,v\na,10\nb,20\nc,30\n",
    );
    assert!(
        csv_q.status.success(),
        "{}",
        String::from_utf8_lossy(&csv_q.stderr)
    );
    assert_eq!(
        parse_jsonl(&csv_q.stdout),
        vec![json!({"k": "b", "v": 20}), json!({"k": "c", "v": 30})]
    );

    let tsv_q = pipe_bytes(
        root,
        &["SELECT name FROM _ ORDER BY id", "--format", "jsonl"],
        b"id\tname\n1\tada\n2\tgrace\n",
    );
    assert!(
        tsv_q.status.success(),
        "{}",
        String::from_utf8_lossy(&tsv_q.stderr)
    );
    assert_eq!(
        parse_jsonl(&tsv_q.stdout),
        vec![json!({"name": "ada"}), json!({"name": "grace"})]
    );

    let pq_q = pipe_bytes(
        root,
        &["SELECT COUNT(*) AS n FROM _", "--format", "jsonl"],
        &parquet_bytes,
    );
    assert!(
        pq_q.status.success(),
        "{}",
        String::from_utf8_lossy(&pq_q.stderr)
    );
    assert_eq!(parse_jsonl(&pq_q.stdout), vec![json!({"n": 2})]);

    let goose_q = pipe_bytes(
        root,
        &["SELECT SUM(id) AS s FROM stdin", "--format", "jsonl"],
        &goose_bytes,
    );
    assert!(
        goose_q.status.success(),
        "{}",
        String::from_utf8_lossy(&goose_q.stderr)
    );
    assert_eq!(parse_jsonl(&goose_q.stdout), vec![json!({"s": 30})]);

    let gz_q = pipe_bytes(
        root,
        &["SELECT COUNT(*) AS n FROM _", "--format", "jsonl"],
        &gz_jsonl_bytes,
    );
    assert!(
        gz_q.status.success(),
        "{}",
        String::from_utf8_lossy(&gz_q.stderr)
    );
    assert_eq!(parse_jsonl(&gz_q.stdout), vec![json!({"n": 2})]);

    let zst_q = pipe_bytes(
        root,
        &["SELECT COUNT(*) AS n FROM _", "--format", "jsonl"],
        &zst_csv_bytes,
    );
    assert!(
        zst_q.status.success(),
        "{}",
        String::from_utf8_lossy(&zst_q.stderr)
    );
    assert_eq!(parse_jsonl(&zst_q.stdout), vec![json!({"n": 2})]);

    // Lazy stdin: unused binary garbage on stdin is never read when query doesn't reference
    // `_`/`stdin`.
    let unused = pipe_bytes(
        root,
        &["SELECT 42 AS answer", "--format", "jsonl"],
        b"\x00\xff\xfe\xfd garbage",
    );
    assert!(
        unused.status.success(),
        "{}",
        String::from_utf8_lossy(&unused.stderr)
    );
    assert_eq!(parse_jsonl(&unused.stdout), vec![json!({"answer": 42})]);

    // Explicit `FROM '-'` remains supported unchanged.
    let explicit_dash = pipe_bytes(
        root,
        &["SELECT id FROM '-' ORDER BY id", "--format", "jsonl"],
        b"{\"id\":9}\n",
    );
    assert!(explicit_dash.status.success());
    assert_eq!(parse_jsonl(&explicit_dash.stdout), vec![json!({"id": 9})]);

    // Case B: bare `cmd | goose` auto-sniffs data and prints preview + stderr hint (suppressed in
    // agent mode).
    let bare_jsonl = pipe_bytes(
        root,
        &["--format", "jsonl"],
        b"{\"id\":1,\"x\":\"a\"}\n{\"id\":2,\"x\":\"b\"}\n",
    );
    assert!(
        bare_jsonl.status.success(),
        "{}",
        String::from_utf8_lossy(&bare_jsonl.stderr)
    );
    assert_eq!(
        parse_jsonl(&bare_jsonl.stdout),
        vec![json!({"id": 1, "x": "a"}), json!({"id": 2, "x": "b"})]
    );
    let hint = String::from_utf8_lossy(&bare_jsonl.stderr);
    assert!(hint.contains("hint: sniffed jsonl from stdin"), "{hint}");

    let bare_agent = pipe_bytes(root, &["--agent"], b"{\"id\":1}\n");
    assert!(bare_agent.status.success());
    assert!(!String::from_utf8_lossy(&bare_agent.stderr).contains("hint: sniffed"));

    let bare_csv = pipe_bytes(root, &["--format", "jsonl"], b"a,b\n1,2\n3,4\n");
    assert!(bare_csv.status.success());
    assert_eq!(parse_jsonl(&bare_csv.stdout).len(), 2);
    assert!(String::from_utf8_lossy(&bare_csv.stderr).contains("hint: sniffed csv"));

    let bare_tsv = pipe_bytes(root, &["--format", "jsonl"], b"a\tb\n1\t2\n");
    assert!(bare_tsv.status.success());
    assert!(String::from_utf8_lossy(&bare_tsv.stderr).contains("hint: sniffed tsv"));

    let bare_pq = pipe_bytes(root, &["--format", "jsonl"], &parquet_bytes);
    assert!(
        bare_pq.status.success(),
        "{}",
        String::from_utf8_lossy(&bare_pq.stderr)
    );
    assert_eq!(parse_jsonl(&bare_pq.stdout).len(), 2);
    assert!(String::from_utf8_lossy(&bare_pq.stderr).contains("hint: sniffed parquet"));

    let bare_goose = pipe_bytes(root, &["--format", "jsonl"], &goose_bytes);
    assert!(
        bare_goose.status.success(),
        "{}",
        String::from_utf8_lossy(&bare_goose.stderr)
    );
    assert_eq!(parse_jsonl(&bare_goose.stdout).len(), 2);
    assert!(String::from_utf8_lossy(&bare_goose.stderr).contains("hint: sniffed goose"));

    let bare_gz = pipe_bytes(root, &["--format", "jsonl"], &gz_jsonl_bytes);
    assert!(
        bare_gz.status.success(),
        "{}",
        String::from_utf8_lossy(&bare_gz.stderr)
    );
    assert_eq!(parse_jsonl(&bare_gz.stdout).len(), 2);

    // Case B SQL preservation: valid SQL runs as SQL, and SQL typos still report SQL syntax errors.
    let bare_sql = pipe_bytes(root, &["--format", "jsonl"], b"SELECT 99 AS ok;\n");
    assert!(bare_sql.status.success());
    assert_eq!(parse_jsonl(&bare_sql.stdout), vec![json!({"ok": 99})]);
    assert!(!String::from_utf8_lossy(&bare_sql.stderr).contains("hint: sniffed"));

    let typo = pipe_bytes(root, &[], b"SELEC 1\n");
    assert!(
        !typo.status.success(),
        "SQL typo must fail instead of sniffing as CSV"
    );

    let binary_garbage = pipe_bytes(root, &[], b"\x89PNG\r\n\x1a\n\x00\x00");
    assert!(!binary_garbage.status.success());
    assert!(
        String::from_utf8_lossy(&binary_garbage.stderr).contains("not a recognized"),
        "{}",
        String::from_utf8_lossy(&binary_garbage.stderr)
    );

    // Compressed SQL on bare stdin is rejected cleanly rather than silently truncated.
    const GZIP_SQL: &[u8] = &[
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff, 0x0b, 0x76, 0xf5, 0x71, 0x75,
        0x0e, 0x51, 0x30, 0xb4, 0xe6, 0x02, 0x00, 0x7f, 0xa9, 0x0e, 0x50, 0x0a, 0x00, 0x00, 0x00,
    ];
    let gz_sql = pipe_bytes(root, &[], GZIP_SQL);
    assert!(!gz_sql.status.success());
    assert!(
        String::from_utf8_lossy(&gz_sql.stderr).contains("Compressed stdin is only supported"),
        "{}",
        String::from_utf8_lossy(&gz_sql.stderr)
    );

    // `-f -` always forces SQL even on CSV-looking content.
    let dash_f = pipe_bytes(root, &["-f", "-"], b"a,b\n1,2\n");
    assert!(!dash_f.status.success(), "-f - must parse stdin as SQL");

    // Bare empty stdin exits 0 cleanly, while queries not referencing `_`/`stdin` also succeed
    // cleanly when stdin is `/dev/null` or closed EOF (CI / cron / subprocess safety).
    let empty_stdin = pipe_bytes(root, &[], b"");
    assert!(empty_stdin.status.success());
    assert!(empty_stdin.stdout.is_empty());

    let closed_non_stdin_sql = pipe_bytes(root, &["SELECT 1 AS ok", "--format", "jsonl"], b"");
    assert!(
        closed_non_stdin_sql.status.success(),
        "{}",
        String::from_utf8_lossy(&closed_non_stdin_sql.stderr)
    );
    assert_eq!(
        parse_jsonl(&closed_non_stdin_sql.stdout),
        vec![json!({"ok": 1})]
    );

    #[cfg(unix)]
    {
        let dev_null = fs::File::open("/dev/null").unwrap();
        let null_out = goose(root)
            .args(["SELECT 1 AS ok", "--format", "jsonl"])
            .stdin(Stdio::from(dev_null))
            .output()
            .unwrap();
        assert!(
            null_out.status.success(),
            "{}",
            String::from_utf8_lossy(&null_out.stderr)
        );
        assert_eq!(parse_jsonl(&null_out.stdout), vec![json!({"ok": 1})]);
    }

    // CTEs and real warehouse tables named `_` or `stdin` still succeed when stdin is empty.
    let cte_empty = pipe_bytes(
        root,
        &[
            "WITH _ AS (SELECT 7 AS v) SELECT v FROM _",
            "--format",
            "jsonl",
        ],
        b"",
    );
    assert!(
        cte_empty.status.success(),
        "{}",
        String::from_utf8_lossy(&cte_empty.stderr)
    );
    assert_eq!(parse_jsonl(&cte_empty.stdout), vec![json!({"v": 7})]);

    let wh_stdin = root.join("wh_stdin");
    fs::create_dir(&wh_stdin).unwrap();
    run_ok(
        root,
        &[
            "sql",
            "--catalog",
            wh_stdin.to_str().unwrap(),
            "-c",
            "CREATE TABLE stdin AS SELECT 19 AS k",
        ],
    );
    let wh_empty = pipe_bytes(
        root,
        &[
            "--catalog",
            wh_stdin.to_str().unwrap(),
            "SELECT k FROM stdin",
            "--format",
            "jsonl",
        ],
        b"",
    );
    assert!(
        wh_empty.status.success(),
        "{}",
        String::from_utf8_lossy(&wh_empty.stderr)
    );
    assert_eq!(parse_jsonl(&wh_empty.stdout), vec![json!({"k": 19})]);

    // Unrelated missing table with empty stdin still reports the missing table name accurately.
    let unrelated_missing = pipe_bytes(root, &["SELECT * FROM no_such_tbl JOIN _ ON true"], b"");
    assert!(!unrelated_missing.status.success());
    assert!(
        String::from_utf8_lossy(&unrelated_missing.stderr)
            .contains("Table 'no_such_tbl' not found"),
        "{}",
        String::from_utf8_lossy(&unrelated_missing.stderr)
    );

    // Empty / whitespace-only piped stdin when `_` or `stdin` IS referenced (plus `inspect -`
    // and `copy - ...`) emits a clear empty-stdin message and hint in human and JSON modes.
    const EXPECTED_HINT: &str = "Ensure the upstream command writes header or rows to stdout, or pass an explicit file or table.";
    for (args, input, expected_msg) in [
        (
            &["SELECT * FROM _"][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for '_'",
        ),
        (
            &["SELECT * FROM stdin"][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for 'stdin'",
        ),
        (
            &["--input-format", "csv", "SELECT * FROM _"][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for '_'",
        ),
        (
            &["SELECT * FROM _"][..],
            &b"  \n\t\n"[..],
            "Piped stdin is empty (whitespace only, 5 bytes); cannot infer schema for '_'",
        ),
        (
            &["inspect", "-"][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for 'stdin'",
        ),
        (
            &["copy", "-", "empty_out.parquet"][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for 'stdin'",
        ),
        (
            &[
                "copy",
                "-",
                "empty_tbl",
                "--catalog",
                wh_stdin.to_str().unwrap(),
            ][..],
            &b""[..],
            "Piped stdin is empty (0 bytes); cannot infer schema for 'stdin'",
        ),
    ] {
        let out = pipe_bytes(root, args, input);
        assert!(!out.status.success(), "{args:?} unexpectedly succeeded");
        let err_txt = String::from_utf8_lossy(&out.stderr);
        assert!(
            err_txt.contains(expected_msg)
                && err_txt.contains(EXPECTED_HINT)
                && !err_txt.contains("SHOW TABLES"),
            "{args:?} stderr:\n{err_txt}"
        );
    }

    let agent_empty = pipe_bytes(root, &["--agent", "SELECT * FROM _"], b"");
    assert!(!agent_empty.status.success());
    let agent_err: Value = serde_json::from_slice(&agent_empty.stderr).unwrap();
    assert_eq!(
        agent_err["error"]["message"],
        "Piped stdin is empty (0 bytes); cannot infer schema for '_'"
    );
    assert_eq!(agent_err["error"]["hint"], EXPECTED_HINT);
    assert_eq!(agent_err["error"]["line"], 1);
    assert_eq!(agent_err["error"]["column"], 15);

    // Explicit --input-format sql combined with a SQL argument fails cleanly.
    let conflict = pipe_bytes(root, &["--input-format", "sql", "-c", "SELECT 1"], b"1,2\n");
    assert!(!conflict.status.success());

    // Tight --memory-limit rejects oversized piped stdin cleanly instead of buffering unboundedly.
    let big_payload = format!("id,v\n{}", "1,xxxxxxxxxx\n".repeat(400));
    let over_limit = pipe_bytes(
        root,
        &["--memory-limit", "1KiB", "SELECT COUNT(*) FROM _"],
        big_payload.as_bytes(),
    );
    assert!(!over_limit.status.success());
    assert!(
        String::from_utf8_lossy(&over_limit.stderr).contains("input limit"),
        "{}",
        String::from_utf8_lossy(&over_limit.stderr)
    );

    // Auto-discovered untrusted Goosefile refuses piped stdin data.
    let untrusted = root.join("untrusted_proj");
    fs::create_dir(&untrusted).unwrap();
    fs::write(untrusted.join("Goosefile.toml"), "version = 1\n").unwrap();
    let denied = pipe_bytes(&untrusted, &["SELECT * FROM _"], b"{\"id\":1}\n");
    assert!(!denied.status.success());
    assert!(
        String::from_utf8_lossy(&denied.stderr).contains("Untrusted"),
        "{}",
        String::from_utf8_lossy(&denied.stderr)
    );
}

#[test]
fn copy_delimited_round_trip_preserves_text_and_quoted_names() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    let src = "o'reilly.jsonl";
    let values = json!(["NULL", "nUlL", "", null, "a\tb\\c", "a\r\nb", "a\",b"]);
    let mut input = Vec::new();
    for (i, value) in values.as_array().unwrap().iter().enumerate() {
        writeln!(input, "{}", json!({"select": i, "a\"b": value})).unwrap();
    }
    fs::write(root.join(src), input).unwrap();
    for fmt in ["csv", "tsv"] {
        let path = format!("out's.{fmt}");
        run_ok(root, &["copy", src, &path]);
        let out = run_ok(root, &["copy", src, "-", "--to-format", fmt]);
        assert_eq!(out.stdout, fs::read(root.join(&path)).unwrap());
        let preview = run_ok(root, &[&path, "--format", "jsonl"]);
        assert_eq!(
            parse_jsonl(&preview.stdout),
            parse_jsonl(&fs::read(root.join(src)).unwrap())
        );
        run_ok(root, &["diff", src, &path, "--key", "select"]);
    }
    let sql = run_ok(
        root,
        &[
            "copy",
            r#"db."a.b".select"#,
            r#"db.ns."a""b""#,
            "--show-sql",
        ],
    );
    assert_eq!(
        String::from_utf8(sql.stdout).unwrap().trim(),
        r#"CREATE TABLE "db"."ns"."a""b" AS SELECT * FROM "db"."a.b"."select";"#
    );
}

#[test]
fn inspect_centers_bigints_before_float_conversion() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    let path = "big'int.csv";
    fs::write(root.join(path), "select,extremes\n9007199254740992,-9223372036854775808\n9007199254740993,9223372036854775807\n").unwrap();
    let out = run_ok(root, &["inspect", path, "--format", "json"]);
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    let schema = &doc["relations"][0]["schema"];
    assert_eq!(schema[0]["percentiles"]["std"], 0.5_f64.sqrt());
    assert_eq!(schema[0]["percentiles"]["avg"], 9007199254740992.0);
    assert_eq!(schema[1]["percentiles"]["avg"], -0.5);
}

#[test]
fn diff_detects_nullability_alone() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    for (path, nullable) in [("a's.goose", false), ("b.goose", true)] {
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "a\"b",
            goose_ir::DataType::Int64,
            nullable,
        )]);
        goose_io::GooseFile::write_batches(
            root.join(path),
            &schema,
            &[],
            Default::default(),
            goose_io::SinkWriteMode::Overwrite,
        )
        .unwrap();
    }
    let out = goose(root)
        .args(["diff", "a's.goose", "b.goose", "--format", "json"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        doc["schema_diff"]["nullability_changed"],
        json!([{"name":"a\"b", "left_nullable":false, "right_nullable":true}])
    );
}

#[test]
fn inspect_stdin_tsv_additive_stats_edge_scalars_and_show_sql() {
    let fixture = CliFixture::new();
    let root = &fixture.0;

    // 1. TSV file parses multiple columns via read_tsv (bug fix).
    fs::write(
        root.join("metrics.tsv"),
        "id\tgroup\tscore\tnote\tempty_col\n\
         1\ta\t10\t padded \t\n\
         2\ta\t20\tok\t\n\
         3\ta\t30\t\t\n\
         4\tb\t40\tok\t\n",
    )
    .unwrap();
    let tsv_out = run_ok(root, &["inspect", "metrics.tsv", "--format", "json"]);
    let doc: Value = serde_json::from_slice(&tsv_out.stdout).unwrap();
    assert_eq!(doc["version"], 1);
    assert_eq!(doc["row_count"], 4);
    let schema = doc["relations"][0]["schema"].as_array().unwrap();
    assert_eq!(schema.len(), 5, "{schema:?}");

    // Group column: distinct_count = 2, top_values = [{"value": "a", "count": 3}, {"value": "b",
    // "count": 1}].
    let grp = &schema[1];
    assert_eq!(grp["name"], "group");
    assert_eq!(grp["distinct_count"], 2);
    assert_eq!(
        grp["top_values"],
        json!([{"value": "a", "count": 3}, {"value": "b", "count": 1}])
    );

    // Score column: numeric percentiles.
    let score = &schema[2];
    assert_eq!(score["percentiles"]["avg"], 25.0);
    assert_eq!(score["percentiles"]["q50"], 25.0);
    assert_eq!(score["percentiles"]["q25"], 17.5);
    assert_eq!(score["percentiles"]["q75"], 32.5);
    assert!(score["percentiles"]["std"].as_f64().unwrap() > 12.0);

    // Note column: whitespace_padded diagnostic.
    let note_diag = schema[3]["diagnostics"].as_array().unwrap();
    assert!(
        note_diag.iter().any(|v| v == "whitespace_padded"),
        "{note_diag:?}"
    );

    // Empty column: all_null diagnostic.
    let empty_diag = schema[4]["diagnostics"].as_array().unwrap();
    assert!(empty_diag.iter().any(|v| v == "all_null"), "{empty_diag:?}");

    // 2. Constant + high_null_rate + extreme scalars (i64::MIN, >2^53, NaN, ±inf, ±0.0, "").
    fs::write(
        root.join("Goosefile.toml"),
        r#"[views.edges]
sql = '''
SELECT 7 AS const_col, CAST(NULL AS BIGINT) AS sparse, -9223372036854775808 AS big, CAST('NaN' AS DOUBLE) AS flt, '' AS txt
UNION ALL
SELECT 7, CAST(NULL AS BIGINT), 9007199254740993, CAST('Infinity' AS DOUBLE), ''
UNION ALL
SELECT 7, 1, 9007199254740992, -0.0, 'x'
UNION ALL
SELECT 7, CAST(NULL AS BIGINT), 0, 0.0, 'x'
'''
"#,
    )
    .unwrap();
    let edges_out = run_ok(
        root,
        &[
            "inspect",
            "edges",
            "-w",
            "Goosefile.toml",
            "--format",
            "json",
        ],
    );
    let edges: Value = serde_json::from_slice(&edges_out.stdout).unwrap();
    let e_schema = edges["relations"][0]["schema"].as_array().unwrap();
    assert!(
        e_schema[0]["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "constant")
    );
    assert!(
        e_schema[1]["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "high_null_rate")
    );
    // >2^53 integers remain distinct!
    assert_eq!(e_schema[2]["distinct_count"], 4);
    // -0.0 and +0.0 coalesce to 1 distinct value, plus NaN and Infinity = 3.
    assert_eq!(e_schema[3]["distinct_count"], 3);
    assert_eq!(e_schema[3]["percentiles"]["avg"], 0.0);
    // Empty string is NOT whitespace_padded.
    assert!(e_schema[4]["diagnostics"].as_array().unwrap().is_empty());

    // 3. Stdin inspect (`inspect -`) for text, JSONL, and Parquet (single header line in human
    //    mode).
    let stdin_text = pipe_bytes(root, &["inspect", "-"], b"id,amount\n1,42.5\n");
    assert!(
        stdin_text.status.success(),
        "{}",
        String::from_utf8_lossy(&stdin_text.stderr)
    );
    let stdin_lines: Vec<&str> = std::str::from_utf8(&stdin_text.stdout)
        .unwrap()
        .lines()
        .collect();
    assert_eq!(
        stdin_lines.first().copied(),
        Some("stdin  (1 rows)"),
        "{stdin_lines:?}"
    );
    assert!(
        stdin_lines
            .get(1)
            .is_some_and(|line| line.starts_with("  id ")),
        "expected column line directly after single header, got: {stdin_lines:?}"
    );
    assert!(
        !stdin_lines.iter().any(|line| line.starts_with("-  (")),
        "unexpected duplicate `-  (...)` header: {stdin_lines:?}"
    );

    let stdin_json = pipe_bytes(
        root,
        &["inspect", "-", "--format", "json"],
        b"{\"k\":1,\"v\":\"a\"}\n{\"k\":2,\"v\":\"a\"}\n",
    );
    assert!(
        stdin_json.status.success(),
        "{}",
        String::from_utf8_lossy(&stdin_json.stderr)
    );
    let stdin_doc: Value = serde_json::from_slice(&stdin_json.stdout).unwrap();
    assert_eq!(stdin_doc["target"], "-");
    assert_eq!(stdin_doc["row_count"], 2);
    assert_eq!(stdin_doc["relations"][0]["schema"][1]["distinct_count"], 1);

    // High cardinality (>100 distinct) omits top_values while keeping distinct_count exact.
    fs::write(
        root.join("high_card.csv"),
        format!(
            "id,long_val\n{}",
            (0..120)
                .map(|i| format!("{i},{}\n", "x".repeat(600)))
                .collect::<String>()
        ),
    )
    .unwrap();
    let hc_out = run_ok(
        root,
        &["inspect", "high_card.csv", "--agent", "--sample", "1"],
    );
    let hc: Value = serde_json::from_slice(&hc_out.stdout).unwrap();
    assert_eq!(hc["relations"][0]["schema"][0]["distinct_count"], 120);
    assert!(hc["relations"][0]["schema"][0].get("top_values").is_none());
    let long_top = &hc["relations"][0]["schema"][1]["top_values"][0]["value"];
    assert!(
        long_top
            .as_str()
            .unwrap()
            .contains("...[truncated, 600 chars]"),
        "{long_top}"
    );

    // 4. `--show-sql` preserves `--max-scan-rows` (default 100,000, explicit N, or 0 unbounded) and
    //    prints runnable GooseDB SQL.
    let show = run_ok(
        root,
        &["inspect", "metrics.tsv", "--sample", "3", "--show-sql"],
    );
    let sql = String::from_utf8(show.stdout).unwrap();
    assert!(
        sql.contains("SUMMARIZE SELECT * FROM read_tsv('metrics.tsv') LIMIT 100000;"),
        "{sql}"
    );
    assert!(
        sql.contains("FROM read_tsv('metrics.tsv') LIMIT 3;"),
        "{sql}"
    );
    let exec = run_ok(root, &["sql", "-c", &sql]);
    assert!(!exec.stdout.is_empty());

    let bounded_show = run_ok(
        root,
        &[
            "inspect",
            "metrics.tsv",
            "--max-scan-rows",
            "10",
            "--sample",
            "0",
            "--show-sql",
        ],
    );
    let bounded_sql = String::from_utf8(bounded_show.stdout).unwrap();
    assert_eq!(
        bounded_sql.trim(),
        "SUMMARIZE SELECT * FROM read_tsv('metrics.tsv') LIMIT 10;"
    );
    run_ok(root, &["sql", "-c", &bounded_sql]);

    let full_show = run_ok(
        root,
        &[
            "inspect",
            "metrics.tsv",
            "--max-scan-rows",
            "0",
            "--sample",
            "0",
            "--show-sql",
        ],
    );
    let full_sql = String::from_utf8(full_show.stdout).unwrap();
    assert_eq!(full_sql.trim(), "SUMMARIZE read_tsv('metrics.tsv');");
    run_ok(root, &["sql", "-c", &full_sql]);
}

#[test]
fn convert_round_trips_formats_filters_stdio_and_show_sql() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    fs::write(
        root.join("raw.csv"),
        "id,name,amount\n1,alice,10\n2,bob,25\n3,carol,5\n4,dave,40\n",
    )
    .unwrap();

    // CSV -> Parquet with --where, --limit, --compression.
    run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "out.parquet",
            "--where",
            "amount >= 10",
            "--limit",
            "2",
            "--compression",
            "zstd",
        ],
    );
    // Refuses overwrite without --overwrite, succeeds with --overwrite.
    let no_ow = goose(root)
        .args(["copy", "raw.csv", "out.parquet"])
        .output()
        .unwrap();
    assert!(!no_ow.status.success());
    assert!(
        String::from_utf8_lossy(&no_ow.stderr).contains("--overwrite"),
        "{}",
        String::from_utf8_lossy(&no_ow.stderr)
    );
    run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "out.parquet",
            "--where",
            "amount >= 10",
            "--overwrite",
        ],
    );

    // Parquet -> Goose -> JSONL -> TSV -> JSON -> CSV chain (all real single files!).
    run_ok(root, &["copy", "out.parquet", "out.goose"]);
    run_ok(root, &["copy", "out.goose", "out.jsonl"]);
    run_ok(root, &["copy", "out.jsonl", "out.tsv"]);
    assert!(root.join("out.tsv").is_file());
    run_ok(root, &["copy", "out.tsv", "out.json"]);
    assert!(root.join("out.json").is_file());
    run_ok(root, &["copy", "out.json", "roundtrip.csv"]);

    // Compressed `.csv.gz` and `.jsonl.zst` outputs work via unified `goose copy`.
    run_ok(root, &["copy", "out.parquet", "out.csv.gz"]);
    assert!(root.join("out.csv.gz").is_file());
    run_ok(root, &["copy", "out.csv.gz", "out.jsonl.zst"]);
    assert!(root.join("out.jsonl.zst").is_file());
    let zst_check = run_ok(
        root,
        &[
            "SELECT COUNT(*) AS n FROM 'out.jsonl.zst'",
            "--format",
            "jsonl",
        ],
    );
    assert_eq!(parse_jsonl(&zst_check.stdout), vec![json!({"n": 3})]);

    let tsv_raw = fs::read_to_string(root.join("out.tsv")).unwrap();
    assert!(tsv_raw.lines().next().unwrap().contains('\t'), "{tsv_raw}");

    let check = run_ok(
        root,
        &[
            "SELECT COUNT(*) AS n, SUM(amount) AS s FROM 'roundtrip.csv'",
            "--format",
            "jsonl",
        ],
    );
    assert_eq!(parse_jsonl(&check.stdout), vec![json!({"n": 3, "s": 75})]);

    // Stdin -> stdout JSONL, JSON array, TSV, Parquet, Goose.
    let pipe_jsonl = pipe_bytes(
        root,
        &[
            "copy",
            "-",
            "-",
            "--to-format",
            "jsonl",
            "--where",
            "id = 2",
        ],
        b"id,name\n1,a\n2,b\n",
    );
    assert!(
        pipe_jsonl.status.success(),
        "{}",
        String::from_utf8_lossy(&pipe_jsonl.stderr)
    );
    assert_eq!(
        parse_jsonl(&pipe_jsonl.stdout),
        vec![json!({"id": 2, "name": "b"})]
    );

    let pipe_json = pipe_bytes(
        root,
        &["copy", "-", "-", "--to-format", "json"],
        b"id\n1\n2\n",
    );
    assert!(pipe_json.status.success());
    let arr: Value = serde_json::from_slice(&pipe_json.stdout).unwrap();
    assert_eq!(arr, json!([{"id": 1}, {"id": 2}]));

    let stdout_pq = run_ok(root, &["copy", "raw.csv", "-", "--to-format", "parquet"]);
    assert!(stdout_pq.stdout.starts_with(b"PAR1"));

    let stdout_goose = run_ok(root, &["copy", "raw.csv", "-", "--to-format", "goose"]);
    assert!(stdout_goose.stdout.starts_with(b"GOOSEDB1"));

    // Missing --to-format for stdout fails cleanly.
    assert!(
        !goose(root)
            .args(["copy", "raw.csv", "-"])
            .output()
            .unwrap()
            .status
            .success()
    );

    // Custom --delimiter ';' and --no-header round-trip, and semicolon CSV -> TSV always writes
    // tabs.
    fs::write(root.join("semi.csv"), "1;alpha\n2;beta\n").unwrap();
    run_ok(
        root,
        &[
            "copy",
            "semi.csv",
            "semi_out.csv",
            "--delimiter",
            ";",
            "--no-header",
        ],
    );
    let semi_out = fs::read_to_string(root.join("semi_out.csv")).unwrap();
    assert_eq!(semi_out, "1;alpha\n2;beta\n");

    run_ok(
        root,
        &[
            "copy",
            "semi.csv",
            "semi_to_tsv.tsv",
            "--delimiter",
            ";",
            "--no-header",
        ],
    );
    assert_eq!(
        fs::read_to_string(root.join("semi_to_tsv.tsv")).unwrap(),
        "1\talpha\n2\tbeta\n"
    );
    let show_semi_tsv = run_ok(
        root,
        &[
            "copy",
            "semi.csv",
            "semi_to_tsv.tsv",
            "--delimiter",
            ";",
            "--no-header",
            "--show-sql",
        ],
    );
    let show_semi_sql = String::from_utf8(show_semi_tsv.stdout).unwrap();
    assert!(
        show_semi_sql.contains("COPY (SELECT * FROM ")
            && show_semi_sql.contains("delimiter = ';'")
            && show_semi_sql.contains("DELIMITER '\\t'"),
        "{show_semi_sql}"
    );
    let show_tbl_out = run_ok(
        root,
        &[
            "copy",
            "orders",
            "orders_copy",
            "--where",
            "amount > 10",
            "--limit",
            "5",
            "--show-sql",
        ],
    );
    let show_tbl_sql = String::from_utf8(show_tbl_out.stdout).unwrap();
    assert_eq!(
        show_tbl_sql.trim(),
        "CREATE TABLE \"orders_copy\" AS SELECT * FROM \"orders\" WHERE (\namount > 10\n) LIMIT 5;",
    );

    // `--show-sql` prints runnable COPY SQL and exits 0.
    let show_tsv = run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "shown.tsv",
            "--where",
            "amount > 10",
            "--overwrite",
            "--show-sql",
        ],
    );
    let tsv_sql = String::from_utf8(show_tsv.stdout).unwrap();
    assert!(
        tsv_sql.contains("FORMAT CSV, DELIMITER '\\t', OVERWRITE true"),
        "{tsv_sql}"
    );

    let show_pq = run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "shown.parquet",
            "--where",
            "amount > 10",
            "--overwrite",
            "--show-sql",
        ],
    );
    let pq_sql = String::from_utf8(show_pq.stdout).unwrap();
    run_ok(root, &["sql", "-c", &pq_sql]);
    assert!(root.join("shown.parquet").is_file());

    // Without `--overwrite`, file and remote COPY SQL emit `OVERWRITE false` explicitly.
    let show_remote_no_overwrite = run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "s3://bucket/existing.parquet",
            "--show-sql",
        ],
    );
    let remote_no_ow_sql = String::from_utf8(show_remote_no_overwrite.stdout).unwrap();
    assert!(
        remote_no_ow_sql.contains("FORMAT PARQUET, OVERWRITE false"),
        "{remote_no_ow_sql}"
    );

    // Remote `.json` array output and `--show-sql` for `.json` file targets fail with a `.jsonl`
    // hint, while local `.json` copy still writes a valid JSON array.
    for bad_json_args in [
        &["copy", "raw.csv", "s3://bucket/out.json"][..],
        &["copy", "raw.csv", "s3://bucket/out.json", "--show-sql"][..],
        &["copy", "raw.csv", "local_preview.json", "--show-sql"][..],
    ] {
        let err = goose(root).args(bad_json_args).output().unwrap();
        assert!(!err.status.success(), "{bad_json_args:?} should fail");
        let stderr = String::from_utf8_lossy(&err.stderr);
        assert!(
            stderr.contains(".jsonl") && stderr.contains("jsonl"),
            "{bad_json_args:?}: {stderr}"
        );
    }
    run_ok(root, &["copy", "raw.csv", "local_array.json"]);
    let arr: Value =
        serde_json::from_slice(&fs::read(root.join("local_array.json")).unwrap()).unwrap();
    assert_eq!(arr.as_array().unwrap().len(), 4);

    // `.pq` extension works symmetrically across copy, inspect, diff, shorthand preview, and
    // directory inventory.
    let pq_dir = root.join("pq_dir");
    fs::create_dir(&pq_dir).unwrap();
    let pq_file = pq_dir.join("sales.pq");
    run_ok(root, &["copy", "raw.csv", pq_file.to_str().unwrap()]);
    let pq_insp: Value = serde_json::from_slice(
        &run_ok(
            root,
            &["inspect", pq_file.to_str().unwrap(), "--format", "json"],
        )
        .stdout,
    )
    .unwrap();
    assert_eq!(pq_insp["row_count"], 4);
    let pq_diff = goose(root)
        .args([
            "diff",
            pq_file.to_str().unwrap(),
            pq_file.to_str().unwrap(),
            "--key",
            "id",
        ])
        .output()
        .unwrap();
    assert_eq!(pq_diff.status.code(), Some(0));
    let pq_preview = run_ok(root, &[pq_file.to_str().unwrap(), "--format", "jsonl"]);
    assert_eq!(parse_jsonl(&pq_preview.stdout).len(), 4);
    let pq_inv = run_ok(root, &[pq_dir.to_str().unwrap(), "--format", "jsonl"]);
    let pq_inv_rows = parse_jsonl(&pq_inv.stdout);
    assert_eq!(pq_inv_rows.len(), 1);
    assert_eq!(pq_inv_rows[0]["name"], "sales.pq");
    for query in [
        format!(
            "SELECT COUNT(*) AS n FROM '{}'",
            pq_file.to_str().unwrap().replace('\'', "''")
        ),
        format!(
            "SELECT COUNT(*) AS n FROM '{}'",
            pq_dir.to_str().unwrap().replace('\'', "''")
        ),
        format!(
            "SELECT COUNT(*) AS n FROM read_parquet('{}')",
            pq_dir.to_str().unwrap().replace('\'', "''")
        ),
    ] {
        let out = run_ok(root, &["sql", "-c", &query, "--format", "jsonl"]);
        assert_eq!(parse_jsonl(&out.stdout), vec![json!({"n": 4})], "{query}");
    }

    // Local table <-> file and table <-> table copy via unified `goose copy`.
    let wh = root.join("wh");
    fs::create_dir(&wh).unwrap();
    let wh_str = wh.to_str().unwrap();
    run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "orders",
            "--catalog",
            wh_str,
            "--where",
            "amount >= 10",
            "--limit",
            "2",
        ],
    );
    run_ok(root, &["copy", "orders", "orders_dup", "--catalog", wh_str]);
    run_ok(
        root,
        &[
            "copy",
            "orders_dup",
            "from_tbl.parquet",
            "--catalog",
            wh_str,
        ],
    );
    let tbl_rows = run_ok(
        root,
        &[
            "SELECT COUNT(*) AS n FROM 'from_tbl.parquet'",
            "--format",
            "jsonl",
        ],
    );
    assert_eq!(parse_jsonl(&tbl_rows.stdout), vec![json!({"n": 2})]);

    // `--append` with `--where` and `--limit` preserves filters instead of appending all rows.
    run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "orders",
            "--catalog",
            wh_str,
            "--append",
            "--where",
            "amount >= 25",
            "--limit",
            "1",
        ],
    );
    let appended_rows = run_ok(
        root,
        &[
            "sql",
            "--catalog",
            wh_str,
            "--format",
            "jsonl",
            "-c",
            "SELECT COUNT(*) AS n FROM orders",
        ],
    );
    assert_eq!(parse_jsonl(&appended_rows.stdout), vec![json!({"n": 3})]);

    // Stdin (`-`) to local table with `--delimiter` and `--no-header` preserves CSV options.
    let stdin_tbl = pipe_bytes(
        root,
        &[
            "copy",
            "-",
            "semi_tbl",
            "--from-format",
            "csv",
            "--delimiter",
            ";",
            "--no-header",
            "--catalog",
            wh_str,
        ],
        b"10;alpha\n20;beta\n",
    );
    assert!(
        stdin_tbl.status.success(),
        "{}",
        String::from_utf8_lossy(&stdin_tbl.stderr)
    );
    let semi_tbl_rows = run_ok(
        root,
        &[
            "sql",
            "--catalog",
            wh_str,
            "--format",
            "jsonl",
            "-c",
            "SELECT COUNT(*) AS n FROM semi_tbl",
        ],
    );
    assert_eq!(parse_jsonl(&semi_tbl_rows.stdout), vec![json!({"n": 2})]);

    // Dotted nonexistent file with `--from-format` reports missing file cleanly.
    let missing_dot = goose(root)
        .args([
            "copy",
            "missing.dat",
            "orders",
            "--from-format",
            "csv",
            "--catalog",
            wh_str,
        ])
        .output()
        .unwrap();
    assert!(!missing_dot.status.success());
    assert!(
        String::from_utf8_lossy(&missing_dot.stderr).contains("does not exist"),
        "{}",
        String::from_utf8_lossy(&missing_dot.stderr)
    );

    // Ambient `GOOSE_CONNECT` does not hijack local file-to-file copy.
    let ambient = goose(root)
        .env("GOOSE_CONNECT", "http://127.0.0.1:1")
        .args(["copy", "raw.csv", "ambient_local.parquet"])
        .output()
        .unwrap();
    assert!(
        ambient.status.success(),
        "{}",
        String::from_utf8_lossy(&ambient.stderr)
    );
    assert!(root.join("ambient_local.parquet").is_file());

    // Remote table -> local file and local file -> remote table with `--where` / `--limit`.
    let (_server, endpoint) = crate::common::start_server(goose(root), &[wh_str]);

    // `[execution].stage_execution_mode` propagates on remote jobs via `POST /api/v1/jobs`.
    let stage_cfg = root.join("stage_mode.toml");
    fs::write(
        &stage_cfg,
        "[execution]\nstage_execution_mode = \"batch\"\n",
    )
    .unwrap();
    let detached_out = run_ok(
        root,
        &[
            "sql",
            "--config",
            stage_cfg.to_str().unwrap(),
            "-C",
            &endpoint,
            "--detach",
            "--format",
            "json",
            "-c",
            "SELECT 1 AS ok",
        ],
    );
    let detached_doc: Value = serde_json::from_slice(&detached_out.stdout).unwrap();
    let detached_id = detached_doc["job_id"].as_str().unwrap();
    let waited = run_ok(root, &["job", "-C", &endpoint, "wait", detached_id]);
    let waited_doc: Value = serde_json::from_slice(&waited.stdout).unwrap();
    assert_eq!(waited_doc["stage_execution_mode"], "batch");
    run_ok(
        root,
        &[
            "copy",
            "sample.tpch.region",
            "remote_regions.parquet",
            "-C",
            &endpoint,
            "--limit",
            "3",
        ],
    );
    let remote_rows = run_ok(
        root,
        &[
            "SELECT COUNT(*) AS n FROM 'remote_regions.parquet'",
            "--format",
            "jsonl",
        ],
    );
    assert_eq!(parse_jsonl(&remote_rows.stdout), vec![json!({"n": 3})]);

    // Verify `goose copy -C` records canonical `SELECT * FROM ...` SQL in `JobRecord.sql`.
    let jobs_out = run_ok(root, &["job", "-C", &endpoint, "ls", "--format", "json"]);
    let jobs_doc: Value = serde_json::from_slice(&jobs_out.stdout).unwrap();
    let copy_job = jobs_doc["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|j| {
            j["sql"]
                .as_str()
                .is_some_and(|s| s.contains("\"sample\".\"tpch\".\"region\""))
        })
        .expect("expected remote copy job in job ls");
    assert_eq!(
        copy_job["sql"].as_str(),
        Some("SELECT * FROM \"sample\".\"tpch\".\"region\" LIMIT 3"),
    );

    run_ok(
        root,
        &[
            "copy",
            "raw.csv",
            "remote_filtered",
            "-C",
            &endpoint,
            "--where",
            "amount >= 25",
            "--overwrite",
        ],
    );
    let remote_tbl = run_ok(
        root,
        &[
            "sql",
            "-C",
            &endpoint,
            "--format",
            "jsonl",
            "-c",
            "SELECT COUNT(*) AS n FROM remote_filtered",
        ],
    );
    assert_eq!(parse_jsonl(&remote_tbl.stdout), vec![json!({"n": 2})]);

    // Negative boundary checks: `--append` on file dest, `.tsv.gz` compressed dest, and
    // `--delimiter` on remote upload must fail cleanly.
    for bad in [
        &["copy", "raw.csv", "bad.parquet", "--append"][..],
        &["copy", "raw.csv", "bad.tsv.gz"][..],
        &[
            "copy",
            "raw.csv",
            "remote_filtered",
            "-C",
            &endpoint,
            "--delimiter",
            ";",
            "--overwrite",
        ][..],
    ] {
        assert!(
            !goose(root).args(bad).output().unwrap().status.success(),
            "expected failure for {bad:?}"
        );
    }
}

#[test]
fn diff_exit_codes_schema_keyed_multiset_and_show_sql() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    fs::write(root.join("a.csv"), "id,name,val\n1,alice,10\n2,bob,20\n").unwrap();
    fs::write(
        root.join("a_same.csv"),
        "id,name,val\n2,bob,20\n1,alice,10\n",
    )
    .unwrap();
    fs::write(
        root.join("a_dup.csv"),
        "id,name,val\n1,alice,10\n1,alice,10\n2,bob,20\n",
    )
    .unwrap();
    fs::write(
        root.join("b.csv"),
        "id,name,val\n1,alice,10\n2,bob,25\n3,carol,30\n",
    )
    .unwrap();
    fs::write(root.join("c_schema.csv"), "id,val,extra\n1,10.5,true\n").unwrap();

    // 1. Identical files -> exit code 0 (both multiset and keyed).
    for extra in [&[][..], &["--key", "id"][..]] {
        let mut args = vec!["diff", "a.csv", "a_same.csv", "--format", "json"];
        args.extend_from_slice(extra);
        let out = goose(root).args(&args).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["identical"], true);
    }

    // 2. Multiset duplicate difference -> exit code 1 (`EXCEPT ALL` catches multiplicity!).
    let dup = goose(root)
        .args(["diff", "a.csv", "a_dup.csv", "--format", "json"])
        .output()
        .unwrap();
    assert_eq!(dup.status.code(), Some(1));
    let dup_doc: Value = serde_json::from_slice(&dup.stdout).unwrap();
    assert_eq!(dup_doc["identical"], false);
    assert_eq!(dup_doc["row_count"]["delta"], 1);
    assert_eq!(dup_doc["row_diff"]["added"].as_array().unwrap().len(), 1);

    // 3. Keyed diff -> exit code 1 with MODIFIED and ADDED rows.
    let keyed = goose(root)
        .args(["diff", "a.csv", "b.csv", "--key", "id", "--format", "json"])
        .output()
        .unwrap();
    assert_eq!(keyed.status.code(), Some(1));
    let k_doc: Value = serde_json::from_slice(&keyed.stdout).unwrap();
    assert_eq!(k_doc["identical"], false);
    let rows = k_doc["row_diff"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{k_doc}");
    assert_eq!(rows[0][0], "MODIFIED");
    assert_eq!(rows[0][1], 2);
    assert_eq!(rows[1][0], "ADDED");
    assert_eq!(rows[1][1], 3);

    // Keyed diff with NULL keys and NULL values handles NULLs accurately.
    fs::write(root.join("nk_a.csv"), "k,v\n,10\n1,\n2,20\n").unwrap();
    fs::write(root.join("nk_b.csv"), "k,v\n,10\n1,99\n2,\n").unwrap();
    let nk_diff = goose(root)
        .args([
            "diff", "nk_a.csv", "nk_b.csv", "--key", "k", "--format", "json",
        ])
        .output()
        .unwrap();
    assert_eq!(nk_diff.status.code(), Some(1));
    let nk_doc: Value = serde_json::from_slice(&nk_diff.stdout).unwrap();
    let nk_rows = nk_doc["row_diff"]["rows"].as_array().unwrap();
    assert_eq!(nk_rows.len(), 2, "{nk_doc}");
    assert_eq!(nk_rows[0][0], "MODIFIED");
    assert_eq!(nk_rows[1][0], "MODIFIED");

    // 3b. `--limit 0` on differing files with equal schema & row count must still exit 1!
    fs::write(root.join("eq_a.csv"), "id,val\n1,10\n2,20\n").unwrap();
    fs::write(root.join("eq_b.csv"), "id,val\n1,10\n2,99\n").unwrap();
    for extra in [&[][..], &["--key", "id"][..]] {
        let mut args = vec![
            "diff", "eq_a.csv", "eq_b.csv", "--limit", "0", "--format", "json",
        ];
        args.extend_from_slice(extra);
        let lim0 = goose(root).args(&args).output().unwrap();
        assert_eq!(
            lim0.status.code(),
            Some(1),
            "{args:?}: {}",
            String::from_utf8_lossy(&lim0.stderr)
        );
        let lim0_doc: Value = serde_json::from_slice(&lim0.stdout).unwrap();
        assert_eq!(lim0_doc["identical"], false);
        assert_eq!(lim0_doc["row_diff"]["truncated"], true);

        let mut tbl_args = vec![
            "diff", "eq_a.csv", "eq_b.csv", "--limit", "0", "--format", "table",
        ];
        tbl_args.extend_from_slice(extra);
        let lim0_tbl = goose(root).args(&tbl_args).output().unwrap();
        assert_eq!(lim0_tbl.status.code(), Some(1));
        let tbl_text = String::from_utf8(lim0_tbl.stdout).unwrap();
        assert!(!tbl_text.contains("Row diff: identical"), "{tbl_text}");
        assert!(tbl_text.contains("truncated"), "{tbl_text}");
    }

    // Agent mode bounds oversized column summary min/max strings too.
    let long_a = format!("id,note\n1,{}\n", "a".repeat(800));
    let long_b = format!("id,note\n1,{}\n", "b".repeat(800));
    fs::write(root.join("long_a.csv"), long_a).unwrap();
    fs::write(root.join("long_b.csv"), long_b).unwrap();
    let agent_diff = goose(root)
        .args(["diff", "long_a.csv", "long_b.csv", "--agent"])
        .output()
        .unwrap();
    assert_eq!(agent_diff.status.code(), Some(1));
    let agent_doc: Value = serde_json::from_slice(&agent_diff.stdout).unwrap();
    let left_min = agent_doc["column_summary_diffs"][0]["left_min"]
        .as_str()
        .unwrap();
    assert!(left_min.len() < 700, "len={}", left_min.len());

    // 4. Schema diff -> exit code 1 with added, removed, and type_changed.
    let s_diff = goose(root)
        .args(["diff", "a.csv", "c_schema.csv", "--format", "json"])
        .output()
        .unwrap();
    assert_eq!(s_diff.status.code(), Some(1));
    let s_doc: Value = serde_json::from_slice(&s_diff.stdout).unwrap();
    assert_eq!(s_doc["schema_diff"]["identical"], false);
    assert_eq!(s_doc["schema_diff"]["added"][0]["name"], "extra");
    assert_eq!(s_doc["schema_diff"]["removed"][0]["name"], "name");
    assert_eq!(s_doc["schema_diff"]["type_changed"][0]["name"], "val");

    // 4b. Column permutation `[cust_id, c_name, segment, balance]` vs `[balance, c_name, cust_id,
    //     segment]` reports only moved columns and NEVER `@ c_name column position 1 -> 1`.
    fs::write(
        root.join("perm_left.csv"),
        "cust_id,c_name,segment,balance\n1,Ada,enterprise,100\n",
    )
    .unwrap();
    fs::write(
        root.join("perm_right.csv"),
        "balance,c_name,cust_id,segment\n100,Ada,1,enterprise\n",
    )
    .unwrap();
    let perm_tbl = goose(root)
        .args(["diff", "perm_left.csv", "perm_right.csv"])
        .output()
        .unwrap();
    assert_eq!(perm_tbl.status.code(), Some(1));
    let perm_txt = String::from_utf8(perm_tbl.stdout).unwrap();
    assert!(
        perm_txt.contains("@ cust_id column position 0 -> 2")
            && perm_txt.contains("@ segment column position 2 -> 3")
            && perm_txt.contains("@ balance column position 3 -> 0")
            && !perm_txt.contains("c_name column position")
            && !perm_txt.contains("1 -> 1"),
        "{perm_txt}"
    );

    // 5. `--show-sql` prints runnable SQL and exits 0.
    let show = goose(root)
        .args(["diff", "a.csv", "b.csv", "--key", "id", "--show-sql"])
        .output()
        .unwrap();
    assert_eq!(show.status.code(), Some(0));
    let sql = String::from_utf8(show.stdout).unwrap();
    assert!(sql.contains("DESCRIBE 'a.csv';"), "{sql}");
    assert!(sql.contains("FULL OUTER JOIN"), "{sql}");
    assert!(sql.contains("IS DISTINCT FROM"), "{sql}");
    run_ok(root, &["sql", "-c", &sql]);

    // Duplicate keys (including duplicate NULL keys) are rejected on `--key` diff instead of
    // producing false-positive MODIFIED cross-join rows against the same file.
    fs::write(root.join("dup.csv"), "id,v\n1,a\n1,b\n").unwrap();
    let dup_err = goose(root)
        .args(["diff", "dup.csv", "dup.csv", "--key", "id"])
        .output()
        .unwrap();
    assert_eq!(dup_err.status.code(), Some(2));
    let dup_stderr = String::from_utf8_lossy(&dup_err.stderr);
    assert!(
        dup_stderr.contains("Duplicate key values") && dup_stderr.contains("omit --key"),
        "{dup_stderr}"
    );
    fs::write(root.join("dup_null.csv"), "id,v\n,a\n,b\n").unwrap();
    let dup_null_err = goose(root)
        .args(["diff", "dup_null.csv", "dup_null.csv", "--key", "id"])
        .output()
        .unwrap();
    assert_eq!(dup_null_err.status.code(), Some(2));

    // 6. Runtime / usage errors return exit code 2.
    for bad in [
        &["diff", "a.csv", "missing.csv"][..],
        &["diff", "a.csv", "b.csv", "--key", "nonexistent"][..],
        &["diff", "a.csv", "missing.csv", "--key", "id", "--show-sql"][..],
        &["diff", "a.csv"][..],
    ] {
        let err = goose(root).args(bad).output().unwrap();
        assert_eq!(err.status.code(), Some(2), "{bad:?}: {:?}", err.status);
    }
}

#[test]
fn remote_inspect_and_diff_connect_ephemeral_queries_config_and_upload_staging() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    let wh = root.join("wh");
    fs::create_dir(&wh).unwrap();
    let tok_path = root.join("coord.tok");
    fs::write(&tok_path, "remote-secret-tok\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&tok_path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    let (_server, endpoint) = crate::common::start_server(
        goose(root),
        &[
            wh.to_str().unwrap(),
            "--token-file",
            tok_path.to_str().unwrap(),
        ],
    );

    let cfg_path = root.join("goose.toml");
    fs::write(
        &cfg_path,
        format!(
            "[connection.srv]\nendpoint = \"{endpoint}\"\ntoken_file = \"{}\"\n",
            tok_path.to_string_lossy().replace('\\', "\\\\")
        ),
    )
    .unwrap();
    let cfg = cfg_path.to_str().unwrap();

    // Seed remote tables with extreme scalars (>2^53, i64::MIN, NULLs, padded strings) and diffs.
    run_ok(
        root,
        &[
            "sql",
            "--config",
            cfg,
            "-C",
            "srv",
            "-c",
            "CREATE TABLE sales_v1 AS \
             SELECT 1 AS id, 'east' AS region, 9007199254740993 AS big, ' ok ' AS note \
             UNION ALL \
             SELECT 2, 'east', -9223372036854775808, CAST(NULL AS VARCHAR) \
             UNION ALL \
             SELECT 3, 'west', 42, 'clean'; \
             CREATE TABLE sales_v1_clone AS SELECT * FROM sales_v1; \
             CREATE TABLE sales_v2 AS \
             SELECT 1 AS id, 'east' AS region, 9007199254740993 AS big, ' ok ' AS note \
             UNION ALL \
             SELECT 2, 'north', -9223372036854775808, 'fixed' \
             UNION ALL \
             SELECT 4, 'south', 100, 'new'; \
             CREATE TABLE empty_v1 (id BIGINT, label VARCHAR); \
             CREATE TABLE empty_v2 (id BIGINT, label VARCHAR);",
        ],
    );

    // Record baseline user job count before running ephemeral `inspect -C` and `diff -C`.
    let jobs_before: Value = serde_json::from_slice(
        &run_ok(
            root,
            &[
                "job", "--config", cfg, "-C", "srv", "ls", "--format", "json",
            ],
        )
        .stdout,
    )
    .unwrap();
    let baseline_jobs = jobs_before["jobs"].as_array().unwrap().len();

    // 1. `goose inspect -C srv sales_v1` in human and JSON modes (including pre-subcommand `-C`).
    let insp_human = run_ok(
        root,
        &[
            "--config", cfg, "-C", "srv", "inspect", "sales_v1", "--sample", "2",
        ],
    );
    let insp_txt = String::from_utf8(insp_human.stdout).unwrap();
    assert!(
        insp_txt.contains("sales_v1  (3 rows)")
            && insp_txt.contains("region VARCHAR")
            && insp_txt.contains("whitespace_padded"),
        "{insp_txt}"
    );

    let insp_json: Value = serde_json::from_slice(
        &run_ok(
            root,
            &[
                "inspect", "--config", cfg, "-C", "srv", "sales_v1", "--sample", "2", "--format",
                "json",
            ],
        )
        .stdout,
    )
    .unwrap();
    assert_eq!(insp_json["target"], "sales_v1");
    assert_eq!(insp_json["row_count"], 3);
    assert_eq!(
        insp_json["relations"][0]["rows"].as_array().unwrap().len(),
        2
    );
    let remote_schema = insp_json["relations"][0]["schema"].as_array().unwrap();
    assert_eq!(remote_schema[1]["distinct_count"], 2);
    assert_eq!(remote_schema[2]["distinct_count"], 3);

    // Remote `diff --show-sql` resolves schemas via the coordinator (preserving non-key value
    // comparisons) and fails explicitly when a remote relation cannot be described.
    let remote_diff_sql_out = run_ok(
        root,
        &[
            "diff",
            "--config",
            cfg,
            "-C",
            "srv",
            "sales_v1",
            "sales_v2",
            "--key",
            "id",
            "--show-sql",
        ],
    );
    let remote_diff_sql = String::from_utf8(remote_diff_sql_out.stdout).unwrap();
    assert!(
        remote_diff_sql.contains("\"left.region\"")
            && remote_diff_sql.contains("\"right.region\"")
            && remote_diff_sql.contains("IS DISTINCT FROM"),
        "{remote_diff_sql}"
    );
    let missing_remote_diff_sql = goose(root)
        .args([
            "diff",
            "--config",
            cfg,
            "-C",
            "srv",
            "sales_v1",
            "missing_remote_tbl",
            "--key",
            "id",
            "--show-sql",
        ])
        .output()
        .unwrap();
    assert_eq!(missing_remote_diff_sql.status.code(), Some(2));

    // 0-row remote table inspection and diff preserve exact schema without row batches.
    let empty_insp: Value = serde_json::from_slice(
        &run_ok(
            root,
            &[
                "inspect", "--config", cfg, "-C", "srv", "empty_v1", "--format", "json",
            ],
        )
        .stdout,
    )
    .unwrap();
    assert_eq!(empty_insp["row_count"], 0);
    assert_eq!(
        empty_insp["relations"][0]["schema"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let empty_diff = goose(root)
        .args([
            "diff", "--config", cfg, "-C", "srv", "empty_v1", "empty_v2", "--key", "id",
            "--format", "json",
        ])
        .output()
        .unwrap();
    assert_eq!(empty_diff.status.code(), Some(0));

    // 2. `goose inspect -C srv <local.csv>` and `goose inspect -C srv -` stage uploads cleanly,
    //    while ambient `GOOSE_CONNECT` never hijacks local file inspection without `-C`.
    fs::write(
        root.join("local_sales.csv"),
        "id,region,big,note\n1,east,9007199254740993, ok \n2,east,-9223372036854775808,\n3,west,42,clean\n",
    )
    .unwrap();
    let ambient_insp = goose(root)
        .env("GOOSE_CONNECT", "http://127.0.0.1:1")
        .args(["inspect", "local_sales.csv", "--format", "json"])
        .output()
        .unwrap();
    assert!(
        ambient_insp.status.success(),
        "{}",
        String::from_utf8_lossy(&ambient_insp.stderr)
    );

    let staged_file_insp: Value = serde_json::from_slice(
        &run_ok(
            root,
            &[
                "inspect",
                "--config",
                cfg,
                "-C",
                "srv",
                "local_sales.csv",
                "--format",
                "json",
            ],
        )
        .stdout,
    )
    .unwrap();
    assert_eq!(staged_file_insp["target"], "local_sales.csv");
    assert_eq!(staged_file_insp["row_count"], 3);

    let staged_stdin_insp = pipe_bytes(
        root,
        &[
            "inspect", "--config", cfg, "-C", "srv", "-", "--format", "json",
        ],
        b"{\"id\":1,\"tag\":\"a\"}\n{\"id\":2,\"tag\":\"a\"}\n",
    );
    assert!(
        staged_stdin_insp.status.success(),
        "{}",
        String::from_utf8_lossy(&staged_stdin_insp.stderr)
    );
    let stdin_doc: Value = serde_json::from_slice(&staged_stdin_insp.stdout).unwrap();
    assert_eq!(stdin_doc["target"], "-");
    assert_eq!(stdin_doc["row_count"], 2);

    let staged_stdin_txt = pipe_bytes(
        root,
        &["inspect", "--config", cfg, "-C", "srv", "-"],
        b"id,amount\n1,42.5\n",
    );
    assert!(
        staged_stdin_txt.status.success(),
        "{}",
        String::from_utf8_lossy(&staged_stdin_txt.stderr)
    );
    let remote_lines: Vec<&str> = std::str::from_utf8(&staged_stdin_txt.stdout)
        .unwrap()
        .lines()
        .collect();
    assert_eq!(
        remote_lines.first().copied(),
        Some("stdin  (1 rows)"),
        "{remote_lines:?}"
    );
    assert!(
        remote_lines
            .get(1)
            .is_some_and(|line| line.starts_with("  id ")),
        "{remote_lines:?}"
    );

    // 3. `goose diff -C srv` across identical remote relations (exit 0), differing remote relations
    //    (exit 1), and local-file vs remote-relation via staged upload!
    let same_remote = goose(root)
        .args([
            "diff",
            "--config",
            cfg,
            "-C",
            "srv",
            "sales_v1",
            "sales_v1_clone",
            "--key",
            "id",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        same_remote.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&same_remote.stderr)
    );
    let same_doc: Value = serde_json::from_slice(&same_remote.stdout).unwrap();
    assert_eq!(same_doc["identical"], true);

    let diff_remote = goose(root)
        .args([
            "--config", cfg, "-C", "srv", "diff", "sales_v1", "sales_v2", "--key", "id",
            "--format", "json",
        ])
        .output()
        .unwrap();
    assert_eq!(diff_remote.status.code(), Some(1));
    let diff_doc: Value = serde_json::from_slice(&diff_remote.stdout).unwrap();
    assert_eq!(diff_doc["identical"], false);
    assert_eq!(diff_doc["row_diff"]["rows"].as_array().unwrap().len(), 3);

    // The CSV and sales_v1 have identical rows but different column nullability.
    // Resolve [client] connect = "srv" without CLI `-C`.
    let default_conn_cfg = root.join("client_default.toml");
    fs::write(
        &default_conn_cfg,
        format!(
            "[client]\nconnect = \"srv\"\n\n[connection.srv]\nendpoint = \"{endpoint}\"\ntoken_file = \"{}\"\n",
            tok_path.to_string_lossy().replace('\\', "\\\\")
        ),
    )
    .unwrap();
    let hybrid = goose(root)
        .env_remove("GOOSE_NO_CONFIG")
        .args([
            "diff",
            "--config",
            default_conn_cfg.to_str().unwrap(),
            "local_sales.csv",
            "sales_v1",
            "--key",
            "id",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        hybrid.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&hybrid.stderr)
    );
    let report: Value = serde_json::from_slice(&hybrid.stdout).unwrap();
    assert_eq!(report["row_diff"]["rows"], json!([]));
    assert!(
        report["schema_diff"]["nullability_changed"][0].is_object(),
        "{report}"
    );

    let hybrid_diff = goose(root)
        .args([
            "diff",
            "--config",
            cfg,
            "-C",
            "srv",
            "local_sales.csv",
            "sales_v2",
            "--key",
            "id",
        ])
        .output()
        .unwrap();
    assert_eq!(hybrid_diff.status.code(), Some(1));

    // Ambient `GOOSE_CONNECT` does not hijack purely local file-vs-file diff.
    fs::write(root.join("loc1.csv"), "k\n1\n").unwrap();
    fs::write(root.join("loc2.csv"), "k\n1\n").unwrap();
    let ambient_ok = goose(root)
        .env("GOOSE_CONNECT", "http://127.0.0.1:1")
        .args(["diff", "loc1.csv", "loc2.csv"])
        .output()
        .unwrap();
    assert_eq!(ambient_ok.status.code(), Some(0));

    // Negative boundaries: missing remote table, wrong token, local directory on `-C`, missing key.
    assert_eq!(
        goose(root)
            .args(["inspect", "--config", cfg, "-C", "srv", "no_such_table"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert_eq!(
        goose(root)
            .args(["inspect", "-C", &endpoint, "--token", "wrong", "sales_v1"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert_eq!(
        goose(root)
            .args([
                "inspect",
                "--config",
                cfg,
                "-C",
                "srv",
                wh.to_str().unwrap()
            ])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert_eq!(
        goose(root)
            .args([
                "diff",
                "--config",
                cfg,
                "-C",
                "srv",
                "local_sales.csv",
                "no_such_table",
            ])
            .output()
            .unwrap()
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        goose(root)
            .args([
                "diff",
                "--config",
                cfg,
                "-C",
                "srv",
                "local_sales.csv",
                "sales_v2",
                "--key",
                "missing_key",
            ])
            .output()
            .unwrap()
            .status
            .code(),
        Some(2)
    );

    // Confirm zero ephemeral helper queries polluted `GET /api/v1/jobs` (`goose job ls`)!
    let jobs_after: Value = serde_json::from_slice(
        &run_ok(
            root,
            &[
                "job", "--config", cfg, "-C", "srv", "ls", "--format", "json",
            ],
        )
        .stdout,
    )
    .unwrap();
    assert_eq!(jobs_after["jobs"].as_array().unwrap().len(), baseline_jobs);
}

#[test]
fn completions_cli_all_shells_and_broken_pipe() {
    let fixture = CliFixture::new();
    let root = &fixture.0;
    for shell in ["bash", "zsh", "fish", "powershell"] {
        let out = run_ok(root, &["completions", shell]);
        let script = String::from_utf8(out.stdout).unwrap();
        assert!(script.contains("goose") && script.contains("copy") && script.contains("diff"));
        // Fish completes every file.
        for extension in goose_cli::test_utils::dataset::DATA_FILE_EXTENSIONS {
            assert!(
                shell == "fish" || script.contains(extension),
                "{shell}: {extension}"
            );
        }
    }

    #[cfg(unix)]
    {
        let mut child = goose(root)
            .args(["completions", "zsh"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
    }
}
