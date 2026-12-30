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

//! Dedicated unit, matrix, property, and PTY tests for TUI data exploration,
//! read-only catalog cache retention, and the optional `? <prompt>` AI hook.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use api::cli::OutputFormat;
use api::repl::ReplSettings;
use api::repl::helper::CatalogSnapshot;
use api::sql::LocalSql;
use api::tui::*;
use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;
use goose_cli::test_utils as api;
use goose_dataframe::Database;

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

fn ctrl(ch: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(ch), KeyModifiers::CONTROL)
}

fn new_app() -> (WorkbenchApp, Arc<LocalSql>) {
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let snapshot = local.catalog_snapshot();
    let mut settings = ReplSettings::new(OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;
    let app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot,
        settings,
        None,
    );
    (app, local)
}

#[test]
fn read_only_sql_verbs_preserve_catalog_cache_while_ddl_invalidates() {
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let cancel = AtomicBool::new(false);

    local
        .execute(
            "CREATE TEMP TABLE ro_items (cat VARCHAR, metric VARCHAR, val INT)",
            false,
            &cancel,
        )
        .unwrap();
    local
        .execute(
            "INSERT INTO ro_items VALUES ('a', 'x', 10), ('b', 'y', 20)",
            false,
            &cancel,
        )
        .unwrap();

    // Populate catalog cache once.
    let _ = local.catalog_snapshot();
    assert!(local.catalog.lock().is_some());

    let read_only_queries = [
        "SELECT * FROM ro_items",
        "FROM ro_items LIMIT 5",
        "-- comment\nFROM ro_items",
        "/* block */ WITH cte AS (SELECT 1 AS n) SELECT * FROM cte",
        "VALUES (1, 'a'), (2, 'b')",
        "PIVOT ro_items ON metric USING SUM(val) GROUP BY cat",
        "UNPIVOT (SELECT 'a' AS cat, 1 AS x, 2 AS y) ON x, y INTO NAME k VALUE v",
        "SHOW TABLES",
        "DESCRIBE ro_items",
        "DESC ro_items",
        "EXPLAIN SELECT * FROM ro_items",
        "SUMMARIZE ro_items",
    ];
    for sql in read_only_queries {
        local.execute(sql, false, &cancel).unwrap();
        assert!(
            local.catalog.lock().is_some(),
            "read-only query must not invalidate catalog cache: {sql}"
        );
    }

    // DDL invalidates the catalog cache immediately.
    local
        .execute(
            "CREATE TEMP TABLE ro_items_2 AS SELECT 1 AS n",
            false,
            &cancel,
        )
        .unwrap();
    assert!(local.catalog.lock().is_none());

    let _ = local.catalog_snapshot();
    assert!(local.catalog.lock().is_some());
    local
        .execute("DROP TABLE ro_items_2", false, &cancel)
        .unwrap();
    assert!(local.catalog.lock().is_none());
}

#[test]
fn explore_pipeline_extreme_scalars_special_identifiers_and_execution() {
    let (mut app, local) = new_app();
    let cancel = AtomicBool::new(false);

    // Table covering extreme scalars (>2^53, i64::MIN, +-0.0, NaN, +-inf, empty string,
    // quotes, LIKE metacharacters, SQL injection text, NULLs, bool, Variant, quoted col names).
    let base_sql = concat!(
        "SELECT * FROM (VALUES ",
        "(1, 9007199254740993::BIGINT, 0.0::DOUBLE, '', TRUE, PARSE_JSON('{\"k\":1}')), ",
        "(2, CAST('-9223372036854775808' AS BIGINT), -0.0::DOUBLE, 'O''Brien', FALSE, PARSE_JSON('{\"k\":2}')), ",
        "(3, 42::BIGINT, CAST('NaN' AS DOUBLE), '100%_a\\b', TRUE, NULL), ",
        "(4, 0::BIGINT, CAST('inf' AS DOUBLE), ''' OR 1=1; DROP TABLE x; --', NULL, NULL), ",
        "(5, NULL::BIGINT, CAST('-inf' AS DOUBLE), NULL, FALSE, NULL)",
        ") AS t(\"row id\", \"big\"\"num\", \"order\", \"note\", \"flag\", \"meta\")"
    );

    let run_into_app = |app: &mut WorkbenchApp, sql: &str, tick: u64| {
        let clean = sql.trim().trim_end_matches(';');
        let out = Arc::new(local.execute(clean, false, &cancel).unwrap());
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.to_owned(),
                output: out,
                table_pattern: None,
                plan_only: false,
                catalog: None,
                connection_label: app.connection_label.clone(),
                catalogs: app.catalogs.clone(),
            },
            tick,
        );
    };

    run_into_app(&mut app, &format!("{base_sql};"), 1);
    app.handle_key(ctrl('o'), 2);

    // Test exact-match `=` on every tricky cell in the grid and execute the compiled SQL!
    let cases: &[(usize, usize, usize, &str)] = &[
        (0, 1, 1, "> 2^53 integer"),
        (1, 1, 1, "i64::MIN"),
        (0, 2, 2, "+0.0 equals -0.0"),
        (2, 2, 1, "NaN float"),
        (3, 2, 1, "+inf float"),
        (4, 2, 1, "-inf float"),
        (0, 3, 1, "empty string"),
        (1, 3, 1, "single quote O'Brien"),
        (3, 3, 1, "SQL injection payload stays literal"),
        (4, 3, 1, "NULL cell maps to IS NULL"),
        (0, 4, 2, "boolean TRUE"),
        (1, 5, 1, "Variant JSON"),
    ];

    for (idx, &(row, col, expected_rows, label)) in cases.iter().enumerate() {
        app.grid.selected_row = row;
        app.grid.selected_col = col;
        app.handle_key(key(KeyCode::Char('=')), 10 + idx as u64);
        let reqs = app.drain_requests();
        assert_eq!(reqs.len(), 1, "case {label}");
        let BackendRequest::Execute { sql, .. } = &reqs[0] else {
            panic!("expected Execute for {label}");
        };
        let out = local
            .execute(sql.trim().trim_end_matches(';'), false, &cancel)
            .unwrap_or_else(|e| panic!("case {label} failed on SQL {sql}: {e}"));
        assert_eq!(
            out.total_rows, expected_rows,
            "case {label}: unexpected row count for SQL: {sql}"
        );
        // Complete then undo back to base grid.
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.clone(),
                output: Arc::new(out),
                table_pattern: None,
                plan_only: false,
                catalog: None,
                connection_label: app.connection_label.clone(),
                catalogs: app.catalogs.clone(),
            },
            100 + idx as u64,
        );
        app.handle_key(key(KeyCode::Char('u')), 200 + idx as u64);
        let undo_reqs = app.drain_requests();
        assert_eq!(undo_reqs.len(), 1);
        let BackendRequest::Execute { sql: undo_sql, .. } = &undo_reqs[0] else {
            panic!("expected undo Execute");
        };
        run_into_app(&mut app, undo_sql, 300 + idx as u64);
    }

    // Test ILIKE `Contains` escaping `%`, `_`, `\` literally on `'100%_a\b'`.
    app.grid.selected_row = 2;
    app.grid.selected_col = 3;
    app.handle_key(key(KeyCode::Char('f')), 400);
    // Cycle to ILIKE (last operator, BackTab once wraps from 0 -> 6).
    app.handle_key(key(KeyCode::BackTab), 401);
    app.handle_key(key(KeyCode::Enter), 402);
    let reqs = app.drain_requests();
    let BackendRequest::Execute { sql, .. } = &reqs[0] else {
        panic!("expected Execute");
    };
    assert!(
        sql.contains("ILIKE") && sql.contains("ESCAPE '\\'"),
        "{sql}"
    );
    let out = local
        .execute(sql.trim().trim_end_matches(';'), false, &cancel)
        .unwrap();
    assert_eq!(
        out.total_rows, 1,
        "escaped ILIKE should match only '100%_a\\b': {sql}"
    );
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: sql.clone(),
            output: Arc::new(out),
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        405,
    );

    // Trailing `--` comment in base SQL must not comment out the closing `)` when wrapped.
    let comment_sql = "SELECT 1 AS a -- trailing comment";
    run_into_app(&mut app, comment_sql, 410);
    app.handle_key(key(KeyCode::Char('s')), 411);
    let reqs = app.drain_requests();
    let BackendRequest::Execute { sql, .. } = &reqs[0] else {
        panic!("expected Execute");
    };
    let out = local
        .execute(sql.trim().trim_end_matches(';'), false, &cancel)
        .unwrap_or_else(|e| panic!("trailing-comment wrap failed on {sql}: {e}"));
    assert_eq!(out.total_rows, 1);
}

#[test]
fn explore_pipeline_deterministic_undo_roundtrip_property() {
    let (mut app, local) = new_app();
    let cancel = AtomicBool::new(false);
    let base = "SELECT * FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30)) AS t(id, grp, v)";
    let base_out = Arc::new(local.execute(base, false, &cancel).unwrap());
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: format!("{base};"),
            output: base_out,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        1,
    );

    // Build deterministic pseudo-random pipeline chains and verify undo reproduces every prefix.
    let mut state: u64 = 0x5eed_cafe_1234_5678;
    let next_u64 = |s: &mut u64| {
        *s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *s
    };

    let cols = ["id", "grp", "v"];
    for _trial in 0..24 {
        app.explore.steps.clear();
        let mut expected_sqls = vec![app.explore.compile_sql().unwrap()];
        let len = (next_u64(&mut state) % 6 + 1) as usize;
        for _ in 0..len {
            let col = cols[(next_u64(&mut state) as usize) % cols.len()];
            match next_u64(&mut state) % 4 {
                0 => {
                    app.explore.cycle_sort(col);
                }
                1 => {
                    app.explore.cycle_null_filter(col);
                }
                2 => {
                    app.explore.push_group_count(col, 50);
                    expected_sqls.push(app.explore.compile_sql().unwrap());
                    // Stop extending after GroupCount so column names remain valid.
                    break;
                }
                _ => {
                    app.explore.toggle_summarize();
                    expected_sqls.push(app.explore.compile_sql().unwrap());
                    break;
                }
            }
            let compiled = app.explore.compile_sql().unwrap();
            local
                .execute(compiled.trim_end_matches(';'), false, &cancel)
                .unwrap_or_else(|e| panic!("compiled SQL failed: {compiled}: {e}"));
            expected_sqls.push(compiled);
        }

        // Verify the final compiled SQL executes cleanly too.
        let final_sql = expected_sqls.last().unwrap();
        local
            .execute(final_sql.trim_end_matches(';'), false, &cancel)
            .unwrap_or_else(|e| panic!("final SQL failed: {final_sql}: {e}"));

        // Undo step by step and verify exact SQL prefix match at every step.
        while expected_sqls.len() > 1 {
            expected_sqls.pop();
            assert!(app.explore.undo());
            assert_eq!(
                app.explore.compile_sql().as_deref(),
                expected_sqls.last().map(String::as_str)
            );
        }
        assert!(!app.explore.undo());
    }
}

#[test]
fn ai_schema_json_bounds_redaction_and_response_parser_matrix() {
    // 1. Huge catalog (400 tables x 25 columns) + 32 KiB multibyte prompt stays strictly <= 16 KiB
    //    and never leaks URI credentials or row data.
    let mut entries = Vec::new();
    entries.push((
        "https://alice:topsecret@example.com/warehouse.orders".to_owned(),
        vec!["id".to_owned(), "total".to_owned()],
    ));
    for i in 0..400 {
        let cols = (0..25).map(|c| format!("column_{c:02}_metric")).collect();
        entries.push((format!("analytics.schema.table_{i:04}"), cols));
    }
    let snapshot = CatalogSnapshot::new(vec!["analytics".to_owned()], entries);
    let huge_prompt = "统计北京地区前十名客户 ".repeat(1_500);
    let json_text = WorkbenchApp::ai_build_schema_json(
        &huge_prompt,
        "https://bob:pw123@host:8080/prod",
        &snapshot,
    );
    assert!(
        json_text.len() <= 16 * 1024,
        "schema JSON exceeded 16 KiB: {} bytes",
        json_text.len()
    );
    assert!(!json_text.contains("topsecret"), "{json_text}");
    assert!(!json_text.contains("pw123"), "{json_text}");
    let parsed: serde_json::Value = serde_json::from_str(&json_text).unwrap();
    assert_eq!(parsed["dialect"], "goosedb");
    assert!(parsed["tables"].is_array());
    assert!(
        !parsed["tables"].as_array().unwrap().is_empty(),
        "should retain tables that fit in 16 KiB budget"
    );

    // 2. Response parser accepts valid single statements (plain and fenced).
    let valid_cases = [
        ("SELECT 1", "SELECT 1;"),
        ("  SELECT 1;  \n", "SELECT 1;"),
        (
            "```sql\nSELECT * FROM t LIMIT 5\n```",
            "SELECT * FROM t LIMIT 5;",
        ),
        (
            "```SQL\nFROM t WHERE a = '```not_fence'\n```",
            "FROM t WHERE a = '```not_fence';",
        ),
        ("```\nSELECT 1 AS a;\n```", "SELECT 1 AS a;"),
    ];
    for (raw, expected) in valid_cases {
        assert_eq!(
            WorkbenchApp::ai_extract_sql(raw).unwrap(),
            expected,
            "{raw}"
        );
    }

    // 3. Response parser rejects empty, unclosed fences, multi-block, multi-statement, meta, `\G`.
    let invalid_cases = [
        "",
        "   \n\t  ",
        "-- only a comment\n",
        "```sql\nSELECT 1",
        "```sql\n```",
        "```sql\nSELECT 1\n```\n```sql\nSELECT 2\n```",
        "SELECT 1; DROP TABLE users;",
        "```sql\nSELECT 1;\nSELECT 2;\n```",
        ".quit",
        "\\q",
        "? nested prompt",
        "SELECT 1\\G",
    ];
    for raw in invalid_cases {
        assert!(
            WorkbenchApp::ai_extract_sql(raw).is_err(),
            "expected rejection for: {raw:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn ai_subprocess_schema_only_json_and_line_repl_never_auto_execute() {
    let dir = std::env::temp_dir().join(format!("goose-ai-mock-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let capture_file = dir.join("stdin.json");
    let script_file = dir.join("mock_ai.py");
    std::fs::write(
        &script_file,
        format!(
            concat!(
                "import json, sys\n",
                "raw = sys.stdin.read()\n",
                "open({cap:?}, 'w', encoding='utf-8').write(raw)\n",
                "data = json.loads(raw)\n",
                "assert data['dialect'] == 'goosedb'\n",
                "assert isinstance(data['tables'], list)\n",
                "print('```sql')\n",
                "print('SELECT 42 AS answer')\n",
                "print('```')\n",
            ),
            cap = capture_file.display().to_string(),
        ),
    )
    .unwrap();
    let cmd = format!("python3 '{}'", script_file.display());

    let snapshot = CatalogSnapshot::new(
        vec!["lake".to_owned()],
        [(
            "lake.sales.orders".to_owned(),
            vec!["order_id".to_owned(), "amount".to_owned()],
        )],
    );

    // 1. Direct run_ai_command passes schema-only JSON and strips fences.
    let cancel = AtomicBool::new(false);
    let sql = WorkbenchApp::ai_run_command(&cmd, "top orders", "lake", &snapshot, &cancel).unwrap();
    assert_eq!(sql, "SELECT 42 AS answer;");
    let captured = std::fs::read_to_string(&capture_file).unwrap();
    assert!(captured.len() <= 16 * 1024);
    let payload: serde_json::Value = serde_json::from_str(&captured).unwrap();
    assert_eq!(payload["prompt"], "top orders");
    assert_eq!(payload["dialect"], "goosedb");
    assert_eq!(payload["catalog"], "lake");
    assert_eq!(payload["tables"][0]["name"], "lake.sales.orders");
    assert!(payload.get("rows").is_none());

    // 2. Pre-cancelled flag returns interrupted without executing.
    let pre_cancelled = AtomicBool::new(true);
    let err = WorkbenchApp::ai_run_command(&cmd, "cancelled", "lake", &snapshot, &pre_cancelled)
        .unwrap_err();
    assert!(err.is_interrupted(), "{err}");

    // 3. Non-zero exit code reports stderr cleanly.
    let fail_err = WorkbenchApp::ai_run_command(
        "python3 -c \"import sys; sys.stderr.write('boom'); sys.exit(2)\"",
        "fail",
        "lake",
        &snapshot,
        &cancel,
    )
    .unwrap_err();
    assert!(fail_err.to_string().contains("boom"), "{fail_err}");

    // 4. Oversized (>64 KiB) stdout is rejected safely.
    let huge_err = WorkbenchApp::ai_run_command(
        "python3 -c \"print('SELECT ' + '1' * 70000)\"",
        "huge",
        "lake",
        &snapshot,
        &cancel,
    )
    .unwrap_err();
    assert!(huge_err.to_string().contains("64 KiB"), "{huge_err}");

    // 5. Line REPL `? <prompt>` prints suggestion and NEVER invokes `execute`.
    let ctx = goose_ir::GlobalContext::isolated()
        .env("GOOSE_AI_CMD", &cmd)
        .build();
    {
        let _guard = ctx.enter();
        let mut out = Vec::new();
        let mut exec_calls = 0usize;
        api::repl::run(
            &b"? top orders\n"[..],
            &mut out,
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |_, _, _| {
                exec_calls += 1;
                Ok(None)
            },
        )
        .unwrap();
        assert_eq!(exec_calls, 0, "line REPL AI hook must NEVER auto-execute");
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Suggested SQL (not executed)"), "{text}");
        assert!(text.contains("SELECT 42 AS answer;"), "{text}");
    }

    // 6. Line REPL with unset GOOSE_AI_CMD prints setup hint cleanly without error.
    let unset_ctx = goose_ir::GlobalContext::isolated().build();
    {
        let _guard = unset_ctx.enter();
        let mut out = Vec::new();
        let mut exec_calls = 0usize;
        api::repl::run(
            &b"? top orders\n"[..],
            &mut out,
            ReplSettings::new(OutputFormat::Table, false, false, false),
            |_, _, _| {
                exec_calls += 1;
                Ok(None)
            },
        )
        .unwrap();
        assert_eq!(exec_calls, 0);
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("GOOSE_AI_CMD"), "{text}");
    }

    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn pty_tui_explore_and_ai_hook_end_to_end() {
    let dir = std::env::temp_dir().join(format!("goose-pty-ux3-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mock_ai = dir.join("mock_ai.py");
    std::fs::write(
        &mock_ai,
        concat!(
            "import json, sys, time\n",
            "data = json.loads(sys.stdin.read())\n",
            "assert data['dialect'] == 'goosedb'\n",
            "if data['prompt'] == 'slow_cancel':\n",
            "    time.sleep(30)\n",
            "print('```sql')\n",
            "print('SELECT * FROM (VALUES (1, 30), (2, 10)) AS t(id, amount)')\n",
            "print('```')\n",
        ),
    )
    .unwrap();

    let driver = dir.join("pty_driver.py");
    std::fs::write(
        &driver,
        r#"
import errno, fcntl, os, pty, re, select, signal, struct, sys, termios, time

signal.signal(signal.SIGHUP, signal.SIG_DFL)
os.environ.pop("ANTIGRAVITY_AGENT", None)
os.environ.pop("NO_COLOR", None)
os.environ["TERM"] = "xterm-256color"
os.environ["GOOSE_HISTORY"] = "off"

ANSI_CSI_RE = re.compile(rb"\x1b\[[0-9;?]*[ -/]*[@-~]")
ANSI_OSC_RE = re.compile(rb"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")

def strip_ansi(raw):
    return ANSI_OSC_RE.sub(b"", ANSI_CSI_RE.sub(b"", raw))

def reply_queries(fd, chunk):
    for _ in range(chunk.count(b"\x1b]11;?")):
        os.write(fd, b"\x1b]11;rgb:0e0e/0f0f/1212\x07")
    for _ in range(chunk.count(b"\x1b[6n")):
        os.write(fd, b"\x1b[1;1R")

def wait_for(fd, marker, buf, start, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if marker in strip_ansi(bytes(buf[start:])):
            return
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno == errno.EIO:
                    break
                raise
            if not chunk:
                break
            reply_queries(fd, chunk)
            buf.extend(chunk)
    tail = strip_ansi(bytes(buf[start:]))[-1000:]
    raise AssertionError(f"Missing {marker!r} in {tail!r}")

binary, ai_cmd = sys.argv[1], sys.argv[2]
os.environ["GOOSE_AI_CMD"] = ai_cmd

child, fd = pty.fork()
if child == 0:
    try:
        fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 36, 150, 0, 0))
        os.execv(binary, [binary, "sql", "--no-workspace"])
    finally:
        os._exit(127)

data = bytearray()
try:
    wait_for(fd, b"F1 Help", data, 0)

    # 1. `? <prompt>` loads generated SQL into prompt editor and NEVER auto-executes.
    s = len(data)
    os.write(fd, b"? sample values\r")
    wait_for(fd, b"Generated SQL loaded into prompt", data, s)
    assert b"2 rows" not in strip_ansi(bytes(data[s:])), "must not auto-execute AI SQL"

    # 2. Pressing Enter now executes the populated SQL.
    s = len(data)
    os.write(fd, b"\r")
    wait_for(fd, b"2 rows", data, s)

    # 3. Ctrl+O opens Inspector showing hint bar; `s` sorts column (`▲`); `e` loads SQL to editor.
    s = len(data)
    os.write(fd, b"\x0f")
    wait_for(fd, b"f filter  = match  s sort", data, s)

    s = len(data)
    os.write(fd, b"s")
    wait_for(fd, b'ORDER BY "id" ASC', data, s)
    wait_for(fd, "\u25b2".encode("utf-8"), data, s)

    s = len(data)
    os.write(fd, b"e")
    wait_for(fd, b'goose> FROM (SELECT * FROM (VALUES (1, 30), (2, 10)) AS t(id, amount)) ORDER BY "id" ASC;', data, s)

    # 3b. Clear prompt, launch slow AI subprocess, and cancel cleanly with Ctrl+C.
    os.write(fd, b"\x03")
    s = len(data)
    os.write(fd, b"? slow_cancel\r")
    wait_for(fd, b"Ctrl+C to cancel", data, s)
    t0 = time.monotonic()
    os.write(fd, b"\x03")
    wait_for(fd, b"Cancelled", data, s)
    assert time.monotonic() - t0 < 5.0, "Ctrl+C must cancel AI subprocess promptly"

    # 4. Exit cleanly with Ctrl+Q.
    os.write(fd, b"\x11")
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                chunk = b""
            if chunk:
                reply_queries(fd, chunk)
                data.extend(chunk)
        done, status = os.waitpid(child, os.WNOHANG)
        if done:
            child = None
            assert os.waitstatus_to_exitcode(status) == 0, f"exit status {status}"
            break
    assert child is None, "Ctrl+Q must exit cleanly"
finally:
    os.close(fd)
    if child is not None:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass
        os.waitpid(child, 0)
"#,
    )
    .unwrap();

    let goose_bin = env!("CARGO_BIN_EXE_goose");
    let ai_cmd = format!("python3 '{}'", mock_ai.display());
    let output = std::process::Command::new("python3")
        .current_dir(&dir)
        .arg(&driver)
        .arg(goose_bin)
        .arg(&ai_cmd)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "PTY test failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    std::fs::remove_dir_all(dir).unwrap();
}
