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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use api::cli::OutputFormat;
use api::repl::ReplSettings;
use api::sql::LocalSql;
use api::tui::*;
use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;
use goose_cli::test_utils as api;
use goose_dataframe::Database;
use goose_dataframe::ExecutionProgressSnapshot;
use ratatui::Terminal;
use ratatui::backend::TestBackend;

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

fn ctrl(ch: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(ch), KeyModifiers::CONTROL)
}

fn shift(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::SHIFT)
}

fn render_text(app: &mut WorkbenchApp, width: u16, height: u16) -> String {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.render(frame)).unwrap();
    let buf = terminal.backend().buffer();
    let mut out = String::new();
    for y in 0..height {
        for x in 0..width {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

fn render_inline_text(app: &mut WorkbenchApp, width: u16, height: u16) -> String {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.render_inline(frame)).unwrap();
    let buf = terminal.backend().buffer();
    let mut out = String::new();
    for y in 0..height {
        for x in 0..width {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

fn sample_app() -> (WorkbenchApp, Arc<LocalSql>) {
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    sample_app_in(&ctx)
}

fn sample_app_in(ctx: &Arc<goose_ir::GlobalContext>) -> (WorkbenchApp, Arc<LocalSql>) {
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(ctx, &db).unwrap();
    let snapshot = local.catalog_snapshot();
    let mut settings = ReplSettings::new(ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;
    let app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot,
        settings,
    );
    (app, local)
}

#[test]
fn repl_renders_sleek_borderless_stream_layout_and_cycles_theme() {
    let (mut app, _) = sample_app();
    let screen = render_text(&mut app, 120, 30);
    assert!(screen.contains("GooseDB"), "{screen}");
    assert!(screen.contains("local:memory/default"), "{screen}");
    assert!(screen.contains(" local ❯ "), "{screen}");
    assert!(!screen.contains("CATALOG"), "{screen}");
    assert!(!screen.contains("^B Catalog"), "{screen}");

    // Cycle theme with Ctrl+T.
    assert_eq!(app.theme_kind, ThemeKind::StudioDark);
    app.handle_key(ctrl('t'), 20);
    assert_eq!(app.theme_kind, ThemeKind::PaperLight);
    app.handle_key(ctrl('t'), 30);
    assert_eq!(app.theme_kind, ThemeKind::StudioDark);
}

#[test]
fn repl_enter_runs_single_line_introspection_and_continues_multiline_sql() {
    let (mut app, _) = sample_app();

    // Typing `.` auto-opens the trimmed client-control dot-command completion menu.
    app.handle_key(key(KeyCode::Char('.')), 10);
    assert!(app.editor.completion.is_some());
    let menu_screen = render_text(&mut app, 120, 34);
    assert!(menu_screen.contains("Completions"), "{menu_screen}");
    assert!(menu_screen.contains(".mode"), "{menu_screen}");
    assert!(menu_screen.contains(".connect"), "{menu_screen}");
    assert!(!menu_screen.contains(".catalogs"), "{menu_screen}");
    assert!(!menu_screen.contains(".tables"), "{menu_screen}");
    app.handle_key(key(KeyCode::Esc), 20);
    app.editor.clear();

    // Single-line SHOW / DESCRIBE / SUMMARIZE / USE / SET submit on Enter without `;`.
    for stmt in [
        "SHOW TABLES",
        "DESCRIBE sample.tpch.nation",
        "SUMMARIZE sample.tpch.nation",
        "USE sample.tpch",
        "SET timezone = 'UTC'",
    ] {
        app.editor.set_text(stmt);
        app.handle_key(key(KeyCode::Enter), 25);
        assert!(app.editor.is_empty(), "{stmt} should submit on Enter");
        let reqs = app.drain_requests();
        assert_eq!(reqs.len(), 1, "{stmt}");
        assert!(matches!(
            &reqs[0],
            BackendRequest::Execute { sql, plan_only: false, .. } if sql == stmt
        ));
        finish(&mut app, None, stmt);
    }

    // Incomplete SQL + Enter auto-continues on next line with aligned `-> ` prompt.
    app.handle_paste("SELECT *");
    app.handle_key(key(KeyCode::Enter), 30);
    assert_eq!(app.editor.line_count(), 2);
    assert!(app.drain_requests().is_empty());
    let cont_screen = render_text(&mut app, 120, 34);
    assert!(cont_screen.contains("-> "), "{cont_screen}");

    // Shift+Enter also inserts newline; Tab completes qualified table.
    app.handle_paste("FROM sample.tpch.nat");
    app.handle_key(key(KeyCode::Tab), 40);
    assert_eq!(app.editor.text(), "SELECT *\nFROM sample.tpch.nation");
    app.handle_key(shift(KeyCode::Enter), 50);
    assert_eq!(app.editor.line_count(), 3);
    app.handle_paste("LIMIT 5;");

    // Complete SQL ending with `;` + Enter executes immediately and clears prompt.
    app.handle_key(key(KeyCode::Enter), 60);
    assert!(app.editor.is_empty());
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    assert!(matches!(
        &reqs[0],
        BackendRequest::Execute { sql, plan_only: false, .. }
            if sql == "SELECT *\nFROM sample.tpch.nation\nLIMIT 5;"
    ));
    assert_eq!(app.status, StatusKind::Running);

    // Cancel running query with Ctrl+C.
    app.handle_key(ctrl('c'), 70);
    assert!(app.take_cancel_request());
    app.handle_backend_event(
        BackendEvent::Error {
            message: "cancelled".to_owned(),
            interrupted: true,
        },
        80,
    );
    assert_eq!(app.status, StatusKind::Cancelled);

    // Up arrow on empty prompt recalls previous query from history.
    app.handle_key(key(KeyCode::Up), 90);
    assert_eq!(
        app.editor.text(),
        "SELECT *\nFROM sample.tpch.nation\nLIMIT 5;"
    );

    // Ctrl+R opens fuzzy history search modal.
    app.editor.clear();
    app.handle_key(ctrl('r'), 100);
    assert!(matches!(app.modal, Some(Modal::HistorySearch { .. })));
    for ch in "nation".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 110);
    }
    let modal_screen = render_text(&mut app, 100, 30);
    assert!(modal_screen.contains("HISTORY SEARCH"), "{modal_screen}");
    app.handle_key(key(KeyCode::Enter), 120);
    assert!(app.modal.is_none());
    assert_eq!(
        app.editor.text(),
        "SELECT *\nFROM sample.tpch.nation\nLIMIT 5;"
    );
}

#[test]
fn ctrl_x_ctrl_e_chord_requests_and_loads_external_editor() {
    let (mut app, _) = sample_app();
    app.editor.set_text("SELECT 1");

    // Ctrl+X arms chord; Ctrl+E triggers external editor request without executing SQL.
    app.handle_key(ctrl('x'), 10);
    assert!(!app.take_external_editor_request());
    app.handle_key(ctrl('e'), 20);
    assert!(app.take_external_editor_request());
    assert!(app.drain_requests().is_empty());

    // Cancelling chord with Esc does not trigger external editor.
    app.handle_key(ctrl('x'), 30);
    app.handle_key(key(KeyCode::Esc), 40);
    app.handle_key(ctrl('e'), 50);
    assert!(!app.take_external_editor_request());

    // End-to-end external editor invocation via `$EDITOR` reads modified SQL cleanly.
    #[cfg(unix)]
    {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_editor.py");
        std::fs::write(
            &script,
            "import sys\np = sys.argv[1]\nold = open(p).read()\nassert old == 'SELECT 1'\nopen(p, 'w').write('SELECT 42 AS edited;\\n')\n",
        )
        .unwrap();
        let ctx = goose_ir::GlobalContext::isolated()
            .env("EDITOR", format!("python3 '{}'", script.display()))
            .build();
        let edited = edit_sql_in_external_editor(&ctx, "SELECT 1").unwrap();
        assert_eq!(edited, "SELECT 42 AS edited;");
    }
}

#[test]
fn inline_transcript_result_and_readonly_ctrl_o_inspector_work() {
    let (mut app, local) = sample_app();
    let cancel = AtomicBool::new(false);
    let sql = "SELECT i AS id, CASE WHEN i = 2 THEN NULL ELSE 'item_' || CAST(i AS VARCHAR) END AS label, PARSE_JSON('{\"k\":' || CAST(i AS VARCHAR) || '}') AS meta FROM generate_series(1, 5) s(i) ORDER BY i;";
    let output = Arc::new(
        local
            .execute(sql.trim_end_matches(';'), true, &cancel)
            .unwrap(),
    );

    app.editor.set_text(sql);
    app.handle_key(key(KeyCode::Enter), 1_000_000_000);
    let _ = app.drain_requests();

    // Live single-line self-erasing progress renders scan %, ETA, splits, MB/s, spill, and cancel.
    let mut snap1 = ExecutionProgressSnapshot::new("running".into());
    snap1.cpu = Some((500_000_000, 4));
    snap1.current_stage = 1;
    snap1.total_stages = 1;
    snap1.splits_done = 1;
    snap1.splits_total = 2;
    snap1.rows_scanned = 50_000;
    snap1.bytes_scanned = 2_000_000;
    snap1.completed_scan_bytes = 400;
    snap1.planned_scan_bytes = Some(1_000);
    app.handle_backend_event(
        BackendEvent::Progress {
            snapshot: snap1,
            requested_workers: 0,
        },
        2_000_000_000,
    );
    let mut snap2 = ExecutionProgressSnapshot::new("running".into());
    snap2.cpu = Some((2_500_000_000, 4));
    snap2.current_stage = 1;
    snap2.total_stages = 1;
    snap2.splits_done = 1;
    snap2.splits_total = 2;
    snap2.rows_scanned = 150_000;
    snap2.bytes_scanned = 12_000_000;
    snap2.completed_scan_bytes = 500;
    snap2.planned_scan_bytes = Some(1_000);
    snap2.spilled_bytes = 8 * 1024 * 1024;
    app.handle_backend_event(
        BackendEvent::Progress {
            snapshot: snap2,
            requested_workers: 0,
        },
        3_000_000_000,
    );
    assert_eq!(app.inline_viewport_height(30), 3); // 1 live progress line + 1 prompt + 1 status
    let running_inline = render_inline_text(&mut app, 130, 3);
    assert!(running_inline.contains("scan 50%"), "{running_inline}");
    assert!(running_inline.contains("eta 2s"), "{running_inline}");
    assert!(running_inline.contains("1/2 splits"), "{running_inline}");
    assert!(running_inline.contains("MB/s"), "{running_inline}");
    assert!(running_inline.contains("spill "), "{running_inline}");
    assert!(
        running_inline.contains("Ctrl+C to cancel"),
        "{running_inline}"
    );

    // Deliver completed QueryOutput -> inline viewport shrinks back to 2 rows (self-erased).
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        2_500_000_000,
    );
    assert_eq!(app.status, StatusKind::Ready);
    assert_eq!(app.inline_viewport_height(30), 2);
    let inline_screen = render_text(&mut app, 120, 34);
    assert!(inline_screen.contains("5 rows"), "{inline_screen}");
    assert!(inline_screen.contains("item_1"), "{inline_screen}");
    assert!(inline_screen.contains("NULL"), "{inline_screen}");
    assert!(inline_screen.contains("^O inspect"), "{inline_screen}");
    assert!(!inline_screen.contains("^S export"), "{inline_screen}");

    // Press Ctrl+O to open the read-only Result / Plan / Profile Inspector overlay.
    app.handle_key(ctrl('o'), 2_600_000_000);
    assert!(matches!(
        app.modal,
        Some(Modal::Inspector {
            tab: InspectorTab::Results
        })
    ));
    app.handle_key(key(KeyCode::Down), 2_610_000_000);
    app.handle_key(key(KeyCode::Right), 2_620_000_000);
    app.handle_key(key(KeyCode::Right), 2_630_000_000);
    assert_eq!(app.grid.selected_row, 1);
    assert_eq!(app.grid.selected_col, 2);

    // Removed explore/export keys (`f`, `s`, `g`, `x`) are read-only no-ops inside Inspector.
    for ch in ['f', 's', 'g', 'x'] {
        app.handle_key(key(KeyCode::Char(ch)), 2_635_000_000);
        assert!(matches!(
            app.modal,
            Some(Modal::Inspector {
                tab: InspectorTab::Results
            })
        ));
        assert!(app.drain_requests().is_empty());
    }

    // Press Enter on the Variant cell -> opens Cell Inspector with pretty JSON.
    app.handle_key(key(KeyCode::Enter), 2_640_000_000);
    assert!(matches!(app.modal, Some(Modal::CellInspector { .. })));
    let cell_screen = render_text(&mut app, 120, 34);
    assert!(cell_screen.contains("CELL INSPECTOR"), "{cell_screen}");
    assert!(cell_screen.contains("\"k\": 2"), "{cell_screen}");
    app.handle_key(key(KeyCode::Esc), 2_650_000_000);
    assert!(matches!(app.modal, Some(Modal::Inspector { .. })));

    // Switch to Plan & Profile tabs inside Inspector.
    app.handle_key(key(KeyCode::Char('2')), 2_660_000_000);
    let plan_screen = render_text(&mut app, 120, 34);
    assert!(plan_screen.contains("Plan"), "{plan_screen}");

    app.handle_key(key(KeyCode::Char('3')), 2_670_000_000);
    let prof_screen = render_text(&mut app, 120, 34);
    assert!(prof_screen.contains("SUMMARY"), "{prof_screen}");

    // `q` exits Inspector immediately.
    app.handle_key(key(KeyCode::Char('q')), 2_680_000_000);
    assert!(app.modal.is_none());
}

#[test]
fn history_respects_leading_space_and_quit_aliases() {
    for input in [
        " SELECT 42;",
        "\tSELECT 1;",
        ".quit",
        "QUIT;",
        "exit",
        "\\q",
        ".q",
    ] {
        let (mut app, _) = sample_app();
        app.editor.set_text(".help");
        app.submit_editor(false, 0);
        app.editor.set_text(input);
        app.submit_editor(false, 1);
        assert_eq!(app.history.len(), 1, "{input}");
        assert_eq!(app.history.get(0), Some(".help"));
    }
}

#[test]
fn ghost_history_hint_removed_dot_commands_and_exit_shortcuts_work() {
    let (mut app, _) = sample_app();
    let _ = app.take_pending_scrollback(100);

    // Seed history and verify dimmed ghost hint + Right arrow acceptance.
    app.history.add("SELECT count(*) FROM sample.tpch.nation;");
    app.handle_paste("SELECT cou");
    assert_eq!(
        app.editor.ghost_hint(&app.history, true).as_deref(),
        Some("nt(*) FROM sample.tpch.nation;")
    );
    app.handle_key(key(KeyCode::Right), 5);
    assert_eq!(
        app.editor.text(),
        "SELECT count(*) FROM sample.tpch.nation;"
    );
    app.editor.clear();

    // Removed SQL-duplicate dot-command prints a deterministic one-line SQL hint.
    app.editor.set_text(".tables");
    app.handle_key(key(KeyCode::Enter), 10);
    let hint_lines: String = app
        .take_pending_scrollback(100)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(hint_lines.contains("use SQL: SHOW TABLES;"), "{hint_lines}");

    // Double Ctrl+C on empty prompt exits cleanly.
    assert!(app.editor.is_empty());
    app.handle_key(ctrl('c'), 40);
    assert!(!app.should_quit);
    app.handle_key(ctrl('c'), 50);
    assert!(app.should_quit);

    // `.quit` also exits cleanly.
    let (mut app2, _) = sample_app();
    app2.editor.set_text(".quit");
    app2.handle_key(key(KeyCode::Enter), 60);
    assert!(app2.should_quit);
}

#[test]
fn terminal_theme_auto_detection_parses_osc11_and_colorfgbg() {
    assert_eq!(
        parse_osc11_response(b"\x1b]11;rgb:ffff/ffff/ffff\x07"),
        Some(ThemeKind::PaperLight)
    );
    assert_eq!(
        parse_osc11_response(b"\x1b]11;rgb:faf9/f9f8/f6f5\x1b\\"),
        Some(ThemeKind::PaperLight)
    );
    assert_eq!(
        parse_osc11_response(b"\x1b]11;rgb:0e0e/0f0f/1212\x1b\\"),
        Some(ThemeKind::StudioDark)
    );
    assert_eq!(
        parse_osc11_response(b"\x1b]11;rgb:10/10/14\x07"),
        Some(ThemeKind::StudioDark)
    );
    assert_eq!(parse_osc11_response(b"not an osc reply"), None);

    assert_eq!(parse_colorfgbg("0;15"), Some(ThemeKind::PaperLight));
    assert_eq!(parse_colorfgbg("0;default;7"), Some(ThemeKind::PaperLight));
    assert_eq!(parse_colorfgbg("15;0"), Some(ThemeKind::StudioDark));
    assert_eq!(parse_colorfgbg("15;default;0"), Some(ThemeKind::StudioDark));
    assert_eq!(parse_colorfgbg("invalid"), None);

    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;
    let mut light_app = WorkbenchApp::with_theme(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        local.catalog_snapshot(),
        settings,
        ThemeKind::PaperLight,
    );
    assert_eq!(light_app.theme_kind, ThemeKind::PaperLight);
    let screen = render_text(&mut light_app, 100, 28);
    assert!(screen.contains("GooseDB"), "{screen}");
}

#[test]
fn hierarchical_completion_drills_down_and_steps_back_in_popup() {
    let (mut app, _) = sample_app();

    app.handle_paste("SELECT * FROM ");
    app.handle_key(key(KeyCode::Tab), 10);
    let popup = app.editor.completion.as_ref().expect("popup should open");
    assert_eq!(popup.scope, "");
    assert_eq!(popup.items[0].replacement, "sample.");
    assert!(popup.items[0].expandable);
    assert!(
        !popup
            .items
            .iter()
            .any(|item| item.replacement.contains(".tpch.")),
        "must not flatten nested tables at top level"
    );

    app.handle_key(key(KeyCode::Right), 20);
    assert_eq!(app.editor.text(), "SELECT * FROM sample.");
    let popup2 = app
        .editor
        .completion
        .as_ref()
        .expect("level 2 should auto-expand");
    assert_eq!(popup2.scope, "sample.");
    assert!(
        popup2
            .items
            .iter()
            .any(|item| item.display == "tpch." && item.expandable)
    );
    let screen2 = render_text(&mut app, 120, 34);
    assert!(screen2.contains("Completions · sample."), "{screen2}");
    assert!(screen2.contains("▸"), "{screen2}");

    while app
        .editor
        .completion
        .as_ref()
        .and_then(|p| p.current())
        .is_some_and(|c| c.display != "tpch.")
    {
        app.handle_key(key(KeyCode::Down), 25);
    }
    app.handle_key(key(KeyCode::Enter), 30);
    assert_eq!(app.editor.text(), "SELECT * FROM sample.tpch.");
    let popup3 = app
        .editor
        .completion
        .as_ref()
        .expect("level 3 should auto-expand");
    assert_eq!(popup3.scope, "sample.tpch.");
    assert!(popup3.items.iter().any(|item| item.display == "nation"));

    app.handle_key(key(KeyCode::Left), 40);
    assert_eq!(app.editor.text(), "SELECT * FROM sample.");
    let popup_back = app
        .editor
        .completion
        .as_ref()
        .expect("should remain open at parent level");
    assert_eq!(popup_back.scope, "sample.");

    // Hierarchical dot-command drill-down: `.mode` -> Right -> formats -> Left back.
    app.editor.clear();
    app.handle_paste(".mod");
    app.handle_key(key(KeyCode::Tab), 50);
    app.handle_key(key(KeyCode::Char(' ')), 55);
    let fmt_popup = app
        .editor
        .completion
        .as_ref()
        .expect(".mode should expand formats");
    assert_eq!(fmt_popup.scope, ".mode");
    assert!(
        fmt_popup
            .items
            .iter()
            .any(|item| item.replacement == "markdown")
    );
    app.handle_key(key(KeyCode::Left), 70);
    assert_eq!(app.editor.text(), ".");
}

#[test]
fn inline_mode_flushes_scrollback_incrementally_and_tracks_compact_height() {
    assert!(has_dsr_cursor_reply(b"\x1b[12;1R"));
    assert!(has_dsr_cursor_reply(
        b"\x1b]11;rgb:ffff/ffff/ffff\x07\x1b[24;1R"
    ));
    assert!(!has_dsr_cursor_reply(b"plain text"));

    let (mut app, local) = sample_app();

    assert_eq!(app.inline_theme().bg, ratatui::style::Color::Reset);
    app.handle_key(ctrl('t'), 5);
    assert_ne!(app.inline_theme().bg, ratatui::style::Color::Reset);
    app.handle_key(ctrl('t'), 6);
    assert_eq!(app.inline_theme().bg, ratatui::style::Color::Reset);

    let banner = app.take_pending_scrollback(100);
    let banner_text: String = banner
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(banner_text.contains("GooseDB"), "{banner_text}");
    assert!(app.take_pending_scrollback(100).is_empty());

    // Borderless idle prompt needs only 2 rows (1 composer + 1 minimal status hint).
    assert_eq!(app.inline_viewport_height(30), 2);

    // Opening completion menu expands the inline viewport cleanly without a divider gap.
    app.handle_key(key(KeyCode::Char('.')), 10);
    let expanded_h = app.inline_viewport_height(30);
    assert!(
        expanded_h > 2,
        "expected expanded inline height, got {expanded_h}"
    );
    let inline_screen = render_inline_text(&mut app, 100, expanded_h);
    assert!(inline_screen.contains("Completions"), "{inline_screen}");
    assert!(inline_screen.contains("local ❯"), "{inline_screen}");
    app.handle_key(key(KeyCode::Esc), 15);
    app.editor.clear();
    assert_eq!(app.inline_viewport_height(30), 2);

    // Running query flushes SQL echo first, shows 1-line progress (height=3), then flushes table.
    let cancel = AtomicBool::new(false);
    let sql = "SELECT 42 AS answer;";
    let output = Arc::new(local.execute("SELECT 42 AS answer", true, &cancel).unwrap());
    app.editor.set_text(sql);
    app.handle_key(key(KeyCode::Enter), 20);
    let _ = app.drain_requests();
    assert_eq!(app.inline_viewport_height(30), 3);
    let echo_lines = app.take_pending_scrollback(100);
    let echo_text: String = echo_lines
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(echo_text.contains("SELECT 42 AS answer;"), "{echo_text}");
    assert!(!echo_text.contains("1 row"), "{echo_text}");
    assert!(app.take_pending_scrollback(100).is_empty());

    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        30,
    );
    let result_lines = app.take_pending_scrollback(100);
    let result_text: String = result_lines
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !result_text.contains("❯"),
        "SQL echo must not duplicate: {result_text}"
    );
    assert!(result_text.contains("answer"), "{result_text}");
    assert!(result_text.contains("42"), "{result_text}");
    assert_eq!(app.inline_viewport_height(30), 2);

    // Ctrl+O Inspector expands inline viewport cleanly and Esc collapses back to 2 rows.
    app.handle_key(ctrl('o'), 40);
    let inspector_h = app.inline_viewport_height(30);
    assert!(inspector_h >= 12, "inspector_h={inspector_h}");
    let insp_screen = render_inline_text(&mut app, 100, inspector_h);
    assert!(insp_screen.contains("RESULT INSPECTOR"), "{insp_screen}");
    assert!(
        insp_screen.contains("❯ SELECT 42 AS answer;"),
        "{insp_screen}"
    );
    assert!(insp_screen.contains("42"), "{insp_screen}");
    app.handle_key(key(KeyCode::Esc), 50);
    assert_eq!(app.inline_viewport_height(30), 2);
}

#[test]
fn narrow_scrollback_preserves_unicode_error_suggestions() {
    let (mut app, _) = sample_app();
    let message = "Unknown column '北京'; did you mean '北京市'?";
    for width in [7, 13, 22, 40] {
        app.editor.set_text("SELECT 北京;");
        app.handle_key(key(KeyCode::Enter), 10);
        app.take_pending_scrollback(width);
        app.handle_backend_event(
            BackendEvent::Error {
                message: message.into(),
                interrupted: false,
            },
            20,
        );
        let lines = app.take_pending_scrollback(width);
        assert!(lines.iter().all(|line| line.width() <= usize::from(width)));
        let text: String = lines
            .iter()
            .map(|line| {
                let line = line.to_string();
                line.strip_prefix("    ✕ ")
                    .or_else(|| line.strip_prefix("      "))
                    .unwrap_or(&line)
                    .to_owned()
            })
            .collect();
        assert_eq!(text, message);
    }
}

#[test]
fn inline_table_renders_rounded_box_waterfill_head_tail_elision_and_wide_fold_hint() {
    let (mut app, local) = sample_app();
    let _ = app.take_pending_scrollback(100);
    let cancel = AtomicBool::new(false);

    // 1. 50-row result uses head + `·` elision + tail preview inside rounded box borders.
    let sql = "SELECT i AS id, 'row_value_with_extra_description_beyond_32_chars_' || CAST(i AS VARCHAR) AS note FROM generate_series(1, 50) s(i) ORDER BY i;";
    let output = Arc::new(
        local
            .execute(sql.trim_end_matches(';'), true, &cancel)
            .unwrap(),
    );
    app.editor.set_text(sql);
    app.handle_key(key(KeyCode::Enter), 10);
    let _ = app.drain_requests();
    let _ = app.take_pending_scrollback(110);
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        20,
    );
    let rendered: String = app
        .take_pending_scrollback(110)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rendered.contains("╭"), "{rendered}");
    assert!(rendered.contains("╰"), "{rendered}");
    assert!(
        rendered.contains("row_value_with_extra_description_beyond_32_chars_1"),
        "{rendered}"
    );
    assert!(
        rendered.contains("row_value_with_extra_description_beyond_32_chars_50"),
        "{rendered}"
    );
    assert!(rendered.contains("50 rows (showing 40)"), "{rendered}");
    assert!(rendered.contains("^O inspect"), "{rendered}");

    // 2. Wide table folds hidden columns and hints `^O inspect`.
    let wide_sql = "SELECT 1 AS col_one, 2 AS col_two, 3 AS col_three, 4 AS col_four, 5 AS col_five, 6 AS col_six, 7 AS col_seven, 8 AS col_eight;";
    let wide_out = Arc::new(
        local
            .execute(wide_sql.trim_end_matches(';'), false, &cancel)
            .unwrap(),
    );
    app.editor.set_text(wide_sql);
    app.handle_key(key(KeyCode::Enter), 25);
    let _ = app.drain_requests();
    let _ = app.take_pending_scrollback(48);
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: wide_sql.to_owned(),
            output: wide_out,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        26,
    );
    let wide_rendered: String = app
        .take_pending_scrollback(48)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(wide_rendered.contains("+"), "{wide_rendered}");
    assert!(wide_rendered.contains("cols"), "{wide_rendered}");
    assert!(wide_rendered.contains("^O inspect"), "{wide_rendered}");

    // 3. 0-row result renders centered `(0 rows)` cleanly inside rounded frame.
    let empty_sql = "SELECT 1 AS id, 'x' AS label WHERE false;";
    let empty_out = Arc::new(
        local
            .execute(empty_sql.trim_end_matches(';'), true, &cancel)
            .unwrap(),
    );
    app.editor.set_text(empty_sql);
    app.handle_key(key(KeyCode::Enter), 30);
    let _ = app.drain_requests();
    let _ = app.take_pending_scrollback(80);
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: empty_sql.to_owned(),
            output: empty_out,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        40,
    );
    let empty_rendered: String = app
        .take_pending_scrollback(80)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(empty_rendered.contains("(0 rows)"), "{empty_rendered}");
    assert!(empty_rendered.contains("✓ 0 rows"), "{empty_rendered}");
}

#[test]
fn inline_explain_renders_rounded_sections_wrapping_profile_and_pretty_json() {
    let (mut app, local) = sample_app();
    let cancel = AtomicBool::new(false);
    let _ = app.take_pending_scrollback(88);

    let run_plan = |app: &mut WorkbenchApp, sql: &str, w: u16| -> String {
        let out = Arc::new(
            local
                .execute(sql.trim_end_matches(';'), false, &cancel)
                .unwrap(),
        );
        app.editor.set_text(sql);
        app.handle_key(key(KeyCode::Enter), 10);
        let _ = app.drain_requests();
        let _ = app.take_pending_scrollback(w);
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.to_owned(),
                output: out,
                plan_only: false,
                catalog: None,
                connection_label: app.connection_label.clone(),
                catalogs: app.catalogs.clone(),
            },
            20,
        );
        app.take_pending_scrollback(w)
            .iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    };

    let explain_sql = "EXPLAIN SELECT a, COUNT(*) AS cnt, SUM(b) FROM (VALUES (1, 10), (2, 20)) AS t(a, b) WHERE b > 5 GROUP BY a ORDER BY cnt DESC LIMIT 10;";
    let standard = run_plan(&mut app, explain_sql, 72);
    assert!(standard.contains("╭─ Optimized Logical Plan"), "{standard}");
    assert!(standard.contains("╭─ Physical Plan"), "{standard}");
    assert!(standard.contains("╭─ Physical alternatives"), "{standard}");
    assert!(standard.contains("╰─"), "{standard}");
    assert!(standard.contains("→ BoundedHeap"), "{standard}");
    assert!(standard.contains("✓ Plan ·"), "{standard}");
    assert!(!standard.contains('…'), "{standard}");

    let analyze_sql = "EXPLAIN ANALYZE SELECT a, COUNT(*) AS cnt FROM (VALUES (1, 10), (1, 20)) AS t(a, b) GROUP BY a;";
    let analyze = run_plan(&mut app, analyze_sql, 88);
    assert!(analyze.contains("╭─ Execution Profile"), "{analyze}");
    assert!(analyze.contains("Output rows:"), "{analyze}");
    assert!(analyze.contains("✓ Execution Profile ·"), "{analyze}");

    let json_sql = "EXPLAIN FORMAT JSON SELECT 1;";
    let json_out = run_plan(&mut app, json_sql, 88);
    assert!(json_out.contains("╭─ Explain · JSON"), "{json_out}");
    assert!(json_out.contains("\"operator\": \"Explain\""), "{json_out}");
    assert!(json_out.contains("✓ Plan (JSON) ·"), "{json_out}");
}

#[test]
fn prompt_reflects_local_and_flock_connections_and_catalogs() {
    let (mut app, _) = sample_app();

    assert!(render_text(&mut app, 100, 20).contains(" local ❯ "));

    app.connection_label = "local:memory/lake".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" local (lake) ❯ "));

    app.connection_label = "local:memory/lake.analytics".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" local (lake.analytics) ❯ "));

    app.connection_label = "remote:prod/default".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" flock:prod ❯ "));

    app.connection_label = "remote:prod/lake".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" flock:prod:lake ❯ "));
}

fn finish(app: &mut WorkbenchApp, output: Option<Arc<api::output::QueryOutput>>, sql: &str) {
    let label = "local:memory/default".to_owned();
    let event = match output {
        Some(output) => BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            plan_only: false,
            catalog: None,
            connection_label: label,
            catalogs: vec![],
        },
        None => BackendEvent::Message {
            text: "OK".to_owned(),
            catalog: None,
            connection_label: label,
            catalogs: vec![],
        },
    };
    app.handle_backend_event(event, 20);
}

fn submitted_sql(app: &mut WorkbenchApp) -> Vec<(String, bool)> {
    app.drain_requests()
        .into_iter()
        .filter_map(|req| match req {
            BackendRequest::Execute { sql, plan_only, .. } => Some((sql, plan_only)),
            _ => None,
        })
        .collect()
}

#[test]
fn submissions_that_mix_commands_and_sql_and_scripts_behave_safely() {
    let (mut app, local) = sample_app();
    let dir = tempfile::tempdir().unwrap();

    // TUI editor submissions fail closed when mixing dot-commands with SQL.
    for mixed in [
        ".mode csv\nSELECT 1;",
        ".clear\nSELECT 1;",
        ".connect unreachable\nDROP TABLE users;",
        "INSERT INTO archive SELECT * FROM live;\nDROP TABLE live;\n.mode csv",
    ] {
        app.editor.set_text(mixed);
        app.submit_editor(false, 10);
        assert_eq!(app.status, StatusKind::Error, "mixed should fail: {mixed}");
        assert!(
            app.drain_requests().is_empty(),
            "mixed submission must dispatch nothing: {mixed}"
        );
    }

    // Mixed batches containing `\c` / `.connect` must not be persisted to history.
    let before_len = app.history.len();
    app.editor.set_text("SELECT 1;\n\\c :memory:\nSELECT 2;");
    app.submit_editor(false, 15);
    assert_eq!(app.history.len(), before_len);
    assert!(app.drain_requests().is_empty());

    // `.read` scripts execute client commands and SQL in order and respect plan-only (F6).
    let mixed_script = dir.path().join("mixed.sql");
    std::fs::write(
        &mixed_script,
        ".mode csv\nSELECT 1;\nUSE sample\nSELECT\n  2;\n",
    )
    .unwrap();
    app.editor
        .set_text(&format!(".read {}", mixed_script.display()));
    app.submit_editor(false, 20);
    for sql in ["SELECT 1", "USE sample", "SELECT\n  2"] {
        assert_eq!(submitted_sql(&mut app), [(sql.to_owned(), false)]);
        finish(&mut app, None, "");
    }
    assert!(app.drain_requests().is_empty());

    // `.read` with F6 propagates `plan_only = true` to statements inside the script.
    let cleanup = dir.path().join("cleanup.sql");
    std::fs::write(&cleanup, "DELETE FROM t;\n").unwrap();
    app.editor.set_text(&format!(".read {}", cleanup.display()));
    app.submit_editor(true, 30);
    assert_eq!(
        submitted_sql(&mut app),
        [("DELETE FROM t".to_owned(), true)]
    );
    finish(&mut app, None, "");

    // Plan-only (F6) rejects side-effecting client commands.
    let f6_out = dir.path().join("f6.txt");
    for cmd in [
        format!(".output {}", f6_out.display()),
        format!(".once {}", f6_out.display()),
    ] {
        app.editor.set_text(&cmd);
        app.submit_editor(true, 45);
        assert!(!f6_out.exists(), "F6 must not touch disk for: {cmd}");
        assert!(app.drain_requests().is_empty(), "F6 must block: {cmd}");
    }

    // Failed child `.read` aborts enclosing `.read` batch before follow-up DROP.
    let child_fail = dir.path().join("archive.sql");
    std::fs::write(&child_fail, "INSERT INTO archive SELECT * FROM live;\n").unwrap();
    let outer_batch = dir.path().join("outer.sql");
    std::fs::write(
        &outer_batch,
        format!(".read {}\nDROP TABLE live;\n", child_fail.display()),
    )
    .unwrap();
    app.editor
        .set_text(&format!(".read {}", outer_batch.display()));
    app.submit_editor(false, 48);
    assert_eq!(app.drain_requests().len(), 1);
    app.handle_backend_event(
        BackendEvent::Error {
            message: "insert failed".to_owned(),
            interrupted: false,
        },
        49,
    );
    assert!(app.drain_requests().is_empty());

    // Ctrl+C and Ctrl+Q drop unsent queued script requests immediately.
    let cancel_script = dir.path().join("cancel.sql");
    std::fs::write(&cancel_script, "SELECT 1;\nDROP TABLE users;\n").unwrap();
    app.editor
        .set_text(&format!(".read {}", cancel_script.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    app.handle_key(ctrl('c'), 50);
    assert!(app.drain_requests().is_empty());
    assert_eq!(app.status, StatusKind::Cancelled);

    app.editor
        .set_text(&format!(".read {}", cancel_script.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    app.handle_key(ctrl('q'), 50);
    assert!(app.should_quit);
    assert!(app.drain_requests().is_empty());
    app.should_quit = false;
    app.status = StatusKind::Ready;

    // `EXPLAIN (SELECT 'ANALYZE')` is a parenthesized query, not `EXPLAIN (... ANALYZE ...)`.
    assert!(!api::sql::is_explain_analyze("EXPLAIN (SELECT 'ANALYZE')"));
    assert!(!api::sql::is_explain_analyze(
        "EXPLAIN (FORMAT 'ANALYZE') SELECT 1"
    ));
    assert!(api::sql::is_explain_analyze(
        "EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1"
    ));
    assert!(api::sql::is_explain_analyze(
        "EXPLAIN VERBOSE ANALYZE SELECT 1"
    ));

    // Failed context switches (`USE`, `.connect`) inside `.read` abort remaining statements.
    for (idx, body) in [
        "/* switch */ USE missing;\nDROP TABLE users;\n",
        "# header\nUSE missing;\nDROP TABLE users;\n",
        "// header\nUSE missing;\nDROP TABLE users;\n",
        ".connect unreachable\nDROP TABLE users;\n",
    ]
    .into_iter()
    .enumerate()
    {
        let script_path = dir.path().join(format!("abort_{idx}.sql"));
        std::fs::write(&script_path, body).unwrap();
        app.editor
            .set_text(&format!(".read {}", script_path.display()));
        app.submit_editor(false, 51 + idx as u64);
        assert_eq!(app.drain_requests().len(), 1, "{body}");
        app.handle_backend_event(
            BackendEvent::Error {
                message: "context switch failed".to_owned(),
                interrupted: false,
            },
            52 + idx as u64,
        );
        assert!(app.drain_requests().is_empty(), "{body}");
    }

    // `.clear` resets status to Ready cleanly; restore table mode so `\G` expanded card renders.
    app.editor.set_text(".clear");
    app.submit_editor(false, 60);
    assert_eq!(app.status, StatusKind::Ready);
    app.editor.set_text(".mode table");
    app.submit_editor(false, 61);
    assert_eq!(app.status, StatusKind::Ready);

    // 500 sequential `.read` calls run iteratively without stack overflow and preserve `\G`.
    let empty_script = dir.path().join("empty.sql");
    std::fs::write(&empty_script, "-- empty\n").unwrap();
    let many_script = dir.path().join("many.sql");
    let many_reads = (0..500)
        .map(|_| format!(".read {}", empty_script.display()))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&many_script, format!("{many_reads}\nSELECT 1 -- note\n\\G")).unwrap();
    app.editor
        .set_text(&format!(".read {}", many_script.display()));
    app.submit_editor(false, 65);
    assert_eq!(
        submitted_sql(&mut app),
        [("SELECT 1 -- note".to_owned(), false)]
    );
    let expanded_out = Arc::new(
        local
            .execute("SELECT 1 AS v", false, &AtomicBool::new(false))
            .unwrap(),
    );
    finish(&mut app, Some(expanded_out), "SELECT 1 -- note");
    let rendered = render_text(&mut app, 100, 24);
    assert!(
        rendered.contains("Row 1") || rendered.contains("v: 1") || rendered.contains("v │ 1"),
        "{rendered}"
    );
}

#[test]
fn lexer_handles_multibyte_utf8_dollar_quotes_without_panicking() {
    for sql in [
        "SELECT $é$a;b$é$;",
        "SELECT $中文$inner ; semi$中文$;",
        "SELECT $é$unclosed",
    ] {
        let _ = api::repl::lexer::is_complete(sql);
        let _ = api::repl::lexer::split_statements(sql);
        let _ = api::repl::lexer::split_workbench_statements(sql);
    }
}

#[test]
fn tui_client_commands_control_mode_expanded_output_once_and_read() {
    let (mut app, local) = sample_app();
    let _ = app.take_pending_scrollback(120);
    let cancel = AtomicBool::new(false);

    let drive = |app: &mut WorkbenchApp, mut tick: u64| -> String {
        while let Some(req) = app.drain_requests().into_iter().next() {
            tick += 10;
            match req {
                BackendRequest::Execute {
                    sql,
                    explain,
                    plan_only,
                    ..
                } => {
                    let clean = sql
                        .trim()
                        .trim_end_matches("\\G")
                        .trim_end_matches("\\g")
                        .trim_end_matches(';');
                    let event = match local.execute(clean, explain, &cancel) {
                        Ok(out) if out.schema.is_empty() => BackendEvent::Message {
                            text: "OK".to_owned(),
                            catalog: None,
                            connection_label: app.connection_label.clone(),
                            catalogs: app.catalogs.clone(),
                        },
                        Ok(out) => BackendEvent::QueryFinished {
                            sql,
                            output: Arc::new(out),
                            plan_only,
                            catalog: None,
                            connection_label: app.connection_label.clone(),
                            catalogs: app.catalogs.clone(),
                        },
                        Err(err) => BackendEvent::Error {
                            message: err.to_string(),
                            interrupted: false,
                        },
                    };
                    app.handle_backend_event(event, tick);
                }
                other => panic!("unexpected request: {other:?}"),
            }
        }
        app.take_pending_scrollback(120)
            .iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    };

    // 1. `.mode csv` renders CSV directly in transcript.
    app.editor.set_text(".mode csv");
    app.handle_key(key(KeyCode::Enter), 90);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT 1 AS a, 'hello' AS b;");
    app.handle_key(key(KeyCode::Enter), 110);
    let csv_out = drive(&mut app, 120);
    assert!(csv_out.contains("a,b"), "{csv_out}");
    assert!(csv_out.contains("1,hello"), "{csv_out}");

    // 2. `.format table` alias + `.expanded on` renders expanded record cards.
    app.editor.set_text(".format table");
    app.handle_key(key(KeyCode::Enter), 130);
    app.editor.set_text(".expanded on");
    app.handle_key(key(KeyCode::Enter), 140);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT 7 AS answer, 'ok' AS status;");
    app.handle_key(key(KeyCode::Enter), 150);
    let exp_out = drive(&mut app, 160);
    assert!(exp_out.contains("Row 1"), "{exp_out}");
    assert!(exp_out.contains("answer"), "{exp_out}");
    assert!(exp_out.contains("7"), "{exp_out}");

    // 3. `.once <path>` writes next query result and clears on error or DDL; `.output` persists.
    let dir = tempfile::tempdir().unwrap();
    let once_file = dir.path().join("once.csv");
    let out_file = dir.path().join("out.csv");
    app.editor.set_text(".expanded off");
    app.handle_key(key(KeyCode::Enter), 170);
    app.editor.set_text(".mode csv");
    app.handle_key(key(KeyCode::Enter), 180);
    app.editor
        .set_text(&format!(".once {}", once_file.display()));
    app.handle_key(key(KeyCode::Enter), 190);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT 11 AS x;");
    app.handle_key(key(KeyCode::Enter), 200);
    let once_msg = drive(&mut app, 210);
    assert!(once_msg.contains("Wrote 1 rows"), "{once_msg}");
    assert_eq!(std::fs::read_to_string(&once_file).unwrap().trim(), "x\n11");

    let once_err_file = dir.path().join("once_err.csv");
    app.editor
        .set_text(&format!(".once {}", once_err_file.display()));
    app.handle_key(key(KeyCode::Enter), 212);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT * FROM no_such_table_xyz;");
    app.handle_key(key(KeyCode::Enter), 213);
    let _ = drive(&mut app, 214);
    assert!(app.session.once.is_none());

    let sub_file = dir.path().join("sub.sql");
    std::fs::write(&sub_file, "-- sub\n.mode csv\n").unwrap();
    let seq_reads: String = (0..18)
        .map(|_| format!(".read {}\n", sub_file.display()))
        .collect();
    let script_file = dir.path().join("script.sql");
    std::fs::write(
        &script_file,
        format!(
            "-- Leading comment\n{seq_reads}.output {}\nSELECT 21 AS a, 22 AS b;\n.output stdout\n.mode table\nSELECT * FROM missing_in_script;\nSELECT 33 AS final_val;\n",
            out_file.display()
        ),
    )
    .unwrap();
    let _ = app.take_pending_scrollback(120);
    app.editor
        .set_text(&format!(".read {}", script_file.display()));
    app.handle_key(key(KeyCode::Enter), 220);
    let read_out = drive(&mut app, 230);
    assert_eq!(
        std::fs::read_to_string(&out_file).unwrap().trim(),
        "a,b\n21,22"
    );
    assert!(read_out.contains("missing_in_script"), "{read_out}");
    assert!(read_out.contains("final_val"), "{read_out}");
    assert!(read_out.contains("33"), "{read_out}");
}

#[test]
fn typing_read_path_does_not_auto_open_directory_completion() {
    let (mut app, _) = sample_app();
    let dir = tempfile::tempdir().unwrap();
    let sub = dir.path().join("par");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("some.txt"), "SELECT 1;").unwrap();
    std::fs::write(sub.join("other.txt"), "SELECT 2;").unwrap();
    let dir_str = dir.path().display().to_string().replace('\\', "/");

    let typed = format!(".read {dir_str}/par/some.txt");
    for (i, ch) in typed.chars().enumerate() {
        app.handle_key(key(KeyCode::Char(ch)), 10 + i as u64);
        if i >= ".read ".len() - 1 {
            assert!(
                app.editor.completion.is_none(),
                "path typing must not auto-scan at char {i} ({ch:?})"
            );
        }
    }

    app.editor.clear();
    for ch in ".read".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 100);
    }
    assert!(app.editor.completion.is_some());
    app.handle_key(key(KeyCode::Enter), 110);
    assert_eq!(app.editor.text(), ".read ");
    assert!(app.editor.completion.is_none());

    app.handle_paste(&format!("{dir_str}/pa"));
    app.handle_key(key(KeyCode::Tab), 120);
    assert_eq!(app.editor.text(), format!(".read {dir_str}/par/"));
    assert!(app.editor.completion.is_none());

    app.handle_key(key(KeyCode::Tab), 130);
    assert_eq!(app.editor.completion.as_ref().unwrap().items.len(), 2);
    app.handle_key(key(KeyCode::Char('s')), 131);
    assert!(app.editor.completion.is_none());
    app.handle_key(key(KeyCode::Tab), 132);
    assert_eq!(app.editor.text(), format!(".read {dir_str}/par/some.txt"));
}

#[test]
fn panic_hook_guard_restores_previous_hook_on_drop_and_early_return() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    static PREV_CALLS: AtomicUsize = AtomicUsize::new(0);
    static GUARD_CALLS: AtomicUsize = AtomicUsize::new(0);
    const SENTINEL: &str = "goose_panic_hook_guard_sentinel";

    fn on_panic() {
        GUARD_CALLS.fetch_add(1, Ordering::SeqCst);
    }

    PREV_CALLS.store(0, Ordering::SeqCst);
    GUARD_CALLS.store(0, Ordering::SeqCst);

    type PanicHook = Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Sync + Send + 'static>;
    struct RestoreHarnessHook(Option<PanicHook>);
    impl Drop for RestoreHarnessHook {
        fn drop(&mut self) {
            if let Some(hook) = self.0.take() {
                std::panic::set_hook(hook);
            }
        }
    }

    let original = Arc::new(std::panic::take_hook());
    let forward = Arc::clone(&original);
    let _restore = RestoreHarnessHook(Some(Box::new(move |info| forward(info))));

    let harness_delegate = Arc::clone(&original);
    std::panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref::<&str>() == Some(&SENTINEL) {
            PREV_CALLS.fetch_add(1, Ordering::SeqCst);
        } else {
            harness_delegate(info);
        }
    }));

    {
        let _early = PanicHookGuard::install(on_panic);
    }
    let _ = std::panic::catch_unwind(|| std::panic::panic_any(SENTINEL));
    assert_eq!(GUARD_CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(PREV_CALLS.load(Ordering::SeqCst), 1);

    {
        let _active = PanicHookGuard::install(on_panic);
        let _ = std::panic::catch_unwind(|| std::panic::panic_any(SENTINEL));
        assert_eq!(GUARD_CALLS.load(Ordering::SeqCst), 1);
        assert_eq!(PREV_CALLS.load(Ordering::SeqCst), 2);
    }
    let _ = std::panic::catch_unwind(|| std::panic::panic_any(SENTINEL));
    assert_eq!(GUARD_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(PREV_CALLS.load(Ordering::SeqCst), 3);
}

#[test]
fn inline_tui_honors_configured_max_rows_without_20_row_cap() {
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let cancel = AtomicBool::new(false);
    let sql = "SELECT i AS n FROM range(35) t(i)";
    let out = Arc::new(local.execute(sql, false, &cancel).unwrap());

    let run_with_max_rows = |override_max_rows: Option<usize>| -> String {
        let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
        settings.editor.history_file = None;
        if let Some(limit) = override_max_rows {
            settings.render.max_rows = limit;
        }
        let mut app = WorkbenchApp::new(
            "local:memory/default".to_owned(),
            "local".to_owned(),
            vec!["sample".to_owned()],
            local.catalog_snapshot(),
            settings,
        );
        let _ = app.take_pending_scrollback(120);
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.to_owned(),
                output: Arc::clone(&out),
                plan_only: false,
                catalog: None,
                connection_label: app.connection_label.clone(),
                catalogs: app.catalogs.clone(),
            },
            10,
        );
        app.take_pending_scrollback(120)
            .into_iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    };

    let text40 = run_with_max_rows(None);
    assert!(text40.contains("34"), "{text40}");
    assert!(!text40.contains("omitted"), "{text40}");

    let text30 = run_with_max_rows(Some(30));
    assert!(text30.contains("35 rows (showing 30)"), "{text30}");
    assert!(text30.contains("·"), "{text30}");
}
