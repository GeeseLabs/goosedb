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
use api::repl::helper::CatalogSnapshot;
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
        None,
    );
    (app, local)
}

#[test]
fn repl_renders_clean_stream_layout_and_toggles_catalog_and_theme() {
    let (mut app, _) = sample_app();
    // Default layout is spacious REPL stream (Catalog sidebar hidden by default).
    assert!(!app.catalog.visible);
    assert_eq!(app.focus, FocusPane::Prompt);
    let screen = render_text(&mut app, 120, 34);
    assert!(screen.contains("GooseDB"), "{screen}");
    assert!(screen.contains("local:memory/default"), "{screen}");
    assert!(screen.contains("goose>"), "{screen}");
    assert!(!screen.contains("CATALOG"), "{screen}");

    // Toggle Catalog drawer on with Ctrl+B.
    app.handle_key(ctrl('b'), 10);
    assert!(app.catalog.visible);
    assert_eq!(app.focus, FocusPane::Catalog);
    let with_side = render_text(&mut app, 120, 34);
    assert!(with_side.contains("CATALOG"), "{with_side}");

    // Cycle theme with Ctrl+T.
    assert_eq!(app.theme_kind, ThemeKind::StudioDark);
    app.handle_key(ctrl('t'), 20);
    assert_eq!(app.theme_kind, ThemeKind::PaperLight);
    app.handle_key(ctrl('t'), 30);
    assert_eq!(app.theme_kind, ThemeKind::StudioDark);
}

#[test]
fn repl_enter_auto_continues_incomplete_sql_and_runs_complete_sql_with_completions() {
    let (mut app, _) = sample_app();

    // Typing `.` auto-opens the dot-command completion menu with descriptions.
    app.handle_key(key(KeyCode::Char('.')), 10);
    assert!(app.editor.completion.is_some());
    let menu_screen = render_text(&mut app, 120, 34);
    assert!(menu_screen.contains("Completions"), "{menu_screen}");
    assert!(menu_screen.contains(".catalogs"), "{menu_screen}");
    assert!(menu_screen.contains(".tables"), "{menu_screen}");
    app.handle_key(key(KeyCode::Esc), 20);
    app.editor.clear();

    // Incomplete SQL + Enter auto-continues on next line with aligned `-> ` prompt.
    app.handle_paste("SELECT *");
    app.handle_key(key(KeyCode::Enter), 30);
    assert_eq!(app.editor.line_count(), 2);
    assert!(app.drain_requests().is_empty());
    let cont_screen = render_text(&mut app, 120, 34);
    assert!(cont_screen.contains("-> "), "{cont_screen}");

    // Shift+Enter also inserts newline.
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
fn inline_transcript_result_and_ctrl_o_inspector_cell_and_export_work() {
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

    // Live 2-line telemetry instrument renders determinate bar, ETA, splits, CPU %, MB/s, rows/s,
    // and spill.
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
    let running_screen = render_text(&mut app, 120, 34);
    assert!(running_screen.contains("scan 50%"), "{running_screen}");
    assert!(running_screen.contains("eta 2s"), "{running_screen}");
    assert!(running_screen.contains("1/2 splits"), "{running_screen}");
    assert!(running_screen.contains("cpu "), "{running_screen}");
    assert!(running_screen.contains("MB/s"), "{running_screen}");
    assert!(running_screen.contains("rows/s"), "{running_screen}");
    assert!(running_screen.contains("spill "), "{running_screen}");
    assert!(
        running_screen.contains("Ctrl+C to cancel"),
        "{running_screen}"
    );

    // Deliver completed QueryOutput -> renders inline Swiss-hairline table in transcript!
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        2_500_000_000,
    );
    assert_eq!(app.status, StatusKind::Ready);
    let inline_screen = render_text(&mut app, 120, 34);
    assert!(inline_screen.contains("5 rows"), "{inline_screen}");
    assert!(inline_screen.contains("item_1"), "{inline_screen}");
    assert!(inline_screen.contains("NULL"), "{inline_screen}");

    // Press Ctrl+O to open the interactive Result / Plan / Profile Inspector overlay.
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

    // Export full result to JSONL via 'x' inside Inspector.
    let tmp =
        std::env::temp_dir().join(format!("goose-tui-export-{}.jsonl", goose_io::new_run_id()));
    app.handle_key(key(KeyCode::Char('x')), 2_680_000_000);
    assert!(matches!(app.modal, Some(Modal::Export { .. })));
    app.handle_key(key(KeyCode::Tab), 2_690_000_000);
    app.handle_key(key(KeyCode::Tab), 2_700_000_000);
    if let Some(Modal::Export { path, .. }) = &mut app.modal {
        *path = tmp.display().to_string();
    }
    app.handle_key(key(KeyCode::Enter), 2_710_000_000);
    assert!(app.modal.is_none());
    let exported = std::fs::read_to_string(&tmp).unwrap();
    assert_eq!(exported.lines().count(), 5, "{exported}");
    assert!(exported.contains("\"item_1\""), "{exported}");
    std::fs::remove_file(tmp).unwrap();
}

#[test]
fn catalog_drawer_filters_and_previews_into_repl_stream() {
    let snapshot = CatalogSnapshot::new(
        vec!["lake".to_owned()],
        [(
            "lake.sales.orders".to_owned(),
            vec!["order_id".to_owned(), "amount".to_owned()],
        )],
    );
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;
    let mut app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["lake".to_owned()],
        snapshot,
        settings,
        None,
    );

    // Open Catalog with Ctrl+B, filter for "orders".
    app.handle_key(ctrl('b'), 10);
    assert_eq!(app.focus, FocusPane::Catalog);
    app.handle_key(key(KeyCode::Char('/')), 20);
    for ch in "orders".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 30);
    }
    app.handle_key(key(KeyCode::Enter), 40);

    while app
        .catalog
        .selected_row()
        .is_some_and(|r| r.label != "orders")
    {
        app.handle_key(key(KeyCode::Down), 50);
    }
    app.handle_key(key(KeyCode::Char('i')), 60);
    assert_eq!(app.focus, FocusPane::Prompt);
    assert_eq!(app.editor.text(), "lake.sales.orders");

    // BackTab switches focus back to open Catalog, Enter previews directly into REPL.
    app.handle_key(key(KeyCode::BackTab), 70);
    assert_eq!(app.focus, FocusPane::Catalog);
    app.handle_key(key(KeyCode::Enter), 80);
    assert_eq!(app.focus, FocusPane::Prompt);
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    assert!(matches!(
        &reqs[0],
        BackendRequest::Execute { sql, .. } if sql == "SELECT * FROM lake.sales.orders LIMIT 100;"
    ));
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
fn ghost_history_hint_dot_commands_and_exit_shortcuts_work() {
    let (mut app, _) = sample_app();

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

    // `.set color off` switches theme to Mono.
    app.editor.set_text(".set color off");
    app.handle_key(key(KeyCode::Enter), 10);
    assert_eq!(app.theme_kind, ThemeKind::Mono);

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
        None,
        ThemeKind::PaperLight,
    );
    assert_eq!(light_app.theme_kind, ThemeKind::PaperLight);
    let screen = render_text(&mut light_app, 100, 28);
    assert!(screen.contains("GooseDB"), "{screen}");
}

#[test]
fn hierarchical_completion_drills_down_and_steps_back_in_popup() {
    let (mut app, _) = sample_app();

    // Level 1: `SELECT * FROM ` + Tab shows top-level `sample.` namespace instead of flattened
    // tables.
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

    // Accepting `sample.` immediately expands level 2 (`sample.tpch.`).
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

    // Expanding `tpch.` with Enter immediately opens level 3 tables under `sample.tpch.`.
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

    // Pressing Left steps back up from `sample.tpch.` to `sample.`.
    app.handle_key(key(KeyCode::Left), 40);
    assert_eq!(app.editor.text(), "SELECT * FROM sample.");
    let popup_back = app
        .editor
        .completion
        .as_ref()
        .expect("should remain open at parent level");
    assert_eq!(popup_back.scope, "sample.");

    // Hierarchical dot-command drill-down: `.set` -> Right -> keys -> `format` -> values -> Left
    // back.
    app.editor.clear();
    app.handle_paste(".set");
    app.handle_key(key(KeyCode::Tab), 50);
    // `.set` and `.settings` both match, with `.set` selected first; Right drills into `.set `.
    app.handle_key(key(KeyCode::Right), 55);
    assert_eq!(app.editor.text(), ".set ");
    let set_popup = app
        .editor
        .completion
        .as_ref()
        .expect(".set should expand keys");
    assert_eq!(set_popup.scope, ".set");
    app.handle_key(key(KeyCode::Enter), 60);
    assert_eq!(app.editor.text(), ".set format ");
    let fmt_popup = app
        .editor
        .completion
        .as_ref()
        .expect(".set format should expand values");
    assert_eq!(fmt_popup.scope, ".set format");
    assert!(
        fmt_popup
            .items
            .iter()
            .any(|item| item.replacement == "markdown")
    );
    app.handle_key(key(KeyCode::Left), 70);
    assert_eq!(app.editor.text(), ".set ");
    assert_eq!(
        app.editor.completion.as_ref().map(|p| p.scope.as_str()),
        Some(".set")
    );
}

#[test]
fn inline_mode_flushes_scrollback_incrementally_and_tracks_overlay_height() {
    assert!(has_dsr_cursor_reply(b"\x1b[12;1R"));
    assert!(has_dsr_cursor_reply(
        b"\x1b]11;rgb:ffff/ffff/ffff\x07\x1b[24;1R"
    ));
    assert!(!has_dsr_cursor_reply(b"plain text"));

    let (mut app, local) = sample_app();

    // Default inline theme lets the terminal's own background show through until manually toggled.
    assert_eq!(app.inline_theme().bg, ratatui::style::Color::Reset);
    app.handle_key(ctrl('t'), 5);
    assert_ne!(app.inline_theme().bg, ratatui::style::Color::Reset);
    app.handle_key(ctrl('t'), 6);
    assert_eq!(app.inline_theme().bg, ratatui::style::Color::Reset);

    // First scrollback drain emits the banner once; subsequent drain is empty.
    let banner = app.take_pending_scrollback(100);
    let banner_text: String = banner
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(banner_text.contains("GooseDB"), "{banner_text}");
    assert!(app.take_pending_scrollback(100).is_empty());

    // Normal prompt needs compact 4-row inline viewport.
    assert_eq!(app.inline_viewport_height(30), 4);

    // Opening completion menu expands the inline viewport.
    app.handle_key(key(KeyCode::Char('.')), 10);
    let expanded_h = app.inline_viewport_height(30);
    assert!(
        expanded_h > 4,
        "expected expanded inline height, got {expanded_h}"
    );

    // Render inline viewport into a TestBackend sized to `expanded_h`.
    let backend = TestBackend::new(100, expanded_h);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.render_inline(frame)).unwrap();
    let buf = terminal.backend().buffer();
    let mut inline_screen = String::new();
    for y in 0..expanded_h {
        for x in 0..100 {
            inline_screen.push_str(buf[(x, y)].symbol());
        }
        inline_screen.push('\n');
    }
    assert!(inline_screen.contains("Completions"), "{inline_screen}");
    assert!(inline_screen.contains("GOOSE"), "{inline_screen}");
    app.handle_key(key(KeyCode::Esc), 15);
    app.editor.clear();
    assert_eq!(app.inline_viewport_height(30), 4);

    // Running query flushes only its SQL echo first, shows progress inline, then flushes the table
    // once.
    let cancel = AtomicBool::new(false);
    let sql = "SELECT 42 AS answer;";
    let output = Arc::new(local.execute("SELECT 42 AS answer", true, &cancel).unwrap());
    app.editor.set_text(sql);
    app.handle_key(key(KeyCode::Enter), 20);
    let _ = app.drain_requests();
    assert_eq!(app.inline_viewport_height(30), 6); // 2 running rows + 4 composer/chrome rows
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
            table_pattern: None,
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
    assert_eq!(app.inline_viewport_height(30), 4);

    // Ctrl+O Inspector and Ctrl+B Catalog expand inline viewport cleanly without alt-screen.
    app.handle_key(ctrl('o'), 40);
    let inspector_h = app.inline_viewport_height(30);
    assert!(inspector_h >= 12, "inspector_h={inspector_h}");
    let insp_backend = TestBackend::new(100, inspector_h);
    let mut insp_term = Terminal::new(insp_backend).unwrap();
    insp_term.draw(|frame| app.render_inline(frame)).unwrap();
    let insp_buf = insp_term.backend().buffer();
    let mut insp_screen = String::new();
    for y in 0..inspector_h {
        for x in 0..100 {
            insp_screen.push_str(insp_buf[(x, y)].symbol());
        }
        insp_screen.push('\n');
    }
    assert!(insp_screen.contains("RESULT INSPECTOR"), "{insp_screen}");
    assert!(
        insp_screen.contains("❯ SELECT 42 AS answer;"),
        "{insp_screen}"
    );
    assert!(insp_screen.contains("42"), "{insp_screen}");
    app.handle_key(key(KeyCode::Esc), 50);
    assert_eq!(app.inline_viewport_height(30), 4);

    app.handle_key(ctrl('b'), 60);
    assert!(app.inline_viewport_height(30) >= 12);
    app.handle_key(ctrl('b'), 70);
    assert_eq!(app.inline_viewport_height(30), 4);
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
fn inline_table_renders_rounded_box_waterfill_head_tail_elision_and_empty_state() {
    let (mut app, local) = sample_app();
    let _ = app.take_pending_scrollback(100);
    let cancel = AtomicBool::new(false);

    // 1. 50-row result uses head + `·` elision + tail preview inside rounded box borders (default
    //    cap is 40).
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
            table_pattern: None,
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
        "water-filling should not artificially cap wide column at 32 chars:\n{rendered}"
    );
    assert!(
        rendered.contains("row_value_with_extra_description_beyond_32_chars_50"),
        "tail preview should include last row:\n{rendered}"
    );
    assert!(rendered.contains("50 rows (showing 40)"), "{rendered}");
    assert!(rendered.contains("·"), "{rendered}");

    // 2. 0-row result renders centered `(0 rows)` cleanly inside rounded frame.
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
            table_pattern: None,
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

    // 3. Typing `.history` char-by-char (with completion open) + single Enter runs `.history`
    //    immediately and prints the previous SQL entries.
    for ch in ".history".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 50);
    }
    assert!(app.editor.completion.is_some());
    app.handle_key(key(KeyCode::Enter), 60);
    assert!(app.editor.is_empty());
    let hist_out: String = app
        .take_pending_scrollback(100)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(hist_out.contains("❯ .history"), "{hist_out}");
    assert!(hist_out.contains("   1  SELECT i AS id"), "{hist_out}");
    assert!(
        hist_out.contains("   2  SELECT 1 AS id, 'x' AS label WHERE false;"),
        "{hist_out}"
    );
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
                table_pattern: None,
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

    // 1. Standard EXPLAIN renders rounded section cards, left rails, arrows, and wraps long lines
    //    without truncating expressions.
    let explain_sql = "EXPLAIN SELECT a, COUNT(*) AS cnt, SUM(b) FROM (VALUES (1, 10), (2, 20)) AS t(a, b) WHERE b > 5 GROUP BY a ORDER BY cnt DESC LIMIT 10;";
    let standard = run_plan(&mut app, explain_sql, 72);
    assert!(standard.contains("╭─ Optimized Logical Plan"), "{standard}");
    assert!(standard.contains("╭─ Physical Plan"), "{standard}");
    assert!(standard.contains("╭─ Physical alternatives"), "{standard}");
    assert!(standard.contains("╰─"), "{standard}");
    assert!(
        standard.contains("\n\n  ╭─ Physical Plan"),
        "expected blank spacing between EXPLAIN cards:\n{standard}"
    );
    assert!(standard.contains("→ BoundedHeap"), "{standard}");
    assert!(standard.contains("✓ Plan ·"), "{standard}");
    assert!(!standard.contains("== Physical Plan =="), "{standard}");
    assert!(
        !standard.contains('…'),
        "plan lines should wrap, not clip:\n{standard}"
    );

    // 2. EXPLAIN ANALYZE renders Execution Profile card + spaced Summary card.
    let analyze_sql = "EXPLAIN ANALYZE SELECT a, COUNT(*) AS cnt FROM (VALUES (1, 10), (1, 20)) AS t(a, b) GROUP BY a;";
    let analyze = run_plan(&mut app, analyze_sql, 88);
    assert!(analyze.contains("╭─ Execution Profile"), "{analyze}");
    assert!(analyze.contains("\n\n  ╭─ Summary"), "{analyze}");
    assert!(analyze.contains("Output rows:"), "{analyze}");
    assert!(analyze.contains("✓ Execution Profile ·"), "{analyze}");

    // 3. EXPLAIN FORMAT JSON pretty-prints inside a rounded JSON card.
    let json_sql = "EXPLAIN FORMAT JSON SELECT 1;";
    let json_out = run_plan(&mut app, json_sql, 88);
    assert!(json_out.contains("╭─ Explain · JSON"), "{json_out}");
    assert!(json_out.contains("\"operator\": \"Explain\""), "{json_out}");
    assert!(json_out.contains("✓ Plan (JSON) ·"), "{json_out}");
    assert!(
        json_out.lines().count() > 8,
        "JSON should be pretty-printed:\n{json_out}"
    );
}

#[test]
fn prompt_reflects_embedded_and_remote_catalog_and_namespace_and_dot_use() {
    let (mut app, _) = sample_app();

    // Default embedded prompt is `goose>`.
    assert!(render_text(&mut app, 100, 20).contains(" goose> "));

    // Non-default embedded catalog and namespace show `goose (lake)>` / `goose (lake.analytics)>`.
    app.connection_label = "local:memory/lake".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" goose (lake)> "));

    app.connection_label = "local:memory/lake.analytics".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" goose (lake.analytics)> "));

    // Connected remote coordinator shows `goose [prod:8080]>` or `goose [prod:8080:lake]>`.
    app.connection_label = "remote:prod:8080/default".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" goose [prod:8080]> "));

    app.connection_label = "remote:prod:8080/lake".to_owned();
    assert!(render_text(&mut app, 100, 20).contains(" goose [prod:8080:lake]> "));

    // `.use Lake.Analytics` folds unquoted identifiers without spurious double quotes, while
    // explicit double-quoted identifiers preserve case and special characters.
    app.editor.set_text(".use Lake.Analytics");
    app.handle_key(key(KeyCode::Enter), 10);
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    match &reqs[0] {
        BackendRequest::Execute { sql, .. } => {
            assert_eq!(sql, "USE lake.analytics");
        }
        other => panic!("expected Execute request, got {other:?}"),
    }
    app.handle_backend_event(
        BackendEvent::Message {
            text: "Active catalog: lake.analytics".to_owned(),
            catalog: None,
            connection_label: "local:memory/lake.analytics".to_owned(),
            catalogs: vec![],
        },
        20,
    );

    app.editor.set_text(".use \"My-Cat\".Analytics");
    app.handle_key(key(KeyCode::Enter), 30);
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    match &reqs[0] {
        BackendRequest::Execute { sql, .. } => {
            assert_eq!(sql, "USE \"My-Cat\".analytics");
        }
        other => panic!("expected Execute request, got {other:?}"),
    }
}

fn finish(app: &mut WorkbenchApp, output: Option<Arc<api::output::QueryOutput>>, sql: &str) {
    let label = "local:memory/default".to_owned();
    let event = match output {
        Some(output) => BackendEvent::QueryFinished {
            sql: sql.to_owned(),
            output,
            table_pattern: None,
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
        .map(|request| match request {
            BackendRequest::Execute { sql, plan_only, .. } => (sql, plan_only),
            other => panic!("expected Execute request, got {other:?}"),
        })
        .collect()
}

#[test]
fn submissions_that_mix_commands_and_sql_run_in_order() {
    let (mut app, local) = sample_app();
    let dir = tempfile::tempdir().unwrap();

    // TUI editor submissions fail closed when mixing dot-commands with SQL or multiple
    // dot-commands.
    for mixed in [
        ".timer on\nSELECT 1;\n.use sample\nSELECT\n  2;",
        ".timer on\nDELETE FROM t;",
        ".clear\nSELECT 1;",
        ".connect unreachable\nDROP TABLE users;",
        "INSERT INTO archive SELECT * FROM live;\nDROP TABLE live;\n.timer on",
        ".timer on\nSELECT 1\\G -- note\n.use staging;\nDROP TABLE users;",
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
    assert_eq!(
        app.history.len(),
        before_len,
        "mixed batch with \\c must not persist to history"
    );
    assert!(app.drain_requests().is_empty());

    // `.read` scripts still execute dot-commands and SQL in order and respect plan-only (F6).
    let mixed_script = dir.path().join("mixed.sql");
    std::fs::write(
        &mixed_script,
        ".timer on\nSELECT 1;\n.use sample\nSELECT\n  2;\n",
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

    // EOF `$amount` inside a `.read` script must not panic when scanned.
    let param_script = dir.path().join("param.sql");
    std::fs::write(&param_script, ".timer on\nSELECT $amount;\n").unwrap();
    app.editor
        .set_text(&format!(".read {}", param_script.display()));
    app.submit_editor(false, 35);
    assert_eq!(
        submitted_sql(&mut app),
        [("SELECT $amount".to_owned(), false)]
    );
    finish(&mut app, None, "");

    // Inline `.output` after a semicolon or block comment is SQL, never a meta-command.
    let untouched = dir.path().join("report.txt");
    for inline_out in [
        format!("SELECT 1; .output {};", untouched.display()),
        format!("SELECT 1;\n/* note */ .output {};", untouched.display()),
    ] {
        app.editor.set_text(&inline_out);
        app.submit_editor(false, 36);
        assert!(
            !untouched.exists(),
            "inline SQL text must not open output file: {inline_out}"
        );
        let _ = app.drain_requests();
        finish(&mut app, None, "");
    }

    // Plan-only (F6) rejects mutating dot-commands (`.output`, `.config export`, `.set
    // history_file`).
    let f6_out = dir.path().join("f6.txt");
    for cmd in [
        format!(".output {}", f6_out.display()),
        format!(".config export {}", f6_out.display()),
        format!(".set history_file {}", f6_out.display()),
    ] {
        app.editor.set_text(&cmd);
        app.submit_editor(true, 45);
        assert!(!f6_out.exists(), "F6 must not touch disk for: {cmd}");
        assert!(app.drain_requests().is_empty(), "F6 must block: {cmd}");
    }

    // Read-only bare `.workspace` / `.settings` under F6 dispatch with `plan_only = false` and
    // `allow_meta = true`, while trailing `; DROP ...` statements on the same line are rejected.
    for readonly_meta in [".workspace", ".settings"] {
        app.editor.set_text(readonly_meta);
        app.submit_editor(true, 46);
        let reqs = app.drain_requests();
        assert!(
            matches!(
                &reqs[..],
                [BackendRequest::Execute { sql, plan_only: false, allow_meta: true, .. }] if sql == readonly_meta
            ),
            "bare {readonly_meta} under F6: {reqs:?}"
        );
        finish(&mut app, None, "");
    }
    app.editor.set_text(".settings catalog; DROP TABLE users;");
    app.submit_editor(true, 46);
    assert_eq!(app.status, StatusKind::Error);
    assert!(
        app.drain_requests().is_empty(),
        "F6 must reject trailing SQL glued onto .settings"
    );

    // Inline `.workspace save` (single-line or multiline) after a semicolon is rejected in the
    // editor before dispatching any SQL statement.
    let ws_out = dir.path().join("out.toml");
    for inline_ws in [
        format!("SELECT 1; .workspace save {};", ws_out.display()),
        format!("SELECT 1; .workspace save\n{};", ws_out.display()),
    ] {
        app.editor.set_text(&inline_ws);
        app.submit_editor(false, 47);
        assert_eq!(app.status, StatusKind::Error, "{inline_ws}");
        assert!(
            app.drain_requests().is_empty(),
            "inline workspace command must be rejected before dispatching SQL: {inline_ws}"
        );
    }

    // Failed child `.read` aborts enclosing `.read` batch instead of running follow-up DROP.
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
    assert!(
        app.drain_requests().is_empty(),
        "failed child .read must abort enclosing batch before DROP TABLE live"
    );

    // Commented `USE memory -- example; DROP TABLE users;` in a script stays one declaration
    // without splitting out the commented DROP.
    let comment_decl = dir.path().join("comment_decl.sql");
    std::fs::write(&comment_decl, "USE memory -- example; DROP TABLE users;\n").unwrap();
    app.editor
        .set_text(&format!(".read {}", comment_decl.display()));
    app.submit_editor(false, 49);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    assert!(
        app.drain_requests().is_empty(),
        "commented semicolon after USE must not split out DROP TABLE"
    );

    // Expanded `\G -- note` inside `.read` lets `.use staging;` parse as Meta and abort DROP on
    // failure.
    let expanded_script = dir.path().join("expanded.sql");
    std::fs::write(
        &expanded_script,
        ".timer on\nSELECT 1\\G -- note\n.use staging;\nDROP TABLE users;\n",
    )
    .unwrap();
    app.editor
        .set_text(&format!(".read {}", expanded_script.display()));
    app.submit_editor(false, 49);
    let reqs = app.drain_requests();
    assert!(
        matches!(&reqs[..], [BackendRequest::Execute { sql, .. }] if sql == "SELECT 1"),
        "expected SELECT 1 before .use staging: {reqs:?}"
    );
    finish(&mut app, None, "");
    let reqs = app.drain_requests();
    assert!(
        matches!(&reqs[..], [BackendRequest::Execute { sql, .. }] if sql.to_ascii_uppercase().starts_with("USE ")),
        "expected .use staging as separate USE command: {reqs:?}"
    );
    app.handle_backend_event(
        BackendEvent::Error {
            message: "unknown catalog staging".to_owned(),
            interrupted: false,
        },
        50,
    );
    assert!(
        app.drain_requests().is_empty(),
        "failed .use after \\G -- note must abort queued DROP TABLE"
    );

    // Ctrl+C immediately cancels both queued follow-ups AND unsent `pending_requests` queued by
    // a racing completion in the same tick.
    let cancel_script = dir.path().join("cancel.sql");
    std::fs::write(&cancel_script, "SELECT 1;\nDROP TABLE users;\n").unwrap();
    app.editor
        .set_text(&format!(".read {}", cancel_script.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    app.handle_key(
        crossterm::event::KeyEvent::new(
            KeyCode::Char('c'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        50,
    );
    assert!(
        app.drain_requests().is_empty(),
        "Ctrl+C must drop unsent pending_requests (DROP TABLE) before dispatch"
    );
    assert_eq!(app.status, StatusKind::Cancelled);

    // Ctrl+Q also drops unsent `pending_requests` and clears queued script entries on exit.
    app.editor
        .set_text(&format!(".read {}", cancel_script.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    app.handle_key(
        crossterm::event::KeyEvent::new(
            KeyCode::Char('q'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        50,
    );
    assert!(app.should_quit);
    assert!(
        app.drain_requests().is_empty(),
        "Ctrl+Q must drop unsent pending_requests (DROP TABLE) before exiting"
    );
    app.should_quit = false;
    app.status = StatusKind::Ready;

    // AI normalization revalidates stripped statements (catching `;.timer on\nSELECT 1;` and
    // `;USE memory\nSELECT 1;`).
    assert!(api::tui::extract_generated_sql(";.timer on\nSELECT 1;").is_err());
    assert!(api::tui::extract_generated_sql(";\n.workspace save out.toml\nSELECT 1;").is_err());
    assert!(api::tui::extract_generated_sql(";USE memory\nSELECT 1;").is_err());
    assert_eq!(
        api::tui::extract_generated_sql("; SELECT 1;").unwrap(),
        "SELECT 1;"
    );
    let commented_ai = api::tui::extract_generated_sql("SELECT 1 -- note").unwrap();
    assert_eq!(commented_ai, "SELECT 1 -- note\n;");
    assert!(api::repl::lexer::is_complete(&commented_ai));

    // Editor rejects SQL + inline commented dot-command before dispatching any SQL statement.
    app.editor.set_text("DELETE FROM t; /* note */ .timer on;");
    app.submit_editor(false, 50);
    assert_eq!(app.status, StatusKind::Error);
    assert!(
        app.drain_requests().is_empty(),
        "DELETE FROM t must not be dispatched when trailing inline dot-command is present"
    );

    // F6 plan-only blocks side-effecting `.perf off` while permitting read-only `.workspace show`.
    app.editor.set_text(".perf off");
    app.submit_editor(true, 50);
    assert_eq!(app.status, StatusKind::Error);
    assert!(app.drain_requests().is_empty());

    app.editor.set_text(".workspace show");
    app.submit_editor(true, 50);
    let ws_reqs = app.drain_requests();
    assert_eq!(ws_reqs.len(), 1, "read-only .workspace show allowed in F6");
    app.handle_backend_event(
        BackendEvent::Message {
            text: "workspace".to_owned(),
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        50,
    );

    // Catalog refresh (`r` in Catalog pane) is tracked as in-flight so concurrent SQL cannot queue
    // behind it, and Ctrl+C cancels it cleanly.
    app.focus = FocusPane::Catalog;
    app.handle_key(key(KeyCode::Char('r')), 50);
    let refresh_reqs = app.drain_requests();
    assert!(matches!(
        &refresh_reqs[..],
        [BackendRequest::RefreshCatalog]
    ));
    app.focus = FocusPane::Prompt;
    app.editor.set_text("SELECT 1;");
    app.submit_editor(false, 50);
    assert!(
        app.drain_requests().is_empty(),
        "submit_editor must not queue SQL behind an in-flight RefreshCatalog"
    );
    app.handle_key(
        crossterm::event::KeyEvent::new(
            KeyCode::Char('c'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        50,
    );
    assert!(app.take_cancel_request());
    app.handle_backend_event(
        BackendEvent::CatalogRefreshed {
            snapshot: local.catalog_snapshot(),
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        50,
    );

    // Rejected inline `\c` inside `.read` aborts subsequent statements in TUI mode.
    let inline_meta_script = dir.path().join("inline_meta.sql");
    std::fs::write(
        &inline_meta_script,
        "SELECT 1; \\c other.goose; DROP TABLE users;\n",
    )
    .unwrap();
    app.editor
        .set_text(&format!(".read {}", inline_meta_script.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    finish(&mut app, None, "");
    let meta_reqs = app.drain_requests();
    assert!(
        matches!(&meta_reqs[..], [BackendRequest::Execute { sql, .. }] if sql.contains("\\c")),
        "{meta_reqs:?}"
    );
    app.handle_backend_event(
        BackendEvent::Error {
            message: "Unexpected REPL command in SQL statement: \\c other.goose".to_owned(),
            interrupted: false,
        },
        50,
    );
    assert!(
        app.drain_requests().is_empty(),
        "rejected inline \\c inside .read must abort queued DROP TABLE"
    );

    // Nested `.read` failure state is tracked per frame: a parent SQL error followed by a
    // successful child `.read` must not abort remaining parent statements on child PopDepth.
    let ok_child = dir.path().join("ok_child.sql");
    std::fs::write(&ok_child, "SELECT 2;\n").unwrap();
    let parent_err_then_child = dir.path().join("parent_err.sql");
    std::fs::write(
        &parent_err_then_child,
        format!("SELECT bad_col;\n.read {}\nSELECT 3;\n", ok_child.display()),
    )
    .unwrap();
    app.editor
        .set_text(&format!(".read {}", parent_err_then_child.display()));
    app.submit_editor(false, 50);
    assert_eq!(app.drain_requests().len(), 1);
    app.handle_backend_event(
        BackendEvent::Error {
            message: "column bad_col not found".to_owned(),
            interrupted: false,
        },
        50,
    );
    let child_reqs = app.drain_requests();
    assert!(
        matches!(&child_reqs[..], [BackendRequest::Execute { sql, .. }] if sql == "SELECT 2"),
        "expected child SELECT 2 after parent SQL error: {child_reqs:?}"
    );
    finish(&mut app, None, "");
    let tail_reqs = app.drain_requests();
    assert!(
        matches!(&tail_reqs[..], [BackendRequest::Execute { sql, .. }] if sql == "SELECT 3"),
        "successful child .read must not discard remaining parent SELECT 3: {tail_reqs:?}"
    );
    finish(&mut app, None, "");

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

    // Commented `/* switch */ USE missing;`, `# header\nUSE missing;`, `// header\nUSE missing;`,
    // `.workspace load missing.toml`, and `.connect` inside `.read` abort queued follow-up writes.
    for (idx, body) in [
        "/* switch */ USE missing;\nDROP TABLE users;\n",
        "# header\nUSE missing;\nDROP TABLE users;\n",
        "// header\nUSE missing;\nDROP TABLE users;\n",
        ".workspace load missing.toml\nDROP TABLE users;\n",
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
        assert!(
            app.drain_requests().is_empty(),
            "failed context switch must abort remaining queue: {body}"
        );
    }

    // `.clear` resets status to Ready cleanly.
    app.editor.set_text(".clear");
    app.submit_editor(false, 60);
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
        "expected expanded output for trailing-comment \\G script:\n{rendered}"
    );
}

#[test]
fn connecting_forgets_the_result_that_perf_export_would_write() {
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("report.html");
    let export = format!(".perf export {}", report.display());
    let (mut app, local) = sample_app();
    let sql = "SELECT 42 AS answer";
    let output = Arc::new(local.execute(sql, true, &AtomicBool::new(false)).unwrap());

    for (connect, exported) in [(false, true), (true, false)] {
        app.editor.set_text(sql);
        app.submit_editor(false, 10);
        app.drain_requests();
        finish(&mut app, Some(output.clone()), sql);
        if connect {
            assert_eq!(app.grid.total_rows, 1);
            assert!(!app.last_sql.is_empty());
            app.editor.set_text(".connect :memory:");
            app.submit_editor(false, 30);
            assert!(matches!(
                &app.drain_requests()[..],
                [BackendRequest::Connect { .. }]
            ));
            finish(&mut app, None, "");
            assert_eq!(app.grid.total_rows, 0, "grid must clear on reconnect");
            assert!(app.last_sql.is_empty(), "last_sql must clear on reconnect");
            assert!(
                !app.explore.is_explorable(),
                "explore pipeline must clear on reconnect"
            );
        }
        app.editor.set_text(&export);
        app.submit_editor(false, 40);
        assert_eq!(report.exists(), exported);
        let _ = std::fs::remove_file(&report);
    }
}

#[test]
fn lexer_handles_multibyte_utf8_dollar_quotes_without_panicking() {
    use api::repl::lexer::ends_with_expanded_terminator;
    use api::repl::lexer::is_complete;
    use api::repl::lexer::split_statements;

    let sql = "SELECT $$中文;分号$$ AS a; SELECT $tag$日本語; 🦆$tag$ AS b;";
    assert!(is_complete(sql));
    let slices = split_statements(sql);
    assert_eq!(slices.len(), 2);
    assert_eq!(&sql[slices[0].range.clone()], "SELECT $$中文;分号$$ AS a");
    assert_eq!(
        sql[slices[1].range.clone()].trim(),
        "SELECT $tag$日本語; 🦆$tag$ AS b"
    );

    assert!(!is_complete("SELECT $$未闭合中文"));
    assert!(ends_with_expanded_terminator("SELECT $$中文\\G$$\\G"));
    assert!(!ends_with_expanded_terminator("SELECT $$中文\\G"));
}

#[test]
fn catalog_actions_while_running_do_not_orphan_running_turn_or_stall_scrollback() {
    let (mut app, _local) = sample_app();
    // Open catalog sidebar and select a table row.
    app.catalog.visible = true;
    app.editor.set_text("SELECT 1;");
    app.handle_key(key(KeyCode::Enter), 10);
    assert!(app.is_running());
    let first_reqs = app.drain_requests();
    assert_eq!(first_reqs.len(), 1);

    // Triggering catalog refresh/preview/describe/summarize while running must be ignored.
    app.focus = FocusPane::Catalog;
    for code in [
        KeyCode::Char('r'),
        KeyCode::Enter,
        KeyCode::Char('d'),
        KeyCode::Char('s'),
    ] {
        app.focus = FocusPane::Catalog;
        app.handle_key(key(code), 20);
        assert!(
            app.drain_requests().is_empty(),
            "catalog key {code:?} must not enqueue while running"
        );
    }

    // Completing the original query finishes the sole Running turn and unblocks scrollback.
    app.handle_backend_event(
        BackendEvent::Message {
            text: "ok".to_owned(),
            catalog: None,
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec![],
        },
        30,
    );
    assert!(!app.is_running());
    let lines = app.take_pending_scrollback(80);
    assert!(!lines.is_empty());
    // Follow-up completed turn also flushes to scrollback (no stuck Running turn).
    app.focus = FocusPane::Prompt;
    app.editor.set_text("SELECT 2;");
    app.handle_key(key(KeyCode::Enter), 40);
    assert_eq!(app.drain_requests().len(), 1);
    app.handle_backend_event(
        BackendEvent::Message {
            text: "2".to_owned(),
            catalog: None,
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec![],
        },
        50,
    );
    let next_lines = app.take_pending_scrollback(80);
    assert!(
        next_lines
            .iter()
            .any(|l| l.to_string().contains("SELECT 2;")),
        "scrollback stalled after running turn completed"
    );
}

#[test]
fn tui_dot_commands_control_format_headers_timing_expanded_maxrows_output_once_and_read() {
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
                    table_pattern,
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
                            table_pattern,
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

    // 1. `.maxrows 0` / `.maxrows off` disables truncation (all 25 rows rendered).
    app.editor.set_text(".maxrows 0");
    app.handle_key(key(KeyCode::Enter), 10);
    let _ = app.take_pending_scrollback(120);
    app.editor
        .set_text("SELECT i AS id FROM generate_series(1, 25) s(i) ORDER BY i;");
    app.handle_key(key(KeyCode::Enter), 20);
    let all_rows = drive(&mut app, 30);
    assert!(all_rows.contains("25 rows"), "{all_rows}");
    assert!(!all_rows.contains("(showing "), "{all_rows}");
    assert!(all_rows.contains("15"), "{all_rows}");

    // 2. `.headers off` omits column header names in box mode, and `.timing on` shows elapsed ms.
    app.editor.set_text(".headers off");
    app.handle_key(key(KeyCode::Enter), 40);
    app.editor.set_text(".timing on");
    app.handle_key(key(KeyCode::Enter), 50);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT 99 AS hidden_col_header;");
    app.handle_key(key(KeyCode::Enter), 60);
    let no_hdr = drive(&mut app, 70);
    assert!(no_hdr.contains("99"), "{no_hdr}");
    assert!(!no_hdr.contains("hidden_col_header\n"), "{no_hdr}");
    assert!(no_hdr.contains(" ms"), "{no_hdr}");

    // 3. `.format csv` (canonical name) + `.headers on` renders CSV directly in transcript.
    app.editor.set_text(".headers on");
    app.handle_key(key(KeyCode::Enter), 80);
    app.editor.set_text(".format csv");
    app.handle_key(key(KeyCode::Enter), 90);
    app.editor.set_text(".timing off");
    app.handle_key(key(KeyCode::Enter), 100);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT 1 AS a, 'hello' AS b;");
    app.handle_key(key(KeyCode::Enter), 110);
    let csv_out = drive(&mut app, 120);
    assert!(csv_out.contains("a,b"), "{csv_out}");
    assert!(csv_out.contains("1,hello"), "{csv_out}");
    assert!(!csv_out.contains("Time:"), "{csv_out}");

    // 4. `.mode table` alias + `.expanded on` renders expanded record cards.
    app.editor.set_text(".mode table");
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

    // 5. `.once <path>` writes the next query result to file and reverts; `.output <path>` persists
    //    until `.output stdout`.
    let dir = std::env::temp_dir().join(format!("goose-tui-dots-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let once_file = dir.join("once.csv");
    let out_file = dir.join("out.csv");
    app.editor.set_text(".expanded off");
    app.handle_key(key(KeyCode::Enter), 170);
    app.editor.set_text(".format csv");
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

    // 5b. `.once <path>` is cleared on statement error and on message-only DDL statements so
    //     subsequent queries never leak into the one-shot file.
    let once_err_file = dir.join("once_err.csv");
    app.editor
        .set_text(&format!(".once {}", once_err_file.display()));
    app.handle_key(key(KeyCode::Enter), 212);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text("SELECT * FROM no_such_table_xyz;");
    app.handle_key(key(KeyCode::Enter), 213);
    let _ = drive(&mut app, 214);
    assert!(app.session.once.is_none(), "once must clear on SQL error");
    app.editor.set_text("SELECT 12 AS after_err;");
    app.handle_key(key(KeyCode::Enter), 215);
    let after_err = drive(&mut app, 216);
    assert!(after_err.contains("after_err"), "{after_err}");
    assert!(!after_err.contains("Wrote "), "{after_err}");

    let once_ddl_file = dir.join("once_ddl.csv");
    app.editor
        .set_text(&format!(".once {}", once_ddl_file.display()));
    app.handle_key(key(KeyCode::Enter), 217);
    let _ = app.take_pending_scrollback(120);
    app.editor
        .set_text("CREATE TABLE tui_once_ddl AS SELECT 1 AS n;");
    app.handle_key(key(KeyCode::Enter), 218);
    let _ = drive(&mut app, 219);
    assert!(
        app.session.once.is_none(),
        "once must clear on DDL/message result"
    );

    // 6. `.read <script>` skips leading `--` comments before dot commands, executes embedded dot
    //    commands + SQL in order, and pops script nesting depth so >16 sequential `.read` calls
    //    succeed.
    let sub_file = dir.join("sub.sql");
    std::fs::write(&sub_file, "-- tiny sub-script\n.headers off\n").unwrap();
    let seq_reads: String = (0..18)
        .map(|_| format!(".read {}\n", sub_file.display()))
        .collect();
    let script_file = dir.join("script.sql");
    std::fs::write(
        &script_file,
        format!(
            "-- Leading comment before dot command\n.format csv\n{seq_reads}.output {}\nSELECT 21 AS a, 22 AS b;\n.output stdout\n.headers on\n.format table\nSELECT * FROM missing_in_script;\nSELECT 33 AS final_val;\n",
            out_file.display()
        ),
    )
    .unwrap();
    let _ = app.take_pending_scrollback(120);
    app.editor
        .set_text(&format!(".read {}", script_file.display()));
    app.handle_key(key(KeyCode::Enter), 220);
    let read_out = drive(&mut app, 230);
    assert_eq!(std::fs::read_to_string(&out_file).unwrap().trim(), "21,22");
    assert!(read_out.contains("missing_in_script"), "{read_out}");
    assert!(read_out.contains("final_val"), "{read_out}");
    assert!(read_out.contains("33"), "{read_out}");

    // 7. `.pager` is completely removed.
    app.editor.set_text(".pager on");
    app.handle_key(key(KeyCode::Enter), 240);
    let pager_err = app
        .take_pending_scrollback(120)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        pager_err.contains("Unknown command '.pager'"),
        "{pager_err}"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn tui_read_respects_echo_setting_and_echo_dot_command() {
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
                    table_pattern,
                    plan_only,
                    ..
                } => {
                    let clean = sql.trim().trim_end_matches(';');
                    let event = match local.execute(clean, explain, &cancel) {
                        Ok(out) => BackendEvent::QueryFinished {
                            sql,
                            output: Arc::new(out),
                            table_pattern,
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

    let dir = std::env::temp_dir().join(format!("goose-tui-echo-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("queries.sql");
    std::fs::write(
        &script,
        "SELECT 1 AS a;\nSELECT 2 FROM missing_echo_tbl;\nSELECT 3 AS b;\n",
    )
    .unwrap();

    // Default `.echo off`: `.read` renders results and errors without echoing script SQL.
    app.editor.set_text(&format!(".read {}", script.display()));
    app.handle_key(key(KeyCode::Enter), 10);
    let quiet_out = drive(&mut app, 20);
    assert!(quiet_out.contains("1 row"), "{quiet_out}");
    assert!(quiet_out.contains("missing_echo_tbl"), "{quiet_out}");
    assert!(quiet_out.contains("3"), "{quiet_out}");
    assert!(
        !quiet_out.contains("❯ SELECT 1 AS a"),
        "default .read must not echo SQL statements:\n{quiet_out}"
    );
    assert!(
        !quiet_out.contains("❯ SELECT 2 FROM missing_echo_tbl"),
        "{quiet_out}"
    );
    assert!(!quiet_out.contains("❯ SELECT 3 AS b"), "{quiet_out}");

    // `.echo on` enables script SQL echoing, and `.echo off` disables it again.
    app.editor.set_text(".echo on");
    app.handle_key(key(KeyCode::Enter), 30);
    let _ = app.take_pending_scrollback(120);
    app.editor.set_text(&format!(".read {}", script.display()));
    app.handle_key(key(KeyCode::Enter), 40);
    let echoed_out = drive(&mut app, 50);
    assert!(echoed_out.contains("❯ SELECT 1 AS a"), "{echoed_out}");
    assert!(
        echoed_out.contains("❯ SELECT 2 FROM missing_echo_tbl"),
        "{echoed_out}"
    );
    assert!(echoed_out.contains("❯ SELECT 3 AS b"), "{echoed_out}");

    // Mid-script `.echo off` stops echoing subsequent statements in the same script, and
    // credential-bearing SQL or meta-commands are never echoed even when `.echo on`.
    let mixed = dir.join("mixed.sql");
    std::fs::write(
        &mixed,
        concat!(
            "SELECT 10 AS echoed_col;\n",
            "SELECT 'https://alice:topsecret@example.com/data.parquet' AS redacted_sql;\n",
            ".describe 'https://alice:topsecret@example.com/data.parquet'\n",
            ".echo off\n",
            "SELECT 20 AS quiet_col;\n",
        ),
    )
    .unwrap();
    app.editor.set_text(&format!(".read {}", mixed.display()));
    app.handle_key(key(KeyCode::Enter), 60);
    let mixed_out = drive(&mut app, 70);
    assert!(
        mixed_out.contains("❯ SELECT 10 AS echoed_col"),
        "{mixed_out}"
    );
    assert!(
        !mixed_out.contains("❯ SELECT 'https://alice:topsecret@"),
        "secret-bearing SQL must not echo:\n{mixed_out}"
    );
    assert!(
        !mixed_out.contains("❯ .describe 'https://alice:topsecret@"),
        "secret-bearing meta-command must not echo:\n{mixed_out}"
    );
    assert!(
        !mixed_out.contains("❯ SELECT 20 AS quiet_col"),
        "{mixed_out}"
    );
    assert!(mixed_out.contains("20"), "{mixed_out}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn typing_read_path_does_not_auto_open_directory_completion() {
    let (mut app, _) = sample_app();
    let dir = std::env::temp_dir().join(format!("goose-tui-noscandir-{}", goose_io::new_run_id()));
    let sub = dir.join("par");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("some.txt"), "SELECT 1;").unwrap();
    std::fs::write(sub.join("other.txt"), "SELECT 2;").unwrap();
    let dir_str = dir.display().to_string().replace('\\', "/");

    // Typing `.read <dir>/par/some.txt` char-by-char (including space, `/`, and `.`) must close
    // the dot-command popup on space and never auto-open path completion while typing.
    let typed = format!(".read {dir_str}/par/some.txt");
    for (i, ch) in typed.chars().enumerate() {
        app.handle_key(key(KeyCode::Char(ch)), 10 + i as u64);
        if i >= ".read ".len() - 1 {
            assert!(
                app.editor.completion.is_none(),
                "path typing must not auto-scan at char {i} ({ch:?}) in {:?}",
                app.editor.text()
            );
        }
    }

    // Accepting `.read` with Enter inserts `.read ` without auto-scanning cwd, whereas explicit
    // Right arrow drills down into path completion.
    app.editor.clear();
    for ch in ".read".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 100);
    }
    assert!(app.editor.completion.is_some());
    app.handle_key(key(KeyCode::Enter), 110);
    assert_eq!(app.editor.text(), ".read ");
    assert!(app.editor.completion.is_none());

    app.editor.clear();
    for ch in ".read".chars() {
        app.handle_key(key(KeyCode::Char(ch)), 115);
    }
    app.handle_key(key(KeyCode::Right), 116);
    assert_eq!(app.editor.text(), ".read ");
    assert!(
        app.editor.completion.is_some(),
        "explicit Right drill on .read should open path completion"
    );
    app.handle_key(key(KeyCode::Esc), 117);

    // Explicit Tab still completes paths, and accepting a single matching directory does not
    // eagerly scan inside that directory.
    app.handle_paste(&format!("{dir_str}/pa"));
    app.handle_key(key(KeyCode::Tab), 120);
    assert_eq!(app.editor.text(), format!(".read {dir_str}/par/"));
    assert!(
        app.editor.completion.is_none(),
        "accepting a directory via Tab must not eagerly scan inside it"
    );

    // Explicit Tab inside a multi-file directory opens the popup; typing or backspace dismisses
    // it rather than rescanning on every keystroke.
    app.handle_key(key(KeyCode::Tab), 130);
    let popup = app
        .editor
        .completion
        .as_ref()
        .expect("explicit Tab should open multi-file path popup");
    assert_eq!(popup.items.len(), 2);
    app.handle_key(key(KeyCode::Char('s')), 131);
    assert!(app.editor.completion.is_none());
    app.handle_key(key(KeyCode::Tab), 132);
    assert_eq!(app.editor.text(), format!(".read {dir_str}/par/some.txt"));

    app.editor.set_text(&format!(".read {dir_str}/par/"));
    app.handle_key(key(KeyCode::Tab), 133);
    assert!(app.editor.completion.is_some());
    app.handle_key(key(KeyCode::Backspace), 134);
    assert!(app.editor.completion.is_none());

    // SQL open string with `.` must also not auto-open directory completion.
    app.editor.clear();
    let sql = format!("SELECT * FROM read_csv('{dir_str}/par/some.txt");
    for (i, ch) in sql.chars().enumerate() {
        app.handle_key(key(KeyCode::Char(ch)), 200 + i as u64);
        assert!(
            app.editor.completion.is_none(),
            "typing inside SQL string path must not auto-scan at {ch:?}"
        );
    }

    std::fs::remove_dir_all(dir).unwrap();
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

    // Preserve the test harness panic hook across this test even if an assertion fails.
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

    // 1. Early return without panic installs and restores cleanly.
    {
        let _early = PanicHookGuard::install(on_panic);
    }
    let _ = std::panic::catch_unwind(|| std::panic::panic_any(SENTINEL));
    assert_eq!(GUARD_CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(PREV_CALLS.load(Ordering::SeqCst), 1);

    // 2. While active, both the guard cleanup and previous hook run; on drop, the previous hook is
    //    restored rather than reset to Rust's default hook.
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
fn tui_dot_settings_queries_backend_workspace_settings_and_appends_repl_settings() {
    let (mut app, local) = sample_app();
    let _ = app.take_pending_scrollback(120);

    // Mutate a workspace catalog so backend `.settings` emits workspace values alongside defaults.
    let mut msg_buf = Vec::new();
    assert!(
        local
            .edit_workspace("ATTACH 'sample://tpch' AS demo;", &mut msg_buf)
            .unwrap()
    );
    assert!(local.edit_workspace("USE demo;", &mut msg_buf).unwrap());

    // `.settings` with no args must dispatch `.settings` to the backend (matching line REPL).
    app.editor.set_text(".settings");
    app.handle_key(key(KeyCode::Enter), 10);
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    let BackendRequest::Execute { sql, .. } = &reqs[0] else {
        panic!("expected Execute request for .settings, got {reqs:?}");
    };
    assert_eq!(sql, ".settings");

    let mut ws_out = Vec::new();
    assert!(local.edit_workspace(sql, &mut ws_out).unwrap());
    app.handle_backend_event(
        BackendEvent::Message {
            text: String::from_utf8(ws_out).unwrap(),
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        20,
    );

    let output: String = app
        .take_pending_scrollback(120)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        output.contains("catalog = \"demo\" (Goosefile)"),
        "{output}"
    );
    assert!(
        output.contains("stage_execution_mode = auto (engine default)"),
        "{output}"
    );
    assert!(output.contains("format = table"), "{output}");
    assert!(output.contains("timing = off"), "{output}");

    // `.settings format` resolves locally without hitting the backend.
    app.editor.set_text(".settings format");
    app.handle_key(key(KeyCode::Enter), 30);
    assert!(app.drain_requests().is_empty());
    let single: String = app
        .take_pending_scrollback(120)
        .iter()
        .map(|l| l.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(single.contains("format = table"), "{single}");
}

#[test]
fn tui_startup_explore_file_auto_dispatches_and_opens_inspector_once() {
    let (mut app, local) = sample_app();
    let cancel = AtomicBool::new(false);
    let preview_sql = "FROM (VALUES (1, 'us'), (2, 'eu')) AS t(id, region) LIMIT 100;";

    app.apply_startup_explore_file(
        std::path::PathBuf::from("sales.parquet"),
        preview_sql.to_owned(),
        10,
    );
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    assert!(matches!(
        &reqs[0],
        BackendRequest::Execute { sql, plan_only: false, .. } if sql == preview_sql
    ));
    assert!(app.modal.is_none());

    let output = Arc::new(
        local
            .execute(preview_sql.trim_end_matches(';'), false, &cancel)
            .unwrap(),
    );
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: preview_sql.to_owned(),
            output: Arc::clone(&output),
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        20,
    );
    assert!(matches!(
        app.modal,
        Some(Modal::Inspector {
            tab: InspectorTab::Results
        })
    ));
    let screen = render_text(&mut app, 120, 30);
    assert!(screen.contains("RESULT INSPECTOR"), "{screen}");
    assert!(
        screen.contains("f filter  = match  s sort  g group"),
        "{screen}"
    );
    assert!(
        screen.contains("sales.parquet") || screen.contains("VALUES"),
        "{screen}"
    );

    // Close Inspector and run a follow-up query -> must NOT auto-reopen Inspector.
    app.handle_key(key(KeyCode::Esc), 30);
    assert!(app.modal.is_none());
    app.editor.set_text("SELECT 9 AS n;");
    app.handle_key(key(KeyCode::Enter), 40);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: "SELECT 9 AS n;".to_owned(),
            output,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        50,
    );
    assert!(app.modal.is_none());

    // Error or Ctrl+C during startup preview clears auto_open_inspector without opening modal.
    let (mut err_app, _) = sample_app();
    err_app.apply_startup_explore_file(
        std::path::PathBuf::from("missing.parquet"),
        "FROM 'missing.parquet' LIMIT 100;".to_owned(),
        10,
    );
    let _ = err_app.drain_requests();
    err_app.handle_backend_event(
        BackendEvent::Error {
            message: "file not found".to_owned(),
            interrupted: false,
        },
        20,
    );
    assert!(err_app.modal.is_none());
}

#[test]
fn tui_startup_explore_dir_focuses_local_files_and_ignores_empty_dirs() {
    let dir = std::env::temp_dir().join(format!("goose-tui-dir-{}", goose_io::new_run_id()));
    let empty_dir =
        std::env::temp_dir().join(format!("goose-tui-empty-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&empty_dir).unwrap();
    std::fs::write(dir.join("orders.csv"), "id,region\n1,US\n2,EU\n").unwrap();

    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let snapshot = local.catalog_snapshot();
    let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;

    // Directory with loose data files opens Catalog focused on local file -> Enter previews.
    let mut app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot.clone(),
        settings.clone(),
        Some(&dir),
    );
    app.apply_startup_explore_dir(10);
    assert!(app.catalog.visible);
    assert_eq!(app.focus, FocusPane::Catalog);
    let sel = app
        .catalog
        .selected_row()
        .expect("local file row should be selected");
    assert_eq!(sel.label, "orders.csv");
    app.handle_key(key(KeyCode::Enter), 20);
    let reqs = app.drain_requests();
    assert_eq!(reqs.len(), 1);
    assert!(matches!(
        &reqs[0],
        BackendRequest::Execute { sql, .. } if sql == "SELECT * FROM 'orders.csv' LIMIT 100;"
    ));

    // Directory with no data files keeps Catalog hidden and Prompt focused.
    let mut empty_app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot,
        settings,
        Some(&empty_dir),
    );
    empty_app.apply_startup_explore_dir(10);
    assert!(!empty_app.catalog.visible);
    assert_eq!(empty_app.focus, FocusPane::Prompt);

    std::fs::remove_dir_all(dir).unwrap();
    std::fs::remove_dir_all(empty_dir).unwrap();
}

#[test]
fn inspector_explore_actions_mouse_header_sort_undo_and_edit_sql_work_end_to_end() {
    use crossterm::event::MouseButton;
    use crossterm::event::MouseEvent;
    use crossterm::event::MouseEventKind;

    let (mut app, local) = sample_app();
    let cancel = AtomicBool::new(false);

    let drive_one = |app: &mut WorkbenchApp, tick: u64| -> String {
        let reqs = app.drain_requests();
        assert_eq!(reqs.len(), 1, "expected 1 request, got {reqs:?}");
        let BackendRequest::Execute {
            sql,
            explain,
            table_pattern,
            plan_only,
            ..
        } = reqs.into_iter().next().unwrap()
        else {
            panic!("expected Execute request");
        };
        let clean = sql.trim().trim_end_matches(';');
        let output = Arc::new(local.execute(clean, explain, &cancel).unwrap());
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.clone(),
                output,
                table_pattern,
                plan_only,
                catalog: None,
                connection_label: app.connection_label.clone(),
                catalogs: app.catalogs.clone(),
            },
            tick,
        );
        sql
    };

    let base_sql = "SELECT * FROM (VALUES (1, 'US', 30), (2, 'EU', 10), (3, 'US', 20), (4, NULL, 40)) AS t(id, region, amount) ORDER BY id;";
    app.editor.set_text(base_sql);
    app.handle_key(key(KeyCode::Enter), 10);
    drive_one(&mut app, 20);

    // Open Inspector and verify compact hint bar + SQL line render cleanly.
    app.handle_key(ctrl('o'), 30);
    let screen = render_text(&mut app, 130, 32);
    assert!(
        screen.contains(
            "f filter  = match  s sort  g group  n nulls  S summarize  u undo  e edit SQL  x export"
        ),
        "{screen}"
    );
    assert!(screen.contains("❯ SELECT * FROM (VALUES"), "{screen}");

    // Navigation: G/End jumps bottom, t/Home jumps top, 0/$ jump cols.
    app.handle_key(key(KeyCode::Char('G')), 31);
    assert_eq!(app.grid.selected_row, 3);
    app.handle_key(key(KeyCode::Char('t')), 32);
    assert_eq!(app.grid.selected_row, 0);
    app.handle_key(key(KeyCode::End), 33);
    assert_eq!(app.grid.selected_row, 3);
    app.handle_key(key(KeyCode::Home), 34);
    assert_eq!(app.grid.selected_row, 0);
    app.handle_key(key(KeyCode::Char('$')), 35);
    assert_eq!(app.grid.selected_col, 2);
    app.handle_key(key(KeyCode::Char('0')), 36);
    assert_eq!(app.grid.selected_col, 0);

    // 1. Mouse click on column header (`amount`, column 2) cycles ASC -> DESC -> unsorted.
    let body = app.inspector_body_rect();
    // Find `amount` column x-coordinate in rendered header row.
    let header_line = screen
        .lines()
        .nth(usize::from(body.y))
        .expect("header row should exist");
    let amount_byte = header_line
        .find("amount")
        .expect("amount header should render");
    let amount_x = header_line[..amount_byte].chars().count() as u16;
    let header_click = MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: amount_x,
        row: body.y,
        modifiers: KeyModifiers::NONE,
    };

    app.handle_mouse_event(header_click, 40);
    let asc_sql = drive_one(&mut app, 45);
    assert!(asc_sql.contains(r#"ORDER BY "amount" ASC"#), "{asc_sql}");
    assert_eq!(app.grid.selected_col, 2);
    let asc_screen = render_text(&mut app, 130, 32);
    assert!(asc_screen.contains("▲"), "{asc_screen}");

    // Click same header again -> DESC (`▼`).
    app.handle_mouse_event(header_click, 50);
    let desc_sql = drive_one(&mut app, 55);
    assert!(desc_sql.contains(r#"ORDER BY "amount" DESC"#), "{desc_sql}");
    let desc_screen = render_text(&mut app, 130, 32);
    assert!(desc_screen.contains("▼"), "{desc_screen}");

    // Keyboard `s` on still-selected `amount` column -> unsorted.
    app.handle_key(key(KeyCode::Char('s')), 60);
    let unsorted_sql = drive_one(&mut app, 65);
    assert!(
        !unsorted_sql.contains(r#"ORDER BY "amount""#),
        "{unsorted_sql}"
    );

    // Undo brings back DESC.
    app.handle_key(key(KeyCode::Char('u')), 70);
    let undone_sql = drive_one(&mut app, 75);
    assert!(
        undone_sql.contains(r#"ORDER BY "amount" DESC"#),
        "{undone_sql}"
    );
    // Undo twice more returns to 0 steps.
    app.handle_key(key(KeyCode::Backspace), 80);
    let _ = drive_one(&mut app, 85);
    app.handle_key(key(KeyCode::Char('u')), 90);
    let _ = drive_one(&mut app, 95);
    assert_eq!(app.explore.step_count(), 0);

    // 2. Quick exact-match `=` on `region` = 'US' filters to 2 rows.
    app.grid.selected_row = 0;
    app.grid.selected_col = 1;
    app.handle_key(key(KeyCode::Char('=')), 100);
    let eq_sql = drive_one(&mut app, 105);
    assert!(eq_sql.contains(r#"WHERE "region" = 'US'"#), "{eq_sql}");
    assert_eq!(app.grid.total_rows, 2);

    // 3. `f` opens ColumnFilter pre-populated with selected cell, Tab switches to `!=`, Enter
    //    applies.
    app.grid.selected_row = 0;
    app.grid.selected_col = 2; // amount = 30
    app.handle_key(key(KeyCode::Char('f')), 110);
    assert!(matches!(app.modal, Some(Modal::ColumnFilter { .. })));
    let filter_screen = render_text(&mut app, 130, 32);
    assert!(
        filter_screen.contains("FILTER COLUMN · amount"),
        "{filter_screen}"
    );
    assert!(filter_screen.contains("30"), "{filter_screen}");
    app.handle_key(key(KeyCode::Tab), 112); // op -> `!=`
    app.handle_key(key(KeyCode::Enter), 115);
    let filtered_sql = drive_one(&mut app, 120);
    assert!(
        filtered_sql.contains(r#""region" = 'US' AND "amount" != 30"#),
        "{filtered_sql}"
    );
    assert_eq!(app.grid.total_rows, 1);

    // Undo both filters back to all 4 rows.
    app.handle_key(key(KeyCode::Char('u')), 125);
    let _ = drive_one(&mut app, 126);
    app.handle_key(key(KeyCode::Char('u')), 127);
    let _ = drive_one(&mut app, 128);
    assert_eq!(app.grid.total_rows, 4);

    // 4. `n` cycles IS NOT NULL -> IS NULL -> cleared on `region`.
    app.grid.selected_col = 1;
    app.handle_key(key(KeyCode::Char('n')), 130);
    let not_null_sql = drive_one(&mut app, 132);
    assert!(
        not_null_sql.contains(r#""region" IS NOT NULL"#),
        "{not_null_sql}"
    );
    assert_eq!(app.grid.total_rows, 3);

    app.handle_key(key(KeyCode::Char('n')), 134);
    let is_null_sql = drive_one(&mut app, 136);
    assert!(is_null_sql.contains(r#""region" IS NULL"#), "{is_null_sql}");
    assert_eq!(app.grid.total_rows, 1);

    app.handle_key(key(KeyCode::Char('n')), 138);
    let cleared_sql = drive_one(&mut app, 140);
    assert!(
        !cleared_sql.contains("IS NULL") && !cleared_sql.contains("IS NOT NULL"),
        "{cleared_sql}"
    );
    assert_eq!(app.grid.total_rows, 4);

    // 5. `g` Group By & Count / Top-K on `region`.
    app.handle_key(key(KeyCode::Char('g')), 150);
    let group_sql = drive_one(&mut app, 155);
    assert!(
        group_sql.contains(r#"SELECT "region", COUNT(*) AS count FROM ("#)
            && group_sql.contains("GROUP BY 1 ORDER BY 2 DESC LIMIT 50"),
        "{group_sql}"
    );
    assert_eq!(app.grid.total_rows, 3); // US, EU, NULL

    // 6. `S` wraps with SUMMARIZE (...); filter/sort refused while summarized; `u` restores group.
    app.handle_key(key(KeyCode::Char('S')), 160);
    let sum_sql = drive_one(&mut app, 165);
    assert!(sum_sql.starts_with("SUMMARIZE ("), "{sum_sql}");
    app.handle_key(key(KeyCode::Char('s')), 166);
    assert!(app.drain_requests().is_empty());
    app.handle_key(key(KeyCode::Char('u')), 170);
    let back_to_group = drive_one(&mut app, 175);
    assert_eq!(back_to_group, group_sql);

    // 7. `e` closes Inspector, loads exact generated SQL into editor, focuses Prompt.
    app.handle_key(key(KeyCode::Char('e')), 180);
    assert!(app.modal.is_none());
    assert_eq!(app.focus, FocusPane::Prompt);
    assert_eq!(app.editor.text(), group_sql);

    // 8. Rollback on backend error preserves explore pipeline cleanly.
    app.handle_key(ctrl('o'), 190);
    let before_steps = app.explore.step_count();
    app.handle_key(key(KeyCode::Char('f')), 191);
    app.handle_key(ctrl('u'), 192);
    app.handle_paste("not_a_number");
    app.handle_key(key(KeyCode::Enter), 193);
    assert_eq!(app.drain_requests().len(), 1);
    app.handle_backend_event(
        BackendEvent::Error {
            message: "type mismatch".to_owned(),
            interrupted: false,
        },
        195,
    );
    assert_eq!(app.explore.step_count(), before_steps);
}

#[test]
fn tui_ai_prompt_hook_handles_unset_env_and_never_auto_executes() {
    use api::repl::lexer::is_complete;

    // Lexer recognizes single-line `? <prompt>` and bare `?` as complete.
    assert!(is_complete("? top 5 orders"));
    assert!(is_complete("?"));
    assert!(is_complete("  ? count rows  "));
    assert!(!is_complete("SELECT ?"));
    assert!(!is_complete("?no_space"));
    assert!(!is_complete("? line1\nline2"));

    // 1. Unset GOOSE_AI_CMD prints concise setup hint with zero error and zero backend requests.
    let unset_ctx = goose_ir::GlobalContext::isolated().build();
    {
        let (mut app, _) = sample_app_in(&unset_ctx);
        let _ = app.take_pending_scrollback(120);
        app.editor.set_text("? top 5 nations");
        app.handle_key(key(KeyCode::Enter), 10);
        assert!(app.drain_requests().is_empty());
        assert_eq!(app.status, StatusKind::Ready);
        let output: String = app
            .take_pending_scrollback(120)
            .iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(output.contains("GOOSE_AI_CMD"), "{output}");

        // Bare `?` in the TUI prints the concise AI usage/setup hint (`? <question>` +
        // `GOOSE_AI_CMD`), while `\?` and `\h` dispatch `.help`.
        app.editor.set_text("?");
        app.handle_key(key(KeyCode::Enter), 12);
        let hint_out: String = app
            .take_pending_scrollback(120)
            .iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            hint_out.contains("? <question>")
                && hint_out.contains("GOOSE_AI_CMD")
                && !hint_out.contains("Catalog & Exploration"),
            "{hint_out}"
        );
        for help_alias in ["\\?", "\\h"] {
            app.editor.set_text(help_alias);
            app.handle_key(key(KeyCode::Enter), 13);
            let help_out: String = app
                .take_pending_scrollback(120)
                .iter()
                .map(|l| l.to_string())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                help_out.contains("Catalog & Exploration") && help_out.contains("GOOSE_AI_CMD"),
                "{help_alias}: {help_out}"
            );
        }
        assert!(
            !ExplorePipeline::new("FROM sample.tpch.region INSERT INTO sink").is_explorable(),
            "trailing INSERT INTO DML must not be treated as a read-only explorable query"
        );
        assert!(
            ExplorePipeline::new("FROM sample.tpch.region WHERE r_regionkey > 0 AGGREGATE count()")
                .is_explorable()
        );
    }

    // 2. Configured GOOSE_AI_CMD dispatches GenerateSql; SqlGenerated ONLY populates editor.
    let set_ctx = goose_ir::GlobalContext::isolated()
        .env("GOOSE_AI_CMD", "mock-ai-helper")
        .build();
    {
        let (mut app, _) = sample_app_in(&set_ctx);
        app.editor.set_text("? count nations");
        app.handle_key(key(KeyCode::Enter), 20);
        assert!(app.editor.is_empty());
        assert_eq!(app.status, StatusKind::Running);
        let reqs = app.drain_requests();
        assert_eq!(reqs.len(), 1);
        match &reqs[0] {
            BackendRequest::GenerateSql {
                prompt,
                catalog,
                snapshot,
            } => {
                assert_eq!(prompt, "count nations");
                assert_eq!(catalog, "default");
                assert!(!snapshot.tables.is_empty());
            }
            other => panic!("expected GenerateSql request, got {other:?}"),
        }

        // Deliver generated SQL -> ONLY populates editor; NEVER dispatches Execute!
        app.handle_backend_event(
            BackendEvent::SqlGenerated {
                sql: "SELECT COUNT(*) FROM sample.tpch.nation;".to_owned(),
            },
            30,
        );
        assert_eq!(app.status, StatusKind::Ready);
        assert_eq!(app.focus, FocusPane::Prompt);
        assert_eq!(
            app.editor.text(),
            "SELECT COUNT(*) FROM sample.tpch.nation;"
        );
        assert!(
            app.drain_requests().is_empty(),
            "AI hook must NEVER auto-execute generated SQL"
        );
    }
}

#[test]
fn tui_catalog_skips_local_scan_while_hidden_and_bounds_large_directories() {
    let base = std::env::temp_dir().join(format!("goose-tui-scan-{}", goose_io::new_run_id()));
    let large_dir = base.join("many_non_data_files");
    let small_dir = base.join("small_data_dir");
    let outside_dir = base.join("outside_root");
    std::fs::create_dir_all(&large_dir).unwrap();
    std::fs::create_dir_all(&small_dir).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();

    // Populate > MAX_LOCAL_SCAN_ENTRIES unrelated files so an unbounded scan would stall.
    let file_count = WorkbenchApp::MAX_LOCAL_SCAN_ENTRIES_FOR_TEST + 1_000;
    for idx in 0..file_count {
        std::fs::write(large_dir.join(format!("blob_{idx:05}.txt")), b"").unwrap();
    }
    std::fs::write(small_dir.join("orders.csv"), "id\n1\n").unwrap();
    std::fs::write(small_dir.join("notes.txt"), "not a data file").unwrap();
    std::fs::write(outside_dir.join("secret.csv"), "id\n9\n").unwrap();

    // Active Iceberg table with >256 avro/manifest entries in `metadata/` must still be detected
    // in O(1) via `version-hint.text` before bounded `read_dir` enumeration.
    let busy_iceberg_meta = small_dir.join("busy_iceberg/metadata");
    std::fs::create_dir_all(&busy_iceberg_meta).unwrap();
    for idx in 0..300 {
        std::fs::write(busy_iceberg_meta.join(format!("snap-{idx:04}.avro")), b"").unwrap();
    }
    std::fs::write(busy_iceberg_meta.join("version-hint.text"), b"1").unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            outside_dir.join("secret.csv"),
            small_dir.join("escaped.csv"),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            small_dir.join("orders.csv"),
            small_dir.join("orders_link.csv"),
        )
        .unwrap();
    }

    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let snapshot = local.catalog_snapshot();
    let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;

    // 1. Default hidden catalog must NEVER scan the working directory at startup or on DDL catalog
    //    snapshot updates.
    let mut hidden_app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot.clone(),
        settings.clone(),
        Some(&large_dir),
    );
    assert!(!hidden_app.catalog.visible);
    assert!(!hidden_app.catalog.local_files_loaded());
    hidden_app.handle_backend_event(
        BackendEvent::Message {
            text: "Created table".to_owned(),
            catalog: Some(snapshot.clone()),
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec!["sample".to_owned()],
        },
        10,
    );
    assert!(!hidden_app.catalog.visible);
    assert!(
        !hidden_app.catalog.local_files_loaded(),
        "DDL snapshot refresh must not scan cwd while Catalog sidebar is hidden"
    );

    // 2. Direct bounded scan caps visited entries and returns quickly on thousands of files.
    let started = fastant::Instant::now();
    let (large_files, truncated) = WorkbenchApp::scan_local_data_files_for_test(&large_dir);
    let elapsed = started.elapsed();
    assert!(
        truncated,
        "expected entry cap truncation on {file_count} files"
    );
    assert!(large_files.is_empty());
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "bounded local scan took unexpectedly long: {elapsed:?}"
    );

    // 3. Lazy-load on Ctrl+B, skip rescan on unchanged cwd DDL updates, reload on explicit
    //    CatalogRefreshed, and preserve canonical root symlink containment.
    let mut app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot.clone(),
        settings,
        Some(&small_dir),
    );
    assert!(!app.catalog.local_files_loaded());
    assert_eq!(app.catalog.local_file_count(), 0);

    app.handle_key(
        crossterm::event::KeyEvent::new(
            KeyCode::Char('b'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        20,
    );
    assert!(app.catalog.visible);
    assert!(app.catalog.local_files_loaded());
    #[cfg(unix)]
    assert_eq!(app.catalog.local_file_count(), 3);
    #[cfg(not(unix))]
    assert_eq!(app.catalog.local_file_count(), 2);

    let (small_files, small_truncated) = WorkbenchApp::scan_local_data_files_for_test(&small_dir);
    assert!(!small_truncated);
    assert!(
        small_files
            .iter()
            .any(|(rel, kind)| rel == "busy_iceberg" && kind == "iceberg"),
        "version-hint.text fast-path must detect busy Iceberg table dirs: {small_files:?}"
    );
    assert!(
        small_files.iter().all(|(rel, _)| !rel.contains("secret")),
        "escaped symlink must stay excluded: {small_files:?}"
    );

    // A new file added later is NOT picked up by routine DDL snapshot sync on unchanged cwd,
    // avoiding redundant disk walks, but IS picked up on explicit CatalogRefreshed.
    let before_count = app.catalog.local_file_count();
    std::fs::write(small_dir.join("later.csv"), "id\n2\n").unwrap();
    app.handle_backend_event(
        BackendEvent::Message {
            text: "Dropped table".to_owned(),
            catalog: Some(snapshot.clone()),
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec!["sample".to_owned()],
        },
        30,
    );
    assert_eq!(app.catalog.local_file_count(), before_count);

    app.handle_backend_event(
        BackendEvent::CatalogRefreshed {
            snapshot: snapshot.clone(),
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec!["sample".to_owned()],
        },
        40,
    );
    assert_eq!(app.catalog.local_file_count(), before_count + 1);

    // 4. `.cd /dir_B` must update `WorkbenchApp::cwd` so neither hidden-mode Ctrl+B nor DDL
    //    snapshot sync nor explicit CatalogRefreshed reverts back to the startup directory.
    let dir_b = base.join("cd_target_dir");
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::write(dir_b.join("dir_b_only.csv"), "id\n7\n").unwrap();
    struct CwdRestore(std::path::PathBuf);
    impl Drop for CwdRestore {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.0);
        }
    }
    let _restore_cwd = CwdRestore(std::env::current_dir().unwrap());

    // Start hidden in `small_dir`, `.cd dir_b`, run a DDL sync, then press Ctrl+B and `r`.
    let mut cd_app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot.clone(),
        ReplSettings::new(&ctx, OutputFormat::Table, false, false, true),
        Some(&small_dir),
    );
    cd_app.editor.set_text(&format!(".cd {}", dir_b.display()));
    cd_app.handle_key(key(KeyCode::Enter), 50);
    assert!(!cd_app.catalog.visible);
    assert!(
        !cd_app.catalog.local_files_loaded(),
        "`.cd` while hidden must not eagerly scan the new directory"
    );
    cd_app.handle_backend_event(
        BackendEvent::Message {
            text: "Created table".to_owned(),
            catalog: Some(snapshot.clone()),
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec!["sample".to_owned()],
        },
        55,
    );
    cd_app.handle_key(
        crossterm::event::KeyEvent::new(
            KeyCode::Char('b'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        60,
    );
    assert!(cd_app.catalog.visible);
    assert!(cd_app.catalog.local_files_loaded());
    assert_eq!(
        cd_app.catalog.local_file_count(),
        1,
        "opening sidebar after `.cd` + DDL must scan dir_b (1 file), not startup small_dir"
    );
    cd_app.handle_backend_event(
        BackendEvent::CatalogRefreshed {
            snapshot,
            connection_label: "local:memory/default".to_owned(),
            catalogs: vec!["sample".to_owned()],
        },
        65,
    );
    assert_eq!(
        cd_app.catalog.local_file_count(),
        1,
        "explicit refresh after `.cd` must keep dir_b instead of reverting to startup small_dir"
    );
    drop(_restore_cwd);

    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn tui_perf_export_handles_one_shot_arming_immediate_post_query_export_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let armed_svg = dir.path().join("armed_first.svg");
    let immediate_html = dir.path().join("immediate.html");
    let immediate_nosql_json = dir.path().join("immediate_nosql.json");
    let cancel = AtomicBool::new(false);

    let (mut app, local) = sample_app();

    // 1. Negative validation boundaries before any query runs: missing path and bad extension.
    for bad_cmd in [
        ".perf export",
        ".perf export --no-sql",
        ".perf export bad.txt",
    ] {
        app.editor.set_text(bad_cmd);
        app.submit_editor(false, 10);
        assert_eq!(app.status, StatusKind::Error, "{bad_cmd}");
    }

    // 2. Running `EXPLAIN SELECT 1` (which produces `output.profile == None`) before `.perf export`
    //    or while `.perf export` is armed must NOT export an empty profile or consume the one-shot
    //    arm.
    let explain_out = Arc::new(local.execute("EXPLAIN SELECT 1", false, &cancel).unwrap());
    assert!(explain_out.profile.is_none());
    app.editor.set_text("EXPLAIN SELECT 1;");
    app.submit_editor(false, 15);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: "EXPLAIN SELECT 1".to_owned(),
            output: explain_out.clone(),
            table_pattern: None,
            plan_only: true,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        18,
    );

    // Arm `.perf export --no-sql <file>` when no profiled query has run yet (`profile` is None).
    app.editor
        .set_text(&format!(".perf export --no-sql '{}'", armed_svg.display()));
    app.submit_editor(false, 20);
    assert_eq!(app.status, StatusKind::Ready);
    assert!(
        !armed_svg.exists(),
        "arming without a profiled query must wait for next profiled query"
    );

    // Another `EXPLAIN` while armed must leave `armed_svg` untouched and keep the export armed.
    app.editor.set_text("EXPLAIN SELECT 2;");
    app.submit_editor(false, 22);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: "EXPLAIN SELECT 2".to_owned(),
            output: explain_out,
            table_pattern: None,
            plan_only: true,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        25,
    );
    assert!(!armed_svg.exists());

    // Execute Query 1 -> exports `armed_svg` once, omits SQL literal, displays status in TUI, and
    // disarms `profile_export` so Query 2 will not overwrite `armed_svg`.
    let q1 = "SELECT 'secret_tui_q1' AS tag, sum(i) AS total FROM generate_series(1, 5) t(i)";
    let out1 = Arc::new(local.execute(q1, false, &cancel).unwrap());
    app.editor.set_text(&format!("{q1};"));
    app.submit_editor(false, 30);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: q1.to_owned(),
            output: out1,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        40,
    );
    assert!(
        armed_svg.is_file(),
        "armed report must export on next query"
    );
    let svg1 = std::fs::read_to_string(&armed_svg).unwrap();
    assert!(!svg1.contains("secret_tui_q1"), "{svg1}");
    let screen1 = render_text(&mut app, 140, 34);
    assert!(
        screen1.contains("Exported profile report:"),
        "TUI must display export confirmation in screen/status:\n{screen1}"
    );

    // Execute Query 2 -> must NOT overwrite `armed_svg`.
    std::fs::write(&armed_svg, "SENTINEL_DO_NOT_OVERWRITE").unwrap();
    let q2 = "SELECT 'visible_tui_q2' AS tag, count(*) AS n FROM generate_series(1, 8) t(i)";
    let out2 = Arc::new(local.execute(q2, false, &cancel).unwrap());
    app.editor.set_text(&format!("{q2};"));
    app.submit_editor(false, 50);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: q2.to_owned(),
            output: out2,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        60,
    );
    assert_eq!(
        std::fs::read_to_string(&armed_svg).unwrap(),
        "SENTINEL_DO_NOT_OVERWRITE",
        "armed .perf export must disarm after one query like .once"
    );

    // 3. When a completed query profile is already loaded, `.perf export <file>` exports
    //    immediately without waiting for or sticking to future queries!
    app.editor
        .set_text(&format!(".perf export '{}'", immediate_html.display()));
    app.submit_editor(false, 70);
    assert_eq!(app.status, StatusKind::Ready);
    assert!(
        immediate_html.is_file(),
        "post-query .perf export must write immediately"
    );
    let html = std::fs::read_to_string(&immediate_html).unwrap();
    assert!(html.contains("visible_tui_q2"), "{html}");
    let screen2 = render_text(&mut app, 140, 34);
    assert!(
        screen2.contains(&format!(
            "Exported profile report: {}",
            immediate_html.display()
        )),
        "{screen2}"
    );

    // `--no-sql` immediate export strips SQL immediately too.
    app.editor.set_text(&format!(
        ".perf export '{}' --no-sql",
        immediate_nosql_json.display()
    ));
    app.submit_editor(false, 80);
    assert_eq!(app.status, StatusKind::Ready);
    let nosql_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&immediate_nosql_json).unwrap()).unwrap();
    assert!(nosql_json["sql"].is_null(), "{nosql_json}");

    // Unwritable destination directory reports a clean TUI error without panicking.
    let unwritable = dir.path().join("no_such_subdir").join("report.html");
    app.editor
        .set_text(&format!(".perf export '{}'", unwritable.display()));
    app.submit_editor(false, 90);
    assert_eq!(app.status, StatusKind::Error);

    // Subsequent query does NOT overwrite `immediate_html`.
    std::fs::write(&immediate_html, "IMMEDIATE_SENTINEL").unwrap();
    let q3 = "SELECT 99 AS x";
    let out3 = Arc::new(local.execute(q3, false, &cancel).unwrap());
    app.editor.set_text("SELECT 99 AS x;");
    app.submit_editor(false, 100);
    let _ = app.drain_requests();
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: q3.to_owned(),
            output: out3,
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: app.connection_label.clone(),
            catalogs: app.catalogs.clone(),
        },
        110,
    );
    assert_eq!(
        std::fs::read_to_string(&immediate_html).unwrap(),
        "IMMEDIATE_SENTINEL",
        "immediate .perf export must not leave profile_export sticky"
    );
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
        let mut app = WorkbenchApp::new(
            "local:memory/default".to_owned(),
            "local".to_owned(),
            vec!["sample".to_owned()],
            local.catalog_snapshot(),
            settings,
            None,
        );
        if let Some(limit) = override_max_rows {
            app.editor.set_text(&format!(".maxrows {limit}"));
            app.handle_key(key(KeyCode::Enter), 5);
        }
        let _ = app.take_pending_scrollback(120);
        app.handle_backend_event(
            BackendEvent::QueryFinished {
                sql: sql.to_owned(),
                output: Arc::clone(&out),
                table_pattern: None,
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

    // Default TTY preview cap is 40 rows: a 35-row result must render all 35 rows inline.
    let text40 = run_with_max_rows(None);
    assert!(
        text40.contains("34"),
        "expected all 35 rows (0..34):\n{text40}"
    );
    assert!(
        !text40.contains("omitted"),
        "35-row result must not be capped at 20 rows:\n{text40}"
    );

    // Configured max_rows = 30 renders 30 rows rather than being truncated to 20.
    let text30 = run_with_max_rows(Some(30));
    assert!(
        text30.contains("35 rows (showing 30)"),
        "expected 30 of 35 rows rendered:\n{text30}"
    );
    assert!(
        text30.contains("·"),
        "expected head/tail elision marker when 35 rows capped at 30:\n{text30}"
    );
}
