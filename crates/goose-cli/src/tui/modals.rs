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

//! Modal and inline-drawer renderers for the REPL workbench (`Ctrl+O`, `Ctrl+R`, `Ctrl+S`, `F1`).

use std::path::PathBuf;

use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Block;
use ratatui::widgets::Borders;
use ratatui::widgets::Clear;
use ratatui::widgets::List;
use ratatui::widgets::ListItem;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Wrap;

use crate::cli::OutputFormat;
use crate::output::GridCellKind;
use crate::tui::app::EXPORT_FORMATS;
use crate::tui::app::InspectorTab;
use crate::tui::app::Modal;
use crate::tui::app::WorkbenchApp;
use crate::tui::explore::FILTER_OPS;
use crate::tui::explore::INSPECTOR_EXPLORE_HINTS;
use crate::tui::explore::format_filter_predicate;
use crate::tui::grid::centered_rect;
use crate::tui::grid::render_cell_inspector;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

pub(crate) fn render_modal(
    app: &mut WorkbenchApp,
    frame: &mut Frame<'_>,
    modal: &Modal,
    theme: Theme,
) {
    let full = frame.area();
    let area = match modal {
        Modal::Help => centered_rect(full, 78, 76),
        Modal::Inspector { .. } => centered_rect(full, 92, 86),
        Modal::CellInspector { .. } | Modal::HistorySearch { .. } => centered_rect(full, 76, 65),
        Modal::Export { .. } => centered_rect(full, 62, 34),
        Modal::ColumnFilter { .. } => centered_rect(full, 68, 38),
    };
    render_modal_in(app, frame, area, modal, theme);
}

pub(crate) fn render_modal_in(
    app: &mut WorkbenchApp,
    frame: &mut Frame<'_>,
    area: Rect,
    modal: &Modal,
    theme: Theme,
) {
    match modal {
        Modal::Help => render_help_modal(frame, area, theme),
        Modal::Inspector { tab } => render_inspector_modal(app, frame, area, *tab, theme),
        Modal::CellInspector { scroll } => {
            if let Some((col, cell, row_idx, _)) = app.grid.selected_cell() {
                render_cell_inspector(frame, area, col, cell, row_idx, *scroll, theme);
            }
        }
        Modal::HistorySearch { query, selected } => {
            render_history_modal(app, frame, area, query, *selected, theme);
        }
        Modal::Export {
            path,
            format_idx,
            error,
        } => render_export_modal(frame, area, path, *format_idx, error.as_deref(), theme),
        Modal::ColumnFilter {
            column,
            kind,
            op_idx,
            value,
            error,
        } => render_column_filter_modal(
            frame,
            area,
            column,
            *kind,
            *op_idx,
            value,
            error.as_deref(),
            theme,
        ),
    }
}

fn render_inspector_modal(
    app: &mut WorkbenchApp,
    frame: &mut Frame<'_>,
    area: Rect,
    tab: InspectorTab,
    theme: Theme,
) {
    let title = if app.explore.step_count() > 0 {
        format!(
            " RESULT INSPECTOR (^O) · {} explore {} ",
            app.explore.step_count(),
            if app.explore.step_count() == 1 {
                "step"
            } else {
                "steps"
            }
        )
    } else {
        " RESULT INSPECTOR (^O) ".to_owned()
    };
    let inner = modal_frame(
        frame,
        area,
        &title,
        " 1-3 Tabs · ↑↓←→ Pan · ↵ Cell · e Edit SQL · x Export · Esc Back ",
        theme.bg,
        theme,
    );
    if inner.width == 0 || inner.height < 2 {
        return;
    }

    let has_sql = !app.last_sql.is_empty() && inner.height >= 4;
    let show_explore_hints = tab == InspectorTab::Results && inner.height >= 5;
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(u16::from(has_sql)),
            Constraint::Length(u16::from(show_explore_hints)),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .split(inner);
    let (sql_area, hint_area, tab_area, body_area) = (chunks[0], chunks[1], chunks[2], chunks[3]);
    app.hitbox.inspector_tabs = tab_area;
    app.hitbox.inspector_body = body_area;

    if has_sql {
        let single_sql = app.last_sql.replace('\n', " ");
        let sql_line = Line::from(vec![
            Span::styled(" ❯ ", theme.fg_bold(theme.accent)),
            Span::styled(
                truncate_ellipsis(&single_sql, usize::from(sql_area.width).saturating_sub(4)),
                theme.secondary_style(),
            ),
        ]);
        frame.render_widget(
            Paragraph::new(sql_line).style(Style::default().bg(theme.bg)),
            sql_area,
        );
    }

    if show_explore_hints {
        let hint_line = Line::from(Span::styled(
            truncate_ellipsis(INSPECTOR_EXPLORE_HINTS, usize::from(hint_area.width)),
            theme.muted_style(),
        ));
        frame.render_widget(
            Paragraph::new(hint_line).style(Style::default().bg(theme.bg)),
            hint_area,
        );
    }

    let res_label = if app.grid.has_data() {
        format!(
            " 1 Results ({}×{}) ",
            app.grid.total_rows,
            app.grid.columns.len()
        )
    } else {
        " 1 Results ".to_owned()
    };
    let prof_label = if app.live.active {
        " 3 Heartbeat ● "
    } else {
        " 3 Profile "
    };
    let tabs = [
        (InspectorTab::Results, res_label),
        (InspectorTab::Plan, " 2 Plan ".to_owned()),
        (InspectorTab::Profile, prof_label.to_owned()),
    ];

    let mut spans = Vec::new();
    for (item_tab, label) in tabs {
        let style = if tab == item_tab {
            theme.selected_style().add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(theme.ink_muted).bg(theme.surface)
        };
        spans.push(Span::styled(label, style));
        spans.push(Span::styled(" ", Style::default().bg(theme.surface)));
    }
    frame.render_widget(
        Paragraph::new(Line::from(spans)).style(Style::default().bg(theme.surface)),
        tab_area,
    );

    match tab {
        InspectorTab::Results => {
            let active_sort = app.explore.active_sort();
            app.grid.render(
                frame,
                body_area,
                theme,
                true,
                app.session.settings.render.show_types,
                active_sort,
            );
        }
        InspectorTab::Plan => app.plan.render(frame, body_area, theme),
        InspectorTab::Profile => app.profile.render(frame, body_area, &app.live, theme),
    }
}

fn render_history_modal(
    app: &WorkbenchApp,
    frame: &mut Frame<'_>,
    area: Rect,
    query: &str,
    selected: usize,
    theme: Theme,
) {
    let inner = modal_frame(
        frame,
        area,
        " HISTORY SEARCH (^R) ",
        " ↑/↓ Select · Enter Load · Esc Cancel ",
        theme.surface,
        theme,
    );
    if inner.height < 3 {
        return;
    }
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .split(inner);

    let filter_line = Line::from(vec![
        Span::styled(" Filter: ", theme.fg_bold(theme.accent)),
        Span::styled(format!("{query}▏"), theme.fg(theme.ink)),
    ]);
    frame.render_widget(Paragraph::new(filter_line), chunks[0]);
    frame.render_widget(
        Paragraph::new(Span::styled(
            "─".repeat(usize::from(inner.width)),
            theme.muted_style(),
        )),
        chunks[1],
    );

    let matches = app.filtered_history(query);
    let visible_h = usize::from(chunks[2].height);
    let scroll = selected.saturating_sub(visible_h.saturating_sub(1));
    let max_w = usize::from(chunks[2].width).saturating_sub(2);
    let items: Vec<ListItem<'_>> = matches
        .iter()
        .enumerate()
        .skip(scroll)
        .take(visible_h)
        .map(|(idx, entry)| {
            let display = truncate_ellipsis(&entry.replace('\n', " ↵ "), max_w);
            let style = if idx == selected {
                theme.selected_style().add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(theme.ink).bg(theme.surface)
            };
            ListItem::new(format!(" {display}")).style(style)
        })
        .collect();
    if items.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled(
                "  (no matching history entries)",
                theme.muted_style(),
            )),
            chunks[2],
        );
    } else {
        frame.render_widget(List::new(items), chunks[2]);
    }
}

fn modal_frame(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    footer: &str,
    bg: Color,
    theme: Theme,
) -> Rect {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(theme.border_style(true))
        .style(Style::default().bg(bg))
        .title(Span::styled(title, theme.title_style(true)))
        .title_bottom(Line::from(Span::styled(footer, theme.muted_style())).right_aligned());
    let inner = block.inner(area);
    frame.render_widget(Clear, area);
    frame.render_widget(block, area);
    inner
}

fn render_export_modal(
    frame: &mut Frame<'_>,
    area: Rect,
    path: &str,
    format_idx: usize,
    error: Option<&str>,
    theme: Theme,
) {
    let inner = modal_frame(
        frame,
        area,
        " EXPORT RESULTS ",
        " Tab Format · Enter Write · Esc Cancel ",
        theme.surface,
        theme,
    );

    let mut fmt_spans = vec![Span::styled(" Format: ", theme.secondary_style())];
    for (idx, fmt) in EXPORT_FORMATS.iter().enumerate() {
        let style = if idx == format_idx {
            theme.active_cell_style()
        } else {
            theme.muted_style()
        };
        fmt_spans.push(Span::styled(format!(" {} ", fmt.name()), style));
        fmt_spans.push(Span::raw(" "));
    }

    let mut lines = vec![
        Line::raw(""),
        Line::from(fmt_spans),
        Line::raw(""),
        Line::from(vec![
            Span::styled(" Path  : ", theme.secondary_style()),
            Span::styled(format!("{path}▏"), theme.fg(theme.ink)),
        ]),
    ];
    if let Some(err) = error {
        lines.push(Line::raw(""));
        lines.push(Line::from(Span::styled(
            format!(" {err}"),
            theme.fg(theme.err),
        )));
    }
    frame.render_widget(
        Paragraph::new(lines)
            .style(Style::default().bg(theme.surface))
            .wrap(Wrap { trim: false }),
        inner,
    );
}

#[expect(
    clippy::too_many_arguments,
    reason = "renders all fields of Modal::ColumnFilter without borrowing WorkbenchApp"
)]
fn render_column_filter_modal(
    frame: &mut Frame<'_>,
    area: Rect,
    column: &str,
    kind: GridCellKind,
    op_idx: usize,
    value: &str,
    error: Option<&str>,
    theme: Theme,
) {
    let title = format!(" FILTER COLUMN · {column} ");
    let inner = modal_frame(
        frame,
        area,
        &title,
        " Tab Op · ^U Clear · Enter Apply · Esc Back ",
        theme.surface,
        theme,
    );

    let mut op_spans = vec![Span::styled(" Op    : ", theme.secondary_style())];
    for (idx, op) in FILTER_OPS.iter().enumerate() {
        let style = if idx == op_idx {
            theme.active_cell_style()
        } else {
            theme.muted_style()
        };
        op_spans.push(Span::styled(format!(" {} ", op.label()), style));
        op_spans.push(Span::raw(" "));
    }

    let op = FILTER_OPS[op_idx % FILTER_OPS.len()];
    let preview = format_filter_predicate(column, op, value, kind);
    let mut lines = vec![
        Line::raw(""),
        Line::from(op_spans),
        Line::raw(""),
        Line::from(vec![
            Span::styled(" Value : ", theme.secondary_style()),
            Span::styled(format!("{value}▏"), theme.fg(theme.ink)),
        ]),
        Line::raw(""),
        Line::from(vec![
            Span::styled(" SQL   : ", theme.muted_style()),
            Span::styled(
                truncate_ellipsis(
                    &format!("WHERE {preview}"),
                    usize::from(inner.width).saturating_sub(10),
                ),
                theme.secondary_style(),
            ),
        ]),
    ];
    if let Some(err) = error {
        lines.push(Line::raw(""));
        lines.push(Line::from(Span::styled(
            format!(" {err}"),
            theme.fg(theme.err),
        )));
    }
    frame.render_widget(
        Paragraph::new(lines)
            .style(Style::default().bg(theme.surface))
            .wrap(Wrap { trim: false }),
        inner,
    );
}

fn render_help_modal(frame: &mut Frame<'_>, area: Rect, theme: Theme) {
    let inner = modal_frame(
        frame,
        area,
        " GOOSEDB REPL · SHORTCUTS & COMMANDS ",
        " Esc / Enter / F1 to close ",
        theme.surface,
        theme,
    );

    let sec =
        |t: &'static str| Line::from(Span::styled(format!(" {t}"), theme.fg_bold(theme.accent)));
    let row = |k: &'static str, d: &'static str| {
        Line::from(vec![
            Span::styled(format!("  {k:<18}"), theme.footer_key_style()),
            Span::styled(d, theme.fg(theme.ink)),
        ])
    };

    let lines = vec![
        sec("REPL PROMPT & COMPLETION"),
        row(
            "Enter",
            "Run complete SQL (`;` / dot-command), or continue multiline SQL",
        ),
        row(
            "Shift / Alt+Enter",
            "Insert newline in prompt (F5 runs immediately, F6 EXPLAIN)",
        ),
        row(
            "Tab / . / tbl.",
            "Hierarchical completion (→/Enter expand, ← step back)",
        ),
        row("Right / End", "Accept dimmed inline history ghost hint"),
        row(
            "Up / Down",
            "Browse history on first/last line · Ctrl+R fuzzy search",
        ),
        Line::raw(""),
        sec("ON-DEMAND OVERLAYS & THEME"),
        row(
            "Ctrl+O / F2",
            "Open interactive 2D Result Grid (f/= filter, s sort, g group, e edit SQL)",
        ),
        row(
            "? <question>",
            "External NL-to-SQL hook via GOOSE_AI_CMD (populates prompt only)",
        ),
        row(
            "Ctrl+B",
            "Open Catalog & Schema Explorer overlay (Enter previews)",
        ),
        row(
            "Ctrl+S",
            "Export full latest result (CSV, TSV, JSONL, JSON, Markdown)",
        ),
        row(
            "Ctrl+T / F8",
            "Toggle Studio Dark / Paper Light (auto-detected on start)",
        ),
        row("Ctrl+L", "Clear transcript screen"),
        row(
            "Ctrl+C / Ctrl+Q",
            "Cancel running query · Clear prompt · Double ^C or ^Q exits",
        ),
        Line::raw(""),
        sec("DOT-COMMANDS & SAMPLES"),
        row(
            ".connect [target]",
            "Switch to `local`, local .goose/dir, or HTTP coordinator",
        ),
        row(
            ".use / .tables",
            "Switch catalog/ns (USE), list catalogs (\\l), tables (\\dt, \\d)",
        ),
        row(
            ".explain / .perf",
            "Toggle inline plans or white-box operator profile bars",
        ),
        row(
            "Samples",
            "SELECT * FROM sample_datasets();   CALL sample_query('tpch', 6);",
        ),
    ];

    frame.render_widget(
        Paragraph::new(lines)
            .style(Style::default().bg(theme.surface))
            .wrap(Wrap { trim: false }),
        inner,
    );
}

pub(crate) fn replace_extension(path: &str, format: OutputFormat) -> String {
    let ext = match format {
        OutputFormat::Csv => "csv",
        OutputFormat::Tsv => "tsv",
        OutputFormat::Jsonl => "jsonl",
        OutputFormat::Json => "json",
        OutputFormat::Markdown => "md",
        _ => "txt",
    };
    let pb = PathBuf::from(path);
    let stem = pb
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("results");
    if let Some(parent) = pb.parent().filter(|p| !p.as_os_str().is_empty()) {
        parent.join(format!("{stem}.{ext}")).display().to_string()
    } else {
        format!("{stem}.{ext}")
    }
}
