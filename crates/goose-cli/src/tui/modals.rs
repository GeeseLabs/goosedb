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

//! On-demand read-only overlays for the REPL workbench (`Ctrl+O`, `Ctrl+R`, `F1`).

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

use crate::tui::app::InspectorTab;
use crate::tui::app::Modal;
use crate::tui::app::WorkbenchApp;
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
    }
}

fn render_inspector_modal(
    app: &mut WorkbenchApp,
    frame: &mut Frame<'_>,
    area: Rect,
    tab: InspectorTab,
    theme: Theme,
) {
    let inner = modal_frame(
        frame,
        area,
        " RESULT INSPECTOR (^O) ",
        " 1-3 Tabs · ↑↓←→ Pan · ↵ Cell · q/Esc Close ",
        theme.bg,
        theme,
    );
    if inner.width == 0 || inner.height < 2 {
        return;
    }

    let has_sql = !app.last_sql.is_empty() && inner.height >= 4;
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(u16::from(has_sql)),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .split(inner);
    let (sql_area, tab_area, body_area) = (chunks[0], chunks[1], chunks[2]);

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
            app.grid.render(
                frame,
                body_area,
                theme,
                true,
                app.session.settings.render.show_types,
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

fn render_help_modal(frame: &mut Frame<'_>, area: Rect, theme: Theme) {
    let inner = modal_frame(
        frame,
        area,
        " GOOSEDB REPL · SHORTCUTS & COMMANDS ",
        " Esc / q / Enter / F1 to close ",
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
        sec("PROMPT, COMPLETION & EDITOR"),
        row(
            "Enter",
            "Run complete SQL (`;` / SHOW / DESCRIBE / SUMMARIZE / USE / SET)",
        ),
        row(
            "Shift/Alt+Enter",
            "Insert newline (F5 run · F6 EXPLAIN VERBOSE)",
        ),
        row("Ctrl+X Ctrl+E", "Edit SQL buffer in $VISUAL / $EDITOR"),
        row(
            "Tab / . / tbl.",
            "Complete tables, local files, columns, and dot-commands",
        ),
        row(
            "Right / Up / ^R",
            "Accept history hint · browse history · fuzzy search",
        ),
        sec("VIEWER & SESSION"),
        row(
            "Ctrl+O / F2",
            "Open read-only 2D Result, Plan & Profile viewer (q/Esc exits)",
        ),
        row(
            "Ctrl+T / ^L",
            "Toggle Dark/Light theme · Clear terminal screen",
        ),
        row(
            "Ctrl+C / Ctrl+Q",
            "Cancel query · Clear prompt · Double ^C or ^Q exits",
        ),
        sec("CLIENT COMMANDS & SAMPLES"),
        row(
            ".mode / .expanded",
            "Switch output format or expanded cards (\\x, \\G)",
        ),
        row(
            ".output / .once",
            "Redirect results to a file or back to stdout",
        ),
        row(
            ".read / .cd",
            "Execute a SQL script (\\i) or change working directory",
        ),
        row(
            ".connect / .quit",
            "Switch connection target · exit REPL (\\q)",
        ),
        row(
            "Samples",
            "SELECT * FROM sample_datasets(); CALL sample_query('tpch', 6);",
        ),
    ];

    frame.render_widget(
        Paragraph::new(lines)
            .style(Style::default().bg(theme.surface))
            .wrap(Wrap { trim: false }),
        inner,
    );
}
