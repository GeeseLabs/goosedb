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

//! Interactive 2D result data grid, cell inspector, and lossless result export.

use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Block;
use ratatui::widgets::Borders;
use ratatui::widgets::Clear;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Wrap;
use unicode_width::UnicodeWidthStr as _;

use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::GridCell;
use crate::output::GridCellKind;
use crate::output::GridColumn;
use crate::output::QueryOutput;
use crate::output::RenderOptions;
use crate::tui::explore::SortDir;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

/// Hit-test outcome when clicking inside [`ResultGrid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridClick {
    None,
    Cell,
    Header(usize),
}

/// Maximum rows materialized into the interactive grid (export still writes all rows).
const MAX_GRID_ROWS: usize = 50_000;
const MIN_COL_WIDTH: usize = 6;
const MAX_COL_WIDTH: usize = 36;

#[derive(Clone)]
pub struct ResultGrid {
    pub(crate) columns: Vec<GridColumn>,
    rows: Vec<Vec<GridCell>>,
    pub total_rows: usize,
    wall_ms: f64,
    bytes_scanned: u64,
    pruned_row_groups: u64,
    pub selected_row: usize,
    pub selected_col: usize,
    scroll_row: usize,
    scroll_col: usize,
    col_widths: Vec<usize>,
    last_visible_cols: Vec<(usize, usize)>,
    raw_output: Option<Arc<QueryOutput>>,
}

impl Default for ResultGrid {
    fn default() -> Self {
        Self::empty()
    }
}

impl ResultGrid {
    pub(crate) fn empty() -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            total_rows: 0,
            wall_ms: 0.0,
            bytes_scanned: 0,
            pruned_row_groups: 0,
            selected_row: 0,
            selected_col: 0,
            scroll_row: 0,
            scroll_col: 0,
            col_widths: Vec::new(),
            last_visible_cols: Vec::new(),
            raw_output: None,
        }
    }

    pub(crate) fn from_output(output: Arc<QueryOutput>, options: &RenderOptions) -> Self {
        let cap = if options.max_rows > 0 {
            options.max_rows.min(MAX_GRID_ROWS)
        } else {
            MAX_GRID_ROWS
        };
        let (columns, rows, total_rows) = output.extract_grid(options, cap);
        let col_widths = compute_col_widths(&columns, &rows, options.max_col_width);
        Self {
            columns,
            rows,
            total_rows,
            wall_ms: output.wall_ms,
            bytes_scanned: output.bytes_scanned,
            pruned_row_groups: output.pruned_row_groups,
            selected_row: 0,
            selected_col: 0,
            scroll_row: 0,
            scroll_col: 0,
            col_widths,
            last_visible_cols: Vec::new(),
            raw_output: Some(output),
        }
    }

    pub(crate) fn has_data(&self) -> bool {
        !self.columns.is_empty()
    }

    pub(crate) fn can_export(&self) -> bool {
        self.raw_output.is_some()
    }

    pub(crate) fn export_to(
        &self,
        path: &Path,
        format: OutputFormat,
        base: &RenderOptions,
    ) -> exn::Result<usize, CliError> {
        let Some(output) = &self.raw_output else {
            exn::bail!(CliError::invalid_arg("No query result to export"));
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                CliError::invalid_arg(format!(
                    "Could not create directory '{}': {e}",
                    parent.display()
                ))
            })?;
        }
        let file = File::create(path).map_err(|e| {
            CliError::invalid_arg(format!("Could not create '{}': {e}", path.display()))
        })?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let mut opts = base.clone();
        opts.format = format;
        opts.max_rows = 0;
        opts.terminal = false;
        opts.color = false;
        opts.agent_table = false;
        let mut sink = std::io::sink();
        crate::output::render_sql_output(output, &opts, false, false, &mut writer, &mut sink)
            .map_err(crate::repl::output_error)?;
        writer.flush().map_err(crate::repl::output_error)?;
        Ok(self.total_rows)
    }

    pub(crate) fn selected_cell(&self) -> Option<(&GridColumn, &GridCell, usize, usize)> {
        let col = self.columns.get(self.selected_col)?;
        let cell = self.rows.get(self.selected_row)?.get(self.selected_col)?;
        Some((col, cell, self.selected_row, self.selected_col))
    }

    pub(crate) fn selected_column(&self) -> Option<&GridColumn> {
        self.columns.get(self.selected_col)
    }

    pub(crate) fn selected_column_name(&self) -> Option<&str> {
        self.selected_column().map(|c| c.name.as_str())
    }

    pub(crate) fn select_column_by_name(&mut self, name: &str) -> bool {
        if let Some(idx) = self.columns.iter().position(|c| c.name == name) {
            self.selected_col = idx;
            true
        } else {
            false
        }
    }

    pub(crate) fn move_up(&mut self, n: usize) {
        self.selected_row = self.selected_row.saturating_sub(n);
    }

    pub(crate) fn move_down(&mut self, n: usize) {
        if !self.rows.is_empty() {
            self.selected_row = (self.selected_row + n).min(self.rows.len() - 1);
        }
    }

    pub(crate) fn move_left(&mut self) {
        self.selected_col = self.selected_col.saturating_sub(1);
    }

    pub(crate) fn move_right(&mut self) {
        if !self.columns.is_empty() {
            self.selected_col = (self.selected_col + 1).min(self.columns.len() - 1);
        }
    }

    pub(crate) fn jump_top(&mut self) {
        self.selected_row = 0;
    }

    pub(crate) fn jump_bottom(&mut self) {
        if !self.rows.is_empty() {
            self.selected_row = self.rows.len() - 1;
        }
    }

    pub(crate) fn jump_first_col(&mut self) {
        self.selected_col = 0;
    }

    pub(crate) fn jump_last_col(&mut self) {
        if !self.columns.is_empty() {
            self.selected_col = self.columns.len() - 1;
        }
    }

    pub(crate) fn click_at(&mut self, rel_x: usize, rel_y: usize, show_types: bool) -> GridClick {
        if self.columns.is_empty() {
            return GridClick::None;
        }
        let header_lines = if show_types { 3 } else { 2 };
        let is_header = rel_y == 0 || (show_types && rel_y == 1);
        let col_hit = self.column_at_x(rel_x);
        if is_header {
            if let Some(col_idx) = col_hit {
                self.selected_col = col_idx;
                return GridClick::Header(col_idx);
            }
            return GridClick::None;
        }
        if rel_y < header_lines || self.rows.is_empty() {
            return GridClick::None;
        }
        let target_row = self.scroll_row + (rel_y - header_lines);
        if target_row < self.rows.len() {
            self.selected_row = target_row;
        }
        if let Some(col_idx) = col_hit {
            self.selected_col = col_idx;
        }
        GridClick::Cell
    }

    fn column_at_x(&self, rel_x: usize) -> Option<usize> {
        let gutter = self.gutter_width();
        let start_x = gutter + 3; // " {:>gutter$} │"
        if rel_x < start_x {
            return None;
        }
        let mut cursor_x = start_x;
        if !self.last_visible_cols.is_empty() {
            for &(col_idx, w) in &self.last_visible_cols {
                if rel_x < cursor_x + w + 3 {
                    return Some(col_idx);
                }
                cursor_x += w + 3;
            }
            return None;
        }
        for (col_idx, &w) in self
            .col_widths
            .iter()
            .enumerate()
            .take(self.columns.len())
            .skip(self.scroll_col)
        {
            if rel_x < cursor_x + w + 3 {
                return Some(col_idx);
            }
            cursor_x += w + 3;
        }
        None
    }

    fn gutter_width(&self) -> usize {
        self.rows.len().max(9).to_string().len().max(2)
    }

    pub(crate) fn render(
        &mut self,
        frame: &mut Frame<'_>,
        area: Rect,
        theme: Theme,
        focused: bool,
        show_types: bool,
        active_sort: Option<(&str, SortDir)>,
    ) {
        if area.width == 0 || area.height == 0 {
            return;
        }
        if !self.has_data() {
            let msg = if self.raw_output.is_some() {
                "  Query succeeded with 0 columns."
            } else {
                "  Run a query with F5 / Alt+Enter, or press Enter on a table in the Catalog."
            };
            let para = Paragraph::new(Line::from(Span::styled(msg, theme.muted_style())))
                .style(Style::default().bg(theme.bg));
            frame.render_widget(para, area);
            return;
        }

        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(3), Constraint::Length(1)])
            .split(area);
        let grid_area = chunks[0];
        let summary_area = chunks[1];

        let show_type_row = show_types && grid_area.height >= 5;
        let header_rows = if show_type_row { 3 } else { 2 };
        let body_rows = usize::from(grid_area.height).saturating_sub(header_rows);

        // Maintain vertical scroll.
        if body_rows > 0 {
            if self.selected_row < self.scroll_row {
                self.scroll_row = self.selected_row;
            } else if self.selected_row >= self.scroll_row + body_rows {
                self.scroll_row = self.selected_row + 1 - body_rows;
            }
        }

        // Maintain horizontal column scroll so selected_col is visible.
        let gutter_w = self.gutter_width();
        let avail_w = usize::from(grid_area.width).saturating_sub(gutter_w + 4);
        if self.selected_col < self.scroll_col {
            self.scroll_col = self.selected_col;
        } else {
            while self.scroll_col < self.selected_col {
                let span_w: usize = (self.scroll_col..=self.selected_col)
                    .map(|c| self.col_widths[c] + 3)
                    .sum();
                if span_w <= avail_w {
                    break;
                }
                self.scroll_col += 1;
            }
        }

        // Determine visible column slice.
        let mut visible_cols: Vec<(usize, usize)> = Vec::new();
        let mut used_w = 0usize;
        for (col_idx, &desired) in self
            .col_widths
            .iter()
            .enumerate()
            .take(self.columns.len())
            .skip(self.scroll_col)
        {
            let sep = if visible_cols.is_empty() { 0 } else { 3 };
            if !visible_cols.is_empty() && used_w + sep + MIN_COL_WIDTH > avail_w {
                break;
            }
            let remaining = avail_w.saturating_sub(used_w + sep);
            let width = desired.min(remaining.max(1));
            visible_cols.push((col_idx, width));
            used_w += sep + width;
            if used_w >= avail_w {
                break;
            }
        }
        self.last_visible_cols = visible_cols.clone();

        let has_left = self.scroll_col > 0;
        let has_right = visible_cols
            .last()
            .is_some_and(|&(last, _)| last + 1 < self.columns.len());

        let sep_style = if theme.is_mono() {
            Style::default().add_modifier(Modifier::DIM)
        } else {
            Style::default().fg(theme.border)
        };
        let header_style = Style::default()
            .fg(theme.ink)
            .bg(theme.surface)
            .add_modifier(Modifier::BOLD);
        let type_style = if theme.is_mono() {
            Style::default().add_modifier(Modifier::DIM)
        } else {
            Style::default().fg(theme.info).bg(theme.surface)
        };

        let mut lines: Vec<Line<'static>> = Vec::with_capacity(usize::from(grid_area.height));

        // Header line 1: column names.
        let mut h_spans = vec![
            Span::styled(
                format!(" {:>gutter_w$} ", if has_left { "◂#" } else { "#" }),
                Style::default().fg(theme.ink_muted).bg(theme.surface),
            ),
            Span::styled("│", sep_style.bg(theme.surface)),
        ];
        for (i, &(col_idx, width)) in visible_cols.iter().enumerate() {
            if i > 0 {
                h_spans.push(Span::styled("│", sep_style.bg(theme.surface)));
            }
            let col = &self.columns[col_idx];
            let sort_glyph =
                active_sort.and_then(|(s_col, dir)| (s_col == col.name).then_some(dir.glyph()));
            let style = if focused && col_idx == self.selected_col {
                if theme.is_mono() {
                    Style::default().add_modifier(Modifier::BOLD | Modifier::REVERSED)
                } else {
                    Style::default()
                        .fg(theme.accent)
                        .bg(theme.surface)
                        .add_modifier(Modifier::BOLD)
                }
            } else if sort_glyph.is_some() && !theme.is_mono() {
                Style::default()
                    .fg(theme.brand_orange)
                    .bg(theme.surface)
                    .add_modifier(Modifier::BOLD)
            } else {
                header_style
            };
            let header_label = match sort_glyph {
                Some(glyph) if width >= 3 => {
                    let name_part = truncate_ellipsis(&col.name, width.saturating_sub(2));
                    format!("{name_part} {glyph}")
                }
                Some(glyph) => glyph.to_owned(),
                None => col.name.clone(),
            };
            let cell_str = pad_cell(&header_label, width, col.numeric);
            h_spans.push(Span::styled(format!(" {cell_str} "), style));
        }
        if has_right {
            h_spans.push(Span::styled(
                "▸",
                Style::default().fg(theme.accent).bg(theme.surface),
            ));
        }
        lines.push(Line::from(h_spans));

        // Header line 2: column types.
        if show_type_row {
            let mut t_spans = vec![
                Span::styled(
                    format!(" {:>gutter_w$} ", ""),
                    Style::default().fg(theme.ink_muted).bg(theme.surface),
                ),
                Span::styled("│", sep_style.bg(theme.surface)),
            ];
            for (i, &(col_idx, width)) in visible_cols.iter().enumerate() {
                if i > 0 {
                    t_spans.push(Span::styled("│", sep_style.bg(theme.surface)));
                }
                let col = &self.columns[col_idx];
                let type_str = pad_cell(&col.type_label, width, col.numeric);
                t_spans.push(Span::styled(format!(" {type_str} "), type_style));
            }
            lines.push(Line::from(t_spans));
        }

        // Hairline separator.
        let mut rule = format!("{}┼", "─".repeat(gutter_w + 2));
        for (i, &(_, width)) in visible_cols.iter().enumerate() {
            if i > 0 {
                rule.push('┼');
            }
            rule.push_str(&"─".repeat(width + 2));
        }
        lines.push(Line::from(Span::styled(rule, sep_style)));

        // Data rows.
        if self.rows.is_empty() {
            lines.push(Line::from(Span::styled(
                "  (0 rows returned)",
                theme.muted_style(),
            )));
        } else {
            for screen_i in 0..body_rows {
                let row_idx = self.scroll_row + screen_i;
                let Some(row) = self.rows.get(row_idx) else {
                    break;
                };
                let is_sel_row = focused && row_idx == self.selected_row;
                let row_bg = if is_sel_row {
                    theme.selection_bg
                } else if row_idx % 2 == 1 {
                    theme.row_alt_bg
                } else {
                    theme.bg
                };
                let mut r_spans = vec![
                    Span::styled(
                        format!(" {:>gutter_w$} ", row_idx + 1),
                        if is_sel_row {
                            Style::default()
                                .fg(theme.accent)
                                .bg(row_bg)
                                .add_modifier(Modifier::BOLD)
                        } else {
                            Style::default().fg(theme.ink_muted).bg(row_bg)
                        },
                    ),
                    Span::styled("│", sep_style.bg(row_bg)),
                ];
                for (i, &(col_idx, width)) in visible_cols.iter().enumerate() {
                    if i > 0 {
                        r_spans.push(Span::styled("│", sep_style.bg(row_bg)));
                    }
                    let is_active = is_sel_row && col_idx == self.selected_col;
                    let col = &self.columns[col_idx];
                    let cell = &row[col_idx];
                    let single_line = sanitize_single_line(&cell.text);
                    let formatted = pad_cell(&single_line, width, col.numeric);
                    let style = if is_active {
                        theme.active_cell_style()
                    } else if theme.is_mono() {
                        cell_style(cell.kind, theme)
                    } else {
                        cell_style(cell.kind, theme).bg(row_bg)
                    };
                    r_spans.push(Span::styled(format!(" {formatted} "), style));
                }
                lines.push(Line::from(r_spans));
            }
        }

        frame.render_widget(
            Paragraph::new(lines).style(Style::default().bg(theme.bg)),
            grid_area,
        );

        // Summary strip at bottom of Results pane.
        let pos_text = if self.rows.is_empty() {
            format!(" 0 rows · {} cols", self.columns.len())
        } else {
            let col_info = self
                .columns
                .get(self.selected_col)
                .map(|c| format!(" ({}: {})", c.name, c.type_label))
                .unwrap_or_default();
            let cap_note = if self.rows.len() < self.total_rows {
                format!(" (showing {} of {})", self.rows.len(), self.total_rows)
            } else {
                String::new()
            };
            format!(
                " Row {}/{}{} · Col {}/{}{}",
                self.selected_row + 1,
                self.rows.len(),
                cap_note,
                self.selected_col + 1,
                self.columns.len(),
                col_info
            )
        };
        let pruned_note = if self.pruned_row_groups > 0 {
            format!(" · {} pruned RGs", self.pruned_row_groups)
        } else {
            String::new()
        };
        let stats_text = format!(
            " {:.2} ms · {} scanned{pruned_note} ",
            self.wall_ms,
            crate::output::bytes(self.bytes_scanned)
        );
        let pad_len = usize::from(summary_area.width)
            .saturating_sub(pos_text.width())
            .saturating_sub(stats_text.width());
        let summary_line = Line::from(vec![
            Span::styled(pos_text, theme.secondary_style()),
            Span::styled(" ".repeat(pad_len), theme.muted_style()),
            Span::styled(stats_text, theme.muted_style()),
        ]);
        frame.render_widget(
            Paragraph::new(summary_line).style(Style::default().bg(theme.surface)),
            summary_area,
        );
    }
}

pub(crate) fn render_cell_inspector(
    frame: &mut Frame<'_>,
    area: Rect,
    col: &GridColumn,
    cell: &GridCell,
    row_idx: usize,
    scroll: u16,
    theme: Theme,
) {
    let pretty =
        if cell.kind == GridCellKind::Variant || cell.text.trim_start().starts_with(['{', '[']) {
            serde_json::from_str::<serde_json::Value>(&cell.text)
                .and_then(|v| serde_json::to_string_pretty(&v))
                .unwrap_or_else(|_| cell.text.clone())
        } else {
            cell.text.clone()
        };
    let title = format!(
        " CELL INSPECTOR · row {} · {} ({}) ",
        row_idx + 1,
        col.name,
        col.type_label
    );
    let footer = format!(
        " {} chars · ↑/↓ Scroll · Esc / Enter Close ",
        cell.text.chars().count()
    );
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(theme.border_style(true))
        .style(Style::default().bg(theme.surface))
        .title(Span::styled(title, theme.title_style(true)))
        .title_bottom(Line::from(Span::styled(footer, theme.muted_style())).right_aligned());
    let para = Paragraph::new(pretty)
        .block(block)
        .style(Style::default().fg(theme.ink).bg(theme.surface))
        .wrap(Wrap { trim: false })
        .scroll((scroll, 0));
    frame.render_widget(Clear, area);
    frame.render_widget(para, area);
}

pub(crate) fn centered_rect(area: Rect, percent_x: u16, percent_y: u16) -> Rect {
    let w = (u32::from(area.width) * u32::from(percent_x) / 100)
        .max(24)
        .min(u32::from(area.width.saturating_sub(2))) as u16;
    let h = (u32::from(area.height) * u32::from(percent_y) / 100)
        .max(8)
        .min(u32::from(area.height.saturating_sub(2))) as u16;
    let x = area.x + area.width.saturating_sub(w) / 2;
    let y = area.y + area.height.saturating_sub(h) / 2;
    Rect::new(x, y, w, h)
}

fn compute_col_widths(
    columns: &[GridColumn],
    rows: &[Vec<GridCell>],
    max_col_width: Option<usize>,
) -> Vec<usize> {
    let cap = max_col_width.unwrap_or(MAX_COL_WIDTH).max(MIN_COL_WIDTH);
    let mut widths: Vec<usize> = columns
        .iter()
        .map(|c| {
            (c.name.width() + 2)
                .max(c.type_label.width())
                .clamp(MIN_COL_WIDTH, cap)
        })
        .collect();
    for row in rows.iter().take(200) {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                let sample = sanitize_single_line(&cell.text);
                *w = (*w).max(sample.width()).min(cap);
            }
        }
    }
    widths
}

pub(crate) fn cell_style(kind: GridCellKind, theme: Theme) -> Style {
    if theme.is_mono() {
        return match kind {
            GridCellKind::Null => Style::default().add_modifier(Modifier::DIM),
            _ => Style::default(),
        };
    }
    match kind {
        GridCellKind::Null => Style::default()
            .fg(theme.ink_muted)
            .add_modifier(Modifier::ITALIC),
        GridCellKind::Number => Style::default().fg(theme.syn_num),
        GridCellKind::Bool => Style::default().fg(theme.ok),
        GridCellKind::Variant => Style::default().fg(theme.purple),
        GridCellKind::Text => Style::default().fg(theme.ink),
    }
}

pub(crate) fn sanitize_single_line(text: &str) -> String {
    if !text.contains(['\n', '\r', '\t']) {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => out.push('↵'),
            '\r' => {}
            '\t' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

pub(crate) fn pad_cell(text: &str, width: usize, right_align: bool) -> String {
    let clipped = truncate_ellipsis(text, width);
    let pad = width.saturating_sub(clipped.width());
    if right_align {
        format!("{}{clipped}", " ".repeat(pad))
    } else {
        format!("{clipped}{}", " ".repeat(pad))
    }
}
