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

//! Prompt formatting, composer widget rendering, and SQL line syntax highlighting.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use crate::repl::syntax::Token;
use crate::repl::syntax::bracket_pair;
use crate::repl::syntax::is_function;
use crate::repl::syntax::is_keyword;
use crate::repl::syntax::tokens;
use crate::tui::editor::SqlEditor;
use crate::tui::editor::completion::render_completion_menu;
use crate::tui::editor::display_width_up_to;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

/// Formats the context-aware interactive prompt prefix reflecting target and active catalog:
/// - Embedded default: `" goose> "`
/// - Embedded with non-default catalog/namespace: `" goose (lake)> "` / `" goose (lake.ns)> "`
/// - Connected cluster/server: `" goose [host]> "` / `" goose [host:lake]> "`
pub(crate) fn format_prompt(connection_label: &str) -> String {
    if let Some(rest) = connection_label.strip_prefix("remote:") {
        let (host, cat) = rest.split_once('/').unwrap_or((rest, "default"));
        if cat.is_empty() || cat == "default" {
            return format!(" goose [{host}]> ");
        }
        return format!(" goose [{host}:{cat}]> ");
    }
    if let Some(rest) = connection_label.strip_prefix("local:") {
        let (_, cat) = rest.split_once('/').unwrap_or((rest, "default"));
        if cat.is_empty() || cat == "default" {
            return " goose> ".to_owned();
        }
        return format!(" goose ({cat})> ");
    }
    " goose> ".to_owned()
}

/// Visual rendering context passed to [`SqlEditor::render_composer`].
pub(crate) struct ComposerRenderCtx<'a> {
    pub(crate) prompt: &'a str,
    pub(crate) focused: bool,
    pub(crate) running: bool,
    pub(crate) ghost_hint: Option<&'a str>,
}

impl SqlEditor {
    fn ensure_cursor_visible(&mut self, visible_rows: usize, visible_cols: usize) {
        let visible_rows = visible_rows.max(1);
        let visible_cols = visible_cols.max(1);
        if self.cursor_row < self.scroll_row {
            self.scroll_row = self.cursor_row;
        } else if self.cursor_row >= self.scroll_row + visible_rows {
            self.scroll_row = self.cursor_row + 1 - visible_rows;
        }
        let col_x = display_width_up_to(&self.lines[self.cursor_row], self.cursor_col);
        if col_x < self.scroll_col {
            self.scroll_col = col_x;
        } else if col_x >= self.scroll_col + visible_cols {
            self.scroll_col = col_x + 1 - visible_cols;
        }
    }

    /// Renders the bottom prompt composer with active context prompt, aligned continuation
    /// `-> ` lines, syntax highlighting, ghost history hint, and optional floating completion
    /// menu above it. Returns terminal cursor `(x, y)` if focused.
    pub(crate) fn render_composer(
        &mut self,
        frame: &mut Frame<'_>,
        area: Rect,
        theme: Theme,
        ctx: ComposerRenderCtx<'_>,
    ) -> Option<(u16, u16)> {
        if area.width == 0 || area.height == 0 {
            return None;
        }

        let prompt_str = if ctx.running {
            " ◉  ".to_owned()
        } else {
            ctx.prompt.to_owned()
        };
        let prompt_width = prompt_str.width();
        let cont_prompt = if prompt_width >= 4 {
            format!("{}-> ", " ".repeat(prompt_width.saturating_sub(3)))
        } else {
            " -> ".to_owned()
        };
        let text_width = usize::from(area.width).saturating_sub(prompt_width);
        let visible_rows = usize::from(area.height);
        self.ensure_cursor_visible(visible_rows, text_width);

        let full = self.text();
        let cursor_byte = self.cursor_byte_offset();
        let brackets = bracket_pair(&full, cursor_byte);
        let mut line_starts = Vec::with_capacity(self.lines.len());
        let mut acc = 0usize;
        for line in &self.lines {
            line_starts.push(acc);
            acc += line.len() + 1;
        }

        let mut rendered = Vec::with_capacity(visible_rows);
        let empty_placeholder = self.is_empty();
        for screen_row in 0..visible_rows {
            let line_idx = self.scroll_row + screen_row;
            if line_idx >= self.lines.len() {
                break;
            }
            let prompt_span = if line_idx == 0 {
                let style = if ctx.running {
                    Style::default().fg(theme.warn).add_modifier(Modifier::BOLD)
                } else if ctx.focused {
                    if theme.is_mono() {
                        Style::default().add_modifier(Modifier::BOLD)
                    } else {
                        Style::default()
                            .fg(theme.brand_orange)
                            .add_modifier(Modifier::BOLD)
                    }
                } else {
                    theme.muted_style()
                };
                Span::styled(prompt_str.clone(), style)
            } else {
                Span::styled(cont_prompt.clone(), theme.muted_style())
            };

            let mut spans = vec![prompt_span];
            if empty_placeholder && line_idx == 0 {
                let hint = if ctx.running {
                    "Query running… press Ctrl+C to cancel"
                } else {
                    "Type SQL or .help · Enter runs complete SQL · Tab completes"
                };
                spans.push(Span::styled(
                    truncate_ellipsis(hint, text_width),
                    theme.muted_style(),
                ));
            } else {
                let line_text = &self.lines[line_idx];
                let line_global_start = line_starts[line_idx];
                spans.extend(highlight_sql_line(
                    line_text,
                    line_global_start,
                    brackets,
                    self.scroll_col,
                    text_width,
                    theme,
                ));
                if line_idx == self.cursor_row
                    && let Some(ghost) = ctx.ghost_hint
                {
                    let used = line_text.width().saturating_sub(self.scroll_col);
                    let rem = text_width.saturating_sub(used);
                    if rem > 0 {
                        spans.push(Span::styled(
                            truncate_ellipsis(ghost, rem),
                            theme.muted_style(),
                        ));
                    }
                }
            }
            rendered.push(Line::from(spans));
        }

        let para = Paragraph::new(rendered).style(Style::default().fg(theme.ink).bg(theme.recess));
        frame.render_widget(para, area);

        let cursor_pos = if ctx.focused && self.cursor_row >= self.scroll_row {
            let rel_row = self.cursor_row - self.scroll_row;
            let col_x = display_width_up_to(&self.lines[self.cursor_row], self.cursor_col);
            if rel_row < visible_rows && col_x >= self.scroll_col {
                let rel_col = col_x - self.scroll_col;
                if rel_col <= text_width {
                    let cx = area
                        .x
                        .saturating_add((prompt_width + rel_col) as u16)
                        .min(area.x + area.width.saturating_sub(1));
                    let cy = area.y.saturating_add(rel_row as u16);
                    Some((cx, cy))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        if let Some(popup) = &self.completion {
            render_completion_menu(frame, area, popup, theme);
        }

        cursor_pos
    }
}

pub fn highlight_sql_line(
    line: &str,
    global_start: usize,
    brackets: Option<(usize, usize)>,
    scroll_col: usize,
    max_width: usize,
    theme: Theme,
) -> Vec<Span<'static>> {
    if line.is_empty() || max_width == 0 {
        return Vec::new();
    }
    let mut colored_chars: Vec<(char, Style)> = Vec::with_capacity(line.len());
    if line.trim_start().starts_with(['.', '\\']) {
        let leading = line.len() - line.trim_start().len();
        let cmd_end = line[leading..]
            .find(char::is_whitespace)
            .map_or(line.len(), |n| leading + n);
        let cmd_style = if theme.is_mono() {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default()
                .fg(theme.purple)
                .add_modifier(Modifier::BOLD)
        };
        let rest_style = Style::default().fg(theme.ink);
        for (byte_i, ch) in line.char_indices() {
            let style = if byte_i >= leading && byte_i < cmd_end {
                cmd_style
            } else {
                rest_style
            };
            colored_chars.push((ch, style));
        }
    } else {
        for (start, end, token) in tokens(line) {
            let text = &line[start..end];
            let global_pos = global_start + start;
            let style = if theme.is_mono() {
                match token {
                    Token::Word if is_keyword(text) => {
                        Style::default().add_modifier(Modifier::BOLD)
                    }
                    Token::Comment => Style::default().add_modifier(Modifier::DIM),
                    Token::Other
                        if brackets.is_some_and(|(a, b)| global_pos == a || global_pos == b) =>
                    {
                        Style::default().add_modifier(Modifier::REVERSED)
                    }
                    _ => Style::default(),
                }
            } else {
                match token {
                    Token::Word if is_keyword(text) => Style::default()
                        .fg(theme.syn_kw)
                        .add_modifier(Modifier::BOLD),
                    Token::Word if is_function(text) => Style::default().fg(theme.syn_fn),
                    Token::Number => Style::default().fg(theme.syn_num),
                    Token::String | Token::OpenString => Style::default().fg(theme.syn_str),
                    Token::Comment => Style::default()
                        .fg(theme.syn_com)
                        .add_modifier(Modifier::ITALIC),
                    Token::Other
                        if brackets.is_some_and(|(a, b)| global_pos == a || global_pos == b) =>
                    {
                        Style::default()
                            .fg(theme.ink)
                            .bg(theme.selection_bg)
                            .add_modifier(Modifier::BOLD)
                    }
                    Token::Other
                        if matches!(text, "=" | "<" | ">" | "+" | "-" | "*" | "/" | ";") =>
                    {
                        Style::default().fg(theme.syn_op)
                    }
                    _ => Style::default().fg(theme.ink),
                }
            };
            for ch in text.chars() {
                colored_chars.push((ch, style));
            }
        }
    }

    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut cur_x = 0usize;
    let mut cur_buf = String::new();
    let mut cur_style: Option<Style> = None;

    for (ch, style) in colored_chars {
        let ch_w = if ch == '\t' {
            2
        } else {
            ch.width().unwrap_or(0)
        };
        let next_x = cur_x + ch_w;
        if next_x <= scroll_col {
            cur_x = next_x;
            continue;
        }
        if cur_x >= scroll_col + max_width {
            break;
        }
        if cur_style != Some(style) {
            if let Some(prev) = cur_style.take()
                && !cur_buf.is_empty()
            {
                spans.push(Span::styled(std::mem::take(&mut cur_buf), prev));
            }
            cur_style = Some(style);
        }
        if ch == '\t' {
            cur_buf.push_str("  ");
        } else {
            cur_buf.push(ch);
        }
        cur_x = next_x;
    }
    if let Some(style) = cur_style
        && !cur_buf.is_empty()
    {
        spans.push(Span::styled(cur_buf, style));
    }
    spans
}
