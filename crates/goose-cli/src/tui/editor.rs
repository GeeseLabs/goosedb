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

//! Auto-growing REPL prompt composer with SQL syntax highlighting, ghost hints, and completion.

use ratatui::Frame;
use ratatui::layout::Rect;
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
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use crate::repl::helper::CatalogSnapshot;
use crate::repl::helper::Completion;
use crate::repl::helper::CompletionKind;
use crate::repl::helper::Token;
use crate::repl::helper::bracket_pair;
use crate::repl::helper::command_completes_path;
use crate::repl::helper::command_requires_arg;
use crate::repl::helper::complete_sql;
use crate::repl::helper::completion_scope;
use crate::repl::helper::is_function;
use crate::repl::helper::is_keyword;
use crate::repl::helper::is_path_completion_context;
use crate::repl::helper::tokens;
use crate::repl::history::ReplHistory;
use crate::tui::catalog::truncate_ellipsis;
use crate::tui::theme::Theme;

const MAX_COMPLETION_ROWS: usize = 8;
pub const MAX_COMPOSER_LINES: usize = 8;

#[derive(Clone, Debug)]
pub struct CompletionPopup {
    pub items: Vec<Completion>,
    pub selected: usize,
    pub replace_byte_start: usize,
    pub scope: String,
}

impl CompletionPopup {
    pub fn next(&mut self) {
        if !self.items.is_empty() {
            self.selected = (self.selected + 1) % self.items.len();
        }
    }

    pub fn prev(&mut self) {
        if !self.items.is_empty() {
            self.selected = (self.selected + self.items.len() - 1) % self.items.len();
        }
    }

    pub fn current(&self) -> Option<&Completion> {
        self.items.get(self.selected)
    }
}

/// Formats the context-aware interactive prompt prefix reflecting target and active catalog:
/// - Embedded default: `" goose> "`
/// - Embedded with non-default catalog/namespace: `" goose (lake)> "` / `" goose (lake.ns)> "`
/// - Connected cluster/server: `" goose [host]> "` / `" goose [host:lake]> "`
pub fn format_prompt(connection_label: &str) -> String {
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
pub struct ComposerRenderCtx<'a> {
    pub prompt: &'a str,
    pub focused: bool,
    pub running: bool,
    pub ghost_hint: Option<&'a str>,
}

#[derive(Clone, Debug)]
pub struct SqlEditor {
    lines: Vec<String>,
    /// 0-based line index.
    pub cursor_row: usize,
    /// 0-based char column index in `lines[cursor_row]`.
    pub cursor_col: usize,
    pub scroll_row: usize,
    pub scroll_col: usize,
    pub completion: Option<CompletionPopup>,
    history_draft: Option<String>,
    history_cursor: Option<usize>,
}

impl Default for SqlEditor {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlEditor {
    pub fn new() -> Self {
        Self {
            lines: vec![String::new()],
            cursor_row: 0,
            cursor_col: 0,
            scroll_row: 0,
            scroll_col: 0,
            completion: None,
            history_draft: None,
            history_cursor: None,
        }
    }

    pub fn text(&self) -> String {
        self.lines.join("\n")
    }

    pub fn is_empty(&self) -> bool {
        self.lines.len() == 1 && self.lines[0].is_empty()
    }

    pub fn line_count(&self) -> usize {
        self.lines.len()
    }

    pub fn desired_height(&self) -> u16 {
        self.lines.len().clamp(1, MAX_COMPOSER_LINES) as u16
    }

    pub fn is_on_first_line(&self) -> bool {
        self.cursor_row == 0
    }

    pub fn is_on_last_line(&self) -> bool {
        self.cursor_row + 1 >= self.lines.len()
    }

    pub fn is_at_end(&self) -> bool {
        self.is_on_last_line() && self.cursor_col == self.lines[self.cursor_row].chars().count()
    }

    pub fn set_text(&mut self, text: &str) {
        let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
        self.lines = normalized.split('\n').map(str::to_owned).collect();
        if self.lines.is_empty() {
            self.lines.push(String::new());
        }
        self.cursor_row = self.lines.len() - 1;
        self.cursor_col = self.lines[self.cursor_row].chars().count();
        self.scroll_row = 0;
        self.scroll_col = 0;
        self.completion = None;
        self.history_cursor = None;
        self.history_draft = None;
    }

    pub fn clear(&mut self) {
        self.set_text("");
    }

    /// Returns the byte offset of the cursor inside `self.text()`.
    pub fn cursor_byte_offset(&self) -> usize {
        let mut offset = 0usize;
        for line in self.lines.iter().take(self.cursor_row) {
            offset += line.len() + 1;
        }
        offset + char_to_byte(&self.lines[self.cursor_row], self.cursor_col)
    }

    /// Finds the most recent history entry matching the current single-line prefix as a ghost hint.
    pub fn ghost_hint(&self, history: &ReplHistory, enabled: bool) -> Option<String> {
        if !enabled || self.is_empty() || !self.is_at_end() || self.completion.is_some() {
            return None;
        }
        let current = self.text();
        if current.contains('\n') {
            return None;
        }
        for entry in history.iter().rev() {
            if entry.len() > current.len()
                && !entry.contains('\n')
                && entry
                    .get(..current.len())
                    .is_some_and(|head| head.eq_ignore_ascii_case(&current))
            {
                return Some(entry[current.len()..].to_owned());
            }
        }
        None
    }

    pub fn accept_ghost_hint(&mut self, history: &ReplHistory, enabled: bool) -> bool {
        if let Some(suffix) = self.ghost_hint(history, enabled) {
            self.insert_str(&suffix);
            true
        } else {
            false
        }
    }

    pub fn insert_char(&mut self, ch: char) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        line.insert(byte_idx, ch);
        self.cursor_col += 1;
    }

    pub fn insert_str(&mut self, text: &str) {
        self.reset_history_browse();
        let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
        if !normalized.contains('\n') {
            let line = &mut self.lines[self.cursor_row];
            let byte_idx = char_to_byte(line, self.cursor_col);
            line.insert_str(byte_idx, &normalized);
            self.cursor_col += normalized.chars().count();
            return;
        }
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        let tail = line.split_off(byte_idx);
        let mut parts = normalized.split('\n');
        if let Some(first) = parts.next() {
            line.push_str(first);
        }
        let mut insert_at = self.cursor_row + 1;
        let mut last_len = self.lines[self.cursor_row].chars().count();
        for part in parts {
            last_len = part.chars().count();
            self.lines.insert(insert_at, part.to_owned());
            insert_at += 1;
        }
        self.cursor_row = insert_at - 1;
        self.cursor_col = last_len;
        self.lines[self.cursor_row].push_str(&tail);
        self.completion = None;
    }

    pub fn insert_newline(&mut self) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let indent: String = line
            .chars()
            .take_while(|c| matches!(c, ' ' | '\t'))
            .collect();
        let byte_idx = char_to_byte(line, self.cursor_col);
        let tail = line.split_off(byte_idx);
        let new_line = format!("{indent}{tail}");
        self.cursor_row += 1;
        self.cursor_col = indent.chars().count();
        self.lines.insert(self.cursor_row, new_line);
        self.completion = None;
    }

    pub fn backspace(&mut self) {
        self.reset_history_browse();
        if self.cursor_col > 0 {
            let line = &mut self.lines[self.cursor_row];
            let end = char_to_byte(line, self.cursor_col);
            let start = char_to_byte(line, self.cursor_col - 1);
            line.drain(start..end);
            self.cursor_col -= 1;
        } else if self.cursor_row > 0 {
            let removed = self.lines.remove(self.cursor_row);
            self.cursor_row -= 1;
            self.cursor_col = self.lines[self.cursor_row].chars().count();
            self.lines[self.cursor_row].push_str(&removed);
        }
    }

    pub fn delete_forward(&mut self) {
        self.reset_history_browse();
        let line_chars = self.lines[self.cursor_row].chars().count();
        if self.cursor_col < line_chars {
            let line = &mut self.lines[self.cursor_row];
            let start = char_to_byte(line, self.cursor_col);
            let end = char_to_byte(line, self.cursor_col + 1);
            line.drain(start..end);
        } else if self.cursor_row + 1 < self.lines.len() {
            let next = self.lines.remove(self.cursor_row + 1);
            self.lines[self.cursor_row].push_str(&next);
        }
    }

    pub fn delete_word_backward(&mut self) {
        self.reset_history_browse();
        if self.cursor_col == 0 {
            self.backspace();
            return;
        }
        let line = &self.lines[self.cursor_row];
        let chars: Vec<char> = line.chars().collect();
        let mut target = self.cursor_col;
        while target > 0 && chars[target - 1].is_whitespace() {
            target -= 1;
        }
        while target > 0 && !chars[target - 1].is_whitespace() {
            target -= 1;
        }
        let start = char_to_byte(line, target);
        let end = char_to_byte(line, self.cursor_col);
        self.lines[self.cursor_row].drain(start..end);
        self.cursor_col = target;
    }

    pub fn kill_to_end(&mut self) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        if byte_idx < line.len() {
            line.truncate(byte_idx);
        } else if self.cursor_row + 1 < self.lines.len() {
            let next = self.lines.remove(self.cursor_row + 1);
            self.lines[self.cursor_row].push_str(&next);
        }
    }

    pub fn kill_to_start(&mut self) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        line.drain(..byte_idx);
        self.cursor_col = 0;
    }

    pub fn move_left(&mut self) {
        if self.cursor_col > 0 {
            self.cursor_col -= 1;
        } else if self.cursor_row > 0 {
            self.cursor_row -= 1;
            self.cursor_col = self.lines[self.cursor_row].chars().count();
        }
    }

    pub fn move_right(&mut self) {
        let len = self.lines[self.cursor_row].chars().count();
        if self.cursor_col < len {
            self.cursor_col += 1;
        } else if self.cursor_row + 1 < self.lines.len() {
            self.cursor_row += 1;
            self.cursor_col = 0;
        }
    }

    pub fn move_up(&mut self) {
        if self.cursor_row > 0 {
            self.cursor_row -= 1;
            self.cursor_col = self
                .cursor_col
                .min(self.lines[self.cursor_row].chars().count());
        }
    }

    pub fn move_down(&mut self) {
        if self.cursor_row + 1 < self.lines.len() {
            self.cursor_row += 1;
            self.cursor_col = self
                .cursor_col
                .min(self.lines[self.cursor_row].chars().count());
        }
    }

    pub fn move_word_left(&mut self) {
        if self.cursor_col == 0 {
            self.move_left();
            return;
        }
        let chars: Vec<char> = self.lines[self.cursor_row].chars().collect();
        let mut idx = self.cursor_col;
        while idx > 0 && !is_word_char(chars[idx - 1]) {
            idx -= 1;
        }
        while idx > 0 && is_word_char(chars[idx - 1]) {
            idx -= 1;
        }
        self.cursor_col = idx;
    }

    pub fn move_word_right(&mut self) {
        let chars: Vec<char> = self.lines[self.cursor_row].chars().collect();
        if self.cursor_col >= chars.len() {
            self.move_right();
            return;
        }
        let mut idx = self.cursor_col;
        while idx < chars.len() && is_word_char(chars[idx]) {
            idx += 1;
        }
        while idx < chars.len() && !is_word_char(chars[idx]) {
            idx += 1;
        }
        self.cursor_col = idx;
    }

    pub fn move_home(&mut self) {
        self.cursor_col = 0;
    }

    pub fn move_end(&mut self) {
        self.cursor_col = self.lines[self.cursor_row].chars().count();
    }

    pub fn history_prev(&mut self, history: &ReplHistory) {
        if history.is_empty() {
            return;
        }
        let next_idx = match self.history_cursor {
            None => {
                self.history_draft = Some(self.text());
                history.len() - 1
            }
            Some(0) => 0,
            Some(i) => i - 1,
        };
        if let Some(entry) = history.get(next_idx) {
            let draft = self.history_draft.take();
            self.set_text(entry);
            self.history_draft = draft;
            self.history_cursor = Some(next_idx);
        }
    }

    pub fn history_next(&mut self, history: &ReplHistory) {
        let Some(current) = self.history_cursor else {
            return;
        };
        if current + 1 < history.len() {
            let next_idx = current + 1;
            if let Some(entry) = history.get(next_idx) {
                let draft = self.history_draft.take();
                self.set_text(entry);
                self.history_draft = draft;
                self.history_cursor = Some(next_idx);
            }
        } else {
            let draft = self.history_draft.take().unwrap_or_default();
            self.set_text(&draft);
        }
    }

    fn reset_history_browse(&mut self) {
        self.history_cursor = None;
        self.history_draft = None;
    }

    /// Triggers or refreshes inline completion using the live catalog snapshot.
    pub fn trigger_completion(&mut self, catalog: &CatalogSnapshot) {
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let before = &full[..cursor];
        let (replace_byte_start, items) = complete_sql(before, catalog);
        if items.is_empty() {
            self.completion = None;
        } else {
            self.completion = Some(CompletionPopup {
                items,
                selected: 0,
                replace_byte_start,
                scope: completion_scope(before),
            });
        }
    }

    /// Auto-triggers completion for dot-commands (`.`, `\`) and qualified identifiers (`tbl.`),
    /// avoiding eager filesystem scans while typing path arguments.
    pub fn auto_trigger_completion(&mut self, typed: char, catalog: &CatalogSnapshot) {
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let before = &full[..cursor];
        if is_path_completion_context(before) {
            self.completion = None;
            return;
        }
        if self.completion.is_some() {
            if typed == ';' {
                self.completion = None;
            } else {
                self.trigger_completion(catalog);
            }
            return;
        }
        let trimmed = full.trim_start();
        let starts_meta = self.line_count() == 1
            && (trimmed == "."
                || trimmed == "\\"
                || (trimmed.starts_with(['.', '\\']) && typed == ' '));
        let is_qualifier_dot = typed == '.' && self.cursor_col >= 2;
        if starts_meta || is_qualifier_dot {
            self.trigger_completion(catalog);
        }
    }

    pub fn refresh_completion_if_open(&mut self, catalog: &CatalogSnapshot) {
        if self.completion.is_some() {
            let full = self.text();
            let cursor = self.cursor_byte_offset();
            if self.is_empty() || is_path_completion_context(&full[..cursor]) {
                self.completion = None;
            } else {
                self.trigger_completion(catalog);
            }
        }
    }

    /// Accepts the currently selected completion item. When `drill` is true (e.g. `Right` key)
    /// or the selected item naturally opens a deeper level (namespace, `.set` key,
    /// or non-path argument-requiring dot-command), immediately re-triggers completion for the
    /// next level. Path commands and directories avoid eager directory scans unless explicitly
    /// drilled with `Right` or requested with `Tab`.
    pub fn accept_completion(&mut self, catalog: &CatalogSnapshot, drill: bool) -> bool {
        if drill
            && !self
                .completion
                .as_ref()
                .and_then(CompletionPopup::current)
                .is_some_and(|item| item.expandable)
        {
            return false;
        }
        let Some(popup) = self.completion.take() else {
            return false;
        };
        let Some(chosen) = popup.current() else {
            return false;
        };
        let (insert_text, should_expand) = match chosen.kind {
            CompletionKind::Namespace => (chosen.replacement.clone(), true),
            CompletionKind::Path if chosen.expandable => (chosen.replacement.clone(), drill),
            CompletionKind::Command
                if chosen.expandable && (drill || command_requires_arg(&chosen.replacement)) =>
            {
                (
                    format!("{} ", chosen.replacement),
                    drill || !command_completes_path(&chosen.replacement),
                )
            }
            CompletionKind::Value if chosen.expandable => {
                (format!("{} ", chosen.replacement), true)
            }
            _ => (chosen.replacement.clone(), false),
        };
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let start = popup.replace_byte_start.min(cursor);
        let mut updated = String::with_capacity(full.len() + insert_text.len());
        updated.push_str(&full[..start]);
        updated.push_str(&insert_text);
        let new_cursor = updated.len();
        updated.push_str(&full[cursor..]);
        self.set_text_with_cursor_byte(&updated, new_cursor);
        if should_expand {
            self.trigger_completion(catalog);
        }
        true
    }

    /// Steps back one hierarchical completion level (e.g. `sample.tpch.` -> `sample.`,
    /// `data/sub/` -> `data/`, `.set format ` -> `.set ` -> `.`) and refreshes the popup.
    pub fn step_back_completion(&mut self, catalog: &CatalogSnapshot) -> bool {
        if self.completion.is_none() {
            return false;
        }
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let before = &full[..cursor];
        let Some((replace_start, replacement)) = parent_completion_step(before) else {
            return false;
        };
        let mut updated = String::with_capacity(full.len());
        updated.push_str(&full[..replace_start]);
        updated.push_str(&replacement);
        let new_cursor = updated.len();
        updated.push_str(&full[cursor..]);
        self.set_text_with_cursor_byte(&updated, new_cursor);
        self.trigger_completion(catalog);
        true
    }

    fn set_text_with_cursor_byte(&mut self, text: &str, byte_offset: usize) {
        self.lines = text.split('\n').map(str::to_owned).collect();
        if self.lines.is_empty() {
            self.lines.push(String::new());
        }
        let target = byte_offset.min(text.len());
        let mut remaining = target;
        for (row, line) in self.lines.iter().enumerate() {
            if remaining <= line.len() {
                self.cursor_row = row;
                self.cursor_col = line[..remaining].chars().count();
                return;
            }
            remaining = remaining.saturating_sub(line.len() + 1);
        }
        self.cursor_row = self.lines.len() - 1;
        self.cursor_col = self.lines[self.cursor_row].chars().count();
    }

    pub fn dismiss_completion(&mut self) -> bool {
        self.completion.take().is_some()
    }

    /// Returns true when the highlighted completion already matches the exact text before the
    /// cursor and does not require expanding into a deeper level (so pressing `Enter` on
    /// `.history`, `.tables`, `.help`, etc. executes the command immediately).
    pub fn completion_is_exact_match(&self) -> bool {
        let Some(popup) = &self.completion else {
            return false;
        };
        let Some(chosen) = popup.current() else {
            return false;
        };
        if matches!(chosen.kind, CompletionKind::Namespace)
            || (chosen.kind == CompletionKind::Path && chosen.expandable)
            || (chosen.kind == CompletionKind::Command && command_requires_arg(&chosen.replacement))
            || (chosen.kind == CompletionKind::Value && chosen.expandable)
        {
            return false;
        }
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let start = popup.replace_byte_start.min(cursor);
        full[start..cursor].eq_ignore_ascii_case(&chosen.replacement)
    }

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
    pub fn render_composer(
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

/// Renders a compact completion drawer floating directly above the composer.
fn render_completion_menu(
    frame: &mut Frame<'_>,
    composer_area: Rect,
    popup: &CompletionPopup,
    theme: Theme,
) {
    if popup.items.is_empty() {
        return;
    }
    let frame_top = frame.area().y;
    let avail_above = composer_area.y.saturating_sub(frame_top.saturating_add(1));
    if avail_above < 3 {
        return;
    }
    let desired_h = (popup.items.len().min(MAX_COMPLETION_ROWS) + 2) as u16;
    let popup_h = desired_h.min(avail_above);
    let visible = usize::from(popup_h.saturating_sub(2));
    let max_label = popup
        .items
        .iter()
        .map(|item| item.display.width())
        .max()
        .unwrap_or(12)
        .clamp(14, 34);
    let has_details = popup.items.iter().any(|item| !item.detail.is_empty());
    let desired_w = if has_details {
        (max_label + 42).min(usize::from(composer_area.width.saturating_sub(2)))
    } else {
        (max_label + 12).min(usize::from(composer_area.width.saturating_sub(2)))
    };
    let popup_w = desired_w.max(24).min(usize::from(composer_area.width)) as u16;
    let x = composer_area.x.saturating_add(1);
    let y = composer_area.y.saturating_sub(popup_h + 1).max(frame_top);
    let rect = Rect::new(
        x,
        y,
        popup_w.min(composer_area.width.saturating_sub(1)),
        popup_h,
    );

    let scroll = if popup.selected >= visible {
        popup.selected + 1 - visible
    } else {
        0
    };
    let inner_w = usize::from(rect.width).saturating_sub(2);
    let items: Vec<ListItem<'_>> = popup
        .items
        .iter()
        .enumerate()
        .skip(scroll)
        .take(visible)
        .map(|(idx, item)| {
            let is_sel = idx == popup.selected;
            let badge_color = match item.kind {
                CompletionKind::Namespace => theme.brand_orange,
                CompletionKind::Table => theme.ok,
                CompletionKind::Column => theme.info,
                CompletionKind::Function => theme.warn,
                CompletionKind::Keyword => theme.syn_kw,
                CompletionKind::Command => theme.purple,
                CompletionKind::Path | CompletionKind::Value => theme.ink_secondary,
            };
            let base = if is_sel {
                theme.selected_style().add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(theme.ink).bg(theme.surface)
            };
            let badge_style = if theme.is_mono() {
                if is_sel {
                    theme.selected_style()
                } else {
                    Style::default().add_modifier(Modifier::DIM)
                }
            } else {
                Style::default()
                    .fg(badge_color)
                    .bg(if is_sel {
                        theme.selection_bg
                    } else {
                        theme.surface
                    })
                    .add_modifier(Modifier::BOLD)
            };
            let detail_style = if is_sel {
                theme.selected_style()
            } else {
                Style::default().fg(theme.ink_muted).bg(theme.surface)
            };

            let badge_str = format!(" {} ", item.kind.badge());
            let label = truncate_ellipsis(&item.display, max_label);
            let label_pad = " ".repeat(max_label.saturating_sub(label.width()) + 2);
            let rem_for_detail = inner_w
                .saturating_sub(badge_str.width())
                .saturating_sub(label.width())
                .saturating_sub(label_pad.len());
            let detail_text = if item.expandable {
                if item.detail.is_empty() {
                    "▸".to_owned()
                } else {
                    format!("▸ {}", item.detail)
                }
            } else {
                item.detail.clone()
            };
            let detail = truncate_ellipsis(&detail_text, rem_for_detail);
            let line = Line::from(vec![
                Span::styled(badge_str, badge_style),
                Span::styled(label, base),
                Span::styled(label_pad, base),
                Span::styled(detail, detail_style),
            ]);
            ListItem::new(line).style(base)
        })
        .collect();

    let title = if popup.scope.is_empty() {
        format!(
            " Completions ({}/{}) ",
            popup.selected + 1,
            popup.items.len()
        )
    } else {
        format!(
            " Completions · {} ({}/{}) ",
            popup.scope,
            popup.selected + 1,
            popup.items.len()
        )
    };
    let footer_hint = if popup.scope.is_empty() {
        " ↑↓ Select · → Expand · Enter Accept · Esc Close "
    } else {
        " ↑↓ Select · →/Enter Expand · ← Back · Esc Close "
    };
    let list = List::new(items).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(theme.border_style(true))
            .style(Style::default().bg(theme.surface))
            .title(Span::styled(title, theme.secondary_style()))
            .title_bottom(
                Line::from(Span::styled(footer_hint, theme.muted_style())).right_aligned(),
            ),
    );
    frame.render_widget(Clear, rect);
    frame.render_widget(list, rect);
}

pub(crate) fn highlight_sql_line(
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

fn char_to_byte(line: &str, char_idx: usize) -> usize {
    line.char_indices()
        .nth(char_idx)
        .map_or(line.len(), |(byte_idx, _)| byte_idx)
}

fn display_width_up_to(line: &str, char_idx: usize) -> usize {
    line.chars()
        .take(char_idx)
        .map(|ch| {
            if ch == '\t' {
                2
            } else {
                ch.width().unwrap_or(0)
            }
        })
        .sum()
}

fn is_word_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

/// Computes `(replace_byte_start, replacement)` to step back one hierarchical level
/// from the text before the cursor.
fn parent_completion_step(before: &str) -> Option<(usize, String)> {
    let trimmed = before.trim_start();
    let leading = before.len() - trimmed.len();
    if !trimmed.contains('\n') && trimmed.starts_with(['.', '\\']) {
        if let Some((cmd, rest)) = trimmed.split_once(char::is_whitespace) {
            let value = rest.trim_start();
            let val_offset = before.len() - value.len();
            if cmd.eq_ignore_ascii_case(".set")
                && let Some((_, _)) = value.split_once(char::is_whitespace)
            {
                return Some((val_offset, String::new()));
            }
            if value.contains('/') {
                let quote = value.chars().next().filter(|ch| matches!(ch, '\'' | '"'));
                let quote_len = quote.map_or(0, char::len_utf8);
                let path_part = &value[quote_len..];
                let stripped = path_part.strip_suffix('/').unwrap_or(path_part);
                let parent = stripped
                    .rsplit_once('/')
                    .map_or(String::new(), |(dir, _)| format!("{dir}/"));
                return Some((val_offset + quote_len, parent));
            }
            if value.contains('.') {
                let stripped = value.strip_suffix('.').unwrap_or(value);
                let parent = stripped
                    .rsplit_once('.')
                    .map_or(String::new(), |(head, _)| format!("{head}."));
                return Some((val_offset, parent));
            }
            let prefix_char = trimmed.chars().next().unwrap_or('.');
            return Some((leading, prefix_char.to_string()));
        }
        return None;
    }

    // Open single-quoted string path (e.g. `READ_PARQUET('data/sub/`).
    if let Some(quote_idx) = before.rfind('\'') {
        let quotes_before = before[..quote_idx].bytes().filter(|&b| b == b'\'').count();
        if quotes_before % 2 == 0 {
            let path_part = &before[quote_idx + 1..];
            if path_part.contains('/') {
                let stripped = path_part.strip_suffix('/').unwrap_or(path_part);
                let parent = stripped
                    .rsplit_once('/')
                    .map_or(String::new(), |(dir, _)| format!("{dir}/"));
                return Some((quote_idx + 1, parent));
            }
            return None;
        }
    }

    // Dotted SQL identifier (e.g. `sample.tpch.nat` -> `sample.` or `sample.` -> ``).
    let start = before
        .char_indices()
        .rev()
        .find(|(_, ch)| !ch.is_alphanumeric() && !matches!(ch, '_' | '.' | '$'))
        .map_or(0, |(i, c)| i + c.len_utf8());
    let prefix = &before[start..];
    if prefix.contains('.') {
        let stripped = prefix.strip_suffix('.').unwrap_or(prefix);
        let parent = stripped
            .rsplit_once('.')
            .map_or(String::new(), |(head, _)| format!("{head}."));
        return Some((start, parent));
    }
    None
}
