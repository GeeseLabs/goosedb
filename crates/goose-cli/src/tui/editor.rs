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

pub(crate) mod completion;
pub(crate) mod render;

use unicode_width::UnicodeWidthChar as _;

pub use self::completion::CompletionPopup;
pub(crate) use self::render::ComposerRenderCtx;
pub(crate) use self::render::format_prompt;
pub use self::render::highlight_sql_line;
use crate::repl::history::ReplHistory;

pub(crate) const MAX_COMPOSER_LINES: usize = 8;

#[derive(Clone, Debug)]
pub struct SqlEditor {
    pub(crate) lines: Vec<String>,
    /// 0-based line index.
    pub(crate) cursor_row: usize,
    /// 0-based char column index in `lines[cursor_row]`.
    pub(crate) cursor_col: usize,
    pub(crate) scroll_row: usize,
    pub(crate) scroll_col: usize,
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
    pub(crate) fn new() -> Self {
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

    pub(crate) fn desired_height(&self) -> u16 {
        self.lines.len().clamp(1, MAX_COMPOSER_LINES) as u16
    }

    pub(crate) fn is_on_first_line(&self) -> bool {
        self.cursor_row == 0
    }

    pub(crate) fn is_on_last_line(&self) -> bool {
        self.cursor_row + 1 >= self.lines.len()
    }

    pub(crate) fn is_at_end(&self) -> bool {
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
    pub(crate) fn cursor_byte_offset(&self) -> usize {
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

    pub(crate) fn accept_ghost_hint(&mut self, history: &ReplHistory, enabled: bool) -> bool {
        if let Some(suffix) = self.ghost_hint(history, enabled) {
            self.insert_str(&suffix);
            true
        } else {
            false
        }
    }

    pub(crate) fn insert_char(&mut self, ch: char) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        line.insert(byte_idx, ch);
        self.cursor_col += 1;
    }

    pub(crate) fn insert_str(&mut self, text: &str) {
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

    pub(crate) fn insert_newline(&mut self) {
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

    pub(crate) fn backspace(&mut self) {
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

    pub(crate) fn delete_forward(&mut self) {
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

    pub(crate) fn delete_word_backward(&mut self) {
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

    pub(crate) fn kill_to_end(&mut self) {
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

    pub(crate) fn kill_to_start(&mut self) {
        self.reset_history_browse();
        let line = &mut self.lines[self.cursor_row];
        let byte_idx = char_to_byte(line, self.cursor_col);
        line.drain(..byte_idx);
        self.cursor_col = 0;
    }

    pub(crate) fn move_left(&mut self) {
        if self.cursor_col > 0 {
            self.cursor_col -= 1;
        } else if self.cursor_row > 0 {
            self.cursor_row -= 1;
            self.cursor_col = self.lines[self.cursor_row].chars().count();
        }
    }

    pub(crate) fn move_right(&mut self) {
        let len = self.lines[self.cursor_row].chars().count();
        if self.cursor_col < len {
            self.cursor_col += 1;
        } else if self.cursor_row + 1 < self.lines.len() {
            self.cursor_row += 1;
            self.cursor_col = 0;
        }
    }

    pub(crate) fn move_up(&mut self) {
        if self.cursor_row > 0 {
            self.cursor_row -= 1;
            self.cursor_col = self
                .cursor_col
                .min(self.lines[self.cursor_row].chars().count());
        }
    }

    pub(crate) fn move_down(&mut self) {
        if self.cursor_row + 1 < self.lines.len() {
            self.cursor_row += 1;
            self.cursor_col = self
                .cursor_col
                .min(self.lines[self.cursor_row].chars().count());
        }
    }

    pub(crate) fn move_word_left(&mut self) {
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

    pub(crate) fn move_word_right(&mut self) {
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

    pub(crate) fn move_home(&mut self) {
        self.cursor_col = 0;
    }

    pub(crate) fn move_end(&mut self) {
        self.cursor_col = self.lines[self.cursor_row].chars().count();
    }

    pub(crate) fn history_prev(&mut self, history: &ReplHistory) {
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

    pub(crate) fn history_next(&mut self, history: &ReplHistory) {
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
}

fn char_to_byte(line: &str, char_idx: usize) -> usize {
    line.char_indices()
        .nth(char_idx)
        .map_or(line.len(), |(byte_idx, _)| byte_idx)
}

pub(crate) fn display_width_up_to(line: &str, char_idx: usize) -> usize {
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
