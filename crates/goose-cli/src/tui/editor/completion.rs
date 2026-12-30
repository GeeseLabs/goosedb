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

//! Hierarchical completion popup state, drill-down/step-back navigation, and menu renderer.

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
use unicode_width::UnicodeWidthStr as _;

use crate::repl::CatalogSnapshot;
use crate::repl::complete::Completion;
use crate::repl::complete::CompletionKind;
use crate::repl::complete::command_completes_path;
use crate::repl::complete::command_requires_arg;
use crate::repl::complete::complete_sql;
use crate::repl::complete::completion_scope;
use crate::repl::complete::is_path_completion_context;
use crate::repl::complete::should_auto_trigger_scope_completion;
use crate::tui::editor::SqlEditor;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

const MAX_COMPLETION_ROWS: usize = 8;

#[derive(Clone, Debug)]
pub struct CompletionPopup {
    pub items: Vec<Completion>,
    pub(crate) selected: usize,
    pub(crate) replace_byte_start: usize,
    pub scope: String,
}

impl CompletionPopup {
    pub(crate) fn next(&mut self) {
        if !self.items.is_empty() {
            self.selected = (self.selected + 1) % self.items.len();
        }
    }

    pub(crate) fn prev(&mut self) {
        if !self.items.is_empty() {
            self.selected = (self.selected + self.items.len() - 1) % self.items.len();
        }
    }

    pub fn current(&self) -> Option<&Completion> {
        self.items.get(self.selected)
    }
}

impl SqlEditor {
    /// Triggers or refreshes inline completion using the live catalog snapshot.
    pub(crate) fn trigger_completion(
        &mut self,
        ctx: &goose_ir::GlobalContext,
        catalog: &CatalogSnapshot,
    ) {
        let full = self.text();
        let cursor = self.cursor_byte_offset();
        let before = &full[..cursor];
        let (replace_byte_start, items) = complete_sql(ctx, before, catalog);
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
    pub(crate) fn auto_trigger_completion(
        &mut self,
        ctx: &goose_ir::GlobalContext,
        typed: char,
        catalog: &CatalogSnapshot,
    ) {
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
                self.trigger_completion(ctx, catalog);
            }
            return;
        }
        let trimmed = full.trim_start();
        let starts_meta = self.line_count() == 1
            && (trimmed == "."
                || trimmed == "\\"
                || (trimmed.starts_with(['.', '\\']) && typed == ' '));
        let is_qualifier_dot = typed == '.' && self.cursor_col >= 2;
        let is_scope_clause = typed == ' ' && should_auto_trigger_scope_completion(before);
        if starts_meta || is_qualifier_dot || is_scope_clause {
            self.trigger_completion(ctx, catalog);
        }
    }

    pub(crate) fn refresh_completion_if_open(
        &mut self,
        ctx: &goose_ir::GlobalContext,
        catalog: &CatalogSnapshot,
    ) {
        if self.completion.is_some() {
            let full = self.text();
            let cursor = self.cursor_byte_offset();
            if self.is_empty() || is_path_completion_context(&full[..cursor]) {
                self.completion = None;
            } else {
                self.trigger_completion(ctx, catalog);
            }
        }
    }

    /// Accepts the currently selected completion item. When `drill` is true (e.g. `Right` key)
    /// or the selected item naturally opens a deeper level (namespace, `.set` key,
    /// or non-path argument-requiring dot-command), immediately re-triggers completion for the
    /// next level. Path commands and directories avoid eager directory scans unless explicitly
    /// drilled with `Right` or requested with `Tab`.
    pub(crate) fn accept_completion(
        &mut self,
        ctx: &goose_ir::GlobalContext,
        catalog: &CatalogSnapshot,
        drill: bool,
    ) -> bool {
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
            self.trigger_completion(ctx, catalog);
        }
        true
    }

    /// Steps back one hierarchical completion level (e.g. `sample.tpch.` -> `sample.`,
    /// `data/sub/` -> `data/`, `.set format ` -> `.set ` -> `.`) and refreshes the popup.
    pub(crate) fn step_back_completion(
        &mut self,
        ctx: &goose_ir::GlobalContext,
        catalog: &CatalogSnapshot,
    ) -> bool {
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
        self.trigger_completion(ctx, catalog);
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

    pub(crate) fn dismiss_completion(&mut self) -> bool {
        self.completion.take().is_some()
    }

    /// Returns true when the highlighted completion already matches the exact text before the
    /// cursor and does not require expanding into a deeper level (so pressing `Enter` on
    /// `.history`, `.tables`, `.help`, etc. executes the command immediately).
    pub(crate) fn completion_is_exact_match(&self) -> bool {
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
}

/// Renders a compact completion drawer floating directly above the composer.
pub(crate) fn render_completion_menu(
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
